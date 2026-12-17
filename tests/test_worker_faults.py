"""Fault isolation with a local coordinator and simulated durable attempts."""
import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from cloudcluster.cli import arguments
from cloudcluster.queue import Queue
from cloudcluster.worker import Worker, command


class WorkerFaults(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.q = Queue(root, create=True)
        self.addCleanup(self.q.close)
        self.worker = Worker(root / "spool", "node", command(root))
        self.addCleanup(self.worker.close)

    def grants(self, count):
        script = self.q.root / "fixture.sh"
        script.write_text("echo ok\n")
        self.q.register("node", dict(cpus=count, slots=count, memory_mb=1024 * count,
                                     scratch_mb=0, reserve_mb=0, gpu_ids=[], gpu_type="",
                                     partitions=["default"], projects=[]))
        self.q.set_hold("", "node")
        self.q.set_hold("")
        self.q.submit(arguments(["submit", "--array", f"1-{count}", str(script)]).spec)
        rpc = self.worker.channel.call
        jobs = rpc("poll", free_mb=1000)["jobs"]
        self.assertEqual(len(jobs), count)
        for job in jobs:
            directory = self.worker.spool / job["token"]
            directory.mkdir()
            (directory / "request.json").write_text(json.dumps(job["request"]))
            self.assertTrue(rpc("begin", token=job["token"]))
        return sorted(jobs, key=lambda job: job["id"])

    def complete(self, job):
        directory = self.worker.spool / job["token"]
        result = {k: job[k] for k in ("id", "attempt", "token")}
        result.update(started=1, finished=2, status="SUCCEEDED", exit_code=0, files={})
        for name, data in (("stdout.log", b"ok\n"), ("stderr.log", b"")):
            (directory / name).write_bytes(data)
            result["files"][name] = dict(size=len(data), sha256=hashlib.sha256(data).hexdigest())
        (directory / "receipt.json").write_text(json.dumps(result))

    def test_bad_receipts_allow_healthy_returns_and_cancellation_before_transfer(self):
        broken, missing, wrong_type, good, cancel = self.grants(5)
        for job, body in ((broken, "{"), (missing, "{}"), (wrong_type, "null")):
            (self.worker.spool / job["token"] / "receipt.json").write_text(body)
        self.complete(good)
        self.q.cancel(cancel["id"])
        marker = self.worker.spool / cancel["token"] / "cancel"
        rpc = self.worker.channel.call

        def ordered(op, *args, **kwargs):
            if op == "return":
                self.assertTrue(marker.exists())
            result = rpc(op, *args, **kwargs)
            if op == "poll":
                result["jobs"].sort(key=lambda job: job["id"])
            return result

        with patch.object(self.worker.channel, "call", ordered):
            with self.assertRaisesRegex(ValueError, "job 1.*job 2.*job 3"):
                self.worker.run(1, once=True)
        self.assertEqual(self.q.one("SELECT status FROM jobs WHERE id=4")[0], "SUCCEEDED")
        self.assertEqual(len(self.q.active("node")), 4)
        for job in (broken, missing, wrong_type):
            self.complete(job)
        self.worker.run(1, once=True)
        self.assertEqual([j["id"] for j in self.q.active("node")], [cancel["id"]])

    def test_no_runner_after_cancel_retains_reservation_and_warns_once(self):
        job, = self.grants(1)
        self.q.cancel(job["id"])
        self.worker.step()
        self.assertEqual(self.q.one("SELECT detail FROM jobs")[0], "")
        for _ in range(2):
            self.q.sql("UPDATE jobs SET updated=0")
            self.worker.step()
            active, = self.q.active("node")
            self.assertEqual(active["status"], "CANCELLING")
            self.assertIn("Reconcile", active["detail"])
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='CANCEL_RECONCILE'")[0], 1)
        self.complete(job)
        self.worker.step()
        self.assertFalse(self.q.active("node"))
        self.assertEqual(self.q.one("SELECT status FROM jobs")[0], "CANCELLED")
        self.assertEqual(self.q.one("SELECT outcome FROM attempts")[0], "CANCELLED")

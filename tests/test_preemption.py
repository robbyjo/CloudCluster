"""Synthetic cooperative return, restart, transport and scheduling tests."""
from contextlib import closing
import hashlib
import io
from pathlib import Path
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cloudcluster import cli, maintenance, spec, transfer, worker
from cloudcluster.queue import Queue

CFG = dict(slots=1, cpus=2, memory_mb=2048, scratch_mb=32, reserve_mb=1,
           gpu_ids=["0"], gpu_type="test", partitions=["default"], projects=[])
REPORT = dict(maintenance.heartbeat(0, None), checkpoint=True)


class Cooperative(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.q = self.enterContext(closing(Queue(self.root / "state", create=True)))
        self.q.set_hold("")
        self.node("a")
        self.script = self.root / "demo.sh"
        self.script.write_text("true\n")

    def node(self, name):
        self.q.register(name, CFG)
        self.q.set_hold("", name)

    def cmd(self, *args):
        return cli.run(cli.arguments(["--state", str(self.q.root), "--json", *args]))

    def submit(self, *args):
        return self.q.submit(spec.parse_submit([*args, str(self.script)]))["jobs"][0]

    def poll(self, node="a", report=REPORT):
        return self.q.poll(node, node * 32, 512, report)["jobs"]

    def start(self, *extra):
        self.submit("--checkpoint", "state.bin", "--gpus", "1", *extra)
        item, = self.poll()
        self.assertFalse(item["request"]["resume"])
        self.assertTrue(self.q.begin("a", "a" * 32, item["token"]))
        return item

    def interrupt(self, *extra):
        self.cmd("preemption", "--enable", "--min-gap", "20")
        low = self.start(*extra)
        self.submit("--priority", "20", "--gpus", "1")
        self.assertTrue(self.poll()[0]["preempt"])
        return low

    def receipt(self, item, data=b"cursor", outcome="PREEMPTED"):
        files = {"stdout.log": b"", "stderr.log": b""}
        if outcome == "PREEMPTED":
            files["work/state.bin"] = data
        return dict(status=outcome, exit_code=85 if outcome == "PREEMPTED" else 1,
                    token=item["token"], id=item["id"], attempt=item["attempt"],
                    started=time.time(), finished=time.time(),
                    files={k: dict(size=len(v), sha256=hashlib.sha256(v).hexdigest())
                           for k, v in files.items()})

    def send(self, receipt, data=b"cursor"):
        return transfer.accept(self.q, "a", "a" * 32, receipt, io.BytesIO(data))

    def test_validation_and_default_policies(self):
        for args in (("--checkpoint-grace", "3"), ("--checkpoint", "../state"),
                     ("--checkpoint", "x", "--result", "x/z"),
                     ("--checkpoint", "x", "--checkpoint-grace", "0")):
            with self.assertRaises(ValueError):
                self.submit(*args)
        self.assertFalse(self.cmd("preemption")["enabled"])
        self.assertFalse(self.cmd("backfill")["enabled"])
        self.assertEqual(self.cmd("fairshare")["max_points"], 0)
        with self.assertRaises(ValueError):
            self.cmd("preemption", "--enable", "--min-gap", "0")
        self.script.write_text("#SBATCH --checkpoint state.bin\ntrue\n")
        self.submit()
        self.assertEqual(self.poll(report=None), [])
        self.assertIn("checkpoint", str(self.cmd("explain", "1")))
        low, = self.poll()
        self.assertNotIn("request", self.poll(report=None)[0])
        self.assertFalse(self.q.begin("a", "a" * 32, low["token"]))
        self.poll()
        self.assertTrue(self.q.begin("a", "a" * 32, low["token"]))
        self.submit("--priority", "50")
        self.assertNotIn("preempt", self.poll()[0])
        with self.assertRaisesRegex(ValueError, "No checkpoint request"):
            self.send(self.receipt(low))

    def test_priority_requirements_drain_and_alternative_worker(self):
        self.start()
        self.cmd("preemption", "--enable")
        self.submit("--priority", "9")
        self.submit("--priority", "99", "-c", "3")
        self.submit("--priority", "100", "--after", "1")
        self.assertNotIn("preempt", self.poll()[0])
        self.node("b")
        self.q.set_hold("hold")
        self.poll("b")
        self.cmd("renice", "2", "--priority", "10")
        self.assertNotIn("preempt", self.poll()[0])
        self.q.set_hold("")
        self.assertNotIn("preempt", self.poll()[0])
        self.q.set_hold("offline", "b")
        self.assertTrue(self.poll()[0]["preempt"])
        self.assertTrue(self.poll()[0]["preempt"])
        self.assertEqual([r["for_job"] for r in self.cmd("preemption")["outstanding"]], [2])
        self.cmd("preemption", "--disable")
        self.assertNotIn("preempt", self.poll()[0])

    def test_no_eviction_for_unmarked_or_uncertain_attempt(self):
        self.cmd("preemption", "--enable")
        self.submit()
        task, = self.poll()
        self.submit("--priority", "100")
        self.assertNotIn("preempt", self.poll()[0])
        self.q.begin("a", "a" * 32, task["token"])
        self.assertNotIn("preempt", self.poll()[0])
        self.q.unknown("a", "a" * 32, task["token"])
        self.assertNotIn("preempt", self.poll()[0])
        self.assertEqual(self.cmd("preemption")["outstanding"], [])

    def test_reconnect_replay_and_cross_worker_transfer_before_grant(self):
        low = self.interrupt()
        data = b"\0" * transfer.CHUNK + b"\xff"
        receipt = self.receipt(low, data)
        for invalid in (self.receipt(low, b""), dict(receipt, exit_code=1)):
            with self.assertRaises(ValueError):
                self.send(invalid)
        with self.assertRaises(EOFError):
            self.send(receipt)
        self.assertEqual(self.cmd("show", "1")["status"], "RUNNING")
        self.assertFalse(self.send(receipt, data)["duplicate"])
        self.assertTrue(self.send(receipt, data)["duplicate"])
        self.assertTrue(self.cmd("verify", "1")["verified"])
        self.assertEqual(self.cmd("accounting", "--summary")["totals"]["outcomes"], {"PREEMPTED": 1})
        self.assertEqual(self.poll()[0]["id"], 2)
        self.node("b")
        next_item, = self.poll("b")
        meta = next_item["request"]["resume_source"]
        token = next_item["token"]
        self.assertTrue(next_item["request"]["resume"])
        self.assertEqual(next_item["id"], 1)
        self.assertFalse(self.q.begin("b", "b"*32, token))
        with self.assertRaises(ValueError):
            transfer.send_checkpoint(self.q, "a", "a"*32, token, io.BytesIO())
        directory = self.root / token
        directory.mkdir()
        channel = self.enterContext(closing(worker.Channel(worker.command(self.q.root), "b", "b"*32)))
        cached = directory / "resume.bin"
        path = transfer.destination(self.q, 1, 1) / "work/state.bin"
        with self.assertRaisesRegex(ValueError, "Insufficient spool space"):
            worker.Worker.restore(SimpleNamespace(channel=channel), directory, token, meta, 2**50)
        path.write_bytes(b"?" * len(data))
        with self.assertRaisesRegex(ValueError, "checksum"):
            worker.Worker.restore(SimpleNamespace(channel=channel), directory, token, meta)
        self.assertFalse(cached.exists())
        self.assertEqual(self.cmd("show", "1")["status"], "ASSIGNED")
        path.write_bytes(data)
        for _ in range(2):
            worker.Worker.restore(SimpleNamespace(channel=channel), directory, token, meta)
            self.assertEqual(cached.read_bytes(), data)
        self.assertTrue(channel.call("begin", token=token, resume_sha256=meta["sha256"]))
        self.assertFalse(channel.call("begin", token=token, resume_sha256=meta["sha256"]))
        with self.assertRaises(ValueError):
            transfer.send_checkpoint(self.q, "b", "b"*32, token, io.BytesIO())

    def test_cancel_beats_late_checkpoint(self):
        item = self.interrupt()
        self.q.cancel(1)
        self.assertNotIn("preempt", self.poll()[0])
        self.send(self.receipt(item))
        self.assertEqual(self.cmd("show", "1")["status"], "CANCELLED")
        self.assertFalse(self.cmd("preemption")["outstanding"])

    def test_expired_request_preserves_capacity_and_verified_checkpoint_across_retry(self):
        self.cmd("preemption", "--max-per-job", "1")
        self.cmd("backfill", "--enable")
        low = self.interrupt("--retries", "1")
        self.submit("--after", "1", "--priority", "100")
        with patch("time.time", return_value=time.time() + 100):
            self.assertTrue(self.cmd("preemption")["outstanding"][0]["overdue"])
            self.assertNotIn("preempt", self.poll()[0])
            self.assertEqual(self.cmd("show", "2")["attempt"], 0)
        self.send(self.receipt(low))
        self.q.cancel(2)
        for n in (2, 3):
            resumed, = self.poll()
            self.assertEqual((resumed["id"], resumed["attempt"]), (1, n))
            source = resumed["request"]["resume_source"]
            self.assertEqual(source["attempt"], 1)
            self.assertTrue(self.q.begin("a", "a"*32, resumed["token"], source["sha256"]))
            urgent = self.submit("--priority", "30")
            self.assertNotIn("preempt", self.poll()[0])
            self.q.cancel(urgent)
            self.send(self.receipt(resumed, outcome="FAILED"), b"")
        self.assertEqual(self.cmd("show", "1")["status"], "FAILED")
        self.assertEqual(self.cmd("show", "3")["status"], "BLOCKED")
        self.assertEqual(self.q.one("SELECT streak FROM failures")[0], 2)

    def test_old_assignment_retains_age_nice_and_submission_digest(self):
        self.submit("--nice", "4", "--key", "legacy")
        self.cmd("priority-policy", "--age-minutes", "1", "--age-cap", "3")
        with patch("time.time", return_value=time.time()+600):
            self.poll()
        before = self.cmd("show", "1")
        self.q.db.executescript("""
            ALTER TABLE task_priority DROP COLUMN assigned_fairshare;
            DROP TABLE preemption_policy;
            DROP TABLE preemptions;
            DROP TABLE checkpoint_workers;
        """)
        after = self.cmd("show", "1")
        self.assertEqual(before, after)
        self.assertEqual((after["score"], after["age_points"], after["nice"]), (-1, 3, 4))
        self.assertEqual(self.submit("--nice", "4", "--key", "legacy"), 1)
        self.assertFalse(self.cmd("preemption")["enabled"])

import hashlib
import io
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from cloudcluster.cli import arguments, explain, nodes
from cloudcluster.queue import Queue
from cloudcluster.transfer import accept, destination, verify
from cloudcluster.worker import command


CONFIG = dict(cpus=4, slots=3, memory_mb=4000, scratch_mb=1000, reserve_mb=100,
              gpu_ids=["0", "1"], gpu_type="a100", partitions=["default"], projects=[])
A = "0" * 32
B = "1" * 32


class Scheduler(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        path = self.root / "job.sh"
        path.write_text("echo hello\n")
        self.spec = arguments(["submit", "--mem", "512M", "--key", "one", str(path)]).spec
        self.q = Queue(self.root, create=True)
        self.addCleanup(self.q.close)
        self.q.register("a", CONFIG)
        self.q.set_hold("", "a")
        self.q.set_hold("")

    def submit(self, **options):
        return self.q.submit(self.spec | {"key": ""} | options)["batch"]

    def poll(self, free=2000):
        return self.q.poll("a", A, free)["jobs"]

    def state(self, job=1):
        return self.q.one("SELECT status FROM jobs WHERE id=?", job)[0]

    def launch(self):
        item = self.poll()[0]
        self.assertTrue(self.q.begin("a", A, item["token"]))
        return item

    def result(self, item, status="SUCCEEDED", data=b"hello"):
        files = {name: dict(size=len(content), sha256=hashlib.sha256(content).hexdigest())
                 for name, content in (("stdout.log", data), ("stderr.log", b""))}
        return dict(id=item["id"], token=item["token"], attempt=item["attempt"], files=files,
                    status=status, exit_code=int(status != "SUCCEEDED"), started=1, finished=2)

    def send(self, receipt, data=b"hello"):
        return accept(self.q, "a", A, receipt, io.BytesIO(data))

    def test_submission_key_and_concurrent_admission(self):
        def submit(_):
            with closing(Queue(self.root)) as q:
                return q.submit(self.spec)
        with ThreadPoolExecutor(4) as pool:
            results = list(pool.map(submit, range(8)))
        self.assertEqual(sum(not r["duplicate"] for r in results), 1)
        with self.assertRaises(ValueError):
            self.q.submit(self.spec | {"cpus": 2})
        self.q.register("b", CONFIG)
        self.q.set_hold("", "b")

        def claim(pair):
            with closing(Queue(self.root)) as q:
                return q.poll(*pair, 2000)["jobs"]
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(claim, [("a", A), ("b", B)]))
        self.assertEqual(sum(map(len, results)), 1)

    def test_drain_between_assignment_and_grant(self):
        self.submit()
        token = self.poll()[0]["token"]
        for scope in (None, "a"):
            self.q.set_hold("maintenance", scope)
            self.assertNotIn("request", self.poll()[0])
            self.assertFalse(self.q.begin("a", A, token))
            with closing(Queue(self.root, create=True)) as q:
                self.assertTrue(q.poll("a", A, 5000)["hold"])
            self.q.set_hold("", scope)
        self.assertTrue(self.q.begin("a", A, token))
        self.assertFalse(self.q.begin("a", A, token))
        with self.assertRaises(ValueError):
            self.q.poll("a", B, 2000)

    def test_gpu_priority_array_and_disk_commitments(self):
        self.submit(priority=1, gpus=1, scratch_mb=300)
        self.submit(priority=100, indices=[0, 1, 2], max_parallel=1, gpus=1, scratch_mb=400)
        jobs = self.poll(799)
        self.assertEqual([j["id"] for j in jobs], [2])
        self.assertEqual(jobs[0]["request"]["gpu_ids"], ["0"])
        jobs = self.poll(800)
        self.assertEqual({j["id"] for j in jobs}, {1, 2})
        self.assertEqual({tuple(j["request"]["gpu_ids"]) for j in jobs}, {("0",), ("1",)})
        self.assertEqual(nodes(self.q)[0]["remaining"]["scratch_mb"], 0)

    def test_disk_decrease_while_assignment_waits(self):
        self.submit(scratch_mb=450)
        token = self.poll(550)[0]["token"]
        self.q.set_hold("maintenance")
        self.poll(549)
        self.q.set_hold("")
        self.assertFalse(self.q.begin("a", A, token))
        self.assertEqual(self.state(), "ASSIGNED")
        self.poll(550)
        self.assertTrue(self.q.begin("a", A, token))

    def test_explain_when_no_eligible_worker(self):
        self.submit(cpus=5, gpus=3, scratch_mb=500)
        self.poll(300)
        self.q.set_hold("repair", "a")
        why = explain(self.q, 1)["workers"]["a"]
        self.assertEqual(set(why), {"node hold: repair", "cpus", "GPU count", "scratch_mb"})

    def test_filter_ineligible_and_backfill(self):
        self.submit(cpus=5)
        self.submit(memory_mb=5000)
        self.submit(partition="other")
        self.submit(gpus=1, gpu_type="l4")
        self.submit(scratch_mb=1001)
        self.submit(gpus=3)
        self.submit(cpus=4)
        self.submit()
        self.assertEqual([j["id"] for j in self.poll()], [7])

    def test_dependencies_and_cancel_array(self):
        self.submit(indices=[1, 2])
        self.submit(after=[1])
        self.submit(after=[3])
        self.assertEqual(len(self.poll()), 2)
        self.q.cancel(1, batch=True)
        self.assertEqual([self.state(i) for i in range(1, 5)], ["CANCELLED"]*2 + ["BLOCKED"]*2)
        self.assertFalse(self.poll())

    def test_cancel_running_reserves_until_acknowledged(self):
        self.submit()
        j = self.launch()
        self.q.cancel(1)
        self.assertEqual(self.state(), "CANCELLING")
        self.assertEqual(len(self.q.active("a")), 1)
        self.send(self.result(j))
        self.assertEqual(self.state(), "CANCELLED")
        self.assertFalse(self.q.active("a"))

    def test_interrupted_corrupt_and_replayed_returns(self):
        self.submit()
        self.submit(after=[1])
        j = self.launch()
        r = self.result(j)
        for data in (b"he", b"wrong"):
            with self.assertRaises((EOFError, ValueError)):
                self.send(r, data)
            self.assertEqual(self.state(), "RUNNING")
            self.assertEqual(len(self.poll()), 1)
        with self.assertRaises(ValueError):
            self.send(r | {"files": {"../escape": {}}})
        with patch.object(self.q, "finish", side_effect=RuntimeError("crash after rename")):
            with self.assertRaises(RuntimeError):
                self.send(r)
        self.assertEqual(self.state(), "RUNNING")
        self.assertFalse(self.send(r)["duplicate"])
        self.assertTrue(self.send(r)["duplicate"])
        with self.assertRaises(ValueError):
            self.send(r | {"started": 5})
        self.assertEqual(self.state(), "SUCCEEDED")
        self.assertEqual(self.poll()[0]["id"], 2)
        dest = destination(self.q, 1, 1)
        (dest / "stdout.log").write_bytes(b"wrong")
        with self.assertRaises(ValueError):
            verify(dest, r)

    def test_stale_runner_quarantine_and_operator_resolution(self):
        self.submit(cpus=4, retries=2)
        self.submit()
        j = self.launch()
        self.q.sql("UPDATE nodes SET seen=?", (time.time()-3600,))
        self.assertEqual(nodes(self.q)[0]["health"], "STALE")
        self.q.unknown("a", A, j["token"])
        self.assertEqual(self.state(), "UNKNOWN")
        self.assertEqual(len(self.poll()), 1)
        with self.assertRaises(ValueError):
            self.q.resolve_lost(1, "wrong", "confirmed")
        self.q.resolve_lost(1, j["token"], "reconciled manually")
        with self.assertRaises(ValueError):
            self.send(self.result(j))
        self.assertEqual(self.state(), "LOST")
        self.assertEqual(self.poll()[0]["id"], 2)

    def test_failure_scope_and_retry_budget(self):
        self.submit(retries=4, cpus=4, project="x")
        for i in range(3):
            j = self.launch()
            self.assertEqual(j["attempt"], i+1)
            self.send(self.result(j, "FAILED"))
        self.assertFalse(self.poll())
        self.submit(project="y")
        self.assertEqual(self.poll()[0]["id"], 2)
        self.q.cancel(2)
        self.q.reset_failures("a", "x", "default")
        for i in range(2):
            self.send(self.result(self.launch(), "TIMEOUT"))
        self.assertEqual(self.state(), "TIMEOUT")
        self.assertFalse(self.poll())

    def test_ssh_transport(self):
        cmd = command(None, "worker@coordinator")
        self.assertIn("-oStrictHostKeyChecking=yes", cmd)
        self.assertEqual(cmd[-1], "~/.local/bin/ccq _rpc")
        with self.assertRaises(ValueError):
            command(None, "-oProxyCommand=stuff")

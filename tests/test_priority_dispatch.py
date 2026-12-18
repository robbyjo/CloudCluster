"""Exercise scheduling decisions through real queue, receipt and planning APIs."""
import hashlib
import io
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster.capacity import plan
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit
from cloudcluster.transfer import accept


def capacity(slots, projects=None):
    return dict(slots=slots, cpus=slots, memory_mb=1024 * slots, scratch_mb=0,
                reserve_mb=0, partitions=["default"], gpu_ids=[], gpu_type="", projects=projects or [])


class PriorityDispatch(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = tmp.name
        self.q = Queue(self.root, create=True)
        self.addCleanup(lambda: self.q.close())
        self.q.set_hold("")
        with patch("sys.stdin", io.StringIO("echo fixture\n")):
            self.spec = parse_submit(["-"])
        self.spec.pop("nice", None)  # A pre-niceness submission has the default rank.

    def submit(self, **changes):
        return self.q.submit(self.spec | changes)["jobs"]

    def enroll(self, name="a", slots=1, projects=None):
        self.q.register(name, capacity(slots, projects))
        self.q.set_hold("", name)

    def poll(self, name="a"):
        # A poll includes old reservations. The chosen set matters, not response order.
        return {j["id"]: j for j in self.q.poll(name, name * 32, 1000)["jobs"]}

    def finish(self, item, failed=False):
        empty = dict(size=0, sha256=hashlib.sha256(b"").hexdigest())
        receipt = dict(id=item["id"], token=item["token"], attempt=item["attempt"],
                       started=1, finished=2, status="FAILED" if failed else "SUCCEEDED",
                       exit_code=int(failed), files={"stdout.log": empty, "stderr.log": empty})
        accept(self.q, "a", "a" * 32, receipt, io.BytesIO())

    def test_reniced_array_interleaves_batches_and_shares_cap_across_nodes(self):
        self.enroll("a", 2)
        self.enroll("b", 3)
        last, ordinary, first, second = self.submit(indices=[30, 5, 10, 2], priority=5, max_parallel=2)
        middle, = self.submit(priority=10)
        filler, = self.submit(priority=4)
        self.q.renice(first, nice=-20)
        self.q.renice(second, nice=-1)
        self.q.renice(last, nice=19)
        chosen = self.poll("a")
        self.assertEqual(set(chosen), {first, middle})
        self.assertTrue(self.q.begin("a", "a" * 32, chosen[first]["token"]))
        # Only one more task from this array can be admitted on the next worker.
        self.assertEqual(set(self.poll("b")), {second, filler})
        self.q.cancel(second)
        self.assertEqual(set(self.poll("b")), {ordinary, filler})
        self.assertEqual(self.poll("a")[first]["token"], chosen[first]["token"])

    def test_fifo_tie_uses_effective_priority_without_age_boost(self):
        with patch("time.time", return_value=1):
            oldest, = self.submit(priority=10, nice=11)
        promoted, = self.submit(priority=-20, nice=-20)
        normal, = self.submit()
        demoted, = self.submit(priority=19, nice=19)
        self.enroll()
        # Equal scores preserve task IDs even when raw priorities run backwards.
        for expected in (promoted, normal, demoted, oldest):
            self.assertEqual(set(self.poll()), {expected})
            self.q.cancel(expected)

    def test_batch_change_skips_live_job_and_survives_restart_and_retry(self):
        self.enroll()
        original = dict(indices=[0, 1], priority=20, retries=1, key="array")
        active, waiting = self.submit(**original)
        started = self.poll()[active]
        self.assertTrue(self.q.begin("a", "a" * 32, started["token"]))
        with self.assertRaises(ValueError):
            self.q.renice(active, nice=19)
        self.q.renice(active, batch=True, priority=-10)
        self.assertTrue(self.q.submit(self.spec | original)["duplicate"])
        competitor, = self.submit(priority=1)
        self.q.close()
        self.q = Queue(self.root)
        self.assertEqual(self.poll()[active]["token"], started["token"])
        self.finish(started, failed=True)
        retried = self.poll()[active]
        self.assertEqual(retried["attempt"], 2)
        self.assertNotEqual(retried["token"], started["token"])
        self.assertTrue(self.q.begin("a", "a" * 32, retried["token"]))
        self.finish(retried)
        self.assertEqual(set(self.poll()), {competitor})
        self.q.cancel(competitor)
        self.assertEqual(set(self.poll()), {waiting})
        with self.assertRaises(ValueError):
            self.q.renice(active, batch=True, nice=-5)
        self.assertEqual(self.q.one("SELECT count(*) FROM attempts WHERE job=?", active)[0], 2)

    def test_priority_never_bypasses_dependency_or_resource_fit(self):
        self.enroll()
        self.submit(priority=90, cpus=2)
        parent, = self.submit()
        child, = self.submit(after=[parent], priority=100)
        self.submit(priority=8)
        self.q.renice(parent, nice=-20)
        jobs = self.poll()
        self.assertEqual(set(jobs), {parent})
        self.assertTrue(self.q.begin("a", "a" * 32, jobs[parent]["token"]))
        self.finish(jobs[parent])
        self.assertEqual(set(self.poll()), {child})

    def test_single_node_budget_follows_promoted_task_and_array_cap(self):
        config = dict(max_new_nodes=1, max_hourly_usd=.20, offers=[
            dict(name="cheap", hourly_usd=.02, capacity=capacity(4, ["ordinary"])),
            dict(name="special", hourly_usd=.20, capacity=capacity(1, ["urgent"])),
        ])
        self.submit(indices=[0, 1, 2], priority=8, project="ordinary")
        _, promoted = self.submit(indices=[1, 2], project="urgent", max_parallel=1)
        self.assertEqual(plan(self.q, config)["deploy"][0]["offer"], "cheap")
        self.q.renice(promoted, nice=-20)
        result = plan(self.q, config)
        choice, = result["deploy"]
        self.assertEqual((choice["offer"], choice["tasks"]), ("special", 1))
        self.assertEqual((result["pending"], result["eligible"], result["deferred"]), (5, 4, 1))
        self.enroll(projects=["urgent"])
        self.assertEqual(set(self.poll()), {promoted})
        after = plan(self.q, config)
        self.assertEqual(after["deploy"][0]["offer"], "cheap")
        self.assertEqual((after["pending"], after["eligible"], after["deferred"]), (4, 3, 1))

    def test_array_score_groups_do_not_outweigh_a_scarce_gpu(self):
        self.enroll("a", 3, ["shared", "ordinary"])
        gpu = capacity(1, ["shared", "critical"]) | dict(gpu_ids=["0"], gpu_type="a100")
        self.q.register("b", gpu)
        self.q.set_hold("", "b")
        self.enroll("c", 1, ["third"])
        for n in "abc":
            self.poll(n)
        self.submit(priority=100, project="shared")
        self.submit(priority=80, project="critical", gpus=1)
        _, split = self.submit(indices=[0, 1], project="ordinary", priority=5)
        self.submit(priority=4, project="third")
        config = dict(max_new_nodes=1, max_hourly_usd=1, offers=[
            dict(name="extra-gpu", hourly_usd=1, capacity=gpu)])
        for adjustment in (0, 2):
            self.q.renice(split, nice=adjustment)
            result = plan(self.q, config)
            self.assertEqual((result["covered"], result["deploy"]), (5, []))

    def test_large_split_array_reads_its_specification_once_per_decision(self):
        self.enroll()
        self.submit(indices=list(range(10000)), gpus=1)
        self.q.sql("UPDATE jobs SET priority=id")
        reads = []
        self.q.db.set_trace_callback(lambda sql: reads.append(sql) if "SELECT spec FROM batches" in sql else None)
        try:
            self.assertFalse(self.poll())
            self.assertEqual(len(reads), 1)
            reads.clear()
            result = plan(self.q, dict(max_new_nodes=0, max_hourly_usd=0))
            self.assertEqual(result["unmet"], 10000)
            self.assertEqual(len(reads), 1)
        finally:
            self.q.db.set_trace_callback(None)

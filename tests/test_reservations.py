"""Exercise backfill through coordinator transactions with a synthetic clock."""
from contextlib import closing
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import capacity, reservations
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit

CFG = dict(projects=["default", "archive"], partitions=["default"], slots=5, cpus=8,
           memory_mb=8192, scratch_mb=1000, reserve_mb=100, gpu_ids=["0", "1"], gpu_type="a100")
REPORT = dict(boot="11111111-1111-1111-1111-111111111111", version="test", pending=0, hook=False)


class Backfill(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.clock = self.enterContext(patch("time.time", return_value=1000.0))
        self.q = self.enterContext(closing(Queue(self.root, create=True)))
        self.q.register("a", CFG)
        self.q.set_hold("", "a")
        self.q.set_hold("")
        with patch("sys.stdin", io.StringIO("echo confidential-script\n")):
            self.spec = parse_submit(["-"])

    def cmd(self, *args):
        return run(arguments(["--state", str(self.root), "--json", *args]))

    def submit(self, **changes):
        return self.q.submit(self.spec | changes)["batch"]

    def poll(self, *, free=2000, report=REPORT, node="a"):
        return {j["id"]: j for j in self.q.poll(node, node * 32, free, report)["jobs"]}

    def launch(self, item, node="a"):
        self.assertTrue(self.q.begin(node, node * 32, item["token"]))

    def running(self, **changes):
        job = self.submit(**changes)
        item = self.poll()[job]
        self.launch(item)
        return item

    def job(self, job):
        return self.q.one("SELECT * FROM jobs WHERE id=?", job)

    def finish(self, job, status="SUCCEEDED"):
        row = self.job(job)
        spec = json.loads(self.q.one("SELECT spec FROM batches WHERE id=?", row["batch"])[0])
        with self.q.transaction():
            self.q.finish(row, spec, dict(status=status, exit_code=int(status != "SUCCEEDED")))

    def reservation(self):
        item, = reservations.listing(self.q)
        return item

    def test_policy_default_and_migration_preserve_legacy_scheduling(self):
        self.running(cpus=4, timeout=600)
        self.submit(cpus=8, priority=10)
        long_job = self.submit(timeout=900)
        self.q.db.executescript("DROP TABLE backfill_windows; DROP TABLE backfill_policy;")
        self.assertEqual(self.cmd("backfill"), dict(enabled=False))
        self.assertEqual(self.cmd("reservations"), [])
        with self.assertRaises(ValueError):
            reservations.policy(self.q, 1)
        self.assertEqual(self.cmd("backfill", "--enable"), dict(enabled=True))
        self.assertEqual(self.cmd("backfill"), dict(enabled=True))
        self.assertEqual(len(self.cmd("reservations")), 1)
        self.assertEqual(self.cmd("backfill", "--disable"), dict(enabled=False))
        self.assertIn(long_job, self.poll())

    def test_strict_duration_boundary_explanation_and_planner_agree(self):
        active = self.running(cpus=4, timeout=600)
        head = self.submit(cpus=8, priority=10)
        long_job = self.submit(timeout=900)
        self.submit(timeout=600)
        short = self.submit(timeout=599)
        self.cmd("backfill", "--enable")
        before = self.q.db.total_changes
        protected, = self.cmd("reservations")
        self.assertEqual((protected["job"], protected["score"], protected["estimated_start"]),
                         (head, 10, 1600))
        self.assertEqual(protected["spare"]["cpus"], 0)
        self.assertNotIn("confidential-script", json.dumps(protected))
        self.assertNotIn(active["token"], json.dumps(protected))
        self.assertIn(f"Protected capacity for task {head}",
                      self.cmd("explain", str(long_job))["workers"]["a"])
        self.assertEqual(self.cmd("explain", str(short))["workers"]["a"], [])
        plan = capacity.plan(self.q, dict(max_new_nodes=0, max_hourly_usd=0))
        self.assertEqual((plan["covered"], plan["unmet"]), (1, 3))
        self.assertEqual(before, self.q.db.total_changes)
        self.assertCountEqual(self.poll(), [active["id"], short])
        self.assertEqual(self.job(head)["status"], "PENDING")
        self.launch(self.poll()[short])
        self.assertEqual(self.reservation()["estimated_start"], 1600)
        self.finish(short)
        self.finish(active["id"])
        self.assertEqual(list(self.poll()), [head])

    def test_earliest_simultaneous_release_considers_all_dimensions(self):
        reservations.policy(self.q, True)
        self.running(cpus=2, memory_mb=2048, scratch_mb=200, timeout=100)
        self.running(cpus=1, memory_mb=2048, scratch_mb=300, gpus=1, timeout=300)
        self.running(cpus=2, memory_mb=2048, scratch_mb=300, gpus=1, timeout=300)
        self.running(cpus=1, memory_mb=512, scratch_mb=100, timeout=900)
        head = self.submit(cpus=4, memory_mb=5000, scratch_mb=700, gpus=2, priority=10)
        row = self.reservation()
        self.assertEqual((row["job"], row["estimated_start"]), (head, 1300))
        self.assertEqual(row["spare"], dict(cpus=3, memory_mb=2680, scratch_mb=200, gpus=0, slots=3))
        self.clock.return_value += 10
        self.assertEqual(self.reservation()["estimated_start"], 1300)

    def test_large_job_holds_start_against_stream_of_smaller_tasks(self):
        reservations.policy(self.q, True)
        running = self.running(cpus=4, timeout=600)
        head = self.submit(cpus=8, priority=10, timeout=1200)
        # New lower-scoring work arrives every minute. The last short task
        # finishes at the boundary and must wait for the large task as well.
        for minute in range(10):
            self.clock.return_value = 1000 + minute * 60
            self.submit(cpus=1, timeout=1200)
            short = self.submit(cpus=2, timeout=60)
            offers = self.poll()
            self.assertEqual(self.reservation()["job"], head)
            if minute < 9:
                self.assertCountEqual(offers, [running["id"], short])
                self.launch(offers[short])
                self.clock.return_value += 55
                self.finish(short)
            else:
                self.assertEqual(list(offers), [running["id"]])
        self.clock.return_value = 1600
        self.finish(running["id"])
        self.assertEqual(list(self.poll()), [head])

    def test_surplus_is_shared_across_lower_batches_and_array_members(self):
        reservations.policy(self.q, True)
        active = self.running(gpus=1, timeout=100)
        head = self.submit(cpus=5, gpus=2, priority=10)
        self.submit(gpus=1, priority=5)
        first = self.submit(indices=[1, 2, 3, 4], cpus=2)
        last = self.submit(cpus=1)
        guard = reservations.guard(self.q, "a", CFG, 2000)
        self.assertEqual(guard.row["job"], head)
        simulated = guard.copy()
        spec = self.spec | dict(cpus=2)
        self.assertEqual(simulated.limit(first, spec, 4), 1)
        simulated.consume(first, spec, 1)
        with self.assertRaises(ValueError):
            simulated.consume(first, spec, 1)
        self.assertEqual(guard.limit(first, spec, 4), 1)
        self.assertCountEqual(self.poll(), [active["id"], first, last])
        self.finish(active["id"])
        self.assertIn(head, self.poll())

    def test_slots_and_scratch_limit_long_lower_work(self):
        reservations.policy(self.q, True)
        self.running(gpus=1, scratch_mb=200, timeout=120)
        self.running(timeout=900)
        self.running(timeout=900)
        head = self.submit(gpus=2, scratch_mb=900, priority=10)
        self.submit(scratch_mb=101)
        first = self.submit(scratch_mb=100, indices=[0, 1])
        row = self.reservation()
        self.assertEqual((row["job"], row["spare"]["scratch_mb"], row["spare"]["slots"]),
                         (head, 100, 2))
        self.assertCountEqual(self.poll(), [1, 2, 3, first])

    def test_queue_order_split_array_and_real_limit(self):
        reservations.policy(self.q, True)
        self.running(cpus=3, timeout=120)
        batch = self.submit(indices=[10, 20, 30, 40], cpus=2, priority=4)
        self.q.renice(batch+3, nice=-5)
        self.q.renice(batch+1, nice=2)
        self.submit(priority=1, cpus=1)
        # The boosted member and the first ordinary member fit immediately.
        row = self.reservation()
        self.assertEqual((row["job"], row["batch"], row["estimated_start"]), (batch+2, batch, 1120))
        self.assertCountEqual(self.poll(), [1, batch+3, batch, batch+4])

    def test_split_array_cap_prevents_false_reservation(self):
        reservations.policy(self.q, True)
        self.running(cpus=4)
        batch = self.submit(indices=[0, 1, 2], cpus=3, max_parallel=1, priority=4)
        self.q.renice(batch+2, nice=-5)
        lower = self.submit(cpus=1)
        self.assertEqual(reservations.listing(self.q), [])
        self.assertCountEqual(self.poll(), [1, batch+2, lower])
        self.assertEqual(reservations.listing(self.q), [])

    def test_per_worker_projection_is_recomputed_after_another_node_assigns(self):
        reservations.policy(self.q, True)
        self.running(cpus=4, timeout=120)
        self.q.register("b", CFG)
        self.q.set_hold("", "b")
        other = self.submit(cpus=4, timeout=300)
        self.launch(self.poll(node="b")[other], node="b")
        head = self.submit(cpus=8, priority=9)
        self.assertEqual([(r["node"], r["job"], r["estimated_start"])
                          for r in reservations.listing(self.q)], [("a", head, 1120), ("b", head, 1300)])
        self.finish(other)
        self.assertIn(head, self.poll(node="b"))
        self.assertEqual(reservations.listing(self.q), [])

    def test_plan_protects_only_uncovered_array_members_on_later_workers(self):
        reservations.policy(self.q, True)
        active = self.running(cpus=4, timeout=120)
        self.q.register("b", CFG)
        self.q.set_hold("", "b")
        self.poll(node="b")
        head = self.submit(cpus=8, priority=10, indices=[0, 1])
        lower = self.submit(cpus=4, timeout=600)
        options = dict(max_new_nodes=1, max_hourly_usd=1,
                       offers=[dict(name="more", capacity=CFG, hourly_usd=1)])
        # One task fits on b. Its sibling still needs all of a.
        plan = capacity.plan(self.q, options)
        self.assertEqual((plan["covered"], plan["proposed"], plan["unmet"]), (1, 1, 1))
        self.q.cancel(head+1)
        # A single outstanding head task cannot justify buying an extra node.
        before = self.q.db.total_changes
        with self.q.transaction():
            plan = capacity.plan(self.q, options)
            self.assertTrue(self.q.db.in_transaction)
        self.assertEqual(self.q.db.total_changes, before)
        self.assertEqual((plan["covered"], plan["deploy"], plan["unmet"]), (2, [], 0))
        self.assertEqual(list(self.poll(node="b")), [head])
        self.assertCountEqual(self.poll(), [active["id"], lower])

    def test_new_worker_offer_respects_unknown_releases_on_first_poll(self):
        reservations.policy(self.q, True)
        head = self.submit(cpus=5, priority=10, indices=[0, 1])
        self.submit(cpus=3, timeout=10)
        options = dict(max_new_nodes=1, max_hourly_usd=1,
                       offers=[dict(name="new", capacity=CFG, hourly_usd=1)])
        plan = capacity.plan(self.q, options)
        self.assertEqual((plan["proposed"], plan["unmet"]), (1, 2))
        self.assertEqual(list(self.poll()), [head])

    def test_ineligible_jobs_never_protect_and_held_or_stale_nodes_disappear(self):
        reservations.policy(self.q, True)
        active = self.running(cpus=4, timeout=600)
        self.poll(free=500)
        self.q.sql("INSERT INTO failures VALUES('a','archive','default',3)")
        for mismatch in (dict(project="archive"), dict(project="other"), dict(partition="other"),
                         dict(gpus=1, gpu_type="t4"), dict(gpus=3), dict(memory_mb=8193),
                         dict(cpus=9), dict(scratch_mb=401), dict(after=[active["id"]]),
                         dict(checkpoint="saved", checkpoint_grace=60)):
            self.submit(**(dict(cpus=8, priority=20) | mismatch))
        self.assertEqual(reservations.listing(self.q), [])
        head = self.submit(cpus=8, priority=5)
        self.assertEqual(self.reservation()["job"], head)
        self.q.set_hold("drain", "a")
        self.assertEqual(reservations.listing(self.q), [])
        self.q.set_hold("", "a")
        self.q.set_hold("maintenance")
        self.assertEqual(reservations.listing(self.q), [])
        self.q.set_hold("")
        self.clock.return_value += self.q.stale_seconds + 1
        self.assertEqual(reservations.listing(self.q), [])
        self.poll(free=500)
        self.assertEqual(self.reservation()["job"], head)
        self.cmd("maintenance", "schedule", "--node", "a")
        self.q.sql("UPDATE update_plans SET draining_until=1500")
        self.assertEqual(reservations.listing(self.q), [])

    def test_no_speculative_release_for_unlaunched_unknown_or_cancelling_attempts(self):
        reservations.policy(self.q, True)
        first = self.submit(cpus=4, timeout=600)
        assigned = self.poll()[first]
        self.submit(cpus=8, priority=5)
        self.submit(timeout=10)
        self.assertIsNone(self.reservation()["estimated_start"])
        self.assertEqual(list(self.poll()), [first])
        self.launch(assigned)
        self.assertEqual(self.reservation()["estimated_start"], 1600)
        self.q.unknown("a", "a"*32, assigned["token"])
        self.assertIsNone(self.reservation()["estimated_start"])
        self.assertEqual(list(self.poll()), [first])
        self.q.cancel(first)
        self.assertIsNone(self.reservation()["estimated_start"])
        self.assertEqual(list(self.poll()), [first])

    def test_boot_change_and_overdue_attempts_keep_protection(self):
        reservations.policy(self.q, True)
        active = self.running(cpus=4, timeout=100)
        head = self.submit(cpus=8, priority=5)
        self.submit(timeout=10)
        other = REPORT | dict(boot="22222222-2222-2222-2222-222222222222")
        self.assertEqual(list(self.poll(report=other)), [active["id"]])
        self.assertIsNone(self.reservation()["estimated_start"])
        self.clock.return_value += 100
        self.assertEqual(list(self.poll()), [active["id"]])
        row = self.reservation()
        self.assertEqual((row["job"], row["estimated_start"]), (head, None))
        self.assertEqual(self.job(active["id"])["status"], "RUNNING")

    def test_late_begin_requeues_without_charge_and_preserves_aging(self):
        reservations.policy(self.q, True)
        self.cmd("priority-policy", "--age-minutes", "1", "--age-cap", "5")
        self.cmd("fairshare", "--max-points", "4")
        self.running(cpus=4, timeout=180)
        head = self.submit(cpus=8, priority=10)
        short = self.submit(timeout=90, retries=1, nice=1)
        self.clock.return_value += 60
        item = self.poll()[short]
        self.assertEqual(tuple(self.q.one("SELECT assigned_bonus,assigned_fairshare FROM task_priority "
                                          "WHERE job=?", short)), (1, -4))
        self.clock.return_value += 30
        self.assertFalse(self.q.begin("a", "a"*32, item["token"]))
        self.assertFalse(self.q.begin("a", "a"*32, item["token"]))
        row = self.job(short)
        self.assertEqual((row["status"], row["updated"], row["node"], row["token"], row["gpu_ids"]),
                         ("PENDING", 1000, None, None, None))
        self.assertEqual(tuple(self.q.one("SELECT nice,assigned_bonus,assigned_fairshare "
                                          "FROM task_priority WHERE job=?", short)), (1, 0, 0))
        self.assertNotIn(short, self.poll())
        self.q.cancel(head)
        for outcome, expected in (("FAILED", "PENDING"), ("TIMEOUT", "TIMEOUT")):
            task = self.poll()[short]
            self.launch(task)
            self.finish(short, outcome)
            self.assertEqual(self.job(short)["status"], expected)
        rows = self.q.sql("SELECT outcome,launched FROM attempts WHERE job=? ORDER BY number", (short,))
        self.assertEqual([tuple(row) for row in rows],
                         [("BACKFILL_EXPIRED", None), ("FAILED", 1090), ("TIMEOUT", 1090)])

    def test_poll_expiry_retains_launched_and_cancelled_tasks_during_hold(self):
        reservations.policy(self.q, True)
        self.running(cpus=4, timeout=120)
        self.submit(cpus=8, priority=10)
        first = self.submit(indices=[0, 1, 2], timeout=90)
        jobs = self.poll()
        self.launch(jobs[first])
        self.q.cancel(first+1)
        reservations.policy(self.q, False)
        self.q.set_hold("drain")
        self.clock.return_value += 31
        self.poll()
        self.assertEqual([self.job(i)["status"] for i in range(first, first+3)],
                         ["RUNNING", "CANCELLED", "PENDING"])
        self.assertEqual(self.q.one("SELECT count(*) FROM backfill_windows")[0], 0)
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='BACKFILL_EXPIRED'")[0], 1)

"""Priority policy, queue inspection, migration and concurrent reservations."""
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing, redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import capacity, priority
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue

CFG = dict(slots=2, cpus=2, memory_mb=2048, scratch_mb=0, reserve_mb=0,
           partitions=["default"], projects=[], gpu_ids=[], gpu_type="")


class Scoring(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.q = self.enterContext(closing(Queue(self.root, create=True)))
        self.q.set_hold("")
        self.clock = self.enterContext(patch("time.time", return_value=1000.0))

    def cmd(self, *args):
        return run(arguments(["--state", str(self.root), "--json", *args]))

    def submit(self, *opts):
        with patch("sys.stdin", io.StringIO("echo confidential-script\n")):
            return self.cmd("submit", *opts, "-")

    def node(self, name="a"):
        self.q.register(name, CFG)
        self.q.set_hold("", name)

    def poll(self):
        return self.q.poll("a", "a"*32, 1000)["jobs"]

    def launch(self, item):
        self.assertTrue(self.q.begin("a", "a"*32, item["token"]))

    def finish(self, item, outcome="SUCCEEDED"):
        job = self.q.one("SELECT * FROM jobs WHERE id=?", item["id"])
        spec = self.cmd("show", str(item["id"]))["spec"]
        with self.q.transaction():
            self.q.finish(job, spec, dict(status=outcome, exit_code=int(outcome != "SUCCEEDED")))

    def test_inspection_and_renice_preserve_submission_and_original_wait(self):
        first, second = self.submit("--array", "10,5", "--key", "demo", "--priority", "7",
                                    "--nice", "2")["jobs"]
        third, = self.submit("--priority", "9")["jobs"]
        before = self.cmd("show", str(second))
        change = self.cmd("renice", str(second), "--nice", "-5", "--priority", "8")
        self.assertEqual((change["pending"], change["changed"]), (1, 1))
        after = self.cmd("show", str(second))
        for key in ("digest", "updated", "spec"):
            self.assertEqual(before[key], after[key])
        self.assertEqual((after["priority"], after["nice"], after["score"]), (8, -5, 13))
        self.assertEqual(self.cmd("explain", str(second))["score"], 13)
        rows = self.cmd("sprio")
        self.assertEqual([(r["id"], r["score"]) for r in rows], [(second, 13), (third, 9), (first, 5)])
        self.assertEqual(self.cmd("sprio", "--batch", str(first)), [rows[0], rows[2]])
        self.assertNotIn("confidential-script", json.dumps(rows))
        self.assertEqual([r["id"] for r in self.cmd("queue")], [first, second, third])
        self.assertEqual([r["id"] for r in self.cmd("queue", "--sort", "priority")], [second, third, first])
        change = self.cmd("events")[0]
        self.assertEqual((change["job"], change["action"]), (second, "RENICE"))
        self.assertEqual(json.loads(change["detail"]),
                         dict(old_priority=7, old_nice=2, priority=8, nice=-5))
        self.node()
        self.assertEqual([r["id"] for r in self.poll()], [second, third])
        self.assertEqual(self.cmd("renice", str(first), "--batch", "--nice", "19")["changed"], 1)
        self.assertEqual(self.cmd("show", str(second))["score"], 13)
        with self.assertRaises(ValueError):
            self.cmd("renice", str(second), "--nice", "19")

    def test_wait_credit_cap_renice_clock_and_assignment_freeze(self):
        self.assertEqual(self.cmd("priority-policy"), dict(age_minutes=0, age_cap=0))
        self.submit("--priority", "5", "--nice", "2")
        self.clock.return_value += 7200
        self.submit("--priority", "6")
        self.assertEqual(self.cmd("sprio")[0]["id"], 2)
        self.cmd("priority-policy", "--age-minutes", "30", "--age-cap", "4")
        self.assertEqual(self.cmd("sprio")[0]["id"], 1)
        self.cmd("renice", "1", "--nice", "1")
        self.clock.return_value += 7200
        self.assertEqual(self.cmd("sprio", "1")[0]["score"], 8)
        self.clock.return_value = 0
        self.assertTrue(all(r["age_points"] == 0 for r in self.cmd("sprio")))
        self.clock.return_value = 8200
        self.node()
        self.assertEqual(self.poll()[0]["id"], 1)
        self.cmd("priority-policy", "--disable-aging")
        self.assertEqual(self.cmd("show", "1")["age_points"], 4)
        self.assertEqual(self.cmd("show", "1")["score"], 8)

    def test_afterok_age_begins_at_last_success_and_retry_restarts_wait(self):
        self.node()
        self.cmd("priority-policy", "--age-minutes", "1", "--age-cap", "20")
        self.submit("--array", "1-2")
        self.submit("--after", "1", "--nice", "-2", "--retries", "1")
        a, b = self.poll()
        self.launch(a)
        self.launch(b)
        self.finish(a)
        self.clock.return_value += 3000
        self.assertEqual(self.cmd("sprio", "3")[0]["age_points"], 0)
        self.finish(b)
        self.clock.return_value += 119
        self.assertEqual(self.cmd("sprio", "3")[0]["score"], 3)
        task, = self.poll()
        self.launch(task)
        self.clock.return_value += 3000
        self.finish(task, "FAILED")
        self.assertEqual(self.cmd("sprio", "3")[0]["score"], 2)
        self.clock.return_value += 60
        self.assertEqual(self.cmd("sprio", "3")[0]["score"], 3)

    def test_age_and_capacity_planner_choose_same_winner(self):
        self.submit("--project", "waiting")
        self.clock.return_value += 600
        self.submit("--project", "urgent", "--priority", "5")
        offers = [dict(name=p, hourly_usd=.1, capacity=CFG | dict(projects=[p]))
                  for p in ("waiting", "urgent")]
        config = dict(max_new_nodes=1, max_hourly_usd=.1, offers=offers)
        self.assertEqual(capacity.plan(self.q, config)["deploy"][0]["offer"], "urgent")
        self.cmd("priority-policy", "--age-minutes", "1", "--age-cap", "10")
        self.assertEqual(capacity.plan(self.q, config)["deploy"][0]["offer"], "waiting")
        self.assertEqual(self.cmd("sprio")[0]["project"], "waiting")
        self.node()
        self.assertEqual(self.poll()[0]["id"], 1)

    def test_legacy_queue_upgrade_and_key_replay(self):
        self.submit("--key", "stable", "--priority", "3")
        self.q.db.executescript("DROP TABLE task_priority; DROP TABLE priority_policy;")
        self.assertEqual(self.cmd("sprio")[0]["score"], 3)
        self.assertTrue(self.submit("--key", "stable", "--nice", "0", "--priority", "3")["duplicate"])
        self.assertEqual(self.cmd("priority-policy")["age_cap"], 0)

    def test_invalid_values_and_unknown_job_leave_queue_unchanged(self):
        self.submit()
        before = self.cmd("sprio")
        for opts in ((), ("--nice", "-21"), ("--nice", "20"), ("--priority", str(2**31))):
            with self.assertRaises(ValueError):
                self.cmd("renice", "1", *opts)
        for opts in (("--age-cap", "3"), ("--age-minutes", "-1", "--age-cap", "1"),
                     ("--disable-aging", "--age-minutes", "30")):
            with self.assertRaises(ValueError):
                self.cmd("priority-policy", *opts)
        with self.assertRaises(ValueError):
            self.cmd("renice", "800", "--priority", "1")
        self.assertEqual(self.cmd("sprio"), before)
        self.assertEqual(len(self.cmd("events")), 2)  # Initial resume and submit.

    def test_concurrent_polls_see_one_array_cap_and_same_order(self):
        for name in ("a", "b"):
            self.node(name)
        self.submit("--array", "1-6%2")
        self.cmd("renice", "6", "--nice", "-10")
        self.cmd("renice", "5", "--nice", "-5")

        def poll(name):
            with closing(Queue(self.root)) as queue:
                return [j["id"] for j in queue.poll(name, name*32, 1000)["jobs"]]
        with ThreadPoolExecutor(2) as pool:
            results = list(pool.map(poll, ("a", "b")))
        self.assertCountEqual(results, [[], [6, 5]])

    def test_sprio_table_and_temporary_maintenance_deferral(self):
        self.node()
        self.submit()
        out = io.StringIO()
        with redirect_stdout(out):
            run(arguments(["--state", str(self.root), "sprio"]))
        self.assertIn("AGE_POINTS", out.getvalue())
        self.assertIn("SCORE", out.getvalue())
        self.q.poll("a", "a" * 32, 1000)
        self.submit()
        self.cmd("maintenance", "schedule", "--node", "a")
        self.q.sql("UPDATE update_plans SET draining_until=1200")
        self.assertTrue(any("Draining" in reason for reason in self.cmd("explain", "2")["workers"]["a"]))
        self.assertEqual(capacity.plan(self.q, dict(max_new_nodes=0, max_hourly_usd=0))["covered"], 0)

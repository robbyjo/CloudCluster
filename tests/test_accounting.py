"""Synthetic, coordinator-only accounting fixtures. No processes or cloud calls."""
from contextlib import closing
import io
import json
import tempfile
from unittest import TestCase
from unittest.mock import patch

from cloudcluster import accounting
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit


CAPACITY = dict(cpus=4, memory_mb=4096, slots=2, gpu_ids=["0", "1"], gpu_type="",
                scratch_mb=0, reserve_mb=0, partitions=["default"], projects=[])


class Accounting(TestCase):
    def setUp(self):
        self.root = self.enterContext(tempfile.TemporaryDirectory())
        self.q = self.enterContext(closing(Queue(self.root, create=True)))
        self.clock = self.enterContext(patch("time.time", return_value=14400.0))
        self.q.register("w", CAPACITY)

    def cmd(self, *args):
        return run(arguments(["--state", self.root, "--json", *args]))

    def price(self, value):
        return self.cmd("accounting", "--node", "w", "--hourly-usd", str(value))

    def job(self, project="demo", cpus=1, gpus=0):
        with patch("sys.stdin", io.StringIO("echo private-payload\n")):
            spec = parse_submit(["--project", project, "-c", str(cpus), "--gpus", str(gpus), "-"])
        return self.q.submit(spec)["batch"], spec

    def attempt(self, task, start, end, status, number=1, *, assigned=None, legacy=False):
        job, spec = task
        when = start if assigned is None else assigned
        token = f"secret-{job}-{number}"
        with self.q.transaction():
            self.q.sql("""INSERT INTO attempts(token,job,number,node,assigned,launched,finished,outcome,gpu_ids)
                          VALUES(?,?,?,'w',?,?,?,?,'[]')""",
                       (token, job, number, when, start, end, status if end is not None else None))
            self.q.sql("UPDATE jobs SET status=?,attempt=?,node='w',token=?,gpu_ids='[]' WHERE id=?",
                       (status, number, token, job))
            if not legacy:
                accounting.assigned(self.q, job, "w", token, spec, CAPACITY, when)
        return token

    def test_retries_and_preemptions_are_distinct_and_rates_are_frozen(self):
        job = self.job(cpus=2, gpus=1)
        self.price(4)
        token = self.attempt(job, 100, 1000, "FAILED", assigned=50)
        self.price(8)
        accounting.assigned(self.q, job[0], "w", token, job[1], CAPACITY, 1000)
        self.attempt(job, 1000, 1900, "PREEMPTED", 2)
        self.attempt(job, 1900, 3700, "SUCCEEDED", 3)
        self.q.register("w", CAPACITY | dict(slots=4, cpus=8, gpu_ids=["0", "1", "2", "3"]))
        report = self.cmd("accounting", "--job", "1")
        self.assertEqual([r["hourly_usd"] for r in report["attempts"]], [4, 8, 8])
        totals = report["totals"]
        self.assertEqual(totals["attempts"], 3)
        self.assertEqual(totals["outcomes"], dict(FAILED=1, PREEMPTED=1, SUCCEEDED=1))
        self.assertEqual((totals["cpu_hours"], totals["gpu_hours"]), (2, 1))
        self.assertEqual((totals["reserved_seconds"], totals["charged_seconds"]), (3650, 3600))
        self.assertEqual(totals["estimated_usd"], 3.5)
        self.assertEqual(report["projects"]["demo"], totals)
        self.assertEqual(report["jobs"]["1"], dict(totals, project="demo"))
        self.assertNotIn("private-payload", json.dumps(report))
        self.assertNotIn("secret-", json.dumps(report))
        self.assertEqual(self.cmd("accounting"), report)

    def test_admission_uses_adjustment_and_freezes_price_before_launch(self):
        self.q.register("w", CAPACITY | dict(slots=1))
        self.q.set_hold("", "w")
        self.q.set_hold("")
        self.attempt(self.job("A"), 10800, 14400, "SUCCEEDED")
        first, _ = self.job("A")
        second, _ = self.job("B")
        self.assertEqual(self.cmd("sprio")[0]["id"], first)
        self.cmd("fairshare", "--max-points", "20")
        self.assertEqual(self.cmd("explain", str(first))["fairshare_points"], -20)
        self.assertEqual(self.cmd("sprio")[0]["id"], second)
        self.price(3)
        item, = self.q.poll("w", "a" * 32, 1000)["jobs"]
        self.assertEqual(item["id"], second)
        self.price(5)
        self.clock.return_value += 60
        self.assertTrue(self.q.begin("w", "a" * 32, item["token"]))
        self.clock.return_value += 1800
        row = self.cmd("accounting", "--job", str(second))["attempts"][0]
        self.assertEqual((row["reserved_seconds"], row["charged_seconds"]), (1860, 1800))
        self.assertEqual(row["estimated_usd"], 1.5)

    def test_opening_an_older_queue_keeps_usage_and_does_not_guess_historical_costs(self):
        self.attempt(self.job("A", cpus=2), 0, 3600, "FAILED")
        self.q.db.executescript("""DROP TABLE fairshare_policy; DROP TABLE project_shares;
                                  DROP TABLE node_rates; DROP TABLE attempt_rates;""")
        self.price(2)
        row = self.cmd("accounting")["attempts"][0]
        self.assertEqual((row["cpu_hours"], row["rate_source"], row["estimated_usd"]), (2, "legacy", None))
        self.assertEqual(self.cmd("fairshare")["max_points"], 0)

    def test_shared_node_costs_are_bounded_and_filters_do_not_reprice(self):
        self.price(7)
        self.attempt(self.job("A", cpus=3), 0, 7200, "SUCCEEDED")
        self.attempt(self.job("B", gpus=2), 3600, 10800, "TIMEOUT")
        report = self.cmd("accounting")
        # A uses 3/4 of hour one, B uses all of hour three. Hour two splits 3:4.
        self.assertAlmostEqual(report["totals"]["estimated_usd"], 5.25 + 7 + 7)
        for project, cost in (("A", 8.25), ("B", 11.0)):
            part = self.cmd("accounting", "--project", project, "--summary")
            self.assertNotIn("attempts", part)
            self.assertEqual(part["totals"], report["projects"][project])
            self.assertAlmostEqual(part["totals"]["estimated_usd"], cost)

    def test_unknown_or_old_prices_remain_visible_even_after_setting_a_new_price(self):
        self.attempt(self.job(), 0, 3600, "SUCCEEDED", legacy=True)
        self.attempt(self.job(), 3600, 7200, "LOST")
        self.price(0)
        self.attempt(self.job(), 7200, 10800, "SUCCEEDED")
        self.price(2)
        self.attempt(self.job(), 10800, None, "UNKNOWN")
        self.cmd("accounting", "--node", "w", "--clear-rate")
        report = self.cmd("accounting", "--node", "w")
        self.assertEqual(report["current_rate"]["rate_source"], "missing")
        self.assertEqual([r["rate_source"] for r in report["attempts"]],
                         ["legacy", "missing", "node_rate", "node_rate"])
        totals = report["totals"]
        self.assertEqual(totals["cpu_hours"], 4)
        self.assertEqual(totals["known_usd"], 1)
        self.assertIsNone(totals["estimated_usd"])
        self.assertEqual(totals["unpriced_seconds"], 7200)
        self.assertEqual(totals["missing_rate_attempts"], 2)
        self.assertEqual(report["jobs"]["3"]["estimated_usd"], 0)

    def test_managed_price_overrides_manual_price_and_survives_retirement(self):
        self.price(2)
        self.q.sql("""INSERT INTO cloud_bindings(node,instance_id,boot_disk_id,scope,offer,state,hourly_usd)
                      VALUES('w','100','101','test','offer','ACTIVE',6)""")
        with self.assertRaisesRegex(ValueError, "Managed"):
            self.price(1)
        self.attempt(self.job(), 100, 3700, "SUCCEEDED")
        self.q.sql("UPDATE cloud_bindings SET state='RETIRED',hourly_usd=12")
        row = self.cmd("accounting")["attempts"][0]
        self.assertEqual((row["rate_source"], row["hourly_usd"], row["estimated_usd"]),
                         ("cloud_binding", 6, 3))

    def test_rolling_share_clips_intervals_and_expires_finished_usage(self):
        self.attempt(self.job("A"), 7200, 12600, "PREEMPTED")
        self.attempt(self.job("B"), 10800, 12600, "FAILED")
        self.assertEqual(accounting.snapshot(self.q, 14400), {})
        out = self.cmd("fairshare", "--project", "A", "--share", "2",
                       "--window-hours", "1", "--max-points", "20")
        self.assertEqual(out["projects"]["A"]["cpu_hours"], .5)
        self.assertEqual(accounting.snapshot(self.q, 14400), {"A": -10, "B": -20})
        self.assertEqual(accounting.snapshot(self.q, 16200), {})
        self.cmd("fairshare", "--max-points", "0")
        self.assertEqual(accounting.snapshot(self.q, 14400), {})

    def test_unlaunched_and_stale_reservations_affect_scores_without_extra_charges(self):
        self.attempt(self.job("A"), None, 13000, "CANCELLED", assigned=12000)
        self.attempt(self.job("B", gpus=2), None, None, "ASSIGNED", assigned=12000)
        self.attempt(self.job("C", cpus=3), 10800, None, "RUNNING")
        out = self.cmd("fairshare", "--max-points", "14")
        self.assertEqual(out["projects"]["B"]["reserved_gpus"], 2)
        self.assertEqual(out["projects"]["C"]["reserved_cpus"], 3)
        self.assertEqual(accounting.snapshot(self.q, 14400), {"A": 0, "B": -14, "C": -12})
        totals = self.cmd("accounting")["totals"]
        self.assertEqual(totals["charged_seconds"], 3600)
        self.assertEqual(totals["gpu_hours"], 0)
        self.assertEqual(totals["cpu_hours"], 3)

    def test_invalid_policy_and_rates_leave_configuration_unchanged(self):
        for options in (("--share", "1"), ("--project", "A", "--share", "0"),
                        ("--window-hours", "0"), ("--window-hours", "8761"), ("--max-points", "-1")):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.cmd("fairshare", *options)
        for value in ("-1", "nan", "inf"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.price(value)
        with self.assertRaises(ValueError):
            self.cmd("accounting", "--hourly-usd", "2")
        self.assertEqual(self.cmd("fairshare")["max_points"], 0)
        self.assertEqual(self.cmd("accounting", "--node", "w")["current_rate"]["rate_source"], "missing")

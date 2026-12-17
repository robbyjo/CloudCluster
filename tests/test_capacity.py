"""Synthetic inventory only. No cloud authentication or worker processes."""
import io
import json
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import maintenance
from cloudcluster.capacity import plan
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit


NOW = 1_800_000_000
REMOTE = "11111111-1111-1111-1111-111111111111"
LOCAL = "22222222-2222-2222-2222-222222222222"
SECOND = "33333333-3333-3333-3333-333333333333"


def capacity(n=1, **options):
    return dict(provider="gcp", projects=[], partitions=["default"], slots=n, cpus=n,
                memory_mb=1024*n, scratch_mb=100*n, reserve_mb=30, gpu_ids=[], gpu_type="") | options


def offer(name, rate, n=1, *, spot=False, **options):
    return dict(name=name, hourly_usd=rate, capacity=capacity(n, **options), spot=spot)


class Planning(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.q = Queue(folder.name, create=True)
        self.addCleanup(self.q.close)
        self.q.set_hold("")
        self.enterContext(patch("time.time", return_value=NOW))
        self.enterContext(patch.object(maintenance, "boot_id", return_value=LOCAL))
        with patch("sys.stdin", io.StringIO("echo private-script\n")):
            self.spec = parse_submit(["-"])
        self.config = dict(max_new_nodes=5, max_hourly_usd=1.5, offers=[offer("small", 0.3)])

    def submit(self, n=1, **options):
        return self.q.submit(self.spec | {"indices": list(range(n))} | options)["batch"]

    def enroll(self, name="node", cfg=None, *, drained=False, **kwargs):
        self.q.register(name, cfg or capacity())
        self.q.set_hold("cost review" if drained else "", name)
        return self.poll(name, **kwargs)

    def poll(self, name="node", *, pending=0, boot=REMOTE, free=10000):
        report = dict(boot=boot, version="demo", pending=pending, hook=False)
        return self.q.poll(name, "f" * 32, free, report)

    def check(self, **overrides):
        before = self.q.db.total_changes
        settings = self.config | overrides
        result = plan(self.q, settings)
        self.assertEqual(result, plan(self.q, settings))
        self.assertEqual(before, self.q.db.total_changes)
        self.assertNotIn("private-script", json.dumps(result, allow_nan=False))
        self.assertEqual(result["eligible"], result["covered"] + result["proposed"] + result["unmet"])
        self.assertEqual(result["pending"], result["deferred"] + result["eligible"])
        self.assertLessEqual(result["added_hourly_usd"], settings["max_hourly_usd"])
        self.assertLessEqual(sum(x["count"] for x in result["deploy"]), settings["max_new_nodes"])
        return result

    def test_mix_beats_cheapest_unit_rate_and_avoids_empty_nodes(self):
        self.submit(7)
        offers = [offer("large", .59, 4), offer("medium", .43, 3), offer("single", .19)]
        result = self.check(offers=offers)
        self.assertEqual({"large": 4, "medium": 3}, {x["offer"]: x["tasks"] for x in result["deploy"]})
        self.assertEqual(1.02, result["added_hourly_usd"])
        self.assertEqual(0, result["unmet"])
        self.assertEqual(result, self.check(offers=offers[::-1]))
        self.assertFalse(result["search_pruned"])

    def test_money_and_count_caps_are_independent(self):
        self.submit(10)
        self.config["offers"] = [offer("x", .1)]
        self.assertEqual(3, self.check(max_hourly_usd=.3)["proposed"])
        self.assertEqual(2, self.check(max_hourly_usd=.299999)["proposed"])
        self.assertEqual(1, self.check(max_new_nodes=1)["proposed"])
        self.assertFalse(self.check(max_hourly_usd=0)["deploy"])
        self.assertEqual(10, self.check(max_new_nodes=0)["unmet"])

    def test_dependencies_and_global_array_cap_include_live_assignments(self):
        parent = self.submit(10, max_parallel=3)
        self.submit(10, after=[parent])
        self.enroll(cfg=capacity(2))
        self.assertEqual(2, len(self.q.active("node")))
        result = self.check()
        self.assertEqual((18, 17, 1), (result["pending"], result["deferred"], result["proposed"]))
        self.enroll("two", capacity(3), boot=SECOND)
        self.assertFalse(self.check()["deploy"])

    def test_reserves_and_busy_slots_accounted_once(self):
        self.submit(scratch_mb=80)
        item, = self.enroll(cfg=capacity(4), free=200)["jobs"]
        self.q.begin("node", "f"*32, item["token"])
        self.submit(3, scratch_mb=80)
        # 200 - 30 reserve - 80 commitment leaves 90, sufficient for one task.
        result = self.check()
        self.assertEqual((1, 2), (result["covered"], result["proposed"]))
        self.q.unknown("node", "f"*32, item["token"])
        self.assertEqual(result, self.check())
        self.q.cancel(item["id"])
        self.assertEqual(result, self.check())

    def test_high_priority_gpu_and_multi_resource_packing(self):
        self.submit(3)
        self.submit(2, priority=10, partition="accelerator", project="lab",
                    gpus=1, gpu_type="a100", cpus=2, memory_mb=5000, scratch_mb=200)
        gpu = dict(partitions=["accelerator"], projects=["lab"], gpu_ids=["0", "1"],
                   gpu_type="a100", memory_mb=10000)
        offers = [offer("large", 1.1, 4, **gpu), offer("small", .1, 4),
                  offer("wrong-gpu", .1, 4, **(gpu | {"gpu_type": "l4"})),
                  offer("wrong-project", .1, 4, **(gpu | {"projects": ["other"]})),
                  offer("too-small", .1, 4, **(gpu | {"memory_mb": 4000}))]
        result = self.check(offers=offers, max_new_nodes=1)
        self.assertEqual("large", result["deploy"][0]["offer"])
        self.assertEqual(2, result["proposed"])
        self.assertEqual(3, result["unmet"])
        self.assertEqual(5, self.check(offers=offers)["proposed"])

    def test_spot_only_for_explicitly_selected_projects(self):
        self.submit(project="normal")
        self.submit(project="restartable")
        self.config["offers"].append(offer("spot", .05, 10, spot=True, projects=["restartable"]))
        with self.assertRaisesRegex(ValueError, "Spot"):
            self.check()
        self.config["restart_tolerant_projects"] = ["restartable"]
        result = self.check()
        self.assertEqual(.35, result["added_hourly_usd"])
        self.assertEqual(["restartable"], next(x for x in result["deploy"] if x["spot"])["projects"])
        for projects in ([], ["restartable", "normal"]):
            with self.assertRaisesRegex(ValueError, "Spot"):
                self.check(offers=[offer("unsafe", .01, spot=True, projects=projects)])

    def test_holds_stale_reports_and_unavailable_workers(self):
        self.enroll()
        self.submit()
        self.assertEqual(1, self.check()["covered"])
        self.q.set_hold("manual", "node")
        self.assertEqual(0, self.check()["covered"])
        self.q.set_hold("", "node")
        self.q.sql("INSERT INTO failures VALUES('node','default','default',3)")
        self.assertEqual(0, self.check()["covered"])
        self.q.reset_failures("node", "default", "default")
        self.q.sql("UPDATE nodes SET seen=?", (NOW - 200,))
        self.assertEqual(0, self.check()["covered"])
        self.q.set_hold("cluster hold")
        result = self.check()
        self.assertTrue(result["cluster_held"])
        self.assertFalse(result["deploy"])
        self.assertEqual(1, result["deferred"])

    def test_capacity_is_reused_across_batches_and_specialist_nodes_first(self):
        self.enroll("general", capacity(2))
        self.enroll("special", capacity(2, projects=["a"]), boot=SECOND)
        self.submit(project="a")
        self.submit(project="a")
        self.submit(2, project="b")
        self.assertEqual(4, self.check()["covered"])

    def manage(self):
        self.config.update(managed_nodes={"node": {"idle_since": NOW-600}}, idle_grace_seconds=600)

    def test_idle_candidates_require_explicit_management_and_grace(self):
        self.enroll()
        self.assertFalse(self.check()["decommission"])
        self.manage()
        self.assertEqual([{"node": "node"}], self.check()["decommission"])
        self.assertFalse(self.check(idle_grace_seconds=601)["decommission"])
        self.q.set_hold("operator drain", "node")
        self.assertEqual([{"node": "node"}], self.check()["decommission"])
        self.q.set_hold("cluster repair")
        self.assertFalse(self.check()["decommission"])
        self.q.set_hold("")
        self.submit()
        self.assertFalse(self.check()["decommission"])

    def test_active_or_recent_attempt_overrides_stale_idle_inventory(self):
        self.manage()
        self.submit()
        self.enroll()
        self.q.set_hold("drained", "node")
        self.assertFalse(self.check()["decommission"])
        self.q.cancel(1)
        self.assertFalse(self.check()["decommission"])

    def test_unhealthy_or_unverified_worker_is_not_an_idle_candidate(self):
        self.manage()
        self.enroll(free=0)
        self.assertFalse(self.check()["decommission"])
        self.q.poll("node", "f"*32, 10000)
        self.assertFalse(self.check()["decommission"])
        self.poll()
        self.q.sql("INSERT INTO failures VALUES('node','default','default',3)")
        self.assertFalse(self.check()["decommission"])
        self.q.reset_failures("node", "default", "default")
        self.q.sql("UPDATE nodes SET seen=0")
        self.assertFalse(self.check()["decommission"])

    def test_large_array_does_not_exceed_worker_limit(self):
        self.submit(10000, max_parallel=2000)
        result = self.check(max_new_nodes=9, max_hourly_usd=10, offers=[offer("nodes", 1, 64)])
        self.assertEqual(8000, result["deferred"])
        self.assertEqual(9*64, result["proposed"])
        self.assertEqual(2000-9*64, result["unmet"])

    def test_tie_prefers_fewer_nodes_and_stable_offer_name(self):
        self.submit(4)
        result = self.check(offers=[offer("z", .5, 4), offer("a", .5, 4), offer("pair", .25, 2)])
        self.assertEqual(["a"], [x["offer"] for x in result["deploy"]])

    def test_pending_returns_maintenance_aliases_and_local_workers_retained(self):
        self.manage()
        self.enroll(pending=1)
        self.assertFalse(self.check()["decommission"])
        self.poll(boot=LOCAL)
        self.assertFalse(self.check()["decommission"])
        self.poll()
        maintenance.start(self.q, "node", "update")
        self.assertFalse(self.check()["decommission"])
        self.enroll("alias")
        self.submit()
        self.assertEqual(0, self.check()["covered"])
        self.assertFalse(self.check()["decommission"])

    def test_reject_incomplete_prices_and_ambiguous_offers(self):
        for invalid in (True, -1, float("inf"), float("nan"), "0.1", None):
            with self.assertRaises(ValueError):
                self.check(max_hourly_usd=invalid)
            with self.assertRaises(ValueError):
                self.check(offers=[offer("x", invalid)])
        for values in ([offer("x", 1), offer("x", 2)], [offer("x", 1, gpu_ids=["0", "0"])],
                       [offer("x", 1, cpus=0)], [offer("x", 1, partitions=[])], [{}]):
            with self.assertRaises(ValueError):
                self.check(offers=values)

    def test_existing_read_transaction_remains_open(self):
        self.q.sql("BEGIN")
        self.check()
        self.assertTrue(self.q.db.in_transaction)
        self.q.db.rollback()

"""Synthetic queue heartbeats and a mock GCP adapter. No cloud operations."""
import io
import json
import tempfile
import unittest
from unittest.mock import Mock, patch

from cloudcluster import maintenance, storage
from cloudcluster.cloud_gcp import GCP
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit


NODE, DATA, NEW = "lab-w1", "lab-cache", "lab-scratch"
CONFIG = dict(prefix="lab", storage_rates={"pd-balanced": 0.1, "pd-standard": 0.04, "pd-ssd": 0.17},
              max_storage_gb=100, max_storage_monthly_usd=10)
WORKER = dict(provider="gcp", cpus=2, slots=1, memory_mb=2048, scratch_mb=0, reserve_mb=0,
              gpu_ids=[], gpu_type="", partitions=["default"], projects=[])
BOOT = "20000000-0000-0000-0000-000000000002"
LOCAL = "10000000-0000-0000-0000-000000000001"


class Storage(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.q = Queue(tmp.name, create=True)
        self.addCleanup(self.q.close)
        self.q.register(NODE, WORKER)
        self.q.set_hold("")
        self.q.set_hold("storage", NODE)
        fake = patch.object(maintenance, "boot_id", return_value=LOCAL)
        fake.start()
        self.addCleanup(fake.stop)
        self.heartbeat()
        self.provider = Mock(spec=GCP)
        self.worker = dict(name=NODE, instance_id="123", status="RUNNING",
                           boot_disk=NODE + "-boot", attached=[NODE + "-boot", DATA])
        self.boot = dict(name=NODE + "-boot", workers=[NODE], boot=True,
                         disk_type="pd-balanced", disk_id="31", size_gb=20)
        self.data = dict(name=DATA, disk_id="32", owner=NODE, instance_id="123", workers=[NODE],
                         boot=False, disk_type="pd-ssd", size_gb=20)
        self.orphan = dict(name="lab-old", disk_id="33", workers=[], boot=False,
                           disk_type="pd-standard", size_gb=10)
        self.inventory = dict(workers=[self.worker], disks=[self.boot, self.data, self.orphan])

    def heartbeat(self, pending=0, boot=BOOT):
        return self.q.poll(NODE, "a" * 32, 1000, dict(boot=boot, version="1", hook=False, pending=pending))

    def change(self, action="add", disk=NEW, config=CONFIG, **kwargs):
        if action != "delete":
            kwargs.setdefault("node", NODE)
        if action == "add":
            kwargs.setdefault("size_gb", 50)
        return storage.change(self.q, self.provider, self.inventory, config,
                              action=action, disk=disk, **kwargs)

    def test_advisory_includes_every_disk_and_selects_cheapest(self):
        plan = self.change()
        json.dumps(plan, allow_nan=False)
        self.assertFalse(plan["executed"])
        self.assertEqual(plan["disk_type"], "pd-standard")
        self.assertEqual(plan["monthly_usd_per_gb"], 0.04)
        self.assertEqual(plan["max_storage_gb"], CONFIG["max_storage_gb"])
        self.assertEqual(plan["before"], dict(storage_gb=50, storage_monthly_usd=5.8))
        self.assertEqual(plan["after"], dict(storage_gb=100, storage_monthly_usd=7.8))
        self.assertEqual(plan["before"], storage.usage(self.inventory, CONFIG))
        self.assertEqual(self.provider.mock_calls, [])

    def test_both_caps_and_aggregate_boot_budget(self):
        with self.assertRaisesRegex(ValueError, "max_storage_gb"):
            self.change(size_gb=51, execute=True)
        with self.assertRaisesRegex(ValueError, "max_storage_monthly_usd"):
            self.change(disk_type="pd-ssd", execute=True)
        self.assertEqual(storage.check_growth(self.inventory, CONFIG, 42)["storage_monthly_usd"], 10)
        with self.assertRaisesRegex(ValueError, "max_storage_monthly_usd"):
            storage.check_growth(self.inventory, CONFIG, 43)
        self.assertEqual(self.provider.mock_calls, [])

    def test_missing_malformed_and_unpriced_inventory_block_changes(self):
        for rates in ({}, {"pd-balanced": 0.1}, {"pd-ssd": float("nan")},
                      {"pd-standard": -2}, {"pd-ssd": True}, {"other": 1}):
            with self.subTest(rates=rates), self.assertRaises(ValueError):
                self.change(config=CONFIG | dict(storage_rates=rates), execute=True)
        self.inventory["disks"].append(self.orphan.copy())
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.change(execute=True)
        self.assertEqual(self.provider.mock_calls, [])

    def test_add_and_grow_bind_instance_and_disk_ids_without_changing_hold(self):
        self.provider.add_disk.return_value = {"disk_id": "44"}
        self.provider.resize_disk.return_value = {"size_gb": 40}
        plan = self.change(size_gb=40, disk_type="pd-balanced", execute=True)
        self.assertTrue(plan["executed"])
        self.assertEqual(plan["result"]["disk_id"], "44")
        self.provider.add_disk.assert_called_once_with(NODE, "123", NEW, 40, disk_type="pd-balanced")
        grown = self.change("grow", DATA, size_gb=40, disk_id="32", execute=True)
        self.assertEqual(grown["delta_gb"], 20)
        self.assertEqual(grown["after"], dict(storage_gb=70, storage_monthly_usd=9.2))
        self.provider.resize_disk.assert_called_once_with(NODE, "123", DATA, "32", 40)
        self.assertEqual(self.q.one("SELECT hold FROM nodes")[0], "storage")

    def test_ambiguous_provider_failure_is_never_retried_or_rolled_back(self):
        self.provider.add_disk.side_effect = RuntimeError("connection lost")
        with self.assertRaisesRegex(RuntimeError, "connection lost"):
            self.change(execute=True)
        self.assertEqual(len(self.provider.mock_calls), 1)
        self.assertEqual(self.q.one("SELECT hold FROM nodes")[0], "storage")

    def test_detach_and_delete_are_separate_and_allowed_over_cap(self):
        config = CONFIG | dict(max_storage_gb=0, max_storage_monthly_usd=0)
        detach = dict(action="detach", disk=DATA, disk_id="32", config=config)
        delete = dict(action="delete", disk="lab-old", disk_id="33", config=config)
        self.assertEqual(self.change(**detach)["requirements"], ["unmounted"])
        self.assertEqual(self.change(**delete)["requirements"], ["confirm_delete"])
        for args in (detach, delete):
            with self.assertRaisesRegex(ValueError, "confirmation"):
                self.change(**args, execute=True)
        self.assertEqual(self.provider.mock_calls, [])
        kept = self.change(**detach, unmounted=True, execute=True)
        self.assertEqual(kept["after"], kept["before"])
        self.provider.remove_disk.assert_called_once_with(NODE, "123", DATA, "32", unmounted=True, delete=False)
        removed = self.change(**delete, confirm_delete=True, execute=True)
        self.assertEqual(removed["delta_monthly_usd"], -0.4)
        self.provider.delete_disk.assert_called_once_with("lab-old", "33", confirmed=True)

    def test_invalid_changes_and_mismatched_ownership_fail_closed(self):
        for args in [dict(disk=DATA), dict(disk="other-team"), dict(disk="lab-next-boot"),
                     dict(execute="yes"), dict(size_gb=9), dict(disk_type="external"),
                     dict(action="grow", disk=DATA, size_gb=20, disk_id="32"),
                     dict(action="grow", disk=DATA, size_gb=30, disk_id="999"),
                     dict(action="detach", disk=DATA, unmounted=True),
                     dict(action="detach", disk=NODE + "-boot", disk_id="31", unmounted=True),
                     dict(action="delete", disk=DATA, disk_id="32", confirm_delete=True)]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                self.change(**(dict(execute=True) | args))
        for mutated in (dict(instance_id="456"), dict(owner="lab-b"), dict(workers=[NODE, "lab-b"])):
            with patch.dict(self.data, mutated), self.assertRaises(ValueError):
                self.change("detach", DATA, disk_id="32", unmounted=True, execute=True)
        self.orphan["boot"] = True
        with self.assertRaisesRegex(ValueError, "Retained"):
            self.change("delete", "lab-old", disk_id="33", confirm_delete=True, execute=True)
        self.assertEqual(self.provider.mock_calls, [])

    def test_no_new_work_or_unacknowledged_returns(self):
        self.heartbeat(pending=1)
        with self.assertRaisesRegex(ValueError, "pending returns"):
            self.change(execute=True)
        self.heartbeat()
        self.q.sql("UPDATE worker_reports SET seen=0")
        with self.assertRaisesRegex(ValueError, "fresh"):
            self.change(execute=True)
        self.heartbeat()
        self.q.set_hold("", NODE)
        with self.assertRaisesRegex(ValueError, "drained"):
            self.change(execute=True)
        with patch("sys.stdin", io.StringIO("echo fixture\n")):
            self.q.submit(parse_submit(["-"]))
        self.assertTrue(self.heartbeat()["jobs"])
        self.q.set_hold("waiting", NODE)
        with self.assertRaisesRegex(ValueError, "idle"):
            self.change(execute=True)
        self.q.cancel(1)
        self.q.sql("UPDATE worker_reports SET seen=seen-1")
        with self.assertRaisesRegex(ValueError, "heartbeat after"):
            self.change(execute=True)
        self.heartbeat()
        self.assertFalse(self.change()["executed"])
        self.assertEqual(self.provider.mock_calls, [])

    def test_maintenance_is_not_a_storage_drain(self):
        maintenance.start(self.q, NODE, "patch")
        with self.assertRaisesRegex(ValueError, "maintenance"):
            self.change(execute=True)
        self.assertEqual(self.provider.mock_calls, [])

    def test_stop_and_boot_mismatch_are_not_idle_evidence(self):
        with patch.dict(self.worker, status="TERMINATED"), self.assertRaisesRegex(ValueError, "running"):
            self.change(execute=True)
        self.heartbeat(boot=LOCAL)
        with self.assertRaisesRegex(ValueError, "distinct"):
            self.change(execute=True)
        self.assertEqual(self.provider.mock_calls, [])

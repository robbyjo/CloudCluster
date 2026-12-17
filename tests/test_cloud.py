"""Run the cloud CLI with a real disposable queue and a simulated GCP control plane."""
from contextlib import closing
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import fleet, maintenance
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit

EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


class Changes(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.q = self.enterContext(closing(Queue(self.root, create=True)))
        self.q.set_hold("")
        self.cfg = json.loads((EXAMPLES / "gcp-capacity.json").read_text())
        self.cfg.update(allow_changes=True)
        self.file = self.root / "config.json"
        self.inventory = dict(workers=[], disks=[])
        self.provider = self.enterContext(patch("cloudcluster.cloud.cloud_gcp.GCP")).return_value
        self.provider.inventory.return_value = self.inventory
        self.provider.create_worker.side_effect = self.create
        self.enterContext(patch.object(maintenance, "boot_id", return_value="1"*32))
        self.clock = self.enterContext(patch("time.time", return_value=1800000000))

    def command(self, *args):
        self.file.write_text(json.dumps(self.cfg))
        return run(arguments(["--state", str(self.root), "cloud", "--config", str(self.file), *args]))

    def create(self, name, machine, image, size, *, spot, disposable_boot):
        self.assertFalse(self.q.db.in_transaction)
        self.assertEqual(fleet.pending(self.q)["action"], "add-node")
        self.name = name
        vm = dict(name=name, instance_id="88", boot_id="89", boot_gb=size, boot_disk=name+"-boot",
                  status="RUNNING", machine_type=machine, spot=spot, disposable_boot=disposable_boot,
                  attached=[name+"-boot"], protected=False)
        self.inventory["workers"].append(vm)
        self.inventory["disks"].append(dict(name=name+"-boot", disk_id="89", disk_type="pd-balanced",
                                            boot=True, workers=[name], size_gb=size))
        return vm

    def poll(self, uid="88", pending=0, free=10000):
        report = dict(boot="2"*32, hook=False, version="demo", instance_id=uid, pending=pending)
        return self.q.poll(self.name, "a"*32, free, report)

    def add(self):
        self.command("add-node", "--offer", "small", "--execute")
        self.poll()

    def submit(self):
        with patch("sys.stdin", io.StringIO("echo mock\n")):
            self.q.submit(parse_submit(["--project", "demo", "-"]))

    def test_queue_driven_spot_and_guarded_enrollment(self):
        self.submit()
        self.assertEqual(self.command("sync")["offer"], "spot-small")
        self.provider.create_worker.assert_not_called()
        self.assertTrue(self.command("sync", "--execute")["result"]["spot"])
        self.assertEqual(self.command("sync", "--execute")["action"], "none")
        self.provider.create_worker.assert_called_once()
        with self.assertRaises(ValueError):
            self.q.set_hold("", self.name)
        with self.assertRaises(ValueError):
            self.poll("1234")
        self.assertFalse(self.poll(free=10)["jobs"])
        self.assertEqual(len(self.poll()["jobs"]), 1)
        self.assertEqual(self.command("plan")["current_hourly_usd"], .035)
        self.q.set_hold("manual drain", self.name)
        with self.assertRaises(ValueError):
            self.command("remove-node", "--node", self.name, "--instance-id", "88", "--execute")
        self.provider.remove_worker.assert_not_called()

    def test_retirement_holds_through_mutation_and_keeps_history(self):
        self.add()
        self.assertEqual(self.command("sync", "--retire-idle")["action"], "none")
        self.clock.return_value += 1900
        self.poll()
        def remove(node, instance_id, **settings):
            self.assertTrue(settings["drained"])
            self.assertFalse(settings["delete_boot"])
            self.assertEqual(settings["expected_boot_id"], "89")
            with self.assertRaises(ValueError):
                self.q.set_hold("", node)
            self.assertFalse(self.q.db.in_transaction)
            return dict(removed=True)
        self.provider.remove_worker.side_effect = remove
        self.command("sync", "--retire-idle", "--execute")
        self.provider.remove_worker.assert_called_once()
        self.assertEqual(fleet.binding(self.q, self.name)["state"], "RETIRED")
        with self.assertRaises(ValueError):
            self.poll()
        with self.assertRaises(ValueError):
            self.q.set_hold("", self.name)

    def test_manual_drain_and_wrong_instance_are_never_retired_automatically(self):
        self.add()
        self.q.set_hold("protect", self.name)
        self.clock.return_value += 1900
        self.poll()
        self.assertEqual(self.command("sync", "--retire-idle")["action"], "none")
        self.inventory["workers"][0]["instance_id"] = "33"
        with self.assertRaises(ValueError):
            self.command("remove-node", "--node", self.name, "--instance-id", "33", "--execute")
        self.provider.remove_worker.assert_not_called()

    def test_enforced_global_caps_and_no_change_from_offline_inventory(self):
        self.submit()
        snapshot = str(EXAMPLES / "empty-inventory.json")
        self.assertEqual(self.command("--inventory", snapshot, "plan")["proposed"], 1)
        with self.assertRaises(ValueError):
            self.command("--inventory", snapshot, "sync", "--execute")
        self.cfg["allow_changes"] = False
        with self.assertRaises(ValueError):
            self.command("sync", "--execute")
        self.provider.inventory.assert_not_called()
        self.cfg.update(allow_changes=True, max_storage_gb=19)
        self.assertEqual(self.command("sync", "--execute")["action"], "none")
        self.cfg.update(max_storage_gb=40, max_hourly_usd=.034)
        self.assertEqual(self.command("sync", "--execute")["action"], "none")
        self.provider.create_worker.assert_not_called()
        self.cfg.update(max_hourly_usd=.09)
        self.add()
        with self.assertRaises(ValueError):
            self.command("add-node", "--offer", "small", "--execute")

    def test_timeout_then_reconciliation_does_not_provision_twice(self):
        def timeout(*args, **kwargs):
            self.create(*args, **kwargs)
            raise RuntimeError("lost reply")
        self.provider.create_worker.side_effect = timeout
        with self.assertRaisesRegex(ValueError, "pending cloud change"):
            self.command("add-node", "--offer", "small", "--execute")
        with self.assertRaises(ValueError):
            self.command("add-node", "--offer", "small", "--execute")
        with self.assertRaises(ValueError):
            maintenance.start(self.q, "", "upgrade")
        self.command("reconcile", "1", "--confirm-checked", "--reason", "matched VM")
        self.assertTrue(self.poll()["hold"])
        self.provider.create_worker.assert_called_once()
        self.assertIsNone(fleet.pending(self.q))

    def test_disk_preflight_requires_idle_owned_worker(self):
        self.add()
        data = ["disk", "add", "ccq-demo-data", "--size-gb", "10", "--node", self.name]
        with self.assertRaises(ValueError):
            self.command(*data, "--execute")
        self.q.set_hold("storage window", self.name)
        self.assertEqual(self.command(*data)["disk_type"], "pd-standard")
        self.provider.add_disk.return_value = dict(disk_id="999")
        self.assertTrue(self.command(*data, "--execute")["executed"])
        self.provider.add_disk.assert_called_once()
        self.inventory["workers"][0]["boot_id"] = "1234"
        with self.assertRaises(ValueError):
            self.command(*data, "--execute")
        self.assertIsNone(fleet.pending(self.q))

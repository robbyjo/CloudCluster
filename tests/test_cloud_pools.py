"""Portable pool control with real CLI parsing and synthetic provider responses."""
from contextlib import closing
from copy import deepcopy
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import cli, cloud, fleet, maintenance, spec
from cloudcluster.queue import Queue


EXAMPLES = Path(__file__).resolve().parents[1] / "examples"
IDS = {
    "gcp": ("110", "120"),
    "aws": ("i-0123456789abcdef0", "vol-0123456789abcdef0"),
    "azure": ("11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222"),
    "oci": ("ocid1.instance.oc1.iad.demo", "ocid1.bootvolume.oc1.iad.demo"),
}


class Pools(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.q = self.enterContext(closing(Queue(self.root / "state", create=True)))
        self.q.set_hold("")
        self.clock = self.enterContext(patch("time.time", return_value=1700000000))
        self.enterContext(patch.object(maintenance, "boot_id", return_value="11111111-1111-4111-8111-111111111110"))
        self.pools = {}
        self.guests = {}
        for index, (kind, ids) in enumerate(IDS.items()):
            cfg = json.loads((EXAMPLES / (kind + "-capacity.json")).read_text())
            self.assertFalse(cfg["allow_changes"])
            cfg.update(allow_changes=True, idle_grace_seconds=120)
            adapter = cloud._provider(cfg)
            inventory = dict(workers=[], disks=[])
            adapter.inventory = lambda inv=inventory: deepcopy(inv)
            adapter.create_worker = self.creator(kind, ids, inventory, index)
            adapter.remove_worker = self.remover(inventory)
            self.pools[kind] = cfg, adapter, inventory

    def creator(self, kind, ids, inventory, index):
        def create(name, machine, image, size, *, spot, disposable_boot):
            self.assertFalse(self.q.db.in_transaction)
            self.assertEqual(fleet.pending(self.q)["action"], "add-node")
            n = len(inventory["workers"])
            i, d = ids if not n else (str(110+n), str(120+n))
            disk = name + "-boot"
            self.guests[name] = dict(pending=0, boot=str(index+n+2)*32, instance_id=i, hook=False, version="test")
            vm = dict(name=name, instance_id=i, status="RUNNING", spot=spot,
                      machine_type=machine, boot_disk=disk, boot_id=d, attached=[disk],
                      protected=False, boot_gb=size, disposable_boot=disposable_boot)
            inventory["workers"].append(vm)
            inventory["disks"].append(dict(name=disk, disk_id=d, size_gb=size, workers=[name],
                                           disk_type=cloud.storage.BOOT_TYPES[kind], owner=name, boot=True))
            return deepcopy(vm)
        return create

    def remover(self, inventory):
        def remove(name, instance_id, *, drained, expected_boot_id, delete_boot):
            self.assertFalse(self.q.db.in_transaction)
            self.assertTrue(drained)
            self.assertFalse(delete_boot)
            self.assertTrue(self.q.one("SELECT hold FROM nodes WHERE name=?", name)[0])
            vm = next(v for v in inventory["workers"] if v["name"] == name)
            self.assertEqual((instance_id, expected_boot_id), (vm["instance_id"], vm["boot_id"]))
            inventory["workers"].remove(vm)
            for disk in inventory["disks"]:
                if disk["disk_id"] == expected_boot_id:
                    disk.update(workers=[])
            return dict(name=name, removed=True, boot_deleted=False)
        return remove

    def run_cli(self, *cmd, kind="gcp", offline=False):
        cfg, adapter, _ = self.pools[kind]
        path = self.root / "cfg.json"
        path.write_text(json.dumps(cfg))
        argv = ["--state", str(self.q.root), "cloud", "--config", str(path)]
        if offline:
            argv.extend(["--inventory", str(EXAMPLES / "empty-inventory.json")])
            return cli.run(cli.arguments(argv + list(cmd)))
        with patch.object(cloud, "_provider", return_value=adapter):
            return cli.run(cli.arguments(argv + list(cmd)))

    def poll(self, name, **changes):
        return self.q.poll(name, "a"*32, 12000, self.guests[name] | changes)

    def spawn(self, *cmd, kind="gcp"):
        name = self.run_cli("spawn", *cmd, "--execute", kind=kind)["result"]["name"]
        self.assertEqual(fleet.binding(self.q, name)["state"], "JOINING")
        self.poll(name)
        self.assertEqual(fleet.binding(self.q, name)["state"], "ACTIVE")
        return name

    def test_one_shared_queue_four_isolated_scopes_and_idempotent_requests(self):
        for kind in IDS:
            plan = self.run_cli("spawn", kind=kind, offline=True)
            self.assertFalse(plan["spot"])
            with self.assertRaises(ValueError):
                self.run_cli("spawn", "--execute", kind=kind, offline=True)
            name = self.spawn("--key", "run1", kind=kind)
            node = self.q.one("SELECT config FROM nodes WHERE name=?", name)
            self.assertEqual(json.loads(node[0])["provider"], kind)
            again = self.run_cli("spawn", "--key", "run1", "--execute", kind=kind)
            self.assertTrue(again["duplicate"])
            self.assertEqual(again["node"], name)
            with self.assertRaisesRegex(ValueError, "another offer"):
                self.run_cli("spawn", "--key", "run1", "--offer", "small", "--execute", kind=kind)
            self.assertEqual(self.run_cli("plan", kind=kind)["managed_count"], 1)
        self.assertEqual(len(self.guests), 4)
        self.clock.return_value += 120
        for kind in IDS:
            name = self.run_cli("reap", "--execute", kind=kind)["result"]["name"]
            self.assertEqual(fleet.binding(self.q, name)["state"], "RETIRED")
            self.assertGreater(self.run_cli("plan", kind=kind)["storage_monthly_usd"], 0)
            self.assertEqual(self.run_cli("spawn", "--key", "run1", "--execute", kind=kind)["state"], "RETIRED")
        self.assertEqual(self.q.one("SELECT count(*) FROM cloud_changes")[0], 8)

    def test_reap_never_buys_and_never_removes_a_manual_worker(self):
        with patch("sys.stdin", io.StringIO("true\n")):
            self.q.submit(spec.parse_submit(["--project", "demo", "-"]))
        self.assertEqual(self.run_cli("sync")["action"], "add-node")
        self.assertEqual(self.run_cli("reap", "--execute")["action"], "none")
        self.assertFalse(self.guests)
        cfg = self.pools["gcp"][0]
        resources = cloud.capacity._offers(cfg)["small"][2]
        self.q.register("external", dict(resources, provider="gcp", projects=["other"]))
        self.q.set_hold("", "external")
        self.guests["external"] = dict(pending=0, boot="7"*32, hook=False, version="v")
        self.poll("external")
        self.clock.return_value += 120
        self.assertEqual(self.run_cli("reap", "--execute")["action"], "none")
        self.assertFalse(self.run_cli("changes"))

    def test_cheapest_offer_uses_boot_cost_and_respects_floor_on_retirement(self):
        cfg = self.pools["gcp"][0]
        cfg.update(min_idle_nodes=1, min_nodes=1)
        cfg["offers"].append(dict(cfg["offers"][0], name="more-boot", boot_gb=100, hourly_usd=.089))
        self.assertEqual(self.run_cli("spawn")["offer"], "small")
        first = self.spawn()
        second = self.spawn("--offer", "more-boot")
        self.clock.return_value += 119
        self.assertEqual(self.run_cli("reap")["action"], "none")
        self.clock.return_value += 1
        self.assertEqual(self.run_cli("reap")["node"], first)
        cfg["min_nodes"] = 2
        self.assertEqual(self.run_cli("reap")["action"], "none")
        cfg["min_nodes"] = 0
        self.assertEqual(self.run_cli("reap", "--execute")["result"]["name"], first)
        self.assertEqual(self.run_cli("reap")["action"], "none")
        self.assertEqual(fleet.binding(self.q, second)["state"], "ACTIVE")

    def test_clock_restarts_after_busy_pending_return_or_reboot(self):
        worker = self.spawn()
        for flag in (dict(busy=True), dict(pending=1)):
            self.clock.return_value += 120
            self.poll(worker, **flag)
            self.assertEqual(self.run_cli("reap")["action"], "none")
            self.poll(worker)
            self.assertEqual(self.run_cli("reap")["action"], "none")
        self.clock.return_value += 120
        self.poll(worker, boot="6"*32)
        self.assertEqual(self.run_cli("reap")["action"], "none")
        self.clock.return_value += 120
        self.assertEqual(self.run_cli("reap")["action"], "remove-node")
        self.clock.return_value += 61
        self.assertEqual(self.run_cli("reap")["action"], "none")

    def test_disabled_or_invalid_policy_and_budget_protection(self):
        cfg = self.pools["gcp"][0]
        self.spawn()
        self.clock.return_value += 120
        cfg["idle_action"] = "keep"
        self.assertEqual(self.run_cli("reap", "--execute")["action"], "none")
        self.assertEqual(self.run_cli("sync", "--retire-idle")["action"], "none")
        cfg.pop("idle_action")
        self.assertEqual(self.run_cli("reap")["action"], "none")
        self.assertEqual(self.run_cli("sync", "--retire-idle")["action"], "remove-node")
        cfg["idle_action"] = "remove"
        for key, bad in (("idle_grace_seconds", 0), ("idle_grace_seconds", True), ("idle_action", "reboot"),
                         ("min_idle_nodes", 10), ("min_nodes", -1), ("min_nodes", False)):
            original = cfg[key]
            cfg[key] = bad
            with self.assertRaises(ValueError):
                self.run_cli("reap", "--execute")
            cfg[key] = original
        cfg["max_storage_gb"] = 20
        with self.assertRaises(ValueError):
            self.run_cli("spawn", "--execute")
        self.q.set_hold("maintenance")
        self.assertEqual(self.run_cli("reap", "--execute")["action"], "none")
        self.assertEqual(len(self.run_cli("changes")), 1)

    def test_lost_create_response_cannot_buy_twice_even_after_reconciliation(self):
        adapter = self.pools["aws"][1]
        create = adapter.create_worker

        def timeout(*args, **kwargs):
            create(*args, **kwargs)
            raise RuntimeError("response dropped")

        adapter.create_worker = timeout
        for _ in range(2):
            with self.assertRaisesRegex(ValueError, "cloud change"):
                self.run_cli("spawn", "--key", "once", "--execute", kind="aws")
        self.run_cli("reconcile", "1", "--confirm-checked", "--reason", "confirmed", kind="aws")
        self.assertTrue(self.run_cli("spawn", "--key", "once", "--execute", kind="aws")["duplicate"])
        self.assertEqual(len(self.guests), 1)

    def test_wrong_pool_and_unsupported_disk_changes_never_mutate(self):
        self.spawn(kind="aws")
        cfg, _, _ = self.pools["aws"]
        cfg["project"] = "999999999999"
        with self.assertRaisesRegex(ValueError, "Unrecognized"):
            self.run_cli("reap", "--execute", kind="aws")
        for kind in ("aws", "azure", "oci"):
            with self.assertRaisesRegex(ValueError, "data disk"):
                self.run_cli("disk", "add", "demo", "--execute", kind=kind)

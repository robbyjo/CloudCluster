"""OCI lifecycle tests. All CLI responses come from a compartment in memory."""
from contextlib import closing
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import storage
from cloudcluster.cli import arguments, run
from cloudcluster.cloud_oci import OCI
from cloudcluster.queue import Queue


PROFILE = Path(__file__).resolve().parents[1] / "examples/oci-capacity.json"
IID = "ocid1.instance.oc1.iad.worker1"
BID = "ocid1.bootvolume.oc1.iad.boot1"
DID = "ocid1.volume.oc1.iad.block1"
NAME = "ccq-oci-demo-worker"


class Compartment:
    def __init__(self, cfg):
        self.cfg = cfg
        self.location = {"availability-domain": cfg["zone"], "compartment-id": cfg["project"]}
        self.subnet = dict(self.location, id=cfg["subnet_id"]) | {
            "prohibit-public-ip-on-vnic": True, "lifecycle-state": "AVAILABLE"}
        self.image = dict(self.location, id=cfg["offers"][0]["image"]) | {"lifecycle-state": "AVAILABLE"}
        self.rows = {k: [] for k in ("instance", "boot-volume", "volume-attachment", "boot-volume-attachment")}
        self.rows.update(image=[self.image], subnet=[self.subnet])
        self.commands, self.writes = [], []
        self.fault = None
        self.attaching = False
        self.after_terminate = None
        self.public = None

    def __call__(self, cmd, *, capture_output, text, timeout, check):
        assert check and capture_output and text and timeout > 0 and cmd[0] == "oci"
        resource, action = cmd[2:4]
        expected = {"boot-volume": "bv", "volume": "bv", "subnet": "network"}.get(resource, "compute")
        assert cmd[1] == expected
        self.commands.append(cmd)

        def value(flag):
            return cmd[cmd.index("--" + flag) + 1]

        def response(data, **attrs):
            return subprocess.CompletedProcess(cmd, 0, json.dumps(dict(data=data, **attrs)))

        assert value("region") == self.cfg["region"] and value("output") == "json"
        if action in ("list", "launch"):
            for k, v in self.location.items():
                assert value(k) == v
        if action == "list":
            assert "--all" in cmd
            rows = self.rows[resource]
            for flag in ("instance-id", "volume-id", "boot-volume-id"):
                if "--" + flag in cmd:
                    rows = [r for r in rows if r[flag] == value(flag)]
            if self.attaching and resource == "boot-volume-attachment":
                self.attaching = False
                return response([rows[0] | {"lifecycle-state": "ATTACHING"}])
            return response(rows) if rows else subprocess.CompletedProcess(cmd, 0, "")
        if action == "list-vnics":
            assert value("instance-id") == IID
            return response([{"subnet-id": self.cfg["subnet_id"], "public-ip": self.public}])
        if action == "get":
            row = self.rows[resource][0]
            return response(row, etag=resource + "-etag")
        self.writes.append(cmd)
        if self.fault == action:
            raise subprocess.TimeoutExpired(cmd, timeout)
        assert "--no-retry" in cmd and "--max-wait-seconds" in cmd
        if action == "launch":
            assert value("wait-for-state") == "RUNNING"
            assert value("assign-public-ip") == value("assign-ipv6-ip") == "false"
            assert value("subnet-id") == self.cfg["subnet_id"]
            assert "--user-data-file" not in cmd and "--ssh-authorized-keys-file" not in cmd
            tags = json.loads(value("freeform-tags"))
            assert tags["ccq_kind"] == "worker" and tags["ccq_cluster"] == self.cfg["prefix"]
            shape = json.loads(value("shape-config"))
            self.vm = self.location | {
                "id": IID, "display-name": value("display-name"), "lifecycle-state": "RUNNING",
                "shape": value("shape"), "image-id": value("image-id"), "freeform-tags": tags,
                "shape-config": {"ocpus": shape["ocpus"], "memory-in-gbs": shape["memoryInGBs"]},
                "instance-options": {"are-legacy-imds-endpoints-disabled":
                                     json.loads(value("instance-options"))["areLegacyImdsEndpointsDisabled"]}}
            self.boot = self.location | {
                "id": BID, "display-name": "auto-name", "image-id": value("image-id"),
                "size-in-gbs": int(value("boot-volume-size-in-gbs")), "lifecycle-state": "AVAILABLE",
                "freeform-tags": tags | {"site": "example"}, "vpus-per-gb": 10}
            self.rows["instance"].append(self.vm)
            self.rows["boot-volume"].append(self.boot)
            self.rows["boot-volume-attachment"].append(self.location | {
                "boot-volume-id": BID, "instance-id": IID, "lifecycle-state": "ATTACHED"})
            return response(self.vm)
        assert value("if-match") == resource + "-etag" and "--force" in cmd
        if action == "update":
            assert value("boot-volume-id") == BID and value("wait-for-state") == "AVAILABLE"
            self.boot["freeform-tags"] = json.loads(value("freeform-tags"))
            self.boot["display-name"] = value("display-name")
            return response(self.boot)
        if action == "terminate":
            assert value("instance-id") == IID and value("wait-for-state") == "SUCCEEDED"
            assert value("preserve-boot-volume") == value("preserve-data-volumes-created-at-launch") == "true"
            self.vm["lifecycle-state"] = "TERMINATED"
            self.rows["boot-volume-attachment"][0]["lifecycle-state"] = "DETACHED"
            if self.after_terminate:
                self.after_terminate(self)
            return subprocess.CompletedProcess(cmd, 0, "")
        assert action == "delete" and value("boot-volume-id") == BID and value("wait-for-state") == "TERMINATED"
        self.boot["lifecycle-state"] = "TERMINATED"
        return subprocess.CompletedProcess(cmd, 0, "")


class OracleTests(unittest.TestCase):
    def setUp(self):
        self.cfg = json.loads(PROFILE.read_text())
        self.offer = self.cfg["offers"][0]
        self.cli = Compartment(self.cfg)
        self.client = OCI(self.cfg | dict(allow_changes=True), run=self.cli)

    def launch(self, **overrides):
        item = self.offer | overrides
        return self.client.create_worker(NAME, item["machine_type"], item["image"], item["boot_gb"],
                                         disposable_boot=item["disposable_boot"], spot=item.get("spot", False))

    def remove(self, **overrides):
        opts = dict(drained=True, delete_boot=False, expected_boot_id=BID, instance_id=IID) | overrides
        return self.client.remove_worker(NAME, **opts)

    def test_private_launch_and_retained_boot_inventory(self):
        self.assertFalse(self.cfg["allow_changes"])
        self.assertEqual(self.client.inventory(), dict(workers=[], disks=[]))
        self.cli.attaching = True
        with patch("cloudcluster.cloud_oci.time.sleep") as sleep:
            result = self.launch()
        sleep.assert_called_once()
        self.assertEqual((result["instance_id"], result["boot_id"], result["spot"]), (IID, BID, False))
        self.assertEqual(self.cli.boot["freeform-tags"]["site"], "example")
        self.assertEqual(self.cli.boot["freeform-tags"]["ccq_instance_id"], IID)
        self.assertEqual(result, self.client.inventory()["workers"][0])
        self.assertEqual(self.remove(), dict(name=NAME, instance_id=IID, removed=True, boot_disk=NAME+"-boot",
                                             boot_id=BID, boot_deleted=False))
        inventory = self.client.inventory()
        self.assertEqual(inventory["workers"], [])
        self.assertEqual(inventory["disks"][0]["workers"], [])
        self.assertEqual(storage.usage(inventory, self.cfg)["storage_gb"], 64)
        with self.assertRaisesRegex(ValueError, "name already"):
            self.launch()
        self.assertEqual([cmd[3] for cmd in self.cli.writes], ["launch", "update", "terminate"])

    def test_coordinator_spawn_join_reap_and_retained_storage(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        q = self.enterContext(closing(Queue(root, create=True)))
        q.set_hold("")
        clock = self.enterContext(patch("time.time", return_value=1800000000))
        self.enterContext(patch("cloudcluster.maintenance.boot_id", return_value="1"*32))
        self.enterContext(patch("cloudcluster.cloud_oci.subprocess.run", self.cli))
        profile = root / "oci.json"
        profile.write_text(json.dumps(self.cfg | {"allow_changes": True}))

        def command(*args):
            return run(arguments(["--state", str(root), "cloud", "--config", str(profile), *args]))

        self.assertEqual(command("--inventory", str(PROFILE.with_name("empty-inventory.json")),
                                 "plan")["provider"], "oci")
        self.assertFalse(self.cli.commands)
        args = ("spawn", "--offer", "small", "--key", "oci-fixture", "--execute")
        name = command(*args)["result"]["name"]
        self.assertTrue(command(*args)["duplicate"])
        self.assertEqual(command("plan")["awaiting_workers"], [name])
        report = dict(boot="2"*32, hook=False, version="test", instance_id=IID, pending=0)
        with self.assertRaises(ValueError):
            q.poll(name, "a"*32, 10000, report | {"instance_id": IID+"2"})
        self.assertFalse(q.poll(name, "a"*32, 10000, report)["hold"])
        self.assertEqual(command("reap")["action"], "none")
        clock.return_value += 1801
        q.poll(name, "a"*32, 10000, report)
        self.assertFalse(command("reap", "--execute")["result"]["boot_deleted"])
        plan = command("plan")
        self.assertEqual((plan["managed_count"], plan["storage_gb"]), (0, 64))

    def test_disposable_boot_requires_explicit_deletion(self):
        self.launch(disposable_boot=True)
        self.assertTrue(self.remove(delete_boot=True)["boot_deleted"])
        self.assertEqual(self.client.inventory(), dict(workers=[], disks=[]))
        self.assertEqual([cmd[3] for cmd in self.cli.writes], ["launch", "update", "terminate", "delete"])

    def test_disposable_boot_retained_without_flag(self):
        self.launch(disposable_boot=True)
        self.assertFalse(self.remove()["boot_deleted"])
        self.assertEqual(len(self.client.inventory()["disks"]), 1)

    def test_identity_guards_and_retention_block_removal(self):
        self.launch()
        for opts in ({"instance_id": IID+"2"}, {"expected_boot_id": BID+"2"}, {"drained": False},
                     {"delete_boot": True}, {"delete_boot": 1}):
            with self.assertRaises(ValueError):
                self.remove(**opts)
        for row, key, value in ((self.cli.vm, "availability-domain", "other"),
                                (self.cli.vm, "compartment-id", "other"),
                                (self.cli.vm["freeform-tags"], "ccq_protected", "yes"),
                                (self.cli.vm, "display-name", NAME+"2"),
                                (self.cli.vm, "preemptible-instance-config", {}),
                                (self.cli.boot["freeform-tags"], "ccq_instance_id", IID+"2"),
                                (self.cli.boot["freeform-tags"], "ccq_cluster", "unknown"),
                                (self.cli.boot, "vpus-per-gb", 20),
                                (self.cli.rows["boot-volume-attachment"][0], "boot-volume-id", BID+"2")):
            with patch.dict(row, {key: value}), self.assertRaises(ValueError):
                self.remove()
        self.assertEqual(len(self.cli.writes), 2)

    def test_boot_reattachment_after_termination_prevents_delete(self):
        self.launch(disposable_boot=True)
        def reattach(cloud):
            cloud.rows["boot-volume-attachment"][0].update({"lifecycle-state": "ATTACHED", "instance-id": IID+"2"})
        self.cli.after_terminate = reattach
        with self.assertRaisesRegex(ValueError, "retention"):
            self.remove(delete_boot=True)
        self.assertEqual(self.cli.writes[-1][3], "terminate")

    def test_attached_block_storage_counted_and_protected(self):
        self.launch()
        self.cli.rows["volume-attachment"] = [self.cli.location | {
            "instance-id": IID, "volume-id": DID, "lifecycle-state": "ATTACHED"}]
        self.cli.rows["volume"] = [self.cli.location | {
            "id": DID, "size-in-gbs": 100, "vpus-per-gb": 10, "lifecycle-state": "AVAILABLE"}]
        found = self.client.inventory()
        self.assertEqual(storage.usage(found, self.cfg)["storage_gb"], 164)
        self.assertTrue(found["workers"][0]["protected"])
        self.assertEqual(len(found["workers"][0]["attached"]), 2)
        with self.assertRaisesRegex(ValueError, "data volumes"):
            self.remove()
        self.assertEqual(len(self.cli.writes), 2)

    def test_unrelated_resources_ignored_duplicates_and_ambiguous_links_fail(self):
        self.launch()
        unrelated = self.cli.vm | {"id": IID+"2", "freeform-tags": {}, "display-name": "external"}
        self.cli.rows["instance"].append(unrelated)
        self.assertEqual(len(self.client.inventory()["workers"]), 1)
        self.cli.rows["instance"].append(self.cli.vm.copy())
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            self.client.inventory()
        self.cli.rows["instance"].pop()
        self.cli.rows["boot-volume-attachment"].append(self.cli.rows["boot-volume-attachment"][0].copy())
        with self.assertRaisesRegex(ValueError, "Unsafe"):
            self.client.inventory()
        with self.assertRaisesRegex(ValueError, "exactly one"):
            self.remove()
        self.assertEqual(len(self.cli.writes), 2)

    def test_invalid_configuration_and_offers_fail_before_launch(self):
        for bad in (dict(project=IID), dict(region="--debug"), dict(zone="AD-1"), dict(prefix="bad name"),
                    dict(subnet_id=IID), dict(shape_config={self.offer["machine_type"]: {"ocpus": 1}})):
            with self.assertRaises(ValueError):
                OCI(self.cfg | bad, run=self.cli)
        self.client.validate_offer(self.offer)
        with self.assertRaises(ValueError):
            self.client.validate_offer(self.offer | {"public_ip": True})
        for invalid in (dict(spot=True), dict(spot=0), dict(disposable_boot="yes"), dict(image=BID),
                        dict(boot_gb=49), dict(boot_gb=32769), dict(machine_type="VM.Other.Flex"),
                        dict(machine_type="--help")):
            with self.assertRaises(ValueError):
                self.launch(**invalid)
        self.assertFalse(self.cli.commands)
        with patch.dict(self.cli.subnet, {"prohibit-public-ip-on-vnic": False}), self.assertRaises(ValueError):
            self.launch()
        with patch.dict(self.cli.image, {"compartment-id": "foreign"}), self.assertRaises(ValueError):
            self.launch()
        self.assertFalse(self.cli.writes)

    def test_disabled_profile_blocks_even_direct_provider_mutations(self):
        self.client = OCI(self.cfg, run=self.cli)
        with self.assertRaisesRegex(ValueError, "disabled"):
            self.launch()
        with self.assertRaisesRegex(ValueError, "disabled"):
            self.remove()
        self.assertFalse(self.cli.commands)

    def test_partial_launch_is_never_replayed_or_rolled_back(self):
        self.cli.fault = "update"
        with self.assertRaisesRegex(RuntimeError, "Check inventory"):
            self.launch()
        self.assertEqual([cmd[3] for cmd in self.cli.writes], ["launch", "update"])
        with self.assertRaises(ValueError):
            self.client.inventory()

    def test_changed_vnic_stops_before_volume_update(self):
        self.cli.public = "192.0.2.1"
        with self.assertRaisesRegex(ValueError, "network"):
            self.launch()
        self.assertEqual([cmd[3] for cmd in self.cli.writes], ["launch"])

    def test_partial_and_malformed_cli_responses_fail_closed(self):
        for payload in ('{"data":[],"opc-next-page":"more"}', '{"data":{}}', 'not json'):
            def run(*args, **kwargs):
                return subprocess.CompletedProcess(args, 0, payload)
            with self.assertRaises((ValueError, RuntimeError)):
                OCI(self.cfg, run=run).inventory()

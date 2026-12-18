"""Azure provider contract tests with an in-memory CLI and no network access."""
import json
from pathlib import Path
import subprocess
import unittest

from cloudcluster.cloud_azure import Azure
from cloudcluster.storage import usage


PROFILE = Path(__file__).resolve().parents[1] / "examples" / "azure-capacity.json"
VM_ID = "dddddddd-bbbb-4aaa-8aaa-cccccccccccc"
BOOT_ID = "aaaaaaaa-bbbb-4aaa-8aaa-cccccccccccc"
OTHER_ID = "bbbbbbbb-bbbb-4aaa-8aaa-cccccccccccc"


class FakeCLI:
    def __init__(self, cfg):
        self.cfg = cfg
        self.base = f"/subscriptions/{cfg['project']}/resourceGroups/{cfg['resource_group']}/providers/"
        self.nic = dict(name=next(iter(cfg["private_nics"])), location=cfg["region"],
                        provisioningState="Succeeded", tags=dict(ccq_cluster=cfg["prefix"], ccq_kind="nic"),
                        resourceGuid=next(iter(cfg["private_nics"].values())),
                        networkSecurityGroup=dict(id=cfg["network_security_group_id"]),
                        ipConfigurations=[dict(subnet=dict(id=cfg["subnet_id"]), publicIPAddress=None)])
        self.nic["id"] = self.base + "Microsoft.Network/networkInterfaces/" + self.nic["name"]
        self.image = cfg["offers"][0]["image"]
        self.definition = dict(id=self.image.rsplit("/", 2)[0], osState="Specialized", osType="Linux")
        self.version = dict(id=self.image, location=cfg["region"], provisioningState="Succeeded",
                            storageProfile=dict(osDiskImage=dict(sizeInGb=30), dataDiskImages=[]))
        self.vm = self.disk = None
        self.mutations, self.waits = [], []
        self.after_delete = self.after_create = lambda: None

    def __call__(self, cmd, **options):
        def value(key):
            return cmd[cmd.index(key) + 1]

        def response(value):
            return subprocess.CompletedProcess(cmd, 0, json.dumps(value))

        assert (isinstance(cmd, list) and cmd[0] == "az" and not options.get("shell")
                and options["check"] and options["timeout"] and "--only-show-errors" in cmd)
        assert value("--subscription") == self.cfg["project"]
        if "--resource-group" in cmd:
            assert value("--resource-group") == self.cfg["resource_group"]
        if "--ids" in cmd:
            expected = {"disk": self.disk, "vm": self.vm, "network": self.nic,
                        "sig": self.version if cmd[2] == "image-version" else self.definition}[cmd[1]]
            target = (self.base + "Microsoft.Compute/virtualMachines/" + expected["name"]
                      if cmd[1] == "vm" else expected["id"])
            assert value("--ids") == target
        if cmd[1] == "sig":
            return response(expected)
        if cmd[1:3] == ["network", "nic"]:
            assert cmd[3] in ("show", "list")
            return response(self.nic if cmd[3] == "show" else [self.nic])
        if cmd[2] in ("list", "show"):
            if cmd[1] == "vm":
                assert "--show-details" in cmd
            obj = getattr(self, cmd[1])
            return response(obj if cmd[2] == "show" else [obj] if obj else [])
        if cmd[2] == "wait":
            assert "--timeout" in cmd and "--interval" in cmd
            condition = "--created" if getattr(self, cmd[1]) else "--deleted"
            assert condition in cmd
            self.waits.append((cmd[1], condition))
            return response(None)
        if cmd[1:3] == ["disk", "create"]:
            self.mutations.append("disk.create")
            assert value("--gallery-image-reference") == self.image and not self.disk
            name = value("--name")
            tags = dict(t.split("=", 1) for t in cmd[cmd.index("--tags") + 1:cmd.index("--subscription")])
            self.disk = dict(name=name, id=self.base + "Microsoft.Compute/disks/" + name, tags=tags,
                             uniqueId=BOOT_ID.upper(), sku=dict(name=value("--sku")), diskState="Unattached",
                             osType=value("--os-type"), diskSizeGb=int(value("--size-gb")),
                             location=value("--location"), zones=[value("--zone")], provisioningState="Succeeded",
                             publicNetworkAccess=value("--public-network-access"),
                             networkAccessPolicy=value("--network-access-policy"))
            return response(self.disk)
        if cmd[1] == "rest":
            self.mutations.append("vm.put")
            assert value("--method") == "put" and value("--headers") == "If-None-Match=*"
            link = value("--uri").split("?")[0]
            assert link.startswith(self.base + "Microsoft.Compute/virtualMachines/")
            vm = json.loads(value("--body"))
            props = vm.pop("properties")
            assert set(props) == {"storageProfile", "networkProfile", "priority", "hardwareProfile"}
            os_disk = props["storageProfile"]["osDisk"]
            assert os_disk["managedDisk"]["id"] == self.disk["id"] and os_disk["deleteOption"] == "Detach"
            ref = props["networkProfile"]["networkInterfaces"][0]
            assert ref["id"] == self.nic["id"] and ref["properties"]["deleteOption"] == "Detach"
            ref.update(ref.pop("properties"))  # Azure CLI flattens ARM properties in show and list.
            self.nic["virtualMachine"] = {"id": link}
            self.disk.update(managedBy=link, diskState="Attached")
            self.vm = dict(vm, **props, id=link, name=link.split("/")[-1], vmId=VM_ID.upper(),
                           provisioningState="Succeeded", powerState="VM running")
            self.after_create()
            return response(dict(id=link, properties=dict(vmId=VM_ID)))
        if cmd[2] == "delete":
            assert "--yes" in cmd and "--force-deletion" not in cmd
            self.mutations.append(cmd[1] + ".delete")
            if cmd[1] == "vm":
                self.vm = None
                self.nic["virtualMachine"] = None
                self.disk.update(managedBy=None, diskState="Unattached")
                self.after_delete()
            else:
                assert cmd[1] == "disk" and not self.disk["managedBy"]
                self.disk = None
            return response(None)
        raise AssertionError(cmd)


class AzureTests(unittest.TestCase):
    def setUp(self):
        self.cfg = json.loads(PROFILE.read_text())
        self.offer = self.cfg["offers"][0]
        self.name = self.cfg["prefix"] + "-1234"
        self.cfg["max_nodes"] = 1
        self.cfg["private_nics"].popitem()
        self.cli = FakeCLI(self.cfg)
        self.provider = Azure(self.cfg, run=self.cli)

    def create(self, **options):
        return self.provider.create_worker(self.name, self.offer["machine_type"], self.offer["image"],
                                           self.offer["boot_gb"], **options)

    def remove(self, **overrides):
        params = dict(instance_id=VM_ID, drained=True, expected_boot_id=BOOT_ID)
        return self.provider.remove_worker(self.name, **(params | overrides))

    def test_create_inventory_retire_and_charge_retained_boot(self):
        self.assertEqual(self.provider.inventory(), {"workers": [], "disks": []})
        worker = self.create()
        self.assertEqual((worker["instance_id"], worker["boot_id"], worker["status"]), (VM_ID, BOOT_ID, "RUNNING"))
        self.assertEqual(self.provider.inventory()["workers"], [worker])
        self.assertFalse(worker["spot"] or worker["disposable_boot"])
        self.assertFalse(self.remove()["boot_deleted"])
        result = self.provider.inventory()
        self.assertEqual(result["workers"], [])
        self.assertEqual(result["disks"][0]["workers"], [])
        self.assertEqual(result["disks"][0]["disk_id"], BOOT_ID)
        self.assertEqual(usage(result, self.cfg)["storage_gb"], 32)
        self.assertIsNone(self.cli.nic["virtualMachine"])
        with self.assertRaises(ValueError):
            self.create()  # Retained disk owns the previous name.
        self.assertEqual(self.cli.mutations, ["disk.create", "vm.put", "vm.delete"])

    def test_disposable_disk_requires_explicit_delete(self):
        self.create(disposable_boot=True)
        self.assertFalse(self.remove()["boot_deleted"])
        self.assertTrue(self.provider.inventory()["disks"][0]["disposable"])

    def test_disposable_delete_rechecks_ids_and_waits(self):
        self.create(disposable_boot=True)
        result = self.remove(delete_boot=True)
        self.assertTrue(result["boot_deleted"])
        self.assertEqual(self.cli.mutations, ["disk.create", "vm.put", "vm.delete", "disk.delete"])
        self.assertEqual(self.cli.waits, [("vm", "--created"), ("vm", "--deleted"), ("disk", "--deleted")])
        self.assertEqual(self.provider.inventory(), {"workers": [], "disks": []})

    def test_invalid_config_and_offer(self):
        Azure(json.loads(PROFILE.read_text()), run=self.cli).validate_offer(self.offer)
        for field, value in (("project", "default"), ("resource_group", "../x"), ("zone", "0"),
                             ("region", "--bad"), ("prefix", "-x"), ("private_nics", {}),
                             ("max_nodes", 2), ("subnet_id", "/other"), ("network_security_group_id", "")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                Azure(self.cfg | {field: value}, run=self.cli)
        for change in (dict(spot=True), dict(spot=0), dict(machine_type="--size"), dict(boot_gb=4096),
                       dict(image=self.cli.image.replace(self.cfg["project"], OTHER_ID)),
                       dict(image=self.cli.image.replace("1.0.0", "latest")), dict(public_ip=True)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.provider.validate_offer(self.offer | change)
        with self.assertRaises(ValueError):
            self.create(spot=True)
        self.assertEqual(self.cli.mutations, [])

    def test_reject_unsafe_network_before_any_mutation(self):
        for edit in (lambda n: n.update(resourceGuid=OTHER_ID), lambda n: n.update(virtualMachine={"id": "other"}),
                     lambda n: n["ipConfigurations"][0].update(publicIPAddress={"id": "public"}),
                     lambda n: n["ipConfigurations"][0].update(loadBalancerBackendAddressPools=[{}]),
                     lambda n: n["ipConfigurations"][0].update(subnet={"id": "other"}),
                     lambda n: n.update(networkSecurityGroup={"id": "other"}),
                     lambda n: n["tags"].update(ccq_cluster="other"), lambda n: n.update(location="westus")):
            self.setUp()
            edit(self.cli.nic)
            with self.assertRaises(ValueError):
                self.create()
            self.assertEqual(self.cli.mutations, [])

    def test_image_preflight_and_create_identity_mismatch(self):
        self.cli.definition["osState"] = "Generalized"
        with self.assertRaises(ValueError):
            self.create()
        self.cli.definition["osState"] = "Specialized"
        self.cli.version["storageProfile"]["dataDiskImages"] = [{}]
        with self.assertRaises(ValueError):
            self.create()
        self.assertEqual(self.cli.mutations, [])
        self.cli.version["storageProfile"]["dataDiskImages"] = []
        self.cli.after_create = lambda: self.cli.vm.update(vmId=OTHER_ID)
        with self.assertRaises(ValueError):
            self.create()
        self.assertEqual(self.cli.mutations, ["disk.create", "vm.put"])

    def test_refuse_unguarded_or_mismatched_removal(self):
        self.create()
        for change in (dict(drained=False), dict(instance_id=OTHER_ID), dict(expected_boot_id=OTHER_ID),
                       dict(delete_boot=True), dict(delete_boot=1)):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.remove(**change)
        self.assertEqual(self.cli.mutations, ["disk.create", "vm.put"])

    def test_protection_stopped_worker_and_busy_nic_block_changes(self):
        self.create()
        self.name += "-next"
        with self.assertRaises(ValueError):
            self.create()
        self.name = self.cli.vm["name"]
        self.cli.vm["powerState"] = "VM deallocated"
        with self.assertRaises(ValueError):
            self.remove()
        self.cli.vm["powerState"] = "VM running"
        self.cli.vm["tags"]["ccq_protected"] = "yes"
        self.assertTrue(self.provider.inventory()["workers"][0]["protected"])
        with self.assertRaises(ValueError):
            self.remove()
        self.assertEqual(self.cli.mutations, ["disk.create", "vm.put"])

    def test_unsafe_or_foreign_attachment_stops_inventory_and_removal(self):
        for edit in (lambda v: v.update(zones=["2"]), lambda v: v.update(priority="Spot"),
                     lambda v: v.update(id=v["id"].replace(self.cfg["project"], OTHER_ID)),
                     lambda v: v.update(id=v["id"].replace(self.cfg["resource_group"], "foreign")),
                     lambda v: v["storageProfile"]["osDisk"].update(deleteOption="Delete"),
                     lambda v: v["networkProfile"]["networkInterfaces"][0].update(deleteOption="Delete"),
                     lambda v: v["storageProfile"].update(dataDisks=[{"name": "external"}]),
                     lambda v: v["tags"].update(ccq_boot_id=OTHER_ID),
                     lambda v: self.cli.disk.update(uniqueId=OTHER_ID),
                     lambda v: self.cli.disk.update(managedByExtended=["other"])):
            self.setUp()
            self.create()
            edit(self.cli.vm)
            with self.assertRaises(ValueError):
                self.provider.inventory()
            with self.assertRaises(ValueError):
                self.remove()
            self.assertEqual(self.cli.mutations, ["disk.create", "vm.put"])

    def test_uncertain_post_delete_state_never_deletes_boot(self):
        for hook in (lambda: self.cli.disk.update(uniqueId=OTHER_ID), lambda: self.cli.disk.update(diskState="Attached"),
                     lambda: self.cli.disk["tags"].update(ccq_disposable="no"),
                     lambda: self.cli.nic.update(resourceGuid=OTHER_ID)):
            self.setUp()
            self.create(disposable_boot=True)
            self.cli.after_delete = hook
            with self.assertRaises(ValueError):
                self.remove(delete_boot=True)
            self.assertEqual(self.cli.mutations, ["disk.create", "vm.put", "vm.delete"])

    def test_cli_failure_is_not_an_empty_inventory(self):
        def fail(*args, **kwargs):
            raise subprocess.TimeoutExpired("az", 960)

        with self.assertRaises(RuntimeError):
            Azure(self.cfg, run=fail).inventory()

"""GCP command contract tests. Every subprocess is an in-memory double."""
import json
import subprocess
import unittest
from unittest.mock import Mock

from cloudcluster.cloud_gcp import GCP


ZONE = "https://www.googleapis.com/compute/v1/projects/demo-123/zones/us-east4-a"
WORKER = "lab-cpu"
BOOT = WORKER + "-boot"
DATA = "lab-scratch"
IMAGE = "projects/demo-123/global/images/worker-v1"
MACHINE = "n2-standard-4"


def attachment(name):
    return dict(source=f"{ZONE}/disks/{name}", type="PERSISTENT", autoDelete=False, boot=name == BOOT)


def instance(*, data=False, spot=False):
    return dict(name=WORKER, id="200", zone=ZONE, selfLink=f"{ZONE}/instances/{WORKER}",
                labels=dict(ccq_cluster="lab", ccq_kind="worker", ccq_boot_id="100"),
                scheduling=dict(provisioningModel="SPOT" if spot else "STANDARD"),
                machineType=f"{ZONE}/machineTypes/{MACHINE}", status="RUNNING",
                disks=[attachment(BOOT)] + ([attachment(DATA)] if data else []))


def disk(name, *, attached=True, disposable=False, size=20):
    boot = name == BOOT
    labels = dict(ccq_cluster="lab", ccq_owner=WORKER, ccq_kind="boot" if boot else "data")
    if boot:
        labels["ccq_disposable"] = "yes" if disposable else "no"
    else:
        labels["ccq_instance_id"] = "200"
    return dict(name=name, id="100" if boot else "300", zone=ZONE, selfLink=f"{ZONE}/disks/{name}",
                labels=labels, type=f"{ZONE}/diskTypes/pd-balanced", sizeGb=str(size),
                users=[f"{ZONE}/instances/{WORKER}"] if attached else [])


class GcpTests(unittest.TestCase):
    def setUp(self):
        self.commands = []
        self.run = Mock()
        self.g = GCP("demo-123", "us-east4-a", "lab", run=self.run)

    def replies(self, *rows):
        self.commands.clear()
        replies = iter(rows)

        def execute(args, **kwargs):
            self.assertIsInstance(args, list)
            self.assertEqual(args[:2], ["gcloud", "compute"])
            self.assertFalse(kwargs.get("shell"))
            self.assertTrue(kwargs["check"])
            self.assertIn("--project=demo-123", args)
            self.assertIn(("--zones=" if args[3] == "list" else "--zone=") + "us-east4-a", args)
            self.assertIn("--quiet", args)
            self.commands.append(args)
            answer = next(replies)
            if isinstance(answer, Exception):
                raise answer
            return subprocess.CompletedProcess(args, 0, json.dumps(answer))
        self.run.side_effect = execute

    def writes(self):
        return [args for args in self.commands if args[3] not in ("describe", "list")]

    def test_inventory_checks_ownership_and_boot_ids(self):
        self.replies([instance(), dict(name="lab-other"), dict(name="other", labels=dict(ccq_cluster="lab"))],
                     [disk(BOOT), disk(DATA, attached=False), dict(name="other")])
        report = self.g.inventory()
        worker, = report["workers"]
        self.assertEqual((worker["instance_id"], worker["machine_type"]), ("200", MACHINE))
        self.assertEqual((worker["boot_disk"], worker["boot_id"], worker["disposable_boot"]), (BOOT, "100", False))
        self.assertEqual([d["workers"] for d in report["disks"]], [[WORKER], []])
        self.assertTrue(all("--filter=labels.ccq_cluster=lab" in a for a in self.commands))
        for bad in ([], [disk(BOOT) | {"id": "123"}], [disk(BOOT, attached=False)]):
            self.replies([instance()], bad)
            with self.assertRaises(ValueError):
                self.g.inventory()

    def test_create_persistent_named_worker_and_spot_option(self):
        for spot in (False, True):
            vm = instance(spot=spot)
            boot = disk(BOOT, attached=False)
            self.replies([], [boot], boot, [vm], vm, disk(BOOT))
            value = self.g.create_worker(WORKER, MACHINE, IMAGE, 20, spot=spot)
            self.assertEqual(value["instance_id"], "200")
            create_disk, create_vm = self.writes()
            self.assertIn("--image=" + IMAGE, create_disk)
            self.assertIn("--no-address", create_vm)
            self.assertIn("--no-service-account", create_vm)
            self.assertIn(f"--disk=name={BOOT},boot=yes,auto-delete=no,mode=rw", create_vm)
            self.assertIn("ccq_boot_id=100", " ".join(create_vm))
            self.assertEqual("--provisioning-model=SPOT" in create_vm, spot)

    def test_no_implicit_cleanup_on_collision_or_partial_failure(self):
        self.replies([instance()])
        with self.assertRaises(ValueError):
            self.g.create_worker(WORKER, MACHINE, IMAGE, 20)
        self.assertFalse(self.writes())
        boot = disk(BOOT, attached=False)
        self.replies([], [boot], boot, subprocess.TimeoutExpired(["gcloud"], 600))
        with self.assertRaisesRegex(RuntimeError, "Check inventory"):
            self.g.create_worker(WORKER, MACHINE, IMAGE, 20)
        self.assertEqual([c[3] for c in self.writes()], ["create", "create"])

    def test_worker_removal_preserves_disks_unless_explicitly_disposable(self):
        self.replies(instance(), disk(BOOT), None)
        self.g.remove_worker(WORKER, "200", drained=True, expected_boot_id="100")
        self.assertEqual(len(self.writes()), 1)
        self.assertIn("--keep-disks=all", self.writes()[0])
        self.replies(instance(), disk(BOOT, disposable=True), None, disk(BOOT, attached=False, disposable=True), None)
        self.g.remove_worker(WORKER, "200", drained=True, delete_boot=True, expected_boot_id="100")
        self.assertEqual([c[2:5] for c in self.writes()], [["instances", "delete", WORKER], ["disks", "delete", BOOT]])

    def test_worker_cleanup_fails_closed(self):
        unsafe = instance()
        unsafe["disks"][0]["autoDelete"] = True
        for vm, boot in ((unsafe, disk(BOOT)), (instance(data=True), disk(BOOT)),
                         (instance() | {"deletionProtection": True}, disk(BOOT)),
                         (instance() | {"id": "500"}, disk(BOOT)),
                         (instance() | {"selfLink": "projects/another/instances/lab-cpu"}, disk(BOOT)),
                         (instance() | {"labels": {}}, disk(BOOT)),
                         (instance(), disk(BOOT) | {"id": "501"}), (instance(), disk(BOOT))):
            self.replies(vm, boot)
            with self.assertRaises(ValueError):
                self.g.remove_worker(WORKER, "200", drained=True, delete_boot=True)
            self.assertFalse(self.writes())
        self.replies(instance())
        with self.assertRaises(ValueError):
            self.g.remove_worker(WORKER, "200", drained=True, expected_boot_id="999")
        self.assertFalse(self.writes())

    def test_dedicated_disk_create_attach_grow_detach(self):
        new = disk(DATA, attached=False)
        self.replies(instance(), [new], new, instance(), None, instance(data=True), disk(DATA))
        added = self.g.add_disk(WORKER, "200", DATA, 20)
        self.assertEqual(added["disk_id"], "300")
        self.assertEqual([c[3] for c in self.writes()], ["create", "attach-disk"])
        self.assertIn("ccq_instance_id=200", " ".join(self.writes()[0]))
        self.assertIn("--device-name=" + DATA, self.writes()[1])
        self.replies(instance(data=True), disk(DATA), None, disk(DATA, size=30))
        self.assertEqual(self.g.resize_disk(WORKER, "200", DATA, "300", 30)["size_gb"], 30)
        self.assertIn("--size=30GB", self.writes()[0])
        self.replies(instance(data=True), disk(DATA), None, new)
        self.assertFalse(self.g.remove_disk(WORKER, "200", DATA, "300", unmounted=True)["workers"])
        self.assertEqual([c[3] for c in self.writes()], ["detach-disk"])

    def test_reject_shrink_shared_renamed_or_wrong_owner_data_disk(self):
        for bad in (disk(DATA, attached=False), disk(DATA) | {"id": "333"},
                    disk(DATA) | {"users": [f"{ZONE}/instances/{WORKER}", f"{ZONE}/instances/other"]},
                    disk(DATA) | {"labels": disk(DATA)["labels"] | {"ccq_instance_id": "444"}}):
            self.replies(instance(data=True), bad)
            with self.assertRaises(ValueError):
                self.g.remove_disk(WORKER, "200", DATA, "300", unmounted=True)
            self.assertFalse(self.writes())
        for size in (10, 20):
            self.replies(instance(data=True), disk(DATA))
            with self.assertRaises(ValueError):
                self.g.resize_disk(WORKER, "200", DATA, "300", size)
            self.assertFalse(self.writes())

    def test_delete_confirms_detached_id_after_unmount(self):
        self.replies(instance(data=True), disk(DATA), None, disk(DATA, attached=False), None)
        self.g.remove_disk(WORKER, "200", DATA, "300", unmounted=True, delete=True)
        self.assertEqual([c[3] for c in self.writes()], ["detach-disk", "delete"])
        for state in (disk(DATA), disk(DATA, attached=False) | {"id": "444"}, disk(BOOT, attached=False)):
            self.replies(state)
            with self.assertRaises(ValueError):
                self.g.delete_disk(state["name"], "100" if state["name"] == BOOT else "300", confirmed=True)
            self.assertFalse(self.writes())

    def test_reject_invalid_arguments_and_missing_approval_before_invocation(self):
        for project, zone, prefix in (("--help", "us-east4-a", "lab"), ("demo-123", "other", "lab"),
                                      ("demo-123", "us-east4-a", "*")):
            with self.assertRaises(ValueError):
                GCP(project, zone, prefix, run=self.run)
        for name, image, machine, size in (("other", IMAGE, MACHINE, 10),
                                           (WORKER, "projects/demo-123/global/images/family/latest", MACHINE, 20),
                                           (WORKER, IMAGE, "--metadata=bad", 10),
                                           (WORKER, IMAGE, MACHINE, True)):
            with self.assertRaises(ValueError):
                self.g.create_worker(name, machine, image, size)
        with self.assertRaises(ValueError):
            self.g.remove_worker(WORKER, "200", drained=False)
        with self.assertRaises(ValueError):
            self.g.remove_disk(WORKER, "200", DATA, "300", unmounted=False)
        with self.assertRaises(ValueError):
            self.g.delete_disk(DATA, "300", confirmed="yes")
        self.run.assert_not_called()

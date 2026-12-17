"""Opt-in gcloud operations for one zonal inventory.

The caller enforces budgets, holds and guest checks. Serialize changes with
other cloud operators. Name-based mutations require rechecking the IDs at
each step. Never automatically roll back an ambiguous change.
"""
import json
import re
import subprocess


_NAME = r"[a-z](?:[a-z0-9-]{0,61}[a-z0-9])?"
_PROJECT = r"[a-z][a-z0-9-]{4,28}[a-z0-9]"
DISK_TYPES = ("pd-balanced", "pd-ssd", "pd-standard")


def _check(condition, reason):
    if not condition:
        raise ValueError(reason)


def _matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _id(value):
    _check(type(value) in (str, int) and _matches(r"[1-9][0-9]{0,19}", str(value)),
           "Expected an immutable GCP resource ID")
    return str(value)


def _size(gb):
    _check(type(gb) is int and 10 <= gb <= 65536, "Expected 10–65536 GB of persistent storage")
    return gb


class GCP:
    def __init__(self, project, zone, prefix, *, run=None):
        _check(_matches(_PROJECT, project), "Invalid project ID")
        _check(_matches(r"[a-z][a-z0-9-]+[0-9]-[a-z]", zone), "Invalid zone")
        _check(_matches(_NAME, prefix) and len(prefix) <= 56, "Invalid cluster prefix")
        self.project, self.zone, self.prefix = project, zone, prefix
        self._run = run or subprocess.run
        self._base = f"projects/{project}/zones/{zone}"

    def _name(self, name, *, worker=False):
        _check(_matches(_NAME, name) and name.startswith(self.prefix + "-"),
               "Expected a managed name beginning with the cluster prefix and hyphen")
        _check(not worker or len(name) <= 58, "Worker name leaves no space for boot disk suffix")
        return name

    def _call(self, group, action, *args):
        zone = "--zones" if action == "list" else "--zone"
        cmd = ["gcloud", "compute", group, action, *args, f"--project={self.project}",
               f"{zone}={self.zone}", "--format=json", "--quiet"]
        try:
            result = self._run(cmd, capture_output=True, text=True, timeout=600, check=True)
            return json.loads(result.stdout) if action in ("list", "describe", "create") else None
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            raise RuntimeError(f"gcloud {group} {action} failed. Check inventory before retrying.") from exc

    def _relative(self, link):
        _check(isinstance(link, str), "Missing GCP resource link")
        for host in ("https://www.googleapis.com/compute/v1/", "https://compute.googleapis.com/compute/v1/"):
            if link.startswith(host):
                return link[len(host):]
        return link

    def _linked_name(self, link, group):
        path = self._relative(link)
        name = path.rsplit("/", 1)[-1]
        _check(_matches(_NAME, name) and path == f"{self._base}/{group}/{name}",
               "Unexpected resource project, zone or type")
        return name

    def _parse(self, group, row, name=None, expected_id=None):
        vm = group == "instances"
        _check(isinstance(row, dict) and isinstance(row.get("labels"), dict), "Missing ownership labels")
        actual = self._name(row.get("name"), worker=vm)
        labels = row.get("labels", {})
        _check(labels.get("ccq_cluster") == self.prefix and (name is None or actual == name),
               "Resource name or ownership label mismatch")
        _check(self._relative(row.get("zone")) in (self.zone, self._base)
               and self._linked_name(row.get("selfLink"), group) == actual, "Unexpected resource location")
        rid = _id(row.get("id"))
        _check(expected_id is None or rid == _id(expected_id), "Immutable resource ID changed")
        role = labels.get("ccq_kind")
        if vm:
            _check(role == "worker", "Expected a managed worker")
            attachments = {}
            for drive in row["disks"]:
                disk = self._name(self._linked_name(drive.get("source"), "disks"))
                _check(drive.get("type") == "PERSISTENT" and drive.get("autoDelete") is False
                       and disk not in attachments, "Unsafe disk attachment")
                attachments[disk] = drive.get("boot") is True
            boot = actual + "-boot"
            _check(attachments.get(boot) and sum(attachments.values()) == 1, "Unexpected boot disk")
            model = row["scheduling"].get("provisioningModel", "STANDARD")
            _check(model in ("STANDARD", "SPOT"), "Unsupported provisioning model")
            return dict(name=actual, instance_id=rid, status=row["status"], spot=model == "SPOT",
                        machine_type=self._linked_name(row["machineType"], "machineTypes"),
                        boot_disk=boot, boot_id=_id(labels.get("ccq_boot_id")),
                        attached=sorted(attachments), protected=row.get("deletionProtection", False))
        _check(role in ("boot", "data"), "Expected a managed persistent disk")
        owner = self._name(labels.get("ccq_owner"), worker=True)
        if role == "boot":
            _check(actual == owner + "-boot" and labels.get("ccq_disposable") in ("yes", "no"),
                   "Boot disk role or retention policy mismatch")
        else:
            _check(not actual.endswith("-boot"), "Reserved boot disk name")
        kind = self._linked_name(row["type"], "diskTypes")
        _check(kind in DISK_TYPES, "Unsupported persistent disk type")
        workers = [self._linked_name(user, "instances") for user in row.get("users", [])]
        return dict(name=actual, disk_id=rid, size_gb=_size(int(row["sizeGb"])), workers=workers,
                    disk_type=kind, owner=owner,
                    boot=role == "boot", disposable=labels.get("ccq_disposable") == "yes",
                    instance_id=_id(labels.get("ccq_instance_id")) if role == "data" else None)

    def _get(self, group, name, rid):
        self._name(name, worker=group == "instances")
        expected = _id(rid)
        return self._parse(group, self._call(group, "describe", name), name, expected)

    def _create(self, group, name, kind, labels, *flags):
        values = dict(ccq_cluster=self.prefix, ccq_kind=kind, **labels)
        label = "--labels=" + ",".join(f"{k}={v}" for k, v in values.items())
        rows = self._call(group, "create", name, *flags, label)
        if isinstance(rows, dict):
            rows = [rows]
        _check(isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict)
               and rows[0].get("name") == name,
               "Unexpected creation response. Reconcile inventory before retrying.")
        return self._get(group, name, rows[0].get("id"))

    def inventory(self):
        def managed(group):
            rows = self._call(group, "list", f"--filter=labels.ccq_cluster={self.prefix}")
            _check(isinstance(rows, list), "Invalid inventory")
            resources = [self._parse(group, row) for row in rows
                         if row.get("labels", {}).get("ccq_cluster") == self.prefix
                         and row["name"].startswith(self.prefix + "-")]
            _check(len({r["name"] for r in resources}) == len(resources), "Duplicate inventory entries")
            return sorted(resources, key=lambda r: r["name"])

        workers, disks = managed("instances"), managed("disks")
        by_name = {d["name"]: d for d in disks}
        machines = {w["name"]: w for w in workers}
        for worker in workers:
            boot = self._paired(worker, by_name.get(worker["boot_disk"]), boot=True)
            worker.update(boot_gb=boot["size_gb"], disposable_boot=boot["disposable"])
            for attached in worker["attached"]:
                if attached != worker["boot_disk"]:
                    self._paired(worker, by_name.get(attached))
        for disk in disks:
            if disk["workers"]:
                owner = machines.get(disk["owner"])
                _check(owner and disk["name"] in owner["attached"], "Unexpected disk attachment")
        return dict(workers=workers, disks=disks)

    @staticmethod
    def _paired(vm, disk, *, boot=False):
        _check(disk and disk["boot"] == boot and disk["owner"] == vm["name"]
               and disk["name"] in vm["attached"] and disk["workers"] == [vm["name"]]
               and (disk["disk_id"] == vm["boot_id"] if boot else disk["instance_id"] == vm["instance_id"]),
               "Disk must be owned by and attached exclusively to the expected worker")
        return disk

    def create_worker(self, name, machine_type, image, boot_gb, *, spot=False, disposable_boot=False):
        self._name(name, worker=True)
        _check(_matches(_NAME, machine_type), "Invalid machine type")
        _check(_matches(f"projects/{_PROJECT}/global/images/{_NAME}", image), "Expected a named GCP image")
        _check(type(disposable_boot) is bool and type(spot) is bool, "Expected boolean worker options")
        _size(boot_gb)
        _check(self._call("instances", "list", f"--filter=name={name}") == [], "Worker name in use")
        disk = name + "-boot"
        labels = dict(ccq_owner=name, ccq_disposable="yes" if disposable_boot else "no")
        boot = self._create("disks", disk, "boot", labels,
                            f"--image={image}", "--type=pd-balanced", f"--size={boot_gb}GB")
        _check(not boot["workers"] and boot["size_gb"] == boot_gb
               and boot["disposable"] == disposable_boot and boot["owner"] == name,
               "Unexpected new boot disk")
        flags = ["--provisioning-model=SPOT", "--instance-termination-action=STOP"] if spot else []
        vm = self._create("instances", name, "worker", dict(ccq_boot_id=boot["disk_id"]),
                          f"--machine-type={machine_type}", "--no-address", "--no-service-account",
                          f"--disk=name={disk},boot=yes,auto-delete=no,mode=rw", *flags)
        self._paired(vm, self._get("disks", disk, boot["disk_id"]), boot=True)
        _check(vm["machine_type"] == machine_type and vm["spot"] == spot, "Unexpected new worker shape")
        return dict(vm, boot_gb=boot_gb, disposable_boot=boot["disposable"])

    def remove_worker(self, name, instance_id, *, drained, delete_boot=False, expected_boot_id=None):
        _check(drained is True and type(delete_boot) is bool, "Require an idle, drained worker")
        vm = self._get("instances", name, instance_id)
        _check(expected_boot_id is None or vm["boot_id"] == _id(expected_boot_id), "Boot disk ID changed")
        _check(not vm["protected"] and vm["attached"] == [vm["boot_disk"]],
               "Detach all data disks first. Never remove a protected worker.")
        boot = self._paired(vm, self._get("disks", vm["boot_disk"], vm["boot_id"]), boot=True)
        _check(not delete_boot or boot["disposable"], "Boot disk is retained")
        self._call("instances", "delete", name, "--keep-disks=all")
        if delete_boot:
            self.delete_disk(boot["name"], boot["disk_id"], confirmed=True)
        return dict(name=name, instance_id=vm["instance_id"], removed=True,
                    boot_disk=boot["name"], boot_id=boot["disk_id"], boot_deleted=delete_boot)

    def add_disk(self, name, instance_id, disk, size_gb, *, disk_type="pd-balanced"):
        self._name(disk)
        _check(disk_type in DISK_TYPES and not disk.endswith("-boot"), "Invalid data disk type or name")
        _size(size_gb)
        vm = self._get("instances", name, instance_id)
        _check(disk not in vm["attached"], "Disk already attached")
        labels = dict(ccq_owner=name, ccq_instance_id=vm["instance_id"])
        volume = self._create("disks", disk, "data", labels, f"--size={size_gb}GB", f"--type={disk_type}")
        _check(not volume["workers"] and volume["size_gb"] == size_gb
               and volume["disk_type"] == disk_type and volume["instance_id"] == vm["instance_id"]
               and volume["owner"] == name, "Unexpected new data disk")
        self._get("instances", name, instance_id)
        self._call("instances", "attach-disk", name, f"--disk={disk}", f"--device-name={disk}", "--mode=rw")
        return self._paired(self._get("instances", name, instance_id),
                            self._get("disks", disk, volume["disk_id"]))

    def remove_disk(self, name, instance_id, disk, disk_id, *, unmounted, delete=False):
        _check(unmounted is True and type(delete) is bool, "Require confirmed safe unmount")
        vm = self._get("instances", name, instance_id)
        self._paired(vm, self._get("disks", disk, disk_id))
        self._call("instances", "detach-disk", name, f"--disk={disk}")
        if delete:
            return self.delete_disk(disk, disk_id, confirmed=True)
        volume = self._get("disks", disk, disk_id)
        _check(not volume["workers"], "Disk still attached")
        return volume

    def delete_disk(self, disk, disk_id, *, confirmed):
        _check(confirmed is True, "Require explicit disk deletion confirmation")
        volume = self._get("disks", disk, disk_id)
        _check(not volume["workers"] and (not volume["boot"] or volume["disposable"]),
               "Cannot delete an attached disk or retained boot volume")
        self._call("disks", "delete", disk)
        return dict(name=disk, disk_id=volume["disk_id"], deleted=True)

    def resize_disk(self, name, instance_id, disk, disk_id, size_gb):
        _size(size_gb)
        vm = self._get("instances", name, instance_id)
        volume = self._paired(vm, self._get("disks", disk, disk_id))
        _check(size_gb > volume["size_gb"], "Disk size must increase")
        self._call("disks", "resize", disk, f"--size={size_gb}GB")
        updated = self._get("disks", disk, disk_id)
        _check(updated["size_gb"] == size_gb, "Resize not verified")
        return self._paired(vm, updated)

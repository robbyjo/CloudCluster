"""Dedicated on-demand OCI workers, with retained boot volumes by default."""
import hashlib
import json
import re
import subprocess
import time


def _check(ok, message):
    if not ok:
        raise ValueError(message)


def _match(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _size(n):
    _check(type(n) is int and 50 <= n <= 32768, "Expected 50–32768 GB of OCI storage")
    return n


def _etag(reply):
    value = reply.get("etag")
    _check(isinstance(value, str) and value and value.isprintable() and not value.startswith("-"),
           "OCI response lacks a usable ETag")
    return value


def _tags(row):
    tags = row.get("freeform-tags")
    _check(isinstance(tags, dict), "Missing OCI ownership tags")
    return tags


def _shape(name):
    _check(_match(r"VM\.[A-Za-z0-9]+(?:\.[A-Za-z0-9]+)+", name), "Expected an OCI VM shape")
    return name


class OCI:
    """Operate in one compartment, region and availability domain per profile."""

    def __init__(self, cfg, *, run=None):
        self._run = run or subprocess.run
        self.enabled = cfg.get("allow_changes") is True
        self.region = cfg.get("region")
        self.zone, self.prefix = cfg.get("zone"), cfg.get("prefix")
        _check(cfg.get("provider") == "oci" and _match(r"[a-z]{2}-[a-z0-9-]+-[1-9]\d*", self.region),
               "Invalid OCI region")
        _check(_match(r"[A-Za-z0-9]+:[A-Z0-9-]+-AD-[1-9]\d*", self.zone),
               "Supply the full OCI availability domain")
        _check(_match(r"[a-z](?:[a-z0-9-]{0,38}[a-z0-9])?", self.prefix), "Invalid cluster prefix")
        self.project = cfg.get("project")
        _check(_match(r"ocid1\.compartment\.oc[a-z0-9]+\.\.[a-z0-9]+", self.project),
               "Expected an OCI compartment OCID")
        self.realm = self.project.split(".")[2]
        self.subnet = self._id("subnet", cfg.get("subnet_id"))
        self.flex = cfg.get("shape_config", {})
        _check(isinstance(self.flex, dict), "Expected shape_config keyed by OCI Flex shape")
        for shape, config in self.flex.items():
            _check(_shape(shape).endswith(".Flex") and isinstance(config, dict)
                   and set(config) == {"ocpus", "memory_in_gbs"}
                   and all(type(v) is int and 1 <= v <= 65536 for v in config.values()),
                   "Configure positive integer ocpus and memory_in_gbs for each Flex shape")
        self.scope = ["--compartment-id", self.project, "--availability-domain", self.zone]

    def _id(self, kind, value):
        # Older regions use a three-letter key in the OCID. All CLI calls are
        # pinned to the region and resource responses are checked by OCID.
        _check(_match(rf"ocid1\.{kind}\.{self.realm}\.(?:{self.region}|[a-z]{{3}})\.[a-z0-9]+", value),
               f"Invalid OCI {kind} OCID")
        return value

    def _name(self, name):
        _check(_match(r"[a-z][a-z0-9-]{0,56}[a-z0-9]", name)
               and name.startswith(self.prefix + "-"), "Invalid OCI worker name or prefix")
        return name

    def validate_offer(self, item):
        _check(isinstance(item, dict) and set(item) <= {
            "name", "machine_type", "image", "boot_gb", "disposable_boot", "hourly_usd", "capacity", "spot"
        }, "Unsupported OCI offer fields")
        _check(item.get("spot", False) is False, "OCI accepts only on-demand workers")
        _check(type(item.get("disposable_boot", False)) is bool, "Expected boolean disposable_boot")
        shape = _shape(item.get("machine_type"))
        _check(not shape.endswith(".Flex") or shape in self.flex, "Missing OCI Flex shape_config")
        self._id("image", item.get("image"))
        _size(item.get("boot_gb"))

    def _call(self, resource, action, *args, wait=None):
        service = {"subnet": "network", "boot-volume": "bv", "volume": "bv"}.get(resource, "compute")
        cmd = ["oci", service, resource, action, *args, "--region", self.region, "--output", "json"]
        if wait:
            cmd += ["--wait-for-state", wait, "--max-wait-seconds", "1200", "--no-retry"]
        try:
            result = self._run(cmd, capture_output=True, text=True, check=True, timeout=1350 if wait else 120)
            # OCI CLI emits no stdout for a successful empty list or DELETE.
            if not result.stdout.strip() and action in ("list", "terminate", "delete"):
                return {"data": []}
            reply = json.loads(result.stdout)
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            raise RuntimeError(f"OCI {resource} {action} failed. Check inventory before retrying.") from exc
        _check(isinstance(reply, dict) and not reply.get("opc-next-page"), "Incomplete OCI response")
        return reply

    def _list(self, resource, *args):
        rows = self._call(resource, "list", *self.scope, "--all", *args).get("data")
        _check(isinstance(rows, list) and all(isinstance(r, dict) for r in rows), "Invalid OCI list")
        return rows

    def _located(self, row):
        _check(row.get("compartment-id") == self.project and row.get("availability-domain") == self.zone,
               "OCI compartment or availability domain mismatch")

    def _get(self, resource, ocid):
        self._id(resource.replace("-", ""), ocid)
        reply = self._call(resource, "get", f"--{resource}-id", ocid)
        row = reply.get("data")
        _check(isinstance(row, dict) and row.get("id") == ocid
               and row.get("compartment-id") == self.project, "OCI identity or compartment changed")
        if resource not in ("image", "subnet"):
            self._located(row)
        return row, reply

    def _worker(self, row):
        self._located(row)
        name, tags = self._name(row["display-name"]), _tags(row)
        _check(tags.get("ccq_cluster") == self.prefix and tags.get("ccq_kind") == "worker"
               and tags.get("ccq_owner") == name and tags.get("ccq_disposable") in ("yes", "no"),
               "Unexpected OCI worker ownership")
        _check(row.get("preemptible-instance-config") is None, "Unexpected OCI preemptible worker")
        shape = _shape(row["shape"])
        if shape.endswith(".Flex"):
            sizing = row["shape-config"]
            expected = self.flex.get(shape)
            _check(expected and sizing["ocpus"] == expected["ocpus"]
                   and sizing["memory-in-gbs"] == expected["memory_in_gbs"], "OCI Flex sizing changed")
        return dict(name=name, instance_id=self._id("instance", row["id"]), status=row["lifecycle-state"],
                    machine_type=shape, spot=False, boot_disk=name + "-boot", attached=[name + "-boot"],
                    disposable_boot=tags["ccq_disposable"] == "yes",
                    protected=tags.get("ccq_protected", "no") != "no" or bool(row.get("is-termination-protected")))

    def _volume(self, row):
        self._located(row)
        _check(row.get("lifecycle-state") == "AVAILABLE" and row.get("vpus-per-gb") == 10
               and not row.get("autotune-policies"), "Expected an available Balanced OCI volume")
        return _size(row.get("size-in-gbs"))

    def _boot(self, row):
        tags = _tags(row)
        owner = self._name(tags.get("ccq_owner"))
        _check(tags.get("ccq_cluster") == self.prefix and tags.get("ccq_kind") == "boot"
               and tags.get("ccq_disposable") in ("yes", "no") and row.get("display-name") == owner + "-boot",
               "Unexpected OCI boot volume ownership")
        return dict(name=row["display-name"], disk_id=self._id("bootvolume", row["id"]),
                    size_gb=self._volume(row), workers=[], disk_type="balanced", owner=owner,
                    boot=True, disposable=tags["ccq_disposable"] == "yes",
                    instance_id=self._id("instance", tags.get("ccq_instance_id")))

    @staticmethod
    def _pair(worker, volume):
        _check(worker["name"] == volume["owner"] and worker["instance_id"] == volume["instance_id"]
               and worker["disposable_boot"] == volume["disposable"], "Mismatched OCI boot volume")
        worker.update(boot_gb=volume["size_gb"], boot_id=volume["disk_id"])
        volume["workers"] = [worker["name"]]

    def _links(self, boot, *args):
        for link in self._list("boot-volume-attachment" if boot else "volume-attachment", *args):
            if link.get("lifecycle-state") != "DETACHED":
                self._located(link)
                yield link

    def inventory(self):
        machines, disks = {}, {}
        for resource, parse, target in (("instance", self._worker, machines), ("boot-volume", self._boot, disks)):
            for row in self._list(resource):
                if row["lifecycle-state"] == "TERMINATED" or _tags(row).get("ccq_cluster") != self.prefix:
                    continue
                _check(row["id"] not in target, "Duplicate OCI resource ID")
                target[row["id"]] = parse(row)
        for link in self._links(True):
            vm, volume = machines.get(link["instance-id"]), disks.get(link["boot-volume-id"])
            if vm or volume:
                _check(vm and volume and link["lifecycle-state"] == "ATTACHED"
                       and not volume["workers"] and "boot_id" not in vm, "Unsafe OCI boot attachment")
                self._pair(vm, volume)
        _check(all("boot_id" in v for v in machines.values()), "Missing OCI boot attachment")
        for link in self._links(False):
            worker = machines.get(link["instance-id"])
            rid = link["volume-id"]
            _check(rid not in disks, "Shared or repurposed OCI disk")
            if worker:
                _check(link["lifecycle-state"] == "ATTACHED", "Pending OCI volume attachment")
                row, _ = self._get("volume", rid)
                # Data volumes are external. Keep stable inventory names without
                # relying on their mutable or non-unique display names.
                name = self.prefix + "-data-" + hashlib.sha256(rid.encode()).hexdigest()[:16]
                worker["attached"].append(name)
                worker["protected"] = True
                disks[rid] = dict(name=name, disk_id=rid, size_gb=self._volume(row), workers=[worker["name"]],
                                  disk_type="balanced", owner=worker["name"], boot=False, disposable=False,
                                  instance_id=worker["instance_id"])
        for group in (machines, disks):
            _check(len({r["name"] for r in group.values()}) == len(group), "Duplicate OCI resource name")
        for machine in machines.values():
            machine["attached"].sort()
        return {k: sorted(group.values(), key=lambda r: r["name"])
                for k, group in (("workers", machines), ("disks", disks))}

    def _attached_boot(self, instance):
        for attempt in range(6):
            links = list(self._links(True, "--instance-id", instance))
            if links:
                _check(len(links) == 1 and links[0]["instance-id"] == instance,
                       "Expected exactly one OCI boot volume")
                if links[0]["lifecycle-state"] == "ATTACHED":
                    return self._id("bootvolume", links[0]["boot-volume-id"])
                _check(links[0]["lifecycle-state"] == "ATTACHING", "Unexpected OCI attachment state")
            if attempt < 5:
                time.sleep(2)
        raise ValueError("OCI boot attachment did not converge")

    def create_worker(self, name, machine_type, image, boot_gb, *, spot=False, disposable_boot=False):
        _check(self.enabled, "OCI changes disabled by profile")
        self._name(name)
        self.validate_offer(dict(machine_type=machine_type, image=image, boot_gb=boot_gb,
                                 spot=spot, disposable_boot=disposable_boot))
        subnet, _ = self._get("subnet", self.subnet)
        _check(subnet.get("prohibit-public-ip-on-vnic") is True and subnet["lifecycle-state"] == "AVAILABLE"
               and subnet.get("availability-domain") in (None, self.zone), "Require a private OCI subnet")
        source, _ = self._get("image", image)
        _check(source.get("lifecycle-state") == "AVAILABLE", "OCI image is not available")
        old = self._list("boot-volume")
        _check(not any(r["display-name"] in (name, name + "-boot") and r["lifecycle-state"] != "TERMINATED"
                       for r in old + self._list("instance")), "OCI name already in use")
        tags = dict(ccq_cluster=self.prefix, ccq_owner=name, ccq_kind="worker",
                    ccq_disposable="yes" if disposable_boot else "no")
        extra = []
        if machine_type in self.flex:
            shape = self.flex[machine_type]
            extra = ["--shape-config", json.dumps(dict(ocpus=shape["ocpus"], memoryInGBs=shape["memory_in_gbs"]))]
        launched = self._call("instance", "launch", *self.scope, "--display-name", name, "--shape", machine_type,
                              "--subnet-id", self.subnet, "--assign-public-ip", "false", "--assign-ipv6-ip", "false",
                              "--image-id", image, "--boot-volume-size-in-gbs", str(boot_gb),
                              "--instance-options", '{"areLegacyImdsEndpointsDisabled":true}',
                              "--freeform-tags", json.dumps(tags), *extra, wait="RUNNING")["data"]
        iid = self._id("instance", launched["id"])
        vm, _ = self._get("instance", iid)
        worker = self._worker(vm)
        _check(worker["name"] == name and worker["machine_type"] == machine_type
               and worker["status"] == "RUNNING" and worker["disposable_boot"] == disposable_boot
               and vm["image-id"] == image and vm["instance-options"]["are-legacy-imds-endpoints-disabled"] is True,
               "Unexpected OCI launch result")
        vnics = self._call("instance", "list-vnics", "--instance-id", iid, "--all")["data"]
        _check(len(vnics) == 1 and vnics[0]["subnet-id"] == self.subnet and vnics[0]["public-ip"] is None,
               "Unexpected OCI network configuration")
        bid = self._attached_boot(iid)
        _check(all(r["id"] != bid for r in old), "Launch reused an existing OCI boot volume")
        boot, reply = self._get("boot-volume", bid)
        _check(self._volume(boot) == boot_gb and boot["image-id"] == image, "Unexpected OCI boot source or size")
        inherited = _tags(boot)
        _check(all(tags.get(k) == v for k, v in inherited.items() if k.startswith("ccq_")),
               "Unexpected existing OCI boot tags")
        updated = dict(inherited, **tags, ccq_instance_id=iid)
        updated["ccq_kind"] = "boot"
        self._call("boot-volume", "update", "--boot-volume-id", bid, "--if-match", _etag(reply),
                   "--display-name", name + "-boot", "--freeform-tags", json.dumps(updated),
                   "--force", wait="AVAILABLE")
        found = [v for v in self.inventory()["workers"] if v["name"] == name]
        _check(found == [dict(worker, boot_id=bid, boot_gb=boot_gb)] and not worker["protected"],
               "OCI creation did not converge. Reconcile inventory.")
        return found[0]

    def remove_worker(self, name, instance_id, *, drained, delete_boot=False, expected_boot_id=None):
        _check(self.enabled, "OCI changes disabled by profile")
        _check(drained is True and type(delete_boot) is bool, "Require an idle, drained OCI worker")
        self._name(name)
        self._id("instance", instance_id)
        bid = self._id("bootvolume", expected_boot_id)
        raw, response = self._get("instance", instance_id)
        vm = self._worker(raw)
        _check(vm["name"] == name and vm["status"] == "RUNNING" and not vm["protected"],
               "Require an unprotected matching OCI worker")
        boot, _ = self._get("boot-volume", bid)
        volume = self._boot(boot)
        self._pair(vm, volume)
        _check(not delete_boot or (volume["disposable"] and _tags(boot).get("ccq_protected", "no") == "no"),
               "OCI boot volume is retained")
        _check(self._attached_boot(instance_id) == bid
               and not list(self._links(False, "--instance-id", instance_id)),
               "OCI boot ID changed or data volumes still attached")
        self._call("instance", "terminate", "--instance-id", instance_id, "--if-match", _etag(response),
                   "--preserve-boot-volume", "true", "--preserve-data-volumes-created-at-launch", "true",
                   "--force", wait="SUCCEEDED")
        terminated, _ = self._get("instance", instance_id)
        _check(terminated["lifecycle-state"] == "TERMINATED", "OCI termination did not converge")
        retained, reply = self._get("boot-volume", bid)
        _check(self._boot(retained) == dict(volume, workers=[])
               and not list(self._links(True, "--boot-volume-id", bid))
               and not list(self._links(False, "--volume-id", bid)), "OCI boot retention check failed")
        if delete_boot:
            _check(_tags(retained).get("ccq_protected", "no") == "no", "OCI boot volume is protected")
            self._call("boot-volume", "delete", "--boot-volume-id", bid, "--if-match", _etag(reply),
                       "--force", wait="TERMINATED")
            _check(all(r["id"] != bid or r["lifecycle-state"] == "TERMINATED"
                       for r in self._list("boot-volume")), "OCI boot volume deletion did not converge")
        return dict(name=name, instance_id=instance_id, removed=True, boot_disk=volume["name"],
                    boot_id=bid, boot_deleted=delete_boot)

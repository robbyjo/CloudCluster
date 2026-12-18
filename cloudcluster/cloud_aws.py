"""AWS CLI v2 adapter for private, on-demand EC2 workers with a single gp3 root."""
import hashlib
import json
import re
import subprocess


def _check(ok, reason):
    if not ok:
        raise ValueError(reason)


def _match(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value) is not None


def _id(prefix, value):
    _check(_match(prefix + r"-(?:[a-f0-9]{8}|[a-f0-9]{17})", value), f"Invalid AWS {prefix} ID")
    return value


def _one(rows, kind):
    _check(isinstance(rows, list) and len(rows) == 1 and isinstance(rows[0], dict),
           f"Require exactly one {kind}")
    return rows[0]


def _size(size):
    _check(type(size) is int and 10 <= size <= 65536, "Expected 10–65536 GiB of gp3 storage")
    return size


class AWS:
    def __init__(self, cfg, *, run=None):
        self.project, self.region, self.zone = cfg.get("project"), cfg.get("region"), cfg.get("zone")
        self.prefix = cfg.get("prefix")
        _check(cfg.get("provider") == "aws" and _match("[0-9]{12}", self.project),
               "Set project to the twelve-digit AWS account ID")
        _check(_match(r"[a-z]{2}(?:-[a-z]+)+-[0-9]+", self.region)
               and _match(self.region + "[a-z]", self.zone), "Expected a regional AWS availability zone")
        _check(_match(r"[a-z](?:[a-z0-9-]{0,38}[a-z0-9])?", self.prefix), "Invalid worker prefix")
        self.subnet = _id("subnet", cfg.get("subnet_id"))
        groups = cfg.get("security_group_ids")
        _check(isinstance(groups, list) and groups, "Specify dedicated security group IDs")
        self.groups = sorted(_id("sg", item) for item in groups)
        _check(len(self.groups) == len(set(self.groups)), "Duplicate security group")
        _check(cfg.get("idle_action", "keep") in ("keep", "remove"), "Expected idle_action keep or remove")
        self.enabled = cfg.get("allow_changes") is True
        self._run = run or subprocess.run

    def validate_offer(self, item):
        _check(isinstance(item, dict) and set(item) <= {
            "name", "machine_type", "image", "boot_gb", "disposable_boot", "hourly_usd", "capacity", "spot"
        }, "Unsupported AWS offer fields")
        _check(item.get("spot", False) is False, "Only on-demand EC2 is supported")
        _check(type(item.get("disposable_boot", False)) is bool, "Expected boolean disposable_boot")
        _check(_match(r"[a-z][a-z0-9-]*\.[a-z0-9-]+", item.get("machine_type")), "Invalid instance type")
        _id("ami", item.get("image"))
        _size(item.get("boot_gb"))

    def _call(self, action, *args):
        service = "sts" if action == "get-caller-identity" else "ec2"
        cmd = ["aws", service, action, *args, "--region", self.region, "--output", "json",
               "--no-cli-pager", "--no-cli-auto-prompt"]
        try:
            proc = self._run(cmd, capture_output=True, text=True, check=True,
                             timeout=720 if action == "wait" else 120)
            if action in ("wait", "delete-volume"):
                return
            result = json.loads(proc.stdout)
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            raise RuntimeError(f"AWS {action} failed. Check inventory before retrying.") from exc
        _check(isinstance(result, dict) and not result.get("NextToken"), "Incomplete AWS response")
        return result

    def _account(self):
        _check(self._call("get-caller-identity").get("Account") == self.project, "AWS account mismatch")

    def _name(self, name):
        _check(_match("[a-z][a-z0-9-]{0,56}[a-z0-9]", name) and name.startswith(self.prefix + "-"),
               "Expected a worker name with the configured prefix")
        return name

    def _token(self, name, disposable):
        # Bind the retention decision to the immutable launch request. Tags can be changed in EC2.
        return hashlib.sha256(f"{self.project}/{self.zone}/{name}/{disposable}".encode()).hexdigest()

    def _tags(self, name, kind, disposable):
        return dict(Name=name if kind == "worker" else name + "-boot", ccq_cluster=self.prefix,
                    ccq_kind=kind, ccq_owner=name, ccq_disposable="yes" if disposable else "no")

    def _ownership(self, row, kind):
        tags = {item["Key"]: item["Value"] for item in row["Tags"]}
        name = self._name(tags.get("ccq_owner"))
        disposable = tags.get("ccq_disposable") == "yes"
        _check(len(tags) == len(row["Tags"]) and self._tags(name, kind, disposable).items() <= tags.items(),
               "AWS ownership or retention tags changed")
        return name, disposable

    def _instances(self, *args):
        result = self._call("describe-instances", *args)
        for reservation in result["Reservations"]:
            _check(reservation.get("OwnerId") == self.project, "EC2 owner changed")
            for row in reservation["Instances"]:
                if row["State"]["Name"] != "terminated":
                    yield row

    def _worker(self, row):
        name, disposable = self._ownership(row, "worker")
        rid = _id("i", row["InstanceId"])
        _check(row["Placement"]["AvailabilityZone"] == self.zone and row["SubnetId"] == self.subnet
               and row.get("ClientToken") == self._token(name, disposable), "Worker scope or launch token mismatch")
        _check(not row.get("InstanceLifecycle") and not row.get("IamInstanceProfile")
               and row.get("RootDeviceType") == "ebs", "Expected an on-demand EBS worker without an IAM profile")
        nic = _one(row["NetworkInterfaces"], "network interface")
        _check(not row.get("PublicIpAddress") and not nic.get("Association") and not nic.get("Ipv6Addresses")
               and not any(addr.get("Association") for addr in nic.get("PrivateIpAddresses", []))
               and sorted(g["GroupId"] for g in row["SecurityGroups"]) == self.groups,
               "Worker network no longer matches the private profile")
        options = row["MetadataOptions"]
        _check(options["HttpTokens"] == "required" and options["InstanceMetadataTags"] == "enabled"
               and options["HttpPutResponseHopLimit"] == 1 and options["HttpEndpoint"] == "enabled",
               "Expected IMDSv2 with instance tags and a hop limit of one")
        drive = _one(row["BlockDeviceMappings"], "root mapping without additional data disks")
        ebs = drive["Ebs"]
        _check(drive["DeviceName"] == row["RootDeviceName"] and ebs.get("Status") == "attached"
               and ebs.get("DeleteOnTermination") is False, "Root must be attached with auto-delete disabled")
        attr = self._call("describe-instance-attribute", "--instance-id", rid,
                          "--attribute", "disableApiTermination")
        _check(attr.get("InstanceId") == rid and type(attr["DisableApiTermination"]["Value"]) is bool,
               "Could not check EC2 termination protection")
        return dict(name=name, instance_id=rid, machine_type=row["InstanceType"], spot=False,
                    status=row["State"]["Name"].upper(), protected=attr["DisableApiTermination"]["Value"],
                    boot_disk=name + "-boot", boot_id=_id("vol", ebs["VolumeId"]),
                    disposable_boot=disposable, attached=[name + "-boot"])

    def _disk(self, row, vm=None):
        owner, disposable = self._ownership(row, "boot")
        rid = _id("vol", row["VolumeId"])
        _check(row["AvailabilityZone"] == self.zone and row["VolumeType"] == "gp3"
               and row["Iops"] == 3000 and row["Throughput"] == 125
               and row.get("Encrypted") is True and not row.get("MultiAttachEnabled"),
               "Expected an encrypted zonal gp3 root with baseline IOPS and throughput")
        if vm is None:
            _check(row["State"] == "available" and row["Attachments"] == [], "Boot volume is still in use")
        else:
            attach = _one(row["Attachments"], "EBS attachment")
            _check(vm["name"] == owner and vm["boot_id"] == rid and vm["disposable_boot"] == disposable
                   and attach["InstanceId"] == vm["instance_id"] and attach["State"] == "attached"
                   and attach.get("DeleteOnTermination") is False and row["State"] == "in-use",
                   "Mismatched root volume or unsafe attachment")
        return dict(name=owner + "-boot", disk_id=rid, disk_type="gp3", size_gb=_size(row["Size"]),
                    owner=owner, boot=True, disposable=disposable, workers=[owner] if vm else [],
                    instance_id=None)

    def inventory(self):
        self._account()
        filters = ("--filters", f"Name=tag:ccq_cluster,Values={self.prefix}",
                   f"Name=availability-zone,Values={self.zone}")
        workers = [self._worker(row) for row in self._instances(*filters)]
        by_boot = {vm["boot_id"]: vm for vm in workers}
        volumes = self._call("describe-volumes", *filters)["Volumes"]
        disks = [self._disk(v, by_boot.get(v["VolumeId"])) for v in volumes]
        for items, key in ((workers, "instance_id"), (disks, "disk_id")):
            _check(len({r["name"] for r in items}) == len(items) == len({r[key] for r in items}),
                   "Duplicate inventory name or ID")
            items.sort(key=lambda r: r["name"])
        sizes = {d["disk_id"]: d["size_gb"] for d in disks}
        _check(len(by_boot) == len(workers) and by_boot.keys() <= sizes.keys(), "Missing or shared root")
        for vm in workers:
            vm["boot_gb"] = sizes[vm["boot_id"]]
        return dict(workers=workers, disks=disks)

    def _volume(self, rid, vm=None):
        rows = self._call("describe-volumes", "--volume-ids", rid)["Volumes"]
        volume = self._disk(_one(rows, "boot volume"), vm)
        _check(volume["disk_id"] == rid, "EBS volume ID changed")
        return volume

    def _get(self, name, rid, expected_image=None):
        row = _one(list(self._instances("--instance-ids", rid)), "EC2 worker")
        _check(row["InstanceId"] == rid, "EC2 instance ID changed")
        _check(expected_image is None or row.get("ImageId") == expected_image, "Worker AMI changed")
        vm = self._worker(row)
        _check(vm["name"] == name and vm["status"] == "RUNNING", "Expected the named running worker")
        vm["boot_gb"] = self._volume(vm["boot_id"], vm)["size_gb"]
        return vm

    def _type(self, machine_type):
        rows = self._call("describe-instance-types", "--instance-types", machine_type)["InstanceTypes"]
        shape = _one(rows, "instance type")
        _check(shape["InstanceType"] == machine_type and shape.get("InstanceStorageSupported") is False,
               "Choose an EBS-only instance type without ephemeral instance storage")
        return shape

    def _preflight(self, name, machine_type, image, boot_gb):
        subnet = _one(self._call("describe-subnets", "--subnet-ids", self.subnet)["Subnets"], "subnet")
        _check(subnet["SubnetId"] == self.subnet and subnet["AvailabilityZone"] == self.zone
               and subnet["OwnerId"] == self.project and subnet["State"] == "available"
               and subnet.get("MapPublicIpOnLaunch") is False and not subnet.get("AssignIpv6AddressOnCreation"),
               "Expected a private subnet in the configured account and zone")
        groups = self._call("describe-security-groups", "--group-ids", *self.groups)["SecurityGroups"]
        _check(sorted(g["GroupId"] for g in groups) == self.groups
               and all(g["VpcId"] == subnet["VpcId"] and g["OwnerId"] == self.project for g in groups),
               "Unexpected security group owner or VPC")
        shape = self._type(machine_type)
        rows = self._call("describe-images", "--owners", "self", "--image-ids", image)["Images"]
        ami = _one(rows, "worker AMI")
        root = _one(ami["BlockDeviceMappings"], "AMI root mapping")
        _check(ami["ImageId"] == image and ami["OwnerId"] == self.project and ami.get("Public") is False
               and ami["State"] == "available" and ami.get("RootDeviceType") == "ebs" and not ami.get("Platform")
               and ami["Architecture"] in shape["ProcessorInfo"]["SupportedArchitectures"]
               and root["DeviceName"] == ami["RootDeviceName"] and root["Ebs"]["VolumeSize"] <= boot_gb,
               "Expected a compatible private AMI with one EBS root fitting the offer")
        _check(not list(self._instances("--filters", "Name=tag:Name,Values=" + name))
               and not self._call("describe-volumes", "--filters", "Name=tag:Name,Values=" + name + "-boot")["Volumes"],
               "Worker or boot disk name in use")
        return ami["RootDeviceName"]

    def create_worker(self, name, machine_type, image, boot_gb, *, spot=False, disposable_boot=False):
        _check(self.enabled, "AWS changes disabled")
        self._name(name)
        self.validate_offer(dict(machine_type=machine_type, image=image, boot_gb=boot_gb,
                                 spot=spot, disposable_boot=disposable_boot))
        self._account()
        root = self._preflight(name, machine_type, image, boot_gb)
        tags = [dict(ResourceType=resource, Tags=[dict(Key=k, Value=v) for k, v in
                 self._tags(name, kind, disposable_boot).items()])
                for resource, kind in (("instance", "worker"), ("volume", "boot"))]
        ebs = dict(VolumeType="gp3", VolumeSize=boot_gb, Iops=3000, Throughput=125,
                   Encrypted=True, DeleteOnTermination=False)
        result = self._call("run-instances", "--count", "1", "--client-token", self._token(name, disposable_boot),
                            "--image-id", image, "--instance-type", machine_type,
                            "--placement", "AvailabilityZone=" + self.zone, "--subnet-id", self.subnet,
                            "--security-group-ids", *self.groups, "--no-associate-public-ip-address",
                            "--metadata-options", "HttpTokens=required,HttpEndpoint=enabled,"
                            "HttpPutResponseHopLimit=1,InstanceMetadataTags=enabled",
                            "--block-device-mappings", json.dumps([dict(DeviceName=root, Ebs=ebs)]),
                            "--tag-specifications", json.dumps(tags))
        _check(result.get("OwnerId") == self.project, "Unexpected launch account")
        rid = _id("i", _one(result["Instances"], "launched instance")["InstanceId"])
        self._call("wait", "instance-running", "--instance-ids", rid)
        self._account()
        vm = self._get(name, rid, image)
        _check(vm["machine_type"] == machine_type and vm["boot_gb"] == boot_gb
               and vm["disposable_boot"] == disposable_boot, "Unexpected launched worker shape")
        return vm

    def remove_worker(self, name, instance_id, *, drained, delete_boot=False, expected_boot_id=None):
        _check(self.enabled and drained is True and type(delete_boot) is bool, "Require enabled changes and drain")
        self._name(name)
        rid = _id("i", instance_id)
        self._account()
        vm = self._get(name, rid)
        boot = vm["boot_id"]
        _check(not vm["protected"] and boot == expected_boot_id, "Protected worker or changed boot ID")
        _check(not delete_boot or vm["disposable_boot"], "Boot disk is retained")
        self._type(vm["machine_type"])
        result = self._call("terminate-instances", "--instance-ids", rid)
        task = _one(result["TerminatingInstances"], "termination response")
        _check(task["InstanceId"] == rid and task["CurrentState"]["Name"] in ("shutting-down", "terminated"),
               "Unexpected termination response")
        self._call("wait", "instance-terminated", "--instance-ids", rid)
        self._call("wait", "volume-available", "--volume-ids", boot)
        self._account()
        volume = self._volume(boot)
        _check(volume["owner"] == name and volume["disposable"] == vm["disposable_boot"]
               and volume["size_gb"] == vm["boot_gb"], "Detached boot volume changed")
        if delete_boot:
            self._call("delete-volume", "--volume-id", boot)
            self._call("wait", "volume-deleted", "--volume-ids", boot)
        return dict(name=name, instance_id=rid, removed=True, boot_disk=vm["boot_disk"],
                    boot_id=boot, boot_deleted=delete_boot)

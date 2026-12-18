"""Zonal Azure workers in a dedicated resource group, using the Azure CLI.

Only a managed OS disk and VM are created. NICs are pre-provisioned, pinned
by GUID and always detached. As with other providers, the caller serializes
changes with cloud operators, enforces budgets and handles partial failures.
"""
import json
import re
import subprocess


_PART = r"[A-Za-z0-9](?:[A-Za-z0-9_.-]{0,78}[A-Za-z0-9_-])?"
_NAME = r"[a-z](?:[a-z0-9-]{0,53}[a-z0-9])?"
_SKU = "StandardSSD_LRS"
_TYPES = {"worker": "Microsoft.Compute/virtualMachines",
          "boot": "Microsoft.Compute/disks", "nic": "Microsoft.Network/networkInterfaces"}


def _check(condition, message):
    if not condition:
        raise ValueError(message)


def _match(pattern, value):
    return isinstance(value, str) and bool(re.fullmatch(pattern, value))


def _guid(value):
    _check(_match(r"[a-fA-F0-9]{8}-(?:[a-fA-F0-9]{4}-){3}[a-fA-F0-9]{12}", value)
           and value.replace("-", "").strip("0"), "Invalid Azure resource GUID")
    return value.lower()


def _same(left, right):
    return isinstance(left, str) and left.lower() == right.lower()


def _obj(value):
    _check(isinstance(value, dict), "Malformed Azure resource")
    return value


def _single(rows):
    _check(isinstance(rows, list) and len(rows) == 1, "Expected exactly one Azure network interface and IP")
    return _obj(rows[0])


def _size(gb):
    _check(type(gb) is int and 10 <= gb <= 4095, "Expected an Azure OS disk of 10–4095 GiB")
    return gb


class Azure:
    def __init__(self, cfg, *, run=None):
        _check(cfg.get("provider") == "azure", "Expected an Azure profile")
        self.project = _guid(cfg.get("project"))
        self.group, self.region = cfg.get("resource_group"), cfg.get("region")
        self.zone, self.prefix = cfg.get("zone"), cfg.get("prefix")
        _check(_match(_PART, self.group) and _match(r"[a-z][a-z0-9]{1,39}", self.region)
               and _match(r"[1-3]", self.zone) and _match(_NAME, self.prefix) and len(self.prefix) <= 40,
               "Invalid Azure resource group, region, availability zone or prefix")
        self._base = f"/subscriptions/{self.project}/resourceGroups/{self.group}/providers/"
        path = f"(?i)/subscriptions/{self.project}/resourceGroups/{_PART}/providers/"
        self._image = path + rf"Microsoft\.Compute/galleries/{_PART}/images/{_PART}/versions/[0-9]+\.[0-9]+\.[0-9]+"
        self.subnet, self.nsg = cfg.get("subnet_id"), cfg.get("network_security_group_id")
        _check(_match(path + rf"Microsoft\.Network/virtualNetworks/{_PART}/subnets/{_PART}", self.subnet)
               and _match(path + rf"Microsoft\.Network/networkSecurityGroups/{_PART}", self.nsg),
               "Expected subnet and network security group IDs in this subscription")
        self.nics = {self._name(k): _guid(v) for k, v in _obj(cfg.get("private_nics")).items()}
        _check(self.nics and len(set(self.nics.values())) == len(self.nics)
               and type(cfg.get("max_nodes")) is int and 0 <= cfg["max_nodes"] <= len(self.nics),
               "Provide a distinct private NIC and resource GUID for each potential Azure worker")
        self._run = run or subprocess.run

    def _name(self, name):
        _check(_match(_NAME, name) and name.startswith(self.prefix + "-"), "Invalid managed Azure name")
        return name

    def _id(self, kind, name):
        return self._base + _TYPES[kind] + "/" + name

    def validate_offer(self, item):
        allowed = {"name", "machine_type", "image", "boot_gb", "spot", "disposable_boot",
                   "hourly_usd", "capacity"}
        _check(set(_obj(item)) <= allowed and item.get("spot", False) is False
               and type(item.get("disposable_boot", False)) is bool, "Unsupported Azure offer or Spot option")
        _check(_match(r"Standard_[A-Za-z0-9][A-Za-z0-9_-]{0,63}", item.get("machine_type")),
               "Expected an Azure Standard VM size")
        _check(_match(self._image, item.get("image")), "Pin a private Azure Compute Gallery image version")
        _size(item.get("boot_gb"))

    def _call(self, *args, output=True):
        cmd = ["az", *args, "--subscription", self.project, "--only-show-errors",
               "--output", "json" if output else "none"]
        try:
            result = self._run(cmd, capture_output=True, text=True, timeout=960, check=True)
            return json.loads(result.stdout) if output else None
        except (OSError, subprocess.SubprocessError, ValueError) as exc:
            raise RuntimeError(f"Azure {args[0]} operation failed. Check inventory before retrying.") from exc

    def _resource(self, row, kind, name):
        tags = _obj(_obj(row).get("tags"))
        _check(row.get("name") == name and _same(row.get("id"), self._id(kind, name))
               and _same(row.get("location"), self.region) and row.get("provisioningState") == "Succeeded"
               and (kind == "nic" or row.get("zones") == [self.zone])
               and tags.get("ccq_cluster") == self.prefix and tags.get("ccq_kind") == kind,
               "Unexpected Azure ownership, location, identity or provisioning state")
        return tags

    def _disk(self, row):
        owner = self._name(_obj(_obj(row).get("tags")).get("ccq_owner"))
        name = owner + "-boot"
        tags = self._resource(row, "boot", name)
        _check(tags.get("ccq_disposable") in ("yes", "no")
               and _obj(row.get("sku")).get("name") == _SKU and row.get("osType") == "Linux"
               and row.get("networkAccessPolicy") == "DenyAll" and row.get("publicNetworkAccess") == "Disabled"
               and row.get("maxShares") in (None, 1),
               "Unexpected Azure boot disk policy or shared disk")
        user = row.get("managedBy")
        extended = row.get("managedByExtended")
        _check((user is None and row.get("diskState") == "Unattached" and extended in (None, []))
               or (_same(user, self._id("worker", owner)) and row.get("diskState") == "Attached"
                   and extended in (None, [], [user])),
               "Unexpected Azure disk attachment")
        return dict(name=name, disk_id=_guid(row.get("uniqueId")),
                    size_gb=_size(row.get("diskSizeGb", row.get("diskSizeGB"))),
                    workers=[owner] if user else [], disk_type=_SKU, owner=owner, boot=True,
                    disposable=tags["ccq_disposable"] == "yes", instance_id=None)

    def _nic(self, row, name):
        self._resource(row, "nic", name)
        ip = _single(row.get("ipConfigurations"))
        _check(name in self.nics and _guid(row.get("resourceGuid")) == self.nics[name]
               and _same(_obj(row.get("networkSecurityGroup")).get("id"), self.nsg)
               and _same(_obj(ip.get("subnet")).get("id"), self.subnet)
               and not row.get("enableIpForwarding") and not row.get("enableIPForwarding")
               and row.get("privateEndpoint") is None
               and ip.get("publicIPAddress") is None and ip.get("publicIpAddress") is None
               and not any(ip.get(k) for k in ("loadBalancerBackendAddressPools", "loadBalancerInboundNatRules",
                                               "applicationGatewayBackendAddressPools")),
               "Expected an approved private Azure NIC without public IP or load balancer")
        if row.get("virtualMachine") is not None:
            link = _obj(row["virtualMachine"]).get("id")
            _check(isinstance(link, str), "Missing Azure NIC attachment ID")
            return link
        return None

    def _nics(self):
        rows = self._call("network", "nic", "list", "--resource-group", self.group)
        _check(isinstance(rows, list) and len(rows) == len(self.nics), "Unexpected Azure NIC inventory")
        links = {}
        for row in rows:
            name = self._name(_obj(row).get("name"))
            _check(name not in links, "Duplicate Azure NIC name")
            links[name] = self._nic(row, name)
        return links

    def _worker(self, row, disks, nics):
        name = self._name(_obj(row).get("name"))
        tags = self._resource(row, "worker", name)
        storage = _obj(row.get("storageProfile"))
        os_disk = _obj(storage.get("osDisk"))
        disk = disks.get(name + "-boot")
        _check(disk and disk["workers"] == [name] and _guid(tags.get("ccq_boot_id")) == disk["disk_id"]
               and tags.get("ccq_disposable") == ("yes" if disk["disposable"] else "no")
               and storage.get("dataDisks") == [] and os_disk.get("deleteOption") == "Detach"
               and os_disk.get("name") == disk["name"] and os_disk.get("createOption") == "Attach"
               and _same(_obj(os_disk.get("managedDisk")).get("id"), self._id("boot", disk["name"])),
               "Azure worker must have only its verified, detachable boot disk")
        nic = tags.get("ccq_nic")
        ref = _single(_obj(row.get("networkProfile")).get("networkInterfaces"))
        _check(isinstance(nic, str) and nic in self.nics and _guid(tags.get("ccq_nic_id")) == self.nics[nic]
               and _same(nics.get(nic), row["id"]) and _same(ref.get("id"), self._id("nic", nic))
               and _obj(ref.get("properties", ref)).get("deleteOption") == "Detach"
               and not row.get("publicIps"), "Unsafe Azure NIC attachment or delete option")
        _check(row.get("priority") in (None, "Regular") and not row.get("identity"),
               "Unsupported Azure VM priority or assigned identity")
        state = row.get("powerState")
        return dict(name=name, instance_id=_guid(row.get("vmId")), spot=False,
                    status="RUNNING" if state == "VM running" else state or "UNKNOWN",
                    machine_type=_obj(row.get("hardwareProfile")).get("vmSize"),
                    boot_disk=disk["name"], boot_id=disk["disk_id"], attached=[disk["name"]],
                    protected=tags.get("ccq_protected", "no") != "no", boot_gb=disk["size_gb"],
                    disposable_boot=disk["disposable"])

    def _snapshot(self):
        def rows(*cmd):
            values = self._call(*cmd, "--resource-group", self.group)
            _check(isinstance(values, list), "Invalid Azure inventory")
            names = [_obj(r).get("name") for r in values]
            _check(all(isinstance(n, str) for n in names) and len(set(names)) == len(names),
                   "Missing or duplicate Azure name")
            return sorted(values, key=lambda r: r["name"])

        disks = {d["name"]: d for d in map(self._disk, rows("disk", "list"))}
        nics = self._nics()
        workers = [self._worker(r, disks, nics) for r in rows("vm", "list", "--show-details")]
        _check(len({w["instance_id"] for w in workers}) == len(workers)
               and len({d["disk_id"] for d in disks.values()}) == len(disks)
               and sum(bool(d["workers"]) for d in disks.values()) == len(workers)
               and sum(bool(v) for v in nics.values()) == len(workers), "Inconsistent Azure attachments or IDs")
        return dict(workers=workers, disks=list(disks.values())), nics

    def inventory(self):
        return self._snapshot()[0]

    def _wait(self, kind, name, condition):
        self._call(kind, "wait", "--resource-group", self.group, "--name", name, condition,
                   "--interval", "5", "--timeout", "900", output=False)

    def _image_check(self, image, size):
        definition = image.rsplit("/", 2)[0]
        source = _obj(self._call("sig", "image-definition", "show", "--ids", definition))
        version = _obj(self._call("sig", "image-version", "show", "--ids", image))
        profile = _obj(version.get("storageProfile"))
        os_disk = _obj(profile.get("osDiskImage"))
        _check(_same(source.get("id"), definition) and _same(version.get("id"), image)
               and source.get("osState") == "Specialized" and source.get("osType") == "Linux"
               and version.get("provisioningState") == "Succeeded" and not profile.get("dataDiskImages")
               and _same(version.get("location"), self.region)
               and _size(os_disk.get("sizeInGb", os_disk.get("sizeInGB"))) <= size,
               "Use a local specialized Linux image version with only a fitting OS disk")

    def create_worker(self, name, machine_type, image, boot_gb, *, spot=False, disposable_boot=False):
        self._name(name)
        self.validate_offer(dict(machine_type=machine_type, image=image, boot_gb=boot_gb, spot=spot,
                                 disposable_boot=disposable_boot))
        inventory, nics = self._snapshot()
        nic = min((k for k, v in nics.items() if v is None), default=None)
        _check(nic and not any(d["owner"] == name for d in inventory["disks"]),
               "Azure worker name in use or no available private NIC")
        self._image_check(image, boot_gb)
        boot = name + "-boot"
        retention = "yes" if disposable_boot else "no"
        created = self._call("disk", "create", "--resource-group", self.group, "--name", boot,
                             "--location", self.region, "--zone", self.zone, "--sku", _SKU,
                             "--size-gb", str(boot_gb), "--gallery-image-reference", image, "--os-type", "Linux",
                             "--network-access-policy", "DenyAll", "--public-network-access", "Disabled",
                             "--tags", f"ccq_cluster={self.prefix}", "ccq_kind=boot",
                             f"ccq_owner={name}", f"ccq_disposable={retention}")
        disk = self._disk(created)
        _check(disk["name"] == boot and disk["size_gb"] == boot_gb and not disk["workers"]
               and disk["disposable"] == disposable_boot, "Unexpected new Azure OS disk")
        self._detached(name, nic, disk)
        tags = dict(ccq_cluster=self.prefix, ccq_kind="worker", ccq_boot_id=disk["disk_id"],
                    ccq_nic=nic, ccq_nic_id=self.nics[nic], ccq_disposable=retention)
        os_disk = dict(name=boot, osType="Linux", createOption="Attach", deleteOption="Detach",
                       managedDisk=dict(id=self._id("boot", boot)))
        interface = dict(id=self._id("nic", nic), properties=dict(primary=True, deleteOption="Detach"))
        properties = dict(hardwareProfile=dict(vmSize=machine_type), priority="Regular",
                          storageProfile=dict(osDisk=os_disk, dataDisks=[]),
                          networkProfile=dict(networkInterfaces=[interface]))
        body = dict(location=self.region, zones=[self.zone], tags=tags, properties=properties)
        # A create-only ARM request cannot silently update a VM or create a
        # network, public IP, security group, SSH key or deployment template.
        uri = self._id("worker", name) + "?api-version=2025-04-01"
        result = _obj(self._call("rest", "--method", "put", "--uri", uri, "--headers", "If-None-Match=*",
                                 "--body", json.dumps(body, separators=(",", ":"))))
        _check(_same(result.get("id"), self._id("worker", name)), "Unexpected Azure create response")
        vm_id = _guid(_obj(result.get("properties")).get("vmId"))
        self._wait("vm", name, "--created")
        vm, _, _ = self._live(name, vm_id, disk["disk_id"])
        _check(vm["machine_type"] == machine_type and vm["boot_gb"] == boot_gb
               and vm["disposable_boot"] == disposable_boot, "Unexpected Azure worker shape")
        return vm

    def _detached(self, name, nic, disk):
        link = self._nic(self._call("network", "nic", "show", "--ids", self._id("nic", nic)), nic)
        actual = self._disk(self._call("disk", "show", "--ids", self._id("boot", name + "-boot")))
        _check(link is None and actual == dict(disk, workers=[]), "Azure disk or NIC changed or still attached")

    def _live(self, name, instance_id, boot_id):
        disk = self._disk(self._call("disk", "show", "--ids", self._id("boot", name + "-boot")))
        _check(disk["owner"] == name and (boot_id is None or disk["disk_id"] == _guid(boot_id)),
               "Azure boot disk changed")
        nics = self._nics()
        row = self._call("vm", "show", "--ids", self._id("worker", name), "--show-details")
        vm = self._worker(row, {disk["name"]: disk}, nics)
        _check(vm["name"] == name and vm["instance_id"] == _guid(instance_id), "Azure VM changed")
        return vm, row["tags"]["ccq_nic"], disk

    def remove_worker(self, name, instance_id, *, drained, delete_boot=False, expected_boot_id=None):
        self._name(name)
        _check(drained is True and type(delete_boot) is bool, "Require an idle, drained worker")
        vm, nic, disk = self._live(name, _guid(instance_id), expected_boot_id)
        _check(not vm["protected"] and vm["status"] == "RUNNING", "Require an unprotected running worker")
        _check(not delete_boot or disk["disposable"], "Azure boot disk is retained")
        self._call("vm", "delete", "--ids", self._id("worker", name), "--yes", output=False)
        self._wait("vm", name, "--deleted")
        self._detached(name, nic, disk)
        if delete_boot:
            self._call("disk", "delete", "--ids", self._id("boot", disk["name"]), "--yes", output=False)
            self._wait("disk", disk["name"], "--deleted")
        return dict(name=name, instance_id=vm["instance_id"], removed=True, boot_disk=disk["name"],
                    boot_id=disk["disk_id"], boot_deleted=delete_boot)

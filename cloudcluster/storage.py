"""Plan zonal persistent disk changes using operator-supplied monthly rates.

The caller serializes provider operations, verifies durable instance bindings
and keeps the admission barrier in place. This module never changes a hold or
mounts, formats, grows or inspects a guest filesystem.
"""
from fractions import Fraction
import json
import re
import time

from . import cloud_gcp as gcp, maintenance

# The compute adapters use one boot class each. Rates are operator supplied.
BOOT_TYPES = {"gcp": "pd-balanced", "aws": "gp3", "azure": "StandardSSD_LRS", "oci": "balanced"}


def _disk_identity(provider, value):
    if provider == "gcp":
        return gcp._id(value)
    patterns = {
        "aws": r"vol-(?:[0-9a-f]{8}|[0-9a-f]{17})",
        "azure": r"[0-9a-fA-F]{8}-(?:[0-9a-fA-F]{4}-){3}[0-9a-fA-F]{12}",
        "oci": r"ocid1\.(?:bootvolume|volume)\.[a-zA-Z0-9_.-]+",
    }
    if provider not in patterns or not isinstance(value, str) or not re.fullmatch(patterns[provider], value):
        raise ValueError("Expected an immutable disk ID for the configured provider")
    return value


def _price(value, field):
    if type(value) not in (int, float) or not 0 <= value < 2**63:
        raise ValueError(f"Invalid {field}")
    return Fraction(str(value))


def _managed(name, prefix):
    if not gcp._matches(gcp._NAME, name) or not name.startswith(prefix + "-"):
        raise ValueError("Expected a managed resource with the configured prefix")


def _index(inventory, prefix, group, key, provider="gcp"):
    rows = inventory.get(group)
    if not isinstance(rows, list):
        raise ValueError(f"Missing {group} inventory")
    items, ids = {}, set()
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"Invalid {group} inventory")
        name, resource_id = row.get("name"), _disk_identity(provider, row.get(key))
        _managed(name, prefix)
        if name in items or resource_id in ids:
            raise ValueError(f"Duplicate {group} name or ID")
        items[name] = row
        ids.add(resource_id)
    return items


class _Budget:
    def __init__(self, inventory, config):
        if not isinstance(inventory, dict) or not isinstance(config, dict):
            raise ValueError("Expected storage configuration and inventory objects")
        self.prefix = config.get("prefix")
        if not gcp._matches(gcp._NAME, self.prefix) or len(self.prefix) > 56:
            raise ValueError("Invalid cluster prefix")
        self.limit = config.get("max_storage_gb")
        if type(self.limit) is not int or not 0 <= self.limit < 2**63:
            raise ValueError("Invalid max_storage_gb")
        self.budget = _price(config.get("max_storage_monthly_usd"), "max_storage_monthly_usd")
        rates = config.get("storage_rates")
        provider = config.get("provider", "gcp")
        allowed = gcp.DISK_TYPES if provider == "gcp" else (BOOT_TYPES.get(provider),)
        if not isinstance(rates, dict) or not rates or not set(rates) <= set(allowed):
            raise ValueError("Set storage_rates for allowed persistent disk types")
        self.rates = {kind: _price(rate, "storage rate") for kind, rate in rates.items()}
        if not all(self.rates.values()):
            raise ValueError("Storage rates must be positive")
        self.disks = _index(inventory, self.prefix, "disks", "disk_id", provider)
        self.gb, self.monthly = 0, Fraction()
        for volume in self.disks.values():
            size = gcp._size(volume.get("size_gb"))
            self.gb += size
            self.monthly += size * self.rate(volume.get("disk_type"))

    def rate(self, kind):
        if not isinstance(kind, str) or kind not in self.rates:
            raise ValueError(f"Missing storage rate for disk type {kind}")
        return self.rates[kind]

    def totals(self, delta=0, kind=None):
        gb = self.gb + delta
        monthly = self.monthly + (delta * self.rate(kind) if delta else 0)
        # Keep detaching and releasing disks possible even after a budget cut.
        if delta > 0:
            if gb > self.limit:
                raise ValueError("Change exceeds max_storage_gb")
            if monthly > self.budget:
                raise ValueError("Change exceeds max_storage_monthly_usd")
        return dict(storage_gb=gb, storage_monthly_usd=float(monthly))


def usage(inventory, config):
    """Count every managed disk, including boot disks and detached volumes."""
    return _Budget(inventory, config).totals()


def check_growth(inventory, config, size_gb, disk_type=None):
    """Check aggregate growth, including boot storage for multiple new workers."""
    if type(size_gb) is not int or not 0 <= size_gb < 2**63:
        raise ValueError("Expected nonnegative aggregate storage growth in GB")
    kind = BOOT_TYPES[config.get("provider", "gcp")] if disk_type is None else disk_type
    return _Budget(inventory, config).totals(size_gb, kind)


def _idle(q, node, workers):
    if not isinstance(node, str) or node not in workers or workers[node].get("status") != "RUNNING":
        raise ValueError("Require a running managed worker in the current inventory")
    row = q.one("SELECT * FROM nodes WHERE name=?", node)
    info = maintenance.host_info(q, node)
    if json.loads(row["config"]).get("provider") != "gcp":
        raise ValueError("Expected a registered GCP node")
    if (not row["identity"] or row["seen"] is None
            or not -5 <= time.time() - row["seen"] <= q.stale_seconds
            or maintenance.check_host(q, node, info) or info["pending"] != 0):
        raise ValueError("Require a fresh, distinct worker heartbeat with no pending returns")
    if maintenance.active(q, node) or maintenance.shared_hold(q, node):
        raise ValueError("Finish maintenance before changing storage")
    activity = q.one("SELECT max(finished), count(*) - count(finished) FROM attempts WHERE node=?", node)
    if not row["hold"] or q.active(node) or activity[1]:
        raise ValueError("Require an idle, drained worker")
    # The worker can lose its acknowledgment after the coordinator commits a
    # return. Its previous heartbeat does not cover that outstanding transfer.
    if activity[0] is not None and info["seen"] < activity[0]:
        raise ValueError("Wait for a worker heartbeat after its last completed attempt")
    return gcp._id(workers[node]["instance_id"])


def change(q, provider, inventory, config, *, action, disk, node=None, size_gb=None,
           disk_type=None, disk_id=None, unmounted=False, execute=False, confirm_delete=False):
    """Check a plan or execute one action against a fresh, serialized inventory."""
    if action not in ("add", "grow", "detach", "delete"):
        raise ValueError("Expected add, grow, detach or delete")
    if any(type(flag) is not bool for flag in (unmounted, execute, confirm_delete)):
        raise ValueError("Expected boolean storage flags")
    if ((unmounted and action != "detach") or (confirm_delete and action != "delete")
            or (disk_type is not None and action != "add")
            or (size_gb is not None and action not in ("add", "grow"))
            or (disk_id is not None and action == "add") or (node is not None and action == "delete")):
        raise ValueError("Unexpected option for this storage action")
    budget = _Budget(inventory, config)
    _managed(disk, budget.prefix)
    workers = _index(inventory, budget.prefix, "workers", "instance_id")
    if maintenance.active(q, maintenance.COORDINATOR):
        raise ValueError("Coordinator maintenance is active")
    instance_id = None if action == "delete" else _idle(q, node, workers)
    volume = budget.disks.get(disk)
    requirements = []
    linked = {name for name, worker in workers.items()
              if disk in worker.get("attached", []) or disk == worker.get("boot_disk")}
    if action == "add":
        if volume or disk.endswith("-boot") or linked:
            raise ValueError("Choose an unused managed data disk name")
        if disk_type is None:
            disk_type = min(budget.rates, key=lambda kind: (budget.rates[kind], kind))
        delta = gcp._size(size_gb)
        recommendation = "Verify the new device and prepare its filesystem before increasing worker capacity."
    else:
        disk_id = gcp._id(disk_id)
        if not volume or gcp._id(volume["disk_id"]) != disk_id:
            raise ValueError("Disk is missing or its immutable ID changed")
        disk_type = volume["disk_type"]
        old = volume["size_gb"]
        if type(volume.get("boot")) is not bool:
            raise ValueError("Unknown disk role")
        if action == "delete":
            if volume.get("workers") != [] or linked:
                raise ValueError("Only detached disks can be deleted")
            if volume["boot"] and volume.get("disposable") is not True:
                raise ValueError("Retained boot disk cannot be deleted")
            if not confirm_delete:
                requirements.append("confirm_delete")
            size_gb, delta = old, -old
            recommendation = "Deletion is permanent. Verify retention and backups independently."
        else:
            if (volume["boot"] or volume.get("workers") != [node] or linked - {node}
                    or volume.get("owner", node) != node
                    or gcp._id(volume.get("instance_id", instance_id)) != instance_id
                    or disk not in workers[node].get("attached", [disk])):
                raise ValueError("Require a data disk attached exclusively to the matching worker")
            if action == "grow":
                delta = gcp._size(size_gb) - old
                if delta <= 0:
                    raise ValueError("Disk size must increase")
                recommendation = "Grow the guest filesystem and verify free space before increasing capacity."
            else:
                if not unmounted:
                    requirements.append("unmounted")
                size_gb, delta = old, 0
                recommendation = "Unmount first and adjust worker capacity. Detached storage remains billable."
    plan = dict(action=action, disk=disk, disk_id=disk_id, disk_type=disk_type, size_gb=size_gb,
                node=node, instance_id=instance_id, executed=False, result=None,
                before=budget.totals(), after=budget.totals(delta, disk_type), delta_gb=delta,
                max_storage_gb=budget.limit, max_storage_monthly_usd=float(budget.budget),
                monthly_usd_per_gb=float(budget.rate(disk_type)),
                delta_monthly_usd=float(delta * budget.rate(disk_type)),
                requirements=requirements, recommendation=recommendation)
    if not execute:
        return plan
    if requirements:
        raise ValueError("Explicit confirmation required for " + ", ".join(requirements))
    if action == "add":
        result = provider.add_disk(node, instance_id, disk, size_gb, disk_type=disk_type)
    elif action == "grow":
        result = provider.resize_disk(node, instance_id, disk, disk_id, size_gb)
    elif action == "detach":
        result = provider.remove_disk(node, instance_id, disk, disk_id, unmounted=True, delete=False)
    else:
        result = provider.delete_disk(disk, disk_id, confirmed=True)
    return dict(plan, executed=True, result=result)

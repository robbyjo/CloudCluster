"""Read a fixed set of aggregate irQTL reports without joining either scheduler."""
import json
import math
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_ROOT = Path("/mnt/disks/sdb/irqtl-analysis/output")
_META = Path("20261208T174159Z_gcp-capacity-review/metadata")
_ASSAYS = ("eQTL", "irQTL")
_PATHS = {
    "eQTL": _META / "trans-eqtl-production-progress.json",
    "irQTL": _META / "trans-ir-full-production-progress.json",
    "ledger": _META / "trans-shared-capacity.json",
    "maintenance": _META / "trans-secondary-cuda-hosts.json",
    "census": Path("20261210T145850Z_conditional-trans-retry/artifacts/"
                   "conditional-trans-completion/latest.json"),
    "disk": Path("20261209T183610Z_conditional-trans-disk-watch/metadata/disk-latest.json"),
}
_MAX_AGE = {"eQTL": 180, "irQTL": 180, "ledger": 180, "census": 405, "disk": 135}
_MAX_BYTES = 4 * 1024 * 1024


def _require(ok):
    if not ok:
        raise ValueError("unexpected aggregate schema")


def _count(n):
    _require(type(n) is int and 0 <= n < 2**63)
    return n


def _unique(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def _read(path):
    # No globbing, following report links, executing project code, or fallback
    # to the original assignments if a publisher has stopped.
    _require(path.resolve(strict=True) == path and path.is_file())
    with path.open("rb") as stream:
        payload = stream.read(_MAX_BYTES + 1)
    _require(len(payload) <= _MAX_BYTES)
    data = json.loads(payload, object_pairs_hook=_unique)
    _require(isinstance(data, dict))
    return data


def _queue(data):
    return {k: _count(data[k]) for k in ("active_models", "queued_models", "failed_models")}


def _census(data):
    _require(isinstance(data["alerts"], list))
    out = {"alert_count": len(data["alerts"]), "assays": {}}
    for name in _ASSAYS:
        row = data["assays"][name]
        summary = {k: _count(row[k]) for k in (
            "target", "accepted", "no_candidates", "remaining", "unresolved_failures",
            "accepted_last_60m",
        )}
        _require(summary["target"] > 0 and summary["target"] ==
                 summary["accepted"] + summary["no_candidates"] + summary["remaining"])
        errors = row["invalid_receipts"]
        _require(isinstance(errors, dict) and type(row["fully_verified"]) is bool)
        summary["receipt_errors"] = sum(_count(n) for n in errors.values())
        summary["publisher_verified"] = row["fully_verified"]
        if summary["publisher_verified"]:
            _require(not any(summary[k] for k in ("remaining", "receipt_errors", "unresolved_failures")))
        out["assays"][name] = summary
    return out


def _physical(label):
    """Use the scheduler's physical key internally, never in a published field."""
    _require(isinstance(label, str))
    host = label.partition("::")[0]
    _require(host and host.isprintable() and not any(c.isspace() for c in host)
             and not host.startswith("workspace-for-"))
    # The inventory-based disk publisher names the coordinator by its VM name.
    return "local" if host == "joehanes2" else host


def _disk(data):
    out = {k: _count(data[k]) for k in ("expected", "observed", "volumes")}
    _require(0 < out["expected"] and out["observed"] <= out["expected"])
    counts = Counter()
    margins = []
    reporters, devices = set(), set()
    _require(isinstance(data["filesystems"], list))
    for row in data["filesystems"]:
        host = _physical(row["host"])
        reporters.add(host)
        if "device" in row:
            device = row["device"]
            _require(isinstance(device, str) and device and (host, device) not in devices)
            devices.add((host, device))
        _require(row["status"] in ("ok", "watch", "warning", "critical"))
        counts[row["status"]] += 1
        free, floor = row["free_gib"], row["floor_gib"]
        _require(all(type(v) in (float, int) and math.isfinite(v) and 0 <= v < 2**63
                     for v in (free, floor)))
        margins.append(free - floor)
    _require(out["volumes"] == len(margins) >= out["observed"])
    if "missing" in data:
        _require(isinstance(data["missing"], dict))
        missing = {_physical(key) for key in data["missing"]}
        _require(len(missing) == len(data["missing"]) == out["expected"] - out["observed"]
                 and reporters.isdisjoint(missing))
    out["distinct_reporters"] = len(reporters)
    out["counts"] = dict(counts)
    out["min_margin_gib"] = round(min(margins), 3) if margins else None
    return reporters, out


def _ledger(data):
    hosts = data["hosts"]
    _require(isinstance(hosts, dict) and hosts)
    physical = set()
    headroom = workspace = 0
    for key, lane in hosts.items():
        total = _count(lane["total_slots"])
        headroom += max(0, total - _count(lane["eQTL_active"]) - _count(lane["reserved_irQTL"]))
        if key.startswith("workspace-for-"):
            workspace += total
        else:
            physical.add(_physical(key))
    _require(physical)
    return physical, {"physical_hosts": len(physical), "workspace_slots": workspace,
                      "reported_slots_before_caps": headroom}


def _maintenance(data):
    caps = data["max_combined_native_models"]
    _require(isinstance(caps, dict))
    return {host for host, cap in caps.items() if _count(cap) == 0}


def observe(root: Path = DEFAULT_ROOT) -> dict:
    """Return only allowlisted totals and fixed diagnostics, never a grant."""
    root = Path(root).absolute()
    now = datetime.now(timezone.utc)
    sources, parsed, alerts = {}, {}, []
    parsers = {"eQTL": _queue, "irQTL": _queue, "census": _census,
               "disk": _disk, "ledger": _ledger, "maintenance": _maintenance}
    for name, relative in _PATHS.items():
        source = sources[name] = {}
        try:
            data = _read(root / relative)
            if name in _MAX_AGE:
                stamp = datetime.fromisoformat(data["utc"].replace("Z", "+00:00"))
                age = (now - stamp).total_seconds()
                source["age_seconds"] = int(age)
                if not -5 <= age <= _MAX_AGE[name]:
                    source["state"] = "future" if age < 0 else "stale"
                    continue
            parsed[name] = parsers[name](data)
            source["state"] = "fresh" if name in _MAX_AGE else "configuration"
        except FileNotFoundError:
            source["state"] = "missing"
        except (OSError, RuntimeError, KeyError, AttributeError, TypeError, ValueError, OverflowError):
            source["state"] = "invalid"
    for name, source in sources.items():
        if name not in parsed:
            alerts.append(f"{name}.{source['state']}")

    hosts, capacity = parsed.get("ledger", (set(), {}))
    if hosts and "maintenance" in parsed:
        held = hosts & parsed["maintenance"]
        capacity["zero_capped_hosts"] = len(held)
        if held:
            alerts.append("maintenance.all_zero" if hosts == held else "maintenance.partial_zero")
    reporters, disk = parsed.get("disk", (set(), None))
    coverage_errors = []
    if disk:
        if disk["observed"] != disk["expected"]:
            coverage_errors.append("disk.incomplete")
        elif len(reporters) != disk["observed"]:
            coverage_errors.append("disk.reporter_count_mismatch")
        elif hosts and reporters != hosts:
            coverage_errors.append("disk.reporter_set_mismatch")
        if capacity and capacity["physical_hosts"] != disk["expected"]:
            coverage_errors.append("ledger.host_count_mismatch")
        alerts.extend(coverage_errors)
        if disk["counts"].get("ok", 0) != disk["volumes"] or (disk["min_margin_gib"] or 0) < 0:
            alerts.append("disk.pressure")
    census = parsed.get("census")
    if census:
        if census["alert_count"]:
            alerts.append("census.alerts")
        for name, row in census["assays"].items():
            if row["unresolved_failures"] or row["receipt_errors"]:
                alerts.append(f"{name}.review")
    queues = {name: parsed[name] for name in _ASSAYS if name in parsed}
    status = "attention" if alerts else "ok"
    if len(parsed) != len(_PATHS) or coverage_errors:
        status = "unknown"
    return {"status": status, "observed_utc": now.isoformat(), "sources": sources, "alerts": alerts,
            "capacity": capacity, "queues": queues, "disk": disk, "census": census}

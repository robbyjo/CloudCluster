"""Read a fixed set of aggregate irQTL reports without joining either scheduler."""
import hashlib
import json
import math
import re
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_ROOT = Path("/mnt/disks/sdb/irqtl-analysis/output")
_META = Path("20261208T174159Z_gcp-capacity-review/metadata")
_COMPLETION = Path("20261210T145850Z_conditional-trans-retry/artifacts/conditional-trans-completion")
_CERTIFICATE = _COMPLETION / "eQTL-verified.json"
_HANDOFF = _COMPLETION / "eQTL-to-irQTL-handoff.json"
_TERMINAL = ("complete", "isolated-failures-review")
_INVALID = (OSError, RuntimeError, KeyError, AttributeError, TypeError, ValueError, OverflowError)
_ASSAYS = ("eQTL", "irQTL")
_PATHS = {
    "eQTL": _META / "trans-eqtl-production-progress.json",
    "irQTL": _META / "trans-ir-full-production-progress.json",
    "ledger": _META / "trans-shared-capacity.json",
    "maintenance": _META / "trans-secondary-cuda-hosts.json",
    "census": _COMPLETION / "latest.json",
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
    return data, payload


def _stamp(data):
    return datetime.fromisoformat(data["utc"].replace("Z", "+00:00"))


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


def _terminal_pair(root, now, documents, census):
    """Verify the December eQTL publisher's terminal contract, never infer it from age."""
    progress, _ = documents["eQTL"]
    ledger, raw_ledger = documents["ledger"]
    current, _ = documents["census"]
    row = current["assays"]["eQTL"]
    totals = census["assays"]["eQTL"]
    queue = _queue(progress)
    failed = queue["failed_models"]
    _require(progress["stage"] == ("isolated-failures-review" if failed else "complete"))
    _require(not queue["active_models"] and not queue["queued_models"])
    workers = progress["worker_hosts"]
    _require(isinstance(workers, dict) and not any(_count(n) for n in workers.values()))
    _require(_count(progress["complete_panels"]) == 35)
    _require(_count(progress["full_gene_target"]) == totals["target"] == 53912)
    _require(_count(progress["verified_models"]) + failed == totals["accepted"])
    _require(_count(progress["no_candidate_traits"]) == totals["no_candidates"])

    # A superseded primary failure is allowed only when the independent
    # census verifies full coverage with no outstanding failures or errors.
    _require(totals["publisher_verified"] and row["all_expected_receipts"] is True
             and row["compute_drained"] is True and row["primary_live"] is False)
    _require(row["primary_utc"] == progress["utc"] and row["primary_stage"] == progress["stage"])
    for counter in ("active", "queued", "reported_failed", "reported_verified"):
        field = counter.removeprefix("reported_") + "_models"
        _require(_count(row["primary_" + counter]) == progress[field])

    cert, raw_cert = _read(root / _CERTIFICATE)
    release, _ = _read(root / _HANDOFF)
    _require(cert["assay"] == "eQTL" and cert["verified"] is True
             and cert["all_families_fully_checked"] is True
             and cert["drain_evidence"] == row["drain_evidence"] == "primary-terminal")
    _require(_count(cert["planned"]) == totals["target"])
    for key in ("accepted", "no_candidates"):
        _require(_count(cert[key]) == totals[key])
    for key in ("membership_source_sha256", "all_result_and_audit_sha256"):
        _require(re.fullmatch("[a-f0-9]{64}", cert[key]))
    _require(release["verified_eQTL_sha256"] == hashlib.sha256(raw_cert).hexdigest())
    _require(_stamp(progress) <= _stamp(cert) <= _stamp(current))
    _require(_stamp(progress) <= _stamp(ledger) <= _stamp(release))
    _require(_stamp(cert) <= _stamp(release) and (now - _stamp(release)).total_seconds() >= -5)
    if "existing_native_handoff" in release:
        _require(release["existing_native_handoff"] is True
                 and not {"all_lane_limits_preserved", "before_sha256", "after_sha256"}.intersection(release))
    else:
        _require(release["all_lane_limits_preserved"] is True
                 and re.fullmatch("[a-f0-9]{64}", release["before_sha256"])
                 and release["after_sha256"] == hashlib.sha256(raw_ledger).hexdigest()
                 and release["before_sha256"] != release["after_sha256"])

    _require(_count(ledger["version"]) == 1 and ledger["eqtl_complete"] is True)
    hosts, capacity = _ledger(ledger)
    allocated = 0
    for lane in ledger["hosts"].values():
        _require(type(lane["eQTL_only"]) is bool and lane["eQTL_active"] == 0)
        slots = _count(lane["ir_available"])
        _require(slots == (0 if lane["eQTL_only"] else lane["total_slots"]))
        allocated += slots
    del capacity["reported_slots_before_caps"]
    capacity.update(basis="static_allocation", allocated_irQTL_slots=allocated)
    return queue, (hosts, capacity)


def observe(root: Path = DEFAULT_ROOT) -> dict:
    """Return only allowlisted totals and fixed diagnostics, never a grant."""
    root = Path(root).absolute()
    now = datetime.now(timezone.utc)
    sources, parsed, alerts, documents = {}, {}, [], {}
    parsers = {"eQTL": _queue, "irQTL": _queue, "census": _census,
               "disk": _disk, "ledger": _ledger, "maintenance": _maintenance}
    for name, relative in _PATHS.items():
        source = sources[name] = {}
        try:
            data, raw = _read(root / relative)
            if name in ("eQTL", "ledger", "census"):
                documents[name] = (data, raw)
            if name in _MAX_AGE:
                age = (now - _stamp(data)).total_seconds()
                source["age_seconds"] = int(age)
                if not -5 <= age <= _MAX_AGE[name]:
                    source["state"] = "future" if age < 0 else "stale"
                    continue
            parsed[name] = parsers[name](data)
            source["state"] = "fresh" if name in _MAX_AGE else "configuration"
        except FileNotFoundError:
            source["state"] = "missing"
        except _INVALID:
            source["state"] = "invalid"
    terminal = ("eQTL" in documents and documents["eQTL"][0].get("stage") in _TERMINAL)
    released = ("ledger" in documents and documents["ledger"][0].get("eqtl_complete") is True)
    verified = "census" in parsed and parsed["census"]["assays"]["eQTL"]["publisher_verified"]
    if terminal or released or verified:
        # Require the whole pair even if just one publisher has aged out.
        # A fresh timestamp by itself cannot make a released ledger live.
        pair = ("eQTL", "ledger")
        for name in pair:
            parsed.pop(name, None)
        try:
            _require(all(sources[k]["state"] in ("fresh", "stale") for k in pair))
            parsed["eQTL"], parsed["ledger"] = _terminal_pair(root, now, documents, parsed["census"])
            sources["eQTL"].update(state="terminal", handoff_verified=True)
            sources["ledger"]["state"] = "static"
        except FileNotFoundError:
            alerts.append("handoff.missing")
        except _INVALID:
            alerts.append("handoff.unconfirmed")
        for name in pair:
            if name not in parsed and sources[name]["state"] == "fresh":
                sources[name]["state"] = "unconfirmed"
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

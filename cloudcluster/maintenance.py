"""Persistent admission barriers for host maintenance. No coordinator polling loop."""
import json
import time
import uuid
from pathlib import Path

from . import __version__, fleet

SCHEMA = """
CREATE TABLE IF NOT EXISTS worker_reports (
    node TEXT PRIMARY KEY REFERENCES nodes(name), boot TEXT, version TEXT,
    pending INTEGER, hook INTEGER, seen REAL
);
CREATE TABLE IF NOT EXISTS launch_hosts (
    token TEXT PRIMARY KEY REFERENCES attempts(token), boot TEXT, on_coordinator INTEGER
);
CREATE TABLE IF NOT EXISTS maintenance (
    id INTEGER PRIMARY KEY, target TEXT NOT NULL, reason TEXT NOT NULL,
    prior_hold TEXT NOT NULL, old_boot TEXT NOT NULL, target_version TEXT,
    phase TEXT NOT NULL, opened REAL, closed REAL, detail TEXT DEFAULT '',
    local_nodes TEXT NOT NULL DEFAULT '[]'
);
CREATE UNIQUE INDEX IF NOT EXISTS one_window ON maintenance(target) WHERE closed IS NULL;
"""

# Empty string denotes the coordinator. Node names cannot be empty.
COORDINATOR = ""


def boot_id():
    try:
        return str(uuid.UUID(Path("/proc/sys/kernel/random/boot_id").read_text().strip()))
    except (OSError, ValueError):
        return None


def heartbeat(pending, hook):
    return dict(boot=boot_id(), version=__version__, pending=pending, hook=bool(hook))


def record_report(q, node, report):
    # An old worker can still deliver results. Never reuse an older boot proof.
    if report is None:
        report = dict(boot=None, version="", pending=None, hook=False)
    else:
        if report["boot"] is not None:
            report = dict(report, boot=str(uuid.UUID(str(report["boot"]))))
        if (type(report["pending"]) is not int or report["pending"] < 0
                or type(report["hook"]) is not bool or not isinstance(report["version"], str)):
            raise ValueError("Invalid worker maintenance telemetry")
    q.sql("INSERT OR REPLACE INTO worker_reports VALUES(?,?,?,?,?,?)",
          (node, report["boot"], report["version"], report["pending"], report["hook"], time.time()))
    window = active(q, COORDINATOR)
    if window and window["old_boot"] == report["boot"]:
        local = json.loads(window["local_nodes"])
        if node not in local:
            q.sql("UPDATE maintenance SET local_nodes=? WHERE id=?",
                  (json.dumps(local + [node]), window["id"]))


def active(q, target):
    return q.sql("SELECT * FROM maintenance WHERE target=? AND closed IS NULL", (target,)).fetchone()


def get_ticket(q, ticket):
    return q.one("SELECT * FROM maintenance WHERE id=? AND closed IS NULL", ticket)


def barrier(ticket):
    return f"Maintenance #{ticket}"


def shared_hold(q, node):
    """A second name for the same host must not bypass an open worker ticket."""
    row = q.sql("""SELECT m.id FROM maintenance m
                   JOIN worker_reports w ON w.node=?
                   LEFT JOIN worker_reports owner ON owner.node=m.target
                   WHERE m.closed IS NULL AND m.target<>'' AND m.target<>w.node
                   AND w.boot IN (m.old_boot, owner.boot)""", (node,)).fetchone()
    return barrier(row["id"]) if row else ""


def write_hold(q, target, value):
    if target:
        q.sql("UPDATE nodes SET hold=? WHERE name=?", (value, target))
    else:
        q.sql("UPDATE control SET hold=?", (value,))


def host_info(q, target):
    if not target:
        return dict(boot=boot_id(), version=__version__, pending=0, hook=False, fresh=True)
    row = q.sql("SELECT * FROM worker_reports WHERE node=?", (target,)).fetchone()
    if not row:
        return dict(boot=None, version=None, pending=None, hook=False, fresh=False)
    return dict(row, fresh=-5 <= time.time() - row["seen"] <= q.stale_seconds)


def check_host(q, target, info):
    if not info["fresh"] or not info["boot"]:
        return "Require a fresh Linux boot identity"
    if target:
        coordinator_boot = boot_id()
        if not coordinator_boot:
            return "Require a Linux coordinator boot identity"
        if info["boot"] == coordinator_boot:
            return "Use coordinator maintenance for a same-host worker"
        other = q.sql("SELECT node FROM worker_reports WHERE boot=? AND node<>?",
                      (info["boot"], target)).fetchone()
        if other:
            return "Multiple registrations share this worker host"
    return None


def status(q, ticket, *, confirmed_update=False):
    target = ticket["target"]
    info = host_info(q, target)
    issues = []
    problem = check_host(q, target, info)
    if problem:
        issues.append(problem)
    current = q.one("SELECT hold FROM nodes WHERE name=?", target)[0] if target else q.hold()
    if current != barrier(ticket["id"]):
        issues.append("Admission hold changed")
    query = """SELECT j.status,h.boot,h.on_coordinator FROM jobs j
               LEFT JOIN launch_hosts h ON j.token=h.token
               WHERE j.status IN ('ASSIGNED','RUNNING','UNKNOWN','CANCELLING')"""
    rows = q.sql(query + " AND j.node=?", (target,)) if target else q.sql(query)
    blocking = continuing = parked = 0
    for row in rows:
        if row["status"] == "ASSIGNED":
            parked += 1
        elif (target or row["on_coordinator"] != 0 or not row["boot"]
              or row["boot"] in (ticket["old_boot"], info["boot"])):
            blocking += 1
        else:
            continuing += 1
    if blocking:
        issues.append("Unfinished local or unclassified tasks")
    pending = info["pending"]
    if not target:
        # A local worker may have sent a return but lost its acknowledgment.
        pending = q.one("""SELECT coalesce(sum(pending),0) FROM worker_reports
                           WHERE boot IN (?,?)""", ticket["old_boot"], info["boot"])[0]
    if pending:
        issues.append("Worker has unacknowledged returns")
    rebooted = bool(info["boot"] and info["boot"] != ticket["old_boot"])
    if rebooted and not target:
        for node in json.loads(ticket["local_nodes"]):
            worker = host_info(q, node)
            if not worker["fresh"] or worker["boot"] != info["boot"]:
                issues.append("Awaiting fresh postboot contact from a local worker")
                break
    phase = ticket["phase"]
    wanted = ticket["target_version"]
    if phase in ("DRAINING", "ARMED", "SCHEDULED", "UPDATING", "VERIFYING", "NEEDS_REBOOT") and rebooted:
        issues.append("Unexpected boot change before maintenance grant")
    if phase == "FAILED":
        issues.append("Update failed. Inspect the host log before recovery")
    if phase in ("EXECUTING", "REBOOTING"):
        if not rebooted:
            issues.append("Awaiting a different boot identity")
        elif wanted and info["version"] != wanted:
            issues.append("CloudCluster version mismatch")
        if phase == "EXECUTING" and rebooted and not confirmed_update:
            issues.append("Hook outcome unknown. Verify the update and use --confirm-update")
    if phase == "ARMED" and not info["hook"]:
        issues.append("No worker maintenance hook configured")
    return dict(id=ticket["id"], node=target or None, coordinator=not target, reason=ticket["reason"],
                phase=phase, blocking_tasks=blocking, remote_outstanding=continuing, parked=parked,
                pending_returns=pending, current_version=info["version"], target_version=wanted,
                rebooted=rebooted, blockers=issues, detail=ticket["detail"],
                ready_to_update=not issues and phase in ("DRAINING", "ARMED"),
                ready_to_finish=not issues and phase in ("EXECUTING", "REBOOTING"))


def windows(q):
    return [status(q, t) for t in q.sql("SELECT * FROM maintenance WHERE closed IS NULL ORDER BY id")]


def start(q, target, reason, target_version=None):
    if not reason.strip():
        raise ValueError("Provide a maintenance reason")
    with q.transaction():
        return open_ticket(q, target, reason, target_version)


def open_ticket(q, target, reason, target_version=None):
    """Caller holds a write transaction through the admission change."""
    fleet.guard(q, target)
    if active(q, target):
        raise ValueError("Maintenance already open on this target")
    prior = q.one("SELECT hold FROM nodes WHERE name=?", target)[0] if target else q.hold()
    info = host_info(q, target)
    problem = check_host(q, target, info)
    if problem:
        raise ValueError(problem)
    local = [] if target else [r[0] for r in q.sql(
        "SELECT node FROM worker_reports WHERE boot=? ORDER BY node", (info["boot"],))]
    ticket = q.sql("""INSERT INTO maintenance(target,reason,prior_hold,old_boot,target_version,
                   phase,opened,local_nodes) VALUES(?,?,?,?,?,'DRAINING',?,?)""",
                   (target, reason, prior, info["boot"], target_version,
                    time.time(), json.dumps(local))).lastrowid
    write_hold(q, target, barrier(ticket))
    q.event("MAINTENANCE_START", json.dumps([ticket, target or "coordinator", reason]))
    return status(q, get_ticket(q, ticket))


def transition(q, ticket, phase, detail=""):
    q.sql("UPDATE maintenance SET phase=?,detail=? WHERE id=?", (phase, detail, ticket))
    q.event("MAINTENANCE_" + phase, f"#{ticket} {detail}")


def arm(q, ticket, *, external=False, hook=None):
    """Authorize a single action. Only the worker may claim a remote hook."""
    with q.transaction():
        item = get_ticket(q, ticket)
        if item["phase"] != "DRAINING":
            raise ValueError("Maintenance already authorized")
        report = status(q, item)
        if not external and item["target"]:
            if hook:
                raise ValueError("Configure the update hook locally on the worker")
            if not host_info(q, item["target"])["hook"] or report["rebooted"]:
                raise ValueError("Require an enrolled preboot worker with a local maintenance hook")
            transition(q, ticket, "ARMED")
        else:
            if not report["ready_to_update"]:
                raise ValueError("Maintenance blocked: " + ", ".join(report["blockers"]))
            if not external and not hook:
                raise ValueError("Coordinator execution needs --hook PATH")
            if external and hook:
                raise ValueError("External maintenance does not run a hook")
            transition(q, ticket, "REBOOTING" if external else "EXECUTING",
                       "External update and reboot authorized" if external else "Coordinator hook granted")
        return status(q, get_ticket(q, ticket))


def offer(q, node):
    item = active(q, node)
    if item and item["phase"] == "ARMED" and status(q, item)["ready_to_update"]:
        return item["id"]
    return None


def claim(q, node, identity, ticket, boot):
    with q.transaction():
        q.one("SELECT name FROM nodes WHERE name=? AND identity=?", node, identity)
        item = get_ticket(q, ticket)
        if not node or item["target"] != node or item["old_boot"] != boot or offer(q, node) != ticket:
            return False
        transition(q, ticket, "EXECUTING", "Worker hook granted")
        return True


def result(q, node, identity, ticket, code):
    with q.transaction():
        if node:
            q.one("SELECT name FROM nodes WHERE name=? AND identity=?", node, identity)
        item = get_ticket(q, ticket)
        if item["target"] != node or item["phase"] != "EXECUTING" or type(code) is not int:
            raise ValueError("No matching grant")
        transition(q, ticket, "REBOOTING" if code == 0 else "FAILED", f"Hook exit {code}")
        return status(q, get_ticket(q, ticket))


def close(q, ticket, *, abort_reason=None, checked=False, confirmed_update=False):
    with q.transaction():
        item = get_ticket(q, ticket)
        target = item["target"]
        if abort_reason is None:
            report = status(q, item, confirmed_update=confirmed_update)
            if not checked or not report["ready_to_finish"]:
                raise ValueError("Cannot finish maintenance: " + ", ".join(report["blockers"] or ["Check host health"]))
            hold = item["prior_hold"]
            detail = "Postboot checks confirmed"
            if item["phase"] == "EXECUTING":
                detail += " and interrupted hook outcome independently verified"
            transition(q, ticket, "COMPLETE", detail)
        else:
            if not checked or not abort_reason.strip():
                raise ValueError("Confirm any hook stopped and give a reconciliation reason")
            hold = item["prior_hold"] or f"Review aborted maintenance #{ticket}"
            transition(q, ticket, "ABORTED", abort_reason)
        q.sql("UPDATE maintenance SET closed=? WHERE id=?", (time.time(), ticket))
        q.sql("UPDATE update_plans SET enabled=0 WHERE ticket=?", (ticket,))
        write_hold(q, target, hold)
        return dict(id=ticket, restored_hold=hold, aborted=abort_reason is not None)

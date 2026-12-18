"""Recurring updates. One bounded step per worker heartbeat or coordinator timer."""
import json
import os
from pathlib import Path
import subprocess
import time

from . import fleet, maintenance as m, update
from .runner import _publish

SCHEMA = """
CREATE TABLE IF NOT EXISTS update_plans (
    target TEXT PRIMARY KEY, period INTEGER NOT NULL, next_due REAL NOT NULL,
    enabled INTEGER NOT NULL, allow_reboot INTEGER NOT NULL,
    ticket INTEGER REFERENCES maintenance(id), last_result TEXT DEFAULT '', approved INTEGER,
    draining_until REAL DEFAULT 0
);
"""


def plans(q):
    return [dict(r) for r in q.sql("SELECT * FROM update_plans ORDER BY target")]


def schedule(q, targets, hours=0, *, allow_reboot=True, cancel=False):
    if not targets or type(hours) is not int or not 0 <= hours <= 8760:
        raise ValueError("Choose hosts and an interval from 0 to 8760 hours")
    with q.transaction():
        for target in targets:
            if target:
                q.one("SELECT name FROM nodes WHERE name=?", target)
            if m.active(q, target):
                raise ValueError("Reconcile the open maintenance ticket first")
            if cancel:
                q.sql("UPDATE update_plans SET enabled=0 WHERE target=?", (target,))
            else:
                q.sql("""INSERT OR REPLACE INTO update_plans
                         (target,period,next_due,enabled,allow_reboot) VALUES (?,?,?,1,?)""",
                      (target, hours * 3600, time.time(), allow_reboot))
            q.event("UNSCHEDULE" if cancel else "SCHEDULE", target or "coordinator")
        return plans(q)


def approve_reboot(q, ticket):
    with q.transaction():
        if m.get_ticket(q, ticket)["phase"] != "NEEDS_REBOOT":
            raise ValueError("No pending reboot request")
        q.sql("UPDATE update_plans SET approved=? WHERE ticket=?", (ticket, ticket))
        q.event("REBOOT_APPROVED", str(ticket))
        return plans(q)


def _available(q, target, info):
    if q.hold() or fleet.pending(q) or m.check_host(q, target, info):
        return False
    if not target:
        return True  # Local tasks still block execution through m.status().
    if (info["pending"] or q.one("SELECT hold FROM nodes WHERE name=?", target)[0]
            or m.shared_hold(q, target) or q.active(target)):
        return False
    return not q.sql("SELECT 1 FROM maintenance WHERE target<>'' AND closed IS NULL").fetchone()


def draining(q, node, now):
    """The latest worker heartbeat reserved this node to empty for an update."""
    return bool(q.sql("""SELECT 1 FROM update_plans WHERE target=? AND enabled=1
                       AND draining_until>?""", (node, now)).fetchone())


def defer_allocation(q, node, report):
    """Let one busy multi-slot worker empty without starving it behind new jobs.

    This only prevents new assignments. Existing assignments can still launch,
    and an idle peer may start its own update first.
    """
    if not report or not (report.get("scheduled") is True or report.get("automatic") is True):
        return False
    now = time.time()
    if not q.sql("SELECT 1 FROM update_plans WHERE target=? AND enabled=1 AND next_due<=?",
                 (node, now)).fetchone():
        return False
    if (m.check_host(q, node, m.host_info(q, node)) or fleet.pending(q)
            or q.sql("SELECT 1 FROM maintenance WHERE target<>'' AND closed IS NULL").fetchone()
            or q.sql("""SELECT 1 FROM update_plans WHERE target<>? AND enabled=1
                        AND draining_until>?""", (node, now)).fetchone()):
        return False
    q.sql("UPDATE update_plans SET draining_until=? WHERE target=?", (now + q.stale_seconds, node))
    return True


def next_action(q, target):
    """Grant in the poll transaction before allocating any new work."""
    plan = q.sql("SELECT * FROM update_plans WHERE target=? AND enabled=1", (target,)).fetchone()
    if not plan or plan["next_due"] > time.time():
        return None
    info = m.host_info(q, target)
    item = m.active(q, target)
    if not item:
        if not _available(q, target, info):
            return None
        ticket = m.open_ticket(q, target, "Scheduled software update")["id"]
        q.sql("UPDATE update_plans SET ticket=?,draining_until=0 WHERE target=?", (ticket, target))
        m.transition(q, ticket, "SCHEDULED")
        item = m.get_ticket(q, ticket)
    elif item["id"] != plan["ticket"]:
        return None
    ticket = item["id"]
    state = m.status(q, item)
    phase = state["phase"]
    if phase == "REBOOT_GRANTED" and state["rebooted"]:
        # Update success was committed before granting reboot. The shutdown
        # can cut off the reboot command's reply.
        m.transition(q, ticket, "REBOOTING", "New boot observed after grant")
        phase = "REBOOTING"
        state = m.status(q, m.get_ticket(q, ticket))
    if state["blockers"]:
        return None
    if phase in ("SCHEDULED", "UPDATING"):
        action = "update"
        if phase == "SCHEDULED":
            m.transition(q, ticket, "UPDATING")
    elif phase in ("NEEDS_REBOOT", "REBOOT_GRANTED") and (plan["allow_reboot"] or plan["approved"] == ticket):
        action = "reboot"
        if phase == "NEEDS_REBOOT":
            m.transition(q, ticket, "REBOOT_GRANTED", "Update succeeded, reboot required")
    elif phase in ("VERIFYING", "REBOOTING"):
        action = "health"
    else:
        return None
    return dict(ticket=ticket, action=action, boot=info["boot"])


def record(q, target, identity, grant, code):
    with q.transaction():
        if target:
            q.one("SELECT name FROM nodes WHERE name=? AND identity=?", target, identity)
        ticket, action = grant["ticket"], grant["action"]
        item = m.get_ticket(q, ticket)
        plan = q.one("SELECT * FROM update_plans WHERE target=? AND enabled=1", target)
        expected = {"UPDATING": "update", "REBOOT_GRANTED": "reboot",
                    "REBOOTING": "health", "VERIFYING": "health"}
        if (item["target"] != target or plan["ticket"] != ticket or type(code) is not int
                or expected.get(item["phase"]) != action or not action
                or grant["boot"] != m.host_info(q, target)["boot"]):
            raise ValueError("No matching scheduled maintenance action")
        if action == "update" and code in (0, 10):
            m.transition(q, ticket, "NEEDS_REBOOT" if code else "VERIFYING",
                         "Reboot required" if code else "No reboot needed")
        elif action == "reboot" and code == 0:
            m.transition(q, ticket, "REBOOTING")
        elif action == "health" and code == 0:
            state = m.status(q, item)
            if state["blockers"]:
                return state
            outcome = "Updated and rebooted" if state["rebooted"] else "Updated without reboot"
            m.transition(q, ticket, "COMPLETE", outcome)
            now = time.time()
            q.sql("UPDATE maintenance SET closed=? WHERE id=?", (now, ticket))
            q.sql("""UPDATE update_plans SET enabled=(period>0), next_due=?, last_result=?
                     WHERE target=?""", (now + plan["period"], outcome, target))
            m.write_hold(q, target, item["prior_hold"])
            return dict(id=ticket, phase="COMPLETE", detail=outcome)
        else:
            m.transition(q, ticket, "FAILED", f"{action} exit {code}")
        return m.status(q, m.get_ticket(q, ticket))


def run_host_action(grant, hook, health_hook, logdir):
    ticket, action = grant["ticket"], grant["action"]
    if (type(ticket) is not int or ticket < 1 or action not in ("update", "reboot", "health")
            or not grant["boot"] or grant["boot"] != m.boot_id()):
        raise ValueError("Invalid action or host boot changed")
    if action == "health":
        env = {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C.UTF-8",
               "CCQ_MAINTENANCE_TICKET": str(ticket), "CCQ_MAINTENANCE_ACTION": "health"}
        if os.name == "nt":
            env["SystemRoot"] = os.environ["SystemRoot"]
        try:
            check = update.check_hook(health_hook)
            return subprocess.run([str(check)], env=env, cwd=check.parent, timeout=60,
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL,
                                  stderr=subprocess.DEVNULL, check=False).returncode
        except (ValueError, OSError, subprocess.SubprocessError):
            return 125
    # Cache the outcome before replying. The create-only hook log also prevents
    # replay after a crash between execution and publishing this receipt.
    receipt = Path(logdir) / f"{action}-{ticket}.json"
    if receipt.exists():
        result = json.loads(receipt.read_bytes())
        if result["grant"] != grant or type(result["code"]) is not int:
            raise ValueError("Mismatched maintenance receipt")
        return result["code"]
    code = update.execute(hook, logdir, ticket, action=action)
    _publish(receipt, dict(grant=grant, code=code))
    return code


def tick(q, hook, health_hook):
    """One invocation can update and verify or request a reboot, then exits."""
    update.check_hook(hook)
    update.check_hook(health_hook)
    result = None
    for _ in range(2):
        with q.transaction():
            grant = next_action(q, m.COORDINATOR)
        if not grant:
            break
        code = run_host_action(grant, hook, health_hook, q.root / "maintenance")
        result = record(q, m.COORDINATOR, None, grant, code)
        if result["phase"] in ("FAILED", "COMPLETE", "REBOOTING"):
            break
    return dict(result=result, plans=plans(q), maintenance=m.windows(q))

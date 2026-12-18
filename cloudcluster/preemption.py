"""Opt-in cooperative preemption. A request never releases a launch grant."""
import json
import time

from . import automatic, maintenance
from .spec import INT_MAX

SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS checkpoint_workers (node TEXT PRIMARY KEY REFERENCES nodes(name));
CREATE TABLE IF NOT EXISTS preemptions (
    token TEXT PRIMARY KEY REFERENCES attempts(token),
    for_job INTEGER NOT NULL REFERENCES jobs(id), requested REAL NOT NULL, deadline REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS preempt_targets ON preemptions(for_job);
CREATE TABLE IF NOT EXISTS preemption_policy (
    id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL,
    min_gap INTEGER NOT NULL, max_per_job INTEGER NOT NULL
);
INSERT OR IGNORE INTO preemption_policy VALUES(1,0,10,3);
COMMIT;
"""


def settings(q):
    row = dict(q.one("SELECT enabled,min_gap,max_per_job FROM preemption_policy"))
    row["enabled"] = bool(row["enabled"])
    return row


def policy(q, enabled=None, gap=None, limit=None):
    if ((enabled is not None and type(enabled) is not bool)
            or any(x is not None and (type(x) is not int or not 1 <= x <= bound)
                   for x, bound in ((gap, INT_MAX), (limit, 100)))):
        raise ValueError("Expected a positive score gap and a request limit of 1 to 100")
    if any(x is not None for x in (enabled, gap, limit)):
        with q.transaction():
            q.sql("""UPDATE preemption_policy SET enabled=coalesce(?,enabled),
                     min_gap=coalesce(?,min_gap),max_per_job=coalesce(?,max_per_job)""",
                  (enabled, gap, limit))
            q.event("PREEMPTION_POLICY", json.dumps(settings(q), sort_keys=True))
    now = time.time()
    pending = [dict(row) | {"overdue": row["deadline"] < now} for row in q.sql("""
        SELECT a.job,a.number AS attempt,a.node,p.for_job,p.requested,p.deadline
        FROM preemptions p JOIN attempts a USING(token) WHERE a.finished IS NULL
        ORDER BY p.requested,a.job""")]
    return dict(settings(q), outstanding=pending)


def capable(q, node):
    return bool(q.sql("SELECT 1 FROM checkpoint_workers WHERE node=?", (node,)).fetchone())


def record(q, node, report):
    if report and report.get("checkpoint") is True:
        q.sql("INSERT OR IGNORE INTO checkpoint_workers VALUES(?)", (node,))
    else:
        q.sql("DELETE FROM checkpoint_workers WHERE node=?", (node,))


def _available_elsewhere(q, node, batch, spec, now):
    for other in q.sql("SELECT * FROM nodes WHERE name<>? AND hold='' AND seen BETWEEN ? AND ?",
                       (node, now - q.stale_seconds, now + 5)):
        name = other["name"]
        if maintenance.shared_hold(q, name) or automatic.draining(q, name, now):
            continue
        cfg = json.loads(other["config"])
        free = q.remaining(name, cfg, other["free_mb"])
        if not q.constraints(batch, spec, name, cfg, *free)[0]:
            return True
    return False


def choose(q, node, cfg, remaining, devices, slots, group, spec, policy, now):
    """Only interrupt one task if its verified return alone would suffice."""
    outstanding = q.sql("""SELECT a.node,a.token,j.status,p.for_job,p.deadline
        FROM preemptions p JOIN attempts a USING(token) JOIN jobs j ON j.id=a.job
        WHERE a.finished IS NULL AND (a.node=? OR p.for_job=?)""", (node, group.first)).fetchall()
    if outstanding:
        return next((r["token"] for r in outstanding if r["node"] == node and r["for_job"] == group.first
                     and r["status"] == "RUNNING" and r["deadline"] >= now), None)
    candidates = q.sql("""SELECT j.id,j.token,b.spec,
        j.priority-coalesce(t.nice,0)+coalesce(t.assigned_bonus,0)+coalesce(t.assigned_fairshare,0) AS score
        FROM jobs j JOIN batches b ON j.batch=b.id LEFT JOIN task_priority t ON t.job=j.id
        WHERE j.node=? AND j.status='RUNNING' AND j.batch<>?
          AND (SELECT count(*) FROM preemptions p JOIN attempts a USING(token)
               WHERE a.job=j.id) < ?
        ORDER BY score,j.id DESC""", (node, group.batch, policy["max_per_job"]))
    for job in candidates:
        if group.score - job["score"] < policy["min_gap"]:
            break
        source = json.loads(job["spec"])
        if not source.get("checkpoint"):
            continue
        freed = {k: remaining[k] + source[k] for k in remaining}
        possible = devices + [None] * source["gpus"]
        if q.constraints(group.batch, spec, node, cfg, freed, possible, slots + 1)[0]:
            continue
        if _available_elsewhere(q, node, group.batch, spec, now):
            return None
        q.sql("INSERT INTO preemptions VALUES(?,?,?,?)",
              (job["token"], group.first, now, now + source["checkpoint_grace"]))
        q.event("PREEMPT_REQUEST", f"for job {group.first} on {node}", job["id"])
        return job["token"]
    return None


def authorized(q, token):
    if not q.sql("SELECT 1 FROM preemptions WHERE token=?", (token,)).fetchone():
        raise ValueError("No checkpoint request for this attempt")


def resume(q, job_id, spec):
    # Use the latest accepted checkpoint even after a failed resume attempt.
    row = q.sql("""SELECT number,receipt FROM attempts WHERE job=? AND outcome='PREEMPTED'
                   ORDER BY number DESC LIMIT 1""", (job_id,)).fetchone()
    if not row:
        return None
    meta = json.loads(row["receipt"])["files"]["work/" + spec["checkpoint"]]
    return dict(attempt=row["number"], size=meta["size"], sha256=meta["sha256"])

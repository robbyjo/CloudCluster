"""Optional head-of-queue protection within a worker's existing admission lock."""
from collections import Counter
from contextlib import contextmanager
from copy import copy
import json
import time

from . import automatic, maintenance, priority

SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS backfill_windows (
    token TEXT PRIMARY KEY REFERENCES attempts(token),
    latest_start REAL NOT NULL,
    pending_since REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS backfill_expiry ON backfill_windows(latest_start);
CREATE TABLE IF NOT EXISTS backfill_policy (
    id INTEGER PRIMARY KEY CHECK(id=1), enabled INTEGER NOT NULL DEFAULT 0
);
INSERT OR IGNORE INTO backfill_policy VALUES (1,0);
COMMIT;
"""

_KEYS = ("cpus", "memory_mb", "scratch_mb", "gpus")


@contextmanager
def _snapshot(q):
    own = not q.db.in_transaction
    if own:
        q.sql("BEGIN")
    try:
        yield
    finally:
        if own:
            q.db.rollback()


def policy(q, enabled=None):
    if enabled is not None:
        if type(enabled) is not bool:
            raise ValueError("Backfill policy requires a boolean")
        with q.transaction():
            q.sql("UPDATE backfill_policy SET enabled=? WHERE id=1", (enabled,))
            q.event("BACKFILL_POLICY", "enabled" if enabled else "disabled")
    return {"enabled": bool(q.one("SELECT enabled FROM backfill_policy WHERE id=1")[0])}


def _fit(free, spec):
    if any(n < 0 for n in free.values()):
        return 0
    return max(0, min([free["slots"]] + [free[k] // spec[k] for k in _KEYS if spec[k]]))


def _use(free, spec, count):
    for k in _KEYS:
        free[k] -= spec[k] * count
    free["slots"] -= count


def _estimate(q, node, scores, available, need):
    """Project releases solely for grants still running on the reported boot."""
    rows = q.sql("""SELECT j.batch,a.launched,h.boot AS original,w.boot AS current
                    FROM jobs j JOIN attempts a ON a.token=j.token AND a.job=j.id
                    JOIN worker_reports w ON w.node=j.node
                    JOIN launch_hosts h ON h.token=a.token
                    WHERE j.node=? AND j.status='RUNNING' AND a.node=j.node
                    AND a.number=j.attempt AND a.launched IS NOT NULL AND a.finished IS NULL""", (node,))
    releases = []
    for row in rows:
        if row["original"] != row["current"] or row["launched"] > scores.now:
            continue
        spec = scores.resources(row["batch"])
        when = row["launched"] + spec["timeout"]
        if when > scores.now:
            releases.append((when, spec))
    future = available.copy()
    by_time = sorted(releases, key=lambda pair: pair[0])
    for i, (when, spec) in enumerate(by_time):
        _use(future, spec, -1)
        if i + 1 < len(by_time) and when == by_time[i + 1][0]:
            continue
        if _fit(future, need):
            _use(future, need, 1)
            return when, future

    return None, uncertain_spare(available, need)


def uncertain_spare(available, need):
    """Hold each required dimension even if no release time can be predicted."""
    spare = available.copy()
    _use(spare, need, 1)
    return {k: max(0, n) for k, n in spare.items()}


class Protection:
    """One worker's simulated head and remaining room at its projected start."""

    def __init__(self, q, now, row, before):
        self.q = q
        self.now = now
        self.row = row
        self._before = before
        self._spare = row["spare"].copy()

    def copy(self):
        other = copy(self)
        other._before = self._before.copy()
        other._spare = self._spare.copy()
        return other

    def _short(self, spec):
        when = self.row["estimated_start"]
        return when is not None and self.now + spec["timeout"] < when

    def limit(self, batch, spec, n):
        if self._short(spec):
            return n
        return min(n, self._before[batch] + _fit(self._spare, spec))

    def consume(self, batch, spec, n, *, token=None, pending_since=None):
        """Advance after a placement. Only real assignments carry a token."""
        if n < 0 or n > self.limit(batch, spec, n) or (token is not None and n != 1):
            raise ValueError("Placement would consume protected capacity")
        # Earlier tasks may be from the same array as a lower-ranked task.
        ahead = min(n, self._before[batch])
        self._before[batch] -= ahead
        if ahead == n:
            return
        if self._short(spec):
            if token is not None:
                latest = self.row["estimated_start"] - spec["timeout"]
                self.q.sql("INSERT INTO backfill_windows VALUES(?,?,?)",
                           (token, latest, pending_since))
        else:
            _use(self._spare, spec, n - ahead)

    def reason(self, batch, spec):
        if self.row["batch"] != batch and not self.limit(batch, spec, 1):
            return f"Protected capacity for task {self.row['job']}"
        return None


def _blocked_id(scores, group, ahead):
    if not ahead:
        return group.first
    # Do not pop tasks from the dispatcher's live selection cache.
    scan = copy(scores)
    scan._tasks = {}
    return scan.take(group, ahead + 1)[ahead][0]["id"]


def guard(q, node, cfg, free, *, scores=None, groups=None, identify=True):
    """Protect one blocked task. A planner can supply merged groups without task IDs."""
    with _snapshot(q):
        return _guard(q, node, cfg, free, scores, groups, identify)


def _guard(q, node, cfg, free, scores, groups, identify):
    if not node or not policy(q)["enabled"] or q.hold():
        return None
    scores = scores or priority.Scores(q)
    state = q.one("SELECT hold,seen FROM nodes WHERE name=?", node)
    if (state["hold"] or state["seen"] is None or not -5 <= scores.now - state["seen"] <= q.stale_seconds
            or maintenance.shared_hold(q, node) or automatic.draining(q, node, scores.now)):
        return None
    remaining, devices, slots = q.remaining(node, cfg, free)
    available = remaining | {"gpus": len(devices), "slots": slots}
    # A job that cannot fit this worker even with all commitments released
    # must not reserve it. Never predict an increase in measured free disk.
    total = {k: cfg[k] for k in ("cpus", "memory_mb", "scratch_mb")}
    total["scratch_mb"] = min(total["scratch_mb"], free - cfg["reserve_mb"])
    quota, before = {}, Counter()
    for group in scores.groups() if groups is None else groups:
        batch = group.batch
        spec = scores.resources(batch)
        if batch not in quota:
            reasons, limit = q.constraints(batch, spec, node, cfg, total, cfg["gpu_ids"], cfg["slots"])
            quota[batch] = 0 if reasons else (limit if spec["max_parallel"] else None)
        waiting = group.waiting
        if quota[batch] is not None:
            waiting = min(waiting, quota[batch])
            quota[batch] -= waiting
        if not waiting:
            continue
        fit = min(waiting, _fit(available, spec))
        before[batch] += fit
        _use(available, spec, fit)
        if fit == waiting:
            continue
        when, spare = _estimate(q, node, scores, available, spec)
        row = dict(node=node, job=_blocked_id(scores, group, fit) if identify else None,
                   batch=batch, score=group.score if identify else None, estimated_start=when, spare=spare)
        return Protection(q, scores.now, row, before)
    return None


def listing(q):
    rows = []
    with _snapshot(q):
        if not policy(q)["enabled"]:
            return []
        scores = priority.Scores(q)
        groups = scores.groups()
        for node in q.sql("SELECT name,config,free_mb FROM nodes ORDER BY name"):
            protection = guard(q, node["name"], json.loads(node["config"]), node["free_mb"],
                               scores=scores, groups=groups)
            if protection:
                rows.append(protection.row)
    return rows


def expire(q, token=None, *, now=None):
    """Retire expired pre-launch offers inside the poll or begin transaction."""
    if now is None:
        now = time.time()
    query = """SELECT w.token,w.pending_since,a.job
               FROM backfill_windows w JOIN attempts a ON w.token=a.token
               WHERE w.latest_start<=?"""
    if token is not None:
        query += " AND w.token=?"
    rows = list(q.sql(query, (now,) if token is None else (now, token)))
    count = 0
    for row in rows:
        grant, job = row["token"], row["job"]
        q.sql("DELETE FROM backfill_windows WHERE token=?", (grant,))
        # Never revoke a launch grant. A late receipt, lost acknowledgment
        # or cancellation still follows the ordinary reconciliation protocol.
        if not q.sql("""UPDATE attempts SET outcome='BACKFILL_EXPIRED',finished=?
                     WHERE token=? AND launched IS NULL AND finished IS NULL AND EXISTS (
                         SELECT 1 FROM jobs WHERE id=? AND status='ASSIGNED' AND token=?)""",
                     (now, grant, job, grant)).rowcount:
            continue
        q.sql("""UPDATE jobs SET status='PENDING',node=NULL,token=NULL,gpu_ids=NULL,
              updated=?,detail='Backfill window expired before launch' WHERE id=?""",
              (row["pending_since"], job))
        q.sql("UPDATE task_priority SET assigned_bonus=0,assigned_fairshare=0 WHERE job=?", (job,))
        q.event("BACKFILL_EXPIRED", job=job)
        count += 1
    return count


def retry_allowed(q, job, spec):
    """Count process failures, including the outcome just recorded by finish."""
    failures = q.one("""SELECT count(*) FROM attempts WHERE job=?
                      AND outcome IN ('FAILED','TIMEOUT')""", job["id"])[0]
    return failures <= spec["retries"]

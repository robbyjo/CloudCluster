"""Attempt accounting and optional weighted project fair share."""
from collections import Counter, defaultdict
from itertools import groupby
import json
import time

from . import fleet
from .spec import INT_MAX, _label


SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS node_rates (
    node TEXT PRIMARY KEY REFERENCES nodes(name), hourly_usd REAL NOT NULL CHECK(hourly_usd>=0)
);
CREATE TABLE IF NOT EXISTS attempt_rates (
    token TEXT PRIMARY KEY REFERENCES attempts(token),
    cpus INTEGER NOT NULL, gpus INTEGER NOT NULL, node_fraction REAL NOT NULL,
    hourly_usd REAL, rate_source TEXT NOT NULL, recorded REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS attempts_by_finish ON attempts(finished);
CREATE INDEX IF NOT EXISTS attempts_by_node ON attempts(node);
CREATE TABLE IF NOT EXISTS project_shares (
    project TEXT PRIMARY KEY, share INTEGER NOT NULL CHECK(share>0)
);
CREATE TABLE IF NOT EXISTS fairshare_policy (
    id INTEGER PRIMARY KEY CHECK(id=1), window_hours INTEGER NOT NULL, max_points INTEGER NOT NULL
);
INSERT OR IGNORE INTO fairshare_policy VALUES (1,168,0);
COMMIT;
"""


def arguments(sub):
    p = sub.add_parser("accounting", allow_abbrev=False, help="Resource allocations and estimated compute costs")
    p.add_argument("--project", type=_label)
    p.add_argument("--job", type=int, help="Task ID, including all attempts")
    p.add_argument("--node", type=_label)
    p.add_argument("--summary", action="store_true", help="Omit individual jobs and attempts")
    rate = p.add_mutually_exclusive_group()
    rate.add_argument("--hourly-usd", type=float, help="Set a node price for future assignments")
    rate.add_argument("--clear-rate", action="store_true", help="Clear a manually set price")
    p = sub.add_parser("fairshare", allow_abbrev=False, help="Manage rolling project usage and queue adjustments")
    p.add_argument("--project", type=_label)
    p.add_argument("--share", type=int, help="Positive relative weight for --project, default 1")
    p.add_argument("--window-hours", type=int, help="Rolling window, 1 to 8760 hours, default 168")
    p.add_argument("--max-points", type=int, help="Maximum score deduction, default 0 (disabled)")


def _rate(q, node):
    binding = fleet.binding(q, node)
    if binding:
        return binding["hourly_usd"], "cloud_binding"
    rate = q.sql("SELECT hourly_usd FROM node_rates WHERE node=?", (node,)).fetchone()
    return (rate[0], "node_rate") if rate else (None, "missing")


def assigned(q, job_id, node, token, spec, config, now):
    """Freeze the price and capacity at reservation time in the allocator transaction."""
    fractions = [1 / config["slots"]]
    for key in ("cpus", "memory_mb", "scratch_mb", "gpus"):
        if spec[key]:
            total = len(config["gpu_ids"]) if key == "gpus" else config[key]
            fractions.append(spec[key] / total)
    rate, source = _rate(q, node)
    inserted = q.sql("""INSERT INTO attempt_rates
                        SELECT token,?,?,?,?,?,? FROM attempts WHERE job=? AND node=? AND token=?
                        ON CONFLICT(token) DO NOTHING""",
                     (spec["cpus"], spec["gpus"], max(fractions), rate, source, now, job_id, node, token))
    if not inserted.rowcount:
        q.one("SELECT 1 FROM attempts WHERE job=? AND node=? AND token=?", job_id, node, token)


# Legacy attempts retain their immutable CPU and GPU requests. Never substitute
# a current price or current node shape for unavailable historical information.
_RESOURCES = """
    coalesce(r.cpus,json_extract(b.spec,'$.cpus')) AS cpus,
    coalesce(r.gpus,json_extract(b.spec,'$.gpus')) AS gpus
"""
_ATTEMPTS = """
    FROM attempts a JOIN jobs j ON j.id=a.job JOIN batches b ON b.id=j.batch
    LEFT JOIN attempt_rates r ON r.token=a.token
"""


def _policy(q):
    return dict(q.one("SELECT window_hours,max_points FROM fairshare_policy WHERE id=1"))


def _shares(q, now, policy, *, include_unused=False):
    shares = dict(q.sql("SELECT project,share FROM project_shares"))
    rows = q.sql(f"""WITH recent AS (
        SELECT b.project, {_RESOURCES}, a.finished IS NULL AS active,
               CASE WHEN a.launched IS NULL THEN 0 ELSE
                 max(0,min(coalesce(a.finished,:now),:now)-max(a.launched,:start)) END AS seconds
        {_ATTEMPTS} WHERE a.finished IS NULL OR a.finished > :start)
        SELECT project, sum(seconds*cpus)/3600.0 AS cpu_hours, sum(seconds*gpus)/3600.0 AS gpu_hours,
               sum(active*cpus) AS reserved_cpus, sum(active*gpus) AS reserved_gpus
        FROM recent GROUP BY project""", dict(now=now, start=now - policy["window_hours"] * 3600))
    usage = {r["project"]: dict(r) for r in rows}
    if include_unused:
        for name in set(shares) | {r[0] for r in q.sql("SELECT DISTINCT project FROM batches")}:
            usage.setdefault(name, dict(project=name, cpu_hours=0, gpu_hours=0,
                                        reserved_cpus=0, reserved_gpus=0))

    # Reserve one hour of scheduling weight immediately, even before launch.
    # This look-ahead is never used to calculate charges.
    cpu = {k: v["cpu_hours"] + v["reserved_cpus"] for k, v in usage.items()}
    gpu = {k: v["gpu_hours"] + v["reserved_gpus"] for k, v in usage.items()}
    total_cpu, total_gpu = sum(cpu.values()) or 1, sum(gpu.values()) or 1
    for name, item in usage.items():
        item["share"] = shares.get(name, 1)
        item["weighted_usage"] = max(cpu[name] / total_cpu, gpu[name] / total_gpu) / item["share"]
    largest = max((v["weighted_usage"] for v in usage.values()), default=0) or 1
    for item in usage.values():
        item["fairshare_points"] = -round(policy["max_points"] * (item["weighted_usage"] / largest))
    return usage


def snapshot(q, now):
    """One score adjustment per recently active project. Others receive zero."""
    policy = _policy(q)
    if not policy["max_points"]:
        return {}
    return {p: u["fairshare_points"] for p, u in _shares(q, now, policy).items()}


def _configure(q, a):
    if a.share is not None and not a.project:
        raise ValueError("Choose a project for --share")
    for value, low, high in ((a.share, 1, INT_MAX), (a.window_hours, 1, 8760), (a.max_points, 0, INT_MAX)):
        if value is not None and (type(value) is not int or not low <= value <= high):
            raise ValueError(f"Expected a fair-share setting in {low}..{high}")
    if any(x is not None for x in (a.share, a.window_hours, a.max_points)):
        with q.transaction():
            q.sql("""UPDATE fairshare_policy SET window_hours=coalesce(?,window_hours),
                     max_points=coalesce(?,max_points) WHERE id=1""", (a.window_hours, a.max_points))
            if a.share is not None:
                q.sql("INSERT OR REPLACE INTO project_shares VALUES(?,?)", (a.project, a.share))
            q.event("FAIRSHARE", json.dumps(dict(_policy(q), project=a.project, share=a.share)))


def _set_rate(q, a):
    if not a.node or a.project or a.job is not None or a.summary:
        raise ValueError("Set a price using --node alone with --hourly-usd or --clear-rate")
    if a.hourly_usd is not None and not 0 <= a.hourly_usd <= INT_MAX:
        raise ValueError("Expected a finite nonnegative node price")
    with q.transaction():
        q.one("SELECT name FROM nodes WHERE name=?", a.node)
        if fleet.binding(q, a.node):
            raise ValueError("Managed workers use their cloud binding price")
        if a.clear_rate:
            q.sql("DELETE FROM node_rates WHERE node=?", (a.node,))
        else:
            q.sql("INSERT OR REPLACE INTO node_rates VALUES(?,?)", (a.node, a.hourly_usd))
        rate, source = _rate(q, a.node)
        result = dict(node=a.node, hourly_usd=rate, rate_source=source)
        q.event("NODE_RATE", json.dumps(result))
        return result


def _costs(rows, now):
    """Integrate each task's share over one node's overlapping reservations.

    A CPU-heavy and a GPU-heavy job can each dominate a different resource.
    Scale the sum down to at most one node in each interval. Use a cumulative
    clock to avoid iterating over every concurrent task at each boundary.
    """
    events = []
    for i, row in enumerate(rows):
        end = now if row["finished"] is None else row["finished"]
        start = row["launched"] if row["launched"] is not None else end
        seconds = max(0, end - start)
        row.update(charged_seconds=seconds, reserved_seconds=max(0, end - row["assigned"]),
                   cpu_hours=seconds * row["cpus"] / 3600, gpu_hours=seconds * row["gpus"] / 3600,
                   estimated_usd=None if row["hourly_usd"] is None else 0.0)
        if seconds:
            events.extend(((start, 1, i), (end, -1, i)))
    active = clock = previous = 0.0
    mark = {}
    for when, sign, i in sorted(events):
        if mark:
            clock += (when - previous) / max(1, active)
        previous = when
        row = rows[i]
        weight = row["node_fraction"] or 1  # Conservatively include legacy overlap.
        active += sign * weight
        if sign == 1:
            mark[i] = clock
        else:
            duration = clock - mark.pop(i)
            if row["hourly_usd"] is not None:
                row["estimated_usd"] = duration * weight * row["hourly_usd"] / 3600
            if not mark:
                active = clock = 0.0


def _empty():
    return dict(attempts=0, outcomes=Counter(), charged_seconds=0, reserved_seconds=0,
                cpu_hours=0, gpu_hours=0, known_usd=0, missing_rate_attempts=0, unpriced_seconds=0)


def _add(total, row):
    total["attempts"] += 1
    total["outcomes"][row["status"]] += 1
    for key in ("charged_seconds", "reserved_seconds", "cpu_hours", "gpu_hours"):
        total[key] += row[key]
    if row["estimated_usd"] is None:
        total["missing_rate_attempts"] += 1
        total["unpriced_seconds"] += row["charged_seconds"]
    else:
        total["known_usd"] += row["estimated_usd"]


def _report(q, a, now):
    if a.job is not None:
        q.one("SELECT id FROM jobs WHERE id=?", a.job)
    if a.node:
        q.one("SELECT name FROM nodes WHERE name=?", a.node)
    query = f"""SELECT a.node, a.job, a.number AS attempt, a.assigned, a.launched, a.finished,
               coalesce(a.outcome,j.status) AS status, b.project, j.batch, {_RESOURCES},
               r.node_fraction, r.hourly_usd, coalesce(r.rate_source,'legacy') AS rate_source
               {_ATTEMPTS} WHERE ? IS NULL OR a.node=? ORDER BY a.node,a.job,a.number"""
    totals, projects, jobs, attempts = _empty(), defaultdict(_empty), defaultdict(_empty), []
    for _, group in groupby(q.sql(query, (a.node, a.node)), key=lambda r: r["node"]):
        rows = [dict(r) for r in group]
        # Filter only after computing overlap. A project view must agree with the whole fleet.
        _costs(rows, now)
        for row in rows:
            if (a.project and row["project"] != a.project) or (a.job is not None and row["job"] != a.job):
                continue
            _add(totals, row)
            _add(projects[row["project"]], row)
            if not a.summary:
                job = jobs[str(row["job"])]
                job["project"] = row["project"]
                _add(job, row)
                attempts.append(row)
    for total in (totals, *projects.values(), *jobs.values()):
        total["estimated_usd"] = None if total["unpriced_seconds"] else total["known_usd"]
    result = dict(as_of=now, basis="Estimated compute allocation cost in USD", totals=totals, projects=dict(projects))
    if a.node:
        rate, source = _rate(q, a.node)
        result["current_rate"] = dict(node=a.node, hourly_usd=rate, rate_source=source)
    if not a.summary:
        result.update(jobs=dict(jobs), attempts=sorted(attempts, key=lambda r: (r["job"], r["attempt"])))
    return result


def run(q, a):
    if a.command == "fairshare":
        _configure(q, a)
    elif a.hourly_usd is not None or a.clear_rate:
        return _set_rate(q, a)
    own = not q.db.in_transaction
    if own:
        q.sql("BEGIN")
    try:
        now = time.time()
        if a.command == "accounting":
            return _report(q, a, now)
        settings = _policy(q)
        projects = _shares(q, now, settings, include_unused=True)
        if a.project:
            projects = {a.project: projects[a.project]} if a.project in projects else {}
        return dict(settings, as_of=now, projects=projects)
    finally:
        if own:
            q.db.rollback()

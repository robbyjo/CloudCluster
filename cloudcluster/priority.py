"""One queue score shared by dispatch, inspection and compute planning."""
from collections import defaultdict
from dataclasses import dataclass
import json
import time

from . import accounting
from .spec import INT_MAX

SCHEMA = """
BEGIN IMMEDIATE;
CREATE TABLE IF NOT EXISTS task_priority (
    job INTEGER PRIMARY KEY REFERENCES jobs(id),
    nice INTEGER NOT NULL DEFAULT 0 CHECK (nice BETWEEN -20 AND 19),
    assigned_bonus INTEGER NOT NULL DEFAULT 0,
    assigned_fairshare INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS jobs_in_batch ON jobs(batch,status,id);
CREATE TABLE IF NOT EXISTS priority_policy (
    id INTEGER PRIMARY KEY CHECK (id=1), age_minutes INTEGER NOT NULL, age_cap INTEGER NOT NULL
);
INSERT OR IGNORE INTO priority_policy VALUES (1,0,0);
COMMIT;
"""


def validate(priority, nice):
    if type(priority) is not int or not -INT_MAX <= priority <= INT_MAX:
        raise ValueError(f"Priority must be an integer between {-INT_MAX} and {INT_MAX}")
    if type(nice) is not int or not -20 <= nice <= 19:
        raise ValueError("Nice must be an integer between -20 and 19")


def policy(q, minutes=None, cap=None):
    if minutes is not None or cap is not None:
        if (any(type(x) is not int or not 0 <= x <= INT_MAX for x in (minutes, cap))
                or bool(minutes) != bool(cap)):
            raise ValueError("Specify positive --age-minutes and --age-cap together or disable both")
        with q.transaction():
            q.sql("UPDATE priority_policy SET age_minutes=?,age_cap=? WHERE id=1", (minutes, cap))
            q.event("PRIORITY_POLICY", json.dumps(dict(age_minutes=minutes, age_cap=cap)))
    return dict(q.one("SELECT age_minutes,age_cap FROM priority_policy WHERE id=1"))


def renice(q, job, *, nice=None, priority=None, batch=False):
    if priority is None and nice is None:
        raise ValueError("Supply --nice or --priority")
    validate(0 if priority is None else priority, 0 if nice is None else nice)
    field = "batch" if batch else "id"
    with q.transaction():
        rows = list(q.sql(f"""SELECT j.id,j.priority,coalesce(p.nice,0) AS nice
                           FROM jobs j LEFT JOIN task_priority p ON j.id=p.job
                           WHERE j.{field}=? AND j.status='PENDING' ORDER BY j.id""", (job,)))
        if not rows:
            raise ValueError("No pending tasks for this ID")
        changed = 0
        for row in rows:
            base = row["priority"] if priority is None else priority
            value = row["nice"] if nice is None else nice
            if (base, value) == (row["priority"], row["nice"]):
                continue
            # Keep the original batch specification and pending timestamp intact.
            q.sql("UPDATE jobs SET priority=? WHERE id=?", (base, row["id"]))
            q.sql("""INSERT INTO task_priority(job,nice) VALUES(?,?)
                     ON CONFLICT(job) DO UPDATE SET nice=excluded.nice""", (row["id"], value))
            detail = dict(old_priority=row["priority"], old_nice=row["nice"], priority=base, nice=value)
            q.event("RENICE", json.dumps(detail, sort_keys=True), row["id"])
            changed += 1
        result = dict(id=job, scope="batch" if batch else "task", pending=len(rows), changed=changed)
        if priority is not None:
            result["priority"] = priority
        if nice is not None:
            result["nice"] = nice
        return result


@dataclass
class Group:
    batch: int
    score: int
    first: int
    waiting: int


class Scores:
    """Freeze one observation time, even across a large array or a long poll."""
    def __init__(self, q):
        self.q = q
        self.now = time.time()
        self.penalties = accounting.snapshot(q, self.now)
        settings = policy(q)
        self.period = settings["age_minutes"] * 60
        self.cap = settings["age_cap"]
        self._ready = {}
        self._resources = {}
        self._split = set()
        self._tasks = {}

    def resources(self, batch):
        """Cache placement constraints without retaining scripts or large index arrays."""
        if batch not in self._resources:
            spec = json.loads(self.q.one("SELECT spec FROM batches WHERE id=?", batch)[0])
            self._resources[batch] = {k: spec[k] for k in (
                "project", "partition", "cpus", "memory_mb", "scratch_mb", "gpus", "gpu_type",
                "after", "max_parallel", "timeout")}
            if spec.get("checkpoint"):
                self._resources[batch]["checkpoint"] = spec["checkpoint"]
        return self._resources[batch]

    def _after(self, batch):
        if batch not in self._ready:
            parents = self.resources(batch)["after"]
            ready = 0
            for parent in parents:
                row = self.q.one("""SELECT max(updated),sum(status<>'SUCCEEDED')
                                    FROM jobs WHERE batch=?""", parent)
                if row[1] or row[0] is None:
                    ready = None
                    break
                ready = max(ready, row[0])
            self._ready[batch] = ready
        return self._ready[batch]

    def bonus(self, batch, since):
        if not self.period:
            return 0
        ready = self._after(batch)
        if ready is None:
            return 0
        elapsed = max(0, self.now - max(ready, since))
        return min(self.cap, int(elapsed // self.period))

    def factors(self, row):
        age = (self.bonus(row["batch"], row["updated"]) if row["status"] == "PENDING"
               else row["assigned_bonus"])
        fair = (self.penalties.get(row["project"], 0) if row["status"] == "PENDING"
                else row["assigned_fairshare"])
        return dict(priority=row["priority"], nice=row["nice"], age_points=age,
                    fairshare_points=fair, score=row["priority"] - row["nice"] + age + fair)

    def adjustment(self, batch):
        return self.penalties.get(self.resources(batch)["project"], 0) if self.penalties else 0

    def groups(self):
        # Tasks within a submission have contiguous IDs. Keep one count per
        # batch and score, even when different adjustments lead to a tie.
        rows = self.q.sql("""SELECT j.batch, j.priority-coalesce(p.nice,0) AS adjusted,
                            CASE WHEN ? THEN j.updated ELSE 0 END AS since,
                            min(j.id) AS first,count(*) AS waiting
                            FROM jobs j LEFT JOIN task_priority p ON p.job=j.id
                            WHERE j.status='PENDING' GROUP BY j.batch,adjusted,since""", (self.period,))
        groups = {}
        for row in rows:
            batch = row["batch"]
            score = row["adjusted"] + self.bonus(batch, row["since"]) + self.adjustment(batch)
            group = groups.setdefault((batch, score), Group(batch, score, row["first"], 0))
            group.first = min(group.first, row["first"])
            group.waiting += row["waiting"]
        seen = set()
        for batch, _ in groups:
            if batch in seen:
                self._split.add(batch)
            seen.add(batch)
        return sorted(groups.values(), key=lambda g: (-g.score, g.first))

    def take(self, group, limit):
        # Ordinary arrays need only the first few IDs. For individually ranked
        # array members, scan their batch once across all score groups.
        if group.batch in self._tasks:
            return self._tasks[group.batch].pop(group.score)[:limit]
        split = group.batch in self._split
        candidates = self.q.sql("""SELECT j.id,j.attempt,j.updated,j.priority-coalesce(p.nice,0) AS adjusted
                                FROM jobs j LEFT JOIN task_priority p ON p.job=j.id
                                WHERE j.batch=? AND j.status='PENDING' ORDER BY j.id LIMIT ?""",
                                (group.batch, -1 if split else limit))
        tasks = defaultdict(list)
        for row in candidates:
            age = self.bonus(group.batch, row["updated"])
            tasks[row["adjusted"] + age + self.adjustment(group.batch)].append((row, age))
        if split:
            self._tasks[group.batch] = tasks
        return tasks.pop(group.score)[:limit]

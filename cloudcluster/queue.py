"""Transactional state on the coordinator. Only this host opens the SQLite file."""
import hashlib
import json
import re
import secrets
import sqlite3
import time
from contextlib import contextmanager
from pathlib import Path

from . import accounting, automatic, fleet, maintenance, preemption, priority as scoring, reservations
from .spec import validate_checkpoint

ACTIVE = ("ASSIGNED", "RUNNING", "CANCELLING", "UNKNOWN")
FINAL = ("SUCCEEDED", "FAILED", "TIMEOUT", "CANCELLED", "BLOCKED", "LOST")
STALE_SECONDS = 180
FAILURE_LIMIT = 3
SCHEMA = """
CREATE TABLE IF NOT EXISTS control (id INTEGER PRIMARY KEY, hold TEXT NOT NULL);
INSERT OR IGNORE INTO control VALUES (1, 'New cluster. Check capacity before resume.');
CREATE TABLE IF NOT EXISTS nodes (
    name TEXT PRIMARY KEY, config TEXT NOT NULL, hold TEXT NOT NULL,
    identity TEXT, seen REAL, free_mb INTEGER
);
CREATE TABLE IF NOT EXISTS batches (
    id INTEGER PRIMARY KEY, project TEXT, name TEXT, spec TEXT, digest TEXT,
    submission_key TEXT, created REAL, UNIQUE(project, submission_key)
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY, batch INTEGER REFERENCES batches, idx INTEGER,
    status TEXT, priority INTEGER, attempt INTEGER DEFAULT 0, node TEXT, token TEXT,
    gpu_ids TEXT, updated REAL, detail TEXT DEFAULT '', UNIQUE(batch, idx)
);
CREATE INDEX IF NOT EXISTS by_state ON jobs(status,priority DESC,id);
CREATE INDEX IF NOT EXISTS by_node ON jobs(node,status);
CREATE TABLE IF NOT EXISTS attempts (
    token TEXT PRIMARY KEY, job INTEGER REFERENCES jobs, number INTEGER, node TEXT,
    assigned REAL, launched REAL, finished REAL, receipt TEXT, outcome TEXT,
    gpu_ids TEXT, UNIQUE(job, number)
);
CREATE TABLE IF NOT EXISTS events (
    seq INTEGER PRIMARY KEY, at REAL, job INTEGER, action TEXT, detail TEXT
);
CREATE TABLE IF NOT EXISTS failures (
    node TEXT, project TEXT, partition TEXT, streak INTEGER,
    PRIMARY KEY(node,project,partition)
);
"""


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode()).hexdigest()


class Queue:
    stale_seconds = STALE_SECONDS

    def __init__(self, root, *, create=False):
        self.root = Path(root).expanduser().resolve()
        path = self.root / "queue.db"
        if create:
            self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        elif not path.is_file():
            raise ValueError("No queue here. Run ccq init first.")
        self.db = sqlite3.connect(path, isolation_level=None, timeout=20)
        self.db.row_factory = sqlite3.Row
        self.sql = self.db.execute
        self.sql("PRAGMA foreign_keys=ON")
        self.sql("PRAGMA synchronous=FULL")
        if create:
            self.sql("PRAGMA journal_mode=WAL")
            self.db.executescript(SCHEMA)
        # Additive upgrade for existing queues, with no rewrite of jobs or receipts.
        if not self.sql("SELECT 1 FROM sqlite_master WHERE name='one_window'").fetchone():
            self.db.executescript(maintenance.SCHEMA)
        if not self.sql("SELECT 1 FROM sqlite_master WHERE name='update_plans'").fetchone():
            self.db.executescript(automatic.SCHEMA)
        if not self.sql("SELECT 1 FROM sqlite_master WHERE name='cloud_serial'").fetchone():
            self.db.executescript(fleet.SCHEMA)
        if not self.sql("SELECT 1 FROM sqlite_master WHERE name='priority_policy'").fetchone():
            self.db.executescript(scoring.SCHEMA)
        if not self.sql("SELECT 1 FROM pragma_table_info('task_priority') WHERE name='assigned_fairshare'").fetchone():
            with self.transaction():
                if not self.sql("SELECT 1 FROM pragma_table_info('task_priority') WHERE name='assigned_fairshare'").fetchone():
                    self.sql("ALTER TABLE task_priority ADD COLUMN assigned_fairshare INTEGER NOT NULL DEFAULT 0")
        for marker, schema in (("fairshare_policy", accounting.SCHEMA), ("backfill_policy", reservations.SCHEMA),
                               ("preemption_policy", preemption.SCHEMA)):
            if not self.sql("SELECT 1 FROM sqlite_master WHERE name=?", (marker,)).fetchone():
                self.db.executescript(schema)

    def close(self):
        self.db.close()

    @contextmanager
    def transaction(self):
        self.sql("BEGIN IMMEDIATE")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def one(self, query, *args):
        row = self.sql(query, args).fetchone()
        if not row:
            raise ValueError("Unknown job, node or attempt")
        return row

    def event(self, action, detail="", job=None):
        self.sql("INSERT INTO events(at,job,action,detail) VALUES(?,?,?,?)",
                 (time.time(), job, action, detail))

    def hold(self):
        return self.one("SELECT hold FROM control")[0]

    def register(self, name, config):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", name):
            raise ValueError("Invalid node name")
        for k in ("slots", "cpus", "memory_mb", "scratch_mb", "reserve_mb"):
            minimum = 0 if k in ("scratch_mb", "reserve_mb") else 1
            if type(config[k]) is not int or config[k] < minimum:
                raise ValueError(f"Invalid capacity for {k}")
        ids = config["gpu_ids"]
        if len(ids) != len(set(ids)) or any(not re.fullmatch(r"[A-Za-z0-9_-]+", x) for x in ids):
            raise ValueError("Supply distinct GPU IDs")
        with self.transaction():
            fleet.guard(self, name)
            old = self.sql("SELECT * FROM nodes WHERE name=?", (name,)).fetchone()
            if old and old["config"] == encode(config):
                return
            if old and fleet.binding(self, name):
                original = json.loads(old["config"])
                original.update(scratch_mb=config["scratch_mb"], reserve_mb=config["reserve_mb"])
                if config != original:
                    raise ValueError("Only scratch and reserve may change for a bound cloud worker")
            if old and maintenance.active(self, name):
                raise ValueError("Finish or abort maintenance before reconfiguring this node")
            if old and (not old["hold"] or self.active(name)):
                raise ValueError("Drain node and reconcile all active jobs before reconfiguring")
            self.sql("""INSERT INTO nodes(name,config,hold) VALUES(?,?,'New node')
                     ON CONFLICT(name) DO UPDATE SET config=excluded.config""", (name, encode(config)))
            self.event("REGISTER", name + " " + encode(config))

    def set_hold(self, reason, node=None):
        with self.transaction():
            if not reason:
                fleet.guard(self, node)
                bound = fleet.binding(self, node) if node else None
                if bound and bound["state"] != "ACTIVE":
                    raise ValueError("Cloud worker has not joined or is retired")
            window = maintenance.active(self, node or maintenance.COORDINATOR)
            if window:
                if not reason:
                    raise ValueError("Finish or abort maintenance before resuming this scope")
                self.sql("UPDATE maintenance SET prior_hold=? WHERE id=?", (reason, window["id"]))
                self.event("DRAIN", (node or "*") + " " + reason)
                return
            if node:
                self.one("SELECT name FROM nodes WHERE name=?", node)
                self.sql("UPDATE nodes SET hold=? WHERE name=?", (reason, node))
            else:
                self.sql("UPDATE control SET hold=?", (reason,))
            self.event("DRAIN" if reason else "RESUME", (node or "*") + " " + reason)

    def reset_failures(self, node, project, partition):
        with self.transaction():
            if not self.sql("DELETE FROM failures WHERE node=? AND project=? AND partition=?",
                            (node, project, partition)).rowcount:
                raise ValueError("No failure record for this node, project and partition")
            self.event("RESET_FAILURES", f"{node} {project} {partition}")

    def submit(self, spec):
        validate_checkpoint(spec)
        nice = spec.get("nice", 0)
        scoring.validate(spec["priority"], nice)
        if not nice and "nice" in spec:
            spec = dict(spec)
            del spec["nice"]
        key = spec["key"] or None
        fingerprint = digest(spec)
        with self.transaction():
            if key:
                row = self.sql("SELECT id,digest FROM batches WHERE project=? AND submission_key=?",
                               (spec["project"], key)).fetchone()
                if row:
                    if row["digest"] != fingerprint:
                        raise ValueError("Submission key already used with a different specification")
                    return self.submission(row["id"], True)
            for parent in spec["after"]:
                self.one("SELECT id FROM batches WHERE id=?", parent)
            now = time.time()
            batch = self.one("SELECT coalesce(max(id),0)+1 FROM jobs")[0]
            self.sql("INSERT INTO batches VALUES(?,?,?,?,?,?,?)",
                     (batch, spec["project"], spec["name"], encode(spec), fingerprint, key, now))
            self.db.executemany("""INSERT INTO jobs(id,batch,idx,status,priority,updated)
                                VALUES(?,?,?,'PENDING',?,?)""",
                                ((batch+i, batch, index, spec["priority"], now)
                                 for i, index in enumerate(spec["indices"])))
            if nice:
                self.sql("INSERT INTO task_priority(job,nice) SELECT id,? FROM jobs WHERE batch=?",
                         (nice, batch))
            self.event("SUBMIT", fingerprint, batch)
            if self.dependency(spec) == "BLOCKED":
                self.block_dependents()
            return self.submission(batch, False)

    def submission(self, batch, duplicate):
        ids = [r[0] for r in self.sql("SELECT id FROM jobs WHERE batch=? ORDER BY id", (batch,))]
        return dict(batch=batch, jobs=ids, duplicate=duplicate)

    def renice(self, job, *, nice=None, priority=None, batch=False):
        return scoring.renice(self, job, nice=nice, priority=priority, batch=batch)

    def dependency(self, spec):
        waiting = False
        for parent in spec["after"]:
            states = {r[0] for r in self.sql("SELECT DISTINCT status FROM jobs WHERE batch=?", (parent,))}
            if states.intersection(FINAL) - {"SUCCEEDED"}:
                return "BLOCKED"
            waiting |= states != {"SUCCEEDED"}
        return "WAIT" if waiting else "READY"

    def block_dependents(self):
        # Dependencies only point to earlier batches. Visit in creation order.
        for row in list(self.sql("""SELECT id,spec FROM batches WHERE id IN
                             (SELECT batch FROM jobs WHERE status='PENDING') ORDER BY id""")):
            if self.dependency(json.loads(row["spec"])) == "BLOCKED":
                self.sql("""UPDATE jobs SET status='BLOCKED', detail='afterok dependency failed',
                         updated=? WHERE batch=? AND status='PENDING'""", (time.time(), row["id"]))
                self.event("BLOCKED", "afterok dependency failed", row["id"])

    def active(self, node):
        return list(self.sql("""SELECT j.*,b.spec FROM jobs j JOIN batches b ON b.id=j.batch
                     LEFT JOIN task_priority p ON p.job=j.id
                     WHERE j.node=? AND j.status IN ('ASSIGNED','RUNNING','CANCELLING','UNKNOWN')
                     ORDER BY j.status, j.priority-coalesce(p.nice,0)+coalesce(p.assigned_bonus,0)
                              +coalesce(p.assigned_fairshare,0) DESC,
                              j.id""", (node,)))

    def cancel(self, job, batch=False):
        with self.transaction():
            column = "batch" if batch else "id"
            rows = list(self.sql(f"SELECT * FROM jobs WHERE {column}=?", (job,)))
            if not rows:
                raise ValueError("Unknown ID")
            for row in rows:
                if row["status"] in FINAL:
                    continue
                status = "CANCELLED" if row["status"] in ("PENDING", "ASSIGNED") else "CANCELLING"
                self.sql("UPDATE jobs SET status=?,updated=? WHERE id=?", (status, time.time(), row["id"]))
                if row["status"] == "ASSIGNED":
                    self.sql("UPDATE attempts SET finished=?,outcome=? WHERE token=?",
                             (time.time(), status, row["token"]))
                self.event(status, job=row["id"])
            self.block_dependents()

    def resolve_lost(self, job, token, reason):
        with self.transaction():
            row = self.one("SELECT * FROM jobs WHERE id=? AND token=?", job, token)
            if row["status"] not in ACTIVE or not reason.strip():
                raise ValueError("Requires an outstanding attempt and a reconciliation reason")
            self.sql("UPDATE jobs SET status='LOST',detail=?,updated=? WHERE id=?", (reason, time.time(), job))
            self.sql("UPDATE attempts SET outcome='LOST',finished=? WHERE token=?", (time.time(), token))
            self.event("LOST", reason, job)
            self.block_dependents()

    def paused(self, node, spec):
        row = self.sql("SELECT streak FROM failures WHERE node=? AND project=? AND partition=?",
                       (node, spec["project"], spec["partition"])).fetchone()
        return bool(row and row[0] >= FAILURE_LIMIT)

    def remaining(self, node, cfg, free):
        running = self.active(node)
        remaining = {key: cfg[key] for key in ("cpus", "memory_mb", "scratch_mb")}
        remaining["scratch_mb"] = min(remaining["scratch_mb"], free - cfg["reserve_mb"])
        devices = list(cfg["gpu_ids"])
        for job in running:
            spec = json.loads(job["spec"])
            for k in remaining:
                remaining[k] -= spec[k]
            for gpu in json.loads(job["gpu_ids"]):
                devices.remove(gpu)
        return remaining, devices, cfg["slots"] - len(running)

    def constraints(self, batch, spec, node, cfg, remaining, devices, slots):
        """Use the identical placement checks for scheduling and operator explanations."""
        reasons = []
        if node and spec.get("checkpoint") and not preemption.capable(self, node):
            reasons.append("checkpoint-capable Linux worker required")
        if spec["partition"] not in cfg["partitions"]:
            reasons.append("partition")
        if cfg["projects"] and spec["project"] not in cfg["projects"]:
            reasons.append("project")
        if spec["gpu_type"] and spec["gpu_type"] != cfg["gpu_type"]:
            reasons.append("GPU type")
        if len(devices) < spec["gpus"]:
            reasons.append("GPU count")
        if slots <= 0:
            reasons.append("no task slots")
        reasons.extend(key for key in remaining if remaining[key] < spec[key])
        if self.paused(node, spec):
            reasons.append("consecutive failure hold")
        if self.dependency(spec) != "READY":
            reasons.append("afterok dependency")
        limit = slots
        if spec["max_parallel"]:
            busy = self.one("""SELECT count(*) FROM jobs WHERE batch=? AND
                            status IN ('ASSIGNED','RUNNING','CANCELLING','UNKNOWN')""", batch)[0]
            if busy >= spec["max_parallel"]:
                reasons.append("array concurrency limit")
            limit = min(slots, max(0, spec["max_parallel"] - busy))
        return reasons, limit

    def allocate(self, node, cfg, free):
        remaining, devices, slots = self.remaining(node, cfg, free)
        policy = preemption.settings(self)
        cooperative = policy["enabled"] and preemption.capable(self, node)
        if slots <= 0 and not cooperative:
            return
        # All score groups share the original array's concurrency limit.
        scores = scoring.Scores(self)
        excluded = set()
        groups = scores.groups()
        guard = reservations.guard(self, node, cfg, free, scores=scores, groups=groups)
        for group in groups:
            batch = group.batch
            if batch in excluded:
                continue
            spec = scores.resources(batch)
            reasons, limit = self.constraints(batch, spec, node, cfg, remaining, devices, slots)
            if reasons:
                excluded.add(batch)
                if (cooperative and (not guard or guard.row["job"] == group.first)
                        and set(reasons) <= {"GPU count", "no task slots", *remaining}):
                    requested = preemption.choose(self, node, cfg, remaining, devices, slots,
                                                  group, spec, policy, scores.now)
                    if requested:
                        return requested
                continue
            if guard:
                limit = guard.limit(batch, spec, limit)
                if not limit:
                    continue
            for job, age in scores.take(group, limit):
                if len(devices) < spec["gpus"] or any(remaining[k] < spec[k] for k in remaining):
                    break
                for k in remaining:
                    remaining[k] -= spec[k]
                gpu_ids = encode(devices[:spec["gpus"]])
                del devices[:spec["gpus"]]
                token, now, attempt = secrets.token_hex(24), time.time(), job["attempt"] + 1
                self.sql("""UPDATE jobs SET status='ASSIGNED',node=?,attempt=?,token=?,gpu_ids=?,
                         updated=?,detail='' WHERE id=?""", (node, attempt, token, gpu_ids, now, job["id"]))
                self.sql("""INSERT INTO attempts(token,job,number,node,assigned,gpu_ids)
                         VALUES(?,?,?,?,?,?)""", (token, job["id"], attempt, node, now, gpu_ids))
                accounting.assigned(self, job["id"], node, token, spec, cfg, now)
                if guard:
                    guard.consume(batch, spec, 1, token=token, pending_since=job["updated"])
                fair = scores.adjustment(batch)
                if age or fair:
                    self.sql("""INSERT INTO task_priority(job,assigned_bonus,assigned_fairshare) VALUES(?,?,?)
                             ON CONFLICT(job) DO UPDATE SET assigned_bonus=excluded.assigned_bonus,
                             assigned_fairshare=excluded.assigned_fairshare""", (job["id"], age, fair))
                self.event("ASSIGNED", f"{node} score={group.score}", job["id"])
                slots -= 1
                if not slots:
                    return

    def poll(self, node, identity, free_mb, report=None):
        if type(free_mb) is not int or free_mb < 0 or not re.fullmatch("[a-f0-9]{32}", identity):
            raise ValueError("Bad heartbeat")
        with self.transaction():
            row = self.one("SELECT * FROM nodes WHERE name=?", node)
            if row["identity"] and row["identity"] != identity:
                raise ValueError("Worker identity mismatch. Recover its original spool.")
            self.sql("UPDATE nodes SET identity=?,seen=?,free_mb=? WHERE name=?",
                     (identity, time.time(), free_mb, node))
            maintenance.record_report(self, node, report)
            preemption.record(self, node, report)
            reservations.expire(self)
            fleet.heartbeat(self, node, report, free_mb)
            grant = None
            if report and report.get("automatic") is True:
                grant = automatic.next_action(self, node)
            hold = (self.hold() or self.one("SELECT hold FROM nodes WHERE name=?", node)[0]
                    or maintenance.shared_hold(self, node))
            requested = None
            if not hold and not automatic.defer_allocation(self, node, report):
                requested = self.allocate(node, json.loads(row["config"]), free_mb)
            jobs = []
            active = self.active(node)
            spool_floor = None
            for job in active:
                item = {k: job[k] for k in ("token", "status", "id", "attempt", "updated")}
                if job["status"] == "ASSIGNED" and not hold:
                    spec = json.loads(job["spec"])
                    if (not self.paused(node, spec)
                            and (not spec.get("checkpoint") or preemption.capable(self, node))):
                        item["request"] = request(job, spec)
                        if spec.get("checkpoint"):
                            source = preemption.resume(self, job["id"], spec)
                            if source:
                                if spool_floor is None:
                                    spool_floor = json.loads(row["config"])["reserve_mb"] + sum(
                                        json.loads(task["spec"])["scratch_mb"] for task in active)
                                item["spool_floor_mb"] = spool_floor
                            item["request"].update(checkpoint=spec["checkpoint"],
                                                   checkpoint_grace=spec["checkpoint_grace"],
                                                   resume=bool(source), resume_source=source)
                if requested == job["token"] and job["status"] == "RUNNING":
                    item["preempt"] = True
                jobs.append(item)
            return dict(hold=hold, jobs=jobs, update_ticket=maintenance.offer(self, node), automatic=grant)

    def begin(self, node, identity, token, resume_sha256=None):
        """One launch grant per token. A lost acknowledgement requires reconciliation."""
        with self.transaction():
            machine = self.one("SELECT * FROM nodes WHERE name=? AND identity=?", node, identity)
            now = time.time()
            reservations.expire(self, token=token, now=now)
            row = self.sql("""SELECT j.id,b.spec FROM jobs j JOIN batches b ON j.batch=b.id
                           WHERE token=? AND node=? AND status='ASSIGNED'""", (token, node)).fetchone()
            if (not row or machine["hold"] or self.hold() or maintenance.shared_hold(self, node)
                    or self.paused(node, json.loads(row["spec"]))):
                return False
            spec = json.loads(row["spec"])
            if spec.get("checkpoint"):
                source = preemption.resume(self, row["id"], spec)
                if not preemption.capable(self, node) or (source and resume_sha256 != source["sha256"]):
                    return False
            # Recheck undelivered assignments after a drain or a disconnected poll.
            capacity, _, _ = self.remaining(node, json.loads(machine["config"]), machine["free_mb"])
            if not -5 <= now - machine["seen"] <= STALE_SECONDS or capacity["scratch_mb"] < 0:
                return False
            self.sql("UPDATE jobs SET status='RUNNING',updated=? WHERE id=?", (now, row["id"]))
            self.sql("UPDATE attempts SET launched=? WHERE token=?", (now, token))
            self.sql("""INSERT INTO launch_hosts(token,boot,on_coordinator)
                        SELECT ?,boot,boot=? FROM worker_reports WHERE node=?""",
                     (token, maintenance.boot_id(), node))
            self.event("RUNNING", node, row["id"])
            return True

    def unknown(self, node, identity, token):
        with self.transaction():
            self.one("SELECT name FROM nodes WHERE name=? AND identity=?", node, identity)
            row = self.sql("""SELECT id,status,detail FROM jobs WHERE token=? AND node=?
                           AND status IN ('RUNNING','CANCELLING')""", (token, node)).fetchone()
            if not row:
                return
            if row["status"] == "CANCELLING":
                # A late receipt must still honor cancellation. Retain the reservation.
                detail = "No live runner or receipt during cancellation. Reconcile before releasing."
                if row["detail"] != detail:
                    self.sql("UPDATE jobs SET updated=?,detail=? WHERE id=?", (time.time(), detail, row["id"]))
                    self.event("CANCEL_RECONCILE", f"{node} {detail}", row["id"])
            else:
                self.sql("""UPDATE jobs SET status='UNKNOWN',updated=?,detail='No live runner or receipt'
                         WHERE id=?""", (time.time(), row["id"]))
                self.event("UNKNOWN", node, row["id"])

    def finish(self, job, spec, receipt):
        """Called inside the transaction that publishes verified result files."""
        now = time.time()
        # The worker clears this conservative count on its next outbox report.
        self.sql("UPDATE worker_reports SET pending=pending+1 WHERE node=?", (job["node"],))
        outcome = "CANCELLED" if job["status"] == "CANCELLING" else receipt["status"]
        self.sql("UPDATE attempts SET outcome=?,receipt=?,finished=? WHERE token=?",
                 (outcome, encode(receipt), now, job["token"]))
        if outcome in ("FAILED", "TIMEOUT", "SUCCEEDED"):
            self.sql("""INSERT INTO failures VALUES(?,?,?,?) ON CONFLICT(node,project,partition)
                     DO UPDATE SET streak=CASE WHEN streak>=? THEN streak
                     WHEN excluded.streak=0 THEN 0 ELSE streak+1 END""",
                     (job["node"], spec["project"], spec["partition"], int(outcome != "SUCCEEDED"),
                      FAILURE_LIMIT))
        self.event(outcome, f"attempt {job['attempt']} exit {receipt['exit_code']}", job["id"])
        if outcome == "PREEMPTED" or (outcome in ("FAILED", "TIMEOUT")
                                      and reservations.retry_allowed(self, job, spec)):
            restart = outcome == "PREEMPTED"
            detail = "Resume from verified checkpoint" if restart else "Retry after process failure"
            self.sql("UPDATE task_priority SET assigned_bonus=0,assigned_fairshare=0 WHERE job=?", (job["id"],))
            self.sql("""UPDATE jobs SET status='PENDING',node=NULL,token=NULL,gpu_ids=NULL,
                     updated=?,detail=? WHERE id=?""", (now, detail, job["id"]))
            self.event("REQUEUE" if restart else "RETRY", job=job["id"])
        else:
            self.sql("UPDATE jobs SET status=?,updated=?,detail='' WHERE id=?", (outcome, now, job["id"]))
            if outcome != "SUCCEEDED":
                self.block_dependents()


def request(job, spec):
    fields = ("project", "name", "script", "cpus", "memory_mb", "scratch_mb",
              "timeout", "env", "outputs", "partition")
    indices = spec["indices"]
    return dict({k: spec[k] for k in fields}, id=job["id"], index=job["idx"],
                array_id=job["batch"], array_min=min(indices), array_max=max(indices),
                array_count=len(indices), token=job["token"], attempt=job["attempt"],
                gpu_ids=json.loads(job["gpu_ids"]))

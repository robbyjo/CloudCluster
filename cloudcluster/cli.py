"""Operator and batch-submission CLI."""
import argparse
import json
import os
import shutil
import sqlite3
import sys
import time
from contextlib import closing
from pathlib import Path

from . import (__version__, accounting, automatic, cloud, irqtl, maintenance,
               preemption, priority, reservations, spec, transfer, update, worker)
from .queue import Queue, ACTIVE, FAILURE_LIMIT, STALE_SECONDS

DEFAULT = Path.home() / ".local/state/cloudcluster"


def arguments(argv):
    p = argparse.ArgumentParser(prog="ccq", description="CloudCluster job coordinator", allow_abbrev=False)
    p.add_argument("--version", action="version", version=__version__)
    p.add_argument("--state", type=Path, default=os.environ.get("CCQ_STATE", DEFAULT))
    p.add_argument("--json", action="store_true", help="Print machine-readable queue listings")
    sub = p.add_subparsers(dest="command", required=True)
    cloud.arguments(sub)
    accounting.arguments(sub)
    for name, help_text in (("backfill", "Protect the start of waiting jobs"),
                            ("preemption", "Allow cooperative checkpoint requests")):
        policy = sub.add_parser(name, allow_abbrev=False, help=help_text)
        toggle = policy.add_mutually_exclusive_group()
        toggle.add_argument("--enable", dest="enabled", action="store_true", default=None)
        toggle.add_argument("--disable", dest="enabled", action="store_false")
        if name == "preemption":
            policy.add_argument("--min-gap", type=int, help="Required positive score difference")
            policy.add_argument("--max-per-job", type=int, help="Limit requests per checkpointable task")
    sub.add_parser("reservations", help="List projected task starts protected by backfill")
    sub.add_parser("init", help="Initialize a drained cluster")
    sub.add_parser("submit", help="Submit a Bash job or array. See ccq submit --help", add_help=False)
    sub.add_parser("status", help="Cluster holds, capacity, jobs and failure streaks")
    sub.add_parser("nodes", help="Show worker registration, reservations and freshness")
    q = sub.add_parser("queue", help="List tasks and their current state")
    q.add_argument("--project")
    q.add_argument("--batch", type=int)
    q.add_argument("--active", action="store_true")
    q.add_argument("--sort", choices=("id", "priority"), default="id",
                   help="List pending tasks by score first, or keep the default task ID order")
    q = sub.add_parser("sprio", help="Show pending tasks in score order and explain the factors")
    q.add_argument("job", type=int, nargs="?")
    q.add_argument("--project")
    q.add_argument("--batch", type=int)
    q = sub.add_parser("renice", allow_abbrev=False, help="Change priority of pending tasks only")
    q.add_argument("job", type=int)
    q.add_argument("--batch", action="store_true", help="Treat ID as a batch and skip non-pending tasks")
    q.add_argument("--nice", type=int, help="Absolute queue adjustment from -20 to 19, lower runs first")
    q.add_argument("--priority", type=int, help="New base priority, higher runs first")
    q = sub.add_parser("priority-policy", allow_abbrev=False, help="Inspect or set queue-wide age credit")
    q.add_argument("--age-minutes", type=int, help="Minutes of waiting for each extra point")
    q.add_argument("--age-cap", type=int, help="Maximum number of extra points")
    q.add_argument("--disable-aging", action="store_true", help="Return to the default static priority")
    q = sub.add_parser("events", help="Recent transitions, newest first")
    q.add_argument("--limit", type=int, default=50)
    q = sub.add_parser("show", help="Inspect an immutable submission, attempts and receipts")
    q.add_argument("job", type=int)
    q = sub.add_parser("explain", help="Explain pending work against the latest worker reports")
    q.add_argument("job", type=int)
    for name in ("logs", "verify"):
        q = sub.add_parser(name, help="Read returned logs" if name == "logs" else "Recheck returned file hashes")
        q.add_argument("job", type=int)
        q.add_argument("--attempt", type=int)
        if name == "logs":
            q.add_argument("--stderr", action="store_true")
    q = sub.add_parser("cancel", help="Cancel one task or a whole array")
    q.add_argument("job", type=int)
    q.add_argument("--batch", action="store_true")
    q = sub.add_parser("lost", help="Release a reconciled attempt without automatic retry")
    q.add_argument("job", type=int)
    q.add_argument("--token", required=True)
    q.add_argument("--reason", required=True)
    q.add_argument("--confirm-stopped", action="store_true", required=True)
    for name in ("drain", "resume"):
        q = sub.add_parser(name, help=f"{name.title()} cluster or a single node")
        q.add_argument("--node")
        if name == "drain":
            q.add_argument("--reason", default="Operator hold")
    q = sub.add_parser("reset-failures", help="Clear one scoped hold after investigation")
    q.add_argument("node")
    q.add_argument("project")
    q.add_argument("partition")
    q = sub.add_parser("register", help="Register an existing worker. New nodes start drained.")
    q.add_argument("node")
    q.add_argument("--provider", type=spec._label, default="local", help="Inventory tag, e.g. gcp")
    q.add_argument("--zone", default="")
    q.add_argument("--slots", type=int, default=1)
    q.add_argument("--cpus", type=int, required=True)
    q.add_argument("--mem", dest="memory_mb", type=spec._size, required=True)
    q.add_argument("--scratch", dest="scratch_mb", type=spec._size, default=0)
    q.add_argument("--reserve", dest="reserve_mb", type=lambda s: spec._size(s, 0), default=1024)
    q.add_argument("--gpu-ids", default="", help="Comma separated device IDs")
    q.add_argument("--gpu-type", default="")
    q.add_argument("--partition", dest="partitions", action="append", type=spec._label)
    q.add_argument("--project", dest="projects", action="append", type=spec._label, default=[])
    q = sub.add_parser("worker", help="Run a local worker or pull jobs from a coordinator via SSH")
    q.add_argument("node", type=spec._label)
    q.add_argument("--coordinator", help="user@host or configured SSH alias")
    q.add_argument("--instance-id", default=os.environ.get("CCQ_INSTANCE_ID"),
                   help="Immutable VM ID for a CloudCluster-provisioned worker")
    q.add_argument("--spool", type=Path)
    q.add_argument("--systemd-scope", action="store_true",
                   help="Isolate each attempt in its own user systemd scope on Linux")
    q.add_argument("--maintenance-hook", type=Path,
                   help="Opt in to authorized update and reboot tickets using this local executable")
    q.add_argument("--update-hook", type=Path, help="Local update and reboot actions for scheduled work")
    q.add_argument("--health-hook", type=Path, help="Local health check required for automatic recovery")
    q.add_argument("--interval", type=float, default=10)
    mode = q.add_mutually_exclusive_group()
    mode.add_argument("--once", action="store_true")
    mode.add_argument("--until-idle", action="store_true")
    m = sub.add_parser("maintenance", help="Coordinate rolling software updates and reboots")
    actions = m.add_subparsers(dest="action", required=True)
    for action in ("schedule", "unschedule"):
        q = actions.add_parser(action, allow_abbrev=False, help=f"{action.title()} automatic maintenance")
        target = q.add_mutually_exclusive_group(required=True)
        target.add_argument("--node", type=spec._label)
        target.add_argument("--all-nodes", action="store_true")
        target.add_argument("--coordinator", action="store_true")
        if action == "schedule":
            q.add_argument("--every-hours", type=int, default=0, help="Repeat after success, default once")
            q.add_argument("--no-reboot", action="store_true", help="Require separate reboot approval")
    actions.add_parser("plans", help="Show update schedules")
    q = actions.add_parser("allow-reboot", help="Approve a requested reboot for one ticket")
    q.add_argument("ticket", type=int)
    q = actions.add_parser("tick", allow_abbrev=False, help="Advance coordinator maintenance once")
    q.add_argument("--update-hook", type=Path, required=True)
    q.add_argument("--health-hook", type=Path, required=True)
    q = actions.add_parser("start", help="Hold new grants immediately and return a ticket")
    target = q.add_mutually_exclusive_group(required=True)
    target.add_argument("--node", type=spec._label)
    target.add_argument("--coordinator", action="store_true")
    q.add_argument("--reason", required=True)
    q.add_argument("--target-version", help="Require this CloudCluster version after reboot")
    q = actions.add_parser("status", help="Snapshot readiness without waiting")
    q.add_argument("ticket", type=int, nargs="?")
    q = actions.add_parser("apply", allow_abbrev=False, help="Authorize an update and reboot on the selected target")
    q.add_argument("ticket", type=int)
    mode = q.add_mutually_exclusive_group(required=True)
    mode.add_argument("--external", action="store_true", help="Operator performs the update and reboot")
    mode.add_argument("--execute", action="store_true", help="Run the target's local maintenance hook")
    q.add_argument("--hook", type=Path, help="Absolute local coordinator hook, never sent to another host")
    q = actions.add_parser("finish", allow_abbrev=False, help="Restore the prior hold after boot and health checks")
    q.add_argument("ticket", type=int)
    q.add_argument("--health-checked", action="store_true", required=True)
    q.add_argument("--confirm-update", action="store_true",
                   help="Confirm independent verification when a hook reply was lost during reboot")
    q = actions.add_parser("abort", allow_abbrev=False, help="Retire an interrupted ticket and stay drained")
    q.add_argument("ticket", type=int)
    q.add_argument("--reason", required=True)
    q.add_argument("--confirm-stopped", action="store_true", required=True)
    q = sub.add_parser("irqtl", help="Read existing aggregate project monitors only")
    q.add_argument("--root", type=Path, default=irqtl.DEFAULT_ROOT)
    sub.add_parser("_rpc", help="Internal worker channel over standard input")
    args, rest = p.parse_known_args(argv)
    if args.command == "submit":
        args.spec = spec.parse_submit(rest)
    elif rest:
        p.error("unexpected arguments " + " ".join(rest))
    return args


def nodes(q):
    items = []
    for row in q.sql("SELECT * FROM nodes ORDER BY name"):
        cfg = json.loads(row["config"])
        seen = row["seen"]
        age = None if seen is None else int(time.time() - seen)
        health = "NEVER" if age is None else "STALE" if age > STALE_SECONDS or age < -5 else "ONLINE"
        resources, devices, slots = q.remaining(row["name"], cfg, row["free_mb"] or 0)
        node_hold = row["hold"] or maintenance.shared_hold(q, row["name"])
        if not node_hold and automatic.draining(q, row["name"], time.time()):
            node_hold = "Draining for scheduled update"
        hold = q.hold() or node_hold
        items.append(dict(node=row["name"], health=health, age_seconds=age, hold=node_hold,
                          cluster_hold=q.hold(), configured=cfg, observed_free_mb=row["free_mb"],
                          remaining=dict(resources, gpu_ids=devices, slots=slots),
                          active=cfg["slots"]-slots, admitting=not hold and health == "ONLINE"
                          and slots > 0 and resources["scratch_mb"] >= 0 and resources["cpus"] > 0
                          and resources["memory_mb"] > 0))
    return items


def explain(q, job_id):
    job = show(q, job_id)
    answer = dict(job=job_id, status=job["status"], node=job["node"], detail=job["detail"])
    answer.update({k: job[k] for k in ("priority", "nice", "age_points", "fairshare_points", "score")})
    if job["status"] != "PENDING":
        return answer
    answer.update(cluster_hold=q.hold(), workers={})
    for node in nodes(q):
        free = node["remaining"].copy()
        devices, slots = free.pop("gpu_ids"), free.pop("slots")
        why, _ = q.constraints(job["batch"], job["spec"], node["node"], node["configured"],
                               free, devices, slots)
        if node["hold"]:
            why.insert(0, "node hold: " + node["hold"])
        if node["health"] != "ONLINE":
            why.insert(0, "heartbeat: " + node["health"])
        if not why and not answer["cluster_hold"]:
            guard = reservations.guard(q, node["node"], node["configured"], node["observed_free_mb"])
            if guard and (reason := guard.reason(job["batch"], job["spec"])):
                why.append(reason)
        answer["workers"][node["node"]] = why
    if not answer["workers"]:
        answer["detail"] = "No nodes registered"
    elif not answer["cluster_hold"] and any(not v for v in answer["workers"].values()):
        answer["detail"] = "Eligible on a future poll, subject to priority and competing tasks"
    return answer


def listing(q, args):
    rows = []
    scores = priority.Scores(q)
    ranked = args.command == "sprio"
    query = """SELECT j.id,j.batch,j.idx,b.project,b.name,j.priority,j.status,j.attempt,
               j.node,j.detail,n.seen,j.updated,coalesce(p.nice,0) AS nice,
               coalesce(p.assigned_bonus,0) AS assigned_bonus,
               coalesce(p.assigned_fairshare,0) AS assigned_fairshare FROM jobs j JOIN batches b ON j.batch=b.id
               LEFT JOIN nodes n ON j.node=n.name LEFT JOIN task_priority p ON p.job=j.id"""
    if ranked:
        query += " WHERE j.status='PENDING'"
    for row in q.sql(query + " ORDER BY j.id"):
        if ranked and args.job is not None and row["id"] != args.job:
            continue
        if args.project and row["project"] != args.project:
            continue
        if args.batch is not None and row["batch"] != args.batch:
            continue
        if not ranked and args.active and row["status"] not in (*ACTIVE, "PENDING"):
            continue
        data = dict(row)
        data.update(scores.factors(row))
        del data["assigned_bonus"], data["assigned_fairshare"], data["updated"]
        seen = data.pop("seen")
        if row["status"] in ACTIVE and seen and time.time()-seen > STALE_SECONDS:
            data["detail"] = "STALE heartbeat. Reservation retained."
        rows.append(data)
    if ranked or args.sort == "priority":
        rows.sort(key=lambda r: (0, -r["score"], r["id"]) if r["status"] == "PENDING" else (1, 0, r["id"]))
    cols = ["id", "batch", "idx", "project", "name", "priority", "nice", "age_points", "fairshare_points", "score"]
    if ranked:
        if args.job is not None and not rows:
            raise ValueError("No pending task matching that ID and filters")
        rows = [{k: r[k] for k in cols} for r in rows]
    else:
        cols.extend(["status", "attempt", "node", "detail"])
    if args.json:
        return rows
    table = [[k.upper() for k in cols]] + [[str(r[k]) if r[k] is not None else "-" for k in cols] for r in rows]
    widths = [max(map(len, col)) for col in zip(*table)]
    for row in table:
        print("  ".join(x.ljust(w) for x, w in zip(row, widths)).rstrip())


def show(q, job):
    row = dict(q.one("""SELECT j.*,b.created,b.project,b.spec,b.digest,coalesce(p.nice,0) AS nice,
                      coalesce(p.assigned_fairshare,0) AS assigned_fairshare,
                      coalesce(p.assigned_bonus,0) AS assigned_bonus FROM jobs j JOIN batches b ON
                      b.id=j.batch LEFT JOIN task_priority p ON p.job=j.id WHERE j.id=?""", job))
    row.update(priority.Scores(q).factors(row))
    del row["assigned_bonus"], row["assigned_fairshare"]
    row["spec"] = json.loads(row["spec"])
    row["attempts"] = []
    for r in q.sql("SELECT * FROM attempts WHERE job=? ORDER BY number", (job,)):
        item = dict(r)
        if item["receipt"]:
            item["receipt"] = json.loads(item["receipt"])
            item["directory"] = str(transfer.destination(q, job, item["number"]))
        row["attempts"].append(item)
    return row


def maintain(q, a):
    if a.action in ("schedule", "unschedule"):
        targets = [a.node or maintenance.COORDINATOR]
        if a.all_nodes:
            targets = [r[0] for r in q.sql("SELECT name FROM nodes ORDER BY name")]
        return automatic.schedule(q, targets, getattr(a, "every_hours", 0),
                                  allow_reboot=not getattr(a, "no_reboot", False), cancel=a.action == "unschedule")
    if a.action == "plans":
        return automatic.plans(q)
    if a.action == "tick":
        return automatic.tick(q, a.update_hook, a.health_hook)
    if a.action == "allow-reboot":
        return automatic.approve_reboot(q, a.ticket)
    if a.action == "start":
        return maintenance.start(q, a.node or maintenance.COORDINATOR, a.reason, a.target_version)
    if a.action == "status":
        with q.transaction():
            if a.ticket is None:
                return maintenance.windows(q)
            return maintenance.status(q, maintenance.get_ticket(q, a.ticket))
    if a.action == "finish":
        return maintenance.close(q, a.ticket, checked=a.health_checked, confirmed_update=a.confirm_update)
    if a.action == "abort":
        return maintenance.close(q, a.ticket, abort_reason=a.reason, checked=a.confirm_stopped)
    if a.hook:
        update.check_hook(a.hook)
    status = maintenance.arm(q, a.ticket, external=a.external, hook=a.hook)
    if status["phase"] != "EXECUTING":
        return status
    # The grant is durable before execution. Do not hold the SQLite writer lock.
    try:
        code = update.execute(a.hook, q.root / "maintenance", a.ticket)
    except (ValueError, OSError):
        maintenance.result(q, maintenance.COORDINATOR, None, a.ticket, 125)
        raise
    result = maintenance.result(q, maintenance.COORDINATOR, None, a.ticket, code)
    if code:
        raise ValueError(f"Maintenance hook exited {code}. Target remains drained.")
    return result


def operate(q, a):
    match a.command:
        case "accounting" | "fairshare":
            return accounting.run(q, a)
        case "backfill":
            return reservations.policy(q, a.enabled)
        case "reservations":
            return reservations.listing(q)
        case "preemption":
            return preemption.policy(q, a.enabled, a.min_gap, a.max_per_job)
        case "cloud":
            return cloud.run(q, a)
        case "init":
            return dict(state=str(q.root), hold=q.hold())
        case "submit":
            return q.submit(a.spec)
        case "queue" | "sprio":
            return listing(q, a)
        case "renice":
            return q.renice(a.job, nice=a.nice, priority=a.priority, batch=a.batch)
        case "priority-policy":
            if a.disable_aging:
                if a.age_minutes is not None or a.age_cap is not None:
                    raise ValueError("Specify age settings or --disable-aging")
                return priority.policy(q, 0, 0)
            return priority.policy(q, a.age_minutes, a.age_cap)
        case "register":
            keys = ("slots", "cpus", "memory_mb", "scratch_mb", "reserve_mb", "projects",
                    "provider", "zone", "gpu_type")
            config = {k: getattr(a, k) for k in keys}
            config["partitions"] = a.partitions or ["default"]
            config["gpu_ids"] = a.gpu_ids.split(",") if a.gpu_ids else []
            q.register(a.node, config)
            return dict(node=a.node, config=config, hold=q.one("SELECT hold FROM nodes WHERE name=?", a.node)[0])
        case "drain" | "resume":
            if a.command == "drain" and not a.reason.strip():
                raise ValueError("Supply a hold reason")
            reason = a.reason if a.command == "drain" else ""
            q.set_hold(reason, a.node)
            return dict(scope=a.node or "cluster", hold=reason)
        case "cancel":
            q.cancel(a.job, a.batch)
        case "lost":
            q.resolve_lost(a.job, a.token, a.reason)
        case "reset-failures":
            q.reset_failures(a.node, a.project, a.partition)
        case "show":
            return show(q, a.job)
        case "explain":
            return explain(q, a.job)
        case "events":
            return [dict(r) for r in q.sql("SELECT * FROM events ORDER BY seq DESC LIMIT ?", (a.limit,))]
        case "nodes":
            return nodes(q)
        case "maintenance":
            return maintain(q, a)
        case "status":
            counts = dict(q.sql("SELECT status,count(*) FROM jobs GROUP BY status"))
            holds = [dict(r) for r in q.sql("SELECT * FROM failures WHERE streak>=?", (FAILURE_LIMIT,))]
            return dict(hold=q.hold(), tasks=counts, nodes=nodes(q), failure_holds=holds,
                        maintenance=maintenance.windows(q))
        case "logs" | "verify":
            number = a.attempt if a.attempt is not None else q.one("SELECT attempt FROM jobs WHERE id=?", a.job)[0]
            r = q.one("SELECT receipt FROM attempts WHERE job=? AND number=?", a.job, number)
            if not r[0]:
                raise ValueError("No returned receipt for this attempt yet")
            directory = transfer.destination(q, a.job, number)
            if a.command == "verify":
                return transfer.verify(directory, json.loads(r[0]))
            with (directory / ("stderr.log" if a.stderr else "stdout.log")).open("rb") as f:
                shutil.copyfileobj(f, sys.stdout.buffer)
        case "_rpc":
            transfer.serve(q, sys.stdin.buffer, sys.stdout.buffer)


def run(a):
    if a.command == "irqtl":
        return irqtl.observe(a.root)
    if a.command == "worker":
        spool = a.spool or a.state / "workers" / a.node
        cmd = worker.command(a.state, a.coordinator)
        with closing(worker.Worker(spool, a.node, cmd, systemd_scope=a.systemd_scope,
                                   maintenance_hook=a.maintenance_hook, update_hook=a.update_hook,
                                   health_hook=a.health_hook, instance_id=a.instance_id)) as w:
            w.run(a.interval, a.once, a.until_idle)
        return
    with closing(Queue(a.state, create=a.command == "init")) as q:
        return operate(q, a)


def main(argv=None):
    os.umask(0o077)
    try:
        result = run(arguments(argv))
        if result is not None:
            print(json.dumps(result, indent=2))
        return 0
    except (ValueError, OSError, EOFError, sqlite3.Error, KeyError, OverflowError, RuntimeError) as exc:
        print(f"ccq: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130

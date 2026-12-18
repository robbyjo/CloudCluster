"""Read-only, provider-independent planning for the next round of admissions.

Rates are the operator's all-in USD per additional node-hour. No cloud calls,
prices, credentials, or scheduler writes are involved.
"""
from collections import Counter
from dataclasses import dataclass
from fractions import Fraction
import json
import math
import re

from . import automatic, maintenance, priority, reservations
from .queue import FAILURE_LIMIT
from .spec import LABEL


def _number(value, field, *, integer=False, positive=False):
    if ((type(value) is not int and (integer or type(value) is not float))
            or not 0 <= value < 2**63 or not math.isfinite(value) or (positive and not value)):
        raise ValueError(f"Invalid {field}")
    return value


def _labels(values, field):
    if (not isinstance(values, list)
            or any(not isinstance(x, str) or not re.fullmatch(LABEL, x) for x in values)
            or len(set(values)) != len(values)):
        raise ValueError(f"Invalid {field}")
    return values


def _offers(config):
    tolerant = set(_labels(config.get("restart_tolerant_projects", []), "restart_tolerant_projects"))
    items = config.get("offers", [])
    if not isinstance(items, list):
        raise ValueError("Expected an offers list")
    offers = {}
    for entry in items:
        if not isinstance(entry, dict) or not isinstance(entry.get("capacity"), dict):
            raise ValueError("Each offer requires a capacity object")
        name, = _labels([entry.get("name")], "offer name")
        if name in offers:
            raise ValueError("Duplicate capacity offer")
        price = _number(entry.get("hourly_usd"), "hourly_usd", positive=True)
        spot = entry.get("spot", False)
        if type(spot) is not bool:
            raise ValueError("Expected a boolean spot flag")
        cfg = dict(projects=[], partitions=["default"], slots=1, gpu_ids=[], gpu_type="",
                   scratch_mb=0, reserve_mb=0) | entry["capacity"]
        for key in ("slots", "cpus", "memory_mb", "scratch_mb", "reserve_mb"):
            _number(cfg.get(key), key, integer=True, positive=key in ("slots", "cpus", "memory_mb"))
        _labels(cfg["projects"], "projects")
        if not _labels(cfg["partitions"], "partitions"):
            raise ValueError("Each offer requires a partition")
        ids = cfg["gpu_ids"]
        if (not isinstance(ids, list) or not isinstance(cfg["gpu_type"], str)
                or any(not isinstance(x, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", x) for x in ids)
                or len(set(ids)) != len(ids)):
            raise ValueError("Invalid offer GPU configuration")
        # The worker registration itself must exclude non-restartable jobs,
        # including tasks submitted after this plan was made.
        if spot and (not cfg["projects"] or not set(cfg["projects"]) <= tolerant):
            raise ValueError("Spot capacity requires an explicit list of restart-tolerant projects")
        offers[name] = (Fraction(str(price)), spot, cfg)
    return dict(sorted(offers.items()))


def _demand(q, scores):
    requests, counts = [], []
    pending = 0
    available = {}
    for group in scores.groups():
        batch = group.batch
        n = group.waiting
        pending += n
        spec = scores.resources(batch)
        if batch not in available:
            if q.dependency(spec) != "READY":
                available[batch] = 0
            elif spec["max_parallel"]:
                busy = q.one("""SELECT count(*) FROM jobs WHERE batch=? AND
                                status IN ('ASSIGNED','RUNNING','CANCELLING','UNKNOWN')""", batch)[0]
                available[batch] = max(0, spec["max_parallel"] - busy)
            else:
                available[batch] = None
        if available[batch] is not None:
            n = min(n, available[batch])
            available[batch] -= n
        if n > 0:
            # Combine adjacent groups only. Another batch between them matters.
            if requests and requests[-1][0] == batch:
                counts[-1] += n
                continue
            requests.append((batch, spec))
            counts.append(n)
    return pending, requests, tuple(counts)


@dataclass
class _Host:
    slots: int
    resources: dict
    compatible: list
    protect_empty: bool = False

    def pack(self, waiting, guard=None):
        """Simulate a single worker poll in score order."""
        remaining, slots, resources = list(waiting), self.slots, self.resources.copy()
        empty = self.protect_empty
        for i, batch, spec in self.compatible:
            if not remaining[i]:
                continue
            n = min(remaining[i], slots)
            for key, available in resources.items():
                if spec[key]:
                    n = min(n, available // spec[key])
            if guard:
                n = guard.limit(batch, spec, n)
                if n:
                    guard.consume(batch, spec, n)
            remaining[i] -= n
            for key in resources:
                resources[key] -= n * spec[key]
            slots -= n
            if empty and remaining[i] and slots:
                # On a new worker, earlier assignments have no known launch
                # time. Protect the first blocked task with no guessed release.
                resources = reservations.uncertain_spare(resources | {"slots": slots}, spec)
                slots = resources.pop("slots")
                empty = False
            if slots == 0:
                break
        return tuple(remaining)


def _host(q, requests, cfg, name=None, free=None, *, protect_empty=False):
    if name is None:
        # An offer declares usable scratch after the operating reserve.
        resources = {k: cfg[k] for k in ("cpus", "memory_mb", "scratch_mb")}
        devices, slots = cfg["gpu_ids"], cfg["slots"]
    else:
        resources, devices, slots = q.remaining(name, cfg, free)
    compatible, fits = [], {}
    for i, (batch, spec) in enumerate(requests):
        if batch not in fits:
            reasons, _ = q.constraints(batch, spec, name, cfg, resources, devices, slots)
            fits[batch] = not reasons
        if fits[batch]:
            compatible.append((i, batch, spec))
    return _Host(slots, resources | {"gpus": len(devices)}, compatible, protect_empty)


def _idle(q, row, managed, grace, now):
    name = row["name"]
    if name not in managed or managed[name].get("idle_since") is None:
        return False
    info = maintenance.host_info(q, name)
    if (not row["identity"] or info["pending"] != 0 or maintenance.check_host(q, name, info)
            or maintenance.active(q, name) or row["hold"] == "New node" or q.active(name)):
        return False
    if q.sql("SELECT 1 FROM failures WHERE node=? AND streak>=?", (name, FAILURE_LIMIT)).fetchone():
        return False
    activity = q.one("""SELECT max(finished), count(*)-count(finished)
                        FROM attempts WHERE node=?""", name)
    # A delayed inventory update cannot make a newly finished node look idle.
    since = max(managed[name]["idle_since"], activity[0] or 0)
    return activity[1] == 0 and info["seen"] >= (activity[0] or 0) and now - since >= grace


def _snapshot(q, offers, managed, grace):
    if q.hold():
        return q.one("SELECT count(*) FROM jobs WHERE status='PENDING'")[0], 0, (), {}, [], True
    scores = priority.Scores(q)
    now = scores.now
    protect = reservations.policy(q)["enabled"]
    pending, requests, counts = _demand(q, scores)
    workers, retire = [], []
    for row in q.sql("SELECT * FROM nodes ORDER BY name"):
        name = row["name"]
        if (row["seen"] is None or not -5 <= now - row["seen"] <= q.stale_seconds
                or maintenance.shared_hold(q, name) or automatic.draining(q, name, now)):
            continue
        cfg = json.loads(row["config"])
        host = _host(q, requests, cfg, name, row["free_mb"])
        if not row["hold"] and host.compatible:
            rank = host.compatible[0][0] if protect else 0
            order = (rank, len({batch for _, batch, _ in host.compatible}),
                     host.resources["gpus"], host.slots, name)
            workers.append((order, host, name, cfg, row["free_mb"]))
        elif (not host.compatible and cfg.get("provider") != "local" and host.resources["scratch_mb"] >= 0
              and _idle(q, row, managed, grace, now)):
            retire.append({"node": name})
    # Prefer specialists. With reservations enabled, first give workers that
    # can take the queue head a chance to free other workers' projections.
    waiting = counts
    for _, host, name, cfg, free in sorted(workers):
        if not any(waiting):
            break
        guard = None
        if protect:
            # Recompute against residual demand. A task already covered by an
            # earlier poll must not reserve resources on a second worker.
            groups = (priority.Group(batch, 0, 0, n)
                      for (batch, _), n in zip(requests, waiting) if n)
            guard = reservations.guard(q, name, cfg, free, scores=scores,
                                       groups=groups, identify=False)
        waiting = host.pack(waiting, guard)
    choices = {name: _host(q, requests, cfg, protect_empty=protect)
               for name, (_, _, cfg) in offers.items()}
    return pending, sum(counts), waiting, choices, retire, False


def _select(waiting, offers, choices, limit, budget):
    """Search alternative poll orders. Compare coverage before added hourly cost.

    For a given remaining demand and node count only the cheapest path matters.
    Bound the frontier for heterogeneous fleets and disclose any pruning.
    """
    frontier = {waiting: (Fraction(), ())}
    best = waiting, Fraction(), ()
    pruned = False
    width = min(128, max(1, 100_000 // max(1, len(waiting) * len(choices))))
    for _ in range(min(limit, sum(waiting))):
        following = {}
        for remaining, (cost, path) in frontier.items():
            for name, host in choices.items():
                price = cost + offers[name][0]
                if price > budget or (not any(best[0]) and price >= best[1]):
                    continue
                left = host.pack(remaining)
                if left == remaining:
                    continue
                next_path = path + (name,)
                if left not in following or (price, next_path) < following[left]:
                    following[left] = price, next_path
                if (left, price, len(next_path), next_path) < (best[0], best[1], len(best[2]), best[2]):
                    best = left, price, next_path
        if not following:
            break
        if len(following) > width:
            pruned = True
            # Retain efficient partial plans and the most complete path.
            def rank(key):
                return following[key][0] / (sum(waiting) - sum(key)), key
            keys = sorted(following, key=rank)[:width]
            keys.append(min(following))
            following = {k: following[k] for k in keys}
        frontier = following
    return (*best, pruned)


def plan(q, config) -> dict:
    """Return an advisory snapshot. The caller must recheck before any action."""
    if not isinstance(config, dict):
        raise ValueError("Expected a capacity configuration object")
    limit = _number(config.get("max_new_nodes"), "max_new_nodes", integer=True)
    budget = Fraction(str(_number(config.get("max_hourly_usd"), "max_hourly_usd")))
    offers = _offers(config)
    managed = config.get("managed_nodes", {})
    if not isinstance(managed, dict):
        raise ValueError("Expected managed_nodes keyed by worker name")
    grace = _number(config.get("idle_grace_seconds", 1 if not managed else None),
                    "idle_grace_seconds", integer=True, positive=True)
    for record in managed.values():
        if not isinstance(record, dict):
            raise ValueError("Expected a managed worker record")
        if record.get("idle_since") is not None:
            _number(record["idle_since"], "idle_since")

    # Take one consistent read snapshot, avoiding a write lock during planning.
    own = not q.db.in_transaction
    if own:
        q.sql("BEGIN")
    try:
        pending, eligible, waiting, choices, retire, held = _snapshot(q, offers, managed, grace)
    finally:
        if own:
            q.db.rollback()

    covered = eligible - sum(waiting)
    left, cost, path, pruned = _select(waiting, offers, choices, limit, budget)
    counts, tasks = Counter(path), Counter()
    for name in path:
        after = choices[name].pack(waiting)
        tasks[name] += sum(waiting) - sum(after)
        waiting = after
    deploy = [dict(offer=name, count=n, hourly_usd=float(offers[name][0]), tasks=tasks[name],
                   projects=list(offers[name][2]["projects"]), spot=offers[name][1])
              for name, n in counts.items()]
    return dict(deploy=deploy, decommission=retire, added_hourly_usd=float(cost),
                pending=pending, eligible=eligible, covered=covered, proposed=sum(tasks.values()),
                unmet=sum(left), deferred=pending - eligible, cluster_held=held, search_pruned=pruned)

"""Opt-in elasticity. Serialize mutations and replan from actual inventory."""
from fractions import Fraction
import json
from pathlib import Path
import secrets
import time

from . import capacity, cloud_gcp, fleet, maintenance, storage
from .queue import encode


def arguments(sub):
    p = sub.add_parser("cloud", help="Preview or apply budgeted compute and disk changes", allow_abbrev=False)
    p.add_argument("--config", type=Path, required=True)
    p.add_argument("--inventory", type=Path, help="Offline JSON snapshot for previews only")
    actions = p.add_subparsers(dest="action", required=True)
    actions.add_parser("inventory")
    actions.add_parser("plan")
    actions.add_parser("changes")
    r = actions.add_parser("reconcile", allow_abbrev=False)
    r.add_argument("id", type=int)
    r.add_argument("--confirm-checked", required=True, action="store_true")
    r.add_argument("--reason", required=True)
    for command in ("sync", "add-node", "remove-node", "disk"):
        r = actions.add_parser(command, allow_abbrev=False)
        r.add_argument("--execute", action="store_true", help="Apply one change against current inventory")
        if command == "sync":
            r.add_argument("--retire-idle", action="store_true")
        if command == "add-node":
            r.add_argument("--offer", required=True)
        if command in ("remove-node", "sync"):
            r.add_argument("--delete-boot", action="store_true", help="Only for disposable boot disks")
        if command == "remove-node":
            r.add_argument("--node", required=True)
            r.add_argument("--instance-id", required=True)
        if command == "disk":
            r.add_argument("operation", choices=("add", "grow", "detach", "delete"))
            r.add_argument("disk")
            r.add_argument("--node")
            r.add_argument("--disk-id")
            r.add_argument("--size-gb", type=int)
            r.add_argument("--disk-type", choices=cloud_gcp.DISK_TYPES)
            r.add_argument("--confirm-delete", action="store_true")
            r.add_argument("--unmounted", action="store_true")


def _scope(cfg):
    return encode([cfg[k] for k in ("project", "zone", "prefix")])


def _binding(q, cfg, vm):
    row = fleet.binding(q, vm["name"])
    if (not row or row["scope"] != _scope(cfg) or row["instance_id"] != vm["instance_id"]
            or row["boot_disk_id"] != vm["boot_id"] or row["state"] == "RETIRED"):
        raise ValueError("Unrecognized cloud worker or changed immutable IDs. Reconcile inventory.")
    return row


def _snapshot(q, cfg, inventory):
    offers = {o["name"]: o for o in cfg["offers"]}
    shapes = capacity._offers(cfg)
    current = Fraction()
    joining, managed, workers = [], {}, {}
    for vm in inventory["workers"]:
        name = vm["name"]
        bound = _binding(q, cfg, vm)
        if name in workers or bound["offer"] not in offers:
            raise ValueError("Duplicate worker or missing price for a managed worker")
        offer = offers[bound["offer"]]
        if vm["machine_type"] != offer["machine_type"] or vm["spot"] != offer.get("spot", False):
            raise ValueError("Cloud worker has changed shape or pricing model")
        workers[name] = vm
        current += max(Fraction(str(bound["hourly_usd"])), shapes[bound["offer"]][0])
        if bound["state"] == "JOINING" or vm["status"] != "RUNNING":
            joining.append(name)
        elif (not vm["protected"] and vm["attached"] == [vm["boot_disk"]]
              and not q.one("SELECT hold FROM nodes WHERE name=?", name)[0]
              and not q.sql("SELECT 1 FROM update_plans WHERE target=? AND enabled=1", (name,)).fetchone()):
            managed[name] = dict(idle_since=bound["joined"])
    known = {r[0] for r in q.sql("SELECT node FROM cloud_bindings WHERE scope=? AND state<>'RETIRED'",
                                (_scope(cfg),))}
    if known != set(workers):
        raise ValueError("Live inventory is missing a managed worker. Reconcile before scaling.")
    limit = capacity._number(cfg["max_nodes"], "max_nodes", integer=True)
    batch = capacity._number(cfg["max_new_nodes"], "max_new_nodes", integer=True)
    allowed = min(max(0, limit - len(workers)), batch)
    budget = Fraction(str(capacity._number(cfg["max_hourly_usd"], "max_hourly_usd")))
    available = max(Fraction(), budget - current)
    usage = storage.usage(inventory, cfg)
    fitting = []
    for entry in offers.values():
        size = cloud_gcp._size(entry["boot_gb"])
        if type(entry.get("disposable_boot", False)) is not bool:
            raise ValueError("Expected a boolean disposable_boot value")
        try:
            storage.check_growth(inventory, cfg, size)
        except ValueError:
            continue
        fitting.append(entry)
    # Compare combinations for the whole batch, then apply one VM per call.
    # Limit the largest batch by its aggregate boot storage as well.
    can_add = bool(allowed and not joining and not q.hold() and not fleet.pending(q))
    count = allowed if can_add else 0
    while True:
        plan = capacity.plan(q, {**cfg, "managed_nodes": managed, "offers": fitting,
                                 "max_new_nodes": count, "max_hourly_usd": float(available)})
        size = sum(offers[item["offer"]]["boot_gb"] * item["count"] for item in plan["deploy"])
        try:
            plan["projected_storage"] = storage.check_growth(inventory, cfg, size)
            break
        except ValueError:
            if not count:
                raise
            count = min(count // 2, sum(item["count"] for item in plan["deploy"]) - 1)
    plan.update(usage, managed_count=len(workers), current_hourly_usd=float(current),
                awaiting_workers=joining, outstanding_change=bool(fleet.pending(q)))
    return plan, workers, offers, shapes, available, can_add


def _retire(q, vm, a):
    name = vm["name"]
    info = maintenance.host_info(q, name)
    if (vm["status"] != "RUNNING" or vm["protected"] or vm["attached"] != [vm["boot_disk"]]
            or maintenance.check_host(q, name, info) or info["pending"] != 0
            or maintenance.active(q, name) or maintenance.shared_hold(q, name)
            or q.active(name) or q.sql("SELECT 1 FROM attempts WHERE node=? AND finished IS NULL",
                                       (name,)).fetchone()):
        raise ValueError("Require a healthy, idle worker without pending results, data disks or maintenance")
    if a.action == "remove-node" and (vm["instance_id"] != a.instance_id
                                       or not q.one("SELECT hold FROM nodes WHERE name=?", name)[0]):
        raise ValueError("Drain the matching instance before removal")
    if a.delete_boot and not vm["disposable_boot"]:
        raise ValueError("Cannot delete a retained boot disk")
    return dict(action="remove-node", node=name, instance_id=vm["instance_id"],
                boot_id=vm["boot_id"], delete_boot=a.delete_boot)



def _choose(q, a, cfg, inventory, provider):
    if a.action == "disk":
        if a.node:
            vm = next((v for v in inventory["workers"] if v["name"] == a.node), None)
            if not vm or _binding(q, cfg, vm)["state"] != "ACTIVE":
                raise ValueError("Unknown or unavailable managed worker")
        options = dict(action=a.operation, disk=a.disk, node=a.node, disk_id=a.disk_id,
                       size_gb=a.size_gb, disk_type=a.disk_type, unmounted=a.unmounted,
                       confirm_delete=a.confirm_delete)
        preview = storage.change(q, provider, inventory, cfg, **options)
        if a.execute and preview["requirements"]:
            raise ValueError("Missing confirmation: " + ", ".join(preview["requirements"]))
        return preview, options
    plan, workers, offers, shapes, available, can_add = _snapshot(q, cfg, inventory)
    if a.action == "plan":
        return plan, None
    if a.action == "sync":
        if plan["deploy"]:
            offer = plan["deploy"][0]["offer"]
        elif a.retire_idle and plan["decommission"] and not plan["awaiting_workers"]:
            node = plan["decommission"][0]["node"]
            return _retire(q, workers[node], a), None
        else:
            return dict(action="none", plan=plan), None
    elif a.action == "remove-node":
        if a.node not in workers:
            raise ValueError("No matching worker")
        return _retire(q, workers[a.node], a), None
    else:
        offer = a.offer
    if offer not in shapes or not can_add or shapes[offer][0] > available:
        raise ValueError("No eligible offer or capacity budget. Check holds, prices and joining workers.")
    item = offers[offer]
    after = storage.check_growth(inventory, cfg, item["boot_gb"])
    if len(cfg["prefix"]) > 40:
        raise ValueError("Use a prefix of forty characters or fewer")
    name = cfg["prefix"] + "-" + secrets.token_hex(7)
    if q.sql("SELECT 1 FROM nodes WHERE name=?", (name,)).fetchone():
        raise ValueError("Worker name collision")
    price, spot, resources = shapes[offer]
    conf = dict(resources, zone=cfg["zone"], provider="gcp")
    return dict(action="add-node", node=name, offer=offer, hourly_usd=float(price), spot=spot,
                after=after, machine_type=item["machine_type"], image=item["image"],
                boot_gb=item["boot_gb"], disposable_boot=item.get("disposable_boot", False)), conf


def _finish(q, change, detail):
    q.sql("UPDATE cloud_changes SET closed=?,detail=? WHERE id=?", (time.time(), detail, change))
    q.event("CLOUD_CLOSED", f"#{change} {detail}")


def _apply(q, cfg, provider, inventory, change, plan, options):
    node = plan["node"]
    action = plan["action"]
    if action == "add-node":
        result = provider.create_worker(node, plan["machine_type"], plan["image"], plan["boot_gb"],
                                        spot=plan["spot"], disposable_boot=plan["disposable_boot"])
        if result["name"] != node or result["spot"] != plan["spot"]:
            raise ValueError("Unexpected provider response")
    elif action == "remove-node":
        result = provider.remove_worker(node, plan["instance_id"], drained=True,
                                        delete_boot=plan["delete_boot"], expected_boot_id=plan["boot_id"])
    else:
        result = storage.change(q, provider, inventory, cfg, execute=True, **options)
    with q.transaction():
        if action == "add-node":
            q.sql("INSERT INTO nodes(name,config,hold) VALUES(?,?,'New node')", (node, encode(options)))
            q.sql("""INSERT INTO cloud_bindings VALUES(?,?,?,?,?,NULL,'JOINING',?)""",
                  (node, result["instance_id"], result["boot_id"], _scope(cfg), plan["offer"], plan["hourly_usd"]))
        elif action == "remove-node":
            q.sql("UPDATE cloud_bindings SET state='RETIRED' WHERE node=?", (node,))
            q.sql("UPDATE nodes SET hold='Retired cloud worker' WHERE name=?", (node,))
            q.sql("UPDATE update_plans SET enabled=0 WHERE target=?", (node,))
        _finish(q, change, encode(result))
    return dict(change=change, executed=True, action=action, result=result)



def _reconcile(q, cfg, a, inventory):
    if not a.reason.strip():
        raise ValueError("Give the outcome of the independent review")
    with q.transaction():
        change = fleet.pending(q)
        if not change or change["id"] != a.id:
            raise ValueError("No such pending change")
        saved = json.loads(change["detail"])
        if saved["scope"] != _scope(cfg):
            raise ValueError("Cloud profile mismatch")
        node, action = change["node"], change["action"]
        vm = next((v for v in inventory["workers"] if v["name"] == node), None)
        if action == "add-node" and vm:
            p = saved["plan"]
            if (vm["machine_type"] != p["machine_type"] or vm["spot"] != p["spot"]
                    or vm["boot_gb"] != p["boot_gb"] or vm["disposable_boot"] != p["disposable_boot"]):
                raise ValueError("Unexpected VM. Resolve in the provider before reconciliation.")
            q.sql("INSERT INTO nodes(name,config,hold) VALUES(?,?,'Cloud review')", (node, encode(saved["options"])))
            q.sql("INSERT INTO cloud_bindings VALUES(?,?,?,?,?,NULL,'JOINING',?)",
                  (node, vm["instance_id"], vm["boot_id"], _scope(cfg), p["offer"], p["hourly_usd"]))
        elif action == "remove-node" and not vm:
            q.sql("UPDATE cloud_bindings SET state='RETIRED' WHERE node=?", (node,))
            q.sql("UPDATE nodes SET hold='Retired cloud worker' WHERE name=?", (node,))
            q.sql("UPDATE update_plans SET enabled=0 WHERE target=?", (node,))
        elif vm:
            _binding(q, cfg, vm)
        _finish(q, a.id, "Reviewed " + a.reason)
        return dict(reconciled=a.id, node=node)


def run(q, a):
    cfg = json.loads(a.config.read_text(encoding="utf-8-sig"))
    if cfg["provider"] != "gcp":
        raise ValueError("Configure a supported cloud provider")
    provider = cloud_gcp.GCP(cfg["project"], cfg["zone"], cfg["prefix"])
    write = getattr(a, "execute", False) or a.action == "reconcile"
    if write and a.inventory:
        raise ValueError("Execution requires fresh provider inventory")
    if a.action == "changes":
        return [dict(row) for row in q.sql("SELECT * FROM cloud_changes ORDER BY id DESC LIMIT 50")]
    if write:
        if cfg.get("allow_changes") is not True:
            raise ValueError("Cloud changes disabled by profile")
        if a.action != "reconcile":
            fleet.guard(q, None)
    with (q.root / "cloud.lock").open("a+b") as lock:
        if write:
            fleet.exclusive(lock)
        inventory = (json.loads(a.inventory.read_text(encoding="utf-8-sig"))
                     if a.inventory else provider.inventory())
        if a.action == "inventory":
            return inventory
        if a.action == "reconcile":
            return _reconcile(q, cfg, a, inventory)
        if not write:
            return _choose(q, a, cfg, inventory, provider)[0]
        with q.transaction():
            fleet.guard(q, None)
            if maintenance.active(q, ""):
                raise ValueError("Coordinator maintenance is active")
            plan, options = _choose(q, a, cfg, inventory, provider)
            action = plan["action"]
            if action == "none":
                return plan
            node = plan["node"]
            if action == "remove-node":
                q.sql("UPDATE nodes SET hold='Cloud retirement' WHERE name=? AND hold=''", (node,))
            detail = encode(dict(scope=_scope(cfg), plan=plan, options=options))
            change = q.sql("INSERT INTO cloud_changes(action,node,detail,opened) VALUES(?,?,?,?)",
                           (action, node, detail, time.time())).lastrowid
            q.event("CLOUD_CHANGE", f"#{change} {action} {node or plan.get('disk')}")
        # Never hold the SQLite writer lock across provider operations.
        try:
            return _apply(q, cfg, provider, inventory, change, plan, options)
        except (OSError, KeyError, RuntimeError, ValueError) as exc:
            raise ValueError(f"Review pending cloud change #{change}. {exc}") from exc

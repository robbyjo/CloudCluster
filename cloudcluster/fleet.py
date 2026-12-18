"""Persistent cloud ownership and queue barriers. No provider calls here."""
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS cloud_bindings (
    node TEXT PRIMARY KEY REFERENCES nodes(name), instance_id TEXT NOT NULL,
    boot_disk_id TEXT NOT NULL, scope TEXT NOT NULL, offer TEXT NOT NULL, joined REAL,
    state TEXT NOT NULL, hourly_usd REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS cloud_changes (
    id INTEGER PRIMARY KEY, action TEXT, node TEXT, detail TEXT, opened REAL, closed REAL
);
CREATE UNIQUE INDEX IF NOT EXISTS cloud_serial ON cloud_changes((1)) WHERE closed IS NULL;
CREATE TABLE IF NOT EXISTS cloud_requests (
    scope TEXT NOT NULL, request_key TEXT NOT NULL, selector TEXT NOT NULL,
    change_id INTEGER NOT NULL UNIQUE REFERENCES cloud_changes(id),
    PRIMARY KEY(scope, request_key)
);
CREATE TABLE IF NOT EXISTS cloud_idle (
    node TEXT PRIMARY KEY REFERENCES nodes(name), boot TEXT, since REAL
);
"""


def pending(q):
    return q.sql("SELECT * FROM cloud_changes WHERE closed IS NULL").fetchone()


def guard(q, node):
    action = pending(q)
    if action and (not node or action["node"] == node):
        raise ValueError(f"Reconcile cloud change #{action['id']} first")


def binding(q, node):
    return q.sql("SELECT * FROM cloud_bindings WHERE node=?", (node,)).fetchone()


def idle_since(q, node):
    row = q.sql("SELECT since FROM cloud_idle WHERE node=?", (node,)).fetchone()
    return row[0] if row else None


def heartbeat(q, node, report, free_mb):
    record = binding(q, node)
    if not record:
        return
    if record["state"] == "RETIRED" or not report or report.get("instance_id") != record["instance_id"]:
        raise ValueError("Cloud worker instance ID mismatch or retired registration")
    # A reboot, a running child or an unacknowledged return breaks an idle
    # interval. The allocator separately checks active and finished attempts.
    boot = q.one("SELECT boot FROM worker_reports WHERE node=?", node)[0]
    ready = boot and report["pending"] == 0 and report.get("busy", False) is False
    q.sql("""INSERT INTO cloud_idle(node, boot, since) VALUES(?,?,?)
             ON CONFLICT(node) DO UPDATE SET boot=excluded.boot,
             since=CASE WHEN cloud_idle.boot=excluded.boot AND excluded.since IS NOT NULL
                        THEN coalesce(cloud_idle.since,excluded.since) ELSE excluded.since END""",
          (node, boot, time.time() if ready else None))
    if record["state"] == "JOINING" and not pending(q):
        from . import maintenance
        import json
        info = maintenance.host_info(q, node)
        row = q.one("SELECT config,hold FROM nodes WHERE name=?", node)
        cfg = json.loads(row["config"])
        if (not ready or maintenance.check_host(q, node, info) or info["pending"] != 0
                or free_mb < cfg["reserve_mb"] + cfg["scratch_mb"]):
            return
        q.sql("UPDATE cloud_bindings SET state='ACTIVE',joined=? WHERE node=?", (time.time(), node))
        if row["hold"] == "New node":
            q.sql("UPDATE nodes SET hold='' WHERE name=?", (node,))
        q.event("CLOUD_JOINED", node)


def exclusive(lock):
    """Prevent reconciliation racing a live provider operation on this host."""
    import os
    if os.name == "posix":
        import fcntl
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    else:
        import msvcrt
        lock.seek(0)
        msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)

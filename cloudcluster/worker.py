"""Worker pulls work over a reusable SSH session. Job processes never depend on it."""
import hashlib
import json
import os
import random
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from . import automatic, maintenance, update
from .queue import digest, encode
from .runner import _publish, _sync_dir
from .transfer import CHUNK, validate

ITEM_ERRORS = (ValueError, OSError, EOFError, KeyError, TypeError, OverflowError, RecursionError)


def command(root, coordinator=None):
    if coordinator:
        if not re.fullmatch(r"(?:[A-Za-z0-9_][A-Za-z0-9_.-]*@)?[A-Za-z0-9][A-Za-z0-9_.-]*", coordinator):
            raise ValueError("Use an SSH host or user@host alias")
        return ["ssh", "-T", "-a", "-oBatchMode=yes", "-oStrictHostKeyChecking=yes",
                "-oConnectTimeout=10", "-oServerAliveInterval=15", "-oServerAliveCountMax=3",
                coordinator, "~/.local/bin/ccq _rpc"]
    return [sys.executable, "-B", "-m", "cloudcluster", "--state", str(root), "_rpc"]


class Channel:
    def __init__(self, cmd, node, identity):
        self.cmd, self.node, self.identity = cmd, node, identity
        self.proc = None

    def close(self):
        if self.proc:
            proc, self.proc = self.proc, None
            try:
                proc.stdin.close()
            except BrokenPipeError:
                pass
            proc.stdout.close()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()

    def call(self, op, directory=None, *, download=None, expected=None, **fields):
        if self.proc is None:
            self.proc = subprocess.Popen(self.cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        p = self.proc
        message = dict(op=op, node=self.node, identity=self.identity, **fields)
        try:
            p.stdin.write(encode(message).encode() + b"\n")
            if directory:
                for name, meta in sorted(fields["receipt"]["files"].items()):
                    path = directory / name
                    if (not path.is_relative_to(directory) or path.resolve() != path
                            or not path.is_file() or path.stat().st_size != meta["size"]):
                        raise ValueError("Changed worker result")
                    with path.open("rb") as f:
                        remaining = meta["size"]
                        while remaining:
                            data = f.read(min(CHUNK, remaining))
                            if not data:
                                raise EOFError("Short read from worker spool")
                            p.stdin.write(data)
                            remaining -= len(data)
            p.stdin.flush()
            line = p.stdout.readline()
            if not line:
                raise ConnectionError("Coordinator unavailable or rejected request")
            result = json.loads(line)
            if op == "resume":
                if result != expected:
                    raise ValueError("Unexpected checkpoint metadata")
                left = result["size"]
                h = hashlib.sha256()
                while left:
                    part = p.stdout.read(min(CHUNK, left))
                    if not part:
                        raise EOFError("Interrupted checkpoint transfer")
                    download.write(part)
                    h.update(part)
                    left -= len(part)
                if h.hexdigest() != expected["sha256"]:
                    raise ValueError("Checkpoint checksum mismatch")
            return result
        except BaseException:
            self.close()
            raise


def alive(directory):
    marker = directory / "started.json"
    if not marker.exists():
        return False
    if sys.platform != "linux":
        return True
    run = json.loads(marker.read_bytes())
    if Path("/proc/sys/kernel/random/boot_id").read_text().strip() != run["boot_id"]:
        return False
    try:
        fields = Path("/proc", str(run["pid"]), "stat").read_text().rsplit(")", 1)[1].split()
        return fields[0] != "Z" and int(fields[19]) == run["start_ticks"]
    except (FileNotFoundError, ProcessLookupError):
        return False


def scope_prefix():
    if sys.platform != "linux" or not shutil.which("systemd-run"):
        raise ValueError("--systemd-scope requires Linux with a running user systemd manager")
    prefix = ["systemd-run", "--user", "--quiet", "--scope", "--collect"]
    try:
        # No work is claimed if this account cannot launch independent scopes.
        subprocess.run([*prefix, "--", "/usr/bin/true"], check=True, timeout=15)
    except subprocess.SubprocessError as exc:
        raise ValueError("Cannot create a user scope. Worker did not poll.") from exc
    return prefix


class Worker:
    def __init__(self, spool, node, cmd, *, systemd_scope=False, maintenance_hook=None,
                 update_hook=None, health_hook=None, instance_id=None):
        self.instance_id = instance_id
        if bool(update_hook) != bool(health_hook):
            raise ValueError("Scheduled maintenance requires both an update hook and a health hook")
        self.update_hook = update.check_hook(update_hook) if update_hook else None
        self.health_hook = update.check_hook(health_hook) if health_hook else None
        self.maintenance_hook = update.check_hook(maintenance_hook) if maintenance_hook else None
        self.scope = scope_prefix() if systemd_scope else []
        self.spool = Path(spool).resolve()
        self.spool.mkdir(mode=0o700, parents=True, exist_ok=True)
        _sync_dir(self.spool.parent)
        self.lock = (self.spool / "worker.lock").open("a+b")
        try:
            if os.name == "posix":
                import fcntl
                fcntl.flock(self.lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            else:
                import msvcrt
                self.lock.seek(0)
                msvcrt.locking(self.lock.fileno(), msvcrt.LK_NBLCK, 1)
            identity = self.spool / "identity.json"
            if not identity.exists():
                _publish(identity, dict(node=node, id=secrets.token_hex(16)))
            data = json.loads(identity.read_bytes())
            if data["node"] != node:
                raise ValueError("Spool already belongs to a different node")
            self.outbox = self.spool / "pending-returns"
            self.outbox.mkdir(mode=0o700, exist_ok=True)
            _sync_dir(self.spool)
            self.channel = Channel(cmd, node, data["id"])
        except BaseException:
            self.lock.close()
            raise
        self.children = []

    def close(self):
        self.channel.close()
        self.lock.close()

    def restore(self, directory, token, source, floor_mb=0):
        target = directory / "resume.bin"
        if type(source["size"]) is not int or not 0 < source["size"] <= 1024**3:
            raise ValueError("Invalid checkpoint size")
        if target.exists() or target.is_symlink():
            if target.resolve() != target or not target.is_file() or target.stat().st_size != source["size"]:
                raise ValueError("Invalid saved checkpoint")
            with target.open("rb") as data:
                if hashlib.file_digest(data, "sha256").hexdigest() != source["sha256"]:
                    raise ValueError("Changed saved checkpoint")
            return
        if shutil.disk_usage(directory).free < floor_mb * 1048576 + source["size"]:
            raise ValueError("Insufficient spool space to restore without using reserved capacity")
        fd, name = tempfile.mkstemp(dir=directory)
        try:
            with os.fdopen(fd, "wb") as out:
                self.channel.call("resume", token=token, download=out, expected=source)
                out.flush()
                os.fsync(out.fileno())
            os.replace(name, target)
            _sync_dir(directory)
        finally:
            Path(name).unlink(missing_ok=True)

    def start(self, directory, item):
        directory.mkdir(mode=0o700, exist_ok=True)
        _sync_dir(self.spool)
        path = directory / "request.json"
        if not path.exists():
            _publish(path, item["request"])
        if json.loads(path.read_bytes()) != item["request"]:
            raise ValueError("Worker request does not match the assignment")
        grant = dict(token=item["token"])
        if item["request"].get("resume"):
            source = item["request"]["resume_source"]
            self.restore(directory, item["token"], source, item["spool_floor_mb"])
            if shutil.disk_usage(directory).free < item["spool_floor_mb"] * 1048576:
                raise ValueError("Insufficient spool space after checkpoint restore")
            grant["resume_sha256"] = source["sha256"]
        if not self.channel.call("begin", **grant):
            return
        cmd = [sys.executable, "-B", "-m", "cloudcluster.runner", str(directory)]
        if self.scope:
            cmd = [*self.scope, f"--unit=ccq-{item['token']}.scope", "--", *cmd]
        with (directory / "runner.log").open("ab") as log:
            child = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
            )
        self.children.append(child)

    def pending_returns(self):
        """Count transfers without a durable, matching coordinator acknowledgment."""
        return sum(1 for path in self.outbox.iterdir() if path.suffix == ".json")

    def _deliver(self, directory, item=None):
        """An inactive attempt may recover an acknowledgment, never send new results."""
        token = directory.name
        pending = self.outbox / (token + ".json")
        ack = directory / "ack.json"
        receipt = directory / "receipt.json"
        result = json.loads(receipt.read_bytes())
        if (not isinstance(result, dict) or not isinstance(result.get("files"), dict)
                or result.get("token") != token):
            raise ValueError("Malformed or mismatched local receipt")
        key = dict(node=self.channel.node, token=token, id=result["id"], attempt=result["attempt"])
        marker = dict(key, receipt_sha256=digest(result))
        confirmation = dict(marker, accepted=True)
        confirmed = False
        if pending.exists():
            if json.loads(pending.read_bytes()) != marker:
                raise ValueError("Receipt changed after transfer began")
            reply = self.channel.call("ack", token=token)
            if reply == confirmation:
                confirmed = True
            elif reply != dict(key, accepted=False, receipt_sha256=None):
                raise ValueError("Coordinator acknowledgment does not match local receipt")
        if not confirmed:
            if item is None or ack.exists() or item["status"] not in ("RUNNING", "CANCELLING", "UNKNOWN"):
                raise ValueError("No committed acknowledgment or active return grant. Reconcile this attempt.")
            spec = json.loads((directory / "request.json").read_bytes())
            validate(result, dict(job=item["id"], number=item["attempt"], token=token), spec)
            if not pending.exists():
                _publish(pending, marker)
            reply = self.channel.call("return", directory, receipt=result)
            if not isinstance(reply, dict) or reply.get("accepted") is not True:
                raise ValueError("Coordinator did not confirm acceptance")

        # If the worker dies here, the outbox survives and the next lookup is idempotent.
        if digest(json.loads(receipt.read_bytes())) != marker["receipt_sha256"]:
            raise ValueError("Receipt changed during transfer")
        if ack.exists():
            if json.loads(ack.read_bytes()) != confirmation:
                raise ValueError("Conflicting local acknowledgment")
            _sync_dir(directory)
        else:
            _publish(ack, confirmation)
        pending.unlink()
        _sync_dir(self.outbox)

    def apply_update(self, ticket, boot):
        if not self.maintenance_hook or self.pending_returns() or self.children:
            return
        if not self.channel.call("update_claim", ticket=ticket, boot=boot):
            return
        try:
            code = update.execute(self.maintenance_hook, self.spool / "maintenance", ticket)
        except (OSError, ValueError):
            self.channel.call("update_result", ticket=ticket, code=125)
            raise
        self.channel.call("update_result", ticket=ticket, code=code)
        if code:
            raise ValueError(f"Maintenance hook exited {code}. Target remains drained.")

    def step(self):
        self.children = [p for p in self.children if p.poll() is None]
        free = shutil.disk_usage(self.spool).free // 1048576
        report = maintenance.heartbeat(self.pending_returns(), self.maintenance_hook)
        report["instance_id"] = self.instance_id
        report["checkpoint"] = sys.platform == "linux"
        report["busy"] = bool(self.children)
        report["scheduled"] = bool(self.update_hook)
        report["automatic"] = bool(self.update_hook and not self.children and not report["pending"])
        response = self.channel.call("poll", free_mb=free, report=report)
        jobs = response["jobs"]
        errors = []
        # Signal every live cancellation before a slow return can block the channel.
        for item in jobs:
            token = item["token"]
            if not re.fullmatch("[a-f0-9]{48}", token):
                raise ValueError("Invalid assignment token")
            if item["status"] == "CANCELLING" or (item["status"] == "RUNNING" and item.get("preempt")):
                directory = self.spool / token
                try:
                    marker = directory / ("cancel" if item["status"] == "CANCELLING" else "preempt")
                    if directory.is_dir() and not marker.exists() and not (directory / "receipt.json").exists():
                        marker.touch()
                except OSError as exc:
                    errors.append(f"job {item['id']} signal: {exc}")

        # Committed jobs disappear from polls even if the SSH reply was lost.
        active = {item["token"] for item in jobs}
        for path in list(self.outbox.iterdir()):
            if path.suffix != ".json" or path.stem in active:
                continue
            try:
                if not re.fullmatch("[a-f0-9]{48}", path.stem):
                    raise ValueError("Invalid pending return marker")
                self._deliver(self.spool / path.stem)
            except ITEM_ERRORS as exc:
                errors.append(f"pending return {path.stem}: {exc}")

        for item in jobs:
            token = item["token"]
            directory = self.spool / token
            receipt = directory / "receipt.json"
            try:
                if receipt.exists() or (self.outbox / (token + ".json")).exists():
                    self._deliver(directory, item)
                elif "request" in item:
                    self.start(directory, item)
                elif item["status"] in ("RUNNING", "CANCELLING") and time.time() - item["updated"] > 30:
                    if not alive(directory) and not receipt.exists():
                        self.channel.call("unknown", token=token)
            except ITEM_ERRORS as exc:
                errors.append(f"job {item['id']}: {exc}")
        if errors:
            # Report partial failures to one-shot callers after handling healthy jobs.
            raise ValueError(" | ".join(errors))
        if response.get("update_ticket"):
            self.apply_update(response["update_ticket"], report["boot"])
        grant = response.get("automatic")
        follow_up = False
        if grant:
            if not report["automatic"] or jobs or not response["hold"] or self.pending_returns():
                raise ValueError("Unexpected scheduled maintenance grant")
            code = automatic.run_host_action(grant, self.update_hook, self.health_hook,
                                             self.spool / "maintenance")
            state = self.channel.call("automatic_result", grant=grant, code=code)
            if state["phase"] == "FAILED":
                raise ValueError("Scheduled maintenance failed. Target remains held.")
            follow_up = grant["action"] == "update" and state["phase"] in ("VERIFYING", "NEEDS_REBOOT")
        # Send a final heartbeat after resolving a lost acknowledgment, even
        # when the committed job no longer appears in the coordinator's poll.
        return len(jobs) or report["pending"] or int(follow_up)

    def run(self, interval, once=False, until_idle=False):
        if not 0.1 <= interval <= 120:
            raise ValueError("Interval must be between 0.1 and 120 seconds")
        retry = max(5, interval)
        while True:
            try:
                count = self.step()
                retry = max(5, interval)
                if once or (until_idle and not count):
                    return
            except (OSError, EOFError, ValueError) as exc:
                if once or until_idle:
                    raise
                if self.channel.proc is None:
                    delay = random.uniform(0.75 * retry, retry)
                    retry = min(120, retry * 2)
                else:
                    # Local receipt errors should not delay healthy jobs and cancellations.
                    delay = retry = max(5, interval)
                print(f"Worker will retry in {delay:.1f}s: {exc}", file=sys.stderr, flush=True)
                time.sleep(delay)
                continue
            time.sleep(interval)

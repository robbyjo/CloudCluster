"""Worker pulls work over a reusable SSH session. Job processes never depend on it."""
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import time
from pathlib import Path

from .queue import encode
from .runner import _publish
from .transfer import CHUNK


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

    def call(self, op, directory=None, **fields):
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
            return json.loads(line)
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


class Worker:
    def __init__(self, spool, node, cmd):
        self.spool = Path(spool).resolve()
        self.spool.mkdir(mode=0o700, parents=True, exist_ok=True)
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
            self.channel = Channel(cmd, node, data["id"])
        except BaseException:
            self.lock.close()
            raise
        self.children = []
        self.defer = {}

    def close(self):
        self.channel.close()
        self.lock.close()

    def start(self, directory, item):
        directory.mkdir(mode=0o700, exist_ok=True)
        path = directory / "request.json"
        if not path.exists():
            _publish(path, item["request"])
        if json.loads(path.read_bytes()) != item["request"]:
            raise ValueError("Worker request does not match the assignment")
        if not self.channel.call("begin", token=item["token"]):
            return
        with (directory / "runner.log").open("ab") as log:
            child = subprocess.Popen(
                [sys.executable, "-B", "-m", "cloudcluster.runner", str(directory)],
                stdin=subprocess.DEVNULL, stdout=log, stderr=log, start_new_session=True,
            )
        self.children.append(child)

    def step(self):
        self.children = [p for p in self.children if p.poll() is None]
        free = shutil.disk_usage(self.spool).free // 1048576
        response = self.channel.call("poll", free_mb=free)
        for item in response["jobs"]:
            token = item["token"]
            if not re.fullmatch("[a-f0-9]{48}", token):
                raise ValueError("Invalid assignment token")
            directory = self.spool / token
            receipt = directory / "receipt.json"
            if self.defer.get(token, 0) > time.monotonic():
                continue
            self.defer.pop(token, None)
            try:
                if receipt.exists():
                    result = json.loads(receipt.read_bytes())
                    if result["token"] != token or result["id"] != item["id"]:
                        raise ValueError("Mismatched local receipt")
                    self.channel.call("return", directory, receipt=result)
                elif item["status"] == "CANCELLING":
                    if directory.exists():
                        (directory / "cancel").touch()
                elif "request" in item:
                    self.start(directory, item)
                elif item["status"] == "RUNNING" and time.time() - item["updated"] > 30:
                    if not alive(directory) and not receipt.exists():
                        self.channel.call("unknown", token=token)
            except (ValueError, OSError, EOFError):
                # A bad receipt must not indefinitely starve other returns.
                self.defer[token] = time.monotonic() + 30
                raise
        return len(response["jobs"])

    def run(self, interval, once=False, until_idle=False):
        if not 0.1 <= interval <= 120:
            raise ValueError("Interval must be between 0.1 and 120 seconds")
        while True:
            try:
                count = self.step()
                if once or (until_idle and not count):
                    return
            except (OSError, EOFError, ValueError) as exc:
                if once or until_idle:
                    raise
                print(f"Worker will reconnect: {exc}", file=sys.stderr, flush=True)
                time.sleep(max(5, interval))
                continue
            time.sleep(interval)

"""Stream declared files to the coordinator, then atomically acknowledge one attempt."""
import hashlib
import json
import math
import os
import re
import shutil
import tempfile
from contextlib import contextmanager
from pathlib import Path

from .queue import encode

CHUNK = 1024 * 1024


def destination(queue, job, attempt):
    return queue.root / "results" / str(int(job)) / str(int(attempt))


def validate(receipt, assignment, spec):
    for key, column in (("id", "job"), ("attempt", "number"), ("token", "token")):
        if receipt[key] != assignment[column]:
            raise ValueError("Wrong attempt")
    status = receipt["status"]
    if status not in ("SUCCEEDED", "FAILED", "CANCELLED", "TIMEOUT"):
        raise ValueError("Invalid outcome")
    if type(receipt["exit_code"]) is not int or (receipt["exit_code"] == 0) != (status == "SUCCEEDED"):
        raise ValueError("Inconsistent exit code")
    if not all(math.isfinite(receipt[k]) for k in ("started", "finished")):
        raise ValueError("Invalid timestamps")
    expected = {"stdout.log", "stderr.log"}
    if status == "SUCCEEDED":
        expected.update("work/" + p for p in spec["outputs"])
    if not isinstance(receipt["files"], dict) or set(receipt["files"]) != expected:
        raise ValueError("Result set does not match submission")
    for meta in receipt["files"].values():
        if (type(meta["size"]) is not int or meta["size"] < 0 or
                not re.fullmatch("[a-f0-9]{64}", meta["sha256"])):
            raise ValueError("Invalid file metadata")


def sync_dirs(directory):
    if os.name == "posix":
        for base, _, _ in os.walk(directory, topdown=False):
            fd = os.open(base, os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)


def verify(directory, receipt):
    if json.loads((directory / "receipt.json").read_bytes()) != receipt:
        raise ValueError("Receipt mismatch")
    for name, meta in receipt["files"].items():
        path = directory / name
        if path.resolve() != path or not path.is_file() or path.stat().st_size != meta["size"]:
            raise ValueError("Missing or changed result file")
        with path.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != meta["sha256"]:
                raise ValueError("Checksum mismatch")
    return dict(verified=True, path=str(directory), files=len(receipt["files"]))


def receive_files(stream, directory, receipt):
    for name, meta in sorted(receipt["files"].items()):
        path = directory / name
        path.parent.mkdir(parents=True, exist_ok=True)
        remaining, h = meta["size"], hashlib.sha256()
        with path.open("xb") as out:
            while remaining:
                data = stream.read(min(CHUNK, remaining))
                if not data:
                    raise EOFError("Interrupted file transfer")
                h.update(data)
                out.write(data)
                remaining -= len(data)
            out.flush()
            os.fsync(out.fileno())
        if h.hexdigest() != meta["sha256"]:
            raise ValueError("Checksum mismatch in transit")
    with (directory / "receipt.json").open("xb") as f:
        f.write(encode(receipt).encode())
        f.flush()
        os.fsync(f.fileno())
    sync_dirs(directory)


@contextmanager
def incoming(parent, token):
    """A killed receiver leaves an uncommitted partial copy. Reclaim it on replay."""
    if os.name != "posix":
        with tempfile.TemporaryDirectory(prefix=".incoming-", dir=parent) as stage:
            yield Path(stage)
        return
    import fcntl
    fd = os.open(parent, os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        # Only this receiver can own this job's private transfer directory.
        stage = parent / (".incoming-" + token)
        if stage.exists():
            shutil.rmtree(stage)
        stage.mkdir(mode=0o700)
        try:
            yield stage
        finally:
            if stage.exists():
                shutil.rmtree(stage)
    finally:
        os.close(fd)


def accept(queue, node, identity, receipt, stream):
    queue.one("SELECT name FROM nodes WHERE name=? AND identity=?", node, identity)
    assignment = queue.one("""SELECT a.*,b.spec FROM attempts a JOIN jobs j ON a.job=j.id
                            JOIN batches b ON j.batch=b.id WHERE a.token=? AND a.node=?""",
                           receipt["token"], node)
    spec = json.loads(assignment["spec"])
    validate(receipt, assignment, spec)
    dest = destination(queue, assignment["job"], assignment["number"])
    dest.parent.mkdir(parents=True, exist_ok=True)
    with incoming(dest.parent, assignment["token"]) as stage:
        # Do not hold the scheduler write lock during a network transfer.
        receive_files(stream, stage, receipt)
        with queue.transaction():
            attempt = queue.one("SELECT * FROM attempts WHERE token=?", receipt["token"])
            if attempt["receipt"]:
                if attempt["receipt"] != encode(receipt):
                    raise ValueError("Conflicting receipt")
                verify(dest, receipt)
                return {"accepted": True, "duplicate": True}
            job = queue.one("SELECT * FROM jobs WHERE token=? AND node=?", receipt["token"], node)
            if job["status"] not in ("RUNNING", "CANCELLING", "UNKNOWN") or not attempt["launched"]:
                raise ValueError("Stale attempt or missing launch grant")
            if dest.exists():
                # Recovery after rename but before the SQLite commit.
                verify(dest, receipt)
            else:
                stage.rename(dest)
                if os.name == "posix":
                    for path in (dest.parent, dest.parent.parent, queue.root):
                        fd = os.open(path, os.O_DIRECTORY)
                        try:
                            os.fsync(fd)
                        finally:
                            os.close(fd)
            queue.finish(job, spec, receipt)
        return {"accepted": True, "duplicate": False}


def serve(queue, source, sink):
    """A single worker's stdio channel. No network listener or remote shell input."""
    header_limit = 2 * 1024 * 1024
    while line := source.readline(header_limit):
        if not line.endswith(b"\n"):
            raise ValueError("Truncated or oversized message")
        data = json.loads(line)
        who = (data["node"], data["identity"])
        match data["op"]:
            case "poll":
                result = queue.poll(*who, data["free_mb"])
            case "begin":
                result = queue.begin(*who, data["token"])
            case "unknown":
                result = queue.unknown(*who, data["token"])
            case "return":
                result = accept(queue, *who, data["receipt"], source)
            case _:
                raise ValueError("Invalid operation")
        sink.write(encode(result).encode() + b"\n")
        sink.flush()

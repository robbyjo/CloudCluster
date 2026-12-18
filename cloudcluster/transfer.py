"""Stream declared files to the coordinator, then atomically acknowledge one attempt."""
import hashlib
import json
import math
import os
import re
import shutil
from contextlib import contextmanager, nullcontext

from . import automatic, maintenance, preemption
from .queue import digest, encode

CHUNK = 1024 * 1024


def destination(queue, job, attempt):
    return queue.root / "results" / str(int(job)) / str(int(attempt))


def validate(receipt, assignment, spec):
    for key, column in (("id", "job"), ("attempt", "number"), ("token", "token")):
        if receipt[key] != assignment[column]:
            raise ValueError("Wrong attempt")
    status = receipt["status"]
    if status not in ("SUCCEEDED", "FAILED", "CANCELLED", "TIMEOUT", "PREEMPTED"):
        raise ValueError("Invalid outcome")
    if type(receipt["exit_code"]) is not int or (receipt["exit_code"] == 0) != (status == "SUCCEEDED"):
        raise ValueError("Inconsistent exit code")
    if not all(math.isfinite(receipt[k]) for k in ("started", "finished")):
        raise ValueError("Invalid timestamps")
    expected = {"stdout.log", "stderr.log"}
    if status == "SUCCEEDED":
        expected.update("work/" + p for p in spec["outputs"])
    elif status == "PREEMPTED":
        if not spec.get("checkpoint") or receipt["exit_code"] != 85:
            raise ValueError("Invalid checkpoint return")
        checkpoint = "work/" + spec["checkpoint"]
        expected.add(checkpoint)
    if not isinstance(receipt["files"], dict) or set(receipt["files"]) != expected:
        raise ValueError("Result set does not match submission")
    for meta in receipt["files"].values():
        if (type(meta["size"]) is not int or meta["size"] < 0 or
                not re.fullmatch("[a-f0-9]{64}", meta["sha256"])):
            raise ValueError("Invalid file metadata")
    if status == "PREEMPTED" and not 0 < receipt["files"][checkpoint]["size"] <= 1024**3:
        raise ValueError("Invalid checkpoint size")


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
    """Consume exactly one frame, hashing even when the files are already published."""
    for name, meta in sorted(receipt["files"].items()):
        target = nullcontext()
        if directory is not None:
            path = directory / name
            path.parent.mkdir(parents=True, exist_ok=True)
            target = path.open("xb")
        remaining, h = meta["size"], hashlib.sha256()
        with target as out:
            while remaining:
                data = stream.read(min(CHUNK, remaining))
                if not data:
                    raise EOFError("Interrupted file transfer")
                h.update(data)
                if out is not None:
                    out.write(data)
                remaining -= len(data)
            if out is not None:
                out.flush()
                os.fsync(out.fileno())
        if h.hexdigest() != meta["sha256"]:
            raise ValueError("Checksum mismatch in transit")
    if directory is None:
        return
    with (directory / "receipt.json").open("xb") as f:
        f.write(encode(receipt).encode())
        f.flush()
        os.fsync(f.fileno())
    sync_dirs(directory)


@contextmanager
def job_lock(parent):
    """Serialize receivers for this job, including replay verification and commit."""
    if os.name != "posix":
        import msvcrt
        with (parent / ".transfer.lock").open("a+b") as lock:
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_LOCK, 1)
            yield
        return
    import fcntl
    fd = os.open(parent, os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


@contextmanager
def incoming(dest, assignment):
    """Reclaim partial copies after a receiver crash. Never restage published data."""
    with job_lock(dest.parent):
        stage = dest.parent / (".incoming-" + assignment["token"])
        if stage.exists():
            shutil.rmtree(stage)
        if dest.exists() or assignment["receipt"] is not None:
            yield None
            return
        stage.mkdir(mode=0o700)
        try:
            yield stage
        finally:
            if stage.exists():
                shutil.rmtree(stage)


def lookup(queue, node, identity, token):
    return queue.one("""SELECT a.*,b.spec FROM attempts a JOIN jobs j ON a.job=j.id
                     JOIN batches b ON j.batch=b.id JOIN nodes n ON n.name=a.node
                     WHERE a.token=? AND a.node=? AND n.identity=?""", token, node, identity)


def accept(queue, node, identity, receipt, stream):
    assignment = lookup(queue, node, identity, receipt["token"])
    spec = json.loads(assignment["spec"])
    validate(receipt, assignment, spec)
    if receipt["status"] == "PREEMPTED":
        preemption.authorized(queue, assignment["token"])
    dest = destination(queue, assignment["job"], assignment["number"])
    if not dest.parent.is_dir():
        dest.parent.mkdir(parents=True, exist_ok=True)
    with incoming(dest, assignment) as stage:
        # Neither network reads nor hashing local files should block other writers.
        receive_files(stream, stage, receipt)
        if stage is None:
            verify(dest, receipt)
        with queue.transaction():
            attempt = lookup(queue, node, identity, receipt["token"])
            if any(attempt[k] != assignment[k] for k in ("job", "number", "spec")):
                raise ValueError("Assignment changed during transfer")
            if attempt["receipt"] is not None:
                if stage is not None or attempt["receipt"] != encode(receipt):
                    raise ValueError("Conflicting receipt")
                return {"accepted": True, "duplicate": True}
            job = queue.one("""SELECT * FROM jobs WHERE id=? AND attempt=? AND token=? AND node=?""",
                            attempt["job"], attempt["number"], attempt["token"], node)
            if (job["status"] not in ("RUNNING", "CANCELLING", "UNKNOWN")
                    or not attempt["launched"] or attempt["finished"] is not None):
                raise ValueError("Stale attempt or missing launch grant")
            if stage is not None:
                stage.rename(dest)
            # A previous receiver may have died immediately after rename.
            if os.name == "posix":
                for path in (dest.parent, dest.parent.parent, queue.root):
                    fd = os.open(path, os.O_DIRECTORY)
                    try:
                        os.fsync(fd)
                    finally:
                        os.close(fd)
            queue.finish(job, spec, receipt)
        return {"accepted": True, "duplicate": False}


def send_checkpoint(queue, node, identity, token, sink):
    """Stream only the last committed checkpoint for this new assignment."""
    current = queue.one("""SELECT j.id,b.spec FROM jobs j JOIN batches b ON b.id=j.batch
                         JOIN nodes n ON n.name=j.node WHERE j.token=? AND j.node=?
                         AND n.identity=? AND j.status='ASSIGNED'""", token, node, identity)
    spec = json.loads(current["spec"])
    meta = preemption.resume(queue, current["id"], spec)
    if not meta:
        raise ValueError("No verified checkpoint available")
    path = destination(queue, current["id"], meta["attempt"]) / "work" / spec["checkpoint"]
    if path.resolve() != path or not path.is_file() or path.stat().st_size != meta["size"]:
        raise ValueError("Missing or changed checkpoint")
    with path.open("rb") as data:
        sink.write(encode(meta).encode() + b"\n")
        left = meta["size"]
        while left:
            part = data.read(min(CHUNK, left))
            if not part:
                raise EOFError("Short checkpoint")
            sink.write(part)
            left -= len(part)
    sink.flush()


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
                result = queue.poll(*who, data["free_mb"], data.get("report"))
            case "update_claim":
                result = maintenance.claim(queue, *who, data["ticket"], data["boot"])
            case "update_result" if data["node"]:
                result = maintenance.result(queue, *who, data["ticket"], data["code"])
            case "automatic_result" if data["node"]:
                result = automatic.record(queue, *who, data["grant"], data["code"])
            case "begin":
                result = queue.begin(*who, data["token"], data.get("resume_sha256"))
            case "resume":
                send_checkpoint(queue, *who, data["token"], sink)
                continue
            case "unknown":
                result = queue.unknown(*who, data["token"])
            case "ack":
                # A retry can already have replaced the job's current attempt.
                attempt = lookup(queue, *who, data["token"])
                receipt = attempt["receipt"]
                result = dict(node=attempt["node"], token=attempt["token"], id=attempt["job"],
                              attempt=attempt["number"], accepted=receipt is not None,
                              receipt_sha256=digest(json.loads(receipt)) if receipt is not None else None)
            case "return":
                result = accept(queue, *who, data["receipt"], source)
            case _:
                raise ValueError("Invalid operation")
        sink.write(encode(result).encode() + b"\n")
        sink.flush()

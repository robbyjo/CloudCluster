"""Execute one private, durable attempt, independently of the coordinator.

The worker writes request.json before launch and can later touch cancel.
started.json is an exclusive lifetime claim. Even after an abrupt stop, another
invocation cannot rerun the same attempt. A claim without receipt.json needs
reconciliation. A receipt seals exit status, logs and any successful outputs.
Linux jobs can opt in to a cooperative USR1 request and publish a fresh
checkpoint with exit 85. The grace interval is advisory.
These are trusted Bash jobs running as the worker account, not a sandbox.
"""

import hashlib
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import tempfile
import time


def _sync_dir(path):
    if os.name == "posix":
        fd = os.open(path, os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _publish(path, data):
    """Publish complete JSON exactly once, on a local hard-link-capable spool."""
    fd, name = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as out:
            out.write(json.dumps(data, sort_keys=True).encode("utf-8"))
            out.flush()
            os.fsync(out.fileno())
        os.link(name, path)
        _sync_dir(path.parent)
    finally:
        os.unlink(name)


def _identity():
    result = {"pid": os.getpid(), "boot_id": None, "start_ticks": None}
    if sys.platform == "linux":
        result["boot_id"] = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        result["start_ticks"] = int(Path("/proc/self/stat").read_text().rsplit(")", 1)[1].split()[19])
    return result


def _checkpoint_file(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 1024**3:
        raise ValueError("Expected a nonempty regular checkpoint file up to 1 GiB")
    return info


def _checkpoint_env(job, work):
    name = job.get("checkpoint")
    if not name:
        if job.get("resume"):
            raise ValueError("Resuming requires a checkpoint declaration")
        return {}
    if (not isinstance(name, str) or not name.isprintable() or name in (".", "..")
            or any(char in name for char in "/\\:") or len(name.encode()) > 255):
        raise ValueError("Expected a simple checkpoint filename")
    if type(job.get("checkpoint_grace")) is not int or job["checkpoint_grace"] <= 0:
        raise ValueError("Expected a positive checkpoint grace interval")
    resume = work.parent / "resume.bin"
    if job.get("resume"):
        _checkpoint_file(resume)
    return dict(CCQ_CHECKPOINT=str(work / name), CCQ_RESUME=str(resume) if job.get("resume") else "")


def _environment(job, work):
    # Do not copy the launcher's SSH, cloud, shell or Python environment.
    env = {"LANG": "C.UTF-8", "OMP_NUM_THREADS": str(job["cpus"]), **job["env"]}
    env.update(
        HOME=str(work), TMPDIR=str(work), PATH="/usr/local/bin:/usr/bin:/bin",
        CUDA_VISIBLE_DEVICES=",".join(map(str, job["gpu_ids"])),
        SLURM_JOB_ID=str(job["id"]), SLURM_JOB_NAME=job["name"],
        SLURM_JOB_ACCOUNT=job["project"], SLURM_SUBMIT_DIR=str(work),
        SLURM_CPUS_PER_TASK=str(job["cpus"]), SLURM_MEM_PER_NODE=str(job["memory_mb"]),
        SLURM_ARRAY_JOB_ID=str(job["array_id"]), SLURM_ARRAY_TASK_ID=str(job["index"]),
        CCQ_ATTEMPT=str(job["attempt"]), CCQ_SCRATCH_MB=str(job["scratch_mb"]),
    )
    for key in ("min", "max", "step", "count"):
        if f"array_{key}" in job:
            env[f"SLURM_ARRAY_TASK_{key.upper()}"] = str(job[f"array_{key}"])
    env.update(_checkpoint_env(job, work))
    if os.name == "nt":
        env["SystemRoot"] = os.environ["SystemRoot"]
    return env


def _bash():
    if os.name == "nt":  # For testing locally with Git for Windows.
        return Path(os.environ["ProgramFiles"]) / "Git/usr/bin/bash.exe"
    return Path("/bin/bash")


def _exited(proc):
    if sys.platform == "linux":
        # Leave the leader unreaped until cleanup so its process group ID
        # cannot be recycled between checking for exit and signaling the group.
        flags = os.WEXITED | os.WNOWAIT | os.WNOHANG
        return os.waitid(os.P_PID, proc.pid, flags) is not None
    return proc.poll() is not None


def _stop_group(proc, interrupted):
    if os.name == "posix":
        try:
            if interrupted:
                os.killpg(proc.pid, signal.SIGTERM)
                time.sleep(1)
            # Never leave background writers attached to completed logs.
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    elif proc.poll() is None:
        # Windows hosts only run test shells, Linux workers own process groups.
        proc.kill()
    proc.wait(timeout=5)


class _Preemption:
    """Only signal a job with an installed handler. USR1 otherwise terminates it."""

    def __init__(self, base, job):
        if sys.platform != "linux":
            raise ValueError("Cooperative checkpoints require a Linux worker")
        self.base = base
        self.path = base / "work" / job["checkpoint"]
        self.grace = job["checkpoint_grace"]
        self.deadline = self.sent = None
        self.overdue = self.preexisting = False

    def poll(self, pid):
        if self.deadline is None:
            if not (self.base / "preempt").is_file():
                return
            self.deadline = time.monotonic() + self.grace
        try:
            if not self.overdue and time.monotonic() >= self.deadline:
                self.overdue = True
                _publish(self.base / "preempt-overdue.json", dict(at=time.time(), grace=self.grace))
            if self.sent is not None or self.overdue:
                return
            status = Path("/proc", str(pid), "status").read_text()
            mask = next((s.split()[1] for s in status.splitlines() if s.startswith("SigCgt:")), "0")
            if not int(mask, 16) & (1 << (signal.SIGUSR1 - 1)):
                return
            # Capture a same-filesystem timestamp just before signaling the main
            # process. Never signal its group or reissue a request after the grace.
            marker = self.base / "preempt-signal.json"
            _publish(marker, dict(at=time.time(), pid=pid))
            stamp = marker.stat().st_mtime_ns
            self.preexisting = os.path.lexists(self.path)
            os.kill(pid, signal.SIGUSR1)
            self.sent = stamp
        except OSError:
            # A disappearing process or unavailable signal must not abort live work.
            return

    def verify(self):
        info = _checkpoint_file(self.path)
        if self.preexisting or info.st_mtime_ns < self.sent or info.st_nlink != 1:
            raise ValueError("Checkpoint must be newly written after the signal")


def _execute(base, job, stdout, stderr, stop):
    work = base / "work"
    work.mkdir()
    with (base / "job.sh").open("x", encoding="utf-8", newline="\n") as script:
        script.write(job["script"].replace("\r\n", "\n"))
    cancel = base / "cancel"
    if stop() or cancel.exists():
        return "CANCELLED", 130
    env = _environment(job, work)
    preemption = _Preemption(base, job) if job.get("checkpoint") else None
    proc = subprocess.Popen(
        [_bash(), "--noprofile", "--norc", "../job.sh"],
        cwd=work, env=env, start_new_session=True,
        stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr,
    )
    deadline = time.monotonic() + job["timeout"]
    interrupted = True
    try:
        while not _exited(proc):
            if stop() or cancel.exists():
                return "CANCELLED", 130
            if time.monotonic() >= deadline:
                return "TIMEOUT", 124
            if preemption:
                preemption.poll(proc.pid)
            time.sleep(0.1)
        interrupted = False
    finally:
        _stop_group(proc, interrupted)
    code = proc.returncode
    if code == 85 and preemption and preemption.sent is not None:
        preemption.verify()
        return "PREEMPTED", code
    return ("FAILED" if code else "SUCCEEDED"), (128 - code if code < 0 else code)


def _describe(base, relative):
    path = base
    for part in relative.split("/"):
        if part in ("", ".", "..") or "\\" in part or ":" in part:
            raise ValueError(f"invalid result path: {relative}")
        path /= part
        if path.is_symlink() or (hasattr(path, "is_junction") and path.is_junction()):
            raise ValueError(f"result uses symlink: {relative}")
    if not path.is_file():
        raise ValueError(f"required file missing or not regular: {relative}")
    with path.open("rb") as stream:
        before = os.fstat(stream.fileno())
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
        if sys.platform == "linux":
            os.fsync(stream.fileno())
        after = path.stat()
        if (not os.path.samestat(before, after) or before.st_mtime_ns != after.st_mtime_ns
                or before.st_size != after.st_size):
            raise ValueError(f"result changed while hashing: {relative}")
    return {"size": before.st_size, "sha256": digest}


def _outputs(base, names):
    files = {f"work/{name}": _describe(base, f"work/{name}") for name in names}
    # A receipt must never reach durable storage ahead of its output files.
    dirs = {p for name in files for p in Path(name).parents if p != Path(".")}
    for path in sorted(dirs, key=lambda p: len(p.parts), reverse=True):
        _sync_dir(base / path)
    return files


def _run(base, stop):
    if (base / "receipt.json").exists():
        return False
    job = json.loads((base / "request.json").read_bytes())
    receipt = {k: job[k] for k in ("token", "id", "attempt")}
    receipt["started"] = time.time()
    try:
        _publish(base / "started.json", {**_identity(), **receipt})
    except FileExistsError:
        return False
    receipt["files"] = {}
    try:
        with (base / "stdout.log").open("xb") as out, (base / "stderr.log").open("xb") as err:
            status, code = _execute(base, job, out, err, stop)
            for stream in (out, err):
                os.fsync(stream.fileno())
    except (OSError, ValueError, subprocess.SubprocessError) as exc:
        status, code, receipt["message"] = "FAILED", 125, str(exc)
    try:
        for log in ("stdout.log", "stderr.log"):
            receipt["files"][log] = _describe(base, log)
        if status == "SUCCEEDED":
            receipt["files"].update(_outputs(base, job["outputs"]))
        elif status == "PREEMPTED":
            receipt["files"].update(_outputs(base, [job["checkpoint"]]))
    except (OSError, ValueError) as exc:
        status, code, receipt["message"] = "FAILED", 125, str(exc)
    receipt.update(status=status, exit_code=code, finished=time.time())
    _publish(base / "receipt.json", receipt)
    return True


def run(base, stop=lambda: False):
    """Return True after publishing a receipt, False for a prior attempt."""
    mask = os.umask(0o077)
    try:
        return _run(Path(base).resolve(strict=True), stop)
    finally:
        os.umask(mask)


if __name__ == "__main__":
    stopping = False

    def request_stop(signum, frame):
        global stopping
        stopping = True

    signal.signal(signal.SIGTERM, request_stop)
    signal.signal(signal.SIGINT, request_stop)
    run(sys.argv[1], lambda: stopping)

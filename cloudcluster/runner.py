"""Execute one private, durable attempt, independently of the coordinator.

The worker writes request.json before launch and can later touch cancel.
started.json is an exclusive lifetime claim. Even after an abrupt stop, another
invocation cannot rerun the same attempt. A claim without receipt.json needs
reconciliation. A receipt seals exit status, logs and any successful outputs.
These are trusted Bash jobs running as the worker account, not a sandbox.
"""

import hashlib
import json
import os
from pathlib import Path
import signal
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


def _execute(base, job, stdout, stderr, stop):
    work = base / "work"
    work.mkdir()
    with (base / "job.sh").open("x", encoding="utf-8", newline="\n") as script:
        script.write(job["script"].replace("\r\n", "\n"))
    cancel = base / "cancel"
    if stop() or cancel.exists():
        return "CANCELLED", 130
    proc = subprocess.Popen(
        [_bash(), "--noprofile", "--norc", "../job.sh"],
        cwd=work, env=_environment(job, work), start_new_session=True,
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
            time.sleep(0.1)
        interrupted = False
    finally:
        _stop_group(proc, interrupted)
    code = proc.returncode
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

"""Run each locally configured maintenance action once per ticket on this host."""
import json
import os
from pathlib import Path
import subprocess
import time

from .runner import _sync_dir


_LOG_PREFIX = {"update-reboot": "update", "update": "update-only", "reboot": "reboot"}


def _record(log, **fields):
    log.write(json.dumps(dict(at=time.time(), **fields)).encode() + b"\n")
    log.flush()
    os.fsync(log.fileno())


def check_hook(hook: Path) -> Path:
    hook = Path(hook)
    if not hook.is_absolute() or not hook.is_file() or not os.access(hook, os.X_OK):
        raise ValueError("The maintenance hook must be an absolute executable file")
    if os.name == "nt" and hook.suffix.lower() in (".cmd", ".bat"):
        raise ValueError("Use an executable instead of a command shell script")
    return hook


def execute(hook: Path, logdir: Path, ticket_id: int, *, action: str = "update-reboot") -> int:
    """Run one authorized action. Each create-only log doubles as its durable claim.

    An update-only hook returns 0 when done or 10 when a separate reboot is
    needed. The caller authorizes that action independently. Any other nonzero
    result indicates failure. An interrupted claim requires operator review.
    """
    if type(ticket_id) is not int or not 1 <= ticket_id <= 2**63 - 1:
        raise ValueError("A positive maintenance ticket ID is required")
    if not isinstance(action, str) or action not in _LOG_PREFIX:
        raise ValueError("Expected update, reboot or update-reboot")
    hook = check_hook(hook)

    logdir = Path(logdir).resolve()
    missing = []
    parent = logdir
    while not parent.exists() and parent != parent.parent:
        missing.append(parent)
        parent = parent.parent
    for path in reversed(missing):
        path.mkdir(mode=0o700, exist_ok=True)
        _sync_dir(path.parent)

    env = {"PATH": "/usr/sbin:/usr/bin:/sbin:/bin", "LANG": "C.UTF-8",
           "CCQ_MAINTENANCE_ACTION": action, "CCQ_MAINTENANCE_TICKET": str(ticket_id)}
    if os.name == "nt":
        env["SystemRoot"] = os.environ["SystemRoot"]
    flags = os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_APPEND
    fd = os.open(logdir / f"{_LOG_PREFIX[action]}-{ticket_id}.log", flags, 0o600)
    with os.fdopen(fd, "ab") as log:
        _record(log, ticket=ticket_id, action=action, hook=str(hook), event="claimed")
        _sync_dir(logdir)
        try:
            result = subprocess.run(
                [str(hook)], shell=False, check=False, close_fds=True, cwd=hook.parent,
                env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=subprocess.STDOUT,
            )
        except (OSError, subprocess.SubprocessError) as exc:
            _record(log, event="invocation_failed", error=str(exc))
            raise
        log.write(b"\n")
        _record(log, event="exited", exit_code=result.returncode)
        return result.returncode

"""Pageant client and installer. Configure .ccq/connection.json once per workspace."""
import json
from pathlib import Path
import re
import shlex
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
PROFILE = ROOT / ".ccq/connection.json"


def bundle():
    paths = ["cloudcluster/*.py", "tests/test_*.py", "docs/*.md", "examples/*.sh",
             "examples/*.service", "examples/*.timer", "examples/gcp-capacity.json",
             "examples/aws-capacity.json", "examples/azure-capacity.json", "examples/oci-capacity.json",
             "tools/install.py", "tools/remote.py", "tools/ccq",
             "examples/empty-inventory.json", "README.md", "pyproject.toml", "LICENSE"]
    files = {f.relative_to(ROOT).as_posix(): f.read_text(encoding="utf-8")
             for pattern in paths for f in ROOT.glob(pattern)}
    files["ccq"] = (ROOT / "tools/ccq").read_text(encoding="utf-8")
    return files


def connection(profile):
    target, pin = profile["target"], profile["hostkey"]
    if not re.fullmatch(r"[a-zA-Z0-9_][\w.-]*@[\w.-]+", target):
        raise ValueError("Invalid target")
    if not re.fullmatch(r"SHA256:[A-Za-z0-9+/]{43}=?", pin):
        raise ValueError("Expected a pinned SHA256 host key")
    return ["plink.exe", "-batch", "-T", "-agent", "-a", "-hostkey", pin, target]


def remote(profile, argv):
    plink = connection(profile)
    stdin = b""
    if argv in (["install"], ["install", "--test-first"], ["install", "--stage-only"]):
        installer = (ROOT / "tools/install.py").read_text(encoding="utf-8")
        cmd = shlex.join(["/usr/bin/python3", "-I", "-B", "-c", installer, *argv[1:]])
        stdin = json.dumps(bundle(), sort_keys=True).encode()
    elif argv and argv[0] == "install":
        raise ValueError("Use install, install --test-first or install --stage-only")
    else:
        if argv and argv[0] == "submit" and "--help" not in argv:
            if len(argv) < 2:
                raise ValueError("Pass a local script as the last argument")
            path = argv[-1]
            if path == "-":
                stdin = sys.stdin.buffer.read(262145)
            else:
                with Path(path).open("rb") as f:
                    stdin = f.read(262145)
            if len(stdin) > 262144:
                raise ValueError("Script exceeds 256 KiB")
            argv = argv[:-1] + ["-"]
        cmd = "~/.local/bin/ccq " + shlex.join(argv)
    return subprocess.run([*plink, cmd], input=stdin).returncode


if __name__ == "__main__":
    try:
        raise SystemExit(remote(json.loads(PROFILE.read_text(encoding="utf-8-sig")), sys.argv[1:]))
    except (OSError, ValueError, KeyError) as exc:
        raise SystemExit(f"remote: {exc}")

"""Private, versioned installation on Linux. No sudo, services, or package downloads."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile


def qualify(release):
    """Run the candidate's tests in isolation before changing the active link."""
    if not (release / "tests/test_worker_restart.py").is_file():
        raise ValueError("Missing worker restart tests")
    with tempfile.TemporaryDirectory(prefix="ccq-qualification-") as tmp:
        env = dict(os.environ, CCQ_STATE=tmp, CCQ_TEST_SYSTEMD="1",
                   PYTHONPATH=str(release), PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1")
        subprocess.run([sys.executable, "-B", "-m", "unittest", "discover", "-s", "tests", "-v"],
                       env=env, cwd=release, check=True)


def install(source, home, *, test_first=False, stage_only=False):
    os.umask(0o077)
    if sys.platform != "linux" or sys.version_info < (3, 11):
        raise SystemExit("Linux with Python 3.11 or newer is required")
    release_root = home / ".local/share/cloudcluster/releases"
    entry = home / ".local/bin/ccq"
    if release_root.resolve() != release_root:
        raise SystemExit("CloudCluster release directory must be private and direct")
    if not stage_only and entry.is_symlink():
        if entry.resolve().parent.parent != release_root or entry.resolve().name != "ccq":
            raise SystemExit("Another ccq link is already installed")
    elif not stage_only and entry.exists():
        raise SystemExit("An unrelated ccq command is already installed")
    manifest = {name: hashlib.sha256(data.encode()).hexdigest() for name, data in source.items()}
    checksums = json.dumps(manifest, sort_keys=True, indent=2)
    release = release_root / hashlib.sha256(checksums.encode()).hexdigest()[:20]
    release_root.mkdir(parents=True, exist_ok=True)
    if release.resolve() != release:
        raise SystemExit("Unexpected release directory link")
    if not release.exists():
        stage = Path(tempfile.mkdtemp(prefix=".stage-", dir=release_root))
        try:
            for name, data in source.items():
                path = stage / name
                if path.resolve() != path or not path.is_relative_to(stage):
                    raise ValueError("Invalid package path")
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(data.encode())
            (stage / "MANIFEST.json").write_text(checksums)
            (stage / "ccq").chmod(0o700)
            stage.rename(release)
        finally:
            if stage.exists():
                shutil.rmtree(stage)
    for name, checksum in manifest.items():
        path = release / name
        if path.resolve() != path or hashlib.sha256(path.read_bytes()).hexdigest() != checksum:
            raise ValueError("Installed release failed integrity check")
    if (release / "MANIFEST.json").read_text() != checksums:
        raise ValueError("Inconsistent installed manifest")
    version = subprocess.check_output([release / "ccq", "--version"], text=True).strip()
    if test_first:
        qualify(release)
    if stage_only:
        print(json.dumps(dict(version=version, staged=True, activated=False,
                              release=str(release), files=len(source))))
        return
    entry.parent.mkdir(parents=True, exist_ok=True)
    link = entry.with_name(".ccq-" + str(os.getpid()))
    link.symlink_to(release / "ccq")
    try:
        link.replace(entry)
    finally:
        link.unlink(missing_ok=True)
    print(json.dumps(dict(version=version, installed=str(entry), release=str(release), files=len(source))))


if __name__ == "__main__":
    if sys.argv[1:] not in ([], ["--test-first"], ["--stage-only"]):
        raise SystemExit("Use --test-first or --stage-only")
    install(json.load(sys.stdin), Path.home(), test_first="--test-first" in sys.argv,
            stage_only="--stage-only" in sys.argv)

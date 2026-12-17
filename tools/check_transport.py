"""Opt-in, ephemeral Pageant transport check. Run as python -m tools.check_transport."""
import json
import re
import secrets
import shlex
import tempfile
from pathlib import Path

from cloudcluster.runner import run
from cloudcluster.worker import Channel
from .remote import PROFILE, connection

# A dedicated coordinator database lasts only as long as this SSH session.
# Only the fixed script below ever runs locally. Never execute received code.
SCRIPT = 'printf "sent over SSH\\n" > answer.txt\n'
SETUP = '''
from pathlib import Path
import subprocess, tempfile, json
binary = Path.home()/".local/bin/ccq"
with tempfile.TemporaryDirectory(prefix="ccq-network-check-") as state:
    cmd = [binary, "--state", state]
    def call(*args, payload=""):
        return json.loads(subprocess.check_output(cmd + list(args), input=payload, text=True))
    call("init")
    call("register", "test", "--slots", "1", "--cpus", "1", "--mem", "128M", "--reserve", "0")
    call("submit", "--mem", "128M", "--result", "answer.txt", "-", payload=SCRIPT)
    call("resume", "--node", "test")
    call("resume")
    subprocess.run(cmd + ["_rpc"], check=True)
    if call("status")["tasks"] != {"SUCCEEDED": 1} or not call("verify", "1")["verified"]:
        raise SystemExit("Transport test did not return a verified success")
'''


def main():
    profile = json.loads(PROFILE.read_text(encoding="utf-8-sig"))
    program = "SCRIPT = " + repr(SCRIPT) + "\n" + SETUP
    cmd = connection(profile) + ["/usr/bin/python3 -IB -c " + shlex.quote(program)]
    rpc = Channel(cmd, "test", secrets.token_hex(16))
    with tempfile.TemporaryDirectory() as td:
        directory = Path(td).resolve()
        try:
            job, = rpc.call("poll", free_mb=1000)["jobs"]
            token = job["token"]
            if not re.fullmatch("[a-f0-9]{48}", token) or job["request"]["script"] != SCRIPT:
                raise ValueError("Unexpected assignment")
            if not rpc.call("begin", token=token):
                raise ValueError("Missing launch grant")
            fixed = dict(token=token, id=1, array_id=1, index=0, attempt=1, name="stdin",
                         project="default", script=SCRIPT, cpus=1, memory_mb=128, gpu_ids=[],
                         scratch_mb=0, timeout=10, env={}, outputs=["answer.txt"])
            (directory / "request.json").write_text(json.dumps(fixed))
            run(directory)
            receipt = json.loads((directory / "receipt.json").read_bytes())
            if (directory / "work/answer.txt").read_bytes() != b"sent over SSH\n":
                raise ValueError("Local fixture error")
            for replay in (False, True):
                result = rpc.call("return", directory, receipt=receipt)
                if result != {"accepted": True, "duplicate": replay}:
                    raise ValueError("Incorrect return acknowledgment")
            if rpc.call("poll", free_mb=1000)["jobs"]:
                raise ValueError("Reservation was not released")
            process = rpc.proc
            process.stdin.close()
            if process.wait(timeout=15) != 0:
                raise ValueError("Remote verification failed")
        finally:
            rpc.close()
    print(json.dumps(dict(verified=True, accepted=1, duplicate_acknowledgments=1, outstanding=0)))


if __name__ == "__main__":
    main()

"""The irQTL reboot pilot. Only disposable coordinator subprocesses are stopped."""
import json
import os
import sys
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import patch

from cloudcluster.cli import arguments, nodes, run
from cloudcluster.queue import Queue, encode
from cloudcluster.runner import _bash
from cloudcluster.transfer import destination, verify
from cloudcluster.worker import Worker, command


def wait_for(predicate):
    deadline = time.monotonic() + 15
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError("Fixture did not reach the expected checkpoint")
        time.sleep(.02)


@unittest.skipUnless(_bash().is_file(), "Bash required for recovery pilot")
class Recovery(unittest.TestCase):
    def test_restart_after_launch_and_mid_transfer(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            state = root / "coordinator"
            spool = root / "worker"

            def ccq(*args):
                return run(arguments(["--state", str(state), *args]))

            ccq("init")
            ccq("register", "node", "--provider", "gcp", "--cpus", "2", "--mem", "256M",
                "--gpu-ids", "0", "--scratch", "32M", "--reserve", "0")
            script = root / "recovery.sh"
            script.write_text(
                "#!/bin/bash\n#SBATCH --mem=256M --cpus-per-task=2 --scratch=32M --gpus=1\n"
                "#SBATCH --time=00:00:15 --result answer.txt\n"
                "set -eu\necho started >> ../launches\n"
                "until test -e ../continue; do sleep .05; done\n"
                "echo complete > answer.txt\n"
            )
            ccq("submit", "--key", "recovery-pilot", str(script))
            ccq("resume", "--node", "node")
            ccq("resume")
            preboot = "22222222-2222-4222-8222-222222222222"
            server = [sys.executable, "-B", "-c",
                      "from cloudcluster import maintenance, cli\n"
                      f"maintenance.boot_id = lambda: {preboot!r}\n"
                      "raise SystemExit(cli.main())", "--state", str(state), "_rpc"]
            with closing(Worker(spool, "node", server)) as worker:
                with patch("cloudcluster.maintenance.boot_id", return_value="11111111-1111-4111-8111-111111111111"):
                    self.assertEqual(worker.step(), 1)
                job = ccq("show", "1")
                folder = spool / job["token"]
                wait_for(lambda: (folder / "launches").exists())
                # Model different Linux hosts in this one-machine fixture.
                ccq("drain", "--reason", "Restart test")
                with patch("cloudcluster.maintenance.boot_id", return_value=preboot):
                    window = ccq("maintenance", "start", "--coordinator", "--reason", "Upgrade")
                    self.assertEqual(window["remote_outstanding"], 1)
                    self.assertTrue(window["ready_to_update"])
                    ccq("maintenance", "apply", "1", "--external")
                worker.channel.proc.kill()
                worker.channel.close()
                worker.channel.cmd = command(state)
                (folder / "continue").touch()
                wait_for(lambda: (folder / "receipt.json").exists())
                worker.children[0].wait(timeout=10)
                receipt = json.loads((folder / "receipt.json").read_bytes())
                self.assertEqual(receipt["status"], "SUCCEEDED")
                self.assertTrue(ccq("submit", "--key", "recovery-pilot", str(script))["duplicate"])
                self.assertFalse((folder / "ack.json").exists())
                self.assertEqual(ccq("show", "1")["status"], "RUNNING")
                with patch("cloudcluster.maintenance.boot_id", return_value="33333333-3333-4333-8333-333333333333"):
                    self.assertTrue(ccq("maintenance", "status", "1")["ready_to_finish"])
                    ccq("maintenance", "finish", "1", "--health-checked")
                channel = worker.channel
                outstanding = channel.call("poll", free_mb=1000)["jobs"]
                self.assertEqual([x["status"] for x in outstanding], ["RUNNING"])
                self.assertNotIn("request", outstanding[0])
                header = dict(op="return", node="node", identity=channel.identity, receipt=receipt)
                channel.proc.stdin.write(encode(header).encode() + b"\ncomp")
                channel.proc.stdin.flush()
                results = state / "results/1"
                wait_for(lambda: any(results.glob(".incoming-*/work/answer.txt")))
                channel.proc.kill()
                channel.close()
                self.assertEqual(ccq("show", "1")["status"], "RUNNING")
                self.assertEqual(ccq("nodes")[0]["remaining"],
                                 dict(cpus=0, memory_mb=0, scratch_mb=0, gpu_ids=[], slots=0))

            # Even a new worker process can recover using just its original spool.
            with closing(Worker(spool, "node", command(state))) as restarted:
                restarted.step()
                self.assertEqual(restarted.step(), 0)
                self.assertTrue(json.loads((folder / "ack.json").read_bytes())["accepted"])
                duplicate = restarted.channel.call("return", folder, receipt=receipt)
                self.assertTrue(duplicate["duplicate"])
            with closing(Queue(state)) as q:
                dest = destination(q, 1, 1)
                self.assertTrue(verify(dest, receipt)["verified"])
                self.assertEqual((dest / "work/answer.txt").read_text(), "complete\n")
                self.assertEqual((folder / "launches").read_text(), "started\n")
                self.assertEqual(nodes(q)[0]["remaining"],
                                 dict(cpus=2, memory_mb=256, scratch_mb=32, gpu_ids=["0"], slots=1))
                self.assertEqual(q.one("SELECT count(*) FROM attempts")[0], 1)
                self.assertEqual(q.one("SELECT count(*) FROM events WHERE action='SUCCEEDED'")[0], 1)
                self.assertEqual(q.one("SELECT status FROM jobs")[0], "SUCCEEDED")
                self.assertEqual(q.hold(), "Restart test")
                if os.name == "posix":
                    self.assertFalse(list(dest.parent.glob(".incoming-*")))

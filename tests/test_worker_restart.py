"""A worker process may disappear after a task has started."""
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from cloudcluster.cli import arguments, run
from cloudcluster.runner import _bash
from cloudcluster.worker import Worker


class Restart(unittest.TestCase):
    def test_missing_scope_manager_fails_before_poll(self):
        with tempfile.TemporaryDirectory() as tmp, patch("shutil.which", return_value=None):
            with self.assertRaisesRegex(ValueError, "systemd"):
                Worker(tmp, "node", [], systemd_scope=True)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    @unittest.skipUnless(_bash().is_file(), "Bash required")
    def test_worker_crash_during_job(self):
        self.exercise(False)

    @unittest.skipUnless(sys.platform == "linux" and os.environ.get("CCQ_TEST_SYSTEMD") == "1",
                         "Set CCQ_TEST_SYSTEMD=1 on a test host with user systemd")
    def test_scoped_worker_crash_during_job(self):
        self.exercise(True)

    def exercise(self, scoped):
        with tempfile.TemporaryDirectory() as tmp:
            state = Path(tmp).resolve()
            def ccq(*args):
                return run(arguments(["--state", tmp, *args]))
            ccq("init")
            ccq("register", "node", "--cpus", "1", "--mem", "1G", "--reserve", "0")
            ccq("resume", "--node", "node")
            ccq("resume")
            script = state / "task.sh"
            script.write_text(
                "#SBATCH --time=00:00:25 --result proof\n"
                "set -eu\necho launch >> ../count\n"
                "until test -e ../continue; do sleep .1; done\necho passed > proof\n"
            )
            ccq("submit", str(script))
            cmd = [sys.executable, "-B", "-m", "cloudcluster", "--state", tmp, "worker",
                   "node", "--interval", "0.2"]
            if scoped:
                cmd.append("--systemd-scope")
            spool = state / "workers/node"
            proc = subprocess.Popen(cmd)
            try:
                deadline = time.monotonic() + 12
                while not list(spool.glob("*/count")):
                    self.assertIsNone(proc.poll(), "worker exited before task started")
                    self.assertLess(time.monotonic(), deadline, "runner did not launch")
                    time.sleep(.05)
                task = ccq("show", "1")
                directory = spool / task["token"]
                if scoped:
                    marker = json.loads((directory / "started.json").read_bytes())
                    group = Path("/proc", str(marker["pid"]), "cgroup").read_text()
                    self.assertIn("ccq-" + task["token"] + ".scope", group)
            finally:
                if proc.poll() is None:
                    proc.kill()
                proc.wait(timeout=5)
                for marker in spool.glob("*/count"):
                    (marker.parent / "continue").touch()
            subprocess.run([*cmd, "--until-idle"], check=True, timeout=18)
            self.assertEqual((directory / "count").read_text(), "launch\n")
            self.assertEqual(ccq("show", "1")["status"], "SUCCEEDED")
            self.assertTrue(ccq("verify", "1")["verified"])
            self.assertEqual(ccq("nodes")[0]["active"], 0)

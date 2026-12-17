import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
import unittest
from unittest.mock import patch

from cloudcluster import runner


class RunnerTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name)
        self.job = dict(
            token="abcd" * 8, id=33, index=3, array_id=31, array_count=4, array_step=1,
            array_min=1, array_max=4, attempt=2, project="demo", name="echo",
            script="exit 0", cpus=2, memory_mb=64, gpu_ids=["1", "3"],
            scratch_mb=32, timeout=10, env={"MESSAGE": "hello world"}, outputs=[],
        )

    def write(self):
        (self.base / "request.json").write_text(json.dumps(self.job), encoding="utf-8")

    def read(self, name="receipt.json"):
        return json.loads((self.base / name).read_bytes())

    def execute(self, script, outputs=()):
        self.job.update(script=script, outputs=outputs)
        self.write()
        self.assertTrue(runner.run(self.base))
        receipt = self.read()
        for key in ("token", "id", "attempt"):
            self.assertEqual(receipt[key], self.job[key])
        self.assertLessEqual(receipt["started"], receipt["finished"])
        for filename, info in receipt["files"].items():
            data = (self.base / filename).read_bytes()
            self.assertEqual(info, dict(size=len(data), sha256=hashlib.sha256(data).hexdigest()))
        return receipt

    def test_uncertain_start_is_never_replayed(self):
        self.write()
        runner._publish(self.base / "started.json", {"pid": 42})
        self.assertFalse(runner.run(self.base))
        self.assertEqual(self.read("started.json"), {"pid": 42})
        self.assertFalse((self.base / "receipt.json").exists())
        self.assertFalse((self.base / "work").exists())

    def test_precancel(self):
        (self.base / "cancel").touch()
        receipt = self.execute("touch bad")
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("CANCELLED", 130))
        self.assertFalse((self.base / "work/bad").exists())

    def test_start_error_has_failure_receipt(self):
        with patch.object(runner, "_bash", return_value=self.base / "nonexistent"):
            receipt = self.execute("exit 0")
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("FAILED", 125))
        self.assertEqual(set(receipt["files"]), {"stdout.log", "stderr.log"})

    def test_invalid_paths_rejected(self):
        for name in ("../x", "a/./b", "a//b", "/x", "C:/a", "a\\b"):
            with self.subTest(name=name), self.assertRaisesRegex(ValueError, "invalid"):
                runner._describe(self.base, "work/" + name)

    @unittest.skipUnless(runner._bash().is_file(), "Bash unavailable")
    def test_success_and_duplicate_invocation(self):
        script = (
            "set -eu\r\n"
            'echo "$SLURM_JOB_ID $SLURM_ARRAY_JOB_ID $SLURM_ARRAY_TASK_ID $SLURM_ARRAY_TASK_COUNT"\r\n'
            'echo "$SLURM_CPUS_PER_TASK $CUDA_VISIBLE_DEVICES $CCQ_ATTEMPT $CCQ_SCRATCH_MB" >&2\r\n'
            'mkdir out\r\n'
            'echo "$MESSAGE ${SSH_AUTH_SOCK-unset} ${CLOUD_TOKEN-unset}" > "out/result file"\r\n'
        )
        with patch.dict(os.environ, SSH_AUTH_SOCK="not-forwarded", CLOUD_TOKEN="not-forwarded"):
            receipt = self.execute(script, ["out/result file"])
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("SUCCEEDED", 0))
        self.assertEqual(set(receipt["files"]), {"stdout.log", "stderr.log", "work/out/result file"})
        self.assertEqual((self.base / "stdout.log").read_text(), "33 31 3 4\n")
        self.assertEqual((self.base / "stderr.log").read_text(), "2 1,3 2 32\n")
        self.assertEqual((self.base / "work/out/result file").read_text(), "hello world unset unset\n")
        self.assertEqual(self.read("started.json")["pid"], os.getpid())
        if sys.platform == "linux":
            self.assertTrue(self.read("started.json")["boot_id"])
            self.assertIsInstance(self.read("started.json")["start_ticks"], int)
            for path in ("started.json", "receipt.json", "work", "stdout.log", "work/out/result file"):
                self.assertEqual((self.base / path).stat().st_mode & 0o077, 0)
        self.assertFalse(runner.run(self.base))
        self.assertEqual(self.read(), receipt)

    @unittest.skipUnless(runner._bash().is_file(), "Bash unavailable")
    def test_nonzero_does_not_collect_partial_output(self):
        receipt = self.execute("echo partial > result; exit 19", ["result"])
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("FAILED", 19))
        self.assertEqual(set(receipt["files"]), {"stdout.log", "stderr.log"})

    @unittest.skipUnless(runner._bash().is_file(), "Bash unavailable")
    def test_missing_required_output(self):
        receipt = self.execute("echo ok > a", ["a", "b"])
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("FAILED", 125))
        self.assertIn("work/b", receipt["message"])
        self.assertEqual(set(receipt["files"]), {"stdout.log", "stderr.log"})

    @unittest.skipUnless(os.name == "posix", "POSIX symlinks")
    def test_symlinked_parent_is_rejected(self):
        receipt = self.execute("ln -s .. nested", ["nested/request.json"])
        self.assertEqual(receipt["status"], "FAILED")
        self.assertIn("symlink", receipt["message"])

    @unittest.skipUnless(runner._bash().is_file(), "Bash unavailable")
    def test_timeout(self):
        self.job["timeout"] = 1
        # Windows test shells cannot manage POSIX process groups.
        receipt = self.execute("while :; do :; done" if os.name == "nt" else "sleep 10")
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("TIMEOUT", 124))

    @unittest.skipUnless(sys.platform == "linux", "Linux process groups")
    def test_cancellation_kills_descendants_and_loses_no_logs(self):
        self.job["script"] = "trap '' TERM; sleep 60 & echo $! > child; echo ready; wait"
        self.write()
        cmd = [sys.executable, "-B", "-m", "cloudcluster.runner", str(self.base)]
        with subprocess.Popen(cmd) as proc:
            try:
                limit = time.monotonic() + 5
                log = self.base / "stdout.log"
                while not (log.exists() and log.read_text().strip() == "ready"):
                    if time.monotonic() >= limit:
                        self.fail("runner did not reach its ready marker")
                    time.sleep(0.05)
                child = int((self.base / "work/child").read_text())
                subprocess.run(cmd, check=True, timeout=5)
                self.assertFalse((self.base / "receipt.json").exists())
            finally:
                (self.base / "cancel").touch()
                proc.wait(timeout=8)
        self.assertEqual(proc.returncode, 0)
        self.assertEqual(self.read()["status"], "CANCELLED")
        self.assertEqual(log.read_text(), "ready\n")
        try:
            state = Path(f"/proc/{child}/stat").read_text().rsplit(")", 1)[1].split()[0]
        except FileNotFoundError:
            pass
        else:
            self.assertEqual(state, "Z")

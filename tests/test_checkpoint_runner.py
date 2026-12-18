"""Checkpoints use disposable files and short synthetic Bash jobs only."""
import hashlib
import json
import os
from pathlib import Path
import stat
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from cloudcluster import runner


EXAMPLE = Path(__file__).resolve().parents[1] / "examples/checkpoint.sh"
LOGS = {"stdout.log", "stderr.log"}


class CheckpointFiles(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.base = Path(tmp.name).resolve()
        self.work = self.base / "work"
        self.work.mkdir()
        self.job = dict(checkpoint="state.bin", checkpoint_grace=1)

    def test_paths_and_opt_in(self):
        self.assertEqual(runner._checkpoint_env({}, self.work), {})
        self.assertEqual(runner._checkpoint_env(self.job, self.work),
                         dict(CCQ_CHECKPOINT=str(self.work / "state.bin"), CCQ_RESUME=""))
        resume = self.base / "resume.bin"
        request = self.job | {"resume": True}
        with self.assertRaises(FileNotFoundError):
            runner._checkpoint_env(request, self.work)
        resume.touch()
        with self.assertRaises(ValueError):
            runner._checkpoint_env(request, self.work)
        resume.write_bytes(b"snapshot")
        self.assertEqual(runner._checkpoint_env(request, self.work)["CCQ_RESUME"], str(resume))
        for bad in ("../x", ".", "..", "folder/file", "folder\\file", "/state", "C:drive"):
            with self.subTest(name=bad), self.assertRaises(ValueError):
                runner._checkpoint_env(self.job | {"checkpoint": bad}, self.work)
        for bad in (0, -1, True, 0.5):
            with self.assertRaises(ValueError):
                runner._checkpoint_env(self.job | {"checkpoint_grace": bad}, self.work)

    def test_size_limit_without_allocating_large_files(self):
        for size in (1024**3, 1024**3 + 1):
            info = SimpleNamespace(st_mode=stat.S_IFREG, st_size=size)
            with patch.object(Path, "lstat", return_value=info):
                if size == 1024**3:
                    self.assertIs(runner._checkpoint_file(self.work / "state.bin"), info)
                else:
                    with self.assertRaises(ValueError):
                        runner._checkpoint_file(self.work / "state.bin")

    def test_handler_readiness_one_signal_and_advisory_grace(self):
        # Model Linux signal masks without sending any real signals.
        with (patch.object(sys, "platform", "linux"), patch.object(runner.signal, "SIGUSR1", 10, create=True),
              patch.object(os, "kill") as kill, patch.object(Path, "read_text") as status,
              patch("time.monotonic", return_value=1) as clock):
            preemption = runner._Preemption(self.base, self.job)
            (self.base / "preempt").touch()
            status.return_value = "SigCgt:\t0000000000000000\n"
            preemption.poll(12345)
            kill.assert_not_called()
            status.return_value = "SigCgt:\t0000000000000200\n"
            preemption.poll(12345)
            clock.return_value = 3
            preemption.poll(12345)
            preemption.poll(12345)
            kill.assert_called_once_with(12345, 10)
            self.assertTrue((self.base / "preempt-overdue.json").is_file())
            target = self.work / "state.bin"
            target.write_bytes(b"fresh")
            preemption.verify()
            os.utime(target, (1, 1))
            with self.assertRaises(ValueError):
                preemption.verify()


@unittest.skipUnless(sys.platform == "linux" and runner._bash().is_file(), "Linux Bash required")
class CooperativeCheckpoint(unittest.TestCase):
    def execute(self, script, *, callback=None, resume=None, **kwargs):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        base = Path(tmp.name).resolve()
        job = dict(token="ab" * 24, id=1, array_id=1, index=0, attempt=2 if resume else 1,
                   name="checkpoint", project="demo", script=script, cpus=1, memory_mb=128,
                   gpu_ids=[], scratch_mb=1, timeout=7, checkpoint="state.bin", checkpoint_grace=1,
                   outputs=["result.txt"], env={"DEMO_DELAY": "0.01"}, resume=resume is not None) | kwargs
        (base / "request.json").write_text(json.dumps(job))
        if resume is not None:
            (base / "resume.bin").write_bytes(resume)

        def check():
            if callback:
                callback(base)
            return False

        self.assertTrue(runner.run(base, check))
        return base, json.loads((base / "receipt.json").read_bytes())

    @staticmethod
    def request(base):
        if not (base / "preempt").exists():
            (base / "preempt").touch()

    def test_example_checkpoints_and_resumes_in_new_attempt(self):
        script = EXAMPLE.read_text()
        base, first = self.execute(script, callback=self.request)
        self.assertEqual((first["status"], first["exit_code"]), ("PREEMPTED", 85))
        self.assertEqual(set(first["files"]), LOGS | {"work/state.bin"})
        contents = (base / "work/state.bin").read_bytes()
        self.assertEqual(first["files"]["work/state.bin"],
                         dict(size=len(contents), sha256=hashlib.sha256(contents).hexdigest()))
        self.assertEqual(list((base / "work").iterdir()), [base / "work/state.bin"])
        resumed, second = self.execute(script, resume=contents)
        self.assertEqual(second["status"], "SUCCEEDED")
        self.assertEqual(set(second["files"]), LOGS | {"work/result.txt"})
        self.assertIn(f"Starting with {int(contents)} completed steps", (resumed / "stdout.log").read_text())
        self.assertEqual((resumed / "work/result.txt").read_text(), "Completed 60 steps\n")

    def test_marker_or_exit_code_alone_never_preempts(self):
        _, normal = self.execute("trap 'exit 85' USR1; sleep .25; echo ok >result.txt",
                                 checkpoint="", callback=self.request)
        self.assertEqual(normal["status"], "SUCCEEDED")
        _, no_handler = self.execute("sleep .25; echo ok >result.txt", callback=self.request)
        self.assertEqual(no_handler["status"], "SUCCEEDED")
        _, unsolicited = self.execute('echo state > "$CCQ_CHECKPOINT"; exit 85')
        self.assertEqual((unsolicited["status"], unsolicited["exit_code"]), ("FAILED", 85))
        self.assertEqual(set(unsolicited["files"]), LOGS)

    def test_bad_payloads_never_become_checkpoints(self):
        for setup, handler in (
            ("echo old > state.bin", "exit 85"),
            (":", "exit 85"),
            (":", "touch state.bin; exit 85"),
            (":", "ln -s ../request.json state.bin; exit 85"),
            (":", "mkfifo state.bin; exit 85"),
            (":", "ln ../request.json state.bin; exit 85"),
            (":", "echo old > state.bin; touch -d @1 state.bin; exit 85"),
        ):
            with self.subTest(setup=setup, handler=handler):
                script = f"{setup}\ntrap '{handler}' USR1\nwhile :; do sleep .05; done"
                _, result = self.execute(script, callback=self.request)
                self.assertEqual(result["status"], "FAILED")
                self.assertEqual(set(result["files"]), LOGS)

    def test_late_checkpoint_is_preserved_and_cancellation_still_works(self):
        script = ("trap 'echo signal > ../seen; sleep 1.3; echo done > state.bin; exit 85' USR1\n"
                  "while :; do sleep .05; done")
        base, result = self.execute(script, callback=self.request)
        self.assertEqual(result["status"], "PREEMPTED")
        self.assertTrue((base / "preempt-overdue.json").exists())

        def cancel(base):
            self.request(base)
            if (base / "seen").exists():
                (base / "cancel").touch()

        _, stopped = self.execute(script, callback=cancel)
        self.assertEqual(stopped["status"], "CANCELLED")
        self.assertEqual(set(stopped["files"]), LOGS)
        _, timed = self.execute(script, callback=self.request, timeout=1)
        self.assertEqual(timed["status"], "TIMEOUT")

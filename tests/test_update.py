import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster.runner import _bash
from cloudcluster.update import execute


class UpdateHook(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.hook = self.root / "mock update.exe"
        self.hook.touch(mode=0o700)
        self.logdir = self.root / "private" / "maintenance"
        self.log = self.logdir / "update-12.log"

    def test_execution_uses_only_configured_executable_and_claims_first(self):
        def fake_run(argv, **kwargs):
            self.assertEqual(argv, [str(self.hook)])
            self.assertFalse(kwargs["shell"])
            self.assertTrue(kwargs["close_fds"])
            self.assertEqual(kwargs["stdin"], subprocess.DEVNULL)
            self.assertEqual(kwargs["stderr"], subprocess.STDOUT)
            env = kwargs["env"]
            self.assertLessEqual(set(env), {"PATH", "LANG", "SystemRoot",
                                            "CCQ_MAINTENANCE_TICKET", "CCQ_MAINTENANCE_ACTION"})
            self.assertEqual(env["CCQ_MAINTENANCE_TICKET"], "12")
            self.assertEqual(env["CCQ_MAINTENANCE_ACTION"], "update-reboot")
            self.assertEqual(json.loads(self.log.read_bytes())["event"], "claimed")
            self.assertTrue(sync.called)
            with self.assertRaises(FileExistsError):
                execute(self.hook, self.logdir, 12)
            kwargs["stdout"].write(b"fake hook output")
            return subprocess.CompletedProcess(argv, 9)

        with patch.dict(os.environ, SSH_AUTH_SOCK="ignored", GOOGLE_APPLICATION_CREDENTIALS="ignored"), \
                patch("os.fsync", wraps=os.fsync) as sync, \
                patch("cloudcluster.update.subprocess.run", side_effect=fake_run) as run:
            self.assertEqual(execute(self.hook, self.logdir, 12), 9)
            with self.assertRaises(FileExistsError):
                execute(self.hook, self.logdir, 12)
            run.assert_called_once()
        lines = self.log.read_bytes().splitlines()
        self.assertIn(b"fake hook output", lines)
        self.assertEqual(json.loads(lines[-1])["exit_code"], 9)
        if os.name == "posix":
            self.assertEqual(self.log.stat().st_mode & 0o077, 0)

    def test_bad_configuration_does_not_consume_ticket(self):
        with patch("cloudcluster.update.subprocess.run") as run:
            for hook in (self.root, self.root / "missing", Path("--flag"), Path(self.hook.name)):
                with self.assertRaises(ValueError):
                    execute(hook, self.logdir, 12)
            for ticket in (True, 0, -1, "12", 1.0, 2**63):
                with self.assertRaises(ValueError):
                    execute(self.hook, self.logdir, ticket)
            for action in (None, "", False, [], "upgrade", "../reboot"):
                with self.assertRaises(ValueError):
                    execute(self.hook, self.logdir, 12, action=action)
            run.assert_not_called()
        self.assertFalse(self.logdir.exists())

    def test_update_and_reboot_have_separate_claims(self):
        with patch("cloudcluster.update.subprocess.run") as run:
            run.return_value.returncode = 10
            self.assertEqual(execute(self.hook, self.logdir, 12, action="update"), 10)
            self.assertEqual(run.call_args.kwargs["env"]["CCQ_MAINTENANCE_ACTION"], "update")
            self.assertEqual([p.name for p in self.logdir.iterdir()], ["update-only-12.log"])
            run.assert_called_once()
            run.return_value.returncode = 0
            self.assertEqual(execute(self.hook, self.logdir, 12, action="reboot"), 0)
            self.assertEqual(run.call_args.kwargs["env"]["CCQ_MAINTENANCE_ACTION"], "reboot")
            for action, name in (("update", "update-only-12.log"), ("reboot", "reboot-12.log")):
                with self.assertRaises(FileExistsError):
                    execute(self.hook, self.logdir, 12, action=action)
                claim = json.loads((self.logdir / name).read_bytes().splitlines()[0])
                self.assertEqual(claim["action"], action)
            self.assertFalse(self.log.exists())
            self.assertEqual(run.call_count, 2)

    def test_failed_invocation_is_recorded_and_never_retried(self):
        with patch("cloudcluster.update.subprocess.run", side_effect=OSError("failed")) as run:
            with self.assertRaisesRegex(OSError, "failed"):
                execute(self.hook, self.logdir, 12)
            with self.assertRaises(FileExistsError):
                execute(self.hook, self.logdir, 12)
            run.assert_called_once()
        self.assertEqual(json.loads(self.log.read_bytes().splitlines()[-1])["event"], "invocation_failed")


@unittest.skipUnless(_bash().is_file(), "Bash required for the mock hook")
class DebianExample(unittest.TestCase):
    def simulate(self, *, reboot_required=False, **values):
        # Only a transformed copy runs. All five calls target a Bash function
        # with fake paths, and no system commands are on the test PATH.
        path = Path(__file__).resolve().parents[1] / "examples/debian-update-reboot.sh"
        body = path.read_text(encoding="utf8")
        self.assertEqual(body.count("sudo -n "), 5)
        body = body.replace("sudo -n ", "fake_sudo -n ").replace("/usr/bin/", "mock/")
        body = body.replace("/run/reboot-required", "./mock-reboot-required")
        fake = r"""
exec 3>&2
fake_sudo() {
    printf 'call %s\n' "$*" >&3
    if [[ $* == *" ${FAIL_STEP:-none}" ]]; then return "${FAIL_CODE:-9}"; fi
    if [[ $* == *" --audit" && ${AUDIT:-} ]]; then printf 'unfinished package\n'; fi
    return 0
}
"""
        env = dict(PATH="/no-commands", CCQ_MAINTENANCE_TICKET="12",
                   CCQ_MAINTENANCE_ACTION="update-reboot")
        if os.name == "nt":
            env["SystemRoot"] = os.environ["SystemRoot"]
        with tempfile.TemporaryDirectory() as root:
            if reboot_required:
                (Path(root) / "mock-reboot-required").touch()
            return subprocess.run([_bash(), "--noprofile", "--norc"], input=fake + body,
                                  cwd=root, text=True, capture_output=True, env=env | values, timeout=10)

    def test_explicit_ticket_required(self):
        for values in (dict(CCQ_MAINTENANCE_ACTION=""), dict(CCQ_MAINTENANCE_ACTION="other"),
                       dict(CCQ_MAINTENANCE_ACTION="reboot", CCQ_MAINTENANCE_TICKET="0")):
            result = self.simulate(**values)
            self.assertEqual(result.returncode, 64)
            self.assertNotIn("call ", result.stderr)

    def test_failure_never_requests_reboot(self):
        for step in ("update", "upgrade", "check", "--audit"):
            with self.subTest(step=step):
                result = self.simulate(FAIL_STEP=step)
                self.assertEqual(result.returncode, 9)
                self.assertNotIn("systemctl reboot", result.stderr)
        result = self.simulate(AUDIT="warning")
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("systemctl reboot", result.stderr)

    def test_successful_mock_sequence(self):
        result = self.simulate()
        self.assertEqual(result.returncode, 0, result.stderr)
        calls = result.stderr.splitlines()
        self.assertEqual([call.split()[-1] for call in calls],
                         ["update", "upgrade", "check", "--audit", "reboot"])
        self.assertIn("--no-remove", calls[1])
        self.assertIn("DEBIAN_FRONTEND=noninteractive", calls[1])

    def test_update_only_reports_if_a_reboot_is_required(self):
        for required in (False, True):
            result = self.simulate(CCQ_MAINTENANCE_ACTION="update", reboot_required=required)
            self.assertEqual(result.returncode, 10 if required else 0, result.stderr)
            self.assertEqual([call.split()[-1] for call in result.stderr.splitlines()],
                             ["update", "upgrade", "check", "--audit"])

    def test_update_failure_cannot_request_reboot(self):
        for step in ("update", "upgrade", "check", "--audit"):
            with self.subTest(step=step):
                result = self.simulate(CCQ_MAINTENANCE_ACTION="update", reboot_required=True,
                                       FAIL_STEP=step, FAIL_CODE="10")
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertNotIn("systemctl reboot", result.stderr)

    def test_reboot_only_skips_package_operations(self):
        for step, expected in (("none", 0), ("reboot", 9)):
            result = self.simulate(CCQ_MAINTENANCE_ACTION="reboot", FAIL_STEP=step)
            self.assertEqual(result.returncode, expected, result.stderr)
            self.assertEqual(result.stderr.splitlines(), ["call -n mock/systemctl reboot"])

"""Simulate the health example with Bash functions and no host utilities."""
import os
from pathlib import Path
import subprocess
import unittest

from cloudcluster.runner import _bash


EXAMPLES = Path(__file__).resolve().parents[1] / "examples"


@unittest.skipUnless(_bash().is_file(), "Bash required for the simulated example")
class HealthExample(unittest.TestCase):
    def simulate(self, **changes):
        # Transform every external call and file test before feeding text to Bash.
        body = (EXAMPLES / "ccq-health.sh").read_text(encoding="utf-8")
        replacements = {
            "expected_mount=''": 'expected_mount=${MOUNT:-}',
            "site_check=/usr/local/libexec/ccq-site-health": "site_check=mock",
            "[[ -e /run/reboot-required || -L /run/reboot-required ]]": '[[ ${REBOOT:-} ]]',
            "/usr/bin/dpkg --audit": "mock_audit --audit",
            "/usr/bin/mountpoint": "mock_mountpoint",
            "[[ ! -f $site_check || ! -x $site_check || -L $site_check ]]": '[[ ${MISSING:-} ]]',
            'exec "$site_check"': "mock_site",
        }
        for before, after in replacements.items():
            self.assertEqual(body.count(before), 1)
            body = body.replace(before, after)
        self.assertNotIn("/usr/", body)
        self.assertNotIn("/run/", body)
        fake = r"""
mock_audit() {
    [[ $* == --audit ]] || return 90
    printf '%s' "${AUDIT_TEXT:-}"
    return "${AUDIT_STATUS:-0}"
}
mock_mountpoint() {
    [[ $# == 3 && $1 == -q && $2 == -- && $3 == "$MOUNT" ]] || return 91
    printf 'mount\n'
    return "${MOUNT_STATUS:-0}"
}
mock_site() {
    printf 'site\n'
    return "${SITE_STATUS:-0}"
}
"""
        env = dict(PATH="/no-commands", CCQ_MAINTENANCE_TICKET="12", CCQ_MAINTENANCE_ACTION="health")
        if os.name == "nt":
            env["SystemRoot"] = os.environ["SystemRoot"]
        return subprocess.run([_bash(), "--noprofile", "--norc"], input=fake + body,
                              capture_output=True, text=True, env=env | changes, timeout=10)

    def test_rejects_other_actions_and_invalid_tickets(self):
        for opts in (dict(CCQ_MAINTENANCE_TICKET="0"), dict(CCQ_MAINTENANCE_TICKET=""),
                     dict(CCQ_MAINTENANCE_ACTION="reboot")):
            with self.subTest(opts=opts):
                result = self.simulate(**opts)
                self.assertEqual(result.returncode, 64)
                self.assertFalse(result.stdout)

    def test_reboot_audit_mount_and_missing_site_block_recovery(self):
        for opts in (dict(REBOOT="1"), dict(AUDIT_STATUS="2"), dict(AUDIT_TEXT="unfinished transaction"),
                     dict(MOUNT="relative"), dict(MOUNT="/mnt/data", MOUNT_STATUS="1"), dict(MISSING="1")):
            with self.subTest(opts=opts):
                result = self.simulate(**opts)
                self.assertEqual(result.returncode, 1, result.stderr)
                self.assertNotIn("site", result.stdout)

    def test_requires_site_success_with_or_without_mount(self):
        self.assertEqual(self.simulate(SITE_STATUS="9").returncode, 9)
        for mount in ("", "/mnt/worker data"):
            result = self.simulate(MOUNT=mount)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.splitlines(), ["mount", "site"] if mount else ["site"])

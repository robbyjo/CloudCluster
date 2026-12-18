"""Installation staging must never activate a worker or open its queue."""
from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import __version__
from tools import install, remote


class Staging(unittest.TestCase):
    def test_remote_never_substitutes_an_active_install(self):
        with patch.object(remote, "connection", return_value=["test-client"]), \
             patch.object(remote.subprocess, "run") as call:
            remote.remote({}, ["install", "--stage-only"])
            argv = call.call_args.args[0]
            self.assertTrue(argv[-1].endswith(" --stage-only"))
            files = json.loads(call.call_args.kwargs["input"])
            for kind in ("gcp", "aws", "azure", "oci"):
                self.assertIn(f"examples/{kind}-capacity.json", files)
                self.assertIn(f"examples/{kind}-worker.sh", files)
            call.reset_mock()
            with self.assertRaises(ValueError):
                remote.remote({}, ["install", "--stage-only", "--test-first"])
            call.assert_not_called()

    @unittest.skipUnless(sys.platform == "linux", "Linux worker installation")
    def test_stage_twice_preserves_current_link_spool_and_services(self):
        home = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        entry = home / ".local/bin/ccq"
        spool = home / ".local/state/cloudcluster/queue.db"
        service = home / ".config/systemd/user/cloudcluster-worker.service"
        files = remote.bundle()

        def stage():
            with redirect_stdout(io.StringIO()) as result:
                install.install(files, home, stage_only=True)
            return json.loads(result.getvalue())

        first = stage()
        self.assertTrue(first["staged"])
        self.assertFalse(first["activated"])
        self.assertEqual(first["version"], __version__)
        self.assertFalse(any(p.exists() for p in (entry.parent, spool.parent, service.parent)))
        for path in (entry, spool, service):
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text("existing")
        self.assertEqual(first, stage())
        for path in (entry, spool, service):
            self.assertEqual(path.read_text(), "existing")
        (Path(first["release"]) / "cloudcluster/__init__.py").write_text("changed")
        with self.assertRaisesRegex(ValueError, "integrity"):
            stage()
        self.assertEqual(entry.read_text(), "existing")

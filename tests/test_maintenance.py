"""No real host updates. All boot evidence, hooks and jobs are disposable fixtures."""
from contextlib import closing
import hashlib
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import maintenance as m, transfer, worker
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit

LOCAL = "10000000-0000-0000-0000-000000000001"
REMOTE = "20000000-0000-0000-0000-000000000002"
RESTARTED = "30000000-0000-0000-0000-000000000003"
IDENTITY = "a" * 32
CONFIG = dict(slots=2, cpus=2, memory_mb=2048, scratch_mb=20, reserve_mb=0,
              projects=[], partitions=["default"], gpu_ids=[], gpu_type="")


def report(boot=REMOTE, pending=0, version="0.2.0", hook=True):
    return dict(boot=boot, pending=pending, hook=hook, version=version)


class Maintenance(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.q = Queue(self.root, create=True)
        self.addCleanup(self.q.close)
        self.q.register("node", CONFIG)
        self.q.set_hold("", "node")
        self.q.set_hold("")
        fake = patch.object(m, "boot_id", return_value=LOCAL)
        self.boot = fake.start()
        self.addCleanup(fake.stop)

    def cmd(self, *args):
        return run(arguments(["--state", str(self.root), "maintenance", *args]))

    def submit(self):
        with patch("sys.stdin", io.StringIO("echo done\n")):
            self.q.submit(parse_submit(["--scratch", "10M", "-"]))

    def poll(self, **kwargs):
        return self.q.poll("node", IDENTITY, 1000, report(**kwargs))

    def launch(self, boot=REMOTE):
        self.submit()
        job, = self.poll(boot=boot)["jobs"]
        self.assertTrue(self.q.begin("node", IDENTITY, job["token"]))
        return job["token"]

    def complete(self, token):
        files = {name: dict(size=0, sha256=hashlib.sha256(b"").hexdigest())
                 for name in ("stdout.log", "stderr.log")}
        receipt = dict(id=1, attempt=1, token=token, status="SUCCEEDED",
                       started=1, finished=2, exit_code=0, files=files)
        return transfer.accept(self.q, "node", IDENTITY, receipt, io.BytesIO())

    def test_coordinator_reboots_while_remote_job_is_running(self):
        token = self.launch()
        self.submit()
        window = self.cmd("start", "--coordinator", "--reason", "patch")
        self.assertEqual(window["remote_outstanding"], 1)
        self.assertTrue(window["ready_to_update"])
        with patch("time.sleep", side_effect=AssertionError("unexpected wait")):
            self.cmd("apply", "1", "--external")
        with self.assertRaises(ValueError):
            self.cmd("finish", "1", "--health-checked")
        self.boot.return_value = RESTARTED
        with closing(Queue(self.root)) as recovered:
            self.assertTrue(recovered.hold())
            self.assertEqual(recovered.remaining("node", CONFIG, 1000)[0]["scratch_mb"], 10)
            self.assertEqual(len(recovered.poll("node", IDENTITY, 1000, report())["jobs"]), 1)
        self.assertTrue(self.cmd("status", "1")["ready_to_finish"])
        self.cmd("finish", "1", "--health-checked")
        self.assertFalse(self.q.hold())
        self.assertFalse(self.complete(token)["duplicate"])
        self.assertTrue(self.complete(token)["duplicate"])
        self.assertEqual(len(self.poll()["jobs"]), 1)
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='SUCCEEDED'")[0], 1)

    def test_local_or_legacy_launch_blocks_coordinator(self):
        for boot in (LOCAL, None):
            token = self.launch(boot)
            ticket = m.start(self.q, "", "kernel")["id"]
            with self.assertRaisesRegex(ValueError, "unclassified"):
                m.arm(self.q, ticket, external=True)
            self.q.unknown("node", IDENTITY, token)
            self.assertFalse(self.cmd("status", str(ticket))["ready_to_update"])
            self.q.resolve_lost(self.q.one("SELECT id FROM jobs WHERE token=?", token)[0],
                                token, "fixture never started")
            m.close(self.q, ticket, abort_reason="test", checked=True)
            self.assertTrue(self.q.hold())
            self.q.set_hold("")

    def test_worker_waits_for_acceptance_and_local_ack_before_hook(self):
        token = self.launch()
        self.cmd("start", "--node", "node", "--reason", "patch", "--target-version", "next")
        self.assertEqual(self.cmd("apply", "1", "--execute")["phase"], "ARMED")
        self.assertIsNone(self.poll()["update_ticket"])
        self.assertFalse(m.claim(self.q, "node", IDENTITY, 1, REMOTE))
        self.complete(token)
        self.assertFalse(m.claim(self.q, "node", IDENTITY, 1, REMOTE))
        self.assertIsNone(self.poll(pending=1)["update_ticket"])
        self.assertEqual(self.poll()["update_ticket"], 1)
        with self.assertRaises(ValueError):
            m.claim(self.q, "node", "wrong", 1, REMOTE)
        self.assertFalse(m.claim(self.q, "node", IDENTITY, 1, LOCAL))
        self.assertTrue(m.claim(self.q, "node", IDENTITY, 1, REMOTE))
        self.assertFalse(m.claim(self.q, "node", IDENTITY, 1, REMOTE))
        m.result(self.q, "node", IDENTITY, 1, 0)
        self.poll(boot=RESTARTED)
        self.assertIn("CloudCluster version mismatch", self.cmd("status", "1")["blockers"])
        self.poll(boot=RESTARTED, version="next")
        self.q.sql("UPDATE worker_reports SET seen=0")
        self.assertFalse(self.cmd("status", "1")["ready_to_finish"])
        self.poll(boot=RESTARTED, version="next")
        self.cmd("finish", "1", "--health-checked")
        self.assertFalse(self.poll(boot=RESTARTED)["hold"])

    def test_parked_grant_and_independent_holds_survive(self):
        self.submit()
        job, = self.poll()["jobs"]
        self.q.set_hold("other project", "node")
        self.cmd("start", "--node", "node", "--reason", "repair")
        self.assertEqual(self.cmd("status", "1")["parked"], 1)
        self.assertFalse(self.q.begin("node", IDENTITY, job["token"]))
        with self.assertRaises(ValueError):
            self.q.set_hold("", "node")
        self.cmd("apply", "1", "--external")
        self.q.set_hold("unrelated global pause")
        self.poll(boot=RESTARTED)
        response = self.cmd("finish", "1", "--health-checked")
        self.assertEqual(response["restored_hold"], "other project")
        self.assertEqual(self.q.hold(), "unrelated global pause")
        self.assertFalse(self.q.begin("node", IDENTITY, job["token"]))
        self.q.set_hold("")
        self.q.set_hold("", "node")
        self.assertTrue(self.q.begin("node", IDENTITY, job["token"]))

    def test_failed_coordinator_hook_does_not_release_hold_or_repeat(self):
        self.cmd("start", "--coordinator", "--reason", "patch")
        hook = self.root / "fixture.exe"
        with self.assertRaises(ValueError):
            self.cmd("apply", "1", "--execute", "--hook", str(hook))
        self.assertEqual(self.cmd("status", "1")["phase"], "DRAINING")
        hook.touch(mode=0o700)
        with patch("cloudcluster.update.execute", return_value=9) as execute:
            for _ in range(2):
                with self.assertRaises(ValueError):
                    self.cmd("apply", "1", "--execute", "--hook", str(hook))
            execute.assert_called_once()
        self.assertEqual(self.cmd("status", "1")["phase"], "FAILED")
        self.boot.return_value = RESTARTED
        with self.assertRaises(ValueError):
            self.cmd("finish", "1", "--health-checked")
        self.q.set_hold("another operator hold")
        self.cmd("abort", "1", "--reason", "checked log", "--confirm-stopped")
        self.assertEqual(self.q.hold(), "another operator hold")

    def test_reject_missing_or_shared_boot_and_duplicate_ticket(self):
        with self.assertRaises(ValueError):
            m.start(self.q, "node", "no heartbeat")
        self.poll(boot=LOCAL.replace("-", ""))
        with self.assertRaises(ValueError):
            m.start(self.q, "node", "local worker")
        self.poll(hook=False)
        m.start(self.q, "node", "node patch")
        with self.assertRaises(ValueError):
            m.start(self.q, "node", "duplicate")
        with self.assertRaises(ValueError):
            self.q.register("node", CONFIG | {"slots": 1})
        with self.assertRaises(ValueError):
            m.arm(self.q, 1)
        self.assertEqual(self.cmd("status", "1")["phase"], "DRAINING")
        self.assertEqual(len(self.cmd("status")), 1)

    def test_unaffected_worker_keeps_receiving_work(self):
        self.poll()
        m.start(self.q, "node", "rolling")
        self.q.register("next", CONFIG)
        self.q.set_hold("", "next")
        self.submit()
        self.assertFalse(self.poll()["jobs"])
        self.assertEqual(len(self.q.poll("next", "f"*32, 1000, report(RESTARTED))["jobs"]), 1)

    def test_second_name_cannot_start_work_after_maintenance_grant(self):
        self.poll()
        self.q.register("alias", CONFIG)
        self.q.set_hold("", "alias")
        self.submit()
        job, = self.q.poll("alias", "f"*32, 1000, report(RESTARTED))["jobs"]
        m.start(self.q, "node", "patch")
        m.arm(self.q, 1, external=True)
        self.submit()
        other = self.q.poll("alias", "f"*32, 1000, report(REMOTE))
        self.assertEqual(other["hold"], "Maintenance #1")
        self.assertEqual(len(other["jobs"]), 1)
        self.assertNotIn("request", other["jobs"][0])
        self.assertFalse(self.q.begin("alias", "f"*32, job["token"]))
        self.assertIn("Multiple registrations share this worker host", self.cmd("status", "1")["blockers"])

    def test_coordinator_needs_local_workers_back_but_remote_contact_can_wait(self):
        self.poll(boot=LOCAL)
        self.q.register("remote", CONFIG)
        self.q.poll("remote", "f"*32, 1000, report())
        m.start(self.q, "", "patch")
        m.arm(self.q, 1, external=True)
        self.boot.return_value = RESTARTED
        with self.assertRaisesRegex(ValueError, "local worker"):
            self.cmd("finish", "1", "--health-checked", "--confirm-update")
        self.poll(boot=RESTARTED)
        self.q.sql("UPDATE worker_reports SET seen=0")
        self.assertFalse(self.cmd("status", "1")["ready_to_finish"])
        self.poll(boot=RESTARTED)
        self.cmd("finish", "1", "--health-checked")

    def test_prior_local_launch_cannot_be_mistaken_for_remote_after_unplanned_restart(self):
        self.launch(boot=LOCAL)
        self.boot.return_value = RESTARTED
        self.assertEqual(m.start(self.q, "", "patch")["blocking_tasks"], 1)
        with self.assertRaises(ValueError):
            m.arm(self.q, 1, external=True)

    def test_missing_coordinator_boot_proof_at_launch_blocks_reboot(self):
        self.boot.return_value = None
        self.launch(boot=REMOTE)
        self.boot.return_value = LOCAL
        self.assertEqual(m.start(self.q, "", "patch")["blocking_tasks"], 1)

    def test_pending_local_ack_blocks_coordinator_despite_no_running_tasks(self):
        self.complete(self.launch(boot=LOCAL))
        snapshot = m.start(self.q, "", "patch")
        self.assertEqual(snapshot["pending_returns"], 1)
        self.assertEqual(snapshot["blocking_tasks"], 0)
        self.assertFalse(snapshot["ready_to_update"])
        self.poll(boot=LOCAL)
        self.assertTrue(self.cmd("status", "1")["ready_to_update"])

    def test_worker_receives_exactly_one_local_hook_grant_over_rpc(self):
        hook = self.root / "never-executed.exe"
        hook.touch(mode=0o700)
        server = [sys.executable, "-B", "-c",
                  "from cloudcluster import maintenance, cli\n"
                  f"maintenance.boot_id = lambda: {LOCAL!r}\n"
                  "raise SystemExit(cli.main())", "--state", str(self.root), "_rpc"]
        with closing(worker.Worker(self.root / "spool", "node", server,
                                   maintenance_hook=hook)) as w:
            # Simulate a separate worker VM. The subprocess coordinator sees
            # its own boot, independent of the value reported by this worker.
            self.boot.return_value = REMOTE
            w.step()
            self.boot.return_value = LOCAL
            m.start(self.q, "node", "upgrade")
            m.arm(self.q, 1)
            self.boot.return_value = REMOTE
            with patch("cloudcluster.update.execute", return_value=0) as execute:
                w.step()
                w.step()
                execute.assert_called_once_with(hook, w.spool / "maintenance", 1)
            self.boot.return_value = RESTARTED
            w.step()
            self.boot.return_value = LOCAL
            self.assertTrue(self.cmd("status", "1")["ready_to_finish"])
            self.cmd("finish", "1", "--health-checked")

    def test_interrupted_hook_needs_new_boot_and_cannot_be_replayed(self):
        ticket = m.start(self.q, "", "update")["id"]
        m.arm(self.q, ticket, hook="/fixture")
        forged = dict(op="update_result", node="", identity=IDENTITY, ticket=ticket, code=0)
        with self.assertRaises(ValueError):
            transfer.serve(self.q, io.BytesIO((json.dumps(forged) + "\n").encode()), io.BytesIO())
        self.assertEqual(self.cmd("status", "1")["phase"], "EXECUTING")
        with self.assertRaises(ValueError):
            m.arm(self.q, ticket, hook="/fixture")
        self.assertFalse(self.cmd("status", "1")["ready_to_finish"])
        self.boot.return_value = RESTARTED
        self.assertFalse(self.cmd("status", "1")["ready_to_finish"])
        with self.assertRaisesRegex(ValueError, "confirm-update"):
            self.cmd("finish", "1", "--health-checked")
        self.cmd("finish", "1", "--health-checked", "--confirm-update")
        self.assertFalse(self.q.hold())

    def test_existing_queue_migrates_without_changing_jobs(self):
        self.submit()
        self.q.set_hold("preserved")
        self.q.db.executescript("DROP TABLE launch_hosts; DROP TABLE worker_reports; DROP TABLE maintenance;")
        with closing(Queue(self.root)) as updated:
            self.assertEqual(m.windows(updated), [])
            self.assertEqual(updated.hold(), "preserved")
            self.assertEqual(updated.one("SELECT status FROM jobs")[0], "PENDING")

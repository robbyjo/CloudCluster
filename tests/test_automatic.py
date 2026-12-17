"""Local scheduling and RPC tests with simulated boots, clocks, and commands."""
from contextlib import closing
import io
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster import automatic, maintenance, transfer, worker
from cloudcluster.cli import arguments, run
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit

LOCAL = "10000000-0000-0000-0000-000000000001"
REMOTE = "20000000-0000-0000-0000-000000000002"
RESTARTED = "30000000-0000-0000-0000-000000000003"
IDENTITY = "e" * 32
CONFIG = dict(slots=1, cpus=1, memory_mb=1024, scratch_mb=100, reserve_mb=0,
              projects=[], partitions=["default"], gpu_ids=[], gpu_type="")


class Automatic(unittest.TestCase):
    def setUp(self):
        folder = self.enterContext(tempfile.TemporaryDirectory())
        self.root = Path(folder).resolve()
        self.q = self.enterContext(closing(Queue(self.root, create=True)))
        self.q.set_hold("")
        self.node("one")
        self.clock = self.enterContext(patch("time.time", return_value=1_800_000_000))
        self.boot = self.enterContext(patch.object(maintenance, "boot_id", return_value=LOCAL))
        self.enterContext(patch("time.sleep", side_effect=AssertionError("unexpected wait")))
        self.hook, self.health = self.root / "fake-update", self.root / "fake-health"
        self.actions, self.codes = [], {}
        self.enterContext(patch("cloudcluster.update.check_hook", side_effect=Path))
        self.enterContext(patch("subprocess.run", side_effect=self.fake_command))

    def fake_command(self, argv, **kwargs):
        action = kwargs["env"]["CCQ_MAINTENANCE_ACTION"]
        self.assertIn(action, ("update", "reboot", "health"))
        self.assertEqual([str(self.health if action == "health" else self.hook)], argv)
        self.assertEqual(subprocess.DEVNULL, kwargs["stdin"])
        self.assertFalse(self.q.db.in_transaction)
        self.actions.append(action)
        return subprocess.CompletedProcess(argv, self.codes.get(action, 0))

    def node(self, name):
        self.q.register(name, CONFIG)
        self.q.set_hold("", name)

    def cmd(self, *args):
        return run(arguments(["--state", str(self.root), "maintenance", *args]))

    def tick(self):
        return self.cmd("tick", "--update-hook", str(self.hook), "--health-hook", str(self.health))

    def submit(self):
        with patch("sys.stdin", io.StringIO("echo simulated\n")):
            self.q.submit(parse_submit(["-"]))

    def poll(self, node="one", boot=REMOTE, pending=0, enabled=True):
        report = dict(boot=boot, version="test", hook=False, pending=pending, automatic=enabled)
        return self.q.poll(node, IDENTITY, 1000, report)

    def test_recurring_no_reboot_runs_health_once_per_period(self):
        self.cmd("schedule", "--coordinator", "--every-hours", "24")
        self.assertEqual("COMPLETE", self.tick()["result"]["phase"])
        entry, = self.cmd("plans")
        self.assertEqual(self.clock.return_value + 86400, entry["next_due"])
        self.assertFalse(self.q.hold())
        self.clock.return_value += 86399
        self.assertIsNone(self.tick()["result"])
        self.clock.return_value += 1
        self.assertEqual("COMPLETE", self.tick()["result"]["phase"])
        self.assertEqual(["update", "health"] * 2, self.actions)
        self.cmd("unschedule", "--coordinator")
        self.clock.return_value += 86400
        self.assertIsNone(self.tick()["result"])

    def test_coordinator_reboot_grant_survives_lost_reply_and_remote_work(self):
        self.submit()
        item, = self.poll()["jobs"]
        self.assertTrue(self.q.begin("one", IDENTITY, item["token"]))
        self.cmd("schedule", "--coordinator")
        self.codes["update"] = 10
        record = automatic.record

        def drop_reboot(q, target, identity, grant, code):
            if grant["action"] == "reboot":
                raise ConnectionError("shutdown before reply")
            return record(q, target, identity, grant, code)

        with patch.object(automatic, "record", side_effect=drop_reboot):
            with self.assertRaises(ConnectionError):
                self.tick()
        status, = self.cmd("status")
        self.assertEqual((1, "REBOOT_GRANTED"), (status["remote_outstanding"], status["phase"]))
        self.assertTrue(self.q.hold())
        self.boot.return_value = RESTARTED
        self.assertEqual("COMPLETE", self.tick()["result"]["phase"])
        self.assertEqual(["update", "reboot", "health"], self.actions)
        self.assertFalse(self.q.hold())
        self.assertEqual(item["token"], self.q.active("one")[0]["token"])
        self.assertIsNone(self.tick()["result"])

    def test_coordinator_waits_for_local_grant_and_postboot_heartbeat(self):
        self.submit()
        job, = self.poll(boot=LOCAL)["jobs"]
        self.assertTrue(self.q.begin("one", IDENTITY, job["token"]))
        self.cmd("schedule", "--coordinator")
        self.assertIsNone(self.tick()["result"])
        self.assertTrue(self.q.hold())
        self.assertFalse(self.actions)
        self.q.resolve_lost(job["id"], job["token"], "fixture never launched")
        self.codes["update"] = 10
        self.assertEqual("REBOOTING", self.tick()["result"]["phase"])
        self.assertIsNone(self.tick()["result"])
        self.boot.return_value = RESTARTED
        self.assertIsNone(self.tick()["result"])
        self.assertEqual(["update", "reboot"], self.actions)
        self.poll(boot=RESTARTED)
        self.assertEqual("COMPLETE", self.tick()["result"]["phase"])
        self.assertEqual(["update", "reboot", "health"], self.actions)

    def test_no_reboot_approval_does_not_carry_into_next_period(self):
        self.cmd("schedule", "--coordinator", "--no-reboot", "--every-hours", "1")
        self.codes["update"] = 10
        result = self.tick()["result"]
        self.assertEqual("NEEDS_REBOOT", result["phase"])
        ticket = str(result["id"])
        self.assertIsNone(self.tick()["result"])
        self.assertEqual(["update"], self.actions)
        self.cmd("allow-reboot", ticket)
        self.assertEqual("REBOOTING", self.tick()["result"]["phase"])
        with self.assertRaises(ValueError):
            self.cmd("allow-reboot", ticket)
        self.boot.return_value = RESTARTED
        self.assertEqual("COMPLETE", self.tick()["result"]["phase"])
        self.clock.return_value += 3600
        next_request = self.tick()["result"]
        self.assertEqual("NEEDS_REBOOT", next_request["phase"])
        self.assertNotEqual(result["id"], next_request["id"])
        self.assertIsNone(self.tick()["result"])
        self.assertEqual(["update", "reboot", "health", "update"], self.actions)

    def test_update_failure_stays_held_until_abort_and_explicit_resume(self):
        self.cmd("schedule", "--coordinator", "--every-hours", "1")
        self.codes["update"] = 9
        failed = self.tick()["result"]
        self.assertEqual("FAILED", failed["phase"])
        self.assertTrue(self.q.hold())
        self.clock.return_value += 7200
        self.assertIsNone(self.tick()["result"])
        self.assertEqual(["update"], self.actions)
        self.cmd("abort", str(failed["id"]), "--confirm-stopped", "--reason", "fixture reviewed")
        self.assertFalse(self.cmd("plans")[0]["enabled"])
        self.assertTrue(self.q.hold())

    def test_failed_health_never_reopens_admission(self):
        self.cmd("schedule", "--coordinator")
        self.codes["health"] = 3
        self.assertEqual("FAILED", self.tick()["result"]["phase"])
        self.assertTrue(self.q.hold())
        self.assertEqual(["update", "health"], self.actions)
        self.assertIsNone(self.tick()["result"])

    def test_inflight_fleet_change_defers_new_automatic_work(self):
        self.cmd("schedule", "--coordinator")
        self.cmd("schedule", "--node", "one")
        with patch.object(automatic.fleet, "pending", return_value=True):
            self.assertIsNone(self.tick()["result"])
            self.assertIsNone(self.poll()["automatic"])
        self.assertFalse(self.actions)
        self.assertFalse(self.cmd("status"))

    def test_stale_postboot_health_result_does_not_release_reservations(self):
        self.cmd("schedule", "--node", "one")
        grant = self.poll()["automatic"]
        automatic.record(self.q, "one", IDENTITY, grant, 10)
        reboot = self.poll()["automatic"]
        automatic.record(self.q, "one", IDENTITY, reboot, 0)
        self.assertIsNone(self.poll()["automatic"])
        check = self.poll(boot=RESTARTED)["automatic"]
        self.assertEqual("health", check["action"])
        self.clock.return_value += self.q.stale_seconds + 1
        stale = automatic.record(self.q, "one", IDENTITY, check, 0)
        self.assertTrue(stale["blockers"])
        self.assertTrue(self.q.one("SELECT hold FROM nodes WHERE name='one'")[0])
        retry = self.poll(boot=RESTARTED)["automatic"]
        self.assertEqual("COMPLETE", automatic.record(self.q, "one", IDENTITY, retry, 0)["phase"])

    def test_rolling_update_holds_idle_node_before_new_work(self):
        self.node("two")
        self.cmd("schedule", "--all-nodes")
        self.submit()
        first = self.poll()
        grant = first["automatic"]
        self.assertEqual("update", grant["action"])
        self.assertFalse(first["jobs"])
        self.assertTrue(first["hold"])
        second = self.poll("two", boot=RESTARTED)
        self.assertIsNone(second["automatic"])
        job, = second["jobs"]
        automatic.record(self.q, "one", IDENTITY, grant, 0)
        self.q.set_hold("manual hold during verification", "one")
        check = self.poll()["automatic"]
        self.assertEqual("health", check["action"])
        self.assertEqual("COMPLETE", automatic.record(self.q, "one", IDENTITY, check, 0)["phase"])
        self.assertEqual("manual hold during verification", self.poll()["hold"])
        self.assertTrue(self.q.begin("two", IDENTITY, job["token"]))
        self.assertIsNone(self.poll("two", boot=RESTARTED)["automatic"])
        self.q.resolve_lost(job["id"], job["token"], "fixture never launched")
        self.assertEqual("update", self.poll("two", boot=RESTARTED)["automatic"]["action"])

    def test_worker_opt_in_hold_and_pending_acknowledgments(self):
        self.cmd("schedule", "--node", "one")
        self.assertIsNone(self.poll(enabled=False)["automatic"])
        self.q.set_hold("paused")
        self.assertIsNone(self.poll()["automatic"])
        self.q.set_hold("")
        self.q.set_hold("repair", "one")
        self.assertIsNone(self.poll()["automatic"])
        self.q.set_hold("", "one")
        self.assertIsNone(self.poll(pending=1)["automatic"])
        self.assertIsNone(self.poll(boot=LOCAL)["automatic"])
        self.assertEqual("update", self.poll()["automatic"]["action"])

    def test_busy_worker_empties_without_receiving_another_batch(self):
        self.q.set_hold("resize", "one")
        self.q.register("one", CONFIG | dict(cpus=2, memory_mb=2048, slots=2))
        self.q.set_hold("", "one")
        self.submit()
        job, = self.poll()["jobs"]
        self.cmd("schedule", "--node", "one")
        self.submit()
        self.assertTrue(self.q.begin("one", IDENTITY, job["token"]))
        self.assertEqual([job["id"]], [x["id"] for x in self.poll()["jobs"]])
        self.q.resolve_lost(job["id"], job["token"], "fixture stopped")
        self.assertEqual("update", self.poll()["automatic"]["action"])

    def test_wrong_identity_phase_or_boot_cannot_advance_ticket(self):
        self.cmd("schedule", "--node", "one")
        grant = self.poll()["automatic"]
        for identity, action in [("other", grant), (IDENTITY, grant | {"boot": LOCAL}),
                                 (IDENTITY, grant | {"action": "health"})]:
            with self.assertRaises(ValueError):
                automatic.record(self.q, "one", identity, action, 0)
        self.assertEqual("UPDATING", self.cmd("status")[0]["phase"])
        self.assertIsNone(self.poll(boot=RESTARTED)["automatic"])
        self.assertTrue(self.cmd("status")[0]["blockers"])

    def test_scheduled_worker_rpc_replays_cached_update_after_disconnect(self):
        # Pass each worker frame through the real dispatcher in-memory. There
        # is no subprocess, SSH session, actual system hook or wall-clock wait.
        self.cmd("schedule", "--node", "one")
        self.boot.return_value = REMOTE
        with closing(worker.Worker(self.root / "spool", "one", [], update_hook=self.hook,
                                   health_hook=self.health)) as instance:
            dropped = False

            def rpc(op, **fields):
                nonlocal dropped
                if op == "automatic_result" and not dropped:
                    dropped = True
                    raise ConnectionError("before result reached coordinator")
                message = dict(op=op, node="one", identity=instance.channel.identity, **fields)
                source = io.BytesIO((json.dumps(message) + "\n").encode())
                sink = io.BytesIO()
                with patch.object(maintenance, "boot_id", return_value=LOCAL):
                    transfer.serve(self.q, source, sink)
                return json.loads(sink.getvalue())

            with patch.object(instance.channel, "call", side_effect=rpc):
                with self.assertRaises(ConnectionError):
                    instance.step()
                self.assertEqual("UPDATING", maintenance.active(self.q, "one")["phase"])
                instance.step()
                self.assertEqual("VERIFYING", maintenance.active(self.q, "one")["phase"])
                instance.step()
                self.assertIsNone(maintenance.active(self.q, "one"))
                self.assertEqual(["update", "health"], self.actions)
                self.assertFalse(automatic.plans(self.q)[0]["enabled"])

    def test_hook_receipt_rejects_substitution_and_wrong_boot(self):
        grant = dict(ticket=1, boot=LOCAL, action="update")
        logs = self.root / "maintenance"
        self.assertEqual(0, automatic.run_host_action(grant, self.hook, self.health, logs))
        with self.assertRaises(ValueError):
            automatic.run_host_action(grant | {"boot": REMOTE}, self.hook, self.health, logs)
        self.boot.return_value = REMOTE
        with self.assertRaises(ValueError):
            automatic.run_host_action(grant | {"boot": REMOTE}, self.hook, self.health, logs)
        self.assertEqual(["update"], self.actions)

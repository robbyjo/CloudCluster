"""Exercise acknowledgment loss over a disposable local subprocess channel."""
import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from cloudcluster.queue import Queue, digest, encode
from cloudcluster.spec import parse_submit
from cloudcluster.transfer import serve
from cloudcluster.worker import Worker, command


class Acknowledgments(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.q = Queue(self.root, create=True)
        self.addCleanup(self.q.close)
        self.q.register("node", dict(cpus=1, slots=1, memory_mb=1024, scratch_mb=0,
                                     reserve_mb=0, gpu_ids=[], gpu_type="",
                                     partitions=["default"], projects=[]))
        self.q.set_hold("", "node")
        self.q.set_hold("")
        self.open_worker()

    def open_worker(self):
        self.w = Worker(self.root / "spool", "node", command(self.root))
        self.addCleanup(self.w.close)

    def prepare(self, failed=False):
        with patch("sys.stdin", io.StringIO("echo fixture\n")):
            self.q.submit(parse_submit(["--retries", "1", "-"]))
        rpc = self.w.channel.call
        job, = rpc("poll", free_mb=1000)["jobs"]
        self.token = job["token"]
        self.folder = self.w.spool / self.token
        self.folder.mkdir()
        (self.folder / "request.json").write_text(encode(job["request"]))
        self.assertTrue(rpc("begin", token=self.token))
        self.receipt = dict(token=self.token, id=job["id"], attempt=job["attempt"], files={},
                            started=1, finished=2, status="FAILED" if failed else "SUCCEEDED",
                            exit_code=int(failed))
        for name, data in (("stdout.log", b"fixture\n"), ("stderr.log", b"")):
            (self.folder / name).write_bytes(data)
            self.receipt["files"][name] = dict(size=len(data), sha256=hashlib.sha256(data).hexdigest())
        (self.folder / "receipt.json").write_text(encode(self.receipt))

    def disconnect(self, committed=True):
        rpc = self.w.channel.call

        def drop(op, *args, **kwargs):
            if op != "return":
                return rpc(op, *args, **kwargs)
            self.assertEqual(self.w.pending_returns(), 1)
            if committed:
                self.assertTrue(rpc(op, *args, **kwargs)["accepted"])
            self.w.channel.close()
            raise ConnectionError("simulated disconnect")

        with patch.object(self.w.channel, "call", drop), self.assertRaisesRegex(ValueError, "disconnect"):
            self.w.step()
        self.assertFalse((self.folder / "ack.json").exists())
        self.assertEqual(self.w.pending_returns(), 1)
        self.w.close()
        self.open_worker()
        self.assertEqual(self.w.pending_returns(), 1)

    def confirmed(self, expected_ops):
        with patch.object(self.w.channel, "call", wraps=self.w.channel.call) as rpc:
            self.w.step()
            self.assertEqual([call.args[0] for call in rpc.call_args_list], expected_ops)
        ack = json.loads((self.folder / "ack.json").read_bytes())
        self.assertTrue(ack["accepted"])
        self.assertEqual(ack["token"], self.token)
        self.assertEqual(ack["receipt_sha256"], digest(self.receipt))
        self.assertEqual(self.w.pending_returns(), 0)
        self.assertEqual((self.folder / "stdout.log").read_bytes(), b"fixture\n")
        self.assertEqual(json.loads((self.folder / "receipt.json").read_bytes()), self.receipt)

    def test_commit_without_reply_recovers_without_upload(self):
        self.prepare()
        self.disconnect()
        self.q.set_hold("maintenance")
        self.confirmed(["poll", "ack"])
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='SUCCEEDED'")[0], 1)

    def test_recover_prior_attempt_during_retry(self):
        self.prepare(failed=True)
        self.disconnect()
        retry, = self.w.channel.call("poll", free_mb=1000)["jobs"]
        self.assertNotEqual(retry["token"], self.token)
        self.q.set_hold("maintenance")
        self.confirmed(["poll", "ack"])
        self.assertEqual(self.q.one("SELECT status FROM jobs")[0], "ASSIGNED")

    def test_uncommitted_transfer_retries_after_lookup(self):
        self.prepare()
        self.disconnect(committed=False)
        self.confirmed(["poll", "ack", "return"])

    def test_lost_attempt_retains_unacknowledged_evidence(self):
        self.prepare()
        self.disconnect(committed=False)
        self.q.resolve_lost(1, self.token, "fixture")
        with self.assertRaisesRegex(ValueError, "Reconcile"):
            self.w.step()
        self.assertEqual(self.w.pending_returns(), 1)
        self.assertFalse((self.folder / "ack.json").exists())

    def test_conflicting_receipts_and_foreign_identity_are_rejected(self):
        self.prepare()
        self.disconnect()
        foreign = encode(dict(op="ack", token=self.token, node="node", identity="foreign"))
        with self.assertRaises(ValueError):
            serve(self.q, io.BytesIO((foreign + "\n").encode()), io.BytesIO())
        changed = encode(self.receipt | {"finished": 3})
        path = self.folder / "receipt.json"
        path.write_text(changed)
        with self.assertRaisesRegex(ValueError, "Receipt changed"):
            self.w.step()
        path.write_text(encode(self.receipt))
        self.q.sql("UPDATE attempts SET receipt=?", (changed,))
        with self.assertRaisesRegex(ValueError, "does not match"):
            self.w.step()
        self.assertFalse((self.folder / "ack.json").exists())
        self.assertEqual(self.w.pending_returns(), 1)

    def test_interruption_after_local_ack_is_idempotent(self):
        self.prepare()
        with patch.object(Path, "unlink", side_effect=OSError("cannot unlink")), self.assertRaises(ValueError):
            self.w.step()
        self.assertTrue((self.folder / "ack.json").exists())
        self.assertEqual(self.w.pending_returns(), 1)
        self.confirmed(["poll", "ack"])

    def test_bounded_jittered_backoff_resets_after_success(self):
        steps = [ConnectionError] * 7 + [1, ConnectionError, KeyboardInterrupt]
        with (patch.object(self.w, "step", side_effect=steps), patch("sys.stderr", io.StringIO()),
              patch("time.sleep") as sleep, patch("random.uniform", side_effect=lambda a, b: b) as jitter,
              self.assertRaises(KeyboardInterrupt)):
            self.w.run(1)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [5, 10, 20, 40, 80, 120, 120, 1, 5])
        self.assertEqual(jitter.call_count, 8)
        self.assertTrue(all(0 < lo < hi <= 120 for lo, hi in (call.args for call in jitter.call_args_list)))

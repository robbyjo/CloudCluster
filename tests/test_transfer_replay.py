"""Regression tests for lost acknowledgements and recovery after result publication."""
import errno
import hashlib
import io
from pathlib import Path
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from unittest.mock import patch

from cloudcluster import transfer
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit


class TransferReplay(unittest.TestCase):
    identity = "a" * 32

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.q = Queue(tmp.name, create=True)
        self.addCleanup(self.q.close)
        self.writer = Queue(tmp.name)
        self.addCleanup(self.writer.close)
        self.writer.sql("PRAGMA busy_timeout=0")
        self.q.register("node", dict(slots=1, cpus=1, memory_mb=1024, scratch_mb=0,
                                     reserve_mb=0, partitions=["default"], projects=[],
                                     gpu_type="", gpu_ids=[]))
        self.q.set_hold("", "node")
        self.q.set_hold("")
        with patch("sys.stdin", io.StringIO("echo result > out\n")):
            self.q.submit(parse_submit(["--result", "out", "-"]))
        job = self.q.poll("node", self.identity, 100)["jobs"][0]
        self.assertTrue(self.q.begin("node", self.identity, job["token"]))
        files = {"stderr.log": b"", "stdout.log": b"log", "work/out": b"x" * (transfer.CHUNK + 7)}
        self.data = b"".join(files.values())
        self.receipt = dict(id=job["id"], token=job["token"], attempt=job["attempt"],
                            status="SUCCEEDED", exit_code=0, started=1, finished=2,
                            files={k: dict(size=len(v), sha256=hashlib.sha256(v).hexdigest())
                                   for k, v in files.items()})
        self.dest = transfer.destination(self.q, job["id"], job["attempt"])

    def send(self, data=None):
        stream = io.BytesIO(self.data + b"next" if data is None else data)
        result = transfer.accept(self.q, "node", self.identity, self.receipt, stream)
        self.assertEqual(stream.read(), b"next")
        return result

    def crash_after_rename(self):
        with patch.object(self.q, "finish", side_effect=RuntimeError("crash after rename")):
            with self.assertRaisesRegex(RuntimeError, "crash after rename"):
                self.send()
        self.assertTrue((self.dest / "work/out").is_file())
        self.assertIsNone(self.q.one("SELECT receipt FROM attempts")[0])

    def test_recover_then_replay_without_staging_space_or_writer_lock(self):
        self.crash_after_rename()
        digest = hashlib.file_digest
        full_disk = OSError(errno.ENOSPC, "No staging space")

        def check_writer(stream, algorithm):
            if Path(stream.name).name == "out":
                # Independent SQLite connection, zero wait for a writer lock.
                self.writer.set_hold("maintenance during verification")
            return digest(stream, algorithm)

        for duplicate in (False, True):
            self.writer.set_hold("")
            with patch("os.mkdir", side_effect=full_disk), patch("hashlib.file_digest", check_writer):
                self.assertEqual(self.send(), {"accepted": True, "duplicate": duplicate})
            self.assertEqual(self.q.hold(), "maintenance during verification")
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='SUCCEEDED'")[0], 1)

    def test_concurrent_receivers_only_commit_once(self):
        def receiver(_):
            with closing(Queue(self.q.root)) as q:
                result = transfer.accept(q, "node", self.identity, self.receipt, io.BytesIO(self.data))
                return result["duplicate"]

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sorted(pool.map(receiver, range(2))), [False, True])
        self.assertEqual(self.q.one("SELECT count(*) FROM events WHERE action='SUCCEEDED'")[0], 1)

    def test_corrupt_stream_or_published_file_cannot_be_acknowledged(self):
        self.send()
        with self.assertRaises(EOFError):
            self.send(self.data[:-1])
        with self.assertRaisesRegex(ValueError, "in transit"):
            self.send(self.data[:-1] + b"!")
        with (self.dest / "work/out").open("r+b") as out:
            out.write(b"!")
        with self.assertRaisesRegex(ValueError, "Checksum mismatch"):
            self.send()

    def test_recovery_rechecks_operator_resolution_after_hashing(self):
        self.crash_after_rename()
        verify = transfer.verify

        def resolve(directory, receipt):
            verify(directory, receipt)
            self.writer.resolve_lost(receipt["id"], receipt["token"], "operator resolution")

        with patch.object(transfer, "verify", resolve), self.assertRaisesRegex(ValueError, "Stale"):
            self.send()
        self.assertEqual(self.q.one("SELECT status FROM jobs")[0], "LOST")
        self.assertIsNone(self.q.one("SELECT receipt FROM attempts")[0])

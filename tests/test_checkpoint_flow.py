"""Two isolated worker spools and a disposable coordinator on one Linux host."""
import json
from pathlib import Path
import sys
import tempfile
import time
import unittest

from cloudcluster import preemption
from cloudcluster.queue import Queue
from cloudcluster.spec import parse_submit
from cloudcluster.transfer import destination, verify
from cloudcluster.worker import Worker, command


LOW = r"""
set -euo pipefail
if [[ -n "$CCQ_RESUME" ]]; then
    [[ $CCQ_ATTEMPT == 2 ]]
    cat -- "$CCQ_RESUME" > result.bin
    printf 'resumed\n' >> result.bin
    exit 0
fi
[[ $CCQ_ATTEMPT == 1 ]]
checkpoint() {
    trap '' USR1
    touch ../interrupted
    until [[ -e ../release ]]; do sleep .05; done
    printf 'cursor\000\377\n%1048577s' '' > "$CCQ_CHECKPOINT.tmp"
    mv -T -- "$CCQ_CHECKPOINT.tmp" "$CCQ_CHECKPOINT"
    exit 85
}
trap checkpoint USR1
touch ../ready
while :; do sleep .05; done
"""
STATE = b"cursor\x00\xff\n" + b" " * 1048577


@unittest.skipUnless(sys.platform == "linux", "Requires Linux Bash signal handling")
class CheckpointFlow(unittest.TestCase):
    def worker(self, name):
        self.q.register(name, dict(slots=1, cpus=1, memory_mb=1024, scratch_mb=64,
                                   reserve_mb=0, gpu_ids=[], gpu_type="", partitions=["default"], projects=[]))
        self.q.set_hold("", name)
        worker = Worker(self.root / name, name, command(self.q.root))
        self.addCleanup(worker.close)

        def stop_attempts():
            for request in worker.spool.glob("*/request.json"):
                if not (request.parent / "receipt.json").exists():
                    (request.parent / "cancel").touch()
            for proc in worker.children:
                proc.wait(timeout=8)

        self.addCleanup(stop_attempts)
        return worker

    def wait_for(self, marker):
        deadline = time.monotonic() + 8
        while not marker.exists():
            self.assertFalse((marker.parent / "receipt.json").exists(), f"Job exited before {marker.name}")
            self.assertLess(time.monotonic(), deadline, f"Timed out waiting for {marker.name}")
            time.sleep(.02)

    def collect(self, worker):
        proc, = worker.children
        self.assertEqual(proc.wait(timeout=10), 0)
        worker.step()
        self.assertEqual(worker.pending_returns(), 0)

    def test_priority_preempts_then_second_worker_resumes_exact_binary_state(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory())).resolve()
        self.q = Queue(self.root / "coordinator", create=True)
        self.addCleanup(self.q.close)
        preemption.policy(self.q, enabled=True)
        self.q.set_hold("")
        first = self.worker("first")
        low = self.root / "low.sh"
        low.write_text(LOW)
        slow, = self.q.submit(parse_submit(["--checkpoint", "state.bin", "--checkpoint-grace", "30",
                                            "--time", "00:00:25", "--result", "result.bin", str(low)]))["jobs"]
        first.step()
        active, = self.q.active("first")
        self.assertEqual(active["id"], slow)
        source = first.spool / active["token"]
        self.wait_for(source / "ready")

        high = self.root / "urgent.sh"
        high.write_text("echo urgent\n")
        urgent, = self.q.submit(parse_submit(["--priority", "30", "--time", "00:00:10", str(high)]))["jobs"]
        first.step()
        self.wait_for(source / "interrupted")
        first.step()
        # A signal alone must never release the slot or consume an urgent attempt.
        self.assertEqual([j["token"] for j in self.q.active("first")], [active["token"]])
        self.assertEqual(self.q.one("SELECT attempt FROM jobs WHERE id=?", urgent)[0], 0)
        (source / "release").touch()
        self.collect(first)
        checkpoint = destination(self.q, slow, 1)
        receipt = json.loads((checkpoint / "receipt.json").read_bytes())
        self.assertEqual((receipt["status"], receipt["exit_code"]), ("PREEMPTED", 85))
        self.assertTrue(verify(checkpoint, receipt)["verified"])
        self.assertEqual((checkpoint / "work/state.bin").read_bytes(), STATE)

        first.step()
        self.assertEqual([j["id"] for j in self.q.active("first")], [urgent])
        self.q.set_hold("Retire the original worker", "first")
        self.collect(first)
        self.assertEqual(self.q.one("SELECT status FROM jobs WHERE id=?", urgent)[0], "SUCCEEDED")
        second = self.worker("second")
        second.step()
        resumed, = self.q.active("second")
        self.assertEqual((resumed["id"], resumed["attempt"]), (slow, 2))
        self.assertEqual((second.spool / resumed["token"] / "resume.bin").read_bytes(), STATE)
        self.collect(second)
        final = destination(self.q, slow, 2)
        self.assertEqual((final / "work/result.bin").read_bytes(), STATE + b"resumed\n")
        self.assertTrue(verify(final, json.loads((final / "receipt.json").read_bytes()))["verified"])
        rows = self.q.sql("SELECT node,outcome FROM attempts WHERE job=? ORDER BY number", (slow,))
        self.assertEqual([tuple(row) for row in rows], [("first", "PREEMPTED"), ("second", "SUCCEEDED")])
        self.assertFalse(self.q.active("first") or self.q.active("second") or preemption.policy(self.q)["outstanding"])

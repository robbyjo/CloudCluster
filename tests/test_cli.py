import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from cloudcluster.runner import _bash


@unittest.skipUnless(_bash().is_file(), "Bash required")
class CommandLine(unittest.TestCase):
    def test_array_two_workers_and_dependency(self):
        with tempfile.TemporaryDirectory() as tmp:
            cmd = [sys.executable, "-B", "-m", "cloudcluster", "--state", tmp, "--json"]

            def invoke(*args, script=""):
                result = subprocess.run(cmd + list(args), input=script, capture_output=True,
                                        text=True, timeout=20)
                self.assertEqual(result.returncode, 0, result.stderr)
                if args[0] == "logs":
                    return result.stdout
                if result.stdout:
                    return json.loads(result.stdout)

            self.assertTrue(invoke("init")["hold"])
            for node in ("n1", "n2"):
                invoke("register", node, "--cpus", "1", "--mem", "1G", "--reserve", "0")
                invoke("resume", "--node", node)
            invoke("resume")
            batch = invoke("submit", "--array", "3-6%2", "--result", "answer", "-",
                           script='echo "$SLURM_ARRAY_TASK_ID" > answer\n')
            self.assertEqual(batch["jobs"], [1, 2, 3, 4])
            invoke("submit", "--after", "1", "--retries", "1", "-",
                   script='if [ "$CCQ_ATTEMPT" = 1 ]; then exit 5; fi\necho complete\n')
            workers = [subprocess.Popen(cmd + ["worker", n, "--until-idle", "--interval", "0.1"])
                       for n in ("n1", "n2")]
            try:
                for p in workers:
                    self.assertEqual(p.wait(timeout=25), 0)
            finally:
                for p in workers:
                    if p.poll() is None:
                        p.kill()
                        p.wait()
            self.assertEqual(invoke("status")["tasks"], {"SUCCEEDED": 5})
            self.assertEqual(invoke("queue", "--active"), [])
            self.assertEqual(invoke("logs", "5").strip(), "complete")
            self.assertEqual(invoke("show", "5")["attempt"], 2)
            for i in range(1, 5):
                path = Path(invoke("verify", str(i))["path"]) / "work/answer"
                self.assertEqual(path.read_text().strip(), str(i+2))

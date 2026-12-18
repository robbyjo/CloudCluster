from contextlib import closing, redirect_stdout
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch

from cloudcluster.cli import arguments
from cloudcluster.queue import Queue, digest
from cloudcluster.spec import MAX_SCRIPT, parse_submit


def submit(*args, script="echo hello\n"):
    with patch("sys.stdin", StringIO(script)):
        return parse_submit([*args, "-"])


class SubmissionTests(TestCase):
    def test_stdin_defaults(self):
        self.assertEqual(submit(), {
            "name": "stdin", "project": "default", "partition": "default",
            "cpus": 1, "memory_mb": 1024, "gpus": 0, "gpu_type": "", "scratch_mb": 0,
            "timeout": 3600, "env": {}, "outputs": [], "script": "echo hello\n",
            "indices": [0], "max_parallel": 0, "priority": 0, "after": [],
            "retries": 0, "key": "",
        })

    def test_script_file_windows_line_endings_and_name(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / "my script.sh"
            path.write_bytes(b"\xef\xbb\xbf#!/bin/bash\r\n#SBATCH -c4\r\ntrue\r\n")
            spec = parse_submit([str(path)])
        self.assertEqual(spec["name"], "my-script.sh")
        self.assertEqual(spec["cpus"], 4)
        self.assertEqual(spec["script"], "#!/bin/bash\n#SBATCH -c4\ntrue\n")

    def test_gpu_request_and_afterok(self):
        spec = submit("--project", "irQTL", "--scratch=256G", "--priority", "10",
                      "--key", "pilot:phase1", "--retries", "2", script="""#!/bin/bash
#SBATCH --job-name=example --partition=gpu
#SBATCH --gres=gpu:a100:1 --cpus-per-task=8 --mem=64G
#SBATCH --time=08:00:00
#SBATCH --dependency=afterok:41:42
echo hello
""")
        expected = dict(name="example", project="irQTL", partition="gpu", cpus=8,
                        memory_mb=65536, gpu_type="a100", gpus=1, scratch_mb=262144,
                        timeout=28800, after=[41, 42], priority=10, retries=2, key="pilot:phase1")
        self.assertEqual({k: spec[k] for k in expected}, expected)

    def test_overrides_and_repeatable_values(self):
        spec = submit("-c", "4", "--gpus=0", "--time", "3", "--env", "A=1=2",
                      "--result", "a.txt", "--after", "3,7", script="""
   #SBATCH --env 'LABEL=one two'  # ignored
#SBATCH --result "output/a file" --gres gpu:t4:1
#SBATCH -c1 -t 01:00:00
cat <<'END'
#SBATCH --not-a-directive
END
""")
        self.assertEqual(spec["cpus"], 4)
        self.assertEqual((spec["gpus"], spec["gpu_type"]), (0, ""))
        self.assertEqual(spec["timeout"], 180)
        self.assertEqual(spec["after"], [3, 7])
        self.assertEqual(spec["env"], {"A": "1=2", "LABEL": "one two"})
        self.assertEqual(spec["outputs"], ["output/a file", "a.txt"])

    def test_array_range_stride_and_cap(self):
        spec = submit("--array", "5,9-12:2,0-3%2")
        self.assertEqual(spec["indices"], [5, 9, 11, 0, 1, 2, 3])
        self.assertEqual(spec["max_parallel"], 2)
        self.assertEqual(len(submit("-a0-9999")["indices"]), 10000)

    def test_nice_cli_and_header_overrides(self):
        for flags in (["--nice", "-20"], ["--nice=-20"]):
            with self.subTest(flags=flags), patch("sys.stdin", StringIO("true\n")):
                spec = arguments(["submit", "--priority", "7", *flags, "-"]).spec
                self.assertEqual((spec["priority"], spec["nice"]), (7, -20))
        script = "#SBATCH --nice -3 --priority=9\ntrue\n"
        self.assertEqual(submit(script=script)["nice"], -3)
        self.assertEqual(submit("--nice", "19", script=script)["nice"], 19)
        zero = submit("--nice=0", script=script)
        self.assertNotIn("nice", zero)
        self.assertEqual(zero["priority"], 9)
        self.assertEqual(zero["script"], script)

    def test_nice_requires_a_single_bounded_integer(self):
        for value in ("-21", "20", "1.5", "low", ""):
            with self.subTest(value=value):
                with self.assertRaises(ValueError):
                    submit("--nice=" + value)
                with self.assertRaisesRegex(ValueError, "#SBATCH line 1"):
                    submit(script=f"#SBATCH --nice={value}\ntrue\n")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            submit("--nice=0", "--nice=-20")

    def test_zero_nice_preserves_idempotency(self):
        legacy = submit("--key", "original")
        zero = submit("--key", "original", "--nice=0")
        self.assertNotIn("nice", legacy)
        self.assertEqual(digest(legacy), digest(zero))
        with TemporaryDirectory() as tmp, closing(Queue(tmp, create=True)) as queue:
            first = queue.submit(legacy)
            replay = queue.submit(zero)
            self.assertTrue(replay["duplicate"])
            self.assertEqual(first["jobs"], replay["jobs"])
            with self.assertRaisesRegex(ValueError, "different specification"):
                queue.submit(submit("--key", "original", "--nice=1"))

    def test_reject_invalid_arrays_before_expansion(self):
        for value in ("", "1-2,2", "3-1", "4-9:0", "-1", "3,", "0-5%0", "1%1%2",
                      "1-10001", "0-2147483647", "1,1", "1-3:2,3"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                submit("--array=" + value)

    def test_invalid_resources_and_identifiers(self):
        for option in ("--mem=0G", "--mem=0.5G", "--mem=3T", "--scratch=-5",
                       "--gres=cpu:1", "--gres=gpu::1", "--gres=gpu:abc:0",
                       "--gpus=3:1:2", "--cpus-per-task=0", "--time=0",
                       "--time=00:00:00", "--time=00:60:00", "--time=2:00",
                       "--job-name=..", "--project=a/b", "--partition=", "--key=foo bar",
                       "--after=0", "--after=4,4", "--dependency=afterany:1",
                       "--priority=1.2", "--retries=101", "--cpus=99", "--unknown"):
            with self.subTest(option=option), self.assertRaises(ValueError):
                submit(option)

    def test_reject_directive_errors(self):
        for header in ("--help", "--nodes=2", "--mem", "--job-name='oops",
                       "--gres gpu:1 --gpus=2", "--env F=1\n#SBATCH --env F=2",
                       "--cpus-per-task=4\n#SBATCH -c1"):
            with self.subTest(header=header), self.assertRaisesRegex(ValueError, "line|duplicate"):
                submit(script="#SBATCH " + header + "\ntrue")
        with self.assertRaisesRegex(ValueError, "duplicate"):
            submit("-p", "gpu", "--partition", "cpu")

    def test_reserved_env_and_duplicate_names(self):
        for entry in ("FOO", "A-B=1", "3=4", "SLURM_JOB_ID=0", "CCQ_NODE=xyz",
                      "HOME=/", "BASH_ENV=/tmp/run", "CUDA_VISIBLE_DEVICES=1", "LD_PRELOAD=x"):
            with self.subTest(entry=entry), self.assertRaises(ValueError):
                submit("--env", entry)
        with self.assertRaises(ValueError):
            submit("--env", "A=new", script="#SBATCH --env A=old\necho hello")

    def test_reject_ambiguous_paths(self):
        for path in ("", "/", "/tmp/file", "./foo", "..", "out/../file", "a//b", "a/.",
                     r"..\file", "C:/file", "folder/", "a\x00b", "a" * 256):
            with self.subTest(path=path), self.assertRaises(ValueError):
                submit("--result", path)
        for path in ("d", "d/file"):
            with self.assertRaises(ValueError):
                submit("--result", path, "--result", "d")

    def test_empty_null_and_oversize(self):
        for script in ("", "#!/bin/bash\n# comment", "true\x00", "a" * (MAX_SCRIPT + 1)):
            with self.assertRaises(ValueError):
                submit(script=script)

    def test_help(self):
        output = StringIO()
        with redirect_stdout(output), self.assertRaises(SystemExit) as caught:
            parse_submit(["--help"])
        self.assertEqual(caught.exception.code, 0)
        self.assertIn("--array", output.getvalue())
        help_text = " ".join(output.getvalue().split())
        self.assertIn("--nice", help_text)
        self.assertIn("queue score only (-20 to 19, default 0)", help_text)
        self.assertIn("Lower values run first", help_text)

"""Turn Bash scripts and a small, strict subset of sbatch options into job specs."""

import argparse
from functools import partial
from pathlib import Path
import re
import shlex
import sys


MAX_SCRIPT = 256 * 1024
MAX_ARRAY = 10_000
INT_MAX = 2**31 - 1
LABEL = r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}"
RESERVED = {
    "BASH_ENV", "ENV", "BASHOPTS", "SHELLOPTS", "CDPATH", "IFS", "GLOBIGNORE",
    "PATH", "HOME", "PWD", "OLDPWD", "TMPDIR", "CUDA_VISIBLE_DEVICES",
}


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError(message)


class _Once(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        if hasattr(namespace, self.dest):
            parser.error(f"duplicate option for {option_string}")
        setattr(namespace, self.dest, values)


def _integer(value, low=1, high=INT_MAX):
    pattern = r"-?[0-9]{1,19}" if low < 0 else r"[0-9]{1,19}"
    if not re.fullmatch(pattern, value) or not low <= int(value) <= high:
        raise argparse.ArgumentTypeError(f"expected an integer in {low}..{high}")
    return int(value)


def _label(value):
    if not re.fullmatch(LABEL, value):
        raise argparse.ArgumentTypeError("expected a label such as my-project or cpu_2")
    return value


def _key(value):
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}", value):
        raise argparse.ArgumentTypeError("expected a 1–128 character idempotency key")
    return value


def _size(value, low=1):
    match = re.fullmatch(r"([0-9]+)([mMgG]?)", value)
    if not match:
        raise argparse.ArgumentTypeError("expected MiB or GiB, e.g. 512M or 4G")
    scale = 1024 if match[2].upper() == "G" else 1
    return _integer(match[1], low, INT_MAX // scale) * scale


def _time(value):
    if ":" not in value:
        return _integer(value, high=INT_MAX // 60) * 60
    match = re.fullmatch(r"([0-9]+):([0-5][0-9]):([0-5][0-9])", value)
    if not match:
        raise argparse.ArgumentTypeError("expected HH:MM:SS or whole minutes")
    seconds = _integer(match[1], 0) * 3600 + int(match[2]) * 60 + int(match[3])
    return _integer(str(seconds))


def _gpu(value, gres=False):
    if gres:
        if value == "gpu":
            return 1, ""
        if not value.startswith("gpu:"):
            raise argparse.ArgumentTypeError("expected gpu:COUNT or gpu:TYPE:COUNT")
        value = value[4:]
    kind, sep, count = value.rpartition(":")
    return _integer(count, 1 if sep or gres else 0), _label(kind) if sep else ""


def _array(value):
    tasks, sep, cap = value.partition("%")
    limit = _integer(cap, high=MAX_ARRAY) if sep else 0
    seen = set()
    indices = []
    for item in tasks.split(","):
        match = re.fullmatch(r"([0-9]+)(?:-([0-9]+)(?::([0-9]+))?)?", item)
        if not match:
            raise argparse.ArgumentTypeError("expected indices or ranges, e.g. 1,4-10:2%3")
        first = _integer(match[1], 0)
        last = _integer(match[2] or match[1], first)
        group = range(first, last + 1, _integer(match[3] or "1"))
        if len(indices) + len(group) > MAX_ARRAY:
            raise argparse.ArgumentTypeError(f"array exceeds {MAX_ARRAY} tasks")
        if not seen.isdisjoint(group):
            raise argparse.ArgumentTypeError("array indices must be unique")
        indices.extend(group)
        seen.update(group)
    return indices, limit


def _after(value, dependency=False):
    if dependency:
        if not value.startswith("afterok:"):
            raise argparse.ArgumentTypeError("only afterok:ID[:ID...] is supported")
        value = value.removeprefix("afterok:")
    ids = [_integer(s, high=2**63 - 1) for s in value.split(":" if dependency else ",")]
    if len(ids) > 1024 or len(set(ids)) != len(ids):
        raise argparse.ArgumentTypeError("expected up to 1024 unique job IDs")
    return ids


def _parser(header=False):
    parser = _Parser(
        prog="#SBATCH" if header else "ccq submit", add_help=not header,
        allow_abbrev=False, argument_default=argparse.SUPPRESS,
        description="Queue a Bash script. Command-line options override header defaults.",
    )
    single = partial(parser.add_argument, action=_Once)
    single("-J", "--job-name", dest="name", type=_label)
    single("--project", type=_label)
    single("-p", "--partition", type=_label)
    single("-c", "--cpus-per-task", dest="cpus", type=_integer)
    single("--mem", dest="memory_mb", type=_size, metavar="SIZE", help="e.g. 512M or 4G")
    single("--scratch", dest="scratch_mb", type=partial(_size, low=0), metavar="SIZE")
    single("--gres", dest="gpu", type=partial(_gpu, gres=True), metavar="gpu:[TYPE:]N")
    single("--gpus", dest="gpu", type=_gpu, metavar="[TYPE:]N")
    single("-t", "--time", dest="timeout", type=_time, metavar="HH:MM:SS",
           help="wall time in whole minutes or HH:MM:SS")
    single("-a", "--array", type=_array, help="e.g. 0,3-9:2%%2")
    single("--priority", type=partial(_integer, low=-INT_MAX), help="higher runs first")
    single("--nice", type=partial(_integer, low=-20, high=19),
           help="queue score only (-20 to 19, default 0). Lower values run first")
    single("--retries", type=partial(_integer, low=0, high=100))
    single("--checkpoint", type=_label, metavar="FILE",
           help="Opt in to cooperative checkpoint and resume on Linux")
    single("--checkpoint-grace", type=partial(_integer, high=86400), metavar="SECONDS")
    single("--after", type=_after, metavar="ID[,ID...]")
    single("-d", "--dependency", dest="after", type=partial(_after, dependency=True),
           metavar="afterok:ID[:ID...]")
    single("--key", type=_key, help="idempotency key")
    parser.add_argument("--env", action="append", metavar="NAME=VALUE")
    parser.add_argument("--result", action="append", metavar="PATH",
                        help="required output relative to the task work directory")
    if not header:
        parser.add_argument("file", help="script path or - for stdin")
    return parser


def _script(filename):
    if filename == "-":
        data = getattr(sys.stdin, "buffer", sys.stdin).read(MAX_SCRIPT + 1)
        if isinstance(data, str):
            data = data.encode("utf-8")
    else:
        with Path(filename).open("rb") as source:
            data = source.read(MAX_SCRIPT + 1)
    if len(data) > MAX_SCRIPT or b"\0" in data:
        raise ValueError("script must be at most 256 KiB with no NUL bytes")
    return data.decode("utf-8-sig").replace("\r\n", "\n")


def _headers(script):
    parser = _parser(header=True)
    args = argparse.Namespace()
    for number, line in enumerate(script.split("\n"), 1):
        line = line.lstrip(" \t")
        if line and not line.startswith("#"):
            return vars(args)
        if line.startswith("#SBATCH"):
            try:
                if not re.match(r"#SBATCH[ \t]+\S", line):
                    raise ValueError("expected #SBATCH followed by options")
                words = shlex.split(line.removeprefix("#SBATCH"), comments=True)
                if not words:
                    raise ValueError("empty directive")
                parser.parse_args(words, args)
            except ValueError as exc:
                raise ValueError(f"#SBATCH line {number}: {exc}") from exc
    raise ValueError("script contains no commands")


def _environment(entries):
    if len(entries) > 128 or sum(len(x.encode()) for x in entries) > 65536:
        raise ValueError("environment exceeds 128 variables or 64 KiB")
    env = {}
    for item in entries:
        name, sep, value = item.partition("=")
        if not sep or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]{0,127}", name) or "\0" in value:
            raise ValueError("expected --env NAME=value")
        if name in RESERVED or name.startswith(("LD_", "CLOUDCLUSTER_", "CCQ_", "SLURM_")):
            raise ValueError(f"reserved variable {name}")
        if name in env:
            raise ValueError(f"duplicate variable {name}")
        env[name] = value
    return env


def _results(paths):
    names = set(paths)
    if len(paths) > 128 or len(names) != len(paths):
        raise ValueError("expected up to 128 unique --result paths")
    for path in paths:
        parts = path.split("/")
        if (len(path.encode()) > 1024 or not path.isprintable() or "\\" in path or ":" in path
                or any(p in ("", ".", "..") or len(p.encode()) > 255 for p in parts)):
            raise ValueError("expected a relative --result file path without . or .. components")
        if any("/".join(parts[:i]) in names for i in range(1, len(parts))):
            raise ValueError("a result file cannot contain another result")
    return paths


def validate_checkpoint(spec):
    if "checkpoint" not in spec:
        if "checkpoint_grace" in spec:
            raise ValueError("--checkpoint-grace requires --checkpoint")
        return
    name = spec["checkpoint"]
    grace = spec.get("checkpoint_grace")
    if not isinstance(name, str) or not re.fullmatch(LABEL, name):
        raise ValueError("Checkpoint must be a single filename")
    if type(grace) is not int or not 1 <= grace <= 86400:
        raise ValueError("Checkpoint grace must be 1 to 86400 seconds")
    if any(path.split("/")[0] == name for path in spec["outputs"]):
        raise ValueError("Checkpoint must be separate from declared results")


def parse_submit(argv: list[str]) -> dict:
    """Parse a job submission without inheriting any of the submitter's environment."""
    cli = vars(_parser().parse_args(argv))
    filename = cli.pop("file")
    script = _script(filename)
    header = _headers(script)
    entries = header.pop("env", []) + cli.pop("env", [])
    results = header.pop("result", []) + cli.pop("result", [])
    options = header | cli
    if "checkpoint" in options:
        options.setdefault("checkpoint_grace", 60)
    validate_checkpoint(dict(options, outputs=results))
    # Explicit zero can override a header while preserving pre-nice submission digests.
    if options.get("nice") == 0:
        del options["nice"]
    name = "stdin" if filename == "-" else Path(filename).name
    name = re.sub(r"[^A-Za-z0-9._-]+", "-", name).lstrip("._-")[:128] or "job"
    gpus, kind = options.pop("gpu", (0, ""))
    indices, limit = options.pop("array", ([0], 0))
    return dict(
        name=name, project="default", partition="default", cpus=1, memory_mb=1024,
        gpus=gpus, gpu_type=kind, scratch_mb=0, timeout=3600, env=_environment(entries),
        outputs=_results(results), script=script, indices=indices, max_parallel=limit,
        priority=0, after=[], retries=0, key="",
    ) | options

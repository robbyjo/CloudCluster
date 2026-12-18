# Submitting Bash jobs

Use `ccq submit [options] script.sh` or `ccq submit [options] -` to read the
script from standard input. This example submits four independent tasks and
allows two to run at a time. Each task writes to its own working directory.

```bash
ccq submit --project demo --key sample-v1 - <<'EOF'
#!/bin/bash
#SBATCH --job-name=sample --array=1-4%2
#SBATCH --cpus-per-task=1 --mem=128M --time=00:01:00
#SBATCH --result result.txt
set -euo pipefail
printf 'task=%s\n' "$SLURM_ARRAY_TASK_ID" > result.txt
EOF
```

Only the script is submitted. Make any input files and software available on
eligible workers first. Use UTF-8 Bash scripts up to 256 KiB. Windows CRLF
line endings are converted to LF. Workers set `SLURM_JOB_ID`,
`SLURM_ARRAY_JOB_ID`, `SLURM_ARRAY_TASK_ID`, `SLURM_CPUS_PER_TASK`,
`CUDA_VISIBLE_DEVICES` and `CCQ_ATTEMPT`. The submitter's environment is
not copied. Never place credentials in job scripts, names or environment
values. Jobs run as the worker account and must be trusted.

## Options

Use these options on the command line or in leading `#SBATCH` lines. Header
processing stops at the first command. Quote spaces in values, for example
`#SBATCH --env 'LABEL=batch A'`. Shell variables are literal in directives.
Unknown options and duplicate settings in the same source fail. Command-line
values override header settings. Repeated `--env` and `--result` entries
from both sources accumulate.

| Option | Meaning and default |
| --- | --- |
| `-J`, `--job-name` | Defaults to the script file name or `stdin`. |
| `--project`, `-p` / `--partition` | Both default to `default`. |
| `-c`, `--cpus-per-task` | CPUs per task, default 1. |
| `--mem`, `--scratch` | Integer MiB (bare or `M`) or GiB (`G`). Defaults are `1024M` and `0M`. |
| `--gpus` or `--gres` | Examples include `--gpus 1` and `--gres gpu:a100:1`. Defaults to no GPU. |
| `-t`, `--time` | Positive wall time per attempt in whole minutes or `HH:MM:SS`. Defaults to one hour. |
| `-a`, `--array` | Up to 10,000 unique nonnegative indices. `0,3-9:2%2` selects 0, 3, 5, 7 and 9 with a concurrency limit of 2. A single job has index 0. |
| `--after 12,17` or `-d` / `--dependency afterok:12:17` | Wait for every listed dependency to succeed. |
| `--priority` | Base priority. Higher values run first, default 0. |
| `--nice` | [Queue score](priority.md) adjustment from −20 to 19, default 0. A negative value raises priority. |
| `--retries` | Retries after a failure or timeout, 0 to 100. Defaults to 0. Checkpoint resumes and expired unlaunched grants do not consume this allowance. |
| `--checkpoint FILE` | Opt in to [cooperative preemption](preemption.md) on Linux. Use a simple filename separate from final outputs. |
| `--checkpoint-grace SECONDS` | Advisory response interval of 1 to 86,400 seconds. Requires `--checkpoint`. Defaults to 60. |
| `--key` | Optional idempotency key. Reuse it when resending the same submission after a lost connection. |
| `--env NAME=value` | Explicit variable. Up to 128 distinct names and 64 KiB in total. Scheduler, shell startup and device variables are reserved. |
| `--result path` | Required regular file in the task working directory. Up to 128 unique relative paths, with no symlinks, `.` or `..` components. |

Use 1–128 characters for names, project, partition, GPU type and key. Start
with an ASCII letter or digit. Subsequent characters can also include dots,
underscores and hyphens. Keys additionally allow colons.

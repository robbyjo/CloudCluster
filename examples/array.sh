#!/bin/bash
#SBATCH --job-name=check-array --project=demo --array=1-4%2
#SBATCH --cpus-per-task=1 --mem=128M --scratch=8M --time=00:01:00
#SBATCH --result result.txt
set -euo pipefail
printf 'job=%s index=%s attempt=%s\n' "$SLURM_JOB_ID" "$SLURM_ARRAY_TASK_ID" "$CCQ_ATTEMPT" | tee result.txt

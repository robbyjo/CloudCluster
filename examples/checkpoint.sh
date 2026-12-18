#!/bin/bash
#SBATCH --job-name=checkpoint-demo --project=demo
#SBATCH --checkpoint state.bin
#SBATCH --checkpoint-grace 60
#SBATCH --result result.txt --time=00:05:00
set -euo pipefail

# Each step is independent. Only the count of completed steps must be saved.
completed=0
if [[ -n "$CCQ_RESUME" ]]; then
    read -r completed < "$CCQ_RESUME"
    [[ $completed =~ ^([0-9]|[1-5][0-9]|60)$ ]] || exit 2
fi

checkpoint() {
    trap '' USR1
    local tmp
    tmp=$(mktemp -- "$CCQ_CHECKPOINT.tmp.XXXXXX")
    printf '%s\n' "$completed" > "$tmp"
    mv -T -- "$tmp" "$CCQ_CHECKPOINT"
    exit 85
}
trap checkpoint USR1
printf 'Starting with %s completed steps\n' "$completed"
while (( completed < 60 )); do
    sleep -- "${DEMO_DELAY:-1}"
    (( completed += 1 ))
done
trap '' USR1
printf 'Completed %s steps\n' "$completed" > result.txt

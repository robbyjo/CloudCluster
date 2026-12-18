# Cooperative checkpoint and resume

Use this for trusted Linux jobs that can save progress and restore it on another
compatible worker. A verified file proves byte integrity. The application is
responsible for the meaning and completeness of its checkpoint.

## Try a disposable queue

From a Linux checkout, run these commands in Bash. Every command targets a
new private directory. The example uses synthetic work on one local worker.

```bash
set -eu
demo=$(mktemp -d)
queue() { python3 -B -m cloudcluster --state "$demo" "$@"; }
queue init
queue register demo --slots 1 --cpus 1 --mem 2G --scratch 64M --reserve 256M
queue preemption --enable --min-gap 10 --max-per-job 3
queue submit examples/checkpoint.sh
queue resume --node demo
queue resume
queue worker demo --once
printf 'echo urgent\n' | queue submit --priority 30 -
queue worker demo --interval 1 --until-idle
queue show 1
queue verify 1 --attempt 1
queue verify 1
queue accounting --summary
```

The first task saves its progress, the urgent task runs and the first task
resumes. Inspect the attempt directories in `show`. Keep the directory in
`$demo` until you have checked the logs and outputs.

## Scheduling

* `ccq preemption` reports the policy, outstanding requests and any overdue
  responses. It starts disabled. Enabling it defaults to a ten-point minimum
  difference in [score](priority.md) and three requests per task. Tune the
  gap and limit with the flags above. The limit is 1 to 100.
* An eligible pending task that cannot fit may request a checkpoint from
  one lower-scoring running task in another batch. The scheduler compares
  the pending score to the running task's frozen score. It checks the
  resource fit after that single return and avoids interrupting work when
  another online worker can accept the task. With [backfill](reservations.md)
  enabled, only the protected task can trigger a request when a reservation
  exists.
* The coordinator records one outstanding request per worker and target.
  It holds the slot and devices until a verified receipt or explicit
  reconciliation. Grace period expiry stops retransmission. It never forces
  a kill. Cancellation and wall-time limits still apply.
* `ccq preemption --disable` stops new requests. A request already delivered
  may still yield a checkpoint. A late valid receipt is accepted. A
  cancellation takes precedence and prevents requeue.
* A verified `PREEMPTED` attempt counts toward [usage](accounting.md).
  The same task reenters the ordinary queue with a fresh wait clock.
  The next poll uses current priorities and eligibility. Its next run has
  a new attempt number, token and full time limit. Only final success
  releases after-success dependencies. Checkpoint resumes leave the
  process retry budget and failure streak unchanged.

## Application contract

1. Declare `#SBATCH --checkpoint state.bin` and optionally
   `#SBATCH --checkpoint-grace 60`. Use a single filename separate from
   declared results. Reserve room for the saved state, temporary writes
   and resumed inputs in the worker spool.
2. Check `CCQ_RESUME` at startup. It is empty for the first attempt.
   Otherwise restore from this local file before doing new work. Preserve
   partial results in the checkpoint or independently durable storage.
   The previous working directory may be on a different host.
3. Install a `USR1` handler in the main Bash process. The runner waits for
   a caught handler, then signals that process once. Long foreground
   commands can defer Bash traps. Use safe boundaries between units of work.
4. Save to a temporary file and atomically rename it to `$CCQ_CHECKPOINT`
   when ready. Leave the destination absent until requested. Exit with
   **85** after the rename. The runner requires one fresh, nonempty regular
   file up to 1 GiB and rejects links. An unsolicited exit 85 fails.
   On normal completion, exit zero and provide the declared final results.

See [the example script](../examples/checkpoint.sh). The coordinator publishes
the checkpoint and logs together after checking their SHA-256 digests.
The assigned worker retrieves the latest accepted checkpoint over its
existing channel and checks the digest before obtaining a launch grant.
A failed resume can retry from that same checkpoint. If a transfer fails,
preserve both spools and check the prior attempt with
`ccq verify ID --attempt N`. A missing or corrupted checkpoint blocks
resume. Preserve accepted attempt directories until the task finishes.

Use matching coordinator and worker versions. Reconnect old polling
sessions with their original spools before enabling this policy. A worker
without Linux checkpoint support cannot take a checkpoint-enabled job.

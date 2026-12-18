# Reservation-aware backfill

Backfill is off by default. Use it when a stream of small jobs keeps taking the resources needed by a larger waiting task. The coordinator protects the first eligible task that cannot fit on each worker. Lower-ranked tasks may still run if they can finish in time or leave enough capacity for that task.

## Enable and inspect

Run these commands against the coordinator's queue. Replace 42 with a pending task ID.

```bash
ccq backfill
ccq backfill --enable
ccq sprio
ccq --json reservations
ccq explain 42
```

The policy persists across restarts. Use `ccq backfill --disable` to restore ordinary scheduling for new assignments. Existing launch deadlines still apply. For an upgrade, reconnect long-lived polling sessions to the updated coordinator with their original worker spools before relying on the policy.

`ccq reservations` is a read-only snapshot. Each row has a worker name in `node`, a task ID in `job`, a `batch` ID, the task's current `score`, an `estimated_start` in Unix seconds and a `spare` resource summary. A null start means the worker cannot predict a safe release. An empty list means backfill is disabled or there is no task to protect on any eligible worker.

Each worker projects its own next poll. Several rows can show the same task. When one worker takes it, subsequent polls consider the remaining queue. Changes to priority, availability and dependencies can also change this list. A row makes no exclusive claim on a worker.

## Example

An eight-CPU worker has four CPUs in use. Its running task received a launch grant at 12:00 with a 30-minute wall time. At 12:10 an eight-CPU job is first in line. The projected start is 12:30. Assume all other resource checks pass.

| Lower-ranked request at 12:10 | Admission |
| --- | --- |
| Two CPUs for 10 minutes | Can start before 12:20 |
| Two CPUs for 20 minutes | Waits because the projected finish equals the protected start |
| One CPU for an hour | Waits because all eight CPUs will be needed |

If the waiting job instead needs six CPUs, two CPUs remain spare at 12:30. One two-CPU job or two one-CPU jobs can use them even with a longer wall time. The scheduler tracks the combined use across batches and array members. Current free capacity is always a separate limit.

Use realistic `--time HH:MM:SS` values on submissions. A short estimate can cause the runner to time out. An overly long estimate can close opportunities for safe backfill.

## How the projection works

1. Start with a fresh worker heartbeat and the same [task order](priority.md) used for allocation. Skip cluster and node drains, maintenance barriers, stale workers and tasks blocked by project, partition, GPU type, worker capability, failure holds, dependencies or array limits. A request that exceeds the worker's full capacity cannot reserve it. Scratch remains bounded by observed free disk after the operating reserve.
2. Subtract all active commitments. Simulate higher-ranked placements in order until a task needs more resources than remain. Array members share their original parallelism limit even after individual priority changes.
3. Project each eligible running attempt's release using its coordinator launch timestamp plus its wall time. Combine releases at the same timestamp. Use the first time when CPUs, memory, scratch, GPUs and a task slot all fit. The remaining amounts are the `spare` counters.
4. Admit a lower task only if its full wall time ends strictly before the projection or it fits entirely in the spare resources. A short assignment receives an exclusive launch deadline calculated from that projection. Polls and launch requests retire expired, unlaunched assignments. The task returns to pending with its original wait time. The attempt remains in history as `BACKFILL_EXPIRED` and consumes no failure retry.

Assigned, cancelling, unknown and overdue attempts continue to occupy their resources. A missing launch record, a changed boot identity or a launch timestamp in the future also prevents a projected release. If the remaining known releases cannot cover the protected task, only resources already surplus to its needs may be used. Check `ccq nodes`, `ccq show ID` and `ccq events` for missing heartbeats or outstanding attempts.

Backfill alone never stops a running process or releases resources on a timer. Startup, shutdown, result transfer and delayed receipts can move the actual start past the projection. A worker must still obtain a launch grant, and completed work must be reconciled before its resources are available.

The [capacity planner](elasticity.md) simulates one round of polls against the same queue snapshot. With backfill enabled it favors workers able to take the earliest demand, then specialists. Each worker protects only the demand left by previous simulated polls. A proposed new worker has no known launch times for its first assignments. Different poll orders and later score changes can change actual coverage.

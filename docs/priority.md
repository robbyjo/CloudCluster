# Task priority

CloudCluster gives each pending task an integer score. Higher scores go first among tasks a worker can run. A tie goes to the smaller task ID. The same ordering drives the [capacity planner](elasticity.md).

**Score = base priority − nice + waiting-time credit + fair-share points.**

[Fair share](accounting.md) applies a bounded deduction based on each project's weighted recent CPU and GPU allocation. It starts at zero and freezes at assignment along with the waiting credit. The examples below use the default policy.

Both base priority and nice default to zero. Waiting-time credit is off by default. The adjustment uses the [Linux nice range](https://man7.org/linux/man-pages/man2/getpriority.2.html) of −20 through 19. It controls queue placement only. Running processes keep their CPU scheduling settings and GPU allocations.

| Work | Base priority | Nice | Waiting credit | Score |
| --- | ---: | ---: | ---: | ---: |
| Urgent review | 0 | −10 | 0 | 10 |
| Routine scan | 0 | 0 | 0 | 0 |
| Background archive | 0 | 10 | 0 | −10 |

## Submit and adjust

Use `--nice` and `--priority` together or separately. Both work in leading `#SBATCH` directives. Command-line values override script defaults. Use `--nice 0` to reset the adjustment. Each setting is an absolute value.

```bash
ccq submit --priority 20 --nice -5 review.sh
ccq submit --array 0-99%4 --nice 10 scan.sh
ccq sprio
ccq renice 42 --nice -10
ccq renice --batch 101 --priority 15 --nice 0
ccq explain 42
```

Substitute actual task and batch IDs. The array index in `IDX` can differ from the task ID in `ID`. The first change affects only pending task 42. The second changes all still-pending members of batch 101. A batch's ID is its first task ID. Already assigned, running, cancelling, unresolved and finished tasks retain their settings. An update with no pending matches fails.

Use `ccq sprio 42`, `ccq sprio --batch 101` or `ccq sprio --project demo` to narrow the pending list. Use `ccq --json sprio` for automation or `ccq queue --sort priority` for a listing with pending tasks first and the other states below. On Windows, replace `ccq` with `py -3 -B tools/remote.py` for the pinned private installation.

`ccq show 42` reports the current factors alongside the original submission under `spec`. A priority change preserves the submission key, digest, original script and pending timestamp. `ccq events` records each changed task's old and new settings. The score at assignment is recorded in the assignment event. Retrying a process after a failure retains its priority and nice settings and starts a new wait.

## Optional waiting-time credit

Set a queue-wide policy on the coordinator. This example adds one point per full 30 minutes, up to ten points.

```bash
ccq priority-policy --age-minutes 30 --age-cap 10
ccq priority-policy
ccq priority-policy --disable-aging
```

The second command displays the current policy. The third turns credit off. Changes take effect at the next scheduling decision. The clock starts at submission or retry, or when the last prerequisite succeeds, whichever is later. Dependency-blocked time earns nothing. Time spent waiting for a suitable worker, a drain to lift or an array slot counts. Enabling credit applies it to time already spent waiting. A backward clock adjustment cannot award negative points. Credit freezes at assignment.

A bounded boost helps older work compete within a priority band. For example, a 90-point difference between two base priorities exceeds the full 39-point nice range plus a ten-point cap. Choose smaller base differences when old tasks should be able to overtake new ones.

## How to interpret the order

The list ranks pending tasks. A job still needs a matching project, partition, devices, memory, scratch space and free slot. A drain, dependency, failure hold or array limit can also keep it waiting. Use `ccq explain ID` to check these constraints. An array split into several priority levels still shares its original parallelism limit. A lower-scoring task can run when it fits and a higher-scoring one cannot. [Reservation-aware backfill](reservations.md) can limit that placement. [Cooperative preemption](preemption.md) can request a checkpoint from an opted-in running job. Both policies start disabled.

For upgrades, keep existing holds, update the coordinator and reconnect any long-lived worker polling sessions with their original spools before relying on the new ordering. Old polling processes retain the code that launched them. Opening an older queue adds priority metadata without changing existing submissions. The defaults preserve its original priority order.

## Slurm ideas and differences

The score breakdown follows the idea behind [Slurm sprio](https://slurm.schedmd.com/sprio.html). The nice adjustment and bounded waiting credit draw on [Slurm multifactor scheduling](https://slurm.schedmd.com/priority_multifactor.html). CloudCluster uses a smaller Linux-style range and a single trusted account. Anyone with operator access can raise or lower a pending task's score.

Compare [Slurm scheduling](https://slurm.schedmd.com/sched_config.html) and [Fair Tree](https://slurm.schedmd.com/fair_tree.html). CloudCluster protects one pending task per worker and uses flat project weights. Its [accounting report](accounting.md) explains allocated CPU and GPU time and estimated compute cost.

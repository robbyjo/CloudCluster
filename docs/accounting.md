# Job accounting and project fair share

CloudCluster records each reservation when it assigns a task. The coordinator
can report resource use and estimate compute cost from those records. Fair
share is optional and starts disabled. Billing estimates never affect scores.

## Inspect usage

```bash
ccq accounting --summary
ccq accounting --project irqtl
ccq accounting --job 42
ccq accounting --node worker01
```

Use an actual task ID for `--job`, including for an array member. The JSON
report contains totals and project, task and attempt breakdowns. Use
`--summary` to omit the task and attempt details. A node filter also reports
its current price for future assignments. A queued task with no attempt has
no usage yet. Attempt details omit scripts, environment values and tokens.

| Field | Interpretation |
| --- | --- |
| `reserved_seconds` | Wall time from assignment until the coordinator releases the reservation, or the report time for an open attempt. |
| `charged_seconds` | Time from the launch grant to recorded completion, operator resolution or the report time. A reservation without a launch grant contributes zero. |
| `cpu_hours`, `gpu_hours` | Charged seconds multiplied by allocated CPUs or GPUs and divided by 3,600. These measure assigned capacity. |
| `outcomes` | Counts by attempt status. Failed attempts, timeouts, cancellations, lost work, checkpointed `PREEMPTED` attempts and subsequent launches are counted separately. |
| `estimated_usd` | Estimated compute cost. A total is `null` when any charged time lacks a price. |
| `known_usd`, `unpriced_seconds`, `missing_rate_attempts` | Priced subtotal, charged time missing a rate, and number of attempts missing a rate, including unlaunched attempts. |

Resource hours can include startup, result transfer and time spent waiting
for reconciliation. A stale or `UNKNOWN` worker keeps its reservation. Open
attempts accrue time until completion or resolution. Each report reads the
same attempt records, so refreshing a report or replaying a receipt adds no
extra rows. Sum distinct attempts when combining data exports.

## Price compute

The following rate is a synthetic example in USD per full node-hour. Use a
reviewed rate for your own worker.

```bash
ccq accounting --node worker01 --hourly-usd 2.40
ccq accounting --node worker01 --summary
ccq accounting --node worker01 --clear-rate
```

The price and node capacity used for cost attribution freeze at assignment.
Changing a manual price affects future assignments, including retries.
CloudCluster-managed workers use the offer price in `cloud_bindings` and
reject manual overrides. The attempt field `rate_source` distinguishes
`cloud_binding`, `node_rate`, `missing` and `legacy`. A deliberately entered
zero rate is different from an unknown price. Older attempts retain CPU and
GPU counts from the submission. Without a recorded price and node capacity,
their cost stays unknown.

An attempt's `node_fraction` is the largest of its fractions of registered CPU,
GPU, memory, scratch and task slot capacity. During overlap on a worker, if
the fractions total more than one, CloudCluster divides each fraction by that
total. A legacy attempt counts as a full node in this overlap calculation.
Filtering a report does not reallocate costs to the selected jobs.

For example, two simultaneous tasks might reserve 75% of CPUs and 100% of
GPUs respectively. If those are their largest fractions, they split the cost
of the overlapping hour in a 3 to 4 ratio. A single task with a fraction of
0.75 is attributed 75% of the node price during its own charged time.

**These are allocation estimates.** Compare them with provider invoices
separately. Idle time, changing spot prices, storage, traffic, credits and
provider billing rules can all affect the bill. A managed worker's offer
price can include costs the operator chose to bundle into it.

## Enable weighted fair share

Start by inspecting the projects. This example gives `irqtl` twice the
default weight and enables a queue-wide maximum deduction of 20 points.

```bash
ccq fairshare
ccq fairshare --project irqtl --share 2
ccq fairshare --window-hours 168 --max-points 20
ccq sprio
ccq explain 42
```

Each project defaults to a share of 1. Shares are positive integer weights.
The rolling window defaults to 168 hours and accepts 1 through 8,760.
`ccq fairshare --max-points 0` disables the adjustment and preserves the
configured shares.

1. Count each project's charged CPU-hours and GPU-hours inside the window.
   Include all outcomes. Clip attempts spanning the window to its start.
2. Add one hour of scheduling weight per currently reserved CPU and GPU.
   This includes reservations awaiting launch. The allowance affects scores
   only and never appears in charged hours.
3. Calculate the project's fraction of all CPU use and its fraction of all
   GPU use. A resource with zero total contributes zero. Divide the larger
   fraction by the project's share to obtain `weighted_usage`.
4. Divide each weighted usage by the largest weighted usage, multiply by
   `max_points`, round to the nearest integer and subtract that many points.
   A project with no use receives zero adjustment.

`fairshare_points` ranges from the negative cap to zero. It is added to
priority minus nice plus waiting credit in the [queue score](priority.md).
For equal use, shares of 1 and 2 yield adjustments of −20 and −10 when
those are the only two projects and the cap is 20. Pending work is rescored
on each scheduling pass. A higher share does not guarantee a start time or
reserve a particular worker.

This is a trusted-account queue. Project names are supplied at submission.
Anyone with operator access can change weights and prices. Review the
`FAIRSHARE` and `NODE_RATE` events when auditing changes. The synthetic
tests in `tests/test_accounting.py` use local queue fixtures and simulated
timestamps. They do not validate provider prices or actual resource use.

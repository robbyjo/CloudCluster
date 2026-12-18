# Observing the existing irQTL queues

Run `ccq irqtl` on the results coordinator to print a JSON summary. To inspect a
private copy of the reports with the same directory layout, run
`ccq irqtl --root /path/to/output`. The default root is
`/mnt/disks/sdb/irqtl-analysis/output`.

The command reads six regular reports and, for a terminal eQTL claim, two
additional proof files. It does not connect to workers, inspect
assignments, run irQTL scripts, change limits or submit work. It reports only
aggregate numbers, fixed labels, a timestamp and a publisher verification flag.
Keep the original reports on authorized storage. They may contain more detail
than this summary.

## Reading the summary

| Field | Meaning |
| --- | --- |
| `status` | `ok` means the checked reports passed these consistency checks. `attention` flags a hold, disk pressure or census issue. `unknown` takes precedence for absent, old, invalid or incomplete reports. |
| `queues` | Active, queued and failed model counts from each dispatcher. A historical failed attempt may have a verified replacement. |
| `census` | Counts of accepted results, families without candidates, remaining families, unresolved failures and receipt errors. For each assay, accepted + no candidates + remaining must equal target. `publisher_verified` is the V4 observer's assessment. CloudCluster does no scientific validation. |
| `capacity` | Physical host count, zero caps in the maintenance registry and workspace slots. A live ledger includes a raw slot balance. A verified release instead reports a static allocation. Multiple lanes on the same host count once for physical host totals. |
| `sources` | Per-source state and original publisher age in seconds. A verified eQTL handoff marks eQTL as `terminal` and the ledger as `static`. Live inputs retain their normal freshness checks. |
| `disk` | Publisher's expected and observed host counts, independently counted `distinct_reporters`, volume status counts and the smallest free-space margin above a configured floor, in GiB. The report omits outstanding write commitments. |
| `alerts` | Fixed diagnostic labels. `census.alerts` refers to the upstream alert count. Inspect the existing irQTL monitor privately for details. |

**A positive slot balance cannot authorize an allocation.** The ledger sums
`max(0, total_slots - eQTL_active - reserved_irQTL)` over published lanes
before physical caps. During a drain, `maintenance.all_zero` can appear
alongside positive `reported_slots_before_caps` and finishing jobs. A separate
workspace publisher can also advertise slots. `maintenance.partial_zero`
means at least one observed host has a zero cap. Missing host entries can
indicate dynamic control. Other limits, owner locks, transfers, GPU grants,
local work and cross-project holds are outside this check. Even a clean
summary cannot establish that the host is idle or safe to reboot.

Disk coverage is checked by physical host. One host can report several devices.
The observer groups ledger lanes by the part preceding `::`, excludes
`workspace-for-` entries and maps the coordinator's inventory alias to the
ledger's local entry. It keeps the identities in memory and returns only totals
and fixed diagnostic labels.

Incomplete reports return `unknown` with `disk.incomplete`. A report claiming
full coverage must contain the reported number of distinct physical hosts
(`disk.reporter_count_mismatch`) and match the fresh ledger's physical roster
(`disk.reporter_set_mismatch`). Either mismatch returns `unknown`. A missing
ledger or a stale ledger without a verified handoff prevents a healthy assessment. The publisher counts
devices once per host. Contradictory missing-host records, duplicate device
identifiers on the same host and unusable reporter labels yield `disk.invalid`.

## Sources and freshness

The table uses `M` for `20261208T174159Z_gcp-capacity-review/metadata`.
Each path is relative to the selected output root.

| Source | File | Maximum age |
| --- | --- | --- |
| eQTL | `M/trans-eqtl-production-progress.json` | 180 seconds |
| irQTL | `M/trans-ir-full-production-progress.json` | 180 seconds |
| Ledger | `M/trans-shared-capacity.json` | 180 seconds |
| Maintenance | `M/trans-secondary-cuda-hosts.json`, field `max_combined_native_models` | Static configuration |
| Census | `20261210T145850Z_conditional-trans-retry/artifacts/conditional-trans-completion/latest.json` | 405 seconds |
| Disk | `20261209T183610Z_conditional-trans-disk-watch/metadata/disk-latest.json` | 135 seconds |

Reports are sampled sequentially, so observations can straddle a change.
The snapshot uses the publisher's timezone-aware `utc` timestamp. It withholds
old live reports and timestamps more than five seconds ahead. The only
exception to the maximum ages is the verified terminal pair described below.
Each input must be a regular file no larger than 4 MiB at its original path.
Use trusted, stable directories without symlinks. Missing sources have no
fallback to individual assignments or scientific outputs.

## Verified eQTL handoff

The eQTL progress and shared allocation publishers can stop after the last
eQTL task finishes. The observer checks the following evidence together,
even when one or both reports are still within the live freshness window.

* The final progress report covers 35 panels and 53,912 planned families.
  It shows no active or queued models and no busy workers. A `complete`
  stage requires zero failed models. For `isolated-failures-review`, every
  recorded primary failure must have been resolved by independent verification.
* The fresh completion census must match the primary timestamp, stage and
  counters, show the primary stopped and confirm complete verified coverage
  with no unresolved failures or invalid receipts.
* In the census directory, `eQTL-verified.json` must agree with the census
  and `eQTL-to-irQTL-handoff.json` must bind the exact certificate bytes
  through `verified_eQTL_sha256`. The handoff must confirm a native release
  or preserved lane limits. In the latter case the release's
  `after_sha256` must also match the ledger bytes. An intent file cannot
  establish completion.
* The version 1 ledger must set `eqtl_complete` to true and show zero eQTL
  activity on every lane, including workspace lanes. The allocation must
  exclude eQTL-only slots and release the other lanes to irQTL.

When all checks pass, `sources.eQTL.handoff_verified` is true. Both original
ages continue increasing. The ledger's roster still governs disk coverage
and maintenance checks. Under `capacity.basis = static_allocation`,
`allocated_irQTL_slots` sums lane allocations, including any workspace
lanes. These slots can already be occupied. The observer omits
`reported_slots_before_caps` because live occupancy is unavailable.

Missing or inconsistent evidence yields `unknown` and a fixed diagnostic
such as `handoff.missing` or `handoff.unconfirmed`. Stale report alerts
remain visible if the exception fails. The irQTL progress, disk and
census publishers must keep reporting. Their health checks remain active.
The observer checks agreement among reports. It does not reread scientific
outputs or authorize any scheduling action.

The adapter targets the December 2026 conditional trans deployment. It is
independent of CloudCluster admission controls. Keep the existing dispatchers
in charge of their queues. Do not point a second worker at their active runs,
reuse working directories or resubmit an analysis because a monitor is stale.

## Stage a worker without activating it

Arrange an installation window with the fleet owner for each physical worker.
Confirm the pinned SSH host key, cloud instance ID, private home and free
space. Use a low-priority process on an approved host. For a Windows client
whose pinned profile targets that worker, run
`py -3 -B tools/remote.py install --stage-only`. A profile pointing to the
coordinator stages only on the coordinator. For a private worker behind the
coordinator use the site's verified second hop and the same installer with
`--stage-only`, passing the checksummed release payload over standard input.

Staging writes the versioned release under
`~/.local/share/cloudcluster/releases/`, verifies its manifest and checks
the version. It leaves `~/.local/bin/ccq`, the service manager, the worker
spool and the coordinator queue untouched. Repeating the same stage checks
the existing files. Keep the previous active release available.

Before activation the project owner must exclude the physical host and all
its lanes from both dispatchers and supervised retries. Check that running
attempts and returns have finished and no other scheduler can refill it.
Empty slots, a static ledger and low utilization alone cannot establish release.
Verify a supported persistent spool, site capacity and the worker's private
SSH route back to the coordinator. Qualify the staged release with
`install --test-first` and a disposable queue on an available worker.
Register the existing worker with the agreed limits and leave its node
hold in place. Confirm the expected identity, boot and health on a held
poll before authorizing any production launch. Manually enrolled irQTL
workers never become disposable managed VMs by registration.

## Coordinating an upgrade

CloudCluster [maintenance tickets](maintenance.md) govern enrolled workers only. The irQTL dispatchers must independently preserve ownership of in-flight jobs, verify returned results and authorize any change to their holds. A CloudCluster ticket cannot establish readiness to reboot a shared machine.

Wait for the maintenance owner to confirm reboot and scheduler recovery and provide
a validation window. Verify the CloudCluster hold and reconcile any outstanding
work before updating. The pinned Windows client can then run
`py -3 -B tools/remote.py install --test-first` from a clean reviewed checkout.
This runs the candidate's tests in disposable queues, including a Linux user
systemd scope test. A failed test leaves the previous CLI link in place. It
does not change queue holds, start the worker service or enroll hosts.

Compare `py -3 -B tools/remote.py irqtl` with a contemporaneous dispatcher and
disk report. Check active models and separate recovery jobs independently.
Use `py -3 -B -m tools.check_transport` for an isolated Pageant transport
test. Before enrolling a dedicated worker, confirm exclusive ownership of its
capacity and test its own SSH route, scratch reserve and restart behavior with
synthetic work. Retain the original result validators and publication checks.

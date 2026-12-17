# Scheduled Linux updates

Use a schedule on a dedicated host when the administrator has approved unattended updates. Each worker checks for work on its existing SSH connection. The coordinator handles each request and waits for input. Its own maintenance uses a short-lived command started by a timer. Installing CloudCluster alone enables none of these updates.

**A schedule is due immediately.** By default it also authorizes a reboot if the update requires one. Start with a single test worker and `--no-reboot` to keep reboot approval separate. Coordinate with everyone using a shared VM. CloudCluster can only account for its own jobs.

## Prepare the hosts

Keep the original queue, WAL, result files, worker identities and spools on persistent storage. Use matching CloudCluster versions. Validate boot-time mounts, the user service manager and the worker's unattended SSH route with a verified host key. The account must remain available after logout and return after a reboot. A workstation Pageant session alone cannot provide unattended Linux worker access.

Have an administrator review and install the following local executables on each participating host. Use root ownership, mode 0755 and a directory ordinary jobs cannot modify.

| Installed path | Purpose |
| --- | --- |
| `/usr/local/libexec/ccq-update` | The [Debian and Ubuntu example](../examples/debian-update-reboot.sh) updates OS packages and can request a separate reboot. It leaves the CloudCluster release unchanged. |
| `/usr/local/libexec/ccq-health` | The [read-only example](../examples/ccq-health.sh) checks for a pending reboot, a clean package audit and the optional mount point. Set `expected_mount` in the reviewed copy, for example to `/mnt/worker`. |
| `/usr/local/libexec/ccq-site-health` | Supply a local read-only check for the expected volume identity, services, GPU driver and device count where applicable. Require zero exit only when the host is ready for work. The example rejects an absent site check. |

Hooks receive no arguments. They get a minimal environment with the numeric `CCQ_MAINTENANCE_TICKET` and the action in `CCQ_MAINTENANCE_ACTION`. Use absolute paths. Health checks must return within 60 seconds and be safe to repeat. CloudCluster discards their output.

The package example uses noninteractive sudo. Jobs share their account's permissions. Ticket variables carry no authority on their own. If site policy cannot safely delegate these operations to the account, use [externally managed maintenance](maintenance.md) instead.

## Configure the worker

Keep one running worker per host. While drained and idle, extend the existing [worker service](../examples/cloudcluster-worker.service) with both local hook paths. Preserve its original node name, SSH alias, identity options, spool and scope settings. An example drop-in for `~/.config/systemd/user/cloudcluster-worker.service.d/updates.conf` follows.

```ini
[Service]
ExecStart=
ExecStart=%h/.local/bin/ccq worker worker01 --coordinator coordinator --spool %h/.local/state/cloudcluster/workers/worker01 --systemd-scope --update-hook /usr/local/libexec/ccq-update --health-hook /usr/local/libexec/ccq-health
```

After review, reload the worker's user manager, enable the service for startup and restart the idle poller.

```bash
systemctl --user daemon-reload
systemctl --user enable cloudcluster-worker.service
systemctl --user restart cloudcluster-worker.service
```

Verify the heartbeat with `ccq nodes` on the coordinator. Restore normal admission only when the site's existing holds allow it. The continuous poller starts scheduled maintenance on an eligible heartbeat before claiming new work. Each action runs on the selected worker. A separate worker timer is unnecessary.

## Configure the coordinator

The coordinator needs its normal SSH access, CLI and state directory after startup. Install the [one-shot service](../examples/ccq-maintenance.service) and [timer](../examples/ccq-maintenance.timer) as the same account that owns the queue. The example assumes the default state directory. For a custom queue, put `--state /absolute/path` before `maintenance` in the service's command.

From a reviewed release directory, after checking existing unit files and plans, run the following on the coordinator.

```bash
install -d -m 0700 ~/.config/systemd/user
install -m 0600 examples/ccq-maintenance.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now ccq-maintenance.timer
systemctl --user list-timers ccq-maintenance.timer
```

The timer runs `ccq maintenance tick` about two minutes after user manager startup and five minutes after each run finishes, with up to 30 seconds of jitter. Each invocation advances at most two actions and exits. It can wait for its own local package command. It never loops waiting for remote jobs. A site scheduler can invoke the same command in place of the timer.

## Schedule and inspect

Run these examples on the coordinator. The first worker update runs once. The coordinator repeats every 168 hours after successful completion. Pick separate windows if the targets depend on each other.

```bash
ccq maintenance schedule --node worker01 --no-reboot
ccq maintenance plans
ccq maintenance status
ccq maintenance schedule --coordinator --every-hours 168 --no-reboot
```

Use `--all-nodes` in place of `--node worker01` for the current registered workers. Later registrations need their own schedule. A worker on the coordinator shares the coordinator's reboot and needs the coordinator plan. The scheduler opens one automatic worker ticket at a time. It waits for a fresh, idle worker with no unresolved returns, no active reservations and no conflicting hold. To let a busy worker empty, the scheduler can temporarily withhold new assignments on one due worker while its existing assignments finish. Use the [manual ticket workflow](maintenance.md) when you need an immediate drain.

Coordinator maintenance stops new grants across the queue. Local or unclassified runs and outstanding local acknowledgments block the update. Independent jobs on other hosts can continue. Verify that their data, licenses and other dependencies remain available during downtime. Workers retain output locally, reconnect and recover missing acknowledgments using the saved attempt and receipt digest.

| Update result | Next action |
| --- | --- |
| Exit 0 | The host stays on the same boot and runs health checks in `VERIFYING`. |
| Exit 10 | The ticket enters `NEEDS_REBOOT`. A plan with `--no-reboot` holds there until explicit approval. |
| Any other exit | The ticket enters `FAILED` and stays held for investigation. |

To approve just one reboot, inspect the open ticket and use its actual number. The following example approves ticket 17. Future occurrences still require their own approval.

```bash
ccq maintenance status 17
ccq maintenance allow-reboot 17
ccq maintenance status
ccq events
```

The next eligible heartbeat or coordinator tick can grant the reboot. After a granted reboot, CloudCluster requires a different Linux boot ID. The coordinator also waits for its local workers to report fresh contact on that boot. A new boot after a recorded reboot grant can recover a lost shutdown reply. The next health check must succeed before the prior admission state is restored. Check `ccq maintenance plans` for the recorded outcome and next due time.

## Holds and recovery

- A manual drain blocks a new automatic ticket. A drain recorded during a ticket survives completion. It does not revoke an action already granted. A plain `resume` cannot bypass an open ticket.
- Use `ccq maintenance unschedule --node worker01` or `ccq maintenance unschedule --coordinator` to disable future runs when that target has no open ticket. Keep the timer or poller available for current recovery.
- Inspect `ccq maintenance status`, `ccq events` and the target's `maintenance/` directory under its worker spool or coordinator state. Preserve `update-only-ID.log`, `reboot-ID.log` and the matching JSON receipts. A durable claim without a result needs independent review. Never remove claims to force a replay.
- For a failed check, unexpected boot or interrupted update, inspect the host and confirm the action has stopped. Use `ccq maintenance abort 17 --confirm-stopped --reason "Documented recovery findings"` only after reconciliation. This disables the linked plan and keeps the target drained. Resolve the cause and recheck host health before resuming or scheduling another run.
- Existing `maintenance start`, `apply` and `finish` tickets still use [manual recovery](maintenance.md#recovery). The optional legacy `--maintenance-hook` accepts the combined `update-reboot` action. Scheduled actions use `--update-hook` and `--health-hook` together. A manual ticket must be closed before changing that target's plan.

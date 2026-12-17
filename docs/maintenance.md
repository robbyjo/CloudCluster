# Software updates and reboots

For recurring updates, reboot detection, rolling worker restarts and automatic recovery, see [scheduled Linux updates](continuous-updates.md). This guide covers manually managed tickets.

A maintenance ticket records a durable hold on one Linux worker or the coordinator. The CLI gives you a snapshot and exits. When waiting for results, the coordinator needs no polling process. Workers contact it over their existing SSH channels. If it is unavailable, continuous workers retry with randomized delays up to two minutes.

| Target | What stops | What can continue |
| --- | --- | --- |
| `--node worker01` | New launches on this worker | Its running jobs and returns finish first. Other workers remain available. |
| `--coordinator` | New launch grants across the queue | Jobs already granted on separate hosts keep running. The coordinator can go offline before their results arrive. |

A coordinator reboot is suitable only when the running jobs can operate independently. Verify that their inputs, mounts, checkpoints, licenses and any other services remain accessible. Check other schedulers and projects separately. CloudCluster cannot drain an external dispatcher or inspect its running processes. For the existing irQTL installation follow the [project handoff](irqtl.md) before any host action.

## Prepare once

- Install matching CloudCluster versions on all participants. When upgrading from 0.1, use the ordinary drain and reconcile running work first. Stop old polling clients and reconnect them with the new worker and the original spool. The new coordinator adds tables when it opens the existing queue. Older code does not enforce the maintenance protocol.
- Keep the coordinator database, WAL, results and the complete worker spools on persistent local storage. Use one registration and one spool per VM. CloudCluster compares Linux kernel boot IDs. Do not use separate boot namespaces on one physical worker.
- Set up a continuous worker that comes back after reboot, for example with the [user service](../examples/cloudcluster-worker.service). Verify that its user manager, mounted storage and SSH route are available after boot. The installer does not enable a service. The coordinator needs the CLI, SSH and its state directory available after restart.
- Confirm the machine is dedicated to this maintenance window, or coordinate with all owners. Check free space for work and result copies. The operator is responsible for package policy, logs and host health checks.

## Update through the site's normal management system

Choose one target. Use the returned `id` in subsequent commands. The examples assume tickets 7 and 8.

```bash
ccq maintenance start --node worker01 --reason "Scheduled OS update"
ccq maintenance status 7
ccq maintenance apply 7 --external
```

`start` places the hold immediately. `apply --external` rechecks readiness and records permission for the operator to perform the update and reboot. It runs no commands on that host. If it reports blockers, leave the ticket open and come back later. The external process must keep the host drained through the update and reboot.

Once the host is back, check the package transaction, running kernel, expected mounts, original spool identity, services, network and any GPUs or other devices needed for jobs. Verify the worker has reconnected. Then run the following commands.

```bash
ccq maintenance status 7
ccq maintenance finish 7 --health-checked
```

Repeat for each independent worker. A worker process on the coordinator shares its reboot and uses the coordinator ticket. For example, to let remote jobs run across a coordinator reboot, use the following commands.

```bash
ccq maintenance start --coordinator --reason "Scheduled coordinator update"
ccq maintenance status 8
ccq maintenance apply 8 --external
# Perform the site-managed update and reboot. Reconnect and verify health.
ccq maintenance status 8
ccq maintenance finish 8 --health-checked
ccq status
```

`remote_outstanding` counts active tasks on separate hosts. This count may remain positive at both steps. Local launches and launches without reliable host information block coordinator maintenance. A worker's own running, cancelling or unresolved launches and unacknowledged returns block its reboot. Assigned tasks without launch grants remain parked. A stale heartbeat never releases a reservation. Coordinators with local workers need fresh contact from those workers on the new boot before finishing.

Use `--target-version 0.2.0` on `start` when the target must report that exact CloudCluster version after reboot. It does not select packages or check the OS version.

## Optional local update hooks

Hooks are disabled by default. A site may install a reviewed, executable file at an absolute local path. CloudCluster passes no script or command text between hosts. The hook runs as the local account, without an interactive terminal, with a minimal environment including `CCQ_MAINTENANCE_ACTION=update-reboot` and the numeric `CCQ_MAINTENANCE_TICKET`. It must apply the site's updates, check their success and request reboot only on success.

The [Debian and Ubuntu example](../examples/debian-update-reboot.sh) uses noninteractive sudo to update package indexes, upgrade without removals, check package consistency and request reboot. It does not upgrade CloudCluster itself. Review it separately for each site. Jobs run as the worker account and can use its permissions. Avoid granting that account broad sudo access. Use external maintenance where jobs must have no host maintenance privileges. Ticket environment variables alone provide no access control.

For a dedicated worker, configure its continuous process with the locally installed hook before starting maintenance. Keep its existing spool and service settings.

```bash
ccq worker worker01 --coordinator coordinator --systemd-scope \
    --maintenance-hook /usr/local/libexec/ccq-update-reboot
```

On the coordinator, `ccq maintenance apply 7 --execute` arms the open worker ticket and returns immediately. This replaces the external apply step. The worker claims the ticket on a later heartbeat once its jobs and acknowledged results are clear. It can claim the action only once. A worker that has stopped polling cannot claim an armed ticket.

For the coordinator itself, use `ccq maintenance apply 8 --execute --hook /usr/local/libexec/ccq-update-reboot` instead of external apply. This runs the hook locally after readiness checks. The CLI waits for its own hook to exit or for reboot to disconnect the terminal. It never waits for remote job completion. Verify health and finish the ticket as above.

## Recovery

- `ccq maintenance status` lists all open tickets. `ccq events` records transitions. A new manual drain during maintenance survives completion. Finishing restores the prior hold, which may already have been closed to new work. A plain `resume` cannot bypass an active ticket.
- Workers keep task output and receipts on disk through coordinator downtime. A pending marker is written before upload. If the coordinator already committed the result, a worker checks the receipt digest and recovers its acknowledgment without resending files. An interrupted transfer without a commit restarts from the beginning. A single accepted return releases its reservation once.
- If a hook fails, inspect `maintenance/update-ID.log` under the target's queue state or worker spool. The hold remains. An `EXECUTING` ticket after reboot means the coordinator does not know whether the hook completed. Verify the package transaction and host logs independently before using `finish ID --health-checked --confirm-update`. A changed boot and all other checks are still required. Never repeat a hook on an uncertain grant.
- If the host did not reboot, the update failed, or an unplanned boot occurred before authorization, reconcile the host first. After confirming the action has stopped, use `ccq maintenance abort ID --confirm-stopped --reason "Recorded review findings"`. This leaves the target drained. Review the original work and holds before opening a new ticket or resuming.
- For an unresolved attempt, follow [reconciliation](operations.md#draining-and-reconciliation). A late return after a terminal LOST decision cannot be accepted. Keep the node drained. Stop the poller after checking for running work, match the token and receipt digest to the reviewed decision, and archive that single pending marker outside `pending-returns/` with the review record. Preserve the full attempt directory and result evidence. Restart the same worker and check its heartbeat before proceeding.

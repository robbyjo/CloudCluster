# Compute and storage budgets

CloudCluster can grow and shrink a dedicated GCP worker pool. It uses the existing queue and SSH transport. The planner is provider independent. The GCP implementation operates in one project, one zone and one naming prefix per profile. Keep other schedulers and the coordinator outside that pool.

## Preview before enabling changes

Planning follows the [same task scores as dispatch](priority.md), including per-task adjustments inside an array. All tasks in the array share its concurrency limit. A worker emptying for scheduled maintenance contributes no new slots while its temporary drain is in effect.

Copy [the example](../examples/gcp-capacity.json) to a private file. The names and prices are **illustrative test values**. Replace them with a dedicated project, zone, prefix, a tested machine image and your actual rates. Use net hourly VM rates including your applicable discounts and hardware costs. Boot and data disk rates are separate monthly amounts per GB. The profile needs no credentials. The example disables cloud changes.

From the source directory you can simulate an empty cloud inventory with the local queue. This reads queue demand without running gcloud. A drained cluster proposes no new workers.

```bash
ccq cloud --config examples/gcp-capacity.json --inventory examples/empty-inventory.json plan
```

On the coordinator, use an authenticated gcloud CLI with access to the dedicated resources. The following commands read real cloud inventory but make no provider changes.

```bash
profile="$HOME/.config/cloudcluster/capacity.json"
ccq cloud --config "$profile" inventory
ccq cloud --config "$profile" plan
ccq cloud --config "$profile" sync
```

- The planner simulates filling existing slots first. It applies project restrictions, partitions, CPU, memory, GPU type, scratch, dependencies and array limits. It compares combinations of offers in priority order and prefers lower hourly cost for equal coverage. `search_pruned` indicates a bounded search. No runtime or total bill is predicted.
- `max_nodes` caps managed VMs. `max_new_nodes` limits the planning batch. `max_hourly_usd` caps estimated managed compute spending including existing and joining machines. A missing VM, changed resource ID or unknown rate requires investigation. A held cluster cannot scale up.
- `max_storage_gb` and `max_storage_monthly_usd` cover all managed disks including attached boot disks and detached volumes. A plan can reduce the batch to fit the boot disk allowance. This scope excludes other resources and charges such as egress, snapshots, network infrastructure, licensing and taxes. Configure independent billing alerts.
- Prices come from the profile. Manage and refresh them independently. The planner has no live billing feed or guarantee of the global minimum. Verify that declared capacity fits the machine and image. A GPU label alone cannot attach hardware. Choose machine types with the required hardware built in.
- [GCP Spot VMs](https://docs.cloud.google.com/compute/docs/instances/spot) can be interrupted at any time. Spot offers must restrict their project list to `restart_tolerant_projects`. Use only for work with tested recovery. A stopped VM keeps its boot disk. Resolve interrupted attempts from evidence before further scaling. Heartbeat loss never proves a task stopped.

## Prepare a private worker image

1. Put the matching CloudCluster release, user service and verified SSH route to the coordinator in a dedicated Linux image. Arrange authentication at the site. Never copy a bound spool or a private credential into a shared image. Each VM needs persistent space for its own identity, work and unacknowledged results.
2. The [worker entry point](../examples/gcp-worker.sh) reads only the VM name and numeric instance ID from [GCP instance metadata](https://docs.cloud.google.com/compute/docs/metadata/querying-metadata). Install a reviewed copy as the worker service's executable and configure its SSH alias. Check the required disks, GPU devices and network before starting it. Use an active user systemd manager across logout and boot. Add the scheduled update and health options if the VM participates in [automatic maintenance](continuous-updates.md).
3. The [GCP adapter](../cloudcluster/cloud_gcp.py) creates a named persistent boot disk and a [VM](https://docs.cloud.google.com/sdk/gcloud/reference/compute/instances/create) with no external IPv4 address or attached service account. It uses the project's default network. Verify internal connectivity, package access and the site's network controls before enabling changes.
4. The scheduler records the cloud ID and starts the registration held. It opens the node after a matching heartbeat with a distinct Linux boot ID, an empty pending outbox and enough free scratch plus reserve. An independent manual hold remains in force. A worker that cannot join stalls new purchases. Check the image and route instead of adding copies of a broken worker.

## Apply one change at a time

Set `allow_changes` to true only on an approved profile. Each mutation also requires `--execute` and a live inventory. An inventory file is never accepted for mutations. Run the commands below only on a dedicated pool after reviewing their previews.

```bash
ccq cloud --config "$profile" sync --execute --retire-idle
ccq cloud --config "$profile" changes
```

Each sync can add one worker or retire one eligible worker. It waits for a new worker to join before buying another. To run continuously, review [the optional service](../examples/ccq-elastic.service) and [timer](../examples/ccq-elastic.timer), install them in the coordinator's user unit directory and enable the timer. Ensure gcloud and its configured account are available to the unit. Disable the timer before taking manual control. The installer enables no services.

For a specific offer, use `ccq cloud --config "$profile" add-node --offer small`. To remove a worker, first drain that node and verify all external users, results and storage. Use `ccq cloud --config "$profile" remove-node --node NAME --instance-id ID` with the exact inventory values. Append `--execute` after review.

Automatic retirement requires explicit `--retire-idle`, no matching demand, a fresh healthy heartbeat, no unresolved work, no manual hold or maintenance, no attached data disks, and the configured `idle_grace_seconds`. The node is held again before removal. The adapter [retains disks by default](https://docs.cloud.google.com/sdk/gcloud/reference/compute/instances/delete). Only a boot disk created with `disposable_boot` set to true can be deleted with `--delete-boot`. Use this only when every needed log, checkpoint and result is safely retained elsewhere.

## Manage persistent storage

Drain the target worker and verify it is idle. Use live names and numeric IDs. The examples are previews. Appending `--execute` applies a change.

```bash
ccq cloud --config "$profile" disk add ccq-demo-work --node NAME --size-gb 50
ccq cloud --config "$profile" disk grow ccq-demo-work --node NAME --disk-id ID --size-gb 80
ccq cloud --config "$profile" disk detach ccq-demo-work --node NAME --disk-id ID --unmounted
ccq cloud --config "$profile" disk delete ccq-demo-work --disk-id ID --confirm-delete
```

Without `--disk-type`, addition selects the least expensive allowed type. Use an explicit type for a workload that needs its performance. The adapter [attaches](https://docs.cloud.google.com/sdk/gcloud/reference/compute/instances/attach-disk) new volumes and supports [growth](https://docs.cloud.google.com/sdk/gcloud/reference/compute/disks/resize) only. The operator prepares or grows the guest filesystem and verifies the mount, free space, original spool and registration. Adjust scratch and reserve using `register` with the same remaining settings while drained. Preserve the spool on durable storage. To reduce capacity, migrate and verify the data first. Unmount the old volume before confirming detachment. Detachment keeps its storage allocation. Deletion is a separate permanent action requiring the detached disk ID and explicit confirmation. No timer deletes data volumes.

## Recover an uncertain operation

CloudCluster serializes changes on the coordinator, verifies provider ownership labels and IDs and journals changes before calling gcloud. Do not concurrently replace resources from another control plane. Provider mutations use names after identity checks. If a command times out, new changes remain blocked. Inspect the current inventory, operation outcome, worker and disks independently. After the provider operation has stopped and the state is understood, run `ccq cloud --config "$profile" reconcile ID --confirm-checked --reason "Recorded outcome"`. This closes a pending record without replaying the purchase or deletion. A recovered VM remains drained for review. An orphaned disk remains in the storage budget until explicitly reconciled and removed.

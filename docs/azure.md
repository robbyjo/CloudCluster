# Azure worker pool

The [Azure adapter](../cloudcluster/cloud_azure.py) runs the Azure CLI on the coordinator. It supports on-demand Linux workers with a private network interface and one persistent Standard SSD OS disk. Spot offers, VM identities, public IPs and data disk operations are outside its scope. The [sample profile](../examples/azure-capacity.json) disables changes.

## Prepare a pool

1. Set `project` to the subscription GUID. Select a region, a single availability zone such as `"1"`, a unique lowercase prefix and a dedicated worker resource group. Keep other VMs, disks and network interfaces out of this group. Inventory checks every resource of these three types and stops on unexpected ownership. Keep the coordinator and image gallery separate.
2. Prepare one unused private network interface per potential worker in the worker group. Use names starting with the prefix and a hyphen. Tag each with `ccq_cluster` equal to the prefix and `ccq_kind` equal to `nic`. Record each name and its [resource GUID](https://learn.microsoft.com/en-us/rest/api/virtualnetwork/network-interfaces/get#networkinterface) in `private_nics`. Keep `max_nodes` at or below this count.
3. Give each interface one IP configuration on the specified subnet and attach the named network security group to the interface. Use full resource IDs from the same subscription. Leave public IPs, load balancers, gateways and IP forwarding off these interfaces. Verify the actual security rules, outbound controls and private route to the coordinator separately. The adapter checks the referenced IDs. It never creates or deletes networking resources. Use [Azure CLI NIC inspection](https://learn.microsoft.com/en-us/cli/azure/network/nic#az-network-nic-show) to check the configuration.
4. Pin a private [Azure Compute Gallery image version](https://learn.microsoft.com/en-us/cli/azure/sig/image-version#az-sig-image-version-show) in this subscription and region. Use a [specialized Linux image](https://learn.microsoft.com/en-us/cli/azure/sig/image-definition#az-sig-image-definition-show) with a single OS disk. Specify its full version resource ID ending in a numeric version such as `1.0.0`. Choose an OS disk size at least as large as the source image and verify the guest filesystem has the required usable space.
5. Install the matching CloudCluster release and a reviewed copy of [azure-worker.sh](../examples/azure-worker.sh) as the worker service entry point. The wrapper requests only the VM name and `vmId` through [Azure instance metadata](https://learn.microsoft.com/en-us/azure/virtual-machines/instance-metadata-service#sample-2-track-vm-running-on-azure). Provide unique host and worker credentials at first boot, pin the coordinator SSH host key and verify site mounts and devices before registration. Exclude secrets, prior spool contents and machine-specific identities from the image. Preserve each VM's private spool across reboots.
6. Configure the coordinator's Azure CLI account for the intended subscription. Scope access to reading the image and inventory, joining the reviewed NICs and managing the worker VMs and OS disks. Keep credentials out of the profile. Serialize operations with other cloud administrators. Azure deletion addresses resources by name after the last identity check.

## Preview and operate

Replace all example identifiers, capacities and prices before connecting to a real pool. Use a conservative effective monthly rate per GiB for `StandardSSD_LRS` that covers [Azure disk pricing tiers](https://learn.microsoft.com/en-us/azure/virtual-machines/disks-types#standard-ssds) for every allowed size. Include applicable compute charges in the hourly rate. Set independent billing alerts for the subscription.

Preview the sample against the local queue and an empty inventory without invoking Azure.

```bash
ccq cloud --config examples/azure-capacity.json --inventory examples/empty-inventory.json plan
```

With a reviewed local profile and authenticated Azure CLI, these commands query Azure and preview one addition or retirement.

```bash
profile="$HOME/.config/cloudcluster/azure-capacity.json"
ccq cloud --config "$profile" inventory
ccq cloud --config "$profile" plan
ccq cloud --config "$profile" spawn --offer small
ccq cloud --config "$profile" reap
```

After reviewing the preview, enable `allow_changes` and append `--execute` to the chosen mutation. Follow the [shared operating and recovery procedure](elasticity.md). The sample allows removal after 1,800 idle seconds with both worker minimums set to zero. Keep the timer disabled while qualifying the first worker.

The adapter [creates the managed disk](https://learn.microsoft.com/en-us/cli/azure/disk#az-disk-create), then uses [az rest](https://learn.microsoft.com/en-us/cli/azure/reference-index#az-rest) with a [create-only VM request](https://learn.microsoft.com/en-us/rest/api/compute/virtual-machines/create-or-update?view=rest-compute-2025-04-01). It checks the VM GUID, [disk unique ID](https://learn.microsoft.com/en-us/rest/api/compute/disks/get) and NIC GUID against the resulting attachments. It waits for [VM operations](https://learn.microsoft.com/en-us/cli/azure/vm#az-vm-wait) and verifies detachment on removal. Both attachments use the [Detach policy](https://learn.microsoft.com/en-us/azure/virtual-machines/delete).

Detached boot disks remain in inventory and consume the storage budget. Never reuse a retained disk's worker name. Only a worker created with `disposable_boot` enabled and explicitly retired with `--delete-boot` qualifies for disk deletion. Verify all needed results, logs and checkpoints are preserved elsewhere first. The adapter checks the detached disk again before deletion and leaves the NIC available for another worker.

If a provider request times out or an ID changes, inspect the pending change and Azure activity before reconciliation. A partial creation can leave a billable disk. The adapter avoids automatic rollback. Review and authorize any manual storage cleanup separately.

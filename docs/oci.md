# Oracle Cloud Infrastructure workers

The [OCI adapter](../cloudcluster/cloud_oci.py) manages on-demand virtual machines in one compartment, region and availability domain. Each worker polls the coordinator through the existing private SSH route. This adapter supports Balanced boot volumes. Spot and preemptible capacity, standalone disk changes and bare metal are unsupported.

## Prepare a private pool

1. Configure the OCI CLI on the coordinator under the account running CloudCluster. Allow it to inspect the dedicated compartment, private subnet, image, instances, VNICs, volumes and attachments and to launch and terminate workers and update their boot volume tags. Boot volume deletion is optional. Use a dedicated compartment and subnet, restrict other writers and verify access to the coordinator before launching workers.
2. Copy [the sample profile](../examples/oci-capacity.json) to a private location. Set `project` to the compartment [OCID](https://docs.oracle.com/en-us/iaas/Content/General/Concepts/identifiers.htm), `zone` to the full tenancy-specific availability domain, and `region` to the OCI region name. Replace the prefix, private image OCID and `subnet_id`. The image and subnet must be in the selected compartment. Require a subnet that prohibits public IPv4 addresses. Keep credentials out of the profile.
3. Supply your own compute and storage prices. All sample rates and limits are illustrative. Set `hourly_usd` to the whole worker's hourly compute price and `storage_rates.balanced` to your cost per GB per month including [Balanced performance](https://docs.oracle.com/en-us/iaas/Content/Block/Concepts/blockvolumeperformance.htm). Set [boot size](https://docs.oracle.com/en-us/iaas/tools/python/latest/api/core/models/oci.core.models.InstanceSourceViaImageDetails.html) between 50 and 32,768 GB and large enough for the image. For Flex workers set `ocpus` and `memory_in_gbs` under the shape name in `shape_config`. Set scheduler capacity separately to the CPU, memory, scratch and GPU resources available to jobs after system overhead.
4. Prepare a private Linux image with CloudCluster, a worker service, site-provisioned SSH authentication, verified coordinator host key and a fresh persistent spool. Never clone another worker's identity or pending results. Adapt [the worker entry point](../examples/oci-worker.sh) to the site's SSH alias and mount checks. It reads `displayName` and `id` using [OCI IMDSv2](https://docs.oracle.com/en-us/iaas/Content/Compute/Tasks/gettingmetadata.htm). Ensure the image supports IMDSv2 with legacy endpoints disabled. Configure the service to retry after boot while registration completes.

## Preview and operate

Start with an initialized queue. The offline example uses an empty inventory and makes no OCI calls.

```bash
ccq cloud --config examples/oci-capacity.json --inventory examples/empty-inventory.json plan
```

The following previews use the configured OCI account and read live inventory. The example leaves changes disabled.

```bash
profile="$HOME/.config/cloudcluster/oci.json"
ccq cloud --config "$profile" inventory
ccq cloud --config "$profile" plan
ccq cloud --config "$profile" spawn --offer small --key test-worker-01
ccq cloud --config "$profile" sync
ccq cloud --config "$profile" reap
```

After checking the pool and budgets, enable `allow_changes` on the private profile and append `--execute` to an intended change. Reuse the same `--key` when retrying the same explicit spawn request. The [launch](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/compute/instance/launch.html) requests private networking, disables legacy instance metadata and waits for `RUNNING`. It checks the primary VNIC and [tags the new boot volume](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/bv/boot-volume/update.html) with its owner's instance OCID. A worker remains held until its matching instance heartbeat, distinct Linux boot ID, pending results and free space pass admission checks.

The example's `idle_action` is `remove`. Both minimum counts are zero. A `sync` can add a worker on demand or retire one eligible worker. A `reap` only considers retirement. The sample permits retirement after 1,800 seconds of idle time. Set `idle_action` to `keep` to disable automatic retirement. See [budget and lifecycle controls](elasticity.md).

## Retention and recovery

The adapter checks compartment, availability domain, ownership tags, instance and boot volume OCIDs and [boot attachments](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/compute/boot-volume-attachment/list.html). [Block volume attachments](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/compute/volume-attachment/list.html) prevent removal. Attached Balanced data volumes count in storage usage while attached. Manage external disks separately after detachment. Unsupported volume tiers, ambiguous attachments or conflicting ownership require review.

[Termination](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/compute/instance/terminate.html) explicitly preserves the boot and data volumes. Retained boot volumes remain in inventory and consume the storage budget. Use `--delete-boot` only after independently verifying that all required results, logs and checkpoints are safe. It requires a worker originally marked `disposable_boot`, a verified detached boot volume and a separate [deletion](https://docs.oracle.com/en-us/iaas/tools/oci-cli/latest/oci_cli_docs/cmdref/bv/boot-volume/delete.html) using the original OCID and current ETag.

If an operation times out or ownership checks fail, inspect `ccq cloud --config "$profile" changes` and the actual OCI resources before reconciliation. A launch can leave a running instance or an incompletely tagged boot volume. Resolve inconsistent tags or attachments in OCI after checking the original OCIDs. CloudCluster never rolls back an ambiguous operation automatically.

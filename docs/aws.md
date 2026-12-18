# AWS EC2 worker pool

Use the [AWS profile](../examples/aws-capacity.json) for a dedicated pool of on-demand Linux workers in one account, region and Availability Zone. The [adapter](../cloudcluster/cloud_aws.py) supports one encrypted gp3 root per instance. It rejects Spot, instance-store hardware, additional disks, launch scripts and custom instance profiles. Standalone data disk changes require GCP.

## Preview with synthetic inputs

With an initialized queue, these commands use the local example snapshot. They require no AWS account, credentials or network connection.

```bash
ccq cloud --config examples/aws-capacity.json --inventory examples/empty-inventory.json plan
ccq cloud --config examples/aws-capacity.json --inventory examples/empty-inventory.json spawn --offer small
```

The example offers two CPUs for the `demo` project. An empty queue generates no demand. The identifiers and prices are placeholders. Changes are disabled, both worker minimums are zero and `idle_action` is `remove` with a 1,800-second grace period. Set `idle_action` to `keep` to disable automatic retirement.

## Prepare the account and image

1. Copy the profile to a private file. Set `project` to the quoted 12-digit AWS account ID, then set `region`, `zone` and a unique lowercase `prefix`. Configure an account-owned subnet with automatic public IPv4 and IPv6 assignments disabled. Supply security group IDs in the same VPC. Independently review routes and group rules for private access to the coordinator and approved services.
2. On the coordinator configure an authenticated AWS CLI v2 session. CloudCluster checks the [caller account](https://docs.aws.amazon.com/cli/latest/reference/sts/get-caller-identity.html). Allow EC2 describe calls for instances, instance attributes, instance types, images, subnets, security groups and volumes. Limit launch, [tagging during launch](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/supported-iam-actions-tagging.html) and termination to the dedicated pool. Grant volume deletion only if explicitly needed. Check permissions for the [EBS encryption key](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/AMIEncryption.html). Keep cloud credentials off the workers and out of the profile.
3. Use an [account-owned private AMI](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-images.html) with one EBS root. Match its architecture to the [instance type](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-instance-types.html) and fit its root within `boot_gb` (GiB). Verify the usable CPU, RAM, scratch, reserve and devices declared in `capacity`. Start with synthetic jobs from trusted submitters.
4. Install the matching CloudCluster release and a reviewed [worker wrapper](../examples/aws-worker.sh) in the image. Set the user [service](../examples/cloudcluster-worker.service) to execute the wrapper, keep the user systemd manager active across boots and verify storage before service startup. Arrange unique host and SSH credentials during provisioning, pin the coordinator host key and configure the private SSH alias `coordinator`. Never clone a bound spool or embed private credentials in an image.
5. The wrapper uses an [IMDSv2 token](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/configuring-instance-metadata-service.html) to read the [Name tag](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/work-with-tags-in-IMDS.html) and immutable instance ID. Each worker needs its own persistent spool for pending results and identity. The coordinator holds new workers until a matching, healthy heartbeat arrives.

## Review and operate

Set your hourly compute and monthly gp3 rates, worker limits and [storage budgets](elasticity.md). The planner counts retained roots, including detached volumes. The adapter fixes [gp3 performance](https://docs.aws.amazon.com/ebs/latest/userguide/general-purpose.html) at 3,000 IOPS and 125 MiB/s. The estimates exclude services such as networking and snapshots. Set independent billing alerts.

These commands read live inventory and preview changes.

```bash
profile="$HOME/.config/cloudcluster/aws.json"
ccq cloud --config "$profile" inventory
ccq cloud --config "$profile" plan
ccq cloud --config "$profile" spawn --offer small --key demo-001
ccq cloud --config "$profile" reap
```

After review, set `allow_changes` to true and append `--execute` to the chosen change. A `sync` applies at most one demand-driven launch or eligible retirement. A `reap` only retires an eligible idle worker. For manual removal, drain the worker, check for outside use and pending results, then preview `remove-node --node NAME --instance-id i-...` with the exact inventory values.

Each [launch](https://docs.aws.amazon.com/cli/latest/reference/ec2/run-instances.html) requests one instance without a public IPv4 address or IAM instance profile. It tags the instance and root with `Name`, `ccq_cluster`, `ccq_kind`, `ccq_owner` and `ccq_disposable`. Keep these tags intact. CloudCluster checks the launch token, the instance and root IDs, the attachment and [termination protection](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-instance-attribute.html) before removal. Avoid concurrent operations from other control planes.

**Roots are retained by default.** Automatic deletion is disabled even for disposable roots. Only an explicit `--delete-boot` for a worker created with `disposable_boot: true` permits deletion. Verify all required evidence is safe elsewhere first. The adapter waits for [termination](https://docs.aws.amazon.com/cli/latest/reference/ec2/wait/instance-terminated.html) and [detachment](https://docs.aws.amazon.com/cli/latest/reference/ec2/wait/volume-available.html), then verifies the volume again before any [deletion](https://docs.aws.amazon.com/cli/latest/reference/ec2/delete-volume.html). Retained volumes continue to incur charges until separately retired by the operator.

If a call times out or a check fails, review `ccq cloud --config "$profile" changes` and inspect [instances](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-instances.html) and [volumes](https://docs.aws.amazon.com/cli/latest/reference/ec2/describe-volumes.html) independently. Wait for the provider state to settle. Follow the [reconciliation procedure](elasticity.md#recover-an-uncertain-operation) before requesting further changes.

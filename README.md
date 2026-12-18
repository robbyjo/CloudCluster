# CloudCluster 0.6

CloudCluster is licensed under the [GNU General Public License, version 3 only](LICENSE) (`GPL-3.0-only`).

CloudCluster queues trusted Bash jobs on existing Linux machines. Its coordinator stores jobs, reservations and verified results on one persistent disk. Each worker pulls tasks over SSH and keeps a local copy of its work through coordinator downtime. No coordinator daemon or additional listening port is required.

**Deployment starts drained.** The irQTL adapter observes existing GCP reports. Its output never enrolls machines or gives CloudCluster permission to use capacity. The existing irQTL dispatchers keep their own queues. See [irQTL integration](docs/irqtl.md), [job options](docs/submission.md) and [operations and recovery](docs/operations.md).

## Task priority

`ccq submit --nice -5 job.sh` gives a task five extra points. Use `ccq sprio` to see the score breakdown and `ccq renice 42 --nice 10` to move pending task 42 down the queue. The highest score among tasks that fit runs first. Existing jobs keep their launch grants. See [task priority](docs/priority.md) for arrays, optional waiting-time credit and Slurm comparisons.

## Sharing a cluster

| Goal | Start here |
| --- | --- |
| Attribute CPU-hours, GPU-hours and estimated compute cost | [`ccq accounting --summary`](docs/accounting.md) |
| Give projects a weighted share of capacity | [`ccq fairshare`](docs/accounting.md#enable-weighted-fair-share) |
| Protect the projected start of a large job while short jobs run | [`ccq backfill` and `ccq reservations`](docs/reservations.md) |
| Let urgent work request a checkpoint from a lower-scoring job | [`ccq preemption`](docs/preemption.md) and [a resumable example](examples/checkpoint.sh) |

Accounting records new assignments automatically. The three scheduling policies start disabled. Only checkpoint-aware Linux jobs can be asked to yield. Test a script's recovery in a disposable queue before opting in. Upgrade both ends of every polling session with the same worker spools before using these features.

## Software updates and reboots

[Scheduled updates](docs/continuous-updates.md) can run once or recur. Configure the local update and health hooks first. Use `ccq maintenance schedule --all-nodes --every-hours 24` to update idle workers one at a time. Use `ccq maintenance schedule --coordinator --every-hours 168` with the coordinator timer to schedule it independently. Updates that need no reboot complete on the same boot. A requested reboot requires a changed boot ID and passing health checks before automatic recovery. Add `--no-reboot` to require approval for each requested reboot.

Use `ccq maintenance start --node worker01 --reason "OS update"` for one worker or `ccq maintenance start --coordinator --reason "OS update"` for the coordinator. Each returns a ticket immediately. Check it with `ccq maintenance status`. Starting a ticket holds launches without changing software or rebooting a host.

The coordinator can reboot while independent jobs continue on other machines. Workers retain results locally and deliver them on reconnection. The coordinator never needs to poll for completion. See [maintenance instructions](docs/maintenance.md) for site-managed updates, optional local hooks and postboot checks.

## On-demand workers and idle retirement

Use one queue with separate pool profiles for [Google Cloud](docs/elasticity.md), [AWS](docs/aws.md), [Azure](docs/azure.md) and [Oracle Cloud](docs/oci.md). Request a worker with `spawn`, retire an idle worker with `reap`, or let `sync` respond to queued jobs. [The capacity guide](docs/elasticity.md) covers price selection, budget limits, idle timers and retained storage. Standalone data disk changes are available on Google Cloud.

These commands preview a request and an idle check on an open test queue using the example prices. Change the profile filename to `aws-capacity.json`, `azure-capacity.json` or `oci-capacity.json` to preview another provider.

```bash
ccq cloud --config examples/gcp-capacity.json --inventory examples/empty-inventory.json spawn --key extra-01
ccq cloud --config examples/gcp-capacity.json --inventory examples/empty-inventory.json reap
```

## Check the GCP installation from Windows

The local client reads the host and verified SSH fingerprint from the private, ignored file `.ccq/connection.json`. Run these commands in the CloudCluster folder with Pageant running.

```powershell
py -3 -B tools/remote.py status
py -3 -B tools/remote.py irqtl
py -3 -B tools/remote.py queue --active
```

The same commands on the host start with `~/.local/bin/ccq`. The queue accepts submissions while drained. No new launch is granted until both the cluster and a registered worker are open. To intentionally queue the four small demonstration tasks, run the following command once. The script must be the final argument to the Windows client.

```powershell
py -3 -B tools/remote.py submit --key demo-array-v1 examples/array.sh
```

Use the returned task and batch numbers with `explain ID`, `show ID`, `logs ID`, `verify ID`, `cancel ID` or `cancel --batch BATCH`. A batch's number is its first task ID. Use `--json queue` for automation. Logs and declared outputs are available on the coordinator after verified return.

## Try an isolated queue on Linux

Use Python 3.11+ and Bash. From the source directory on an available test machine, this example gives the demo two concurrent slots and a new, private state directory. It never connects to the deployed queue.

```bash
set -eu
export CCQ_STATE="$(mktemp -d)"
ccq() { python3 -B -m cloudcluster "$@"; }
ccq init
ccq register demo-cpu --cpus 2 --mem 512M --scratch 128M --reserve 256M --slots 2 --project demo
ccq submit --key demo-v1 examples/array.sh
ccq explain 1
ccq resume --node demo-cpu
ccq resume
ccq worker demo-cpu --until-idle --interval 0.5
ccq queue
ccq verify 1
ccq logs 1
printf 'Demo state retained in %s\n' "$CCQ_STATE"
```

## Use existing cloud nodes

1. Install the package on each dedicated Linux worker and on the coordinator. The pinned Windows installer uses `py -3 -B tools/remote.py install` for the selected host. Alternatively, from the source folder use `python3 -m pip install --user .` and check that `~/.local/bin/ccq` is available. Install matching versions on all participants.
2. Initialize the coordinator once with `ccq init`. For a new, dedicated worker with an agreed capacity budget, an example registration is `ccq register worker01 --provider gcp --zone us-east4-a --cpus 4 --mem 16G --slots 2 --scratch 80G --reserve 20G --project demo`. Choose one inventory name and one spool per physical worker. Supply explicit GPU IDs and type for GPU partitions. New registrations start held.
3. From that worker, start `ccq worker worker01 --coordinator user@coordinator` using an existing authenticated SSH route with a verified known host. It uses the coordinator's default state. The local worker option omits `--coordinator`. See the [optional user service](examples/cloudcluster-worker.service). The installer never enables a service.
4. Confirm the heartbeat, storage, project, partition and holds with `ccq nodes`. Only release a dedicated, available node with `ccq resume --node worker01`. A separate `ccq resume` opens the cluster when appropriate. Keep production holds in place through maintenance and never double-book capacity owned by other schedulers.

For a busy fleet, use [inactive staging and controlled handoff](docs/irqtl.md#stage-a-worker-without-activating-it) first. Manually registered workers are outside automatic retirement. Cloud IAM and billing policies remain site-managed. Each task runs on one worker. Project names route tasks within a single trusted account and provide no tenant isolation. CPU, memory, GPU and scratch reservations govern dispatch. Only wall time and routine process-group termination are enforced by the runner.

## Tests

```bash
python3 -B -m unittest discover -s tests -v
python3 -B -m unittest discover -s tests -p test_recovery.py -v
```

The recovery test uses a disposable database and a separate worker spool. It grants coordinator maintenance while a remote job runs, simulates changed Linux boot identities and kills two test coordinator processes, first during execution and again during transfer. It reopens the spool and checks the launch, acknowledgment, acceptance, resource and checksum counts. Package and reboot commands are mocked. No cloud access is needed. Windows with Git Bash can run most tests for development. Linux is the supported deployment platform.

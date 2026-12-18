# Operating the queue

## Placement

Every coordinator command opens the same local SQLite database in `~/.local/state/cloudcluster`. `--state DIR` or `CCQ_STATE` selects another local queue. Each worker uses one long-lived SSH command with the coordinator's `ccq _rpc` on standard input and output, or a local subprocess for same-host execution. Short-lived client commands such as `ccq submit` and `ccq status` can run while the workers are connected. Keep the database, its WAL and results on a persistent local filesystem. Never share the database directly over NFS or object storage.

A worker reports available space on its spool filesystem. A transaction checks global and node drains, partition and project, CPU, memory, scratch, GPU type and device IDs, failure holds, dependencies, parallel array limits and slots. The scratch budget is the smaller of configured scratch and actual free space above the reserve, minus all outstanding commitments. It can count already written space conservatively. CPU and memory budgets are operator-supplied. Exclude capacity consumed by other projects. Only expose GPUs that have been allocated exclusively to this scheduler.

CloudCluster selects eligible tasks by [queue score](priority.md). Ties use earlier task IDs. Smaller work can fill capacity when a higher-scoring job does not fit. Tasks already running keep their resources. For eQTL-first scheduling, one example is `--project irqtl --priority 100` for eQTL and `--project irqtl --priority 10` for irQTL. Use `--after BATCH` when a whole prerequisite batch must succeed before another starts. These settings affect CloudCluster submissions only. Existing independent dispatchers retain their own scheduling policies.

Use `ccq explain ID` for placement constraints and `ccq events --limit 100` for recent transitions. An ONLINE heartbeat describes contact in the last 180 seconds. A long transfer or connectivity loss can make it STALE. The scheduler never releases work on that basis alone. `--until-idle` waits for the node's active assignments and exits if the next poll has none. Other nodes may still have work.

## Restart and delivery

For planned software updates and reboots, use the [maintenance workflow](maintenance.md). It can hold one worker or let the coordinator restart while independent remote jobs finish. The coordinator handles incoming requests and never needs a loop that checks for results.

When using the example worker service, keep `--systemd-scope` enabled. Each attempt runs in a [separate user scope](https://www.freedesktop.org/software/systemd/man/latest/systemd-run.html) so restarting the polling service leaves started runners independent. The worker checks scope creation before polling. A user manager that exits on logout can end every user scope. Check session persistence on the selected worker and drain before any planned stop. A worker VM reboot can interrupt local jobs even when the coordinator is healthy.

To test this configuration on an available Linux host, run `CCQ_TEST_SYSTEMD=1 python3 -B -m unittest discover -s tests -p test_worker_restart.py -v`. It creates temporary scopes and terminates only its own disposable polling processes. It checks the live runner's control group, starts a new poller and verifies a single result.

| Milestone | Durable record | Recovery |
| --- | --- | --- |
| Submit | Project-scoped optional key and SHA-256 of canonical script and settings | Repeat the same key and request to recover task IDs. Changed contents with that key fail. |
| Assign | Task, attempt token, node, devices and reservations in SQLite | An unstarted assignment can be delivered again. A drained cluster or node withholds new grants. |
| Start | Immutable worker request, one committed launch grant, exclusive start marker with process identity | The worker never repeats a committed start. A missing start or vanished runner becomes UNKNOWN after a grace period on a connected Linux worker. |
| Run | Private working directory, stdout and stderr on the worker | SSH loss does not signal the independent Bash runner. The worker process can be restarted with the same identity and spool. |
| Collect | Worker receipt with exit status, times, SHA-256 and byte count per file | A worker reconnects and streams the declared results and logs. A broken transfer restarts from byte zero. Linux reclaims that token's abandoned partial directory on replay. |
| Acknowledge | Committed outcome, worker pending marker and durable local `ack.json` | After a lost reply the worker checks the receipt digest before retransmission. Replay after rename but before commit rechecks the published directory. An identical duplicate cannot trigger a second completion or resource release. |

The coordinator stores results under `results/JOB/ATTEMPT/`. Each accepted success includes both logs and all declared files under `work/`. Failed attempts retain logs and the worker keeps partial files. Use `ccq show JOB` to locate previous attempts and `ccq verify JOB --attempt N` to recheck file integrity. Worker spools default to `workers/NODE` under the worker's state directory. Put `--spool` on durable local storage for production. Retain the whole spool including `identity.json` across reconnects. A different identity cannot take over a node. Do not clone a bound spool.

A receipt confirms process outcome and file integrity. Scientific acceptance belongs to the analysis pipeline. Include domain-specific validators in the Bash job before a successful exit, and preserve separate acceptance records, checkpoints and signing procedures. Exactly-once receipt acceptance cannot guarantee exactly-once external side effects. Prefer create-only publication. Set retries only for repeatable jobs. Worker and coordinator retain evidence. Plan space for both copies and check free space on the result filesystem before large returns.

## Draining and reconciliation

- `ccq drain --reason maintenance` closes cluster admission. `ccq drain --node NAME --reason repair` closes one node. Grants already committed may run. Returns and cancellation continue. Drains persist across restarts and `init`. Check `status`, `queue --active`, the original services and any outside workloads independently before maintenance.
- `ccq cancel ID` withdraws a pending or assigned task. For a started job, CANCELLING retains the reservation until the worker receives the request and returns evidence. A concurrent completion can already have produced files. Cancellation cannot undo writes. Do not terminate a live worker service as a shortcut.
- UNKNOWN, a stale node or a CANCEL_RECONCILE event needs reconciliation. Restore the worker with its existing spool first. Inspect `show ID`, the matching token directory, receipt, start marker, boot identity, process status, output writes and checkpoints. A valid later receipt can still be accepted. Only after independently confirming there is no live execution or recoverable return, use `ccq lost ID --token TOKEN --confirm-stopped --reason 'documented evidence'`. This closes the attempt, rejects late returns and blocks afterok dependents. Any new run needs a new submission decision and key.
- After three consecutive FAILED or TIMEOUT returns on one node, project and partition, that combination pauses. `status` shows the affected scope. Inspect the logs and correct the cause before `ccq reset-failures NODE PROJECT PARTITION`. An explicit global or node hold remains independent.
- Before upgrading, drain and inspect live jobs. Preserve the coordinator state directory and all worker spools. For a cold backup stop writers after reconciliation and copy the whole state including WAL and results. Recover one authoritative coordinator. Never start a second scheduler from a backup against live workers.

## Deployment boundaries

The installer uses a versioned release at `~/.local/share/cloudcluster/releases/HASH/`, a checked file manifest and an atomic `~/.local/bin/ccq` link. It leaves unrelated commands alone. The private Windows configuration is JSON with `target` set to `user@host` and `hostkey` set to the independently verified `SHA256:...` public host fingerprint. PuTTY runs in batch mode with Pageant and no agent forwarding. Do not store private keys, passphrases or cloud credentials in this project.

The worker trusts its coordinator and the coordinator trusts enrolled workers. Use a dedicated account and private routing for that trust domain. Jobs can run arbitrary commands with the worker account's permissions. Do not share this deployment with mutually untrusted users. Logs, scripts, variables, data and the account's accessible cloud resources require the same protection as the workload. No managed cloud API, incoming web service, or additional SSH keys are configured by the installer.

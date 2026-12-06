# Persistence workflow

This Standard Step Functions workflow completed buckets 02–31 for the approved
snapshot. Buckets 00–01 were already loaded. The CloudShell controllers were
retired; execution continues independently of a user session.

The reviewed Glue configuration is version 5.0, two G.1X workers, a 20-minute
timeout, no retries and concurrency one. The workflow checks the script object,
job settings and fresh RDS free-storage metrics. It requires 6 GiB free before
and after a bucket, requests stopping its own active job below 5 GiB, and has a
20,000-second cumulative runtime allowance per workflow execution. This is an
operational compute allowance, not a total billing cap.

The workflow never publishes the Tableau view. Final guarded SQL reconciliation
and publication are separate. Individual bucket transactions are atomic; the
complete refresh is not one transaction. Readers use the gated serving view.

## Files

- `definition.template.json`, `trust.json`, `permissions.json`: canonical ASL and restricted IAM policies.
- `deploy_persistence_workflow.py`: validates and deploys those co-located files.
- The deployment entry point requires `--validate-only` or `--deploy`; it never starts an execution.
- `test_workflow.cjs`: twelve offline simulations using real JSONata expressions.

Before a new deployment, update the pinned account/job/script checksum and
source scope deliberately. Do not rerun an old workflow merely to reproduce the
report; the published snapshot and completion evidence already exist.

## Offline validation

```bash
npm ci --ignore-scripts
npm test
```

Run these commands from this folder. AWS ASL validation and IAM permissions
still require the separate read-only deployment validation step. Never store
runtime credentials, generated deployment records or `node_modules` in Git.

Stopping a Step Functions execution does not necessarily stop an SDK-started
Glue run. Inspect the owned Glue run separately; its 20-minute timeout remains.
On failure, inspect the SQL checkpoints before choosing the first missing bucket
for a new execution. Never run a second controller concurrently.

## Read the state machine in phases

The JSON definition stays machine-readable; this map explains its execution flow.

| States | Responsibility |
| --- | --- |
| `Initialise`, `ValidateStart`, `BudgetBeforeStart` | Validate execution input and remaining compute allowance |
| `ReviewJob` through `NoOtherRun` | Reject changed job/script pins and overlapping controllers |
| `ReadStorage`, `FreshStorage`, `StoragePhase` | Require a fresh RDS metric and route to the current storage check |
| `EnoughBeforeStart`, `StartBucket` | Start exactly one bucket only with sufficient headroom |
| `WaitForJob`, `ReadJob`, `JobState`, `RunningBudget` | Poll the owned run and enforce runtime limits |
| `EnoughWhileRunning` | Check storage during execution and stop the owned run if required |
| `RecordSuccess` through `EnoughAfterRun` | Record completion and require fresh post-run storage headroom |
| `AdvanceBucket`, `MoreBuckets` | Continue sequentially or finish pending final SQL publication |
| `RecordFailure`, `StopIfActive`, `StopActiveJob` | Preserve failure context and attempt to stop the owned active run |
| Named `Fail` states | Stop for investigation rather than silently retrying paid work |

See [the maintenance guide](../../../docs/database/DEVELOPMENT.md) for release
pins, offline checks and restart rules. Repository readability edits are not an
AWS deployment; the utility still validates the historical deployed checksum.

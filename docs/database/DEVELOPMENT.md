# Database code: flow, maintenance and operations

## Start here

Read the module docstring and `main()` first. Each module places its pinned
configuration before conversion/verification helpers and the execution entry
point. Local tests import only helpers: Glue/Spark imports occur inside `main()`.

| Entry point | Scope | Publication boundary |
| --- | --- | --- |
| `glue_load_small_summaries_v2.py` | Five pinned small summaries | All five receivers and success audit commit together |
| `glue_load_reference_lookups.py` | Six pinned station/route versions | Both receivers and success audit commit together |
| `glue_load_persistence_bucket_v2.py` | One of 32 compact persistence buckets | Bucket replacement and checkpoint commit together |
| `deploy_persistence_workflow.py` | Validate or create owned AWS orchestration resources | No loader execution or data publication |

The loaders deliberately remain standalone Glue scripts. They share conversion
and verification concepts, but extracting a common package would introduce an
additional deployment dependency. Keep these helpers consistent through tests;
a future shared module needs its own packaging and integration validation.

## Loading flow

1. Resolve arguments and use the Glue JDBC connection for credentials. Secrets
   and raw JDBC exception messages must not appear in logs or Git.
2. Create a run ID and persist `running` on an independent audit connection.
3. Acquire the loader lock and check pinned sources, schema and row bounds.
4. Convert records explicitly. Reject lossy integers, invalid timestamps,
   nonfinite floats and duplicate source keys. Preserve NULL versus empty text.
5. COPY bounded batches into a temporary receiver with the target constraints.
   Large outputs use a local SQLite ledger instead of keeping all rows in RAM.
6. Compare stage counts and all retained values to source truth. Integers,
   identifiers, dates and flags are exact; float comparisons use 1e-12 relative
   and absolute tolerance.
7. In live mode, replace and verify the target inside the same data transaction.
   Small-summary/lookup dry runs perform staging and audit writes but skip target
   replacement. The production persistence loader has no dry-run mode.
8. Commit verified data and the success audit together. On a caught error, roll
   back data and record a sanitized error type through the audit connection.

A timeout or process kill can prevent failure cleanup. A `running` audit row is
not proof that a job is active or succeeded: correlate its run ID with Glue.

## Persistence publication and recovery

The audit connection marks persistence `loading` before physical replacement.
The session advisory lock serializes persistence writers. Each successful bucket
has a checkpoint for the pinned source report. The view remains unavailable until
`publish_verified_persistence.sql` independently verifies all expected buckets.

On failure:

1. Inspect the Step Functions execution, its owned Glue job/run and sanitized
   audit phase. Stopping the controller does not guarantee its Glue run stops.
2. Confirm there are no participating active writers before retrying. Never
   overlap a CloudShell controller with Step Functions.
3. Compare bucket checkpoints with physical counts for the same source report.
   Resume at the first unverified bucket; do not infer success from console logs.
4. Keep Tableau extracts paused until guarded final publication succeeds. A
   bucket rollback preserves its previous contents, but a full refresh is not
   one atomic snapshot replacement.
5. If disk guards fail, investigate current RDS free storage and retained WAL.
   Database relation size alone does not measure operating-system free space.
   Do not increase limits or resize the database just to bypass a failed guard.

A new full refresh must first confirm source scope and view gating. Never
publish a mixture of reports or run historical setup SQL over populated tables.

## Offline checks

From the repository root, using Python 3.11:

```bash
python3 -m pip install -r requirements-database-dev.txt
python3 -m black --check src/processing/database tests/database \
  src/orchestration/database_stepfunctions/deploy_persistence_workflow.py
python3 -m unittest discover -s tests/database -p 'test_*.py' -v
```

From `src/orchestration/database_stepfunctions/`:

```bash
npm ci --ignore-scripts
npm test
```

The scoped GitHub Actions workflow repeats these checks without AWS credentials
or AWS calls. It does not prove Glue/JDBC integration, IAM permissions, full-data
runtime or RDS capacity. Recorded integration evidence covers the historical
validated deployment; local formatting checks are not a replacement for it.

## Release discipline

Readability edits change file bytes even when executable logic is unchanged.
Historical evidence and `SCRIPT_SHA` in the deployment utility refer to the
previously validated AWS loader. Do not replace those historical checksums with
new hashes merely to make deployment validation pass.

For a deliberately approved future release:

1. Review the diff, run offline checks and record candidate script SHA-256 values.
2. Choose a new S3 script key and record the source revision and checksums. Keep
   the prior script/configuration available for rollback; never overwrite a
   running job's script object.
3. Review Glue job settings, source pins, schema compatibility and capacity.
   Update candidate job/utility script-key and checksum pins together, after the
   matching script is uploaded. The current utility fails closed on drift.
4. Run AWS read-only validation before deployment. `--validate-only` makes no AWS
   mutations but does write the generated local pinned definition.
5. Review compute/storage cost before any live integration run. Dry runs also
   consume Glue compute and use temporary database storage.
6. Record deployment revision, job/run IDs, reconciliation and rollback decisions.
   Publish only after successful reconciliation; do not auto-publish from CI.

No AWS resource, deployed script, schedule or database data is changed by these
repository readability and CI improvements.

# PostgreSQL Gold serving layer — completed 2 December 2026

Six approved summaries and versioned stop/GTFS route lookups were loaded,
reconciled and checked for repeatable loading.

| Serving output | Rows |
|---|---:|
| weather_impact | 72 |
| stop_differences | 39,215 |
| elevation_patterns | 161 |
| network_hotspots | 78,681 |
| temperature_comparisons | 443 |
| network_persistence | 17,174,568 |
| station_lookup | 630,343 |
| gtfs_route_lookup | 31,129 |

## Architecture and decisions

RDS PostgreSQL 18.3 in us-east-1 uses the existing fixed 20 GiB allocation.
Database `datavault`, schema `gold`. Full events and weekly evidence remain in
S3. Summaries and versioned lookups support SQL and Tableau extracts.

The group approved a compact persistence projection after sampling estimated
17.07 GiB for the original layout and 9.87 GiB without five supporting arrays.
Every group and scalar result is retained. `observed_service_dates`,
`valid_week_starts`, `eligible_week_starts`, `weather_products` and
`weather_models` remain in the exact approved S3 outputs. The final measured
persistence table/index allocation was 9,698 MB; database size after lookup
reruns was 10,155 MB. These PostgreSQL-reported values are not RDS free space.

Persistence physical storage has 32 bucket partitions. A validated source hash
checks that each row belongs to its approved bucket. The unique grain includes
bucket ID; cross-bucket correctness depends on that mandatory hash check.
`gold.network_persistence` is a read-only serving view, gated until all 32
checkpoints match one approved snapshot and publication status is `ready`.
Bucket transactions allow rollback/restart without a second full dataset copy.
Keep Tableau extracts paused during refresh; this is not one atomic year-wide
replacement or a guarantee for arbitrary long-lived reader snapshots.

The two lookup keys are `(reference_feed_version, stop_id)` and
`(reference_feed_version, route_id)`. Six versions used by persistence are pinned:
20261104, 20261107, 20261111, 20261114, 20261118 and 20261121. All inspected lookup
rows are retained, including platforms and out-of-study locations. DIDOK is not
unique across platforms/feed versions: do not join unversioned station summaries
to raw lookup rows on DIDOK and multiply measures. Ist-Daten line codes are not
mapped to GTFS routes without an approved crosswalk.

## Implementation and setup

Production scripts are under `src/processing/database/`:

- `glue_load_small_summaries_v2.py`: exact approved paths; five small summaries.
- `glue_load_persistence_bucket_v2.py`: one complete approved compact bucket.
- `glue_load_reference_lookups.py`: pinned Silver stops and range-read `routes.txt` from Bronze ZIPs.

Exploratory metadata/storage/rollback scripts are omitted from the submission;
their measured capacity and rollback results remain in the evidence.
The AWS-managed controller is under `src/orchestration/database_stepfunctions/`.
The repository scripts now include readability improvements. Historical evidence
checksums still identify the deployed scripts that produced those results.
These source edits have not been deployed to AWS; follow the release notes in
[the maintenance guide](DEVELOPMENT.md) before any deployment.

For an entirely new database, the original receiver DDL in
`sql/gold_postgresql.sql` creates the original receivers first. Then review and
apply these files from `sql/database/` in order:

1. `roles_and_access.sql`: permission roles and login names, with no passwords.
2. `proposed_additions.sql`: original additional receivers (historical initial layout).
3. `loader_setup.sql`: load audit table and temporary-table permission.
4. `setup_compact_persistence.sql`: guarded migration of the EMPTY persistence receiver.
5. `setup_reference_lookups.sql`: versioned lookup receivers and grants.
6. After loading/reconciliation only: `publish_verified_persistence.sql`.

These are reviewed setup/migration scripts, not a blind idempotent bootstrap.
Several deliberately fail if objects already exist; compact migration refuses
nonempty old data and unknown dependencies. Do not run the historical initial
DDL over the completed database. Set account passwords privately with psql
`\password`; retain Glue JDBC credentials in the existing connection, not Git.
Loader logins inherit `gold_loader`; Tableau inherits `tableau_reader` and cannot
modify the serving data or read persistence physical tables directly.

## Repeatability and reconciliation

Loaders stage and verify source counts, NULL-safe keys and every retained value
before publication. Bulk JDBC COPY and local disk-backed verification avoid
millions of per-value Python/JVM calls. Double comparisons use 1e-12 absolute
and relative tolerance; integers/booleans/dates/keys are exact.

Five small summaries and both lookup tables passed identical full live reruns.
Persistence bucket 00 passed a real full-bucket rerun; the 32-bucket temporary
test covered rerun, duplicate rejection, forced-error rollback and restart.
The same guarded replacement implementation loaded all 32 production buckets.
An entire second 17-million-row refresh was not run solely for testing.

Independent SQL counts matched 32 persistence buckets / 17,174,568 rows, with
zero bucket mismatches. All 63,446 used versioned stop keys and 3,750 GTFS route
keys matched lookup rows. Actual `tableau_user` logins/read tests passed; tested
lookup INSERT/UPDATE/DELETE/TRUNCATE permissions were all false.

Audit tables: `load_audit.gold_load_runs`, `load_audit.persistence_bucket_loads`
and `load_audit.persistence_publication`. Source reports, paths, pins, checksums,
counts, timings and success/failure evidence are recorded. Initial summary
JDBC timeouts and early reserved-argument/old-upload failures were corrected;
see the evidence for exact run IDs and explanations. Failure records from jobs
terminated before audit cleanup were corrected from `running` to timeout failure.

PostgreSQL DELETE/INSERT lookup reruns retain old tuple allocation until vacuum
or reuse. Larger relation allocation is not duplicate live rows. No VACUUM FULL,
RDS resize or deletion of historical Gold sources was performed.

## Evidence and offline checks

`evidence/task4_task5_completion.json` is the final scope/status index. Other
JSON files preserve evidence captured at different phases; their earlier
`pending` statuses are historical, not the final completion status. Values came
from user-supplied AWS and PostgreSQL outputs and were saved without passwords.

From the repository root:

```bash
python3 -m unittest discover -s tests/database -p 'test_*.py' -v
```

For workflow simulations, see the orchestration folder's README. These local
tests make no AWS calls. AWS integration evidence is recorded separately; rerun
costs must be reviewed before launching any new Glue job. No schedules were
created for these database loaders, and existing project schedules were not
changed. Full event/weekly evidence and original Gold sources remain in S3.

## Understanding and maintaining the code

See [DEVELOPMENT.md](DEVELOPMENT.md) for the execution flow, transaction boundaries,
offline checks, deployment sequence and failure-recovery procedure.

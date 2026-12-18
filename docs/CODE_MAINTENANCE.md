# Code maintenance and offline verification

## Start with the correct entry point

The main-script table in the root README maps each deployed pipeline stage to its source. The database-specific release procedure is in `docs/database/DEVELOPMENT.md`.

- **Current pipeline:** Lambda collectors/decoding, hourly Silver staging and selection, `glue_stop_event_analysis.py`, `audit_stop_event_analysis.py`, the integrated/batched summaries, and the database loaders/controller.
- **Historical validation:** `glue_gold_analysis.py`, `glue_gold_analysis_temperature.py`, `glue_hotspot_persistence_pilot.py` and `glue_hotspot_coverage_check.py` document earlier outputs or bounded checks. Retain them for provenance; they are not interchangeable with the full-period continuation.
- **Local prototypes:** `experiments/local_processing/` contains the early pandas deduplication and Ist-Daten preparation scripts. `src/experiments/` holds the earlier weather collectors. `experiments/collection_cadence/` preserves the local collection experiment. These are not scheduled jobs.
- **Local additions:** daily ingestion and Silver-repair utilities need their own deployment/configuration review. Their presence in this checkout does not prove that this version is deployed.

Do not delete a historical script merely because another file has a similar name. Approved manifests and checkpoints may depend on its exact schema or bytes. In particular, `glue_gold_persistence_batched.py` validates a SHA-256 fingerprint of the original integrated implementation; that source is intentionally left byte-for-byte unchanged.

## Comments and checks

Module documentation explains inputs, outputs and invocation. Function docstrings explain the non-obvious contracts: missing versus zero delays, UTC windows, versioned keys, checkpoint identity and publication order. Comments should explain **why** a rule exists rather than repeat each assignment.

The review retains these essential checks:

| Check | Failure it prevents |
| --- | --- |
| Missing source, schema and reference-version checks | Partial inputs or mismatched timetable labels |
| Duplicate/event-key and deterministic bucket checks | Repeated predictions or misplaced groups inflating results |
| Pinned path, checksum and plan checks | Mixing retries, deployments or snapshots |
| Counts and retained-value reconciliation | Silent loss, conversion errors or altered measures |
| Transaction/rollback, free-space and publication gates | Partial results, storage exhaustion and unsafe reader access |

No validation was removed simply to reduce line count. The simple AST review found no unused imports in the maintained source. Hash-pinned and compatibility scripts were not broadly reformatted or deduplicated into new shared modules: Glue deployment packaging and historical checkpoint contracts must remain explicit.

## Run checks without AWS

From the repository root:

```bash
python scripts/check_python.py
python -m unittest discover -s tests/database -p 'test_*.py' -v
python -m unittest discover -s tests -p 'test_local_gtfs_collector.py' -v
python -m unittest discover -s tests -p 'test_glue_diagnostics.py' -v
npm ci --ignore-scripts --prefix src/orchestration/database_stepfunctions
npm test --prefix src/orchestration/database_stepfunctions
```

The syntax pass compiles in memory without imports or generated caches. Python loader/local-collector tests use fixtures and mocks; workflow tests simulate AWS calls. Four Spark diagnostic tests skip when PySpark is unavailable; a passing offline suite does not establish a complete Glue integration run.

CI uses read-only repository permissions, disabled checkout credential persistence, job timeouts, cancellation of superseded runs, and a locked Node dependency. It now checks syntax across the pipeline and executes the existing Silver contracts alongside loader/workflow tests. CI does not deploy or require AWS secrets.

## Release discipline

1. Review `git diff` and run the offline checks; keep generated data, credentials and build bundles out of Git.
2. Check any changed script against stored checksums, manifests and runtime arguments. Code comments also change deployed bytes.
3. Review paid AWS actions separately before upload, job launch or schedule changes. This cleanup did not perform them.
4. Deploy a reviewed version only through the existing service-specific process. Preserve the original reports and identify a new run/deployment when relevant.
5. Verify actual runtime results before updating approved pointers, database publication or Tableau extracts. Never relabel historical reconciliation evidence as validation of revised source.

The small local GTFS downloader now has a 45-second HTTP timeout and reads its token at call time. It creates an output only after a successful response. This improves the local helper and does not change the scheduled Lambda collector.

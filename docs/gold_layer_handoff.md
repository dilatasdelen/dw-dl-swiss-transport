# Gold layer handoff — approved analysis snapshot through 25 November 2026

## Completed processing

The event audit passed for 381 approved service dates from 9 November 2025
through 25 November 2026, including 364 historical dates. Historical 19 October
2026 remains an explicitly known upstream omission. Sixty missing Silver hourly
processing windows were repaired; no deferred dates remained at this cutoff.
GTFS route IDs are retained with their Static feed versions. Ist-Daten line IDs
remain source-native; sources and time statuses are not merged.

The full-period summaries and persistence continuation finished successfully.
All 56 selected service weeks and 32 deterministic final-summary buckets have
completion checkpoints. The supplied final report records zero duplicate keys
and invalid metric rows for the six summary outputs. Every final bucket was
validated independently; cross-bucket group uniqueness is enforced by the
validated deterministic hash bucket assignment. This handoff checks the report
and path mappings; it is not an independent full S3 row rescan.

## Exact input and output pointers

Approved event manifest:
`s3://datavault-v2/quality/stop_event_analysis_audit/run_id=4efac5fc48a24a97ab2554d33f2e44c5/input_manifest.json`

Final summary report (authoritative output mapping):
`s3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json`

Stable integration pointer:
`s3://datavault-v2/quality/gold_analysis_integration/latest_successful.json`

Pin the immutable final report for this snapshot. The stable pointer can change
on a later successful refresh. The companion `gold_summary_handoff.json` copies
its exact output mappings for review and loader preparation.

| Dataset | Rows | Handoff meaning |
| --- | ---: | --- |
| weather_impact | 72 | RQ1 category and adverse/normal metrics |
| stop_differences | 39,215 | RQ2 station differences and screening |
| elevation_patterns | 161 | Original elevation/weather category layout |
| network_hotspots | 78,681 | Original descriptive rankings; not recurrence |
| temperature_comparisons | 443 | RQ3 hot/cold minus normal temperature |
| network_persistence | 17,174,568 | RQ4 recurrence, sparse flags and weather scopes |
| network_persistence_weekly | 136,496,468 | Internal S3 evidence including usable-delay arrays |

The five reused outputs reside in validated `attempt=.../` folders under
`gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/`.
Persistence outputs are under
`gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/`.
Use the report's exact `path` or `paths` values; do not glob all attempt folders.
`network_persistence` has 32 approved paths and weekly evidence has 56.

The original `gold/analysis/` folders were not overwritten. Loading them instead
of the pinned final report would load the older summary snapshot.

## Interpretation and limitations

Temperature thresholds, units, concurrent conditions, reference groups and
source/status separation are documented in `temperature_rules_and_validation.md`.
Weekly severity/coverage rules and pilot evidence are documented in
`hotspot_persistence_rules.md`. Rules remain versioned as
`research-summaries-v3-integrated` and `hotspot-persistence-v2-weekly-pilot`;
retaining the latter label preserves lineage despite the completed full-period
run. The bounded implementation version is `bounded-weekly-persistence-v1`.

Five-week pilot examples and direct artifact checks passed, followed by a
one-week bounded reconciliation against 2,717,464 pilot groups with zero count
or weekly-flag mismatches. Full-period outcome totals should not be confused
with those earlier pilot totals.

Partial boundary/source-version weeks remain explicit evidence and may contribute
to pooled delay metrics; they do not qualify as valid recurrence periods. Native
GTFS routes are never linked across versions without a validated crosswalk.
Short-version groups can therefore remain unclassified. Ist-Daten line continuity
is an analysis assumption, not a validated cross-source route mapping.
Coverage is a source/version observation screen, not scheduled-service reliability.

Normal/adverse comparisons are descriptive and often sparse. Preserve sparse
flags, unknown weather and date coverage. The `all` weather scope overlaps
normal/adverse/unknown: never sum scopes. Likewise select one temperature
comparison scope to avoid double counting. Weather product/model arrays retain
lineage and must be reviewed if more than one model appears.

## Database and visualization boundary

Gold processing for this pinned snapshot is complete. PostgreSQL loading,
reconciliation and Tableau development are separate work.

Keep the full event history and weekly evidence in S3. The weekly usable-delay
arrays are internal percentile evidence and must not be copied into PostgreSQL.
The original four SQL summary layouts were preserved. Add reviewed definitions
for `temperature_comparisons` and `network_persistence` before loading them.

At 17.17 million rows, `network_persistence` is not a small lookup. Review its
compressed/uncompressed footprint and create an explicitly documented serving
subset/roll-up or extract for the 20 GB RDS instance if necessary. Do not silently
drop sparse groups from the Gold dataset or label a filtered load as complete.
No new database instance or larger RDS storage is authorized by this handoff.

## Files and retention

Save the current scripts, both rules documents, this handoff and the exact JSON
output mapping in the repository. Copy updated documents from Downloads/dwdl;
older repository copies are not automatically synchronized.

Keep approved source/event paths, output checkpoints and referenced final paths
through submission. Do not delete failed attempts by guessing: identify the
unreferenced attempts first. The two-day lifecycle rule is limited to
`tmp/gold_analysis_integration/`, not Gold outputs or checkpoints.

Weekly event refresh remains enabled for Sunday 03:00 UTC with a two-day lag.
It does not automatically recompute these final summaries. Agree on the final
collection cutoff, then deactivate the scheduled trigger. Any later summary
refresh needs a new pinned snapshot and its own validation.

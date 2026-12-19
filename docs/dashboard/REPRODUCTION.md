# Reproducing the final dashboard data

These are the one-off analytical entry points used for the submitted Tableau workbook. The scheduled collection, Silver/Gold processing, and PostgreSQL loading remain documented in the root README. The packaged Tableau workbook contains the final extracts, visual design, filters, map geometry and workbook calculations. The scripts here reproduce the principal data transformations and extract rows without editing the workbook XML.

Run the local commands from the repository root after installing `requirements.txt`. The default working directory is `data/dashboard/` (ignored by Git); set `DASHBOARD_DATA_DIR` to use another directory. Source extracts, CSVs, Parquet files, execution ledgers and generated results belong in that directory. The optional profile export requires `tableauhyperapi` and uses local Hyper databases with telemetry disabled. AWS commands use your configured credentials; no credentials belong in the repository. The Glue refresh requires paid computing, and S3 extraction incurs request charges; the local transformations can be checked using saved inputs.

## RQ1 and RQ3: selective summary refresh

The source of the final one-off Glue execution is `src/processing/rq_dashboard_summaries.py`. Its successful run was `rq13-20261205-1823ef3a`, using the approved manifest:

```text
s3://datavault-v2/quality/stop_event_analysis_audit/run_id=91f1eb9e3f96448fad7510e16e93b412/input_manifest.json
```

The Glue script takes `--DATA_BUCKET`, `--RQ_MANIFEST_KEY` (the object key above) and `--RQ_RUN_NAME`. Use a fresh isolated name of the form `rq13-20261205-<8 hexadecimal characters>` for any authorised rerun. It writes with `errorifexists` and validates row counts and unique keys. The successful run produced 14,771 weather-time rows and 4,064 temperature-time/canton rows in its `gold/analysis_integration/run_id=rq13-20261205-1823ef3a/` prefix. Its report is under the equivalent `quality/gold_analysis_integration/` run prefix. Both output datasets use explicit source, timing status, event type and analysis-period dimensions.

Using the local copies of the successful run's `weather_impact_time` and `temperature_comparisons_time_canton` Parquet datasets:

```bash
python -m src.processing.dashboard.prepare_time_trends --rq1 data/dashboard/weather_impact_time --rq3 data/dashboard/temperature_comparisons_time_canton
```

This produces 51 overall RQ1 weather-category rows, 7,276 RQ1 trend rows and 3,174 RQ3 trend rows in CSV form. History covers 9 November 2025–8 November 2026; GTFS-Realtime covers 9 November–5 December 2026. RQ2 and RQ4 reuse the earlier approved summaries; the RQ3 overall comparison also uses the original summary. Percentiles are computed by the Glue job at the requested grain rather than averaged in Tableau.

## RQ2 and RQ3: profile extracts

The underlying RQ2 `stop_differences` and RQ3 `temperature_comparisons` are produced by the integrated Gold code and loaded into PostgreSQL. The RQ2 station labels, coordinates, canton geometry, ranking and selection interactions are stored in the published workbook. The stop profile is derived from its `rq2_stop_weather_boundaries.hyper` member; the RQ3 overall profile is derived from a local Hyper export of `gold.temperature_comparisons` from the November load.

```bash
python -m src.processing.dashboard.prepare_reference_profiles rq2 data/dashboard/rq2_stop_weather_boundaries.hyper
python -m src.processing.dashboard.prepare_reference_profiles rq3 data/dashboard/temperature_comparisons.hyper
```

The outputs contain 240 normal/adverse station profile rows and 216 temperature profile rows. The minimum observation threshold and source-specific timing status are preserved. The Tableau workbook is available via the public link in the root README.

## RQ4: final weather-specific recurrence coverage

1. Execute the read-only `sql/dashboard/rq4_shortlist.sql` against the pinned November PostgreSQL serving snapshot, export its rows with headers as `data/dashboard/rq4_full_for_extract.csv`. The shortlist contains up to 20 overall-coverage-qualified groups per canton, weekday/weekend and hour, with all/normal/adverse rows: 2,394 groups, 7,182 rows. The ranking order and native stop/line/version keys are retained.
2. Use the approved Gold report mapping in `docs/database/evidence/approved_load_scope.json` to read the final 32 persistence output prefixes, or use a saved candidate-evidence CSV locally. Coverage is `valid_weeks / (observed_weeks - incomplete_version_weeks_observed)` for each weather condition separately. At least five valid weeks and 50% coverage are required for both conditions; recurrence continues to use `weeks_above_threshold / valid_weeks`.

```bash
# Optional bounded S3 read of the pinned persistence output:
python -m src.processing.dashboard.check_weather_opportunities --manifest docs/database/evidence/approved_load_scope.json
# Offline repeat of the calculation from a previously saved candidate-evidence CSV:
python -m src.processing.dashboard.check_weather_opportunities --evidence data/dashboard/saved_rq4_weather_opportunity_comparison.csv
```

The S3 entry point caps the read at 1 GiB, 1,300 GETs and 100 LISTs and validates Gold counts against the shortlisted rows. The offline entry point performs no S3 calls. Both produce the candidate-evidence CSV, `rq4_dashboard_rows.csv`, and `rq4_time_slot_coverage.csv` (192 heatmap slots). They retain 2,394 ranked groups and classify exactly 259 as weather-comparable. Unsupported weather-condition chart values are suppressed. Overall recurrence and the shortlist are preserved.

3. Optional repeat of the public line-label enrichment used by the final ranking (from the 21 and 25 November 2026 Ist-Daten files):

```bash
python -m src.processing.dashboard.fetch_line_labels 2026-11-21
python -m src.processing.dashboard.fetch_line_labels 2026-11-25
python -m src.processing.dashboard.resolve_line_labels
```

The resolver uses stop/line evidence, then a unique line-level label if available. The final `rq4_dashboard_labeled.csv` has 7,182 rows. Ambiguous or unresolved labels retain the native line identifier. The evidence JSONs can be reused locally without downloading the public files again.

## RQ1: arrival prediction pilot

The final pilot is fixed to Luzern, Bahnhof on 25 November 2026 (07:06–09:59 local scheduled arrivals). It matches unique, non-cancelled VBL Ist-Daten `REAL` arrivals to matched GTFS-RT Silver prediction history by line, platform and scheduled time. Five lead times use the latest prediction available by each cutoff; the availability timestamp is the later of feed publication and capture time. The final five routes are VBL 1, 2, 6, 7 and 14.

If the saved source extracts are unavailable, the public actual-arrival extractor reads the provider's 25 November Ist-Daten file. The three Silver preparation commands read the approved `v1.complete.json` checkpoints for UTC hours 06, 07 and 08, including the 08:00–08:05 local boundary window from the preceding hour. They have separate persistent local read-budget ledgers and perform read-only S3 calls.

```bash
python -m src.processing.dashboard.luzern_pilot_public
python -m src.processing.dashboard.luzern_pilot_public --extended
python -m src.processing.dashboard.luzern_pilot_silver
python -m src.processing.dashboard.luzern_extend_silver
python -m src.processing.dashboard.luzern_fill_boundary
```

Once the two public arrival CSVs, three Silver arrival Parquet extracts, and corresponding `*_silver_report.json` files are in the working directory, the following commands run offline:

```bash
python -m src.processing.dashboard.luzern_pilot_match
python -m src.processing.dashboard.luzern_pilot_match --extended
python -m src.processing.dashboard.luzern_rematch_boundary
python -m src.processing.dashboard.luzern_pilot_plot_data
```

The boundary reconciliation restores seven arrivals with incomplete lead-time coverage. The final matched cohort has 180 arrivals (58, 24, 28, 41 and 29 on lines 1, 2, 6, 7 and 14), each with all five forecasts and a `REAL` actual arrival. The output CSV contains 720 plot rows including actual delays, the one-minute forecast, and the five-to-one-minute revision range. This is the data used in the published pilot visualization.

## Verification

Run the compact coverage and forecast-selection tests with `python -m unittest discover -s tests -p test_dashboard_reproduction.py -v`. The offline transformations can be run with the saved approved extracts. The local verification reconciled the output counts and final analytical values against the packaged dashboard extracts without launching Glue, querying a database or making any S3 requests. The scripts reconstruct analytical rows; the published workbook supplies the final presentation and interaction layout.

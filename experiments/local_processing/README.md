# Historical local processing prototypes

These early pandas scripts run against ignored `data/raw/` inputs from the repository root. They are retained as project history, not used by the scheduled AWS pipeline:

- `gtfs_rt_dedup.py`: local snapshot settling against downloaded GTFS Static files.
- `istdaten_process.py`: local chunked CSV-to-Parquet preparation.

The maintained AWS stages are `src/processing/glue_staging_silver.py`, `glue_event_selection.py`, `glue_istdaten_stop_events.py` and `glue_stop_event_analysis.py`. Their source-specific timing, version and lineage contracts should be used for analytical results.

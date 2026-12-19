"""Recreate the final selected-stop and overall temperature profile rows.

Read local Hyper extracts only. Tableau's packaged workbook retains its map
geometry, interactions, and formatting.
"""

import argparse
from collections import defaultdict
import csv
from pathlib import Path
from shutil import copyfile
from tempfile import TemporaryDirectory

from tableauhyperapi import Connection, HyperProcess, TableName, Telemetry

from .settings import DATA_DIR


TABLE = TableName("Extract", "Extract")
SOURCES = {"istdaten": "Ist-Daten REAL", "gtfs_rt": "GTFS-RT predictions"}
ELEVATIONS = {"low": "Low (<500 m)", "medium": "Mid (500–999 m)", "high": "High (≥1,000 m)"}
SCOPES = {"all": "All weather conditions", "none": "No rain/snow/strong wind"}
METRICS = (
    ("Median delay (s)", "median_delay_s", "median_delay_difference_s", 1),
    ("P90 delay (s)", "p90_delay_s", "p90_delay_difference_s", 1),
    ("Severe-delay rate (% / pp)", "severe_delay_rate", "severe_rate_difference", 100),
)
RQ2_FIELDS = ("station_id", "weather", "median_arrival_delay_s", "observation_count")
RQ3_FIELDS = (
    "source_view", "event", "metric", "elevation", "temperature", "weather_scope", "coverage",
    "observed_range", "normal_range", "metric_units", "estimate", "change", "observations",
    "observed_days", "normal_observations", "normal_days",
)


def selected_stop_rows(db):
    stops = db.execute_list_query(f"""
        SELECT station_id, normal_median_delay_s, adverse_median_delay_s,
               normal_observation_count, adverse_observation_count
        FROM {TABLE}
        WHERE source_type = 'istdaten' AND status_group = 'REAL' AND event_type = 'arrival'
          AND meets_minimum_observations AND canton_rank <= 30
        ORDER BY station_id
    """)
    if len(stops) != 120 or len({row[0] for row in stops}) != len(stops):
        raise ValueError("Expected 120 unique eligible stations in the final ranking extract")
    rows = [(key, weather, median, count)
            for key, n, a, n_count, a_count in stops
            for weather, median, count in (("Normal", n, n_count), ("Adverse", a, a_count))]
    if not all(median is not None and count >= 30 for _, _, median, count in rows):
        raise ValueError("A selected station lacks the required observations")
    return rows


def period(row):
    start, end = row.get("date_range_start"), row.get("date_range_end")
    return f"{start} to {end}" if start is not None and end is not None else "Unavailable"


def temperature_rows(db):
    columns = [c.name.unescaped for c in db.catalog.get_table_definition(TABLE).columns]
    query = f"""SELECT * FROM {TABLE}
        WHERE (source_type = 'gtfs_rt' OR (source_type = 'istdaten' AND status_group = 'REAL'))
        AND elevation_group IN ('low','medium','high')
        AND temperature_band IN ('cold','normal','hot')
        AND ((comparison_scope = 'all_conditions' AND concurrent_weather = 'all')
             OR (comparison_scope = 'concurrent_weather_stratum' AND concurrent_weather = 'none'))"""
    index = {}
    for values in db.execute_list_query(query):
        row = dict(zip(columns, values))
        key = tuple(row[name] for name in ("source_type", "event_type", "elevation_group",
                                          "concurrent_weather", "temperature_band"))
        if key in index:
            raise ValueError(f"Duplicate comparison grain: {key}")
        index[key] = row
    data = []
    for source in SOURCES:
        for event in ("arrival", "departure"):
            for elevation in ELEVATIONS:
                for weather in SCOPES:
                    group = (source, event, elevation, weather)
                    normal = index[(*group, "normal")]
                    for temperature in ("cold", "normal", "hot"):
                        row = index.get((*group, temperature), {})
                        n, days = row.get("observation_count") or 0, row.get("usable_dates") or 0
                        coverage = ("No observations" if not n else
                                    "Too few observations" if n < 30 else f"{n:,} obs · {days} d")
                        for label, absolute, delta, scale in METRICS:
                            estimate = row.get(absolute) if row.get("meets_minimum_observations") else None
                            difference = (row.get(delta) if temperature != "normal" and
                                          row.get("comparison_meets_minimum_observations") else None)
                            data.append((SOURCES[source], event.title(), label, ELEVATIONS[elevation],
                                         temperature.title(), SCOPES[weather], coverage, period(row),
                                         period(normal), "seconds" if scale == 1 else
                                         "rate % · change in percentage points",
                                         None if estimate is None else round(estimate * scale, 2),
                                         None if difference is None else round(difference * scale, 2),
                                         n, days, normal["observation_count"], normal["usable_dates"]))
    assert len(data) == 216
    return data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=("rq2", "rq3"))
    parser.add_argument("source", type=Path, help="Local input Hyper extract")
    args = parser.parse_args()
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=DATA_DIR) as temporary:
        source = Path(temporary) / "source.hyper"
        copyfile(args.source, source)
        with HyperProcess(Telemetry.DO_NOT_SEND_USAGE_DATA_TO_TABLEAU, parameters={"log_dir": temporary}) as process:
            with Connection(process.endpoint, source) as db:
                rows = selected_stop_rows(db) if args.profile == "rq2" else temperature_rows(db)
    filename, fields = (("rq2_selected_stop_medians.csv", RQ2_FIELDS) if args.profile == "rq2"
                        else ("rq3_temperature_comparisons.csv", RQ3_FIELDS))
    with (DATA_DIR / filename).open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)
    print(filename, len(rows), "rows")


if __name__ == "__main__":
    main()

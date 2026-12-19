"""Prepare the RQ1 and RQ3 Tableau trend data from local refreshed Parquet files."""

import argparse
import csv
from pathlib import Path
import pyarrow.parquet as pq
from .settings import DATA_DIR

METRICS = (
    ("Median delay (s)", "median_delay_s", 1),
    ("P90 delay (s)", "p90_delay_s", 1),
    ("Severe-delay rate (%)", "severe_delay_rate", 100),
    ("Observation count", "observation_count", 1),
)
GRAIN = {"day":"Daily", "week":"Weekly", "month":"Monthly", "hour_of_day":"Hour of day", "season":"Seasonal"}
ELEVATION = {"low":"Low (<500 m)", "medium":"Mid (500–999 m)", "high":"High (≥1,000 m)"}
CANTON = {"all":"All cantons", "LU":"Luzern", "SZ":"Schwyz", "ZG":"Zug", "ZH":"Zürich"}
SEASON = {3:"Spring", 6:"Summer", 9:"Autumn", 12:"Winter"}



def trends(raw1, raw3):
    trend1 = []
    trend3 = []
    for r in raw1:
        source = r["source_type"]
        if (r["period_grain"] == "overall" or r["grouping"] != "adverse_vs_normal" or
                r["weather_group"] not in ("normal", "adverse")):
            continue
        if (source, r["status_group"]) not in (
            ("istdaten", "REAL"), ("gtfs_rt", "latest_valid_in_selected_window")
        ):
            continue
        source_name = "GTFS-RT" if source == "gtfs_rt" else "Ist-Daten REAL"
        grain = r["period_grain"]
        bucket = (f'{r["hour_of_day_local"]:02d}:00' if grain == "hour_of_day" else
                  r["period_start"].strftime("%Y-%m" if grain == "month" else "%Y-%m-%d"))
        common = (GRAIN[grain], bucket, r["weather_group"].title(), r["event_type"].title())
        for label, field, scale in METRICS:
            estimate = r[field]
            if field != "observation_count" and not r["meets_minimum_observations"]:
                estimate = None
            trend1.append((*common, label, None if estimate is None else estimate * scale,
                           r["observation_count"], f'{r["date_range_start"]} – {r["date_range_end"]}', source_name))
    for r in raw3:
        if (r["comparison_scope"] != "all_conditions" or r["canton"] not in CANTON
                or r["elevation_group"] not in ELEVATION or r["temperature_band"] not in ("cold", "normal", "hot")):
            continue
        period = r["period_start"]
        bucket = period.strftime("%Y-%m")
        if r["period_grain"] == "season":
            bucket += f" · {SEASON[period.month]}"
        common = (GRAIN[r["period_grain"]], bucket, r["temperature_band"].title(), r["event_type"].title())
        for label, field, scale in METRICS[:3]:
            estimate = r[field] if r["meets_minimum_observations"] else None
            trend3.append((*common, label, None if estimate is None else estimate * scale,
                           r["observation_count"], f'{r["date_range_start"]} – {r["date_range_end"]}',
                           CANTON[r["canton"]], ELEVATION[r["elevation_group"]], r["normal_observation_count"]))
    assert len({(*row[:5], row[8]) for row in trend1}) == len(trend1)
    assert len({(*row[:5], *row[8:10]) for row in trend3}) == len(trend3)
    assert {row[8] for row in trend3} == set(CANTON.values())
    assert {row[0] for row in trend3} == {"Monthly", "Seasonal"}
    return trend1, trend3



RQ1_FIELDS = ('time_grain', 'time_bucket', 'series', 'event', 'metric', 'estimate',
              'observations', 'observed_dates', 'source_name')
RQ3_FIELDS = (*RQ1_FIELDS[:8], 'canton', 'elevation', 'normal_observations')


def read_parquet(paths):
    return [row for path in paths for row in pq.read_table(path).to_pylist()]


def write_rows(path, fields, rows):
    with path.open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(fields)
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--rq1', nargs='+', type=Path, required=True)
    parser.add_argument('--rq3', nargs='+', type=Path, required=True)
    args = parser.parse_args()
    raw1, raw3 = read_parquet(args.rq1), read_parquet(args.rq3)
    trend1, trend3 = trends(raw1, raw3)
    baseline = [row for row in raw1 if row['period_grain'] == 'overall'
                and row['grouping'] == 'weather_category']
    assert (len(raw1), len(raw3)) == (14771, 4064)
    assert (len(baseline), len(trend1), len(trend3)) == (51, 7276, 3174)
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    write_rows(DATA_DIR / 'rq1_weather_time.csv', RQ1_FIELDS, trend1)
    write_rows(DATA_DIR / 'rq3_temperature_time.csv', RQ3_FIELDS, trend3)
    with (DATA_DIR / 'rq1_latest_overall.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(baseline[0]))
        writer.writeheader()
        writer.writerows(baseline)
    print('Final dashboard rows:', len(baseline), len(trend1), len(trend3))


if __name__ == '__main__':
    main()

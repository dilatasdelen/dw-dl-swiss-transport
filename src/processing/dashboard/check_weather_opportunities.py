"""Reproduce RQ4 weather-comparison coverage from the final shortlisted groups.

The optional S3 path reads the pinned Gold report with the original request
and transfer limits. The offline evidence path repeats the same calculation.
"""
import argparse
import collections
import concurrent.futures
import csv
import io
from itertools import product
import json
import threading
from pathlib import Path

import pyarrow.compute as pc
import pyarrow.parquet as pq

import boto3
from botocore.config import Config

from .settings import DATA_DIR

WORK = DATA_DIR

BUCKET = "datavault-v2"
KEY_FIELDS = (
    "stop_id", "reference_feed_version", "route_namespace", "route_key",
    "day_class", "local_hour",
)
METRICS = (
    "observation_count", "eligible_weeks", "valid_weeks", "weeks_above_threshold",
    "observed_weeks", "incomplete_version_weeks_observed",
)
FILTER = {"source_type": "istdaten", "status_group": "REAL",
          "delay_meaning": "measured", "event_type": "arrival"}
COLUMNS = (*FILTER, *KEY_FIELDS, "weather_scope", *METRICS)
SCOPES = ("normal", "adverse")


class Budget:
    def __init__(self):
        self.bytes = 0
        self.gets = 0
        self.lists = 0
        self.lock = threading.Lock()

    def reserve_get(self, length):
        with self.lock:
            if self.gets >= 1300 or self.bytes + length > 1024**3:
                raise RuntimeError("Approved S3 GET or transfer limit reached")
            self.gets += 1
            self.bytes += length

    def reserve_list(self, **kwargs):
        if self.lists >= 100:
            raise RuntimeError("Approved S3 LIST limit reached")
        self.lists += 1


class RangedObject(io.RawIOBase):
    def __init__(self, client, budget, item):
        super().__init__()
        self.client, self.budget = client, budget
        self.key, self.size, self.etag = item["Key"], item["Size"], item["ETag"]
        self.position = 0
        self.chunks = []

    def fetch(self, start, end):
        self.budget.reserve_get(end - start)
        response = self.client.get_object(Bucket=BUCKET, Key=self.key, IfMatch=self.etag,
                                          Range=f"bytes={start}-{end-1}")
        with response["Body"] as body:
            result = body.read()
        if len(result) != end - start:
            raise OSError("Unexpected S3 byte-range response")
        self.chunks.append((start, end, result))
        return result

    def read(self, size=-1):
        start = self.position
        end = self.size if size < 0 else min(self.size, start + size)
        if end <= start:
            return b""
        self.position = end
        for left, right, data in self.chunks:
            if left <= start and end <= right:
                return data[start-left:end-left]
        return self.fetch(start, end)

    def seekable(self):
        return True

    def readable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=0):
        base = (0, self.position, self.size)[whence]
        self.position = base + offset
        return self.position

    def prefetch(self, row_group):
        spans = []
        for i in range(row_group.num_columns):
            chunk = row_group.column(i)
            if chunk.path_in_schema in COLUMNS:
                start = chunk.dictionary_page_offset or chunk.data_page_offset
                spans.append((start, min(self.size, start + chunk.total_compressed_size)))
        merged = []
        for start, end in sorted(spans):
            if merged and start <= merged[-1][1] + 512 * 1024:
                merged[-1][1] = max(merged[-1][1], end)
            else:
                merged.append([start, end])
        for start, end in merged:
            if not any(left <= start and end <= right for left, right, _ in self.chunks):
                self.fetch(start, end)


def group_key(row):
    return tuple(int(row[name]) if name == "local_hour" else row[name] for name in KEY_FIELDS)


def read_shortlist(path):
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        by_key = collections.defaultdict(dict)
        for row in csv.DictReader(stream):
            key, scope = group_key(row), row["weather_scope"]
            if scope in by_key[key]:
                raise ValueError("Duplicate weather scope in Tableau extract")
            by_key[key][scope] = row
    assert len(by_key) == 2394
    assert all(set(group) == {"all", *SCOPES} for group in by_key.values())
    candidates = {k: g for k, g in by_key.items()
                  if all(int(g[scope]["valid_weeks"] or 0) >= 5 for scope in SCOPES)}
    assert len(candidates) == 543
    return by_key, candidates


def inventory(client, paths):
    paginator = client.get_paginator("list_objects_v2")
    for path in paths:
        prefix = path.removeprefix(f"s3://{BUCKET}/")
        if prefix == path:
            raise ValueError("Unexpected bucket in the approved manifest")
        objects = [
            item for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix)
            for item in page.get("Contents", []) if item["Key"].endswith(".parquet")
        ]
        if not objects or any(o["StorageClass"] != "STANDARD" for o in objects):
            raise ValueError("The approved path has no Parquet files or uses a different storage class")
        yield objects


def scan_file(client, budget, item, permitted, candidates):
    with RangedObject(client, budget, item) as source:
        parquet = pq.ParquetFile(source, pre_buffer=False)
        for index in range(parquet.num_row_groups):
            meta = parquet.metadata.row_group(index)
            for ci in range(meta.num_columns):
                col = meta.column(ci)
                if col.path_in_schema in FILTER:
                    wanted = FILTER[col.path_in_schema]
                    stats = col.statistics
                    if stats and stats.has_min_max and not stats.min <= wanted <= stats.max:
                        break
            else:
                source.prefetch(meta)
                table = parquet.read_row_group(index, columns=COLUMNS, use_threads=False)
                for column, value in FILTER.items():
                    table = table.filter(pc.equal(table[column], value))
                for column, values in permitted.items():
                    table = table.filter(pc.is_in(table[column], value_set=values))
                for row in table.to_pylist():
                    key = group_key(row)
                    if key in candidates:
                        yield key, row
        return parquet.metadata.num_rows


def exact_comparison(found, groups):
    result = []
    for key, scopes in found.items():
        local = groups[key]
        out = {**{field: local["all"][field] for field in ("group_key", "canton", "stop_name", *KEY_FIELDS)}}
        for scope in SCOPES:
            aws = scopes[scope]
            for field in METRICS[:4]:
                assert aws[field] == int(local[scope][field]), (scope, field, key)
            valid, eligible, severe, observed, incomplete = (aws[field] for field in (
                "valid_weeks", "eligible_weeks", "weeks_above_threshold",
                "observed_weeks", "incomplete_version_weeks_observed",
            ))
            opportunity = observed - incomplete
            assert 0 <= severe <= valid <= opportunity <= eligible
            out.update({f"{scope}_{field}": aws[field] for field in METRICS})
            out[f"{scope}_opportunity_weeks"] = opportunity
            out[f"{scope}_old_coverage"] = valid >= 5 and 2 * valid >= eligible
            out[f"{scope}_new_coverage"] = valid >= 5 and 2 * valid >= opportunity
            out[f"{scope}_persistent"] = 2 * severe >= valid
        result.append(out)
    return sorted(result, key=lambda row: (row["canton"], row["stop_name"], row["group_key"]))


def scan_pinned_gold(manifest, candidates):
    approved = json.loads(Path(manifest).read_text(encoding="utf-8"))["outputs"]["network_persistence"]
    paths = approved["paths"]
    assert len(set(paths)) == 32
    budget = Budget()
    client = boto3.Session(region_name="us-east-1").client(
        "s3", config=Config(connect_timeout=8, read_timeout=30, max_pool_connections=12,
                            retries={"total_max_attempts": 1}),
    )
    client.meta.events.register("before-call.s3.ListObjectsV2", budget.reserve_list)
    buckets = list(inventory(client, paths))
    print("Inventory:", sum(map(len, buckets)), "Parquet files,", budget.lists, "LIST requests", flush=True)
    import pyarrow as pa
    permitted = {"weather_scope": pa.array(SCOPES)}
    for field in ("stop_id", "reference_feed_version", "route_namespace", "route_key"):
        i = KEY_FIELDS.index(field)
        permitted[field] = pa.array(sorted({key[i] for key in candidates}))
    found = collections.defaultdict(dict)
    scanned_count = 0
    try:
        def collect(item):
            matches = scan_file(client, budget, item, permitted, candidates)
            rows = []
            while True:
                try:
                    rows.append(next(matches))
                except StopIteration as done:
                    return done.value, rows

        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
            for index, files in enumerate(buckets, 1):
                for count, rows in executor.map(collect, files):
                    scanned_count += count
                    for key, row in rows:
                        scope = row["weather_scope"]
                        if scope in found[key]:
                            raise ValueError("Duplicate Gold row for shortlisted key and scope")
                        found[key][scope] = row
                if index % 4 == 0:
                    print(f"Read {index}/{len(buckets)} approved prefixes, {budget.bytes} bytes, {budget.gets} GETs", flush=True)
        assert scanned_count == approved["rows"]
        print("Approved metadata count:", scanned_count, "Matched scope rows:", 2*len(found))
        return found
    finally:
        print("S3 budget used:", json.dumps(
            {"bytes": budget.bytes, "gets": budget.gets, "lists": budget.lists}), flush=True)


def read_saved_evidence(path):
    found = {}
    with Path(path).open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.DictReader(stream):
            key = group_key(row)
            if key in found:
                raise ValueError(f"Duplicate evidence group: {key}")
            found[key] = {
                scope: {field: int(row[f"{scope}_{field}"]) for field in METRICS}
                for scope in SCOPES
            }
    return found


def write_csv(path, rows):
    with path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def dashboard_rows(groups, evidence):
    """Keep the original recurrence shares; suppress unsupported comparisons."""
    by_group = {row["group_key"]: row for row in evidence}
    comparable = {key for key, row in by_group.items()
                  if row["normal_new_coverage"] and row["adverse_new_coverage"]}
    rows = []
    for scopes in groups.values():
        key = scopes["all"]["group_key"]
        source = by_group.get(key)
        for scope in ("all", *SCOPES):
            row = dict(scopes[scope])
            row["day_class"] = row["day_class"].title()
            if row["persistence_status"] == "Below persistence threshold":
                row["persistence_status"] = "Below threshold"
            valid = int(row["valid_weeks"] or 0)
            severe = int(row["weeks_above_threshold"] or 0)
            count = int(row["observation_count"] or 0)
            opportunities = None if scope == "all" or source is None else source[f"{scope}_opportunity_weeks"]
            denominator = int(row["eligible_weeks"] or 0) if scope == "all" else opportunities
            available = key in comparable
            show_pct = scope == "all" or available
            share = float(row["severe_week_share"]) if row["severe_week_share"] else None
            pct = 100 * share if show_pct and share is not None else 0
            row.update(comparison_status="Comparable" if available else "Insufficient coverage",
                       opportunity_weeks=opportunities, coverage=valid / denominator if denominator else None,
                       chart_pct=pct, chart_label=f"{pct:.0f}%" if show_pct else "Insufficient coverage",
                       chart_color=row["persistence_status"] if scope == "all" else
                           (scope.title() if available else "Insufficient coverage"),
                       weather_label="Overall" if scope == "all" else scope.title(),
                       rank_label=f'{int(row["canton_time_rank"]):02d}  {row["stop_name"]} · {row["route_key"]}')
            evidence_label = f"{valid} valid → {severe} severe · n={count:,}"
            if scope == "all":
                evidence_label = f"{denominator} eligible → {evidence_label}"
            elif source is not None:
                evidence_label = f"{opportunities} observed → {evidence_label}"
                if not available:
                    evidence_label += "\nComparison coverage below 50% in one or both conditions"
            else:
                evidence_label += "\nFewer than 5 valid weeks in at least one condition"
            row["evidence_line"] = evidence_label
            rows.append(row)
    assert len(rows) == 7182 and len(comparable) == 259
    return rows


def time_slot_rows(rows):
    """Produce the complete canton/day/hour coverage heatmap, including empty slots."""
    by_slot = collections.defaultdict(collections.Counter)
    for row in rows:
        if row["weather_scope"] != "all":
            continue
        counts = by_slot[row["canton"], row["day_class"], int(row["local_hour"])]
        comparable = row["comparison_status"] == "Comparable"
        persistent = row["persistence_status"] == "Persistent hotspot"
        counts["ranked"] += 1
        counts["comparable"] += comparable
        counts["persistent"] += persistent
        counts["comparable_persistent"] += comparable and persistent
    result = []
    for canton, day, hour in product(("LU", "SZ", "ZG", "ZH"), ("Weekday", "Weekend"), range(24)):
        counts = by_slot[canton, day, hour]
        ranked, comparable, persistent, both = (counts[k] for k in
            ("ranked", "comparable", "persistent", "comparable_persistent"))
        assert 0 <= both <= comparable <= ranked <= 20
        if not ranked:
            label, symbol = "No ranked groups", "—"
        elif not comparable:
            label, symbol = "Weather comparison unavailable", "×"
        elif not both:
            label, symbol = "Comparable, no persistent hotspot", "0"
        else:
            label = ("1–5 comparable hotspots" if both <= 5 else
                     "6–12 comparable hotspots" if both <= 12 else "13+ comparable hotspots")
            symbol = str(both)
        result.append(dict(row_label=f"{canton} · {day}", hour_label=f"{hour:02d}",
                           slot_key=f"{canton} · {day} · {hour:02d}:00", series=label,
                           cell_label=symbol, ranked_count=ranked, comparable_count=comparable,
                           persistent_count=persistent, comparable_persistent=both))
    assert len(result) == 192 and sum(row["ranked_count"] for row in result) == 2394
    assert sum(row["comparable_count"] for row in result) == 259
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--shortlist", type=Path, default=WORK / "rq4_full_for_extract.csv")
    input_group = parser.add_mutually_exclusive_group(required=True)
    input_group.add_argument("--manifest", type=Path, help="Pinned Gold report; makes bounded S3 reads")
    input_group.add_argument("--evidence", type=Path, help="Saved candidate Gold evidence CSV; no AWS calls")
    args = parser.parse_args()
    all_groups, candidates = read_shortlist(args.shortlist)
    found = (scan_pinned_gold(args.manifest, candidates) if args.manifest
             else read_saved_evidence(args.evidence))
    assert set(found) == set(candidates)
    assert all(set(scopes) == set(SCOPES) for scopes in found.values())
    result = exact_comparison(found, all_groups)
    WORK.mkdir(parents=True, exist_ok=True)
    write_csv(WORK / "rq4_weather_opportunity_comparison.csv", result)
    final = dashboard_rows(all_groups, result)
    write_csv(WORK / "rq4_dashboard_rows.csv", final)
    write_csv(WORK / "rq4_time_slot_coverage.csv", time_slot_rows(final))
    print("Final groups:", len(all_groups), "weather-comparable:",
          sum(row["normal_new_coverage"] and row["adverse_new_coverage"] for row in result))


if __name__ == "__main__":
    main()

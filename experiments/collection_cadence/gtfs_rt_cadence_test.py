"""
Quick diagnostic: how often does the Swiss GTFS-RT feed actually update?

Polls the feed repeatedly over a short window and logs, per poll:
- feed_timestamp (from the protobuf header)
- entity_count
- whether feed_timestamp changed since the last poll
- whether entity_count changed since the last poll

Run locally (not in Lambda). Needs the same env vars as the Lambda:
    GTFS_RT_URL, GTFS_RT_API_KEY, USER_AGENT

Install dependency once:
    pip install gtfs-realtime-bindings

Usage:
    export GTFS_RT_URL=...
    export GTFS_RT_API_KEY=...
    export USER_AGENT=...
    python gtfs_rt_cadence_test.py --interval 15 --duration 600
"""

import argparse
import csv
import gzip
import os
import time
import urllib.request
from datetime import datetime, timezone

from google.transit import gtfs_realtime_pb2

GTFS_RT_URL = os.environ["GTFS_RT_URL"].strip()
GTFS_RT_API_KEY = os.environ["GTFS_RT_API_KEY"].strip()
USER_AGENT = os.environ["USER_AGENT"].strip()


def fetch_feed():
    request = urllib.request.Request(
        GTFS_RT_URL,
        headers={
            "Authorization": f"Bearer {GTFS_RT_API_KEY}",
            "User-Agent": USER_AGENT,
            "Accept": "application/octet-stream",
            "Accept-Encoding": "gzip",
        },
        method="GET",
    )
    with urllib.request.urlopen(request, timeout=45) as response:
        raw = response.read()
        content_encoding = response.headers.get("Content-Encoding", "").lower()
        payload = gzip.decompress(raw) if content_encoding == "gzip" else raw

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(payload)
    feed_timestamp = (
        int(feed.header.timestamp) if feed.header.HasField("timestamp") else None
    )
    return feed_timestamp, len(feed.entity)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--interval", type=float, default=15, help="seconds between polls")
    parser.add_argument("--duration", type=float, default=600, help="total seconds to run")
    parser.add_argument("--out", default="gtfs_rt_cadence_log.csv", help="output CSV path")
    args = parser.parse_args()

    rows = []
    last_feed_ts = None
    last_entity_count = None
    start = time.time()
    poll_num = 0

    print(f"Polling every {args.interval}s for {args.duration}s...")

    while time.time() - start < args.duration:
        poll_num += 1
        polled_at = datetime.now(timezone.utc).isoformat()
        try:
            feed_ts, entity_count = fetch_feed()
            feed_ts_changed = last_feed_ts is not None and feed_ts != last_feed_ts
            entity_count_changed = (
                last_entity_count is not None and entity_count != last_entity_count
            )
            print(
                f"[{poll_num}] {polled_at} feed_ts={feed_ts} "
                f"entities={entity_count} ts_changed={feed_ts_changed} "
                f"count_changed={entity_count_changed}"
            )
            rows.append(
                {
                    "poll_num": poll_num,
                    "polled_at": polled_at,
                    "feed_timestamp": feed_ts,
                    "entity_count": entity_count,
                    "feed_timestamp_changed": feed_ts_changed,
                    "entity_count_changed": entity_count_changed,
                }
            )
            last_feed_ts = feed_ts
            last_entity_count = entity_count
        except Exception as error:
            print(f"[{poll_num}] {polled_at} ERROR: {error}")
            rows.append(
                {
                    "poll_num": poll_num,
                    "polled_at": polled_at,
                    "feed_timestamp": None,
                    "entity_count": None,
                    "feed_timestamp_changed": None,
                    "entity_count_changed": None,
                    "error": str(error),
                }
            )

        time.sleep(args.interval)

    if rows:
        fieldnames = sorted({k for row in rows for k in row.keys()})
        with open(args.out, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(rows)
        print(f"\nSaved {len(rows)} rows to {args.out}")

    changed = [r for r in rows if r.get("feed_timestamp_changed")]
    if changed:
        gaps = []
        prev_poll = None
        for r in rows:
            if r.get("feed_timestamp_changed"):
                if prev_poll is not None:
                    gaps.append((r["poll_num"] - prev_poll) * args.interval)
                prev_poll = r["poll_num"]
        if gaps:
            avg_gap = sum(gaps) / len(gaps)
            print(f"Average time between feed_timestamp changes: ~{avg_gap:.1f}s")


if __name__ == "__main__":
    main()

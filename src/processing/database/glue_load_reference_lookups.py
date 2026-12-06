"""Bounded versioned reference lookup loader; never recomputes Gold summaries.

Reads six pinned Silver stop files and routes.txt only from six pinned ZIPs.
Dry run defaults true. Temporary staging and all-key/value verification use
bundled JDBC COPY plus a local SQLite ledger. No PyArrow or pip dependency.
"""

import csv
import hashlib
import io
import json
import math
import sqlite3
import sys
import tempfile
import time
import uuid
import zipfile
from datetime import date, datetime, timezone
from pathlib import Path

# Source configuration is pinned for reproducibility; do not select the latest S3 attempt.
MANIFEST = {
    "versions": [
        "20261104",
        "20261107",
        "20261111",
        "20261114",
        "20261118",
        "20261121",
    ],
    "gold_snapshot_report": "s3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json",
    "stations": {
        "20261104": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261104/part-00000.parquet",
                "etag": '"ca4e5df5e1441e0c6c3b93d26ff306bb"',
                "bytes": 3720757,
                "version_id": None,
                "last_modified": "2026-11-07T11:27:44+00:00",
                "sha256": "c7bec04693cdf9a608781dc75e33d25901964745dcaa78ade4161f1681d214e4",
            },
            "rows": 105021,
        },
        "20261107": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261107/part-00000.parquet",
                "etag": '"2df512aedd456f9044cd3e256308ee2a"',
                "bytes": 3730891,
                "version_id": None,
                "last_modified": "2026-11-10T09:36:30+00:00",
                "sha256": "825147cbe4c5a5466fa8cec34eb0546d09b99b8b9367e34d6e89ecae5f0cbc13",
            },
            "rows": 105041,
        },
        "20261111": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261111/part-00000.parquet",
                "etag": '"33a23859aababc31448107f8b71e4d54"',
                "bytes": 3734673,
                "version_id": None,
                "last_modified": "2026-11-13T09:36:36+00:00",
                "sha256": "ad459e23c2be88466608f0432a9a8e833aa8ee37a287da32b8c65fb2e38bc9f1",
            },
            "rows": 105083,
        },
        "20261114": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261114/part-00000.parquet",
                "etag": '"f6c2ebb486a2fef22e792faa19ed3d93"',
                "bytes": 3736102,
                "version_id": None,
                "last_modified": "2026-11-17T09:36:36+00:00",
                "sha256": "735f807242090b6a84b4ad2f97a404f49d2f683e233bf64d6c29c399c1536b50",
            },
            "rows": 105069,
        },
        "20261118": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261118/part-00000.parquet",
                "etag": '"daa8e20deb11d2c77f5f2edb0626ac26"',
                "bytes": 3719765,
                "version_id": None,
                "last_modified": "2026-11-20T09:36:26+00:00",
                "sha256": "fa139854383651db86efb04b16a3ec119cb1d320d73278f76aa7839e3ab7c28b",
            },
            "rows": 105048,
        },
        "20261121": {
            "source": {
                "bucket": "datavault-v2",
                "key": "silver/reference/gtfs_static_stops/feed_version=20261121/part-00000.parquet",
                "etag": '"37a9aa7e22766c3df79cc0ffe3e2ac5d"',
                "bytes": 3716370,
                "version_id": None,
                "last_modified": "2026-11-24T09:36:16+00:00",
                "sha256": "a8686f8ae48d9f80ae0026221567de4d36c5915500efe18f6f665083b29eaccc",
            },
            "rows": 105081,
        },
    },
    "routes": {
        "20261104": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261104/gtfs_fp2026_20261104.zip",
                "etag": '"5b5626b1cd45525a75836e7657864746-35"',
                "bytes": 291058168,
                "version_id": None,
                "last_modified": "2026-11-06T23:48:05+00:00",
            },
            "rows": 5189,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
        "20261107": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261107/gtfs_fp2026_20261107.zip",
                "etag": '"b8c0a2062c2aa63e24edd1fab3cb324c-35"',
                "bytes": 293127611,
                "version_id": None,
                "last_modified": "2026-11-09T09:31:05+00:00",
            },
            "rows": 5187,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
        "20261111": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261111/gtfs_fp2026_20261111.zip",
                "etag": '"2550b3e1aa108ccd28026c96e149a08b-35"',
                "bytes": 292257915,
                "version_id": None,
                "last_modified": "2026-11-12T09:31:19+00:00",
            },
            "rows": 5188,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
        "20261114": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261114/gtfs_fp2026_20261114.zip",
                "etag": '"1f6ff4b8c68be174cb2c7f5236968828-35"',
                "bytes": 292103653,
                "version_id": None,
                "last_modified": "2026-11-16T09:31:23+00:00",
            },
            "rows": 5190,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
        "20261118": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261118/gtfs_fp2026_20261118.zip",
                "etag": '"a321aa32235b1e86fe0934b0003af929-35"',
                "bytes": 291720727,
                "version_id": None,
                "last_modified": "2026-11-19T09:31:15+00:00",
            },
            "rows": 5187,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
        "20261121": {
            "source": {
                "bucket": "datavault-v2",
                "key": "bronze/gtfs_static/feed_version=20261121/gtfs_fp2026_20261121.zip",
                "etag": '"ec2c5d80a8b8d39a095ca54dfc4cfd0f-35"',
                "bytes": 291738717,
                "version_id": None,
                "last_modified": "2026-11-23T09:32:41+00:00",
            },
            "rows": 5188,
            "zip_member": "routes.txt",
            "headers": [
                "route_id",
                "agency_id",
                "route_short_name",
                "route_long_name",
                "route_desc",
                "route_type",
            ],
        },
    },
}
TABLES = {
    "station_lookup": {
        "columns": [
            ("reference_feed_version", "text"),
            ("stop_id", "text"),
            ("stop_name", "text"),
            ("didok", "text"),
            ("stop_lat", "float8"),
            ("stop_lon", "float8"),
            ("study_canton_code", "text"),
            ("canton_join_status", "text"),
            ("in_study_area", "bool"),
            ("boundary_release", "text"),
            ("boundary_crs", "text"),
            ("location_type", "text"),
            ("parent_station", "text"),
            ("canton_number", "int8"),
            ("canton_name", "text"),
            ("canton_candidate_count", "int8"),
            ("boundary_layer", "text"),
            ("canton_joined_at_utc", "timestamptz"),
        ],
        "keys": ["reference_feed_version", "stop_id"],
        "rows": 630343,
    },
    "gtfs_route_lookup": {
        "columns": [
            ("reference_feed_version", "text"),
            ("route_id", "text"),
            ("agency_id", "text"),
            ("route_short_name", "text"),
            ("route_long_name", "text"),
            ("route_desc", "text"),
            ("route_type", "text"),
        ],
        "keys": ["reference_feed_version", "route_id"],
        "rows": 31129,
    },
}
IMPLEMENTATION_VERSION = "versioned-reference-lookups-v1"
COPY_CHUNK_CHARS = 1_000_000
MAX_RANGE_BYTES = 8 * 1024**2
MAX_ZIP_TRANSFER_BYTES = 16 * 1024**2
MAX_DATABASE_BYTES = 12 * 1024**3
BATCH_ROWS = 5000
LOCK_ID = 649203119


def quote_identifier(name):
    """Quote catalog-provided column names; source names never become SQL."""
    return '"' + name.replace('"', '""') + '"'


def convert_value(value, pg_type):
    """Convert explicitly, rejecting lossy integers, NaN and ambiguous times."""
    if value is None:
        return None
    if pg_type in ("int8", "int4"):
        if isinstance(value, bool) or int(value) != value:
            raise ValueError("Lossy integer conversion")
        converted = int(value)
        limit = 2**63 if pg_type == "int8" else 2**31
        if not -limit <= converted < limit:
            raise ValueError("Integer out of range")
        return converted
    if pg_type == "float8":
        converted = float(value)
        if not math.isfinite(converted):
            raise ValueError("Nonfinite metric")
        return converted
    if pg_type == "bool":
        if not isinstance(value, bool):
            raise ValueError("Expected boolean")
        return value
    if pg_type == "date":
        if isinstance(value, datetime) or not isinstance(value, date):
            raise ValueError("Expected date")
        return value
    if pg_type == "timestamptz":
        converted = (
            datetime.fromisoformat(value.replace("Z", "+00:00"))
            if isinstance(value, str)
            else value
        )
        if not isinstance(converted, datetime) or converted.tzinfo is None:
            raise ValueError("Expected timestamp with timezone")
        return converted.astimezone(timezone.utc)
    if pg_type == "text" and isinstance(value, str):
        return value
    raise ValueError("Unsupported target type or source value: " + pg_type)


def values_equal(expected, actual, pg_type):
    """Compare typed values with NULL equality and tolerance only for floats."""
    if expected is None or actual is None:
        return expected is None and actual is None
    if pg_type == "float8":
        return math.isclose(expected, actual, rel_tol=1e-12, abs_tol=1e-12)
    return expected == actual


def copy_csv_chunks(rows, names, max_chars=COPY_CHUNK_CHARS):
    """CSV for PostgreSQL COPY: unquoted empty = NULL, quoted empty = ''.

    Quote EVERY non-NULL value, preserving commas, quotes, newlines, literal
    backslashes and Unicode. This also distinguishes NULL from empty strings
    without a sentinel that could collide with real data.
    """
    parts = []
    length = 0
    for row in rows:
        fields = []
        for name in names:
            value = row[name]
            if value is None:
                fields.append("")
                continue
            if isinstance(value, bool):
                text = "true" if value else "false"
            elif isinstance(value, (date, datetime)):
                text = value.isoformat()
            else:
                text = str(value)
            if "\x00" in text:
                raise ValueError("PostgreSQL text cannot contain NUL")
            fields.append('"' + text.replace('"', '""') + '"')
        line = ",".join(fields) + "\n"
        if parts and length + len(line) > max_chars:
            yield "".join(parts)
            parts, length = [], 0
        parts.append(line)
        length += len(line)
    if parts:
        yield "".join(parts)


def json_default(value):
    """Serialize typed dates for the local verification ledger."""
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    raise TypeError("Unsupported serialized value")


def canonical_key(row, keys):
    """Encode ordered grain fields without collapsing NULL and empty text."""
    return json.dumps(
        [row[key] for key in keys],
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    )


class VerificationLedger:
    """Disk-backed source truth for bounded memory and repeatable comparisons.

    SQLite is disposable scratch space, not a durable load checkpoint. The
    PostgreSQL audit/checkpoint transaction determines completed publication.
    """

    def __init__(self, path, columns, keys):
        self.columns = columns
        self.keys = keys
        self.db = sqlite3.connect(str(path))
        # This is disposable local scratch data, regenerated from S3 each run.
        self.db.execute("PRAGMA journal_mode=OFF")
        self.db.execute("PRAGMA synchronous=OFF")
        self.db.execute("PRAGMA cache_size=-32768")
        self.db.execute(
            "CREATE TABLE source (key TEXT PRIMARY KEY, row_json TEXT NOT NULL, seen INTEGER NOT NULL DEFAULT 0)"
        )
        self.rows = 0

    def add(self, row):
        """Persist source truth; the unique key rejects duplicate input groups."""
        payload = json.dumps(
            row,
            default=json_default,
            ensure_ascii=False,
            separators=(",", ":"),
            allow_nan=False,
        )
        self.db.execute(
            "INSERT INTO source(key,row_json) VALUES (?,?)",
            (canonical_key(row, self.keys), payload),
        )
        self.rows += 1

    def verify_csv(self, path):
        """Match a full database export to source truth, rejecting missing/extra rows."""
        csv.field_size_limit(8_000_000)
        self.db.execute("UPDATE source SET seen=0")
        count = 0
        with open(path, encoding="utf-8", newline="") as file:
            for record in csv.reader(file):
                if len(record) != 1:
                    raise ValueError("Invalid exported verification row")
                raw = json.loads(record[0])
                if set(raw) != {column for column, _ in self.columns}:
                    raise ValueError("Verification columns differ")
                row = {}
                for column, kind in self.columns:
                    value = raw[column]
                    if kind == "date" and value is not None:
                        value = date.fromisoformat(value)
                    row[column] = convert_value(value, kind)
                key = canonical_key(row, self.keys)
                found = self.db.execute(
                    "SELECT row_json,seen FROM source WHERE key=?", (key,)
                ).fetchone()
                if found is None or found[1]:
                    raise ValueError("Unexpected or duplicate published grain")
                original = json.loads(found[0])
                for column, kind in self.columns:
                    value = original[column]
                    if kind == "date" and value is not None:
                        value = date.fromisoformat(value)
                    expected = convert_value(value, kind)
                    if not values_equal(expected, row[column], kind):
                        raise ValueError("Published value mismatch")
                self.db.execute("UPDATE source SET seen=1 WHERE key=?", (key,))
                count += 1
        missing = self.db.execute(
            "SELECT count(*) FROM source WHERE seen=0"
        ).fetchone()[0]
        if missing or count != self.rows:
            raise ValueError("Missing published rows")
        self.db.commit()
        return count

    def close(self):
        self.db.close()


def optional_runtime_argument(argv, name):
    """Read Glue-reserved arguments without registering them a second time."""
    flag = "--" + name
    for index, value in enumerate(argv):
        if value.startswith(flag + "="):
            return value.split("=", 1)[1] or None
        if value == flag:
            if index + 1 < len(argv) and not argv[index + 1].startswith("--"):
                return argv[index + 1]
            return None
    return None


class S3RangeReader(io.RawIOBase):
    """Seekable, transfer-bounded reader, pinned to the inspected S3 object."""

    def __init__(self, s3, pin):
        super().__init__()
        self.s3 = s3
        self.pin = pin
        self.position = 0
        self.bytes_read = 0
        self.requests = 0

    def readable(self):
        return True

    def seekable(self):
        return True

    def tell(self):
        return self.position

    def seek(self, offset, whence=io.SEEK_SET):
        if whence == io.SEEK_SET:
            new = offset
        elif whence == io.SEEK_CUR:
            new = self.position + offset
        elif whence == io.SEEK_END:
            new = self.pin["bytes"] + offset
        else:
            raise ValueError("Unsupported seek mode")
        if new < 0:
            raise ValueError("Negative seek")
        self.position = new
        return new

    def read(self, size=-1):
        remaining = max(0, self.pin["bytes"] - self.position)
        size = remaining if size is None or size < 0 else min(size, remaining)
        if not size:
            return b""
        if size > MAX_RANGE_BYTES or self.bytes_read + size > MAX_ZIP_TRANSFER_BYTES:
            raise ValueError(
                "ZIP transfer budget exceeded; full archive download blocked"
            )
        args = {
            "Bucket": self.pin["bucket"],
            "Key": self.pin["key"],
            "IfMatch": self.pin["etag"],
            "Range": f"bytes={self.position}-{self.position+size-1}",
        }
        if self.pin.get("version_id"):
            args["VersionId"] = self.pin["version_id"]
        response = self.s3.get_object(**args)
        try:
            data = response["Body"].read()
        finally:
            response["Body"].close()
        if len(data) != size:
            raise ValueError("Short S3 range response")
        self.position += len(data)
        self.bytes_read += len(data)
        self.requests += 1
        return data


def check_pin(s3, pin, verify_sha=False):
    """Reject source object drift before and after reading the pinned input."""
    head = s3.head_object(Bucket=pin["bucket"], Key=pin["key"])
    if head["ETag"] != pin["etag"] or head["ContentLength"] != pin["bytes"]:
        raise ValueError("Pinned reference object changed")
    if pin.get("version_id") and head.get("VersionId") != pin["version_id"]:
        raise ValueError("Current source version differs from pinned input")
    if verify_sha:
        args = {"Bucket": pin["bucket"], "Key": pin["key"], "IfMatch": pin["etag"]}
        if pin.get("version_id"):
            args["VersionId"] = pin["version_id"]
        response = s3.get_object(**args)
        digest = hashlib.sha256()
        count = 0
        try:
            while True:
                chunk = response["Body"].read(1024**2)
                if not chunk:
                    break
                count += len(chunk)
                if count > 16 * 1024**2:
                    raise ValueError("Reference transfer budget exceeded")
                digest.update(chunk)
        finally:
            response["Body"].close()
        if count != pin["bytes"] or digest.hexdigest() != pin["sha256"]:
            raise ValueError("Reference SHA256 mismatch")


def station_rows(spark, s3):
    """Yield versioned station records while enforcing source pins and row bounds."""
    for version in MANIFEST["versions"]:
        item = MANIFEST["stations"][version]
        pin = item["source"]
        check_pin(s3, pin, verify_sha=True)
        frame = spark.read.parquet("s3://" + pin["bucket"] + "/" + pin["key"])
        expected = {
            "feed_version" if column == "reference_feed_version" else column
            for column, _ in TABLES["station_lookup"]["columns"]
        }
        if set(frame.columns) != expected or len(frame.columns) != len(expected):
            raise ValueError("Station source schema changed")
        count = 0
        for source in frame.toLocalIterator(prefetchPartitions=False):
            row = source.asDict()
            if row.pop("feed_version") != version:
                raise ValueError("Station feed version mismatch")
            row["reference_feed_version"] = version
            count += 1
            if count > item["rows"]:
                raise ValueError("Station row count exceeds approved bounds")
            yield row
        if count != item["rows"]:
            raise ValueError("Station source row count mismatch")
        check_pin(s3, pin, verify_sha=True)
        print(
            json.dumps(
                {
                    "source": "stations",
                    "version": version,
                    "rows": count,
                    "pin_verified": True,
                }
            ),
            flush=True,
        )


def route_rows(s3):
    """Range-read only routes.txt from each pinned ZIP; never download the full archive."""
    for version in MANIFEST["versions"]:
        item = MANIFEST["routes"][version]
        pin = item["source"]
        check_pin(s3, pin)
        reader = S3RangeReader(s3, pin)
        with zipfile.ZipFile(reader) as archive:
            info = archive.getinfo(item["zip_member"])
            if info.file_size > 32 * 1024**2:
                raise ValueError("routes.txt exceeds bounded input size")
            with archive.open(item["zip_member"]) as binary, io.TextIOWrapper(
                binary, encoding="utf-8-sig", newline=""
            ) as text:
                csv_rows = csv.DictReader(text)
                if csv_rows.fieldnames != item["headers"]:
                    raise ValueError("Route CSV headers changed")
                count = 0
                for source in csv_rows:
                    if set(source) != set(item["headers"]) or any(
                        value is None for value in source.values()
                    ):
                        raise ValueError("Malformed route record")
                    count += 1
                    if count > item["rows"]:
                        raise ValueError("Route row count exceeds approved bounds")
                    yield {"reference_feed_version": version, **source}
        if count != item["rows"]:
            raise ValueError("Route source row count mismatch")
        check_pin(s3, pin)
        print(
            json.dumps(
                {
                    "source": "routes",
                    "version": version,
                    "rows": count,
                    "zip_range_bytes": reader.bytes_read,
                    "pin_verified": True,
                }
            ),
            flush=True,
        )


def main():
    """Load both versioned lookups in one publication transaction.

    Flow: resolve Glue arguments -> record audit start -> lock both receivers
    -> read pinned source versions -> stream batches into staging -> verify
    every retained key/value -> optionally replace receivers -> commit data
    and success audit together. Dry runs stage/verify but retain existing data.
    Failure rolls back both receivers and writes a sanitized failure record.
    """
    import boto3
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["CONNECTION_NAME"])
    mode = optional_runtime_argument(sys.argv, "DRY_RUN") or "true"
    if mode.lower() not in ("true", "false"):
        raise ValueError("DRY_RUN must be true or false")
    dry_run = mode.lower() == "true"
    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    jvm = spark.sparkContext._jvm
    jdbc = context.extract_jdbc_conf(args["CONNECTION_NAME"])
    url = jdbc.get("fullUrl") or jdbc["url"]
    if not url.startswith("jdbc:postgresql:"):
        raise ValueError("Expected PostgreSQL")
    properties = jvm.java.util.Properties()
    for key, value in {
        "user": jdbc["user"],
        "password": jdbc["password"],
        "sslmode": "require",
        "connectTimeout": "30",
        "socketTimeout": "180",
    }.items():
        properties.setProperty(key, value)
    jvm.java.lang.Class.forName("org.postgresql.Driver")
    s3 = boto3.client("s3", region_name="us-east-1")

    def execute(connection, sql):
        statement = connection.createStatement()
        try:
            statement.execute(sql)
        finally:
            statement.close()

    def connect():
        connection = jvm.java.sql.DriverManager.getConnection(url, properties)
        for sql in [
            "SET TIME ZONE 'UTC'",
            "SET lock_timeout='10s'",
            "SET statement_timeout='180s'",
        ]:
            execute(connection, sql)
        return connection

    def scalar(connection, sql):
        statement = connection.createStatement()
        try:
            result = statement.executeQuery(sql)
            result.next()
            value = result.getString(1)
            result.close()
            return str(value) if value is not None else None
        finally:
            statement.close()

    def params(connection, sql, values):
        statement = connection.prepareStatement(sql)
        try:
            for index, value in enumerate(values, 1):
                statement.setString(index, str(value))
            statement.executeUpdate()
        finally:
            statement.close()

    def size_guard(connection):
        value = int(scalar(connection, "SELECT pg_database_size(current_database())"))
        if value > MAX_DATABASE_BYTES:
            raise ValueError("Database exceeds 12GiB guard")
        return value

    def manager(connection):
        return connection.unwrap(
            jvm.java.lang.Class.forName("org.postgresql.PGConnection")
        ).getCopyAPI()

    def import_file(connection, stage, names, path):
        reader = jvm.java.io.InputStreamReader(
            jvm.java.io.FileInputStream(str(path)), "UTF-8"
        )
        try:
            return int(
                manager(connection).copyIn(
                    "COPY "
                    + stage
                    + " ("
                    + ",".join(map(quote_identifier, names))
                    + ") FROM STDIN WITH (FORMAT CSV)",
                    reader,
                )
            )
        finally:
            reader.close()

    def verify_table(connection, table, names, ledger, path):
        writer = jvm.java.io.OutputStreamWriter(
            jvm.java.io.FileOutputStream(str(path)), "UTF-8"
        )
        try:
            copied = int(
                manager(connection).copyOut(
                    "COPY (SELECT row_to_json(v)::text FROM (SELECT "
                    + ",".join(map(quote_identifier, names))
                    + " FROM "
                    + table
                    + ") v) TO STDOUT WITH (FORMAT CSV)",
                    writer,
                )
            )
        finally:
            writer.close()
        checked = ledger.verify_csv(path)
        if copied != checked:
            raise ValueError("Verification COPY count mismatch")
        return checked

    # Phase 1: persist an audit start before opening the publication transaction.
    run_id = uuid.uuid4().hex
    details = {
        "operation": "versioned_reference_lookup_load",
        "implementation": IMPLEMENTATION_VERSION,
        "dry_run": dry_run,
        "datasets": {},
        "phase": "initialise",
        "manifest": MANIFEST,
        "join_warning": "Station DIDOK is not unique; no GTFS/Ist-Daten line crosswalk inferred.",
    }
    glue_id = optional_runtime_argument(sys.argv, "JOB_RUN_ID")
    if glue_id:
        details["glue_job_run_id"] = glue_id
    digest = hashlib.sha256(json.dumps(MANIFEST, sort_keys=True).encode()).hexdigest()
    # Audit autocommit survives a failed or rolled-back data transaction.
    audit = connect()
    connection = None
    started = time.monotonic()
    try:
        params(
            audit,
            """INSERT INTO load_audit.gold_load_runs
            (run_id,snapshot_report,manifest_sha256,status,details)
            VALUES (?,?,?,'running',?::jsonb)""",
            [run_id, MANIFEST["gold_snapshot_report"], digest, json.dumps(details)],
        )
        connection = connect()
        connection.setAutoCommit(False)
        if scalar(connection, f"SELECT pg_try_advisory_xact_lock({LOCK_ID})") != "t":
            raise RuntimeError("Another lookup loader is active")
        execute(
            connection,
            "LOCK TABLE gold.station_lookup,gold.gtfs_route_lookup IN SHARE ROW EXCLUSIVE MODE",
        )
        details["database_bytes_before"] = size_guard(connection)
        # Phase 2: stream, stage and reconcile each lookup under the same lock.
        with tempfile.TemporaryDirectory(prefix="reference_lookup_") as directory:
            directory = Path(directory)
            for table, config in TABLES.items():
                details["current_dataset"] = table
                details["phase"] = "read_source"
                table_started = time.monotonic()
                columns = config["columns"]
                keys = config["keys"]
                names = [column for column, _ in columns]
                stage = "stage_" + table
                execute(
                    connection,
                    "CREATE TEMP TABLE "
                    + stage
                    + " (LIKE gold."
                    + table
                    + " INCLUDING ALL) ON COMMIT DROP",
                )
                ledger = VerificationLedger(
                    directory / (table + ".sqlite"), columns, keys
                )
                try:
                    source = (
                        station_rows(spark, s3)
                        if table == "station_lookup"
                        else route_rows(s3)
                    )
                    batch = []
                    copied = 0

                    def flush():
                        nonlocal copied
                        path = directory / "input.csv"
                        with path.open("w", encoding="utf-8", newline="") as file:
                            file.writelines(copy_csv_chunks(batch, names))
                        count = import_file(connection, stage, names, path)
                        if count != len(batch):
                            raise ValueError("Input COPY count mismatch")
                        copied += count
                        batch.clear()
                        ledger.db.commit()
                        size_guard(connection)
                        print(
                            json.dumps(
                                {"dataset": table, "phase": "staging", "rows": copied}
                            ),
                            flush=True,
                        )

                    for raw in source:
                        row = {
                            column: convert_value(raw[column], kind)
                            for column, kind in columns
                        }
                        if any(
                            row[key] is None or not row[key].strip() for key in keys
                        ):
                            raise ValueError("Missing lookup key")
                        ledger.add(row)
                        batch.append(row)
                        if ledger.rows > config["rows"]:
                            raise ValueError("Lookup exceeds approved row count")
                        if len(batch) == BATCH_ROWS:
                            flush()
                    if batch:
                        flush()
                    if copied != config["rows"]:
                        raise ValueError("Lookup source count mismatch")
                    details["phase"] = "verify_stage"
                    count = verify_table(
                        connection, stage, names, ledger, directory / "verify.csv"
                    )
                    evidence = {
                        "source_rows": copied,
                        "stage_rows": count,
                        "key_value_mismatches": 0,
                    }
                    # Phase 3: live mode replaces data only after complete staging verification.
                    if not dry_run:
                        details["phase"] = "publish"
                        execute(connection, "DELETE FROM gold." + table)
                        execute(
                            connection,
                            "INSERT INTO gold."
                            + table
                            + " ("
                            + ",".join(map(quote_identifier, names))
                            + ") SELECT "
                            + ",".join(map(quote_identifier, names))
                            + " FROM "
                            + stage,
                        )
                        evidence["published_rows"] = verify_table(
                            connection,
                            "gold." + table,
                            names,
                            ledger,
                            directory / "verify.csv",
                        )
                        evidence["target_table_and_indexes_bytes"] = int(
                            scalar(
                                connection,
                                "SELECT pg_total_relation_size('gold." + table + "')",
                            )
                        )
                    evidence["seconds"] = round(time.monotonic() - table_started, 2)
                    details["datasets"][table] = evidence
                    params(
                        audit,
                        "UPDATE load_audit.gold_load_runs SET details=?::jsonb WHERE run_id=?",
                        [json.dumps(details), run_id],
                    )
                    print(json.dumps({"dataset": table, **evidence}), flush=True)
                finally:
                    ledger.close()
        # Phase 4: both lookup replacements and the success audit commit together.
        details["phase"] = "complete"
        details["seconds"] = round(time.monotonic() - started, 2)
        details["database_bytes_before_commit"] = size_guard(connection)
        params(
            connection,
            "UPDATE load_audit.gold_load_runs SET status='succeeded',finished_at=clock_timestamp(),details=?::jsonb WHERE run_id=?",
            [json.dumps(details), run_id],
        )
        connection.commit()
        print(
            json.dumps(
                {
                    "run_id": run_id,
                    "status": "succeeded",
                    "dry_run": dry_run,
                    "datasets": details["datasets"],
                    "seconds": details["seconds"],
                }
            ),
            flush=True,
        )
    except Exception as error:
        if connection is not None:
            connection.rollback()
        params(
            audit,
            "UPDATE load_audit.gold_load_runs SET status='failed',finished_at=clock_timestamp(),details=?::jsonb,error_type=? WHERE run_id=? AND status='running'",
            [json.dumps(details), type(error).__name__, run_id],
        )
        print(
            json.dumps(
                {
                    "run_id": run_id,
                    "status": "failed",
                    "phase": details["phase"],
                    "error_type": type(error).__name__,
                }
            ),
            flush=True,
        )
        raise RuntimeError(
            "Lookup load failed; inspect sanitized audit record"
        ) from None
    finally:
        if connection is not None:
            connection.close()
        audit.close()


if __name__ == "__main__":
    main()

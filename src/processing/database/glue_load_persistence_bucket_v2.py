"""Load ONE complete approved persistence bucket into hidden physical storage.

Never marks the Tableau view ready. Uses a local SQLite verification ledger
and JDBC COPY files to bound Python memory and staging to one bucket. Requires
the approved compact schema. No new dependencies or network endpoints.
"""

import csv
import hashlib
import json
import math
import sqlite3
import sys
import tempfile
import time
import uuid
from datetime import date, datetime, timezone
from pathlib import Path

# Snapshot configuration: source paths, retained columns and bucket/hash rules.
CONFIG = {
    "report": "s3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json",
    "paths": [
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_00/attempt=d1c1e5b6af35429c903b5259572c46ce/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_01/attempt=8f645718e7f7460b8b73f32134565b9a/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_02/attempt=5ed7841afe27490da4c2328cbdc01509/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_03/attempt=d9267da054f145fea3dc2ea7d5ae2c97/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_04/attempt=4fe2b7a5a0d246ce9f6bc509f2d4d520/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_05/attempt=93b647f094f743e193142504d5304a4d/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_06/attempt=92f466d4587343eb8dc089ab9f8e7336/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_07/attempt=8abeba406355491d8c437e9ce9a851f7/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_08/attempt=92582f9f226e4656bb09b8baf3703ad3/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_09/attempt=da32bc6b873f41e087609f02cbfb49fc/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_10/attempt=f375e2f3fdf94691810f3d827c9b6dee/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_11/attempt=5b3bae41e77e4e5b98a3d17a10879071/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_12/attempt=18f217684121443ca705a8667e8cf1c2/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_13/attempt=7e74ec3b2ec849a088774d93b2e6a39f/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_14/attempt=3f3eba36826642d7b6ca516a61bf25ed/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_15/attempt=d34020cde548468d977450b94537826e/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_16/attempt=b24ca90bf30748c394344f2d35f00b10/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_17/attempt=217ad41832de482fba9f9c6eeda525b0/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_18/attempt=849cf75fe605488599138d466d058cf7/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_19/attempt=74679f5ab19a4105a24ad83098187cbc/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_20/attempt=d311f7019a6f41ef83c764d34c945e6a/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_21/attempt=2db9467bb31f4404bf5e7e6fa51e1c04/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_22/attempt=a3ea101dcee741d0be2c6be17f76350a/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_23/attempt=6aef741ad6b84443b17d16b4df890812/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_24/attempt=c021135f032a4c108c2c5ccfb39f0d11/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_25/attempt=2c53d619690245c1bbb4238203dff930/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_26/attempt=b8637d5fff824034802dce75dda46fde/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_27/attempt=c848cbf2cbec4d64b134e0bb1aad98c2/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_28/attempt=5082c0de962f4b4e9a0e28d204a18f9f/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_29/attempt=4e39b4de28ef4a58a609e8c0fb48f8a7/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_30/attempt=273b11f7e8574b26bf5c4dcafed8afe6/",
        "s3://datavault-v2/gold/analysis_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/bucket_31/attempt=67f314a67d6941c4b58a5f59ecc2c82a/",
    ],
    "full_rows": 17174568,
    "columns": [
        ["bucket_id", "int4"],
        ["source_type", "text"],
        ["status_group", "text"],
        ["delay_meaning", "text"],
        ["event_type", "text"],
        ["stop_id", "text"],
        ["reference_feed_version", "text"],
        ["route_namespace", "text"],
        ["route_key", "text"],
        ["local_hour", "int4"],
        ["day_class", "text"],
        ["weather_scope", "text"],
        ["events_total", "int8"],
        ["observation_count", "int8"],
        ["severe_observation_count", "int8"],
        ["cancelled_count", "int8"],
        ["missing_delay_count", "int8"],
        ["observed_weeks", "int8"],
        ["valid_weeks", "int8"],
        ["weeks_above_threshold", "int8"],
        ["incomplete_version_weeks_observed", "int8"],
        ["eligible_weeks", "int8"],
        ["observed_dates_count", "int4"],
        ["usable_dates_count", "int4"],
        ["normal_observation_count", "int8"],
        ["adverse_observation_count", "int8"],
        ["unknown_observation_count", "int8"],
        ["median_delay_s", "int8"],
        ["p90_delay_s", "int8"],
        ["severe_delay_rate", "float8"],
        ["valid_week_share", "float8"],
        ["severe_week_share", "float8"],
        ["date_range_start", "date"],
        ["date_range_end", "date"],
        ["sufficient_coverage", "bool"],
        ["persistent_hotspot", "bool"],
        ["sparse_weather_comparison", "bool"],
        ["rule_version", "text"],
        ["created_at_utc", "timestamptz"],
    ],
    "grain_keys": [
        "bucket_id",
        "source_type",
        "status_group",
        "delay_meaning",
        "event_type",
        "stop_id",
        "reference_feed_version",
        "route_namespace",
        "route_key",
        "local_hour",
        "day_class",
        "weather_scope",
    ],
    "hash_keys": [
        "source_type",
        "status_group",
        "delay_meaning",
        "event_type",
        "stop_id",
        "reference_feed_version",
        "route_namespace",
        "route_key",
        "local_hour",
        "day_class",
    ],
    "excluded_columns": [
        "eligible_week_starts",
        "observed_service_dates",
        "valid_week_starts",
        "weather_models",
        "weather_products",
    ],
}
IMPLEMENTATION_VERSION = "persistence-full-bucket-v2"
LOCK_ID = 649203117
MAX_BUCKET_ROWS = 750_000
MAX_DATABASE_BYTES = 12 * 1024**3
BATCH_ROWS = 5_000
COPY_CHUNK_CHARS = 1_000_000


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


def main():
    """Load and reconcile one bucket without publishing the Tableau view.

    Flow: validate bucket arguments -> record audit start -> acquire session
    lock -> validate source/schema/hash -> hide the serving view -> stage in
    bounded batches -> verify stage -> replace and verify physical bucket ->
    commit bucket data and checkpoint together. Final publication is separate.
    Failure rolls back this bucket and keeps publication unavailable.
    """
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from pyspark.sql import functions as F

    args = getResolvedOptions(sys.argv, ["CONNECTION_NAME", "BUCKET_ID"])
    bucket = int(args["BUCKET_ID"])
    if not 0 <= bucket < 32:
        raise ValueError("BUCKET_ID must be between 0 and 31")
    source_path = CONFIG["paths"][bucket]
    if f"/bucket_{bucket:02d}/" not in source_path:
        raise ValueError("Pinned source bucket mismatch")
    columns = CONFIG["columns"]
    names = [column for column, _ in columns]
    keys = CONFIG["grain_keys"]
    target = f"gold.network_persistence_b{bucket:02d}"
    stage = "persistence_stage"
    column_sql = ",".join(map(quote_identifier, names))

    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    jvm = spark.sparkContext._jvm
    jdbc = context.extract_jdbc_conf(args["CONNECTION_NAME"])
    url = jdbc.get("fullUrl") or jdbc["url"]
    if not url.startswith("jdbc:postgresql:"):
        raise ValueError("Expected PostgreSQL connection")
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

    def connect():
        connection = jvm.java.sql.DriverManager.getConnection(url, properties)
        statement = connection.createStatement()
        try:
            for sql in [
                "SET TIME ZONE 'UTC'",
                "SET statement_timeout='180s'",
                "SET lock_timeout='10s'",
            ]:
                statement.execute(sql)
        finally:
            statement.close()
        return connection

    def execute(connection, sql):
        statement = connection.createStatement()
        try:
            statement.execute(sql)
        finally:
            statement.close()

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

    def write_params(connection, sql, values):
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
            raise ValueError("Database-size safety threshold exceeded")
        return value

    def manager(connection):
        return connection.unwrap(
            jvm.java.lang.Class.forName("org.postgresql.PGConnection")
        ).getCopyAPI()

    def import_csv(connection, path):
        stream = jvm.java.io.FileInputStream(str(path))
        reader = jvm.java.io.InputStreamReader(stream, "UTF-8")
        try:
            return int(
                manager(connection).copyIn(
                    "COPY "
                    + stage
                    + " ("
                    + column_sql
                    + ") FROM STDIN WITH (FORMAT CSV)",
                    reader,
                )
            )
        finally:
            reader.close()

    def verify_table(connection, table, ledger, path):
        stream = jvm.java.io.FileOutputStream(str(path))
        writer = jvm.java.io.OutputStreamWriter(stream, "UTF-8")
        try:
            copied = int(
                manager(connection).copyOut(
                    "COPY (SELECT row_to_json(v)::text FROM (SELECT "
                    + column_sql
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
            raise ValueError("Verification export row count mismatch")
        return checked

    run_id = uuid.uuid4().hex
    started = time.monotonic()
    details = {
        "operation": "load_one_hidden_persistence_bucket",
        "implementation": IMPLEMENTATION_VERSION,
        "bucket_id": bucket,
        "source_path": source_path,
        "published_to_tableau": False,
        "phase": "initialise",
        "excluded_columns": CONFIG["excluded_columns"],
        "database_size_limit_bytes": MAX_DATABASE_BYTES,
    }
    # JobRunId is supplied by Glue in typical Spark jobs; preserve when available.
    glue_run_id = optional_runtime_argument(sys.argv, "JOB_RUN_ID")
    if glue_run_id:
        details["glue_job_run_id"] = glue_run_id
    digest = hashlib.sha256(json.dumps(CONFIG, sort_keys=True).encode()).hexdigest()
    # Audit autocommit survives a failed or rolled-back data transaction.
    audit = connect()
    connection = None
    owns_lock = False
    gate_changed = False
    try:
        write_params(
            audit,
            """INSERT INTO load_audit.gold_load_runs
            (run_id,snapshot_report,manifest_sha256,status,details)
            VALUES (?,?,?,'running',?::jsonb)""",
            [run_id, CONFIG["report"], digest, json.dumps(details)],
        )
        connection = connect()
        if scalar(connection, f"SELECT pg_try_advisory_lock({LOCK_ID})") != "t":
            raise RuntimeError("Another persistence operation holds the lock")
        owns_lock = True
        actual_report = scalar(
            connection,
            "SELECT source_report FROM load_audit.persistence_publication WHERE singleton",
        )
        if actual_report != CONFIG["report"]:
            raise ValueError("Publication report differs from pinned input")
        details["database_bytes_before"] = size_guard(connection)
        details["target_bytes_before"] = int(
            scalar(connection, f"SELECT pg_total_relation_size('{target}')")
        )
        wal_start = scalar(connection, "SELECT pg_current_wal_lsn()")

        # Read ONLY this approved bucket, retaining all its groups. Validate
        # source placement against the ORIGINAL Spark hash (no weather_scope).
        details["phase"] = "validate_source"
        print(
            json.dumps({"run_id": run_id, "bucket": bucket, "phase": details["phase"]}),
            flush=True,
        )
        raw = spark.read.parquet(source_path)
        expected_source = (set(names) - {"bucket_id"}) | set(CONFIG["excluded_columns"])
        if set(raw.columns) != expected_source or len(raw.columns) != len(
            expected_source
        ):
            raise ValueError("Unexpected source schema")
        frame = raw.select(*[name for name in names if name != "bucket_id"])
        hash_bucket = F.pmod(F.xxhash64(*CONFIG["hash_keys"]), F.lit(32))
        stats = frame.agg(
            F.count("*").alias("rows"),
            F.sum((hash_bucket != bucket).cast("long")).alias("wrong_bucket"),
        ).first()
        source_rows = int(stats["rows"])
        if not 0 < source_rows <= MAX_BUCKET_ROWS or stats["wrong_bucket"]:
            raise ValueError("Source count or bucket hash invalid")
        details["source_rows"] = source_rows
        # Bound iterator partition memory; never collect an entire full bucket.
        frame = frame.repartition(16)

        # Hide persistence before any physical replacement. This commits on
        # the separate audit connection, so a crash cannot expose mixed buckets.
        write_params(
            audit,
            """UPDATE load_audit.persistence_publication
            SET status='loading',updated_at=clock_timestamp(),details=?::jsonb
            WHERE singleton AND source_report=?""",
            [
                json.dumps({"current_bucket": bucket, "audit_run_id": run_id}),
                CONFIG["report"],
            ],
        )
        gate_changed = True
        connection.setAutoCommit(False)
        # A temp table copies the exact target constraints, including bucket
        # partition check and unique grain. It vanishes at transaction end.
        execute(
            connection,
            "CREATE TEMP TABLE "
            + stage
            + " (LIKE "
            + target
            + " INCLUDING ALL) ON COMMIT DROP",
        )
        with tempfile.TemporaryDirectory(prefix="persistence_bucket_") as directory:
            directory = Path(directory)
            ledger = VerificationLedger(directory / "source.sqlite", columns, keys)
            try:
                batch = []
                copied = 0
                details["phase"] = "copy_source_to_stage"

                def flush():
                    nonlocal copied
                    path = directory / "batch.csv"
                    with path.open("w", encoding="utf-8", newline="") as file:
                        file.writelines(copy_csv_chunks(batch, names))
                    inserted = import_csv(connection, path)
                    if inserted != len(batch):
                        raise ValueError("COPY input count mismatch")
                    copied += inserted
                    ledger.db.commit()
                    batch.clear()
                    details["database_bytes_peak_observed"] = max(
                        details.get("database_bytes_peak_observed", 0),
                        size_guard(connection),
                    )
                    print(
                        json.dumps(
                            {
                                "bucket": bucket,
                                "phase": details["phase"],
                                "staged_rows": copied,
                            }
                        ),
                        flush=True,
                    )

                for source in frame.toLocalIterator(prefetchPartitions=False):
                    row = {
                        name: (
                            bucket
                            if name == "bucket_id"
                            else convert_value(source[name], kind)
                        )
                        for name, kind in columns
                    }
                    ledger.add(row)  # Unique local key rejects source duplicates.
                    batch.append(row)
                    if len(batch) == BATCH_ROWS:
                        flush()
                if batch:
                    flush()
                if copied != source_rows or ledger.rows != source_rows:
                    raise ValueError("Source changed or staging count mismatch")
                details["phase"] = "verify_stage"
                details["stage_rows"] = verify_table(
                    connection, stage, ledger, directory / "verify.csv"
                )
                details["stage_bytes"] = int(
                    scalar(
                        connection, f"SELECT pg_total_relation_size('pg_temp.{stage}')"
                    )
                )
                size_guard(connection)

                # Replace only this bucket; old bucket files are retained until
                # COMMIT, and rollback restores its previous contents.
                details["phase"] = "replace_bucket"
                execute(connection, "TRUNCATE TABLE " + target)
                execute(
                    connection,
                    "INSERT INTO "
                    + target
                    + " ("
                    + column_sql
                    + ") SELECT "
                    + column_sql
                    + " FROM "
                    + stage,
                )
                details["phase"] = "verify_target"
                details["physical_rows"] = verify_table(
                    connection, target, ledger, directory / "verify.csv"
                )
                details["key_value_mismatches"] = 0
                details["target_bytes_after"] = int(
                    scalar(connection, f"SELECT pg_total_relation_size('{target}')")
                )
                details["database_bytes_peak_observed"] = max(
                    details["database_bytes_peak_observed"], size_guard(connection)
                )
                # Cluster-wide observed WAL, not necessarily this job alone.
                details["cluster_wal_bytes_during_bucket"] = int(
                    scalar(
                        connection,
                        "SELECT pg_wal_lsn_diff(pg_current_wal_lsn(),'"
                        + wal_start
                        + "')::bigint",
                    )
                )
                details["wal_measurement_limit"] = (
                    "Cluster-wide concurrent WAL; does not measure retained WAL or actual free disk."
                )
                details["phase"] = "complete"
                details["seconds"] = round(time.monotonic() - started, 2)
                write_params(
                    connection,
                    """INSERT INTO load_audit.persistence_bucket_loads
                    (source_report,bucket_id,audit_run_id,source_rows,published_rows,key_value_mismatches,details)
                    VALUES (?,?::integer,?,?::bigint,?::bigint,0,?::jsonb)
                    ON CONFLICT(source_report,bucket_id) DO UPDATE SET
                    audit_run_id=excluded.audit_run_id,source_rows=excluded.source_rows,
                    published_rows=excluded.published_rows,key_value_mismatches=0,
                    completed_at=clock_timestamp(),details=excluded.details""",
                    [
                        CONFIG["report"],
                        bucket,
                        run_id,
                        source_rows,
                        source_rows,
                        json.dumps(details),
                    ],
                )
                write_params(
                    connection,
                    """UPDATE load_audit.gold_load_runs
                    SET status='succeeded',finished_at=clock_timestamp(),details=?::jsonb WHERE run_id=?""",
                    [json.dumps(details), run_id],
                )
                connection.commit()
            finally:
                ledger.close()
        print(
            json.dumps({"run_id": run_id, "status": "succeeded", **details}), flush=True
        )
    except Exception as error:
        if connection is not None:
            connection.rollback()
        write_params(
            audit,
            """UPDATE load_audit.gold_load_runs SET status='failed',
            finished_at=clock_timestamp(),details=?::jsonb,error_type=? WHERE run_id=? AND status='running' """,
            [json.dumps(details), type(error).__name__, run_id],
        )
        if gate_changed and owns_lock:
            write_params(
                audit,
                """UPDATE load_audit.persistence_publication SET status='failed',
                updated_at=clock_timestamp(),details=?::jsonb WHERE singleton""",
                [json.dumps({"failed_bucket": bucket, "audit_run_id": run_id})],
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
            "Bucket load failed; inspect sanitized audit evidence"
        ) from None
    finally:
        if connection is not None:
            connection.close()  # Releases session advisory lock and temp data.
        audit.close()


if __name__ == "__main__":
    main()

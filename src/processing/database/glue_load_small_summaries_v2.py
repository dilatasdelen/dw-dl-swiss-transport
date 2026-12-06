"""Bounded Glue Spark JDBC loader: five approved small summaries only.

No event rows, persistence rows, or weekly evidence are loaded. A checked-in
manifest is embedded to pin source paths. Uses Glue's bundled PostgreSQL JDBC
driver through the JVM; no pip install, external secret call or NAT is needed.

Required job argument: --CONNECTION_NAME datavault-gold-postgres
Optional: --DRY_RUN true (default). Set false only for an approved live run.
Apply loader_setup.sql first, including for a dry run (audit status is saved).
"""

import csv
import hashlib
import io
import json
import math
import sys
import time
import uuid
from datetime import date, datetime, timezone

# Immutable approved snapshot: paths, row bounds and keys must be reviewed together.
# Source configuration is pinned for reproducibility; do not select the latest S3 attempt.
MANIFEST = {
    "report": "s3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json",
    "outputs": {
        "weather_impact": {
            "duplicate_keys": 0,
            "group_key": [
                "source_type",
                "status_group",
                "delay_meaning",
                "event_type",
                "grouping",
                "weather_group",
            ],
            "invalid_metric_rows": 0,
            "path": "s3://datavault-v2/gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/weather_impact/attempt=3936d69c577a4e61ae45fc16a7de23c1/",
            "research_question": "RQ1: How do delays differ between normal and "
            "adverse weather?",
            "rows": 72,
        },
        "stop_differences": {
            "duplicate_keys": 0,
            "group_key": [
                "source_type",
                "status_group",
                "delay_meaning",
                "event_type",
                "station_id",
                "canton",
                "elevation_group",
            ],
            "invalid_metric_rows": 0,
            "path": "s3://datavault-v2/gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/stop_differences/attempt=3c77745fc5f5498595222a071b79e7e4/",
            "research_question": "RQ2: Which stops show the largest "
            "weather-related differences?",
            "rows": 39215,
        },
        "elevation_patterns": {
            "duplicate_keys": 0,
            "group_key": [
                "source_type",
                "status_group",
                "delay_meaning",
                "event_type",
                "elevation_group",
                "weather_category",
            ],
            "invalid_metric_rows": 0,
            "path": "s3://datavault-v2/gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/elevation_patterns/attempt=350838bf7e5c4f34b1ee02ed22b54d6f/",
            "research_question": "Legacy elevation/weather categories; hot/cold "
            "contrasts are in temperature_comparisons",
            "rows": 161,
        },
        "network_hotspots": {
            "duplicate_keys": 0,
            "group_key": [
                "source_type",
                "status_group",
                "delay_meaning",
                "event_type",
                "dimension",
                "dimension_value",
            ],
            "invalid_metric_rows": 0,
            "path": "s3://datavault-v2/gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/network_hotspots/attempt=586462e588574b75ad82569ef9c6e620/",
            "research_question": "Descriptive stop/line/hour/weekday delay "
            "rankings; persistence is in network_persistence",
            "rows": 78681,
        },
        "temperature_comparisons": {
            "duplicate_keys": 0,
            "group_key": [
                "source_type",
                "status_group",
                "delay_meaning",
                "event_type",
                "elevation_group",
                "comparison_scope",
                "concurrent_weather",
                "temperature_band",
            ],
            "invalid_metric_rows": 0,
            "path": "s3://datavault-v2/gold/analysis_integration/run_id=snapshot-42bd74a5d1b941a6b50ae364/temperature_comparisons/attempt=d931e8cd897146a3bd035f4821c4c740/",
            "research_question": "RQ3: Hot/cold minus normal temperature "
            "within elevation and concurrent-weather "
            "groups",
            "rows": 443,
        },
    },
}
DATASETS = (
    "weather_impact",
    "stop_differences",
    "elevation_patterns",
    "network_hotspots",
    "temperature_comparisons",
)
MAX_ROWS = 150_000
IMPLEMENTATION_VERSION = "small-summaries-copy-v2"
COPY_CHUNK_CHARS = 1_000_000
LOCK_ID = 649203113  # Shared by every invocation of this loader.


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


def verify_json_csv(payload, columns, expected, keys):
    """Reconcile all returned rows locally after one bulk JDBC transfer."""
    csv.field_size_limit(8_000_000)
    seen = set()
    for record in csv.reader(io.StringIO(payload, newline="")):
        if len(record) != 1:
            raise ValueError("Invalid COPY verification record")
        raw = json.loads(record[0])
        if set(raw) != {name for name, _ in columns}:
            raise ValueError("Verification column mismatch")
        row = {}
        for column, kind in columns:
            value = raw[column]
            if kind == "date" and value is not None:
                value = date.fromisoformat(value)
            row[column] = convert_value(value, kind)
        key = tuple(row[column] for column in keys)
        if key in seen or key not in expected:
            raise ValueError("Unexpected or duplicate PostgreSQL key")
        seen.add(key)
        if any(
            not values_equal(expected[key][column], row[column], kind)
            for column, kind in columns
        ):
            raise ValueError("PostgreSQL value mismatch")
    if len(seen) != len(expected):
        raise ValueError("PostgreSQL row count mismatch")
    return len(seen)


def main():
    """Run the five-summary load as one publication transaction.

    Flow: resolve Glue arguments -> open separate audit/data connections ->
    lock receivers -> read each pinned source -> stage and compare every value
    -> optionally replace receivers -> commit data and success audit together.
    Dry runs still write audit records and use database staging/locks.
    Failures roll back data; the separate audit connection records the failure.
    """
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["CONNECTION_NAME"])
    dry_run = True
    if "--DRY_RUN" in sys.argv:
        setting = getResolvedOptions(sys.argv, ["DRY_RUN"])["DRY_RUN"].lower()
        if setting not in ("true", "false"):
            raise ValueError("DRY_RUN must be true or false")
        dry_run = setting == "true"

    context = GlueContext(SparkContext.getOrCreate())
    spark = context.spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    jvm = spark.sparkContext._jvm
    jdbc = context.extract_jdbc_conf(args["CONNECTION_NAME"])
    # Never log JDBC config, URL credentials, or exception messages.
    url = jdbc.get("fullUrl") or jdbc["url"]
    if not url.startswith("jdbc:postgresql:"):
        raise ValueError("Expected PostgreSQL connection")
    properties = jvm.java.util.Properties()
    properties.setProperty("user", jdbc["user"])
    properties.setProperty("password", jdbc["password"])
    properties.setProperty("sslmode", "require")
    properties.setProperty("connectTimeout", "30")
    properties.setProperty("socketTimeout", "180")
    jvm.java.lang.Class.forName("org.postgresql.Driver")

    def connect():
        connection = jvm.java.sql.DriverManager.getConnection(url, properties)
        statement = connection.createStatement()
        try:
            statement.execute("SET TIME ZONE 'UTC'")
            statement.execute("SET statement_timeout = '180s'")
            statement.execute("SET lock_timeout = '10s'")
        finally:
            statement.close()
        return connection

    def execute(connection, sql):
        statement = connection.createStatement()
        try:
            statement.execute(sql)
        finally:
            statement.close()

    def target_columns(connection, name):
        statement = connection.prepareStatement(
            """
            SELECT column_name, udt_name FROM information_schema.columns
            WHERE table_schema = 'gold' AND table_name = ?
            ORDER BY ordinal_position
        """
        )
        try:
            statement.setString(1, name)
            result = statement.executeQuery()
            columns = []
            while result.next():
                columns.append((str(result.getString(1)), str(result.getString(2))))
            result.close()
            if not columns:
                raise ValueError("Missing destination table")
            return columns
        finally:
            statement.close()

    def copy_manager(connection):
        pg_class = jvm.java.lang.Class.forName("org.postgresql.PGConnection")
        return connection.unwrap(pg_class).getCopyAPI()

    def bulk_insert(connection, table, columns, expected):
        # Each chunk crosses the Python/JVM boundary once, rather than once
        # per column. COPY is on the SAME connection and transaction as publish.
        names = [column for column, _ in columns]
        sql = (
            "COPY "
            + table
            + " ("
            + ",".join(map(quote_identifier, names))
            + ") FROM STDIN WITH (FORMAT CSV)"
        )
        manager = copy_manager(connection)
        inserted = 0
        for chunk in copy_csv_chunks(expected.values(), names):
            reader = jvm.java.io.StringReader(chunk)
            try:
                inserted += int(manager.copyIn(sql, reader))
            finally:
                reader.close()
        if inserted != len(expected):
            raise ValueError("COPY count mismatch")
        return inserted

    def verify(connection, table, columns, expected, keys):
        # PostgreSQL serializes each row as JSON, then COPY CSV transfers the
        # result in bulk. Python decodes it locally: no per-cell JDBC calls.
        # PostgreSQL 18 supports CSV COPY; this does not require COPY JSON.
        names = [column for column, _ in columns]
        sql = (
            "COPY (SELECT row_to_json(v)::text FROM (SELECT "
            + ",".join(map(quote_identifier, names))
            + " FROM "
            + table
            + ") AS v) TO STDOUT WITH (FORMAT CSV)"
        )
        writer = jvm.java.io.StringWriter()
        try:
            copied = int(copy_manager(connection).copyOut(sql, writer))
            payload = str(writer.toString())
        finally:
            writer.close()
        count = verify_json_csv(payload, columns, expected, keys)
        if copied != count:
            raise ValueError("COPY verification count mismatch")
        return count

    run_id = uuid.uuid4().hex
    digest = hashlib.sha256(json.dumps(MANIFEST, sort_keys=True).encode()).hexdigest()
    details = {
        "implementation": IMPLEMENTATION_VERSION,
        "dry_run": dry_run,
        "datasets": {},
        "validation": "all keys and values",
        "float_tolerance": {"relative": 1e-12, "absolute": 1e-12},
    }
    # Audit autocommit survives a failed or rolled-back data transaction.
    audit = connect()
    connection = None
    started = time.monotonic()
    try:
        statement = audit.prepareStatement(
            """
            INSERT INTO load_audit.gold_load_runs
            (run_id, snapshot_report, manifest_sha256, status, details)
            VALUES (?, ?, ?, 'running', ?::jsonb)
        """
        )
        try:
            for index, value in enumerate(
                [run_id, MANIFEST["report"], digest, json.dumps(details)], 1
            ):
                statement.setString(index, value)
            statement.executeUpdate()
        finally:
            statement.close()

        connection = connect()
        connection.setAutoCommit(False)
        statement = connection.createStatement()
        try:
            result = statement.executeQuery(
                f"SELECT pg_try_advisory_xact_lock({LOCK_ID})"
            )
            result.next()
            acquired = result.getBoolean(1)
            result.close()
            if not acquired:
                raise RuntimeError("Another loader is publishing")
        finally:
            statement.close()

        # Stop simultaneous writers from changing results while we reconcile.
        execute(
            connection,
            "LOCK TABLE "
            + ",".join("gold." + name for name in DATASETS)
            + " IN SHARE ROW EXCLUSIVE MODE",
        )
        total = 0
        for name in DATASETS:
            dataset_started = time.monotonic()
            details["current_dataset"] = name
            details["phase"] = "read_source"
            print(json.dumps({"dataset": name, "phase": "read_source"}), flush=True)
            approved = MANIFEST["outputs"][name]
            columns = target_columns(connection, name)
            names = [column for column, _ in columns]
            keys = approved["group_key"]
            frame = spark.read.parquet(approved["path"])
            if set(frame.columns) != set(names) or len(frame.columns) != len(names):
                raise ValueError("Source/target column mismatch: " + name)
            rows = frame.limit(approved["rows"] + 1).collect()
            total += len(rows)
            if len(rows) != approved["rows"] or total > MAX_ROWS:
                raise ValueError("Source count outside approved bounds")
            expected = {}
            for source in rows:
                row = {
                    column: convert_value(source[column], kind)
                    for column, kind in columns
                }
                key = tuple(row[column] for column in keys)
                if key in expected:
                    raise ValueError("Duplicate source grain")
                expected[key] = row
            del rows

            stage = "stage_" + name
            execute(
                connection,
                "CREATE TEMP TABLE "
                + stage
                + " (LIKE gold."
                + name
                + " INCLUDING ALL) ON COMMIT DROP",
            )
            column_sql = ",".join(map(quote_identifier, names))
            details["phase"] = "bulk_stage"
            bulk_insert(connection, stage, columns, expected)
            details["phase"] = "verify_stage"
            stage_count = verify(connection, stage, columns, expected, keys)
            evidence = {
                "source_rows": len(expected),
                "stage_rows": stage_count,
                "path": approved["path"],
                "key_value_mismatches": 0,
            }
            if not dry_run:
                execute(connection, "DELETE FROM gold." + name)
                execute(
                    connection,
                    "INSERT INTO gold."
                    + name
                    + " ("
                    + column_sql
                    + ") SELECT "
                    + column_sql
                    + " FROM "
                    + stage,
                )
                evidence["published_rows"] = verify(
                    connection, "gold." + name, columns, expected, keys
                )
            evidence["seconds"] = round(time.monotonic() - dataset_started, 2)
            details["datasets"][name] = evidence
            # Persist progress separately: timeout/kill cannot execute cleanup.
            progress = audit.prepareStatement(
                "UPDATE load_audit.gold_load_runs SET details=?::jsonb WHERE run_id=?"
            )
            try:
                progress.setString(1, json.dumps(details))
                progress.setString(2, run_id)
                progress.executeUpdate()
            finally:
                progress.close()
            print(json.dumps({"dataset": name, **evidence}), flush=True)

        details["phase"] = "complete"
        details["seconds"] = round(time.monotonic() - started, 2)
        # Audit success and publication are committed in the SAME transaction.
        # A hard kill before commit leaves previous data intact and a running
        # audit record, which must be reviewed, never assumed successful.
        statement = connection.prepareStatement(
            """
            UPDATE load_audit.gold_load_runs SET status='succeeded',
            finished_at=clock_timestamp(), details=?::jsonb WHERE run_id=?
        """
        )
        try:
            statement.setString(1, json.dumps(details))
            statement.setString(2, run_id)
            statement.executeUpdate()
        finally:
            statement.close()
        connection.commit()
        print(
            json.dumps({"run_id": run_id, "status": "succeeded", "dry_run": dry_run}),
            flush=True,
        )
    except Exception as error:
        if connection is not None:
            connection.rollback()
        # Avoid exception messages: JDBC errors may contain sensitive values.
        error_type = type(error).__name__
        statement = audit.prepareStatement(
            """
            UPDATE load_audit.gold_load_runs SET status='failed',
            finished_at=clock_timestamp(), details=?::jsonb, error_type=?
            WHERE run_id=? AND status='running'
        """
        )
        try:
            statement.setString(1, json.dumps(details))
            statement.setString(2, error_type)
            statement.setString(3, run_id)
            statement.executeUpdate()
        finally:
            statement.close()
        print(
            json.dumps(
                {"run_id": run_id, "status": "failed", "error_type": error_type}
            ),
            flush=True,
        )
        raise RuntimeError("Loader failed; inspect sanitized audit record") from None
    finally:
        if connection is not None:
            connection.close()
        audit.close()


if __name__ == "__main__":
    main()

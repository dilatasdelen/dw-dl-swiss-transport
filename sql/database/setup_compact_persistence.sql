-- Approved compact persistence serving layout. Run as datavault_admin.
-- NO Gold rows are loaded. No RDS storage settings are changed.
-- The old receiver must be EMPTY. Dependencies prevent DROP (no CASCADE).
-- The five already-loaded summaries are untouched.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL lock_timeout = '10s';
SELECT pg_advisory_xact_lock(649203117);
DO $$
BEGIN
    IF current_database() <> 'datavault' THEN
        RAISE EXCEPTION 'Connect to datavault before applying this file';
    END IF;
    IF to_regclass('gold.network_persistence_data') IS NOT NULL
       OR to_regclass('load_audit.persistence_publication') IS NOT NULL THEN
        RAISE EXCEPTION 'Compact setup already exists; inspect rather than recreate it';
    END IF;
END $$;
LOCK TABLE gold.network_persistence IN ACCESS EXCLUSIVE MODE;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM gold.network_persistence LIMIT 1) THEN
        RAISE EXCEPTION 'Existing persistence receiver is not empty; migration cancelled';
    END IF;
END $$;

CREATE TABLE load_audit.persistence_publication (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source_report text NOT NULL,
    expected_rows bigint NOT NULL CHECK (expected_rows > 0),
    status text NOT NULL CHECK (status IN ('empty','loading','ready','failed')),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL DEFAULT '{}'::jsonb
);
CREATE TABLE load_audit.persistence_bucket_loads (
    source_report text NOT NULL,
    bucket_id integer NOT NULL CHECK (bucket_id BETWEEN 0 AND 31),
    audit_run_id text NOT NULL REFERENCES load_audit.gold_load_runs(run_id),
    source_rows bigint NOT NULL CHECK (source_rows > 0),
    published_rows bigint NOT NULL CHECK (published_rows = source_rows),
    key_value_mismatches bigint NOT NULL CHECK (key_value_mismatches = 0),
    completed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    details jsonb NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (source_report, bucket_id)
);

INSERT INTO load_audit.persistence_publication (source_report,expected_rows,status)
VALUES ('s3://datavault-v2/quality/gold_persistence_batched/run_id=bounded-317c2b7f48512c6f29ee8424/attempts/f7491ee1db0043599109434240e49b58/report.json',17174568,'empty');

CREATE TABLE gold.network_persistence_data (
    bucket_id integer NOT NULL CHECK (bucket_id BETWEEN 0 AND 31),
    source_type text,
    status_group text,
    delay_meaning text,
    event_type text,
    stop_id text,
    reference_feed_version text,
    route_namespace text,
    route_key text,
    local_hour integer,
    day_class text,
    weather_scope text,
    events_total bigint,
    observation_count bigint,
    severe_observation_count bigint,
    cancelled_count bigint,
    missing_delay_count bigint,
    observed_weeks bigint,
    valid_weeks bigint,
    weeks_above_threshold bigint,
    incomplete_version_weeks_observed bigint,
    eligible_weeks bigint,
    observed_dates_count integer,
    usable_dates_count integer,
    normal_observation_count bigint,
    adverse_observation_count bigint,
    unknown_observation_count bigint,
    median_delay_s bigint,
    p90_delay_s bigint,
    severe_delay_rate double precision,
    valid_week_share double precision,
    severe_week_share double precision,
    date_range_start date,
    date_range_end date,
    sufficient_coverage boolean,
    persistent_hotspot boolean,
    sparse_weather_comparison boolean,
    rule_version text,
    created_at_utc timestamptz,
    CONSTRAINT network_persistence_data_grain_key UNIQUE NULLS NOT DISTINCT (bucket_id, source_type, status_group, delay_meaning, event_type, stop_id, reference_feed_version, route_namespace, route_key, local_hour, day_class, weather_scope)
) PARTITION BY LIST (bucket_id);
CREATE TABLE gold.network_persistence_b00
    PARTITION OF gold.network_persistence_data FOR VALUES IN (0);
CREATE TABLE gold.network_persistence_b01
    PARTITION OF gold.network_persistence_data FOR VALUES IN (1);
CREATE TABLE gold.network_persistence_b02
    PARTITION OF gold.network_persistence_data FOR VALUES IN (2);
CREATE TABLE gold.network_persistence_b03
    PARTITION OF gold.network_persistence_data FOR VALUES IN (3);
CREATE TABLE gold.network_persistence_b04
    PARTITION OF gold.network_persistence_data FOR VALUES IN (4);
CREATE TABLE gold.network_persistence_b05
    PARTITION OF gold.network_persistence_data FOR VALUES IN (5);
CREATE TABLE gold.network_persistence_b06
    PARTITION OF gold.network_persistence_data FOR VALUES IN (6);
CREATE TABLE gold.network_persistence_b07
    PARTITION OF gold.network_persistence_data FOR VALUES IN (7);
CREATE TABLE gold.network_persistence_b08
    PARTITION OF gold.network_persistence_data FOR VALUES IN (8);
CREATE TABLE gold.network_persistence_b09
    PARTITION OF gold.network_persistence_data FOR VALUES IN (9);
CREATE TABLE gold.network_persistence_b10
    PARTITION OF gold.network_persistence_data FOR VALUES IN (10);
CREATE TABLE gold.network_persistence_b11
    PARTITION OF gold.network_persistence_data FOR VALUES IN (11);
CREATE TABLE gold.network_persistence_b12
    PARTITION OF gold.network_persistence_data FOR VALUES IN (12);
CREATE TABLE gold.network_persistence_b13
    PARTITION OF gold.network_persistence_data FOR VALUES IN (13);
CREATE TABLE gold.network_persistence_b14
    PARTITION OF gold.network_persistence_data FOR VALUES IN (14);
CREATE TABLE gold.network_persistence_b15
    PARTITION OF gold.network_persistence_data FOR VALUES IN (15);
CREATE TABLE gold.network_persistence_b16
    PARTITION OF gold.network_persistence_data FOR VALUES IN (16);
CREATE TABLE gold.network_persistence_b17
    PARTITION OF gold.network_persistence_data FOR VALUES IN (17);
CREATE TABLE gold.network_persistence_b18
    PARTITION OF gold.network_persistence_data FOR VALUES IN (18);
CREATE TABLE gold.network_persistence_b19
    PARTITION OF gold.network_persistence_data FOR VALUES IN (19);
CREATE TABLE gold.network_persistence_b20
    PARTITION OF gold.network_persistence_data FOR VALUES IN (20);
CREATE TABLE gold.network_persistence_b21
    PARTITION OF gold.network_persistence_data FOR VALUES IN (21);
CREATE TABLE gold.network_persistence_b22
    PARTITION OF gold.network_persistence_data FOR VALUES IN (22);
CREATE TABLE gold.network_persistence_b23
    PARTITION OF gold.network_persistence_data FOR VALUES IN (23);
CREATE TABLE gold.network_persistence_b24
    PARTITION OF gold.network_persistence_data FOR VALUES IN (24);
CREATE TABLE gold.network_persistence_b25
    PARTITION OF gold.network_persistence_data FOR VALUES IN (25);
CREATE TABLE gold.network_persistence_b26
    PARTITION OF gold.network_persistence_data FOR VALUES IN (26);
CREATE TABLE gold.network_persistence_b27
    PARTITION OF gold.network_persistence_data FOR VALUES IN (27);
CREATE TABLE gold.network_persistence_b28
    PARTITION OF gold.network_persistence_data FOR VALUES IN (28);
CREATE TABLE gold.network_persistence_b29
    PARTITION OF gold.network_persistence_data FOR VALUES IN (29);
CREATE TABLE gold.network_persistence_b30
    PARTITION OF gold.network_persistence_data FOR VALUES IN (30);
CREATE TABLE gold.network_persistence_b31
    PARTITION OF gold.network_persistence_data FOR VALUES IN (31);

-- Replace ONLY the proven-empty receiver; RESTRICT preserves unknown dependencies.
DROP TABLE gold.network_persistence RESTRICT;

-- Tableau sees no persistence results until all 32 buckets from the SAME
-- approved report have been validated and publication is marked ready.
CREATE VIEW gold.network_persistence AS
SELECT
    d.source_type,
    d.status_group,
    d.delay_meaning,
    d.event_type,
    d.stop_id,
    d.reference_feed_version,
    d.route_namespace,
    d.route_key,
    d.local_hour,
    d.day_class,
    d.weather_scope,
    d.events_total,
    d.observation_count,
    d.severe_observation_count,
    d.cancelled_count,
    d.missing_delay_count,
    d.observed_weeks,
    d.valid_weeks,
    d.weeks_above_threshold,
    d.incomplete_version_weeks_observed,
    d.eligible_weeks,
    d.observed_dates_count,
    d.usable_dates_count,
    d.normal_observation_count,
    d.adverse_observation_count,
    d.unknown_observation_count,
    d.median_delay_s,
    d.p90_delay_s,
    d.severe_delay_rate,
    d.valid_week_share,
    d.severe_week_share,
    d.date_range_start,
    d.date_range_end,
    d.sufficient_coverage,
    d.persistent_hotspot,
    d.sparse_weather_comparison,
    d.rule_version,
    d.created_at_utc
FROM gold.network_persistence_data d
WHERE EXISTS (
    SELECT 1 FROM load_audit.persistence_publication p
    WHERE p.singleton AND p.status='ready'
      AND (SELECT count(*) FROM load_audit.persistence_bucket_loads b
           WHERE b.source_report=p.source_report) = 32
      AND (SELECT sum(b.published_rows) FROM load_audit.persistence_bucket_loads b
           WHERE b.source_report=p.source_report) = p.expected_rows
);
COMMENT ON VIEW gold.network_persistence IS
    'Compact RQ4 serving view. Supporting arrays remain in approved S3 output. Hidden until complete validated publication.';
COMMENT ON COLUMN gold.network_persistence.persistent_hotspot IS
    'NULL means insufficient coverage, not reliable.';
COMMENT ON COLUMN gold.network_persistence_data.bucket_id IS
    'Validated source bucket: Spark pmod(xxhash64(source/status/meaning/event type/stop/feed version/native route/local hour/day class),32); weather_scope is excluded from this hash.';

GRANT SELECT ON gold.network_persistence TO gold_loader, tableau_reader;
GRANT SELECT ON gold.network_persistence_data TO gold_loader;
REVOKE ALL ON gold.network_persistence_data FROM tableau_reader;
GRANT SELECT, UPDATE ON load_audit.persistence_publication TO gold_loader;
GRANT SELECT, INSERT, UPDATE ON load_audit.persistence_bucket_loads TO gold_loader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b00 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b00 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b01 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b01 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b02 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b02 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b03 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b03 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b04 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b04 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b05 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b05 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b06 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b06 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b07 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b07 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b08 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b08 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b09 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b09 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b10 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b10 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b11 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b11 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b12 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b12 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b13 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b13 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b14 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b14 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b15 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b15 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b16 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b16 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b17 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b17 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b18 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b18 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b19 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b19 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b20 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b20 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b21 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b21 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b22 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b22 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b23 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b23 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b24 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b24 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b25 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b25 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b26 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b26 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b27 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b27 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b28 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b28 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b29 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b29 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b30 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b30 FROM tableau_reader;
GRANT SELECT, INSERT, TRUNCATE ON gold.network_persistence_b31 TO gold_loader;
REVOKE ALL ON gold.network_persistence_b31 FROM tableau_reader;

-- Readers must use the view, never individual buckets. A refresh is not atomic
-- across buckets: pause Tableau extracts and mark loading BEFORE replacing any.
COMMIT;

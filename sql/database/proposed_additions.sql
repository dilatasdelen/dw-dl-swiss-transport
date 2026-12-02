-- Historical initial receivers, validated against the approved Parquet schemas.
-- Persistence is subsequently migrated by setup_compact_persistence.sql.

-- Additive only. Intentionally fail if either table exists: inspect drift instead of hiding it.

-- Does not create or load event-detail or weekly evidence tables.

\set ON_ERROR_STOP on

BEGIN;

SET LOCAL lock_timeout = '5s';

CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE gold.temperature_comparisons (
    source_type text,
    status_group text,
    delay_meaning text,
    event_type text,
    elevation_group text,
    comparison_scope text,
    concurrent_weather text,
    temperature_band text,
    events_total bigint,
    observation_count bigint,
    cancelled_count bigint,
    observed_dates bigint,
    usable_dates bigint,
    median_delay_s bigint,
    p90_delay_s bigint,
    mean_delay_s double precision,
    severe_delay_rate double precision,
    date_range_start date,
    date_range_end date,
    normal_events_total bigint,
    normal_observation_count bigint,
    normal_cancelled_count bigint,
    normal_observed_dates bigint,
    normal_usable_dates bigint,
    normal_median_delay_s bigint,
    normal_p90_delay_s bigint,
    normal_mean_delay_s double precision,
    normal_severe_delay_rate double precision,
    normal_date_range_start date,
    normal_date_range_end date,
    median_delay_difference_s bigint,
    p90_delay_difference_s bigint,
    severe_rate_difference double precision,
    meets_minimum_observations boolean,
    comparison_meets_minimum_observations boolean,
    sparse_comparison boolean,
    research_question text,
    created_at_utc timestamptz,
    CONSTRAINT temperature_comparisons_grain_key UNIQUE NULLS NOT DISTINCT (source_type, status_group, delay_meaning, event_type, elevation_group, comparison_scope, concurrent_weather, temperature_band)
);

CREATE TABLE gold.network_persistence (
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
    observed_service_dates date[],
    valid_week_starts date[],
    eligible_week_starts date[],
    weather_products text[],
    weather_models text[],
    date_range_start date,
    date_range_end date,
    sufficient_coverage boolean,
    persistent_hotspot boolean,
    sparse_weather_comparison boolean,
    rule_version text,
    created_at_utc timestamptz,
    CONSTRAINT network_persistence_grain_key UNIQUE NULLS NOT DISTINCT (source_type, status_group, delay_meaning, event_type, stop_id, reference_feed_version, route_namespace, route_key, local_hour, day_class, weather_scope)
);

COMMENT ON COLUMN gold.network_persistence.persistent_hotspot IS 'NULL means insufficient coverage, not reliable.';

COMMENT ON COLUMN gold.temperature_comparisons.comparison_scope IS 'Overlapping views: select one scope; do not sum across scopes.';

-- Match columns by name in the loader; Parquet column order differs.
-- Parse created_at_utc strings as UTC-aware timestamps; preserve NULLs in arrays.
GRANT SELECT, INSERT, UPDATE, DELETE ON
    gold.temperature_comparisons, gold.network_persistence TO gold_loader;
GRANT SELECT ON
    gold.temperature_comparisons, gold.network_persistence TO tableau_reader;

COMMIT;

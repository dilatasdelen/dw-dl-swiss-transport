"""Integrated research summaries: staged output, no production overwrite.

Uses the latest approved Gold manifest, pinned once per run. Existing four
summary schemas remain available. Adds temperature_comparisons (RQ3),
network_persistence (RQ4) and weekly evidence (S3) as separate datasets.

Outputs: gold/analysis_integration/run_id=RUN_ID/TABLE/
Report: quality/gold_analysis_integration/run_id=RUN_ID/report.json
Successful pointer: quality/gold_analysis_integration/latest_successful.json
Rerun the identical script/settings/manifest to resume validated output stages.
Partial writes without validation checkpoints are never reused. Keep max concurrency 1.
This pointer is integration evidence, not PostgreSQL load approval.

Default is a bounded five-week integration run: 2026-01-05 to 2026-02-08.
DATA_BUCKET is required. Optional START_DATE/END_DATE select up to six complete
weeks. FULL_PERIOD=true explicitly selects all approved manifest dates instead.
Do not launch full mode before checking the repaired Gold audit, output schema
agreement and appropriate resources. The pilot's runtime is not a measured
estimate of full-year processing time.

The existing production Gold summaries and SQL schemas are not changed.
New RQ3/RQ4 tables require reviewed SQL definitions before database loading.
"""

import json
import sys
from datetime import datetime, timezone


COLUMNS = {
    "source_type": "source_type",
    "time_status": "time_status",          # Ist-Daten: REAL/GESCHAETZT/PROGNOSE/UNBEKANNT; GTFS-RT: selection status
    "event_type": "event_type",            # arrival or departure
    "service_date": "service_date",
    "event_time_utc": "scheduled_time_utc",
    "delay_s": "delay_seconds",
    "station_id": "didok",                 # Gold has no station name; stations are identified by didok
    "canton": "study_canton_code",
    "elevation_m": "elevation_m",
    "temperature_c": "temperature_2m_c",
    "precipitation_mm": "precipitation_mm",
    "snowfall_cm": "snowfall_cm",
    "wind_kmh": "wind_speed_10m_kmh",
    "missing_weather": "missing_weather",  
}
# Columns only present for Ist-Daten. Missing columns become NULL instead of failing the job.
OPTIONAL_COLUMNS = {
    "line": ("line_id", "string"),
    "is_cancelled": ("is_cancelled", "boolean"),
}

# Analysis rules (documented in _definitions.json and every report)
DEFINITIONS = {
    "delay": "delay_seconds of each stop event; cancelled events and events without a delay are excluded from delay metrics but counted",
    "severe_delay_threshold_seconds": 180,
    "severe_delay_rationale": "3 minutes, the threshold Swiss rail punctuality statistics use for 'late'",
    "weather_source": "gtfs_rt uses the forecast available at prediction time; istdaten uses ERA5 historical reanalysis",
    "weather_categories_in_priority_order": [
        {"category": "snow", "rule": "snowfall_cm >= 0.1 in the event hour"},
        {"category": "rain", "rule": "precipitation_mm >= 1.0 in the event hour"},
        {"category": "strong_wind", "rule": "wind_speed_10m_kmh >= 39 (Beaufort 6)"},
        {"category": "frost", "rule": "temperature_2m_c <= 0"},
        {"category": "normal", "rule": "none of the above"},
        {"category": "no_weather", "rule": "missing_weather is true or no weather value joined"},
    ],
    "adverse_weather": "any category except normal and no_weather",
    "elevation_groups_m": {"low": "< 500", "medium": "500 to < 1000", "high": ">= 1000", "unknown": "no elevation"},
    "minimum_observations": 30,
    "minimum_observations_rule": "rankings and differences use only groups with at least this many events on each compared side; smaller groups stay in the output with meets_minimum_observations = false",
    "time_zone_for_hour_and_weekday": "Europe/Zurich",
    "delay_meaning": {"gtfs_rt": "published_prediction", "REAL": "measured", "GESCHAETZT": "estimated",
                      "PROGNOSE": "forecast_in_source", "UNBEKANNT": "unknown"},
    "percentiles": "approximate (Spark percentile_approx, accuracy 10000)",
}

MANIFEST_KEY = "quality/stop_event_analysis_audit/run_id=e85ad74b72a34f148645542a73dd8cfe/input_manifest.json"
RULE_VERSION = "gold-events-v2"
OUTPUT_PREFIX = "gold/analysis"
REPORT_KEY = "quality/gold_analysis/report.json"


def prepare(events):
    """Rename to the logical names and add weather category, adverse flag, elevation group."""
    from pyspark.sql import functions as F

    rules = DEFINITIONS
    columns = [F.col(source).alias(name) for name, source in COLUMNS.items()]
    for name, (source, kind) in OPTIONAL_COLUMNS.items():
        columns.append((F.col(source) if source in events.columns else F.lit(None)).cast(kind).alias(name))
    frame = events.select(*columns)
    snow, rain, wind, frost = (F.col("snowfall_cm") >= 0.1, F.col("precipitation_mm") >= 1.0,
                               F.col("wind_kmh") >= 39, F.col("temperature_c") <= 0)

    has_weather = ~F.coalesce("missing_weather", F.lit(True)) & (
        F.col("temperature_c").isNotNull() | F.col("precipitation_mm").isNotNull())
    category = (F.when(~has_weather, "no_weather").when(snow, "snow").when(rain, "rain")
                 .when(wind, "strong_wind").when(frost, "frost").otherwise("normal"))
    elevation = (F.when(F.col("elevation_m").isNull(), "unknown")
                  .when(F.col("elevation_m") < 500, "low")
                  .when(F.col("elevation_m") < 1000, "medium").otherwise("high"))
    local = F.from_utc_timestamp("event_time_utc", rules["time_zone_for_hour_and_weekday"])
    meaning = F.when(F.col("source_type") == "gtfs_rt", "published_prediction")
    for status, label in rules["delay_meaning"].items():
        if status != "gtfs_rt":
            meaning = meaning.when(F.col("time_status") == status, label)
    return frame.select(
        "*",
        F.coalesce("time_status", F.lit("NONE")).alias("status_group"),
        meaning.otherwise("unknown").alias("delay_meaning"),
        category.alias("weather_category"),
        F.when(category.isin("normal", "no_weather"), F.lit(False))
         .otherwise(F.lit(True)).alias("is_adverse_weather"),
        elevation.alias("elevation_group"),
        F.hour(local).alias("hour_of_day_local"),
        F.date_format(local, "EEEE").alias("weekday_local"),
        (F.coalesce("is_cancelled", F.lit(False)) | F.col("delay_s").isNull()).alias("excluded_from_metrics"),
    )


def metrics(frame, group_by):
    """Observation counts and delay metrics per group (delay metrics only on usable events)."""
    from pyspark.sql import functions as F

    usable = ~F.col("excluded_from_metrics")
    delay = F.when(usable, F.col("delay_s"))
    threshold = DEFINITIONS["severe_delay_threshold_seconds"]
    return frame.groupBy(*group_by).agg(
        F.count(F.lit(1)).alias("events_total"),
        F.sum(usable.cast("long")).alias("observation_count"),
        F.sum(F.coalesce("is_cancelled", F.lit(False)).cast("long")).alias("cancelled_count"),
        F.percentile_approx(delay, 0.5, 10000).alias("median_delay_s"),
        F.percentile_approx(delay, 0.9, 10000).alias("p90_delay_s"),
        F.avg(delay).alias("mean_delay_s"),
        (F.sum(F.when(usable & (F.col("delay_s") >= threshold), 1).otherwise(0))
         / F.when(F.sum(usable.cast("long")) > 0, F.sum(usable.cast("long")))).alias("severe_delay_rate"),
        F.min("service_date").alias("date_range_start"),
        F.max("service_date").alias("date_range_end"),
    )


def with_min_obs(frame, *count_columns):
    from pyspark.sql import functions as F

    minimum = DEFINITIONS["minimum_observations"]
    condition = F.lit(True)
    for column in count_columns:
        condition = condition & (F.coalesce(F.col(column), F.lit(0)) >= minimum)
    return frame.withColumn("meets_minimum_observations", condition)


SOURCE = ["source_type", "status_group", "delay_meaning", "event_type"]


def weather_impact(events):
    """RQ1: per weather category, and normal vs any adverse weather."""
    from pyspark.sql import functions as F

    by_category = (metrics(events, SOURCE + ["weather_category"])
                   .withColumn("grouping", F.lit("weather_category"))
                   .withColumnRenamed("weather_category", "weather_group"))
    by_adverse = (metrics(events.where(F.col("weather_category") != "no_weather"),
                          SOURCE + ["is_adverse_weather"])
                  .withColumn("grouping", F.lit("adverse_vs_normal"))
                  .withColumn("weather_group", F.when(F.col("is_adverse_weather"), "adverse").otherwise("normal"))
                  .drop("is_adverse_weather"))
    return with_min_obs(by_category.unionByName(by_adverse), "observation_count")


def compare_normal_adverse(events, keys):
    """Per group: metrics under normal and adverse weather side by side, plus differences."""
    from pyspark.sql import functions as F

    base = events.where(F.col("weather_category") != "no_weather")
    normal = metrics(base.where(~F.col("is_adverse_weather")), keys)
    adverse = metrics(base.where(F.col("is_adverse_weather")), keys)
    value_columns = [c for c in normal.columns if c not in keys]
    joined = (normal.select(*keys, *[F.col(c).alias(f"normal_{c}") for c in value_columns])
              .join(adverse.select(*keys, *[F.col(c).alias(f"adverse_{c}") for c in value_columns]),
                    keys, "full"))
    return with_min_obs(
        joined.withColumn("median_delay_difference_s",
                          F.col("adverse_median_delay_s") - F.col("normal_median_delay_s"))
              .withColumn("severe_rate_difference",
                          F.col("adverse_severe_delay_rate") - F.col("normal_severe_delay_rate")),
        "normal_observation_count", "adverse_observation_count")


def stop_differences(events):
    """RQ2: stops ranked by the median-delay difference between adverse and normal weather."""
    from pyspark.sql import Window, functions as F

    keys = SOURCE + ["station_id", "canton", "elevation_group"]
    compared = compare_normal_adverse(events, keys)
    rank = Window.partitionBy(*SOURCE).orderBy(F.desc_nulls_last("median_delay_difference_s"),
                                                F.desc_nulls_last("severe_rate_difference"))
    ranked = compared.where("meets_minimum_observations").withColumn("difference_rank", F.row_number().over(rank))
    return compared.join(ranked.select(*keys, "difference_rank"), keys, "left")


def elevation_patterns(events):
    """RQ3: elevation groups x weather category (incl. frost and snow)."""
    return with_min_obs(metrics(events, SOURCE + ["elevation_group", "weather_category"]), "observation_count")


def network_hotspots(events):
    """RQ4: stops, lines, hours and weekdays, overall and under adverse vs normal weather."""
    from pyspark.sql import Window, functions as F

    parts = []
    for dimension, column in [("station", "station_id"), ("line", "line"),
                              ("hour_of_day", "hour_of_day_local"), ("weekday", "weekday_local")]:
        keyed = events.withColumn("dimension", F.lit(dimension)) \
                      .withColumn("dimension_value", F.col(column).cast("string"))
        keys = SOURCE + ["dimension", "dimension_value"]
        overall = with_min_obs(metrics(keyed, keys), "observation_count")
        compared = compare_normal_adverse(keyed, keys).select(
            *keys, "normal_observation_count", "adverse_observation_count",
            "normal_median_delay_s", "adverse_median_delay_s",
            "normal_severe_delay_rate", "adverse_severe_delay_rate",
            "median_delay_difference_s", "severe_rate_difference")
        parts.append(overall.join(compared, keys, "left"))
    combined = parts[0]
    for part in parts[1:]:
        combined = combined.unionByName(part)
    rank = Window.partitionBy(*SOURCE, "dimension").orderBy(F.desc_nulls_last("severe_delay_rate"),
                                                            F.desc_nulls_last("median_delay_s"))
    ranked = combined.where("meets_minimum_observations").withColumn("hotspot_rank", F.row_number().over(rank))
    keys = SOURCE + ["dimension", "dimension_value"]
    return combined.join(ranked.select(*keys, "hotspot_rank"), keys, "left")


OUTPUTS = {
    "weather_impact": ("RQ1: How do delays differ between normal and adverse weather?", weather_impact),
    "stop_differences": ("RQ2: Which stops show the largest weather-related differences?", stop_differences),
    "elevation_patterns": ("RQ3: Do cold and snow affect elevation groups differently?", elevation_patterns),
    "network_hotspots": ("RQ4: Which stops, lines and time periods are persistent hotspots?", network_hotspots),
}



def prepare_temperature(events):
    from pyspark.sql import functions as F

    rules = DEFINITIONS
    columns = [F.col(source).alias(name) for name, source in COLUMNS.items()]
    for name, (source, kind) in OPTIONAL_COLUMNS.items():
        columns.append((F.col(source) if source in events.columns else F.lit(None)).cast(kind).alias(name))
    frame = events.select(*columns)
    snow, rain, wind, frost = (F.col("snowfall_cm") >= 0.1, F.col("precipitation_mm") >= 1.0,
                               F.col("wind_kmh") >= 39, F.col("temperature_c") <= 0)
    has_weather = ~F.coalesce("missing_weather", F.lit(True)) & (
        F.col("temperature_c").isNotNull() | F.col("precipitation_mm").isNotNull())
    category = (F.when(~has_weather, "no_weather").when(snow, "snow").when(rain, "rain")
                 .when(wind, "strong_wind").when(frost, "frost").otherwise("normal"))
    # Temperature is independent of the priority-based RQ1 weather category.
    # A snowy -5 C hour remains cold; a rainy 28 C hour remains hot.
    temperature_known = (~F.coalesce(F.col("missing_weather"), F.lit(True))
                         & F.col("temperature_c").isNotNull()
                         & ~F.isnan("temperature_c"))
    temperature_band = (F.when(~temperature_known, "unknown")
                        .when(F.col("temperature_c") < 0, "cold")
                        .when(F.col("temperature_c") >= 25, "hot")
                        .otherwise("normal"))

    # Use a separate combination label for concurrent conditions. Missing one
    # measurement prevents us from claiming that the hour had no other hazard.
    concurrent_known = ~F.coalesce(F.col("missing_weather"), F.lit(True))
    for field in ("precipitation_mm", "snowfall_cm", "wind_kmh"):
        concurrent_known = (concurrent_known & F.col(field).isNotNull() & ~F.isnan(field))
    hazards = F.concat_ws("+", F.when(rain, "rain"), F.when(snow, "snow"),
                         F.when(wind, "strong_wind"))
    concurrent = (F.when(~concurrent_known, "unknown")
                  .when(F.length(hazards) == 0, "none").otherwise(hazards))
    elevation = (F.when(F.col("elevation_m").isNull(), "unknown")
                  .when(F.col("elevation_m") < 500, "low")
                  .when(F.col("elevation_m") < 1000, "medium").otherwise("high"))
    local = F.from_utc_timestamp("event_time_utc", rules["time_zone_for_hour_and_weekday"])
    meaning = F.when(F.col("source_type") == "gtfs_rt", "published_prediction")
    for status, label in rules["delay_meaning"].items():
        if status != "gtfs_rt":
            meaning = meaning.when(F.col("time_status") == status, label)
    return frame.select(
        "*",
        F.coalesce("time_status", F.lit("NONE")).alias("status_group"),
        meaning.otherwise("unknown").alias("delay_meaning"),
        category.alias("weather_category"),
        temperature_band.alias("temperature_band"),
        concurrent.alias("concurrent_weather"),
        F.when(category.isin("normal", "no_weather"), F.lit(False))
         .otherwise(F.lit(True)).alias("is_adverse_weather"),
        elevation.alias("elevation_group"),
        F.hour(local).alias("hour_of_day_local"),
        F.date_format(local, "EEEE").alias("weekday_local"),
        (F.coalesce("is_cancelled", F.lit(False)) | F.col("delay_s").isNull()).alias("excluded_from_metrics"),
    )


def temperature_comparisons(events):
    """RQ3: counts/metrics and explicit hot/cold-minus-normal differences.

    Unknown temperatures stay visible in the band summary. Comparison rows
    retain sparse or absent normal references with a false sufficiency flag.
    Actual source statuses remain separate through SOURCE in every group key.
    """
    from pyspark.sql import functions as F

    # Two views: all concurrent conditions pooled, and combinations stratified.
    # Consumers must select one view, rather than summing both and double counting.
    pooled = events.withColumn("comparison_scope", F.lit("all_conditions")) \
                   .withColumn("concurrent_weather", F.lit("all"))
    stratified = events.withColumn("comparison_scope", F.lit("concurrent_weather_stratum"))
    expanded = pooled.unionByName(stratified)
    keys = SOURCE + ["elevation_group", "comparison_scope", "concurrent_weather"]
    bands = with_min_obs(temperature_metrics(expanded, keys + ["temperature_band"]), "observation_count")

    # Left join each band to its own normal-temperature baseline. All key
    # fields are non-null prepared group labels, so equality joins retain them.
    baseline_fields = [c for c in bands.columns if c not in keys + ["temperature_band", "meets_minimum_observations"]]
    normal = bands.where(F.col("temperature_band") == "normal").select(
        *keys, *[F.col(c).alias("normal_" + c) for c in baseline_fields])
    result = bands.join(normal, keys, "left")
    for output, metric in [("median_delay_difference_s", "median_delay_s"),
                           ("p90_delay_difference_s", "p90_delay_s"),
                           ("severe_rate_difference", "severe_delay_rate")]:
        result = result.withColumn(output, F.col(metric) - F.col("normal_" + metric))
    enough = ((F.col("observation_count") >= DEFINITIONS["minimum_observations"])
              & (F.coalesce(F.col("normal_observation_count"), F.lit(0))
                 >= DEFINITIONS["minimum_observations"])
              & F.col("temperature_band").isin("hot", "cold"))
    return (result.withColumn("comparison_meets_minimum_observations", enough)
            .withColumn("sparse_comparison", ~enough))


def temperature_metrics(frame, group_by):
    from pyspark.sql import functions as F

    usable = ~F.col("excluded_from_metrics")
    delay = F.when(usable, F.col("delay_s"))
    threshold = DEFINITIONS["severe_delay_threshold_seconds"]
    return frame.groupBy(*group_by).agg(
        F.count(F.lit(1)).alias("events_total"),
        F.sum(usable.cast("long")).alias("observation_count"),
        F.sum(F.coalesce("is_cancelled", F.lit(False)).cast("long")).alias("cancelled_count"),
        F.percentile_approx(delay, 0.5, 10000).alias("median_delay_s"),
        F.percentile_approx(delay, 0.9, 10000).alias("p90_delay_s"),
        F.avg(delay).alias("mean_delay_s"),
        (F.sum(F.when(usable & (F.col("delay_s") >= threshold), 1).otherwise(0))
         / F.when(F.sum(usable.cast("long")) > 0, F.sum(usable.cast("long")))).alias("severe_delay_rate"),
        F.countDistinct("service_date").alias("observed_dates"),
        F.countDistinct(F.when(usable, F.col("service_date"))).alias("usable_dates"),
        F.min("service_date").alias("date_range_start"),
        F.max("service_date").alias("date_range_end"),
    )


PERSISTENCE_COLUMNS = ['source_type', 'time_status', 'event_type', 'stop_id',
                'reference_feed_version', 'route_id', 'line_id', 'event_key',
                'service_date', 'scheduled_time_utc', 'delay_seconds', 'is_cancelled',
                'missing_weather', 'temperature_2m_c', 'precipitation_mm',
                'snowfall_cm', 'wind_speed_10m_kmh', 'data_product', 'model']

MIN_OBSERVATIONS = 10
MIN_WEEKS = 5
SEVERE_DELAY_SECONDS = 180
SEVERE_WEEK_RATE = 0.20
MIN_VALID_SHARE = 0.50
MIN_SEVERE_SHARE = 0.50
SUMMARY_RULE_VERSION = "research-summaries-v3-integrated"
PERSISTENCE_RULE_VERSION = "hotspot-persistence-v2-weekly-pilot"


def log(stage):
    print(json.dumps({"stage": stage, "at_utc": datetime.now(timezone.utc).isoformat()}), flush=True)


def build_persistence(raw, materialize=None, memo=None):
    """Return summary, weekly evidence and quality checks; do not publish here."""
    from pyspark.sql import functions as F
    from pyspark import StorageLevel
    RULE_VERSION = PERSISTENCE_RULE_VERSION
    memo = memo or (lambda name, calculate: calculate())
    base = raw.select(*PERSISTENCE_COLUMNS)
    # Use source-native identifiers; missing identities are diagnostics rather
    # than a single anonymous route that would create a misleading hotspot.
    route = F.when(F.col('source_type') == 'gtfs_rt', F.col('route_id')).otherwise(F.col('line_id'))
    identified = base.withColumn('route_key', route.cast('string'))
    identity_ok = F.lit(True)
    for field in ('stop_id', 'reference_feed_version', 'route_key'):
        identity_ok = identity_ok & (F.length(F.trim(F.coalesce(F.col(field).cast('string'), F.lit('')))) > 0)
    identity_ok = identity_ok & F.col('scheduled_time_utc').isNotNull()
    diagnostics = memo('identity_diagnostics', lambda: [r.asDict() for r in identified.groupBy('source_type').agg(
        F.count('*').alias('events_total'),
        F.sum((~identity_ok).cast('long')).alias('excluded_identity_or_time_events'),
    ).collect()])
    local = F.from_utc_timestamp('scheduled_time_utc', 'Europe/Zurich')
    meaning = F.when(F.col('source_type') == 'gtfs_rt', 'published_prediction')
    for code, label in [('REAL', 'measured'), ('GESCHAETZT', 'estimated'),
                        ('PROGNOSE', 'forecast_in_source'), ('UNBEKANNT', 'unknown')]:
        meaning = meaning.when(F.col('time_status') == code, label)

    # Keep the EXISTING RQ1 category priority, rather than silently substituting
    # RQ3's independent hot/cold temperature bands. Report unknowns explicitly.
    has_weather = ~F.coalesce(F.col('missing_weather'), F.lit(True)) & (
        F.col('temperature_2m_c').isNotNull() | F.col('precipitation_mm').isNotNull())
    category = (F.when(~has_weather, 'no_weather')
                .when(F.col('snowfall_cm') >= 0.1, 'snow')
                .when(F.col('precipitation_mm') >= 1.0, 'rain')
                .when(F.col('wind_speed_10m_kmh') >= 39, 'strong_wind')
                .when(F.col('temperature_2m_c') <= 0, 'frost').otherwise('normal'))
    usable = (~F.coalesce(F.col('is_cancelled'), F.lit(False))
              & F.col('delay_seconds').isNotNull() & ~F.isnan('delay_seconds'))
    prepared = (identified.where(identity_ok)
        .withColumn('status_group', F.coalesce('time_status', F.lit('NONE')))
        .withColumn('delay_meaning', meaning.otherwise('unknown'))
        .withColumn('route_namespace', F.when(F.col('source_type') == 'gtfs_rt', 'gtfs_route').otherwise('istdaten_line'))
        .withColumn('local_hour', F.hour(local))
        .withColumn('day_class', F.when(F.dayofweek(local).isin(1, 7), 'weekend').otherwise('weekday'))
        .withColumn('week_start', F.to_date(F.date_trunc('week', F.to_timestamp('service_date'))))
        .withColumn('weather_category', category)
        .withColumn('weather_scope_value', F.when(category == 'no_weather', 'unknown')
                    .when(category == 'normal', 'normal').otherwise('adverse'))
        .withColumn('usable', usable))

    # Determine source/version availability independently from a particular
    # route/status/hour's observed dates. Seven observed service dates are a
    # conservative eligibility screen. They do not prove timetable operation.
    version_week = ['source_type', 'reference_feed_version', 'week_start']
    eligibility = (prepared.groupBy(*version_week)
        .agg(F.countDistinct('service_date').alias('source_version_dates'))
        .withColumn('eligible_week', F.col('source_version_dates') == 7))
    log('checking_version_week_coverage')
    eligible_rows = memo('source_version_week_coverage', lambda: [r.asDict() for r in eligibility.collect()])
    # Reconstruct the small eligibility table from its completion record. This
    # avoids another full event scan on resumed persistence stages.
    from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType
    schema = StructType([StructField('source_type', StringType()),
        StructField('reference_feed_version', StringType()), StructField('week_start', StringType()),
        StructField('source_version_dates', LongType()), StructField('eligible_week', BooleanType())])
    eligibility = raw.sparkSession.createDataFrame([
        (r['source_type'], str(r['reference_feed_version']), str(r['week_start']),
         r['source_version_dates'], r['eligible_week']) for r in eligible_rows], schema)
    eligibility = eligibility.withColumn('week_start', F.to_date('week_start'))
    eligible_lists = eligibility.where('eligible_week').groupBy(
        'source_type', 'reference_feed_version').agg(
        F.sort_array(F.collect_set('week_start')).alias('eligible_week_starts'),
        F.count('*').alias('eligible_weeks'))

    log('version_week_coverage_complete')
    # Each event contributes to an overall row AND exactly one weather class.
    # These are alternative views, not additive datasets.
    expanded = prepared.withColumn('weather_scope', F.explode(
        F.array(F.lit('all'), F.col('weather_scope_value'))))
    group = ['source_type', 'status_group', 'delay_meaning', 'event_type',
             'stop_id', 'reference_feed_version', 'route_namespace', 'route_key',
             'local_hour', 'day_class']
    scope_keys = group + ['weather_scope']

    def aggregate(frame, keys):
        # Null conditional delay excludes cancelled/missing-delay observations
        # from percentiles without dropping their diagnostic event counts.
        delay = F.when(F.col('usable'), F.col('delay_seconds'))
        severe = F.col('usable') & (F.col('delay_seconds') >= SEVERE_DELAY_SECONDS)
        return frame.groupBy(*keys).agg(
            F.count('*').alias('events_total'),
            F.sum(F.col('usable').cast('long')).alias('observation_count'),
            F.sum(severe.cast('long')).alias('severe_observation_count'),
            F.sum(F.coalesce(F.col('is_cancelled'), F.lit(False)).cast('long')).alias('cancelled_count'),
            F.sum((F.col('delay_seconds').isNull() | F.isnan('delay_seconds')).cast('long')).alias('missing_delay_count'),
            F.percentile_approx(delay, 0.5, 10000).alias('median_delay_s'),
            F.percentile_approx(delay, 0.9, 10000).alias('p90_delay_s'),
            F.countDistinct('service_date').alias('observed_dates_count'),
            F.countDistinct(F.when(F.col('usable'), F.col('service_date'))).alias('usable_dates_count'),
            F.sort_array(F.collect_set('service_date')).alias('observed_service_dates'),
            F.min('service_date').alias('date_range_start'),
            F.max('service_date').alias('date_range_end'),
            F.sort_array(F.collect_set('data_product')).alias('weather_products'),
            F.sort_array(F.collect_set('model')).alias('weather_models'),
        ).withColumn('severe_delay_rate', F.col('severe_observation_count') /
                     F.when(F.col('observation_count') > 0, F.col('observation_count')))

    weekly = (aggregate(expanded, scope_keys + ['week_start'])
        .join(eligibility, version_week, 'left')
        .withColumn('valid_period', F.col('eligible_week') & (F.col('observation_count') >= MIN_OBSERVATIONS))
        .withColumn('period_above_threshold', F.col('valid_period') & (F.col('severe_delay_rate') >= SEVERE_WEEK_RATE))
        )
    if materialize is not None:
        # Full-period mode checkpoints the weekly evidence in its final S3
        # output. Later steps read Parquet instead of retaining a large local
        # cache or rebuilding weekly aggregates for every action.
        weekly = materialize('network_persistence_weekly',
            weekly.withColumn('rule_version', F.lit(PERSISTENCE_RULE_VERSION)),
            'RQ4: Weekly evidence for persistence; retained in S3')
    else:
        weekly = weekly.persist(StorageLevel.MEMORY_AND_DISK)

    recurrence = weekly.groupBy(*scope_keys).agg(
        F.count('*').alias('observed_weeks'),
        F.sum(F.col('valid_period').cast('long')).alias('valid_weeks'),
        F.sum(F.col('period_above_threshold').cast('long')).alias('weeks_above_threshold'),
        F.sort_array(F.collect_set(F.when(F.col('valid_period'), F.col('week_start')))).alias('valid_week_starts'),
        F.sum((~F.col('eligible_week')).cast('long')).alias('incomplete_version_weeks_observed'),
    ).join(eligible_lists, ['source_type', 'reference_feed_version'], 'left')
    recurrence = (recurrence.fillna({'eligible_weeks': 0})
        .withColumn('valid_week_share', F.col('valid_weeks') /
                    F.when(F.col('eligible_weeks') > 0, F.col('eligible_weeks')))
        .withColumn('severe_week_share', F.col('weeks_above_threshold') /
                    F.when(F.col('valid_weeks') > 0, F.col('valid_weeks')))
        .withColumn('sufficient_coverage', (F.col('valid_weeks') >= MIN_WEEKS)
                    & (F.coalesce(F.col('valid_week_share'), F.lit(0)) >= MIN_VALID_SHARE))
        .withColumn('persistent_hotspot', F.when(F.col('sufficient_coverage'),
                    F.col('severe_week_share') >= MIN_SEVERE_SHARE).otherwise(F.lit(None).cast('boolean'))))

    # Recompute pooled percentiles from event delays. Never average weekly
    # medians or p90s: that would not give the period-wide median or p90.
    summary = aggregate(expanded, scope_keys).join(recurrence, scope_keys, 'inner')
    from pyspark.sql import Window
    comparison_window = Window.partitionBy(*group)
    for scope in ('normal', 'adverse', 'unknown'):
        summary = summary.withColumn(scope + '_observation_count', F.coalesce(
            F.max(F.when(F.col('weather_scope') == scope, F.col('observation_count')))
             .over(comparison_window), F.lit(0)))
    normal_enough = F.max(F.when(F.col('weather_scope') == 'normal', F.col('sufficient_coverage').cast('int'))).over(comparison_window)
    adverse_enough = F.max(F.when(F.col('weather_scope') == 'adverse', F.col('sufficient_coverage').cast('int'))).over(comparison_window)
    summary = (summary.withColumn('sparse_weather_comparison',
                 ~((F.coalesce(normal_enough, F.lit(0)) == 1) & (F.coalesce(adverse_enough, F.lit(0)) == 1)))
               .withColumn('rule_version', F.lit(RULE_VERSION)))
    if materialize is not None:
        summary = materialize('network_persistence', summary,
                              'RQ4: Weekly recurring stop/native-route/local-hour hotspots')
    else:
        summary = summary.persist(StorageLevel.MEMORY_AND_DISK)
    # Combine result counts, key uniqueness and consistency validation in one
    # aggregation instead of launching three separate scans of the summary.
    invalid = ((F.col('valid_weeks') > F.col('eligible_weeks'))
               | (F.col('weeks_above_threshold') > F.col('valid_weeks'))
               | (F.col('severe_observation_count') > F.col('observation_count'))
               | (F.col('severe_delay_rate') < 0) | (F.col('severe_delay_rate') > 1)
               | ((~F.col('sufficient_coverage')) & F.col('persistent_hotspot').isNotNull()))
    log('calculating_and_validating_summary')
    checks = memo('persistence_summary_checks', lambda: [r.asDict() for r in summary.groupBy('source_type', 'status_group', 'event_type', 'weather_scope').agg(
        F.count('*').alias('groups'),
        F.countDistinct(F.struct(*[F.col(k) for k in scope_keys])).alias('distinct_summary_keys'),
        F.sum(F.coalesce(invalid, F.lit(False)).cast('long')).alias('invalid_rows'),
        F.sum(F.col('sufficient_coverage').cast('long')).alias('groups_with_sufficient_coverage'),
        F.sum(F.coalesce(F.col('persistent_hotspot'), F.lit(False)).cast('long')).alias('persistent_groups'),
        F.sum(F.col('persistent_hotspot').isNull().cast('long')).alias('unclassified_sparse_groups'),
        F.sum(F.col('sparse_weather_comparison').cast('long')).alias('sparse_weather_comparisons'),
    ).collect()])
    if any(r['groups'] != r['distinct_summary_keys'] for r in checks):
        raise ValueError('Duplicate persistence summary key')
    if any(r['invalid_rows'] for r in checks):
        raise ValueError('Inconsistent counts, rates or sparse classification')
    log('summary_validation_complete')

    return summary, weekly, {"identity_diagnostics": diagnostics,
                             "source_version_week_coverage": eligible_rows,
                             "groups_by_source_status_event_weather": checks}

DEFINITIONS["temperature_comparison"] = {'bands': {'cold': '< 0',
           'hot': '>= 25',
           'normal': '>= 0 and < 25',
           'unknown': 'missing joined weather, null or NaN temperature'},
 'concurrent_conditions': 'Report all events and strata none/rain/snow/strong_wind '
                          'combinations/unknown; compare temperature bands only within the same '
                          'stratum and elevation group.',
 'minimum': '30 usable events on each compared side, plus observed date coverage; descriptive '
            'association, not a causal weather effect',
 'rationale': 'Freezing and summer-day boundaries provide interpretable physical/climatological '
              'cutoffs; hourly adaptation is a project rule, not an official daily indicator or '
              'heat alert.',
 'reference': 'https://www.meteoswiss.admin.ch/dam/jcr%3A50da2b8f-3a0b-4082-a3b9-a26cd9525670/CH2025_Uebersicht_Klimaindikatoren_en.pdf',
 'reference_group': 'normal-temperature events in the same source, status, event type, elevation '
                    'group and concurrent-weather stratum',
 'units': 'degrees Celsius; event-hour temperature_2m_c'}
DEFINITIONS["summary_rule_version"] = SUMMARY_RULE_VERSION
DEFINITIONS["persistence"] = {
    "rule_version": PERSISTENCE_RULE_VERSION,
    "group": "source/status/meaning/event type/versioned stop/native route or line/local hour/weekday-weekend",
    "period": "Monday-Sunday service week; hour/day class from Europe/Zurich scheduled time",
    "minimum_observations_per_week": 10, "minimum_valid_weeks": 5,
    "severe_event_seconds": 180, "severe_week_rate": 0.20,
    "minimum_valid_week_share": 0.50, "minimum_severe_week_share": 0.50,
    "missing_context": "unknown weather separate; unidentified stop/route/version excluded with counts",
    "version_policy": "never merge GTFS routes across versions without a validated crosswalk",
    "coverage_limitation": "complete observed source-version weeks are an availability screen, not scheduled route operation",
    "rationale": "weekly 10-event screen selected from daily/weekly count diagnostics; five weeks and majority recurrence distinguish repeat problems from isolated disruption; not a significance test",
}
DEFINITIONS["output_compatibility"] = {
    "legacy_four_tables": "original columns retained; network_hotspots remains descriptive, not persistence",
    "new_tables": "temperature_comparisons and network_persistence need new PostgreSQL table definitions",
    "weather_scope": "all overlaps normal/adverse/unknown: select a scope, never sum them",
}



class SnapshotCheckpoints:
    """Small S3 completion records scoped to immutable inputs and exact code.

    An output is reusable only AFTER its write and validation finish. Each new
    attempt uses a unique folder, so an interrupted write is never overwritten
    or mistaken for a finished stage. Keep job maximum concurrency at one.
    """
    def __init__(self, s3, bucket, root, fingerprint):
        self.s3, self.bucket, self.root, self.fingerprint = s3, bucket, root, fingerprint

    def read(self, name):
        from botocore.exceptions import ClientError
        try:
            response = self.s3.get_object(Bucket=self.bucket, Key=self.root + name + '.json')
        except ClientError as error:
            if error.response['Error']['Code'] in ('NoSuchKey', '404', 'NotFound'):
                return None
            raise
        value = json.loads(response['Body'].read())
        if value.get('fingerprint') != self.fingerprint or value.get('status') != 'validated':
            raise ValueError('Checkpoint identity/status mismatch: ' + name)
        return value['value']

    def save(self, name, value):
        self.s3.put_object(Bucket=self.bucket, Key=self.root + name + '.json',
            ContentType='application/json', Body=json.dumps({
                'fingerprint': self.fingerprint, 'status': 'validated', 'value': value,
            }, sort_keys=True, default=str).encode())

    def memo(self, name, calculate):
        value = self.read(name)
        if value is not None:
            log('reusing_' + name)
            return value
        value = calculate()
        self.save(name, value)
        return value

    def inventory(self, uri):
        # Compare ETags and sizes on resume; listing Parquet is much cheaper
        # than recalculating all metrics. Inputs/outputs must remain immutable.
        prefix = f's3://{self.bucket}/'
        if not uri.startswith(prefix):
            raise ValueError('Checkpoint output is outside configured bucket')
        rows = []
        for page in self.s3.get_paginator('list_objects_v2').paginate(
                Bucket=self.bucket, Prefix=uri[len(prefix):]):
            for item in page.get('Contents', []):
                if item['Key'].endswith('.parquet'):
                    rows.append([item['Key'], item['Size'], item['ETag']])
        if not rows:
            raise ValueError('Validated output Parquet files are missing')
        return sorted(rows)

    def output(self, name):
        value = self.read('output_' + name)
        if value is not None and self.inventory(value['metadata']['path']) != value['inventory']:
            raise ValueError('Checkpoint output changed: ' + name)
        return value


def main():
    """Resolve one immutable input snapshot; publish only to an isolated run."""
    import boto3
    from uuid import uuid4
    from datetime import timedelta
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark import StorageLevel
    from pyspark.context import SparkContext
    from pyspark.sql import functions as F

    names = ["JOB_NAME", "DATA_BUCKET"] + [n for n in
        ("MANIFEST_KEY", "START_DATE", "END_DATE", "FULL_PERIOD") if "--" + n in sys.argv]
    args = getResolvedOptions(sys.argv, names)
    bucket = args["DATA_BUCKET"]
    full = args.get("FULL_PERIOD", "false").lower()
    if full not in ("true", "false"):
        raise ValueError("FULL_PERIOD must be true or false")
    if full == "true" and ("START_DATE" in args or "END_DATE" in args):
        raise ValueError("Choose FULL_PERIOD or a bounded integration pilot")
    s3 = boto3.client("s3")
    manifest_key = args.get("MANIFEST_KEY")
    if manifest_key is None:
        pointer = json.loads(s3.get_object(Bucket=bucket,
            Key="quality/stop_event_analysis_audit/latest_approved.json")["Body"].read())
        uri = pointer["input_manifest"]
        prefix = f"s3://{bucket}/"
        if pointer.get("status") != "passed" or not uri.startswith(prefix):
            raise ValueError("Invalid approved manifest pointer")
        manifest_key = uri[len(prefix):]
    manifest = json.loads(s3.get_object(Bucket=bucket, Key=manifest_key)["Body"].read())
    if manifest.get("status") != "passed" or manifest.get("rule_version") != "gold-events-v2":
        raise ValueError("Unsupported or unapproved input manifest")
    entries = manifest["inputs"]
    if not entries or len(entries) != len({r["service_date"] for r in entries}):
        raise ValueError("Manifest must contain exactly one output per included date")
    if full != "true":
        start = args.get("START_DATE", "2026-01-05")
        end = args.get("END_DATE", "2026-02-08")
        lower, upper = [datetime.strptime(x, "%Y-%m-%d").date() for x in (start, end)]
        if lower.weekday() != 0 or upper.weekday() != 6 or not 0 <= (upper-lower).days <= 41:
            raise ValueError("Integration pilot requires at most six complete Monday-Sunday weeks")
        expected = {(lower+timedelta(days=n)).isoformat() for n in range((upper-lower).days+1)}
        entries = [r for r in entries if r["service_date"] in expected]
        if {r["service_date"] for r in entries} != expected:
            raise ValueError("Pilot date range has missing approved dates")
    import hashlib
    from pathlib import Path
    plan = {'manifest_key': manifest_key, 'manifest': manifest, 'selected_inputs': entries,
            'full_period': full == 'true', 'rule_version': SUMMARY_RULE_VERSION,
            'script_sha256': hashlib.sha256(Path(__file__).read_bytes()).hexdigest()}
    fingerprint = hashlib.sha256(json.dumps(plan, sort_keys=True, default=str).encode()).hexdigest()
    run_id = 'snapshot-' + fingerprint[:24]
    root = f'gold/analysis_integration/run_id={run_id}/'
    checkpoints = SnapshotCheckpoints(s3, bucket,
        f'quality/gold_analysis_integration/run_id={run_id}/checkpoints/', fingerprint)
    created = checkpoints.memo('created_at', lambda: datetime.now(timezone.utc).isoformat())
    log('snapshot_' + run_id)
    # Full mode retains manifest exclusions; incomplete weeks fail coverage in
    # persistence. It does not fabricate missing dates or join multiple attempts.
    spark = GlueContext(SparkContext.getOrCreate()).spark_session
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.parquet.compression.codec", "snappy")
    raw = spark.read.option("mergeSchema", "true").parquet(*[r["output"] for r in entries])
    if "route_id" not in raw.columns:
        raw = raw.withColumn("route_id", F.lit(None).cast("string"))
    missing = set(PERSISTENCE_COLUMNS + list(COLUMNS.values())) - set(raw.columns)
    if missing:
        raise ValueError(f"Gold lacks required fields: {sorted(missing)}")
    # Retain only used fields and spill to disk. No event-level output is copied
    # or loaded to PostgreSQL by this job.
    used = sorted(set(PERSISTENCE_COLUMNS + list(COLUMNS.values()) + ["line_id"]))
    raw = raw.select(*used)
    if full != 'true':
        raw = raw.persist(StorageLevel.DISK_ONLY)
    # In full mode, leave raw as a Parquet-backed plan. Its compressed S3 size
    # does not bound Spark cache size. Prefer rereading selected columns over
    # retaining a full year alongside shuffle spills and persistence outputs.
    def check_input_keys():
        log('checking_event_keys')
        if raw.groupBy('source_type', 'event_key').count().where('count > 1').take(1):
            raise ValueError('Duplicate approved event keys')
        return {'duplicate_input_event_keys': 0}
    checkpoints.memo('input_key_check', check_input_keys)
    report = {"status": "success", "summary_rule_version": SUMMARY_RULE_VERSION,
              "created_at_utc": created, "input_manifest": f"s3://{bucket}/{manifest_key}",
              "selected_dates": [r["service_date"] for r in entries],
              "input_events": [r["output"] for r in entries],
              "full_period": full == "true", "definitions": DEFINITIONS,
              "implementation_version": "resumable-s3-stages-v1",
              "snapshot_fingerprint": fingerprint,
              "storage_strategy": "S3 persistence checkpoints; no raw/legacy cache" if full == "true" else "bounded pilot caches",
              "outputs": {}, "events_by_source": {}}

    def load_completed(name):
        value = checkpoints.output(name)
        if value is None:
            return None
        report['outputs'][name] = value['metadata']
        log('reusing_output_' + name)
        return spark.read.parquet(value['metadata']['path'])

    def write(name, frame, question):
        completed = load_completed(name)
        if completed is not None:
            return completed
        # Do not force millions of persistence groups through one Spark task.
        # Distinct run paths prevent partial failure from corrupting prior tables.
        log("writing_" + name)
        table = (frame.withColumn("research_question", F.lit(question))
                 .withColumn("created_at_utc", F.lit(created)))
        path = f"s3://{bucket}/{root}{name}/attempt={uuid4().hex}/"
        table.write.mode("errorifexists").parquet(path)
        # Validate the persisted artifact, not merely the DataFrame plan. A
        # failed check leaves an unapproved immutable attempt, never a pointer.
        saved = spark.read.parquet(path)
        persistence_key = SOURCE + ["stop_id", "reference_feed_version", "route_namespace",
                                     "route_key", "local_hour", "day_class", "weather_scope"]
        keys = {
            "weather_impact": SOURCE + ["grouping", "weather_group"],
            "stop_differences": SOURCE + ["station_id", "canton", "elevation_group"],
            "elevation_patterns": SOURCE + ["elevation_group", "weather_category"],
            "network_hotspots": SOURCE + ["dimension", "dimension_value"],
            "temperature_comparisons": SOURCE + ["elevation_group", "comparison_scope",
                                                 "concurrent_weather", "temperature_band"],
            "network_persistence": persistence_key,
            "network_persistence_weekly": persistence_key + ["week_start"],
        }[name]
        invalid = F.lit(False)
        for column in saved.columns:
            if column.endswith("severe_delay_rate"):
                invalid = invalid | (F.col(column) < 0) | (F.col(column) > 1)
            if column.endswith("observation_count"):
                invalid = invalid | (F.col(column) < 0)
        stats = saved.agg(
            F.count('*').alias('rows'),
            F.countDistinct(F.struct(*[F.col(k) for k in keys])).alias('distinct_keys'),
            F.sum(F.coalesce(invalid, F.lit(False)).cast('long')).alias('invalid_rows'),
        ).first().asDict()
        if stats['rows'] != stats['distinct_keys'] or (stats['invalid_rows'] or 0):
            raise ValueError(f'Output validation failed for {name}: {stats}')
        report["outputs"][name] = {"path": path, "research_question": question,
                                   "rows": stats['rows'], "duplicate_keys": 0,
                                   "invalid_metric_rows": 0, "group_key": keys}
        checkpoints.save('output_' + name, {'metadata': report['outputs'][name],
            'inventory': checkpoints.inventory(path)})
        return saved

    # Retain the old four output schemas for existing SQL consumers. Their
    # names and definitions are explicit: descriptive rankings aren't recurrence.
    legacy = prepare(raw)
    if full != 'true':
        legacy = legacy.persist(StorageLevel.MEMORY_AND_DISK)
    def source_counts():
        result = {}
        for row in legacy.groupBy('source_type', 'status_group', 'event_type').agg(
            F.count('*').alias('events'), F.sum((~F.col('excluded_from_metrics')).cast('long')).alias('usable'),
            F.min('service_date').alias('start'), F.max('service_date').alias('end')).collect():
            result[f"{row['source_type']}/{row['status_group']}/{row['event_type']}"] = {
                'events': row['events'], 'usable_for_delay_metrics': row['usable'],
                'date_range': [str(row['start']), str(row['end'])]}
        return result
    report['events_by_source'] = checkpoints.memo('source_counts', source_counts)
    for name, (question, build) in OUTPUTS.items():
        if name == "network_hotspots":
            question = "Descriptive stop/line/hour/weekday delay rankings; persistence is in network_persistence"
        elif name == "elevation_patterns":
            question = "Legacy elevation/weather categories; hot/cold contrasts are in temperature_comparisons"
        write(name, build(legacy), question)
    legacy.unpersist()
    log("building_temperature_comparisons")
    temperatures = prepare_temperature(raw)
    write("temperature_comparisons", temperature_comparisons(temperatures),
          "RQ3: Hot/cold minus normal temperature within elevation and concurrent-weather groups")
    log("building_weekly_persistence")
    summary, weekly, checks = build_persistence(raw, materialize=write, memo=checkpoints.memo)
    report["persistence_validation"] = checks
    summary.unpersist()
    weekly.unpersist()
    raw.unpersist()
    # No stable pointer is published until every output and the report exist.
    report_key = f"quality/gold_analysis_integration/run_id={run_id}/report.json"
    s3.put_object(Bucket=bucket, Key=root+"_definitions.json", ContentType="application/json",
                  Body=json.dumps(DEFINITIONS, indent=2).encode())
    s3.put_object(Bucket=bucket, Key=report_key, ContentType="application/json",
                  Body=json.dumps(report, indent=2, default=str).encode())
    s3.put_object(Bucket=bucket, Key="quality/gold_analysis_integration/latest_successful.json",
                  ContentType="application/json", Body=json.dumps({"status": "success",
                    "report": f"s3://{bucket}/{report_key}", "outputs": report["outputs"]}).encode())
    print(json.dumps({"status": "success", "report": f"s3://{bucket}/{report_key}"}), flush=True)


if __name__ == "__main__":
    main()

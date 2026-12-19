"""One-run RQ1/RQ3 summaries for the approved December 5 Gold snapshot."""
from datetime import date, timedelta
import json
import re
import sys

import boto3

HISTORICAL_START = date(2025, 11, 9)
HISTORICAL_END = date(2026, 11, 8)
HISTORICAL_OMISSION = date(2026, 10, 19)
RT_START = date(2026, 11, 9)
CUTOFF = date(2026, 12, 5)
MIN_OBSERVATIONS = 30
SOURCE = ("source_type", "status_group", "delay_meaning", "event_type")
CANTONS = ("LU", "SZ", "ZG", "ZH")
PERIOD_KEYS = ("period_grain", "period_start", "hour_of_day_local")
METRICS = """
    COUNT(*) AS events_total,
    COUNT(usable_delay) AS observation_count,
    SUM(CASE WHEN cancelled THEN 1L ELSE 0L END) AS cancelled_count,
    SUM(CASE WHEN missing_delay THEN 1L ELSE 0L END) AS missing_delay_count,
    SUM(CASE WHEN usable_delay >= 180 THEN 1L ELSE 0L END) AS severe_delay_count,
    AVG(CASE WHEN usable_delay IS NOT NULL THEN CAST(usable_delay >= 180 AS DOUBLE) END) AS severe_delay_rate,
    PERCENTILE_APPROX(usable_delay, ARRAY(0.5D, 0.9D), 10000) AS percentiles,
    AVG(usable_delay) AS mean_delay_s,
    MIN(service_date) AS date_range_start,
    MAX(service_date) AS date_range_end
"""


def dates_between(first, last):
    return {first + timedelta(days=offset) for offset in range((last - first).days + 1)}


def manifest_inputs(s3, bucket, key):
    if not re.fullmatch(r"quality/stop_event_analysis_audit/run_id=[0-9a-f]{32}/input_manifest\.json", key):
        raise ValueError("Supply an immutable audit manifest key")
    with s3.get_object(Bucket=bucket, Key=key)["Body"] as stream:
        manifest = json.load(stream)
    if manifest["status"] != "passed" or manifest["requested_cutoff"] != str(CUTOFF) or manifest["deferred_dates"]:
        raise ValueError("Expected a passed manifest through 5 December without deferred dates")
    hist = dates_between(HISTORICAL_START, HISTORICAL_END) - {HISTORICAL_OMISSION}
    rt = dates_between(RT_START, CUTOFF)
    by_date = {date.fromisoformat(row["service_date"]): row for row in manifest["inputs"]}
    if len(by_date) != len(manifest["inputs"]) or set(by_date) != hist | rt:
        raise ValueError("Unexpected dates in approval manifest")
    counts = {"istdaten": 0, "gtfs_rt": 0}
    paths = []
    for day, entry in sorted(by_date.items()):
        source = "istdaten" if day in hist else "gtfs_rt"
        count = entry["by_source"][source]["gold_events"]
        prefix = f"s3://{bucket}/gold/stop_event_analysis/service_date={day}/"
        path = entry["output"]
        if count <= 0 or not path.startswith(prefix) or not path.endswith("/events/"):
            raise ValueError(f"Missing required rows or unexpected path for {day}")
        paths.append(path)
        counts[source] += count
    return paths, counts


def prepare(raw):
    from pyspark.sql import functions as f

    is_hist = (f.col("source_type") == "istdaten") & f.col("service_date").between(HISTORICAL_START, HISTORICAL_END)
    is_rt = (f.col("source_type") == "gtfs_rt") & f.col("service_date").between(RT_START, CUTOFF)
    frame = raw.where(is_hist | is_rt)
    snow = f.col("snowfall_cm") >= 0.1
    rain = f.col("precipitation_mm") >= 1
    wind = f.col("wind_speed_10m_kmh") >= 39
    frost = f.col("temperature_2m_c") <= 0
    mapped = ~f.coalesce(f.col("missing_weather"), f.lit(True))
    weather_known = mapped & (f.col("temperature_2m_c").isNotNull() | f.col("precipitation_mm").isNotNull())
    category = (f.when(~weather_known, "no_weather").when(snow, "snow").when(rain, "rain")
                .when(wind, "strong_wind").when(frost, "frost").otherwise("normal"))
    weather_group = f.when(category.isin("normal", "no_weather"), category).otherwise("adverse")
    temp = f.col("temperature_2m_c")
    temperature = (f.when(~mapped | temp.isNull() | f.isnan(temp), "unknown")
                   .when(temp < 0, "cold").when(temp >= 25, "hot").otherwise("normal"))
    concurrent_known = mapped
    for name in ("precipitation_mm", "snowfall_cm", "wind_speed_10m_kmh"):
        concurrent_known = concurrent_known & f.col(name).isNotNull() & ~f.isnan(name)
    hazards = f.concat_ws("+", f.when(rain, "rain"), f.when(snow, "snow"), f.when(wind, "strong_wind"))
    concurrent = f.when(~concurrent_known, "unknown").when(f.length(hazards) == 0, "none").otherwise(hazards)
    elevation = f.col("elevation_m")
    elevation_group = (f.when(elevation.isNull() | f.isnan(elevation), "unknown")
                       .when(elevation < 500, "low").when(elevation < 1000, "medium").otherwise("high"))
    meaning = (f.when(f.col("source_type") == "gtfs_rt", "published_prediction")
               .when(f.col("time_status") == "REAL", "measured")
               .when(f.col("time_status") == "GESCHAETZT", "estimated")
               .when(f.col("time_status") == "PROGNOSE", "forecast_in_source").otherwise("unknown"))
    cancelled = f.coalesce(f.col("is_cancelled"), f.lit(False))
    delay = f.col("delay_seconds").cast("double")
    missing = delay.isNull() | f.isnan(delay)
    canton = f.when(f.col("study_canton_code").isin(*CANTONS), f.col("study_canton_code")).otherwise("unknown")
    return frame.select(
        "source_type", "event_type", "service_date",
        f.coalesce(f.col("time_status"), f.lit("NONE")).alias("status_group"),
        meaning.alias("delay_meaning"),
        f.when(~cancelled & ~missing, delay).alias("usable_delay"),
        cancelled.alias("cancelled"), missing.alias("missing_delay"),
        category.alias("weather_category"), weather_group.alias("weather_group"),
        temperature.alias("temperature_band"), concurrent.alias("concurrent_weather"),
        elevation_group.alias("elevation_group"), canton.alias("study_canton"),
        f.trunc("service_date", "week").alias("week_start"),
        f.trunc("service_date", "month").alias("month_start"),
        f.add_months(f.trunc(f.add_months(f.col("service_date"), 1), "quarter"), -1).alias("season_start"),
        f.hour(f.from_utc_timestamp("scheduled_time_utc", "Europe/Zurich")).alias("hour_of_day_local"),
    )


def with_percentiles(frame):
    from pyspark.sql import functions as f

    return (frame.withColumn("median_delay_s", f.col("percentiles")[0])
            .withColumn("p90_delay_s", f.col("percentiles")[1]).drop("percentiles")
            .withColumn("meets_minimum_observations", f.col("observation_count") >= MIN_OBSERVATIONS))


def rq1(spark):
    from pyspark.sql import Window, functions as f

    periods = ("service_date", "week_start", "month_start", "hour_of_day_local")
    groups = ", ".join(f"({weather}{', ' + period if period else ''})"
                       for weather in ("weather_category", "weather_group") for period in ("", *periods))
    measures = spark.sql(f"""
      SELECT {", ".join(SOURCE)},
        CASE WHEN GROUPING(service_date) = 0 THEN 'day'
             WHEN GROUPING(week_start) = 0 THEN 'week'
             WHEN GROUPING(month_start) = 0 THEN 'month'
             WHEN GROUPING(hour_of_day_local) = 0 THEN 'hour_of_day' ELSE 'overall' END period_grain,
        COALESCE(service_date, week_start, month_start) period_start,
        hour_of_day_local,
        CASE WHEN GROUPING(weather_category) = 0 THEN 'weather_category' ELSE 'adverse_vs_normal' END grouping,
        COALESCE(weather_category, weather_group) weather_group,
        {METRICS}
      FROM dashboard_events
      GROUP BY {", ".join(SOURCE)}, GROUPING SETS ({groups})
    """)
    window = Window.partitionBy(*SOURCE, *PERIOD_KEYS, "grouping")
    normal = f.max(f.when(f.col("weather_group") == "normal", f.col("observation_count"))).over(window)
    adverse = f.max(f.when(f.col("weather_group") == "adverse", f.col("observation_count"))).over(window)
    return with_percentiles(measures).withColumn(
        "comparison_meets_minimum_observations",
        f.when((f.col("grouping") == "adverse_vs_normal") & f.col("weather_group").isin("normal", "adverse"),
               (f.coalesce(normal, f.lit(0)) >= MIN_OBSERVATIONS) &
               (f.coalesce(adverse, f.lit(0)) >= MIN_OBSERVATIONS)),
    )


def rq3(spark):
    from pyspark.sql import Window, functions as f

    groups = ", ".join("(" + ", ".join(field for field in (period, canton, concurrent) if field) + ")"
                       for period in ("month_start", "season_start")
                       for canton in ("", "study_canton")
                       for concurrent in ("", "concurrent_weather"))
    measures = spark.sql(f"""
      SELECT {", ".join(SOURCE)},
        CASE WHEN GROUPING(month_start) = 0 THEN 'month' ELSE 'season' END period_grain,
        COALESCE(month_start, season_start) period_start,
        COALESCE(study_canton, 'all') canton,
        CASE WHEN GROUPING(concurrent_weather) = 0 THEN 'concurrent_weather_stratum' ELSE 'all_conditions' END comparison_scope,
        COALESCE(concurrent_weather, 'all') concurrent_weather,
        elevation_group, temperature_band,
        SIZE(COLLECT_SET(service_date)) observed_dates,
        SIZE(COLLECT_SET(CASE WHEN usable_delay IS NOT NULL THEN service_date END)) usable_dates,
        {METRICS}
      FROM dashboard_events
      WHERE source_type = 'istdaten' AND status_group = 'REAL'
      GROUP BY {", ".join(SOURCE)}, elevation_group, temperature_band, GROUPING SETS ({groups})
    """)
    frame = with_percentiles(measures)
    window = Window.partitionBy(*SOURCE, "period_grain", "period_start", "canton", "comparison_scope",
                                "concurrent_weather", "elevation_group")
    baseline_fields = ("observation_count", "median_delay_s", "p90_delay_s", "severe_delay_rate")
    frame = frame.select("*", *[
        f.max(f.when(f.col("temperature_band") == "normal", f.col(field))).over(window).alias("normal_" + field)
        for field in baseline_fields
    ])
    enough = ((f.col("observation_count") >= MIN_OBSERVATIONS) &
              (f.coalesce(f.col("normal_observation_count"), f.lit(0)) >= MIN_OBSERVATIONS) &
              f.col("temperature_band").isin("hot", "cold"))
    return (frame.withColumn("comparison_meets_minimum_observations", enough)
            .withColumn("sparse_comparison", ~enough)
            .withColumn("median_delay_difference_s", f.col("median_delay_s") - f.col("normal_median_delay_s"))
            .withColumn("p90_delay_difference_s", f.col("p90_delay_s") - f.col("normal_p90_delay_s"))
            .withColumn("severe_rate_difference", f.col("severe_delay_rate") - f.col("normal_severe_delay_rate")))


def validate(frame, keys, label):
    from pyspark.sql import functions as f

    bad = ((f.col("observation_count") > f.col("events_total")) |
           (f.col("severe_delay_count") > f.col("observation_count")) |
           (f.col("severe_delay_rate") < 0) | (f.col("severe_delay_rate") > 1) |
           (f.col("p90_delay_s") < f.col("median_delay_s")))
    row = frame.agg(
        f.count("*").alias("rows"),
        f.countDistinct(f.struct(*keys)).alias("keys"),
        f.sum(f.when(bad, 1).otherwise(0)).alias("invalid_rows"),
    ).first().asDict()
    if not row["rows"] or row["rows"] != row["keys"] or row["invalid_rows"]:
        raise ValueError(f"{label} quality check failed: {row}")
    return row


def run(spark, bucket, manifest, run_name):
    from pyspark import StorageLevel
    from pyspark.sql import functions as f

    if not re.fullmatch(r"rq13-20261205-[0-9a-f]{8}", run_name):
        raise ValueError("Invalid isolated run name")
    s3 = boto3.client("s3")
    paths, counts = manifest_inputs(s3, bucket, manifest)
    root = f"gold/analysis_integration/run_id={run_name}/"
    output = f"s3://{bucket}/{root}"
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    spark.conf.set("spark.sql.shuffle.partitions", "64")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    events = prepare(spark.read.option("mergeSchema", "true").parquet(*paths)).persist(StorageLevel.DISK_ONLY)
    try:
        events.createOrReplaceTempView("dashboard_events")
        print("Writing RQ1 time summaries", flush=True)
        rq1(spark).coalesce(2).write.mode("errorifexists").parquet(output + "weather_impact_time")
        print("Writing RQ3 time and canton summaries", flush=True)
        rq3(spark).coalesce(2).write.mode("errorifexists").parquet(output + "temperature_comparisons_time_canton")
    finally:
        events.unpersist()

    one = spark.read.parquet(output + "weather_impact_time")
    three = spark.read.parquet(output + "temperature_comparisons_time_canton")
    q1_keys = [*SOURCE, *PERIOD_KEYS, "grouping", "weather_group"]
    q3_keys = [*SOURCE, "period_grain", "period_start", "canton", "comparison_scope",
               "concurrent_weather", "elevation_group", "temperature_band"]
    check1 = validate(one, q1_keys, "RQ1")
    check3 = validate(three, q3_keys, "RQ3")
    one_group_totals = one.groupBy("source_type", "period_grain", "grouping").agg(f.sum("events_total").alias("total")).collect()
    if len(one_group_totals) != 20 or any(row["total"] != counts[row["source_type"]] for row in one_group_totals):
        raise ValueError("RQ1 totals do not reconcile to the manifest for each grain and weather grouping")
    three_group_totals = (three.withColumn("geo", f.when(f.col("canton") == "all", "overall").otherwise("by_canton"))
                          .groupBy("period_grain", "comparison_scope", "geo")
                          .agg(f.sum("events_total").alias("total")).collect())
    if len(three_group_totals) != 8 or len({row["total"] for row in three_group_totals}) != 1:
        raise ValueError("RQ3 totals do not reconcile across time, weather scopes, and geography")
    real_rows = (one.where("source_type = 'istdaten' AND status_group = 'REAL' AND period_grain = 'overall' "
                           "AND grouping = 'weather_category'")
                 .agg(f.sum("events_total")).first()[0])
    if three_group_totals[0]["total"] != real_rows:
        raise ValueError("RQ3 rows do not reconcile to the RQ1 Ist-Daten REAL totals")
    rt_days = (one.where("source_type = 'gtfs_rt' AND period_grain = 'day'").select("period_start")
               .distinct().count())
    if rt_days != len(dates_between(RT_START, CUTOFF)):
        raise ValueError("RQ1 RT output is missing a requested service date")
    report = {
        "status": "success", "run_id": run_name,
        "input_manifest": f"s3://{bucket}/{manifest}", "inputs": len(paths),
        "input_events": counts, "rq1_gtfs_rt_days": rt_days,
        "date_ranges": {
            "istdaten": [str(HISTORICAL_START), str(HISTORICAL_END)],
            "gtfs_rt": [str(RT_START), str(CUTOFF)],
        },
        "rq1": {**check1, "path": output + "weather_impact_time/"},
        "rq3": {**check3, "path": output + "temperature_comparisons_time_canton/",
                "istdaten_real_events": real_rows},
        "definitions": {
            "calendar": "Gold local service_date; week starts Monday; hour is scheduled Europe/Zurich",
            "seasons": "DJF starts December 1; MAM, JJA, SON start March 1, June 1, September 1",
            "severe_seconds": 180, "min_observations": MIN_OBSERVATIONS,
            "percentile_accuracy": 10000,
            "rq1_weather_scopes": "weather_category and adverse_vs_normal each cover all events; no_weather stays explicit",
            "rq3_canton": "all is a roll-up of canton rows; unknown stays explicit",
        },
    }
    s3.put_object(Bucket=bucket, Key=f"quality/gold_analysis_integration/run_id={run_name}/report.json",
                  ContentType="application/json", Body=json.dumps(report, indent=2).encode("utf-8"))
    print(json.dumps(report, indent=2), flush=True)


def main():
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark import SparkContext

    arguments = getResolvedOptions(sys.argv, ["DATA_BUCKET", "RQ_MANIFEST_KEY", "RQ_RUN_NAME"])
    run(GlueContext(SparkContext.getOrCreate()).spark_session,
        arguments["DATA_BUCKET"], arguments["RQ_MANIFEST_KEY"], arguments["RQ_RUN_NAME"])


if __name__ == "__main__":
    main()


WITH eligible AS (
    SELECT
        s.study_canton_code AS canton,
        s.stop_name,
        p.stop_id,
        p.reference_feed_version,
        p.route_namespace,
        p.route_key,
        p.day_class,
        p.local_hour,
        p.observation_count,
        p.eligible_weeks,
        p.valid_weeks,
        p.weeks_above_threshold,
        p.severe_week_share,
        p.persistent_hotspot,
        p.date_range_start,
        p.date_range_end,
        row_number() OVER (
            PARTITION BY s.study_canton_code, p.day_class, p.local_hour
            ORDER BY p.persistent_hotspot DESC NULLS LAST,
                     p.severe_week_share DESC NULLS LAST,
                     p.valid_weeks DESC, p.observation_count DESC,
                     p.stop_id, p.reference_feed_version, p.route_namespace, p.route_key
        ) AS canton_time_rank
    FROM gold.network_persistence AS p
    JOIN gold.station_lookup AS s
      ON s.stop_id = p.stop_id
     AND s.reference_feed_version = p.reference_feed_version
    WHERE p.source_type = 'istdaten'
      AND p.status_group = 'REAL'
      AND p.delay_meaning = 'measured'
      AND p.event_type = 'arrival'
      AND p.weather_scope = 'all'
      AND p.valid_weeks >= 5
      AND p.eligible_weeks > 0
      AND 2 * p.valid_weeks >= p.eligible_weeks
      AND p.route_key IS NOT NULL
      AND s.study_canton_code IN ('LU', 'SZ', 'ZG', 'ZH')
), shortlisted AS MATERIALIZED (
    SELECT e.*,
           md5(jsonb_build_array(e.stop_id, e.reference_feed_version,
                 e.route_namespace, e.route_key, e.day_class, e.local_hour)::text) AS group_key
    FROM eligible AS e
    WHERE e.canton_time_rank <= 20
)
SELECT
    e.group_key, e.canton, e.stop_name, e.stop_id, e.reference_feed_version,
    e.route_namespace, e.route_key, e.day_class, e.local_hour, e.canton_time_rank,
    CASE WHEN e.persistent_hotspot THEN 'Persistent hotspot'
         ELSE 'Below persistence threshold' END AS persistence_status,
    'all' AS weather_scope,
    e.observation_count, e.eligible_weeks, e.valid_weeks, e.weeks_above_threshold,
    e.severe_week_share, e.persistent_hotspot, e.date_range_start, e.date_range_end,
    'All observations' AS comparison_status
FROM shortlisted AS e
UNION ALL
SELECT
    e.group_key, e.canton, e.stop_name, e.stop_id, e.reference_feed_version,
    e.route_namespace, e.route_key, e.day_class, e.local_hour, e.canton_time_rank,
    CASE WHEN e.persistent_hotspot THEN 'Persistent hotspot'
         ELSE 'Below persistence threshold' END,
    w.weather_scope,
    p.observation_count, p.eligible_weeks, p.valid_weeks, p.weeks_above_threshold,
    p.severe_week_share, p.persistent_hotspot, p.date_range_start, p.date_range_end,
    CASE WHEN p.weather_scope IS NULL THEN 'No summary available'
         WHEN p.sparse_weather_comparison IS DISTINCT FROM FALSE THEN 'Insufficient coverage'
         ELSE 'Comparable' END
FROM shortlisted AS e
CROSS JOIN (VALUES ('normal'), ('adverse')) AS w(weather_scope)
LEFT JOIN gold.network_persistence AS p
  ON p.stop_id = e.stop_id
 AND p.reference_feed_version = e.reference_feed_version
 AND p.route_namespace = e.route_namespace
 AND p.route_key = e.route_key
 AND p.day_class = e.day_class
 AND p.local_hour = e.local_hour
 AND p.weather_scope = w.weather_scope
 AND p.source_type = 'istdaten'
 AND p.status_group = 'REAL'
 AND p.delay_meaning = 'measured'
 AND p.event_type = 'arrival';

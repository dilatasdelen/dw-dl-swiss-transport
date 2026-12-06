"""Budget-bounded continuation of the failed full-period persistence stage.

Reuses the five completed summaries only after checking their exact old plan
fingerprint and Parquet inventory. Never edits their original checkpoints.

One week is aggregated at a time. Final summary reduction is partitioned into
32 deterministic group buckets, so neither step sorts the full year at once.
Exact usable delays are retained in INTERNAL weekly arrays to recompute pooled
approximate percentiles; medians/p90 are never averaged between weeks. These
arrays and weekly evidence belong in S3, not PostgreSQL.

Default MAX_NEW_UNITS=1 bounds the initial test. TEST_WEEK optionally selects
one requested service week for benchmarking; removing it later resumes work.
Completed weeks/buckets are reused. An interrupted unit restarts alone in a
fresh attempt folder. Final approval is published only after ALL units pass.
Keep job concurrency=1 and retries=0; a timeout is a per-attempt compute cap.

Required: DATA_BUCKET, MANIFEST_KEY (pin the already approved snapshot).
Optional: MAX_NEW_UNITS (default 1), TEST_WEEK (Monday YYYY-MM-DD).
Do not edit the previous integrated script; its exact source hash below is
needed to identify and validate the completed outputs being reused.
"""
import json
import sys
import hashlib
import time
from datetime import date, datetime, timedelta, timezone
from uuid import uuid4
from pathlib import Path

RULE_VERSION = 'hotspot-persistence-v2-weekly-pilot'
IMPLEMENTATION = 'bounded-weekly-persistence-v1'
BUCKETS = 32
LEGACY_SCRIPT_SHA256 = '874baf8f70accb9a107e10f620e51325751458a533cbdd69dbe6a86e95d867dd'
LEGACY_SUMMARY_RULE = 'research-summaries-v3-integrated'
DEFINITIONS = {'adverse_weather': 'any category except normal and no_weather',
 'delay': 'delay_seconds of each stop event; cancelled events and events without a delay are '
          'excluded from delay metrics but counted',
 'delay_meaning': {'GESCHAETZT': 'estimated',
                   'PROGNOSE': 'forecast_in_source',
                   'REAL': 'measured',
                   'UNBEKANNT': 'unknown',
                   'gtfs_rt': 'published_prediction'},
 'elevation_groups_m': {'high': '>= 1000',
                        'low': '< 500',
                        'medium': '500 to < 1000',
                        'unknown': 'no elevation'},
 'minimum_observations': 30,
 'minimum_observations_rule': 'rankings and differences use only groups with at least this many '
                              'events on each compared side; smaller groups stay in the output '
                              'with meets_minimum_observations = false',
 'output_compatibility': {'legacy_four_tables': 'original columns retained; network_hotspots '
                                                'remains descriptive, not persistence',
                          'new_tables': 'temperature_comparisons and network_persistence need new '
                                        'PostgreSQL table definitions',
                          'weather_scope': 'all overlaps normal/adverse/unknown: select a scope, '
                                           'never sum them'},
 'percentiles': 'approximate (Spark percentile_approx, accuracy 10000)',
 'persistence': {'coverage_limitation': 'complete observed source-version weeks are an '
                                        'availability screen, not scheduled route operation',
                 'group': 'source/status/meaning/event type/versioned stop/native route or '
                          'line/local hour/weekday-weekend',
                 'minimum_observations_per_week': 10,
                 'minimum_severe_week_share': 0.5,
                 'minimum_valid_week_share': 0.5,
                 'minimum_valid_weeks': 5,
                 'missing_context': 'unknown weather separate; unidentified stop/route/version '
                                    'excluded with counts',
                 'period': 'Monday-Sunday service week; hour/day class from Europe/Zurich '
                           'scheduled time',
                 'rationale': 'weekly 10-event screen selected from daily/weekly count '
                              'diagnostics; five weeks and majority recurrence distinguish repeat '
                              'problems from isolated disruption; not a significance test',
                 'rule_version': 'hotspot-persistence-v2-weekly-pilot',
                 'severe_event_seconds': 180,
                 'severe_week_rate': 0.2,
                 'version_policy': 'never merge GTFS routes across versions without a validated '
                                   'crosswalk'},
 'severe_delay_rationale': '3 minutes, the threshold Swiss rail punctuality statistics use for '
                           "'late'",
 'severe_delay_threshold_seconds': 180,
 'summary_rule_version': 'research-summaries-v3-integrated',
 'temperature_comparison': {'bands': {'cold': '< 0',
                                      'hot': '>= 25',
                                      'normal': '>= 0 and < 25',
                                      'unknown': 'missing joined weather, null or NaN temperature'},
                            'concurrent_conditions': 'Report all events and strata '
                                                     'none/rain/snow/strong_wind '
                                                     'combinations/unknown; compare temperature '
                                                     'bands only within the same stratum and '
                                                     'elevation group.',
                            'minimum': '30 usable events on each compared side, plus observed date '
                                       'coverage; descriptive association, not a causal weather '
                                       'effect',
                            'rationale': 'Freezing and summer-day boundaries provide interpretable '
                                         'physical/climatological cutoffs; hourly adaptation is a '
                                         'project rule, not an official daily indicator or heat '
                                         'alert.',
                            'reference': 'https://www.meteoswiss.admin.ch/dam/jcr%3A50da2b8f-3a0b-4082-a3b9-a26cd9525670/CH2025_Uebersicht_Klimaindikatoren_en.pdf',
                            'reference_group': 'normal-temperature events in the same source, '
                                               'status, event type, elevation group and '
                                               'concurrent-weather stratum',
                            'units': 'degrees Celsius; event-hour temperature_2m_c'},
 'time_zone_for_hour_and_weekday': 'Europe/Zurich',
 'weather_categories_in_priority_order': [{'category': 'snow',
                                           'rule': 'snowfall_cm >= 0.1 in the event hour'},
                                          {'category': 'rain',
                                           'rule': 'precipitation_mm >= 1.0 in the event hour'},
                                          {'category': 'strong_wind',
                                           'rule': 'wind_speed_10m_kmh >= 39 (Beaufort 6)'},
                                          {'category': 'frost', 'rule': 'temperature_2m_c <= 0'},
                                          {'category': 'normal', 'rule': 'none of the above'},
                                          {'category': 'no_weather',
                                           'rule': 'missing_weather is true or no weather value '
                                                   'joined'}],
 'weather_source': 'gtfs_rt uses the forecast available at prediction time; istdaten uses ERA5 '
                   'historical reanalysis'}

SOURCE = ['source_type', 'status_group', 'delay_meaning', 'event_type']
GROUP = SOURCE + ['stop_id', 'reference_feed_version', 'route_namespace', 'route_key', 'local_hour', 'day_class']
SCOPE_KEYS = GROUP + ['weather_scope']
PERSISTENCE_COLUMNS = ['source_type', 'time_status', 'event_type', 'stop_id',
                'reference_feed_version', 'route_id', 'line_id', 'event_key',
                'service_date', 'scheduled_time_utc', 'delay_seconds', 'is_cancelled',
                'missing_weather', 'temperature_2m_c', 'precipitation_mm',
                'snowfall_cm', 'wind_speed_10m_kmh', 'data_product', 'model']

def log(stage):
    print(json.dumps({"stage": stage, "at_utc": datetime.now(timezone.utc).isoformat()}), flush=True)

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


def week_plan(entries):
    """Each selected manifest date belongs to exactly one Monday service week."""
    weeks = {}
    for entry in entries:
        day = date.fromisoformat(entry['service_date'])
        monday = (day - timedelta(days=day.weekday())).isoformat()
        weeks.setdefault(monday, []).append(entry)
    return dict(sorted(weeks.items()))


def prepare(raw):
    """Same identities, source meanings, weather priority and severity as pilot."""
    from pyspark.sql import functions as F
    route = F.when(F.col('source_type') == 'gtfs_rt', F.col('route_id')).otherwise(F.col('line_id'))
    frame = raw.withColumn('route_key', route.cast('string'))
    valid = F.col('scheduled_time_utc').isNotNull()
    for name in ('stop_id', 'reference_feed_version', 'route_key'):
        valid = valid & (F.length(F.trim(F.coalesce(F.col(name).cast('string'), F.lit('')))) > 0)
    local = F.from_utc_timestamp('scheduled_time_utc', 'Europe/Zurich')
    meaning = F.when(F.col('source_type') == 'gtfs_rt', 'published_prediction')
    for code, label in [('REAL','measured'), ('GESCHAETZT','estimated'),
                        ('PROGNOSE','forecast_in_source'), ('UNBEKANNT','unknown')]:
        meaning = meaning.when(F.col('time_status') == code, label)
    known = ~F.coalesce(F.col('missing_weather'), F.lit(True)) & (
        F.col('temperature_2m_c').isNotNull() | F.col('precipitation_mm').isNotNull())
    category = (F.when(~known, 'no_weather').when(F.col('snowfall_cm') >= .1, 'snow')
        .when(F.col('precipitation_mm') >= 1, 'rain').when(F.col('wind_speed_10m_kmh') >= 39, 'strong_wind')
        .when(F.col('temperature_2m_c') <= 0, 'frost').otherwise('normal'))
    usable = (~F.coalesce(F.col('is_cancelled'), F.lit(False))
              & F.col('delay_seconds').isNotNull() & ~F.isnan('delay_seconds'))
    frame = (frame.where(valid).withColumn('status_group', F.coalesce('time_status', F.lit('NONE')))
        .withColumn('delay_meaning', meaning.otherwise('unknown'))
        .withColumn('route_namespace', F.when(F.col('source_type') == 'gtfs_rt','gtfs_route').otherwise('istdaten_line'))
        .withColumn('local_hour', F.hour(local))
        .withColumn('day_class', F.when(F.dayofweek(local).isin(1,7),'weekend').otherwise('weekday'))
        .withColumn('weather_scope_value', F.when(category == 'no_weather','unknown')
                    .when(category == 'normal','normal').otherwise('adverse'))
        .withColumn('usable', usable)
        .withColumn('__bucket', F.pmod(F.xxhash64(*GROUP), F.lit(BUCKETS))))
    return frame.withColumn('weather_scope', F.explode(F.array(F.lit('all'), F.col('weather_scope_value'))))


def weekly_counts(raw, monday):
    """Small bounded aggregation; internal samples enable accurate pooled metrics."""
    from pyspark.sql import functions as F
    frame = prepare(raw)
    delay = F.when(F.col('usable'), F.col('delay_seconds'))
    severe = F.col('usable') & (F.col('delay_seconds') >= 180)
    keys = SCOPE_KEYS + ['__bucket']
    result = frame.groupBy(*keys).agg(
        F.count('*').alias('events_total'),
        F.sum(F.col('usable').cast('long')).alias('observation_count'),
        F.sum(F.coalesce(severe, F.lit(False)).cast('long')).alias('severe_observation_count'),
        F.sum(F.coalesce(F.col('is_cancelled'), F.lit(False)).cast('long')).alias('cancelled_count'),
        F.sum((F.col('delay_seconds').isNull() | F.isnan('delay_seconds')).cast('long')).alias('missing_delay_count'),
        F.percentile_approx(delay,.5,10000).alias('median_delay_s'),
        F.percentile_approx(delay,.9,10000).alias('p90_delay_s'),
        F.collect_list(delay).alias('__usable_delays'),
        F.sort_array(F.collect_set(F.to_date('service_date'))).alias('observed_service_dates'),
        F.sort_array(F.collect_set(F.when(F.col('usable'), F.to_date('service_date')))).alias('__usable_dates'),
        F.sort_array(F.collect_set('data_product')).alias('weather_products'),
        F.sort_array(F.collect_set('model')).alias('weather_models'),
    )
    result = (result.withColumn('week_start', F.to_date(F.lit(monday)))
        .withColumn('observed_dates_count', F.size('observed_service_dates'))
        .withColumn('usable_dates_count', F.size('__usable_dates'))
        .withColumn('date_range_start', F.array_min('observed_service_dates'))
        .withColumn('date_range_end', F.array_max('observed_service_dates'))
        .withColumn('severe_delay_rate', F.col('severe_observation_count') /
                    F.when(F.col('observation_count') > 0, F.col('observation_count'))))
    return result


def summarize_bucket(weekly, eligible_lists):
    """Combine one fixed hash bucket. All weather views of a group stay together."""
    from pyspark.sql import functions as F, Window
    totals = [F.sum(c).alias(c) for c in ('events_total','observation_count',
              'severe_observation_count','cancelled_count','missing_delay_count')]
    arrays = [F.sort_array(F.array_distinct(F.flatten(F.collect_list(c)))).alias(c)
              for c in ('observed_service_dates','__usable_dates','weather_products','weather_models')]
    result = weekly.groupBy(*SCOPE_KEYS).agg(
        *totals, *arrays, F.count('*').alias('observed_weeks'),
        F.sum(F.col('valid_period').cast('long')).alias('valid_weeks'),
        F.sum(F.col('period_above_threshold').cast('long')).alias('weeks_above_threshold'),
        F.sort_array(F.collect_set(F.when(F.col('valid_period'),F.col('week_start')))).alias('valid_week_starts'),
        F.sum((~F.col('eligible_week')).cast('long')).alias('incomplete_version_weeks_observed'),
    ).join(eligible_lists, ['source_type','reference_feed_version'], 'left')
    # Explode only this bucket's delay arrays, not the year-wide event table.
    # This preserves the pooled-delay definition; weekly medians are not averaged.
    quantiles = (weekly.select(*SCOPE_KEYS, F.explode('__usable_delays').alias('__delay'))
        .groupBy(*SCOPE_KEYS).agg(F.percentile_approx('__delay',.5,10000).alias('median_delay_s'),
                                F.percentile_approx('__delay',.9,10000).alias('p90_delay_s')))
    result = (result.join(quantiles, SCOPE_KEYS,'left').fillna({'eligible_weeks':0})
        .withColumn('observed_dates_count', F.size('observed_service_dates'))
        .withColumn('usable_dates_count', F.size('__usable_dates'))
        .withColumn('date_range_start', F.array_min('observed_service_dates'))
        .withColumn('date_range_end', F.array_max('observed_service_dates'))
        .withColumn('severe_delay_rate', F.col('severe_observation_count') /
                    F.when(F.col('observation_count') > 0,F.col('observation_count')))
        .withColumn('valid_week_share',F.col('valid_weeks')/F.when(F.col('eligible_weeks')>0,F.col('eligible_weeks')))
        .withColumn('severe_week_share',F.col('weeks_above_threshold')/F.when(F.col('valid_weeks')>0,F.col('valid_weeks')))
        .withColumn('sufficient_coverage',(F.col('valid_weeks')>=5)&(F.coalesce(F.col('valid_week_share'),F.lit(0))>=.5))
        .withColumn('persistent_hotspot',F.when(F.col('sufficient_coverage'),F.col('severe_week_share')>=.5)
                    .otherwise(F.lit(None).cast('boolean'))))
    window=Window.partitionBy(*GROUP)
    for scope in ('normal','adverse','unknown'):
        result=result.withColumn(scope+'_observation_count', F.coalesce(
            F.max(F.when(F.col('weather_scope')==scope,F.col('observation_count'))).over(window),F.lit(0)))
    normal=F.max(F.when(F.col('weather_scope')=='normal',F.col('sufficient_coverage').cast('int'))).over(window)
    adverse=F.max(F.when(F.col('weather_scope')=='adverse',F.col('sufficient_coverage').cast('int'))).over(window)
    return (result.withColumn('sparse_weather_comparison',~((F.coalesce(normal,F.lit(0))==1)&(F.coalesce(adverse,F.lit(0))==1)))
            .drop('__usable_dates'))



def validate_reference(spark, current_path, monday):
    """Reconcile counts with the clean successful five-week pilot for testing.

    Percentiles are approximate and are not compared for bitwise equality.
    Counts, weekly eligibility and severity flags must match exactly.
    """
    from pyspark.sql import functions as F
    reference = ('s3://datavault-v2/gold/analysis_hotspot_pilot/'
        'run_id=8063f3033a374e6095c8ca84c8f161d4/weekly_periods/')
    if not '2026-01-05' <= monday <= '2026-02-02':
        raise ValueError('Initial TEST_WEEK must be within the validated January pilot')
    keys=SCOPE_KEYS+['week_start']
    fields=['events_total','observation_count','severe_observation_count',
            'cancelled_count','missing_delay_count','observed_dates_count','usable_dates_count',
            'eligible_week','valid_period','period_above_threshold']
    current=spark.read.parquet(current_path).select(*keys,*fields).alias('current')
    previous=(spark.read.parquet(reference).where(F.col('week_start')==monday)
              .select(*keys,*fields).alias('previous'))
    compared=current.join(previous,keys,'full')
    bad=F.lit(False)
    for field in fields:
        bad=bad|(~F.col('current.'+field).eqNullSafe(F.col('previous.'+field)))
    counts=compared.agg(F.count('*').alias('compared_weekly_groups'),
        F.sum(bad.cast('long')).alias('mismatched_groups')).first().asDict()
    if not counts['compared_weekly_groups'] or counts['mismatched_groups']:
        raise ValueError(f'Bounded pilot differs from validated evidence: {counts}')
    return dict(counts,reference_path=reference)


def main():
    import boto3
    from awsglue.context import GlueContext
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext
    from pyspark.sql import functions as F
    optional=[n for n in ('MAX_NEW_UNITS','TEST_WEEK') if '--'+n in sys.argv]
    args=getResolvedOptions(sys.argv,['JOB_NAME','DATA_BUCKET','MANIFEST_KEY']+optional)
    budget=int(args.get('MAX_NEW_UNITS','1'))
    if budget<1:raise ValueError('MAX_NEW_UNITS must be positive')
    bucket=args['DATA_BUCKET'];s3=boto3.client('s3')
    manifest=json.loads(s3.get_object(Bucket=bucket,Key=args['MANIFEST_KEY'])['Body'].read())
    if manifest.get('status')!='passed' or manifest.get('rule_version')!='gold-events-v2':
        raise ValueError('Unsupported/unapproved manifest')
    entries=manifest['inputs']
    if len(entries)!=len({r['service_date'] for r in entries}):raise ValueError('Duplicate manifest dates')
    old_plan={'manifest_key':args['MANIFEST_KEY'],'manifest':manifest,'selected_inputs':entries,
              'full_period':True,'rule_version':LEGACY_SUMMARY_RULE,'script_sha256':LEGACY_SCRIPT_SHA256}
    old_fingerprint=hashlib.sha256(json.dumps(old_plan,sort_keys=True,default=str).encode()).hexdigest()
    old_id='snapshot-'+old_fingerprint[:24]
    old=SnapshotCheckpoints(s3,bucket,f'quality/gold_analysis_integration/run_id={old_id}/checkpoints/',old_fingerprint)
    # Fail BEFORE processing if the original source hash/manifest is not the
    # one used for those five saved outputs. Never silently recalculate them.
    reused={}
    for name in ('weather_impact','stop_differences','elevation_patterns','network_hotspots','temperature_comparisons'):
        value=old.output(name)
        if value is None:raise ValueError(f'Expected completed {name} under {old_id}; do not rerun original stages')
        reused[name]=value['metadata']
    if old.read('input_key_check') is None:raise ValueError('Original input-key validation missing')
    coverage=old.read('source_version_week_coverage')
    if coverage is None:raise ValueError('Original version-week coverage missing')
    plan={'original_snapshot':old_fingerprint,'implementation':IMPLEMENTATION,
          'code':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),'buckets':BUCKETS}
    fingerprint=hashlib.sha256(json.dumps(plan,sort_keys=True).encode()).hexdigest()
    run_id='bounded-'+fingerprint[:24]
    cp=SnapshotCheckpoints(s3,bucket,f'quality/gold_persistence_batched/run_id={run_id}/checkpoints/',fingerprint)
    root=f'gold/analysis_persistence_batched/run_id={run_id}/'
    spark=GlueContext(SparkContext.getOrCreate()).spark_session
    spark.conf.set('spark.sql.session.timeZone','UTC')
    spark.conf.set('spark.sql.shuffle.partitions','256')
    created=cp.memo('created_at',lambda:datetime.now(timezone.utc).isoformat())
    from pyspark.sql.types import StructType,StructField,StringType,LongType,BooleanType
    schema=StructType([StructField('source_type',StringType()),StructField('reference_feed_version',StringType()),
        StructField('week_start',StringType()),StructField('source_version_dates',LongType()),StructField('eligible_week',BooleanType())])
    eligibility=spark.createDataFrame([(r['source_type'],str(r['reference_feed_version']),str(r['week_start']),
                r['source_version_dates'],r['eligible_week']) for r in coverage],schema).withColumn('week_start',F.to_date('week_start'))
    eligible_lists=eligibility.where('eligible_week').groupBy('source_type','reference_feed_version').agg(
        F.sort_array(F.collect_set('week_start')).alias('eligible_week_starts'),F.count('*').alias('eligible_weeks'))

    def save(name,frame,keys,partition=False):
        started=time.monotonic()
        path=f's3://{bucket}/{root}{name}/attempt={uuid4().hex}/'
        frame=frame.withColumn('rule_version',F.lit(RULE_VERSION)).withColumn('created_at_utc',F.lit(created))
        log('writing_'+name)
        writer=frame.write.mode('errorifexists')
        if partition:writer=writer.partitionBy('__bucket')
        writer.parquet(path)
        saved=spark.read.parquet(path)
        invalid=(F.col('severe_observation_count')>F.col('observation_count'))|(F.col('severe_delay_rate')<0)|(F.col('severe_delay_rate')>1)
        if not partition:
            invalid=invalid|(F.col('valid_weeks')>F.col('eligible_weeks'))|(F.col('weeks_above_threshold')>F.col('valid_weeks'))
            invalid=invalid|((~F.col('sufficient_coverage'))&F.col('persistent_hotspot').isNotNull())
            invalid=invalid|(F.pmod(F.xxhash64(*GROUP),F.lit(BUCKETS))!=int(name.rsplit('_',1)[1]))
        else:
            invalid=invalid|(F.size('__usable_delays')!=F.col('observation_count'))
        stats=saved.agg(F.count('*').alias('rows'),F.countDistinct(F.struct(*keys)).alias('distinct_keys'),
                       F.sum(F.coalesce(invalid,F.lit(False)).cast('long')).alias('invalid_rows')).first().asDict()
        if stats['rows']!=stats['distinct_keys'] or (stats['invalid_rows'] or 0):raise ValueError(f'Validation failed {name}: {stats}')
        meta={'path':path,'rows':stats['rows'],'duplicate_keys':0,'invalid_metric_rows':0,'group_key':keys,
              'elapsed_seconds':round(time.monotonic()-started,2)}
        cp.save('output_'+name,{'metadata':meta,'inventory':cp.inventory(path)})
        log('validated_'+name)
        return meta

    weeks=week_plan(entries)
    test=args.get('TEST_WEEK')
    if test and test not in weeks:raise ValueError('TEST_WEEK is not in selected manifest')
    if test and date.fromisoformat(test).weekday()!=0:raise ValueError('TEST_WEEK must be a Monday')
    new=0
    for monday,selected in weeks.items():
        if test and monday!=test:continue
        name='week_'+monday
        if cp.output(name) is not None:log('reusing_'+name);continue
        if new>=budget:break
        raw=spark.read.option('mergeSchema','true').parquet(*[r['output'] for r in selected])
        if 'route_id' not in raw.columns:raw=raw.withColumn('route_id',F.lit(None).cast('string'))
        absent=set(PERSISTENCE_COLUMNS)-set(raw.columns)
        if absent:raise ValueError(f'Missing fields: {sorted(absent)}')
        raw=raw.select(*PERSISTENCE_COLUMNS)
        weekly=(weekly_counts(raw,monday).join(eligibility,['source_type','reference_feed_version','week_start'],'left')
            .withColumn('eligible_week',F.coalesce('eligible_week',F.lit(False)))
            .withColumn('valid_period',F.col('eligible_week')&(F.col('observation_count')>=10))
            .withColumn('period_above_threshold',F.col('valid_period')&(F.col('severe_delay_rate')>=.2)))
        save(name,weekly,SCOPE_KEYS+['week_start'],partition=True)
        new+=1
    done_weeks={m:cp.output('week_'+m) for m in weeks}
    reference_check=None
    if test and done_weeks[test] is not None:
        reference_check=cp.memo('reference_check_'+test,lambda:validate_reference(
            spark,done_weeks[test]['metadata']['path'],test))
    complete=all(v is not None for v in done_weeks.values())
    done_buckets={}
    if complete and not test:
        for index in range(BUCKETS):
            name=f'bucket_{index:02}'
            existing=cp.output(name)
            if existing is not None:done_buckets[name]=existing;continue
            if new>=budget:break
            # Each read filters a PARTITION column. Never shuffle or explode
            # all 32 buckets simply to select one after aggregation.
            frames=[spark.read.parquet(v['metadata']['path']).where(F.col('__bucket')==index)
                    for v in done_weeks.values()]
            frame=frames[0]
            for extra in frames[1:]:frame=frame.unionByName(extra)
            save(name,summarize_bucket(frame,eligible_lists),SCOPE_KEYS)
            done_buckets[name]=cp.output(name)
            new+=1
    # No full-period metrics approval while even one required unit is missing.
    report={'status':'partial','implementation_version':IMPLEMENTATION,'rule_version':RULE_VERSION,
        'summary_rule_version':LEGACY_SUMMARY_RULE,'definitions':DEFINITIONS,
        'original_snapshot':old_id,'run_id':run_id,'input_manifest':f"s3://{bucket}/{args['MANIFEST_KEY']}",
        'reference_check':reference_check,'new_units_this_attempt':new,'weeks_total':len(weeks),'weeks_complete':sum(v is not None for v in done_weeks.values()),
        'summary_buckets_total':BUCKETS,'summary_buckets_complete':len(done_buckets),
        'reused_summary_outputs':reused,'selected_dates':[r['service_date'] for r in entries],
        'limitations':['Weekly delay arrays are internal S3 evidence, not PostgreSQL payloads.',
            'Native route versions stay separate; short histories remain insufficient coverage.',
            'Normal/adverse comparisons are descriptive and can be sparse.',
            'Timing of this first bounded unit is needed before estimating the remaining cost.']}
    if complete and len(done_buckets)==BUCKETS:
        report['status']='success'
        report['outputs']=dict(reused)
        report['outputs']['network_persistence']={'paths':[v['metadata']['path'] for v in done_buckets.values()],
            'rows':sum(v['metadata']['rows'] for v in done_buckets.values()),'duplicate_keys':0,'invalid_metric_rows':0}
        report['outputs']['network_persistence_weekly']={'paths':[v['metadata']['path'] for v in done_weeks.values()],
            'rows':sum(v['metadata']['rows'] for v in done_weeks.values()),'internal_delay_arrays':True}
    report_key=f'quality/gold_persistence_batched/run_id={run_id}/attempts/{uuid4().hex}/report.json'
    s3.put_object(Bucket=bucket,Key=report_key,ContentType='application/json',Body=json.dumps(report,indent=2,default=str).encode())
    if report['status']=='success':
        s3.put_object(Bucket=bucket,Key=root+'_definitions.json',ContentType='application/json',
            Body=json.dumps(DEFINITIONS,indent=2).encode())
        s3.put_object(Bucket=bucket,Key='quality/gold_analysis_integration/latest_successful.json',ContentType='application/json',
            Body=json.dumps({'status':'success','report':f's3://{bucket}/{report_key}','outputs':report['outputs']}).encode())
    print(json.dumps({'status':report['status'],'report':f's3://{bucket}/{report_key}',
        'new_units':new,'weeks_complete':report['weeks_complete'],'weeks_total':len(weeks),
        'summary_buckets_complete':len(done_buckets)}),flush=True)


if __name__=='__main__':
    main()

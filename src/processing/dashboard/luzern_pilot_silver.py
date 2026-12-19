"""Read the approved Silver prediction history for the final Luzern pilot.

Read-only S3 calls are bounded by the phase ledger; no Glue job is started.
"""
from contextlib import ExitStack
import json
import re
import threading

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

import boto3
from botocore.config import Config
from .check_weather_opportunities import RangedObject
from .settings import DATA_DIR

WORK = DATA_DIR


BUCKET = 'datavault-v2'
DATE = '2026-11-25'
HOUR = '06'
AUDIT = f'audit/gtfs_rt_batch/ingest_date={DATE}/hour={HOUR}/'
RUN_PREFIX = 'history-20261125-06-'
LEDGER = WORK / 'luzern_pilot_s3_ledger.json'
PAYLOAD_LIMIT = 255 * 1024**2  # Reserve 1 MiB of the approved total for listing responses.
KEEP = ['service_date', 'event_type', 'stop_id', 'didok', 'stop_name', 'route_id', 'trip_id',
        'feed_version', 'scheduled_time_seconds', 'feed_timestamp', 'ingested_at_utc',
        'delay_seconds', 'published_time_epoch', 'static_match_status', 'entity_is_deleted']
START, END = 7 * 3600 + 6 * 60, 8 * 3600


class PilotBudget:
    get_limit = 200
    list_limit = 10

    def __init__(self):
        WORK.mkdir(parents=True, exist_ok=True)
        self.lock = threading.Lock()
        self.counts = json.loads(LEDGER.read_text()) if LEDGER.exists() else {'bytes': 0, 'gets': 0, 'lists': 0}

    def reserve(self, key, count, limit):
        if self.counts[key] + count > limit:
            raise RuntimeError(f'Approved S3 {key} cap reached: {self.counts}')
        self.counts[key] += count

    def reserve_get(self, length):
        with self.lock:
            if self.counts['gets'] >= self.get_limit or self.counts['bytes'] + length > PAYLOAD_LIMIT:
                raise RuntimeError(f'Approved S3 read cap reached: {self.counts}')
            self.counts['gets'] += 1
            self.counts['bytes'] += length
            LEDGER.write_text(json.dumps(self.counts), encoding='utf-8')

    def reserve_list(self, **kwargs):
        with self.lock:
            self.reserve('lists', 1, self.list_limit)
            LEDGER.write_text(json.dumps(self.counts), encoding='utf-8')


def listing(client, prefix):
    return [item for page in client.get_paginator('list_objects_v2').paginate(Bucket=BUCKET, Prefix=prefix)
            for item in page.get('Contents', [])]


def read_json(client, budget, item):
    assert item.get('StorageClass') == 'STANDARD' and 0 < item['Size'] < 1024**2, item['Key']
    with RangedObject(client, budget, item) as source:
        return json.loads(source.read())


def published_history(client, budget):
    audit = {item['Key']: item for item in listing(client, AUDIT)}
    completed = [item for key, item in audit.items() if key.endswith('.complete.json')]
    if not completed:
        raise RuntimeError(f'No approved hour completion marker found under {AUDIT}')
    # Pin the checkpoint used by the final pilot rather than selecting a later rerun.
    current = audit.get(f'{AUDIT}v1.complete.json')
    if current is None:
        raise RuntimeError(f'Missing final pilot checkpoint {AUDIT}v1.complete.json')
    checkpoint = read_json(client, budget, current)
    plan_key = checkpoint['plan_key']
    assert checkpoint['status'] == 'completed' and plan_key in audit and plan_key.startswith(AUDIT)
    plan = read_json(client, budget, audit[plan_key])
    assert plan['bucket'] == BUCKET and plan['ingest_date'] == DATE and plan['ingest_hour'] == HOUR
    assert checkpoint['input_fingerprint'] == plan['workflow_input']['input_fingerprint']
    files = []
    for job in plan['workflow_input']['glue1_jobs']:
        args = job['Arguments']
        run = args['--RUN_ID']
        assert args['--INGEST_DATE'] == DATE and args['--INGEST_HOUR'] == HOUR
        assert re.fullmatch(RUN_PREFIX + r'[A-Za-z0-9_-]+', run)
        prefix = f'silver/gtfs_rt_processed/run_id={run}/prediction_history/'
        found = [o for o in listing(client, prefix) if o['Key'].endswith('.parquet')]
        assert found and all(o.get('StorageClass') == 'STANDARD' for o in found), prefix
        files.extend(found)
    return files, current['Key']


def row_groups(parquet):
    for number in range(parquet.num_row_groups):
        row_group = parquet.metadata.row_group(number)
        stats = {column.path_in_schema: column.statistics for column in
                 (row_group.column(i) for i in range(row_group.num_columns))}
        scheduled = stats.get('scheduled_time_seconds')
        if scheduled and scheduled.has_min_max and (scheduled.max < START or scheduled.min >= END):
            continue
        yield number


def projected_ranges(group, max_gap=128 * 1024):
    ranges = []
    for i in range(group.num_columns):
        col = group.column(i)
        if col.path_in_schema in KEEP:
            start = col.dictionary_page_offset if col.has_dictionary_page else col.data_page_offset
            ranges.append((start, start + col.total_compressed_size))
    merged = []
    for start, end in sorted(ranges):
        if merged and start <= merged[-1][1] + max_gap:
            merged[-1] = (merged[-1][0], max(end, merged[-1][1]))
        else:
            merged.append((start, end))
    return merged


def select_arrivals(table):
    def text(name):
        return pc.cast(table[name], pa.string())

    stop = pc.or_kleene(pc.starts_with(text('stop_id'), 'ch:1:sloid:8450:'),
                        pc.equal(text('didok'), '8508450'))
    scope = pc.and_kleene(stop, pc.equal(text('event_type'), 'arrival'))
    scope = pc.and_kleene(scope, pc.is_in(text('service_date'), value_set=pa.array([DATE, DATE.replace('-', '')])))
    schedule = table['scheduled_time_seconds']
    return table.filter(pc.and_kleene(scope, pc.and_kleene(pc.greater_equal(schedule, START), pc.less(schedule, END))))


def extract(client, budget, items, stem):
    print('Published history files', len(items), 'full object size bytes', sum(i['Size'] for i in items), flush=True)
    with ExitStack() as stack:
        work = []
        for item in items:
            stream = stack.enter_context(RangedObject(client, budget, item))
            parquet = pq.ParquetFile(stream, pre_buffer=False)
            assert set(KEEP) <= set(parquet.schema_arrow.names)
            work.append((stream, parquet, list(row_groups(parquet))))
        for max_gap in (128 * 1024, 256 * 1024, 512 * 1024, 1024 * 1024):
            planned = [r for _, file, groups in work for index in groups
                       for r in projected_ranges(file.metadata.row_group(index), max_gap)]
            planned_bytes = sum(end - start for start, end in planned)
            if budget.counts['bytes'] + planned_bytes <= PAYLOAD_LIMIT and budget.counts['gets'] + len(planned) <= budget.get_limit:
                break
        else:
            raise RuntimeError('Projected payload or requests exceed the approved cap; no row data was requested')
        print('Projected data byte ranges', len(planned), 'bytes', planned_bytes, 'already reserved', budget.counts, flush=True)
        subset = []
        for stream, parquet, groups in work:
            for index in groups:
                for start, end in projected_ranges(parquet.metadata.row_group(index), max_gap):
                    stream.fetch(start, end)
                subset.append(select_arrivals(parquet.read_row_group(index, columns=KEEP, use_threads=False)))
                stream.chunks.clear()
        result = pa.concat_tables(subset) if subset else pa.table({name: [] for name in KEEP})
        pq.write_table(result, WORK / f'{stem}_arrivals.parquet')
    return len(result)


def new_client(budget):
    client = boto3.Session(region_name='us-east-1').client(
        's3', config=Config(connect_timeout=7, read_timeout=25, retries={'total_max_attempts': 1}))
    client.meta.events.register('before-call.s3.ListObjectsV2', budget.reserve_list)
    return client


def main():
    budget = PilotBudget()
    client = new_client(budget)
    print('Resolving only the approved UTC 06 batch', flush=True)
    items, checkpoint = published_history(client, budget)
    count = extract(client, budget, items, 'luzern_pilot_silver')
    report = {'checkpoint': checkpoint, 'scope_date': DATE, 'scope_hour_utc': HOUR,
              'parquet_objects': len(items), 's3_budget_used': budget.counts, 'prediction_history_rows': count,
              'full_object_bytes': sum(i['Size'] for i in items)}
    (WORK / 'luzern_pilot_silver_report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(json.dumps(report), flush=True)


if __name__ == '__main__':
    main()

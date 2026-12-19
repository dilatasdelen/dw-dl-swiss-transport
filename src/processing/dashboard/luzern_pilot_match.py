"""Match observed arrivals to captured, available forecasts at five lead times."""
from collections import Counter, defaultdict
from datetime import datetime, timedelta
from statistics import median
from zoneinfo import ZoneInfo
import csv
import json
import re

import pyarrow.parquet as pq


from .settings import DATA_DIR

BASE = DATA_DIR
ZONE = ZoneInfo('Europe/Zurich')
DAY = datetime(2026, 11, 25, tzinfo=ZONE)
MINUTES = (5, 4, 3, 2, 1)
GTFS_LINE = re.compile(r'^\d+-(\d+)(?:-[^-]+)*-j\d+-\d+$')


def iso_time(value):
    out = datetime.fromisoformat(value) if isinstance(value, str) else value
    return out.replace(tzinfo=ZoneInfo('UTC')) if out.tzinfo is None else out


def source_local(value):
    return datetime.strptime(value, '%d.%m.%Y %H:%M:%S' if len(value) == 19 else '%d.%m.%Y %H:%M').replace(tzinfo=ZONE)


def public_platform(record):
    for value in (record.get('SLOID', ''), record['BPUIC']):
        if value.startswith('ch:1:sloid:8450:'):
            return value
    return None


def actual_arrivals(paths=('luzern_pilot_public_arrivals.csv',)):
    out = defaultdict(list)
    for path in paths:
        with (BASE / path).open(encoding='utf-8', newline='') as f:
            for row in csv.DictReader(f):
                if (row['BETREIBER_ABK'] == 'VBL' and row['LINIEN_ID'].startswith('85:820:')
                        and row['AN_PROGNOSE_STATUS'] == 'REAL' and row['AN_PROGNOSE']
                        and row['FAELLT_AUS_TF'].lower() in {'', 'false'}
                        and row['DURCHFAHRT_TF'].lower() in {'', 'false'}
                        and public_platform(row)):
                    key = (row['LINIEN_TEXT'], public_platform(row), source_local(row['ANKUNFTSZEIT']))
                    out[key].append({'journey': row['FAHRT_BEZEICHNER'], 'actual': source_local(row['AN_PROGNOSE'])})
    return out


def history(paths=('luzern_pilot_silver_arrivals.parquet',)):
    groups = defaultdict(lambda: defaultdict(list))
    rows = (row for path in paths for row in pq.read_table(BASE / path).to_pylist())
    for row in rows:
        line = GTFS_LINE.fullmatch(row['route_id'] or '')
        if (line is None or not row['trip_id'] or row['static_match_status'] != 'matched'
                or not (row['stop_id'] or '').startswith('ch:1:sloid:8450:')):
            continue
        scheduled = DAY + timedelta(seconds=row['scheduled_time_seconds'])
        key = (str(int(line[1])), row['stop_id'], scheduled)
        identity = (row['trip_id'], row['route_id'], row['feed_version'])
        predictions = groups[key][identity]
        if row['entity_is_deleted'] or row['feed_timestamp'] is None or row['ingested_at_utc'] is None:
            continue
        published = datetime.fromtimestamp(row['feed_timestamp'], ZONE)
        captured = iso_time(row['ingested_at_utc']).astimezone(ZONE)
        available = max(captured, published)
        if row['published_time_epoch'] is not None:
            prediction = datetime.fromtimestamp(row['published_time_epoch'], ZONE)
        elif row['delay_seconds'] is not None:
            prediction = scheduled + timedelta(seconds=row['delay_seconds'])
        else:
            continue
        predictions.append((available, published, prediction))
    return groups


def make_pairs(actual, groups):
    public_counts = Counter(key[0] for key in actual for _ in actual[key])
    pairs = []
    ambiguous = Counter()
    for key, matches in sorted(actual.items()):
        if key not in groups:
            continue
        if len(matches) != 1 or len(groups[key]) != 1:
            ambiguous[key[0]] += 1
            continue
        number, platform, scheduled = key
        (identity, forecast), = groups[key].items()
        observed = matches[0]['actual']
        horizons = []
        for minute in MINUTES:
            cutoff = scheduled - timedelta(minutes=minute)
            prior = [item for item in forecast if DAY.replace(hour=7) <= item[0] <= cutoff < observed]
            delays = None
            if prior:
                newest = max((item[0], item[1]) for item in prior)
                candidates = {item[-1] for item in prior if item[:2] == newest}
                if len(candidates) == 1:
                    selected, = candidates
                    delays = {'delay_s': int((selected - scheduled).total_seconds()),
                              'error_s': int((observed - selected).total_seconds()),
                              'age_s': int((cutoff - newest[0]).total_seconds()),
                              'captured_local': newest[0].isoformat()}
            horizons.append(delays)
        pairs.append({'line': number, 'scheduled_local': scheduled.isoformat(),
                      'actual_local': observed.isoformat(), 'actual_delay_s': int((observed-scheduled).total_seconds()),
                      'platform': platform, 'gtfs_trip_id': identity[0], 'gtfs_route_id': identity[1],
                      'istdaten_journey': matches[0]['journey'], 'horizons': horizons})
    return pairs, public_counts, ambiguous


def main(extended=False):
    periods = ('pilot', 'extended') if extended else ('pilot',)
    stem = periods[-1]
    actual = actual_arrivals(tuple(f'luzern_{scope}_public_arrivals.csv' for scope in periods))
    groups = history(tuple(f'luzern_{scope}_silver_arrivals.parquet' for scope in periods))
    pairs, public_counts, ambiguous = make_pairs(actual, groups)
    summary = []
    for line in sorted(public_counts, key=int):
        rows = [p for p in pairs if p['line'] == line]
        complete = [p for p in rows if all(p['horizons'])]
        summary.append({'line': line, 'real': public_counts[line], 'matched': len(rows),
                        'ambiguous': ambiguous[line], 'all_five': len(complete),
                        'by_horizon': [sum(p['horizons'][i] is not None for p in rows) for i in range(len(MINUTES))],
                        'median_abs_s': [median(abs(p['horizons'][i]['error_s']) for p in complete) if complete else None
                                         for i in range(len(MINUTES))]})
    ranked = sorted((s for s in summary if s['all_five']), key=lambda s: (-s['all_five'], int(s['line'])))
    picks = [s['line'] for s in ranked[:5]]
    if extended:
        assert any(s['line'] == '2' for s in ranked), 'VBL 2 has no full-horizon matches'
        previous = set(json.loads((BASE / 'luzern_pilot_results.json').read_text(encoding='utf-8'))['lines'])
        picks = ['2', *(s['line'] for s in [s for s in ranked if s['line'] in previous - {'2'}][:4])]
    picks.sort(key=int)
    cohort = [p for p in pairs if p['line'] in picks and all(p['horizons'])]
    example = max(cohort, key=lambda p: (abs(p['horizons'][0]['error_s']) - abs(p['horizons'][-1]['error_s']),
                                        abs(p['actual_delay_s']))) if cohort else None
    result = {'minutes': MINUTES, 'summary': summary, 'paired_arrivals': pairs, 'lines': picks,
              'pooled': [median(abs(p['horizons'][i]['error_s']) for p in cohort) if cohort else None
                         for i in range(len(MINUTES))],
              'example': example, 'silver': json.loads((BASE / f'luzern_{stem}_silver_report.json').read_text())}
    (BASE / f'luzern_{stem}_results.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    print(json.dumps({**result, 'paired_arrivals': len(pairs)}, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    import sys

    main('--extended' in sys.argv)

from collections import Counter
from datetime import datetime, timedelta
import json
from statistics import median

from .luzern_pilot_match import BASE, DAY, MINUTES, actual_arrivals, history, make_pairs


def boundary(scheduled_local):
    scheduled = datetime.fromisoformat(scheduled_local)
    return DAY.replace(hour=8) <= scheduled < DAY.replace(hour=8) + timedelta(minutes=6)


def main():
    previous = json.loads((BASE / 'luzern_extended_results.json').read_text(encoding='utf-8'))
    actual = actual_arrivals(('luzern_pilot_public_arrivals.csv', 'luzern_extended_public_arrivals.csv'))
    groups = history(('luzern_pilot_silver_arrivals.parquet', 'luzern_extended_silver_arrivals.parquet',
                      'luzern_boundary_silver_arrivals.parquet'))
    pairs, public_counts, ambiguous = make_pairs(actual, groups)
    original = {(p['line'], p['platform'], p['scheduled_local']): p for p in previous['paired_arrivals']}
    matched = {(p['line'], p['platform'], p['scheduled_local']): p for p in pairs}
    assert {k: v for k, v in original.items() if not boundary(k[2])} == {
        k: v for k, v in matched.items() if not boundary(k[2])}
    picked = set(previous['lines'])
    gaps = [k for k, p in original.items() if k[0] in picked and not all(p['horizons'])]
    assert len(gaps) == 7 and all(boundary(k[2]) for k in gaps)
    restored = [k for k in gaps if k in matched and all(matched[k]['horizons'])]
    for key in restored:
        before, after = original[key], matched[key]
        assert before['istdaten_journey'] == after['istdaten_journey'] and before['gtfs_trip_id'] == after['gtfs_trip_id']
        for minute, old, new in zip(MINUTES, before['horizons'], after['horizons']):
            if old is not None:
                assert new == old
            else:
                effective = datetime.fromisoformat(new['captured_local'])
                assert effective <= datetime.fromisoformat(after['scheduled_local']) - timedelta(minutes=minute)
                assert effective < DAY.replace(hour=8)
    comparison = []
    for line in sorted(public_counts, key=int):
        included = [row for row in pairs if row['line'] == line]
        usable = [row for row in included if all(row['horizons'])]
        comparison.append({'line': line, 'real': public_counts[line], 'matched': len(included),
                           'ambiguous': ambiguous[line], 'all_five': len(usable),
                           'by_horizon': [sum(p['horizons'][i] is not None for p in included) for i in range(len(MINUTES))],
                           'median_abs_s': [median(abs(p['horizons'][i]['error_s']) for p in usable) if usable else None
                                            for i in range(len(MINUTES))]})
    plotted = [p for p in pairs if p['line'] in picked and all(p['horizons'])]
    previous.update(summary=comparison, paired_arrivals=pairs,
                    pooled=[median(abs(p['horizons'][i]['error_s']) for p in plotted) for i in range(len(MINUTES))],
                    boundary_report=json.loads((BASE / 'luzern_boundary_silver_report.json').read_text(encoding='utf-8')),
                    restored_count=len(restored), residual_count=len(gaps) - len(restored))
    (BASE / 'luzern_boundary_results.json').write_text(json.dumps(previous, ensure_ascii=False, indent=2), encoding='utf-8')
    print('Previously incomplete arrivals', [(line, time[11:16]) for line, _, time in gaps])
    print('Recovered arrivals', [(line, time[11:16]) for line, _, time in restored])
    print('Plotted', dict(Counter(row['line'] for row in plotted)), 'total', len(plotted))


if __name__ == '__main__':
    main()

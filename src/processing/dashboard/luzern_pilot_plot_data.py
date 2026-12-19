"""Prepare the final pilot's forecast range, actual and one-minute series for Tableau."""

from collections import Counter, defaultdict
import csv
from datetime import datetime
import json
from .settings import DATA_DIR

FIELDS = {
    'route': ('Bus route', 'text'),
    'series': ('Arrival series', 'text'),
    'segment': ('Series segment', 'text'),
    'point_order': ('Point order', 'big_int'),
    'scheduled': ('Scheduled arrival hour (CET)', 'double'),
    'delay': ('Arrival delay (s)', 'big_int'),
    'band': ('Prediction range (s)', 'big_int'),
    'arrival_label': ('Scheduled arrival', 'text'),
    'actual_delay': ('Actual arrival delay', 'big_int'),
    'forecast_1': ('1 min before', 'big_int'),
    'forecast_2': ('2 min before', 'big_int'),
    'forecast_3': ('3 min before', 'big_int'),
    'forecast_4': ('4 min before', 'big_int'),
    'forecast_5': ('5 min before', 'big_int'),
    'complete': ('Plotted arrivals', 'big_int'),
    'real': ('Ist-Daten REAL arrivals', 'big_int'),
}
ACTUAL, FORECAST, RANGE = 'Actual arrival', '1-min prediction', '5–1 min prediction range'


def make_rows(result):
    summary = {s['line']: s for s in result['summary']}
    groups = defaultdict(list)
    missing = defaultdict(set)
    for arrival in result['paired_arrivals']:
        route = arrival['line']
        if route not in result['lines']:
            continue
        scheduled = datetime.fromisoformat(arrival['scheduled_local']).replace(tzinfo=None)
        assert scheduled.date().isoformat() == '2026-11-25' and (7, 6) <= (scheduled.hour, scheduled.minute) < (10, 0)
        if not all(arrival['horizons']):
            missing[route].add(scheduled)
            continue
        assert all(h['age_s'] >= 0 for h in arrival['horizons'])
        forecasts = tuple(h['delay_s'] for h in reversed(arrival['horizons']))
        groups[route].append((scheduled, arrival['actual_delay_s'], forecasts))
    assert len(groups) == 5 and '2' in groups
    rows = []
    for route, arrivals in sorted(groups.items(), key=lambda item: int(item[0])):
        arrivals.sort()
        assert len(arrivals) == summary[route]['all_five']
        print('VBL', route, 'completed', len(arrivals), 'scheduled time collisions', len(arrivals) - len({a[0] for a in arrivals}), flush=True)
        segments = [[arrivals[0]]]
        for previous, point in zip(arrivals, arrivals[1:]):
            if any(previous[0] < at < point[0] for at in missing[route]):
                segments.append([])
            segments[-1].append(point)
        for segment, points in enumerate(segments):
            def add(series, order, point, delay, band):
                scheduled, actual, forecasts = point
                hour = scheduled.hour + scheduled.minute / 60 + scheduled.second / 3600
                rows.append((f'VBL {route}', series, str(segment), order, hour, delay, band,
                             scheduled.strftime('%H:%M'), actual, *forecasts,
                             len(arrivals), summary[route]['real']))

            for i, point in enumerate(points):
                add(ACTUAL, i, point, point[1], None)
                add(FORECAST, i, point, point[2][0], None)
            if len(points) > 1:
                for i, point in enumerate(points):
                    add(RANGE, i, point, None, min(point[2]))
                for i, point in enumerate(reversed(points), len(points)):
                    add(RANGE, i, point, None, max(point[2]))
    counts = Counter((row[0], row[1]) for row in rows)
    assert all(counts[f'VBL {route}', ACTUAL] == counts[f'VBL {route}', FORECAST] > 1 for route in groups)
    return rows



def main():
    report = json.loads((DATA_DIR / 'luzern_boundary_results.json').read_text(encoding='utf-8'))
    rows = make_rows(report)
    assert len(rows) == 720
    with (DATA_DIR / 'rq1_rt_arrival_prediction_pilot.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.writer(stream)
        writer.writerow(FIELDS)
        writer.writerows(rows)
    print(len(rows), 'plot rows')


if __name__ == '__main__':
    main()

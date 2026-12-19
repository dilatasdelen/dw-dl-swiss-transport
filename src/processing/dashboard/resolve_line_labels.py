"""Attach passenger-facing line labels to the final weather-comparison extract."""

from collections import defaultdict
import csv
import json
from .settings import DATA_DIR

DAYS = ('2026-11-21', '2026-11-25')


def collect_evidence():
    group_options = defaultdict(set)
    route_options = defaultdict(set)
    for day in DAYS:
        published = json.loads((DATA_DIR / f'line-evidence-{day}.json').read_text(encoding='utf-8'))
        for group, values in published['matches'].items():
            group_options[group].update((line, operator) for line, operator, _, _ in values)
        for route, values in published['route_matches'].items():
            route_options[route].update((line, operator) for line, operator, _, _ in values)
    return group_options, route_options


def resolve(group, route, group_options, route_options):
    options = group_options[group]
    method = 'Stop and line ID'
    if not options and len(route_options[route]) == 1:
        options = route_options[route]
        method = 'Line ID'
    if len(options) == 1:
        ((number, operator),) = options
        return f'{operator} {number}'.strip(), method
    return f'Line no. unavailable ({route})', 'Unavailable'


def main():
    group_options, route_options = collect_evidence()
    with (DATA_DIR / 'rq4_dashboard_rows.csv').open(encoding='utf-8-sig', newline='') as stream:
        rows = list(csv.DictReader(stream))
    for row in rows:
        assert row['route_namespace'] == 'istdaten_line'
        display, method = resolve(row['group_key'], row['route_key'], group_options, route_options)
        row['rank_label'] = f'{int(row["canton_time_rank"]):02d}  {row["stop_name"]} · {display}'
        row['line_label_method'] = method
    assert len(rows) == 7182 and len({row['group_key'] for row in rows}) == 2394
    with (DATA_DIR / 'rq4_dashboard_labeled.csv').open('w', encoding='utf-8-sig', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(len(rows), 'labeled RQ4 rows')


if __name__ == '__main__':
    main()

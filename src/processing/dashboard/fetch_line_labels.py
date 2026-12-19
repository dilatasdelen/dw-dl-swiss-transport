"""Read public Ist-Daten daily files to resolve the final RQ4 passenger-facing line labels."""
import argparse
import csv
import gzip
import io
import json
import re
from collections import defaultdict
from urllib.request import Request, urlopen

import pandas as pd

from .settings import DATA_DIR

WORK = DATA_DIR
DATASET = 'https://data.opentransportdata.swiss/dataset/2091d9b2-8012-4d70-bf90-214ee6a9b458/resource/'
FILES = {
    '2026-11-25': '85863f2d-d308-4058-b8c8-785676f60176',
    '2026-11-21': 'ad3847e2-2df5-4eba-8408-c28eedfa83a7',
}
REQUIRED = ['LINIEN_ID', 'LINIEN_TEXT', 'BETREIBER_ABK', 'PRODUKT_ID',
            'VERKEHRSMITTEL_TEXT', 'BPUIC', 'HALTESTELLEN_NAME']


def stop_identifiers(stop_id):
    parts = stop_id.casefold().split(':')
    yield stop_id.casefold()
    if parts[:3] == ['ch', '1', 'sloid'] and len(parts) >= 4 and re.fullmatch(r'\d{5}', parts[3]):
        yield ':'.join(parts[:4])
        yield '85' + parts[3]


def find_labels(day, targets):
    url = f'{DATASET}{FILES[day]}/download/{day}_istdaten.csv'
    request = Request(url, headers={'User-Agent': 'HSLU Tableau analysis (public data)', 'Accept-Encoding': 'gzip'})
    result = defaultdict(set)
    route_matches = defaultdict(set)
    with urlopen(request, timeout=45) as download:
        print(day, download.headers.get('Content-Length'), flush=True)
        stream = gzip.GzipFile(fileobj=download) if download.headers.get('Content-Encoding') == 'gzip' else download
        raw = io.TextIOWrapper(stream, encoding='utf-8-sig', newline='')
        header = raw.readline()
        sep = ';' if header.count(';') > header.count(',') else ','
        columns = next(csv.reader([header], delimiter=sep))
        use = REQUIRED + (['SLOID'] if 'SLOID' in columns else [])
        assert set(use) <= set(columns), columns
        for chunk in pd.read_csv(raw, sep=sep, header=None, names=columns, usecols=use,
                                 dtype=str, keep_default_na=False, chunksize=200_000):
            found = chunk.loc[chunk['LINIEN_ID'].isin(targets) & chunk['LINIEN_TEXT'].ne(''), use].drop_duplicates()
            for route, line, operator, product, mode, stop, stop_name, *sloid in found.itertuples(index=False, name=None):
                if not line.strip():
                    continue
                display = (line.strip(), operator.strip(), product.strip(), mode.strip())
                route_matches[route].add(display)
                keys = {stop.casefold(), *stop_identifiers(stop), *(v.casefold() for v in sloid if v)}
                if re.fullmatch(r'85\d{7}', stop):
                    keys.add(stop[:7])
                for group in set().union(*(targets[route][key] for key in keys), targets[route][stop_name.strip().casefold()]):
                    result[group].add(display)
    return {'day': day, 'source': url,
            'matches': {key: sorted(values) for key, values in sorted(result.items())},
            'route_matches': {key: sorted(values) for key, values in sorted(route_matches.items())}}


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('day', choices=FILES)
    day = parser.parse_args().day
    targets = defaultdict(lambda: defaultdict(set))
    with (WORK / 'rq4_full_for_extract.csv').open(encoding='utf-8-sig', newline='') as source:
        for row in csv.DictReader(source):
            for stop in (*stop_identifiers(row['stop_id']), row['stop_name'].strip().casefold()):
                if stop:
                    targets[row['route_key']][stop].add(row['group_key'])
    result = find_labels(day, targets)
    (WORK / f'line-evidence-{day}.json').write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding='utf-8')
    print(day, len(result['matches']), len(result['route_matches']), flush=True)


if __name__ == '__main__':
    main()

"""Extract the published Ist-Daten arrival records for the Luzern pilot."""
import gzip
import io
import sys
from urllib.request import Request, urlopen

import pandas as pd

from .settings import DATA_DIR


URL = ('https://data.opentransportdata.swiss/dataset/2091d9b2-8012-4d70-bf90-214ee6a9b458/resource/'
       '85863f2d-d308-4058-b8c8-785676f60176/download/2026-11-25_istdaten.csv')
FIELDS = ['BETRIEBSTAG', 'FAHRT_BEZEICHNER', 'BETREIBER_ABK', 'PRODUKT_ID', 'LINIEN_ID',
          'LINIEN_TEXT', 'BPUIC', 'HALTESTELLEN_NAME', 'ANKUNFTSZEIT', 'AN_PROGNOSE',
          'AN_PROGNOSE_STATUS', 'FAELLT_AUS_TF', 'DURCHFAHRT_TF']


def main():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    extended = '--extended' in sys.argv
    start, end = ('08:00', '10:00') if extended else ('07:06', '08:00')
    matches = []
    request = Request(URL, headers={'User-Agent': 'HSLU public transit coursework', 'Accept-Encoding': 'gzip'})
    with urlopen(request, timeout=45) as answer:
        stream = gzip.GzipFile(fileobj=answer) if answer.headers.get('Content-Encoding') == 'gzip' else answer
        raw = io.TextIOWrapper(stream, encoding='utf-8-sig', newline='')
        header = raw.readline().strip()
        sep = ';' if header.count(';') > header.count(',') else ','
        fields = header.split(sep)
        cols = FIELDS + (['SLOID'] if 'SLOID' in fields else [])
        for chunk in pd.read_csv(raw, sep=sep, names=fields, header=None, usecols=cols,
                                 dtype=str, keep_default_na=False, chunksize=200_000):
            stop = (chunk['BPUIC'].str.match(r'^(8508450(?:\d{2})?|ch:1:sloid:8450(?::.*)?)$')
                    | chunk['HALTESTELLEN_NAME'].str.strip().str.casefold().eq('luzern, bahnhof'))
            if 'SLOID' in chunk:
                stop |= chunk['SLOID'].str.match(r'^ch:1:sloid:8450(?::|$)')
            clock = chunk['ANKUNFTSZEIT'].str.slice(11, 16)
            matches.append(chunk.loc[stop & clock.ge(start) & clock.lt(end)])
    subset = pd.concat(matches, ignore_index=True).drop_duplicates()
    assert len(subset) > 0, 'No public Luzern stop records in the selected hour'
    out = DATA_DIR / ('luzern_extended_public_arrivals.csv' if extended else 'luzern_pilot_public_arrivals.csv')
    subset.to_csv(out, index=False, encoding='utf-8')
    print(f'{len(subset)} scheduled stop records from the public file', flush=True)
    print(subset.groupby(['BETREIBER_ABK', 'LINIEN_TEXT', 'AN_PROGNOSE_STATUS']).size().to_string(), flush=True)


if __name__ == '__main__':
    main()

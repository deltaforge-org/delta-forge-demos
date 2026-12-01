"""The asserted values of this demo, from GDAL (through rasterio), tifffile and DuckDB.

    pip install rasterio tifffile imagecodecs duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

GDAL reads the pixels of the files this demo ships, tifffile their tags and the sheets of the file that
has several, and DuckDB answers the questions of queries.sql over what they read.
"""
import glob
import os
import re
import sys

import duckdb
import numpy as np
import pandas as pd
import rasterio
import tifffile

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def frame(array, name, directory=0):
    row, col = np.mgrid[0:array.shape[0], 0:array.shape[1]]
    return pd.DataFrame({'directory_index': directory, 'pixel_row': row.ravel().astype('int32'),
                         'pixel_column': col.ravel().astype('int32'), 'band_1': array.ravel(), 'df_file_name': name})


def pixels(path):
    with rasterio.open(path) as f:
        out = frame(f.read(1), os.path.basename(path))
        out['x'], out['y'] = rasterio.transform.xy(f.transform, out.pixel_row.to_numpy(), out.pixel_column.to_numpy())
        return out


def describe(path):
    with tifffile.TiffFile(path) as t, rasterio.open(path) as f:
        page = t.pages[0]
        return (os.path.basename(path), page.imagewidth, page.imagelength, int(page.compression), page.bitspersample,
                page.tilewidth if page.is_tiled else None, f.crs.to_epsg(), f.transform.a, f.transform.c, f.transform.f)


def tables(db):
    for name in ('lossless', 'bounded', 'photograph', 'drawings'):
        found = pd.concat([pixels(p) for p in sorted(glob.glob(os.path.join(DATA, name, '*.tif')))])
        db.execute('CREATE TABLE map_archive.%s AS SELECT * FROM found' % name)
    images = pd.DataFrame([describe(p) for p in sorted(glob.glob(os.path.join(DATA, 'lossless', '*.tif')))],
                          columns=['df_file_name', 'width', 'height', 'compression', 'bits_per_sample', 'tile_width', 'epsg',
                                   'pixel_scale_x', 'origin_x', 'origin_y'])
    db.execute('CREATE TABLE map_archive.images AS SELECT * FROM images')
    path = os.path.join(DATA, 'sheets', 'three_sheets.tif')
    with tifffile.TiffFile(path) as t:
        sheets = pd.concat([frame(p.asarray(), 'three_sheets.tif', n) for n, p in enumerate(t.pages)])
    db.execute('CREATE TABLE map_archive.sheets AS SELECT * FROM sheets')
    db.execute('CREATE TABLE map_archive.second AS SELECT * FROM sheets WHERE directory_index = 1')


# What follows asks DuckDB the questions of queries.sql, and holds its answers against the assertions.

def statements(path):
    """The statements of a script, without its comments. No text in one has a semicolon in it."""
    with open(path, encoding='utf-8') as f:
        bare = '\n'.join(line for line in f.read().splitlines() if not line.lstrip().startswith('--'))
    return [s.strip() for s in bare.replace('{{zone_name}}.', '').split(';') if s.strip()]


def split(statement):
    """(assertions, SQL) of one statement."""
    at = re.search(r'(?m)^(SELECT|WITH|INSERT|MERGE|UPDATE|DELETE)\b', statement)
    parts = re.split(r'(?m)^ASSERT\s+', statement[:at.start()])
    return [' '.join(p.split()) for p in parts if p.strip()], statement[at.start():]


def literal(text):
    if text.startswith("'"):
        return text[1:-1].replace("''", "'")
    return None if text.upper() == 'NULL' else float(text)


def same(found, wanted):
    if found is None or found != found:
        return wanted is None
    if isinstance(wanted, float):
        return abs(float(found) - wanted) <= 1e-9 * max(1.0, abs(wanted))
    return wanted is not None and str(found) == wanted


LITERAL = r"(?:'(?:[^']|'')*'|[^\s,()]+)"


def holds(assertion, columns, rows):
    m = re.fullmatch(r'ROW_COUNT = (\d+)', assertion)
    if m:
        return len(rows) == int(m.group(1))
    m = re.fullmatch(r'VALUE (\w+) (?:= (%s)|IS (NOT )?NULL)(?: WHERE (\w+) = (%s))?' % (LITERAL, LITERAL), assertion)
    if m:
        column, value, is_not, key, key_value = m.groups()
        if key:
            rows = [r for r in rows if same(r[columns.index(key)], literal(key_value))]
        found = [r[columns.index(column)] for r in rows]
        if value is None:
            return bool(found) and all((v is None or v != v) != bool(is_not) for v in found)
        return bool(found) and all(same(v, literal(value)) for v in found)
    m = re.fullmatch(r'RESULT SET INCLUDES (.*)', assertion)
    wanted = [[literal(v) for v in re.findall(LITERAL, r)] for r in re.findall(r"\(((?:'(?:[^']|'')*'|[^()'])*)\)", m.group(1))]
    return bool(wanted) and all(any(len(w) == len(r) and all(map(same, r, w)) for r in rows) for w in wanted)


def prove(tables):
    sys.stdout.reconfigure(encoding='utf-8')
    db = duckdb.connect()
    for s in statements(os.path.join(HERE, 'setup.sql')):
        m = re.match(r'CREATE SCHEMA IF NOT EXISTS (\w+)', s)
        if m:
            db.execute('CREATE SCHEMA ' + m.group(1))
        m = re.match(r'CREATE DELTA TABLE IF NOT EXISTS (.*?)\s*LOCATION', s, re.S)
        if m:
            db.execute('CREATE TABLE ' + m.group(1))
    tables(db)
    checked, wrong = 0, 0
    for s in statements(os.path.join(HERE, 'queries.sql')):
        assertions, sql = split(s)
        result = db.execute(sql)
        columns, rows = [c[0] for c in result.description], result.fetchall()
        if '--print' in sys.argv:
            print('\n' + sql + '\n', columns, *rows[:40], sep='\n')
        for a in assertions:
            checked += 1
            if not holds(a, columns, rows):
                wrong += 1
                print('DOES NOT HOLD:', a)
    print('%d assertions, %d of them do not hold' % (checked, wrong))
    sys.exit(1 if wrong or not checked else 0)


if __name__ == '__main__':
    prove(tables)

"""The asserted values of this demo, from lasio, dlisio, seismic-zfp, pyshp, xtgeo and DuckDB.

    pip install lasio dlisio seismic-zfp pyshp shapely xtgeo duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

Each library reads the files of its own format, DuckDB answers the questions of queries.sql over what they read.
"""
import glob
import logging
import os
import re
import sys
import warnings

import dlisio
import duckdb
import lasio
import numpy as np
import pandas as pd
import seismic_zfp
import shapefile
import xtgeo
from shapely.geometry import shape

warnings.filterwarnings('ignore')
logging.disable(logging.CRITICAL)
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def log(path):
    las = lasio.read(path)
    frame = pd.DataFrame({'dept': las.index, 'gr': las['GR'], 'rhob': las['RHOB'], 'df_file_name': os.path.basename(path)})
    frame = frame.astype({'gr': 'Float64', 'rhob': 'Float64'})
    for key in ('WELL', 'FLD', 'COMP'):
        frame['w_' + key.lower()] = str(las.well[key].value)
    for key in ('BHT', 'RMF', 'MUD'):
        frame['p_' + key.lower()] = str(las.params[key].value)
    return frame


def passes():
    with dlisio.dlis.load(os.path.join(DATA, 'passes', 'NH-21_run2.dlis')) as files:
        for f in files:
            for frame in f.frames:
                curves = frame.curves()
                yield frame.copynumber, pd.DataFrame({'tdep': curves['TDEP'].astype('f8'), 'gr': curves['GR'].astype('f4')})


def cube():
    out = []
    with seismic_zfp.open(os.path.join(DATA, 'cube', 'isbre_near.sgz')) as f:
        for n in range(f.tracecount):
            h, trace = f.header[n], f.trace[n]
            out.append(pd.DataFrame({'inline': int(h[189]), 'crossline': int(h[193]), 'cdp_x': int(h[181]), 'cdp_y': int(h[185]),
                                     'sample_index': np.arange(len(trace)), 'z': np.array(f.samples, 'f8'), 'amplitude': trace}))
    return pd.concat(out)


def licences():
    with shapefile.Reader(os.path.join(DATA, 'outlines', 'licences')) as r:
        return pd.DataFrame([{'record_index': n, 'geometry': shape(s.shape.__geo_interface__).wkb,
                              **{k.lower(): str(v) for k, v in s.record.as_dict().items()}} for n, s in enumerate(r.iterShapeRecords())])


def properties():
    grid = xtgeo.create_box_grid((8, 6, 5))
    path = os.path.join(DATA, 'properties', 'isbre_props.grdecl')
    found = {n.lower(): xtgeo.gridproperty_from_file(path, fformat='grdecl', name=n, grid=grid).values for n in ('PORO', 'NTG')}
    k, j, i = np.meshgrid(np.arange(5), np.arange(6), np.arange(8), indexing='ij')
    return pd.DataFrame({'cell_index': np.arange(240), 'i': i.ravel(), 'j': j.ravel(), 'k': k.ravel(),
                         **{n: v.transpose(2, 1, 0).ravel().astype(float) for n, v in found.items()}})


def tables(db):
    paths = sorted(glob.glob(os.path.join(DATA, 'logs', '**', '*.las'), recursive=True))
    everything = pd.concat([log(p) for p in paths])
    two = dict(passes())
    whole = cube()
    outlines = licences()
    made = {'logs': everything, 'logs_here': everything[everything.df_file_name.isin([os.path.basename(p) for p in glob.glob(os.path.join(DATA, 'logs', '*.las'))])],
            'logs_bare': everything[['dept', 'gr', 'rhob', 'df_file_name']], 'first_pass': two[0], 'second_pass': two[1],
            'cube': whole, 'cube_bare': whole.drop(columns=['cdp_x', 'cdp_y']), 'licences': outlines,
            'outlines': outlines[['record_index', 'geometry']], 'properties': properties()}
    for name, frame in made.items():
        db.execute('CREATE TABLE data_exchange.%s AS SELECT * FROM frame' % name)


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

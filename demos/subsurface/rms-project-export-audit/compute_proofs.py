"""The asserted values of this demo, from roffio and xtgeo (Equinor) and DuckDB.

    pip install roffio xtgeo duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

xtgeo reads the wells, the surfaces and each parameter, roffio the parameters as they are written, and
DuckDB answers the questions of queries.sql over what they read. xtgeo turns the layers of a parameter
over, so its arrays are turned back to the order of the file.
"""
import glob
import os
import re
import sys
import warnings

import duckdb
import numpy as np
import pandas as pd
import roffio
import xtgeo

warnings.filterwarnings('ignore')
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def parameters(path):
    """(undefined as NULL by xtgeo, undefined as it is written by roffio)."""
    first = xtgeo.gridproperty_from_file(path, fformat='roff', name='PORO')
    nx, ny, nz = first.values.shape
    i, j, k = np.meshgrid(np.arange(nx), np.arange(ny), np.arange(nz), indexing='ij')
    place = {'cell_index': np.arange(nx * ny * nz), 'i': i.ravel(), 'j': j.ravel(), 'k': k.ravel()}
    blank, raw = dict(place), dict(place)
    for tag in roffio.read(path)['parameter']:
        name = tag['name']
        found = xtgeo.gridproperty_from_file(path, fformat='roff', name=name)
        values = found.values[:, :, ::-1].ravel()
        is_discrete = bool(found.codes)
        blank[name.lower()] = pd.array([None if np.ma.is_masked(v) else (int(v) if is_discrete else float(v)) for v in values],
                                       dtype='Int32' if is_discrete else 'Float64')
        raw[name.lower()] = np.asarray(tag['data'])
        if is_discrete:
            labels = {int(c): str(n) for c, n in found.codes.items()}
            blank[name.lower() + '_label'] = [None if np.ma.is_masked(v) else labels[int(v)] for v in values]
    return pd.DataFrame(blank), pd.DataFrame(raw)


def well(path):
    found = xtgeo.well_from_file(path)
    frame = found.get_dataframe().rename(columns=str.lower).rename(columns={'mdepth': 'm_depth'})
    for log in ('zone', 'facies'):
        records = found.get_logrecord({'zone': 'Zone', 'facies': 'Facies'}[log])
        frame[log + '_label'] = [None if pd.isna(v) else records[int(v)] for v in frame[log]]
    frame['well_name'], frame['well_x'], frame['well_y'], frame['well_rkb'] = found.name, found.xpos, found.ypos, found.rkb
    frame['df_file_name'] = os.path.basename(path)
    return frame


def surface(path, fformat, undefined=None):
    found = xtgeo.surface_from_file(path, fformat=fformat)
    x, y = found.get_xy_values()
    frame = pd.DataFrame({'x': x.filled(np.nan).ravel(), 'y': y.filled(np.nan).ravel(), 'value': found.values.filled(np.nan).ravel()})
    frame = frame[frame.value.notna()]
    return frame if undefined is None else frame[frame.value < undefined]


def tables(db):
    blank, raw = parameters(os.path.join(DATA, 'parameters', '2026-06-01_project.roff'))
    wells = pd.concat([well(p) for p in sorted(glob.glob(os.path.join(DATA, 'wells', '*')))])
    two = wells[['df_file_name', 'x_utme', 'y_utmn', 'z_tvdss', 'phit', 'zone']].fillna(-999.0)
    foreign = os.path.join(DATA, 'foreign', 'base_reservoir.irap')
    made = {'parameters': blank, 'porosity': blank, 'as_written': raw, 'wells': wells, 'wells_two_logs': two,
            'wells_prefixed': wells.rename(columns=lambda c: c.replace('well_', 'head_')),
            'top': surface(os.path.join(DATA, 'renamed', 'top_reservoir.map'), 'irap_binary'),
            'base_as_is': surface(foreign, 'irap_ascii'), 'base': surface(foreign, 'irap_ascii', 99999.0)}
    for name, frame in made.items():
        db.execute('CREATE TABLE project_audit.%s AS SELECT * FROM frame' % name)
    for log in ('zone', 'facies'):
        db.execute('ALTER TABLE project_audit.wells ALTER %s TYPE INTEGER' % log)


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

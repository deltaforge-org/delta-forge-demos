"""The asserted values of this demo, from OpenVDS (the format's reference implementation) and DuckDB.

    pip install openvds duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

OpenVDS decompresses the files this demo ships, DuckDB answers the questions of queries.sql over what came out.
"""
import glob
import os
import re
import sys

import duckdb
import numpy as np
import openvds
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))


def read(path):
    """Every value, with the annotated coordinate of each axis."""
    handle = openvds.open(openvds.VDSFileOpenOptions(path.replace(os.sep, '/')))
    layout, manager = openvds.getLayout(handle), openvds.getAccessManager(handle)
    sizes = [layout.getDimensionNumSamples(d) for d in range(3)]
    coords = [np.linspace(layout.getDimensionMin(d), layout.getDimensionMax(d), sizes[d]) for d in range(3)]
    request = manager.requestVolumeSubset((0, 0, 0), tuple(sizes), dimensionsND=openvds.DimensionsND.Dimensions_012,
                                          lod=0, channel=0, format=openvds.VolumeDataFormat.Format_R32)
    data = np.array(request.data, np.float32)
    openvds.close(handle)
    i, x, k = np.meshgrid(np.rint(coords[2]).astype('int32'), np.rint(coords[1]).astype('int32'),
                          np.arange(sizes[0], dtype='int32'), indexing='ij')
    return pd.DataFrame({'df_file_name': os.path.basename(path), 'inline': i.ravel(), 'crossline': x.ravel(),
                         'sample_index': k.ravel(), 'z': coords[0][k.ravel()], 'amplitude': data})


def tables(db):
    for name in ('cube', 'fold'):
        frame = pd.concat([read(p) for p in sorted(glob.glob(os.path.join(HERE, 'data', name, '*.vds')))])
        db.execute('CREATE TABLE tolerance_ladder.%s AS SELECT * FROM frame' % name)
    db.execute('''CREATE TABLE tolerance_ladder.traces AS SELECT df_file_name, "inline", crossline,
        LIST(amplitude ORDER BY sample_index) AS samples FROM tolerance_ladder.cube GROUP BY ALL''')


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

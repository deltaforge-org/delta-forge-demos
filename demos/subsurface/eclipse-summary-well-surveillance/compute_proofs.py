"""The asserted values of this demo, from resfo (Equinor's reader of ECLIPSE output) and DuckDB.

    pip install resfo duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

resfo reads the files this demo ships, DuckDB answers the questions of queries.sql over what it read.
"""
import glob
import os
import re
import sys

import duckdb
import numpy as np
import pandas as pd
import resfo

HERE = os.path.dirname(os.path.abspath(__file__))
KINDS = {np.int32: 'INTE', np.float32: 'REAL', np.float64: 'DOUB', np.bool_: 'LOGI'}


def rows(path):
    """One row an element, of every array that resfo reads to its end."""
    seen = {}
    arrays = resfo.lazy_read(path)
    while True:
        try:
            entry = next(arrays)
            keyword, array = entry.read_keyword().strip(), entry.read_array()
        except (StopIteration, resfo.ResfoParsingError):
            return
        if isinstance(array, resfo.types.MessType):
            continue
        seen[keyword] = seen.get(keyword, -1) + 1
        is_text = array.dtype.kind in 'SUO'
        kind = 'CHAR' if is_text else KINDS[array.dtype.newbyteorder('=').type]
        for at, v in enumerate(array):
            yield (keyword, seen[keyword], at, kind, None if is_text else float(v),
                   (v.decode() if isinstance(v, bytes) else str(v)).strip() if is_text else None, os.path.basename(path))


def tables(db):
    for name, folder in [('spec', 'spec'), ('summary', 'unified'), ('by_report', 'steps'), ('rft', 'rft'), ('running', 'running')]:
        found = [r for p in sorted(glob.glob(os.path.join(HERE, 'data', folder, '*'))) for r in rows(p)]
        frame = pd.DataFrame(found, columns=['keyword', 'occurrence', 'element_index', 'element_type', 'value', 'text', 'df_file_name'])
        frame = frame.astype({'occurrence': 'int32', 'element_index': 'int32'})
        if name == 'summary':
            frame = frame[frame.keyword.isin(['PARAMS', 'MINISTEP'])]
        db.execute('CREATE TABLE well_surveillance.%s AS SELECT * FROM frame' % name)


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

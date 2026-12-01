"""The asserted values of this demo, from Python's CSV reader, python-ags4 and DuckDB.

    pip install python-ags4 duckdb pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

No open reader of AGS3 is known. Its rows are comma-separated and quoted, so Python's CSV reader takes them
apart, and what is left is which group a row is in. python-ags4 reads the AGS4. DuckDB answers the questions
of queries.sql over both.
"""
import csv
import os
import re
import sys

import duckdb
import pandas as pd
from python_ags4 import AGS4

HERE = os.path.dirname(os.path.abspath(__file__))
OLD = os.path.join(HERE, 'data', 'ags3', '1998_pier_4.ags')
NEW = os.path.join(HERE, 'data', 'ags4', '2026_pier_4.ags')


def old():
    """{group: (headings, units, rows)} of the AGS3 file."""
    groups, name = {}, None
    with open(OLD, newline='', encoding='ascii') as f:
        for row in csv.reader(f):
            if not row:
                continue
            if row[0].startswith('**'):
                name = row[0].lstrip('*?')
                groups[name] = ([], [], [])
            elif row[0].startswith('*'):
                groups[name][0].extend(h.lstrip('*?') for h in row)
            elif row[0] == '<UNITS>':
                groups[name][1].extend([''] + row[1:])
            elif row[0] == '<CONT>':
                last = groups[name][2][-1]
                groups[name][2][-1] = [a + b for a, b in zip(last, [''] + row[1:])]
            else:
                groups[name][2].append(row)
    return groups


def tables(db):
    groups = old()
    long_form = [(name, n, h, u or None, v or None) for name, (headings, units, rows) in groups.items()
                 for n, row in enumerate(rows) for h, u, v in zip(headings, units, row)]
    archive = pd.DataFrame(long_form, columns=['group', 'row_index', 'heading', 'unit', 'text'])
    db.execute('CREATE TABLE ags_migration.archive AS SELECT *, TRY_CAST("text" AS DOUBLE) AS value FROM archive')
    for table, name in [('old_holes', 'HOLE'), ('old_strata', 'GEOL'), ('old_tests', 'ISPT'), ('old_piles', 'PILE')]:
        headings, _, rows = groups[name]
        frame = pd.DataFrame([[v or None for v in r] for r in rows], columns=[h.lower() for h in headings])
        frame['df_file_name'] = os.path.basename(OLD)
        db.execute('CREATE TABLE ags_migration.%s AS SELECT * FROM frame' % table)
    found, _ = AGS4.AGS4_to_dataframe(NEW)
    for table, name in [('new_locations', 'LOCA'), ('new_strata', 'GEOL'), ('new_tests', 'ISPT')]:
        frame = found[name]
        frame = frame[frame.HEADING == 'DATA'].drop(columns='HEADING').rename(columns=str.lower)
        frame = frame.astype(object).where(frame != '', None)
        db.execute('CREATE TABLE ags_migration.%s AS SELECT * FROM frame' % table)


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

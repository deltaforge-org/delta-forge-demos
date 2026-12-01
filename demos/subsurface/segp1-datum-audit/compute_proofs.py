"""The asserted values of this demo, from PROJ (through pyproj) and DuckDB.

    pip install pyproj duckdb
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

DuckDB cuts the records of the files this demo ships into the columns of the SEG's 1983 paper and answers
the questions of queries.sql over them. No open reader of SEG-P1 is maintained. What shows that the columns
are the right ones is not DuckDB but PROJ: the angles and the map coordinates of all 516 records, which are
in columns of their own, are one another's to less than a metre, and that is checked here as well.
"""
import os
import re
import sys

import duckdb
from pyproj import Proj

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data').replace(os.sep, '/')

ANGLE = '''((CAST(SUBSTR({c}, 1, {d}) AS DOUBLE) + COALESCE(TRY_CAST(SUBSTR({c}, {d} + 1, 2) AS DOUBLE), 0) / 60
    + CAST(SUBSTR({c}, {d} + 3, 4) AS DOUBLE) / 360000) * CASE WHEN RIGHT({c}, 1) IN ('S', 'W') THEN -1 ELSE 1 END)'''


def tables(db):
    db.execute('''CREATE TABLE lines AS SELECT parse_filename(filename) AS df_file_name,
        UNNEST(string_split(replace(content, chr(13), ''), chr(10))) AS line,
        generate_subscripts(string_split(content, chr(10)), 1) AS line_number FROM read_text('%s/navigation/*.seg')''' % DATA)
    db.execute('''CREATE TABLE datum_audit.positions AS SELECT df_file_name, TRIM(SUBSTR(line, 2, 16)) AS line_name,
        CAST(SUBSTR(line, 18, 8) AS INTEGER) AS point_number, %s AS latitude, %s AS longitude,
        CAST(SUBSTR(line, 46, 8) AS DOUBLE) AS easting, CAST(SUBSTR(line, 54, 8) AS DOUBLE) AS northing
        FROM (SELECT *, SUBSTR(line, 27, 9) AS lat, SUBSTR(line, 36, 10) AS lon FROM lines WHERE line_number > 20 AND TRIM(line) <> '')'''
               % (ANGLE.format(c='lat', d=2), ANGLE.format(c='lon', d=3)))
    db.execute('CREATE TABLE datum_audit.stated AS FROM datum_audit.positions')
    db.execute('''CREATE TABLE datum_audit.headers AS SELECT df_file_name, line_number, TRIM(line) AS value FROM lines
        WHERE line_number <= 20 AND TRIM(line) NOT IN ('', 'H')''')
    db.execute("CREATE TABLE datum_audit.reference AS FROM read_csv('%s/reference/*.csv', all_varchar = true)" % DATA)
    utm = Proj(proj='utm', zone=18, ellps='clrk66')
    for lat, lon, e, n in db.execute('SELECT latitude, longitude, easting, northing FROM datum_audit.positions').fetchall():
        x, y = utm(lon, lat)
        assert ((x - e) ** 2 + (y - n) ** 2) ** 0.5 < 1.0, (lat, lon, e, n, x, y)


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

"""The asserted values of this demo, from DuckDB and PROJ (through pyproj).

    pip install duckdb pyproj
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

The records of the IOGP formats are fields between commas and the standards number them. DuckDB takes the
fields of those numbers and answers the questions of queries.sql over them. No open reader of the formats
is known. Each post-plot record has its place on the map and as an angle, in fields of their own, and PROJ
is asked whether they are one place.
"""
import glob
import os
import re
import sys

import duckdb
from pyproj import Transformer

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data').replace(os.sep, '/')


def tables(db):
    for folder in ('postplot', 'raw', 'grid', 'wrong_header'):
        db.execute('''CREATE TABLE %s AS SELECT file, line, n, string_split(line, ',') AS f FROM (
            SELECT parse_filename(filename) AS file, UNNEST(string_split(content, chr(10))) AS line,
                   generate_subscripts(string_split(content, chr(10)), 1) AS n FROM read_text('%s/%s/*')) WHERE TRIM(line) <> \'\''''
                   % (folder, DATA, folder))
    db.execute('''CREATE VIEW positions AS SELECT file AS df_file_name, f[1] AS record_type, f[3] AS line_name,
        CAST(f[5] AS INTEGER) AS point_number, f[10] AS object_name, CAST(f[13] AS DOUBLE) AS easting,
        CAST(f[14] AS DOUBLE) AS northing, CAST(f[16] AS DOUBLE) AS latitude, CAST(f[17] AS DOUBLE) AS longitude,
        f[11] AS object_number, CAST(f[7] AS INTEGER) AS index_number, CAST(f[22] AS DOUBLE) AS error_semi_major,
        CAST(f[23] AS DOUBLE) AS error_semi_minor, CAST(f[24] AS DOUBLE) AS error_azimuth, CAST(f[25] AS DOUBLE) AS error_vertical
        FROM postplot WHERE f[1] IN ('S1', 'P1')''')
    db.execute("CREATE TABLE survey_exchange.sources AS FROM positions WHERE record_type = 'S1'")
    db.execute("CREATE TABLE survey_exchange.nodes AS FROM positions WHERE record_type = 'P1'")
    db.execute('''CREATE TABLE survey_exchange.postplot_notes AS SELECT n AS line_number, array_to_string(f[1:4], ',') AS record,
        f[5] AS description, array_to_string(f[6:], ',') AS value FROM postplot WHERE f[1] IN ('HC', 'H1')''')
    # Of P2/11 every field from the fifth on is a row.
    db.execute('''CREATE VIEW fields AS SELECT f[1] AS record_class, array_to_string(f[1:4], ',') AS record_tag,
        ROW_NUMBER() OVER (PARTITION BY array_to_string(f[1:4], ',') ORDER BY n) - 1 AS occurrence, f, n FROM raw''')
    db.execute('''CREATE VIEW long AS SELECT record_class, record_tag, occurrence, i AS field_number, NULLIF(TRIM(f[i]), '') AS text,
        TRY_CAST(TRIM(f[i]) AS DOUBLE) AS value, n AS line FROM fields, LATERAL (SELECT UNNEST(range(5, len(f) + 1)) AS i)''')
    db.execute("CREATE TABLE survey_exchange.header AS FROM long WHERE record_class IN ('HC', 'H2')")
    db.execute("CREATE TABLE survey_exchange.observations AS FROM long WHERE record_class IN ('E2', 'T2')")
    grid = '''SELECT f[1] AS record_type, CAST(f[4] AS DOUBLE) AS {0}_1, CAST(f[5] AS DOUBLE) AS {0}_2, CAST(f[7] AS DOUBLE) AS {1}_1,
        CAST(f[8] AS DOUBLE) AS {1}_2 FROM {2} WHERE f[1] = 'B6\''''
    named = 'SELECT record_type, bin_1 AS bin_i, bin_2 AS bin_j, map_1 AS easting, map_2 AS northing FROM (%s)'
    db.execute('CREATE TABLE survey_exchange.bin_nodes AS ' + named % grid.format('bin', 'map', 'grid'))
    db.execute('CREATE TABLE survey_exchange.as_declared AS ' + named % grid.format('map', 'bin', 'wrong_header'))
    db.execute('CREATE TABLE survey_exchange.corrected AS ' + named % grid.format('bin', 'map', 'wrong_header'))
    db.execute('''CREATE TABLE survey_exchange.perimeter AS SELECT CAST(f[5] AS INTEGER) AS point_number, CAST(f[7] AS DOUBLE) AS bin_i,
        CAST(f[8] AS DOUBLE) AS bin_j, CAST(f[10] AS DOUBLE) AS easting, CAST(f[11] AS DOUBLE) AS northing FROM grid WHERE f[1] = 'M6\'''')
    utm = Transformer.from_crs('EPSG:4326', 'EPSG:32631', always_xy=True)
    for lat, lon, e, n in db.execute('SELECT latitude, longitude, easting, northing FROM positions').fetchall():
        x, y = utm.transform(lon, lat)
        assert max(abs(x - e), abs(y - n)) < 0.02, (lat, lon, e, n, x, y)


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

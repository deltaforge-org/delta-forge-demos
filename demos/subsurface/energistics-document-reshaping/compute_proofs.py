"""The asserted values of this demo, from libxml2 (through lxml), Python's JSON reader and DuckDB.

    pip install lxml duckdb pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

libxml2 takes the XML documents this demo ships apart and Python's JSON reader the GeoJSON. DuckDB answers the
questions of queries.sql over what they read, under the names a column has by its place in the document.
"""
import json
import os
import re
import sys

import duckdb
import pandas as pd
from lxml import etree

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def tree(*path):
    return etree.parse(os.path.join(DATA, *path)).getroot()


def local(element):
    return etree.QName(element).localname


def found(root, name):
    return [e for e in root.iter() if isinstance(e.tag, str) and local(e) == name]


def text(element, name):
    for e in element:
        if local(e) == name:
            return e.text
    return None


def whole(element):
    """An element as JSON: its attributes, and its children by their names."""
    out = dict(element.attrib)
    for e in element:
        out[local(e)] = e.text
        out.update({'%s_%s' % (local(e), k): v for k, v in e.attrib.items()})
    return out


def tables(db):
    root = tree('tubulars', '2026-06-11_bha.xml')
    one, c = 'tubulars_tubular_', 'tubulars_tubular_tubular_component_'
    assemblies, parts = [], []
    for t in found(root, 'tubular'):
        row = {one + 'attr_uid': t.get('uid'), one + 'name_well': text(t, 'nameWell'), one + 'name': text(t, 'name'),
               'df_file_name': '2026-06-11_bha.xml'}
        inside = found(t, 'tubularComponent')
        assemblies.append(dict(row, **{c + 'type_tubular_comp': json.dumps([text(p, 'typeTubularComp') for p in inside])}))
        for p in inside:
            parts.append(dict(row, **{c + 'attr_uid': p.get('uid'), c + 'type_tubular_comp': text(p, 'typeTubularComp'),
                                      c + 'sequence': text(p, 'sequence'), c + 'od': text(p, 'od'), c + 'len': text(p, 'len'),
                                      c + 'len_attr_uom': found(p, 'len')[0].get('uom'), c + 'wt_per_len': text(p, 'wtPerLen')}))
    root = tree('mudlogs', '2026-06-12_mudlog.xml')
    g = 'mud_logs_mud_log_geology_interval_'
    intervals, kept, rocks = [], [], []
    for i in found(root, 'geologyInterval'):
        row = {g + 'attr_uid': i.get('uid'), g + 'md_top': text(i, 'mdTop'), g + 'md_bottom': text(i, 'mdBottom')}
        inside = found(i, 'lithology')
        kinds = [text(r, 'type') for r in inside]
        intervals.append(dict(row, **{g + 'lithology_type': kinds[0] if len(kinds) == 1 else json.dumps(kinds, separators=(',', ':'))}))
        objects = [whole(r) for r in inside]
        kept.append(dict(row, **{g + 'lithology': json.dumps(objects[0] if len(objects) == 1 else objects, sort_keys=True,
                                                            separators=(',', ':'))}))
        rocks += [{g + 'lithology_attr_uid': r.get('uid'), g + 'lithology_type': text(r, 'type'), g + 'lithology_lith_pc': text(r, 'lithPc'),
                   g + 'lithology_description': text(r, 'description')} for r in inside]
    root = tree('tests', '2026-06-13_welltests.xml')
    t = 'export_batch_test_result_'
    tests = [{t + 'attr_uid': e.get('uid'), t + 'well': text(e, 'well'), t + 'choke': text(e, 'choke'), t + 'oil_rate': text(e, 'oilRate'),
              t + 'water_rate': text(e, 'waterRate')} for e in found(root, 'testResult')]
    with open(os.path.join(DATA, 'installations', '2026-06-14_installations.geojson'), encoding='utf-8') as f:
        features = [{'id': e['id'], 'type': e['type'], 'geometry': json.dumps(e['geometry'], separators=(',', ':')),
                     'properties_name': e['properties']['name'], 'properties_depth_m': e['properties']['depth_m']}
                    for e in json.load(f)['payload']['features']]
    made = {'assemblies': assemblies, 'parts': parts, 'parts_alone': parts, 'intervals': intervals, 'intervals_whole': kept, 'rocks': rocks,
            'well_tests': tests, 'installations': features}
    for name, rows in made.items():
        frame = pd.DataFrame(rows)
        db.execute('CREATE TABLE document_shapes.%s AS SELECT * FROM frame' % name)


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

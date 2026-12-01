"""The asserted values of this demo, from segyio, ObsPy, xtgeo, PROJ, python-ags4, lxml and DuckDB.

    pip install segyio obspy xtgeo pyproj python-ags4 lxml duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

Each reads the files that were sent again, which are whole. Of those is what had arrived by then: what ends
before the number of bytes that the file in received has. Which bytes those are is the layout's, or for text
where the line of the record ends. What the library said of it stands.

No open reader of P1/90, P2/11 or P6/11 is known. The columns of P1/90 and the fields of the others are taken
as the standards number them, and PROJ is asked whether the two positions of each shot are one place, which
for a shot that is not all there they are not.
"""
import json
import os
import re
import sys
import warnings

import duckdb
import numpy as np
import obspy
import pandas as pd
import segyio
import xtgeo
from lxml import etree
from pyproj import Transformer
from python_ags4 import AGS4

warnings.filterwarnings('ignore')
HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def both(kind):
    """The whole file, and how many bytes of it had arrived."""
    name, = os.listdir(os.path.join(DATA, 'resent', kind))
    path = os.path.join(DATA, 'resent', kind, name)
    with open(path, 'rb') as f:
        whole = f.read()
    with open(os.path.join(DATA, 'received', kind, name), 'rb') as f:
        part = f.read()
    assert whole.startswith(part) and len(part) < len(whole), kind
    return path, whole, len(part)


def ends_of_lines(whole):
    return [m.end() for m in re.finditer(b'\n', whole)]


def seismic():
    path, _, arrived = both('seismic')
    with segyio.open(path, ignore_geometry=True) as f:
        stride = 240 + 4 * len(f.samples)
        rows = [(n + 1, k, float(v)) for n in range(f.tracecount) for k, v in enumerate(f.trace[n])]
    frame = pd.DataFrame(rows, columns=['trace_sequence_file', 'sample_index', 'amplitude'])
    frame['amplitude'] = frame.amplitude.astype('float32')
    return frame[3600 + frame.trace_sequence_file * stride <= arrived], frame


def nodes():
    path, whole, arrived = both('nodes')
    stream = obspy.read(path, format='RG16', details=True)
    stride = 20 + 320 + 4 * stream[0].stats.npts
    start = len(whole) - len(stream) * stride
    # The bytes of a trace's samples say which it is, whatever order ObsPy has them in.
    rows = []
    for trace in stream:
        raw = trace.data.astype('>f4').tobytes()
        at = whole.find(raw, start)
        if at < 0:
            at, trace.data = whole.find((-trace.data).astype('>f4').tobytes(), start), -trace.data
        number, within = divmod(at - start - 340, stride)
        assert at > 0 and within == 0
        rows.append((number, int(trace.stats.rg16.trace_headers.trace_number), trace.stats.npts, [float(v) for v in trace.data]))
    frame = pd.DataFrame(rows, columns=['n', 'trace_number', 'sample_count', 'samples']).sort_values('n')
    assert list(frame.n) == list(range(12))
    return frame[start + (frame.n + 1) * stride <= arrived], frame


def properties():
    path, whole, arrived = both('properties')
    grid = xtgeo.create_box_grid((6, 5, 4))
    found = {n.lower(): xtgeo.gridproperty_from_file(path, fformat='grdecl', name=n, grid=grid).values.transpose(2, 1, 0).ravel().astype(float)
             for n in ('PORO', 'PERMX')}
    frame = pd.DataFrame({'cell_index': np.arange(120), **found})
    before = frame.copy()
    for name in found:
        at = re.search(rb'(?m)^' + name.upper().encode() + rb'\n', whole).end()
        ends = [at + m.end() for m in re.finditer(rb'[\d.]+', whole[at:])][:120]
        # A number the last byte is part of may go on.
        before.loc[[n for n, e in enumerate(ends) if e >= arrived], name] = np.nan
    return before.astype({n: 'Float64' for n in found}), frame


def postplot():
    path, whole, arrived = both('postplot')
    to_map = Transformer.from_crs('EPSG:4326', 'EPSG:32631', always_xy=True)
    rows, torn, at = [], None, 0
    for n, end in enumerate(ends_of_lines(whole), 1):
        line = whole[at:end].decode('ascii').rstrip('\r\n')
        if line.startswith('S'):
            lat = int(line[25:27]) + int(line[27:29]) / 60 + float(line[29:34]) / 3600
            lon = int(line[35:38]) + int(line[38:40]) / 60 + float(line[40:45]) / 3600
            east, north = float(line[46:55]), float(line[55:64])
            x, y = to_map.transform(lon, lat)
            assert max(abs(x - east), abs(y - north)) < 0.4, (line, x, y)
            rows.append((line[19:25].strip(), east, north, end <= arrived))
            if at < arrived < end:
                torn = (n, line[:arrived - at])
                assert abs(float(torn[1][46:]) - x) > 400000, 'what there is of the easting is another place'
        at = end
    frame = pd.DataFrame(rows, columns=['point_name', 'easting', 'northing', 'arrived'])
    remarks = pd.DataFrame([torn], columns=['line_number', 'value'])
    return frame[frame.arrived], frame, remarks


def positioning(db):
    path, whole, arrived = both('positioning')
    rows, at, seen = [], 0, {}
    for end in ends_of_lines(whole):
        f = whole[at:end].decode('ascii').strip().split(',')
        tag = ','.join(f[:4])
        seen[tag] = seen.get(tag, -1) + 1
        rows += [(f[0], tag, seen[tag], i, end <= arrived) for i in range(5, len(f) + 1)]
        at = end
    frame = pd.DataFrame(rows, columns=['record_class', 'record_tag', 'occurrence', 'field_number', 'arrived'])
    return frame[frame.arrived], frame


def bins():
    path, whole, arrived = both('bins')
    rows, at = [], 0
    for end in ends_of_lines(whole):
        f = whole[at:end].decode('ascii').strip().split(',')
        if f[0] == 'B6':
            rows.append((float(f[3]), float(f[4]), float(f[6]), float(f[7]), end <= arrived))
        at = end
    frame = pd.DataFrame(rows, columns=['bin_i', 'bin_j', 'easting', 'northing', 'arrived'])
    return frame[frame.arrived], frame


def boreholes():
    path, whole, arrived = both('boreholes')
    tables, _ = AGS4.AGS4_to_dataframe(path)
    frame = tables['GEOL'][tables['GEOL']['HEADING'] == 'DATA'].rename(columns=str.lower).drop(columns='heading').reset_index(drop=True)
    frame['geol_base'] = frame.geol_base.astype(float)
    # The strata are the last rows of the file.
    ends = ends_of_lines(whole)
    lines = whole.split(b'\n')
    rows = [n for n, line in enumerate(lines) if line.startswith(b'"DATA","CB')][-len(frame):]
    return frame[[ends[n] <= arrived for n in rows]], frame


def wells():
    path, whole, arrived = both('wells')
    root = etree.parse(path).getroot()
    ns = '{%s}' % root.nsmap[None]
    ends = [m.end() for m in re.finditer(b'</well>', whole)]
    rows = [(w.find(ns + 'name').text, w.get('uid'), w.find(ns + 'operator').text, w.find(ns + 'statusWell').text,
             w.find(ns + 'wellheadElevation').text, w.find(ns + 'wellheadElevation').get('uom')) for w in root]
    frame = pd.DataFrame(rows, columns=['wells_well_name', 'wells_well_attr_uid', 'wells_well_operator', 'wells_well_status_well',
                                        'wells_well_wellhead_elevation', 'wells_well_wellhead_elevation_attr_uom'])
    return frame[[e <= arrived for e in ends]], frame


def tracks():
    def read(kind):
        rows = []
        name, = os.listdir(os.path.join(DATA, kind, 'tracks'))
        with open(os.path.join(DATA, kind, 'tracks', name), encoding='utf-8') as f:
            for line in f:
                try:
                    feature = json.loads(line)
                except ValueError:
                    continue
                rows.append((feature['id'], feature['properties']['vehicle'], str(feature['properties']['km'])))
        return pd.DataFrame(rows, columns=['id', 'properties_vehicle', 'properties_km'])
    return read('received'), read('resent')


def tables(db):
    shots_received, shots, remarks = postplot()
    made = {'postplot_received': shots_received, 'postplot_resent': shots, 'postplot_remarks': remarks}
    for name, pair in [('seismic', seismic()), ('nodes', nodes()), ('properties', properties()), ('positioning', positioning(db)),
                       ('bins', bins()), ('boreholes', boreholes()), ('wells', wells()), ('tracks', tracks())]:
        made[name + '_received'], made[name + '_resent'] = pair
    for name, frame in made.items():
        db.execute('CREATE TABLE broken_line.%s AS SELECT * FROM frame' % name)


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

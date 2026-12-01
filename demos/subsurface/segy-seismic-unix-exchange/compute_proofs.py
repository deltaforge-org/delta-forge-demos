"""The asserted values of this demo, from segyio (Equinor), ObsPy and DuckDB.

    pip install segyio obspy duckdb numpy pandas
    python compute_proofs.py            holds every assertion of queries.sql against them
    python compute_proofs.py --print    and prints what the questions were answered

segyio reads the SEG-Y and the samples of the Seismic Unix files, ObsPy reads the headers of those, and
DuckDB answers the questions of queries.sql over what they read. segyio goes by the code in the header,
so the mislabelled file is given to it once as it is and once with the code corrected in a copy.
"""
import glob
import os
import re
import sys
import tempfile

import duckdb
import numpy as np
import obspy
import pandas as pd
import segyio

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')


def long_form(samples, times, numbers, name):
    n, m = samples.shape
    return pd.DataFrame({'trace_sequence_line': np.repeat(numbers, m).astype('int32'),
                         'sample_index': np.tile(np.arange(m, dtype='int32'), n), 'time_ms': np.tile(times, n),
                         'amplitude': samples.reshape(-1), 'df_file_name': name})


def segy(path, code=None):
    """Samples and headers of a SEG-Y file, with another code in a copy of it if that is asked for."""
    if code is not None:
        body = bytearray(open(path, 'rb').read())
        body[3224:3226] = code.to_bytes(2, 'big')
        copy = os.path.join(tempfile.mkdtemp(), os.path.basename(path))
        open(copy, 'wb').write(body)
        path = copy
    with segyio.open(path, ignore_geometry=True) as f:
        return long_form(f.trace.raw[:], np.array(f.samples, 'f8'), f.attributes(segyio.TraceField.TRACE_SEQUENCE_LINE)[:],
                         os.path.basename(path))


def unix(path, order):
    with segyio.su.open(path, endian=order, ignore_geometry=True) as f:
        return long_form(f.trace.raw[:], np.array(f.samples, 'f8'), f.attributes(segyio.TraceField.TRACE_SEQUENCE_LINE)[:],
                         os.path.basename(path))


def unix_headers(path):
    out = []
    for trace in obspy.read(path, format='SU', unpack_trace_headers=True):
        h = trace.stats.su.trace_header
        scale = -1.0 / h.scalar_to_be_applied_to_all_coordinates
        out.append((os.path.basename(path), h.trace_sequence_number_within_line, h.original_field_record_number,
                    h.trace_number_within_the_original_field_record, h.ensemble_number,
                    h.distance_from_center_of_the_source_point_to_the_center_of_the_receiver_group,
                    h.source_coordinate_x * scale, h.source_coordinate_y * scale, h.group_coordinate_x * scale,
                    h.group_coordinate_y * scale, h.number_of_samples_in_this_trace, h.sample_interval_in_ms_for_this_trace,
                    h.delay_recording_time))
    return pd.DataFrame(out, columns=['df_file_name', 'trace_sequence_line', 'field_record', 'trace_number', 'ensemble', 'offset',
                                      'source_x', 'source_y', 'group_x', 'group_y', 'sample_count', 'sample_interval_us', 'delay_ms'])


def only(*parts):
    found = glob.glob(os.path.join(DATA, *parts, '*'))
    assert len(found) == 1, found
    return found[0]


def tables(db):
    made = {}
    for name in ('ibm', 'int32', 'int16', 'ieee32', 'ieee64', 'int8', 'uint32', 'uint16', 'uint64', 'uint8'):
        made['enc_' + name] = segy(only('encodings', name))
    both = [(os.path.join(DATA, 'su', 'HX-07_big_endian.su'), 'big'), (os.path.join(DATA, 'su', 'HX-07_little_endian.su'), 'little')]
    made['unix_samples'] = pd.concat([unix(p, o) for p, o in both])
    made['unix_traces'] = pd.concat([unix_headers(p) for p, _ in both])
    made['unix_renamed'] = unix(only('renamed'), 'little')
    made['as_labelled'] = segy(only('mislabelled'))
    made['relabelled'] = segy(only('mislabelled'), 5)
    made['fine_ieee32'], made['fine_ibm'] = segy(only('fine', 'ieee32')), segy(only('fine', 'ibm'))
    made['in_pieces'] = made['enc_ieee32']
    made['preview'] = made['enc_ieee32'][made['enc_ieee32'].sample_index == 0].head(25)
    for name, frame in made.items():
        db.execute('CREATE TABLE line_exchange.%s AS SELECT * FROM frame' % name)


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

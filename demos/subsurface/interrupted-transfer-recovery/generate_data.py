"""Write nine deliveries whole, and the same nine as a line that broke left them.

    pip install segyio python-ags4 lxml numpy pandas
    python generate_data.py

The SEG-Y is segyio's, the AGS4 python-ags4's and the WITSML lxml's. The SEG-D is a record of seabed nodes
and the GRDECL is text, both written here from their layouts. The navigation is that of
p111-4d-source-repeatability, p2nav-raw-positioning-qc and bingrid-3d-survey-grid-audit, unchanged. None of
it is of a place that exists.

Each file in received is the beginning of the one in resent, up to a byte that no record ends at, but for
the GeoJSON lines: they were sent in pieces, and one of the pieces is not there.
"""
import json
import os
import shutil

import numpy as np
import pandas as pd
import segyio
from lxml import etree
from python_ags4 import AGS4
from segyio import BinField, TraceField as T

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
OTHERS = os.path.dirname(HERE)


def whole(kind, name):
    os.makedirs(os.path.join(OUT, 'resent', kind), exist_ok=True)
    return os.path.join(OUT, 'resent', kind, name)


def cut(kind, name, at):
    """The first `at` bytes."""
    with open(whole(kind, name), 'rb') as f:
        body = f.read()
    assert 0 < at < len(body), (kind, at, len(body))
    os.makedirs(os.path.join(OUT, 'received', kind), exist_ok=True)
    with open(os.path.join(OUT, 'received', kind, name), 'wb') as f:
        f.write(body[:at])
    return body


def seismic():
    """48 traces of 100 samples. The line broke in the 32nd."""
    path, traces, samples = whole('seismic', 'KV-19_line_4.sgy'), 48, 100
    spec = segyio.spec()
    spec.format, spec.samples, spec.tracecount = 5, np.arange(samples) * 4.0, traces
    with segyio.create(path, spec) as f:
        f.text[0] = segyio.create_text_header({1: 'LINE KV-19-4', 2: 'CAMP COPY'})
        f.bin.update({BinField.Interval: 4000, BinField.Samples: samples, BinField.Format: 5, BinField.SEGYRevision: 1, BinField.TraceFlag: 1})
        t = np.arange(samples)
        for n in range(traces):
            f.header[n] = {T.TRACE_SEQUENCE_LINE: n + 1, T.TRACE_SEQUENCE_FILE: n + 1, T.FieldRecord: 301, T.TraceNumber: n + 1,
                           T.TRACE_SAMPLE_COUNT: samples, T.TRACE_SAMPLE_INTERVAL: 4000, T.TraceIdentificationCode: 1}
            x = (t - 30 - n / 3.0) / 4.0
            f.trace[n] = np.round(100 * (1 - 2 * x ** 2) * np.exp(-x ** 2) + 10 * np.sin(t / 7.0 + n), 3).astype('f4')
    cut('seismic', 'KV-19_line_4.sgy', 3600 + 31 * (240 + 4 * samples) + 377)


def nodes():
    """Twelve traces of three components, of revision 1.6. The line broke in the ninth."""
    def put(block, at, raw):
        block[at:at + len(raw)] = raw

    general = bytearray(64)
    put(general, 0, bytes.fromhex('0031'))                  # file number
    put(general, 2, bytes.fromhex('8058'))                  # IEEE float, demultiplexed
    general[10] = 0x26                                      # year
    put(general, 11, bytes.fromhex('1163'))                 # one more block, day 163
    put(general, 13, bytes.fromhex('041500'))               # time of day
    general[16], general[22] = 0x20, 32                     # manufacturer, 2 ms in sixteenths
    general[25], general[26] = 0x0f, 0xff                   # the length is in block 2
    general[27], general[28], general[30], general[31] = 0x01, 0x03, 0x03, 0x01
    put(general, 32, (31).to_bytes(3, 'big'))
    put(general, 35, (3).to_bytes(2, 'big'))
    put(general, 37, (3).to_bytes(2, 'big'))
    put(general, 39, (1).to_bytes(3, 'big'))
    put(general, 42, bytes([1, 6]))
    put(general, 46, (160).to_bytes(3, 'big'))              # 160 ms
    general[50] = 4
    sets = b''
    for number in range(1, 4):
        block = bytearray(32)
        block[0], block[1] = 0x01, number
        put(block, 4, (80).to_bytes(2, 'big'))              # ends at 160 ms
        put(block, 8, bytes.fromhex('0001'))                # one channel
        block[10], block[28], block[30] = 0x10, 0x0a, number  # seismic, ten extensions, its channel
        sets += bytes(block)
    extended = bytearray(96)
    extended[32 + 14] = 2
    put(extended, 32 + 16, (4).to_bytes(4, 'big'))          # four slices of time
    body, samples = bytes(general) + sets + bytes(extended) + bytes(32), 80
    start = len(body)
    for piece in range(4):
        for number in range(1, 4):
            header = bytearray(20)
            put(header, 0, bytes.fromhex('0031'))
            header[2], header[3] = 0x01, number
            put(header, 4, bytes.fromhex('%04d' % (piece + 1)))
            header[9] = 10
            blocks = bytearray(320)
            put(blocks, 0, (12).to_bytes(3, 'big'))         # receiver line
            put(blocks, 3, (340).to_bytes(3, 'big'))        # receiver point
            blocks[6], blocks[20] = 1, number + 1
            put(blocks, 7, samples.to_bytes(3, 'big'))
            put(blocks, 64, (1781000000000000 + piece * 160000).to_bytes(8, 'big'))
            blocks[96 + 10], blocks[128 + 29] = 8, 1
            values = np.round(500.0 / number * np.sin(np.arange(samples) / (3.0 + number) + piece), 2)
            body += bytes(header) + bytes(blocks) + values.astype('>f4').tobytes()
    with open(whole('nodes', 'KV-19_0031.segd'), 'wb') as f:
        f.write(body)
    cut('nodes', 'KV-19_0031.segd', start + 8 * (20 + 320 + 4 * samples) + 203)


def properties():
    """Two arrays of 6 by 5 by 4 cells. The line broke in the second, in a number."""
    cells = 120
    poro = ['%.4f' % (0.12 + 0.0015 * n) for n in range(cells)]
    permx = ['%.2f' % (35.0 + 4.25 * n) for n in range(cells)]
    lines = ['-- KV-19 SECTOR, AS ISSUED TO THE CAMP', 'PORO']
    lines += ['  ' + ' '.join(poro[n:n + 8]) for n in range(0, cells, 8)] + ['/', 'PERMX']
    lines += ['  ' + ' '.join(permx[n:n + 8]) for n in range(0, cells, 8)] + ['/', '']
    with open(whole('properties', 'kv19_props.grdecl'), 'w', newline='\n') as f:
        f.write('\n'.join(lines))
    with open(whole('properties', 'kv19_props.grdecl'), 'rb') as f:
        body = f.read()
    # 45 values and two of the four digits of the next.
    at = body.index(permx[45].encode(), body.index(b'PERMX')) + 2
    cut('properties', 'kv19_props.grdecl', at)


def navigation():
    """A post-plot, raw positioning and a bin grid, each cut off in a record."""
    for kind, folder, name in [('postplot', 'p111-4d-source-repeatability', '1998-06-14_hw98_base_1001.p190'),
                               ('positioning', 'iogp-record-selection', '2026-08-03_hw26m_1001.p211'),
                               ('bins', 'bingrid-3d-survey-grid-audit', '2026-07-06_hild_west_3d_acquisition.p611')]:
        found = [os.path.join(at, name) for at, _, names in os.walk(os.path.join(OTHERS, folder, 'data')) if name in names]
        shutil.copyfile(found[0], whole(kind, name))
    path = whole('postplot', '1998-06-14_hw98_base_1001.p190')
    with open(path, 'rb') as f:
        body = f.read()
    # The 24th shot, four digits into its easting.
    shots = [m for m in range(len(body)) if body.startswith(b'\nS', m)]
    cut('postplot', os.path.basename(path), shots[23] + 1 + 46 + 4)
    path = whole('positioning', '2026-08-03_hw26m_1001.p211')
    with open(path, 'rb') as f:
        body = f.read()
    events = [m for m in range(len(body)) if body.startswith(b'\nE2,1,0,0,', m)]
    cut('positioning', os.path.basename(path), events[30] + 1 + 36)
    path = whole('bins', '2026-07-06_hild_west_3d_acquisition.p611')
    with open(path, 'rb') as f:
        body = f.read()
    nodes_at = [m for m in range(len(body)) if body.startswith(b'\nB6,', m)]
    cut('bins', os.path.basename(path), nodes_at[70] + 1 + 36)


def boreholes():
    """Ten holes and forty strata of AGS4. The line broke in a description."""
    tables, headings = {}, {}

    def group(name, columns, units, types, rows):
        headings[name] = ['HEADING'] + columns
        tables[name] = pd.DataFrame([['UNIT'] + units, ['TYPE'] + types] + [['DATA'] + list(r) for r in rows], columns=headings[name])

    group('PROJ', ['PROJ_ID', 'PROJ_NAME'], ['', ''], ['ID', 'X'], [['KV19', 'Camp foundation, phase 1']])
    group('LOCA', ['LOCA_ID', 'LOCA_NATE', 'LOCA_NATN', 'LOCA_FDEP'], ['', 'm', 'm', 'm'], ['ID', '2DP', '2DP', '2DP'],
          [['CB%02d' % n, '%.2f' % (455100.5 + 12.25 * n), '%.2f' % (6790210.25 + 8.5 * (n % 3)), '%.2f' % (9.0 + 0.5 * n)] for n in range(1, 11)])
    rocks = ['Soft, brown, sandy CLAY', 'Medium dense SAND, "shelly", grey', 'Stiff, dark grey CLAY', 'Weathered CLAYSTONE']
    group('GEOL', ['LOCA_ID', 'GEOL_TOP', 'GEOL_BASE', 'GEOL_DESC'], ['', 'm', 'm', ''], ['ID', '2DP', '2DP', 'X'],
          [['CB%02d' % n, '%.2f' % (2.0 * k), '%.2f' % (2.0 * k + 2.0 + 0.1 * n * (k == 3)), rocks[k]] for n in range(1, 11) for k in range(4)])
    path = whole('boreholes', 'KV19_camp.ags')
    AGS4.dataframe_to_AGS4(tables, headings, path)
    with open(path, 'rb') as f:
        body = f.read()
    rows = [m for m in range(len(body)) if body.startswith(b'"DATA","CB', m)]
    # The 23rd stratum, in the middle of its description.
    at = rows[10 + 22]
    cut('boreholes', 'KV19_camp.ags', body.index(b'Stiff, dark', at) + 9 if b'Stiff, dark' in body[at:at + 80] else at + 34)


def wells():
    """Eight wells of WITSML. The line broke in the sixth."""
    ns = 'http://www.witsml.org/schemas/1series'
    root = etree.Element('{%s}wells' % ns, nsmap={None: ns}, version='1.4.1.1')
    for n in range(1, 9):
        w = etree.SubElement(root, '{%s}well' % ns, uid='kv19-%d' % n)
        for key, value in [('name', 'KV-19-%d' % n), ('field', 'Kvitnut'), ('operator', 'Øvre Energi & Co' if n % 2 else 'Blåfjell AS'),
                           ('statusWell', 'drilling' if n > 4 else 'completed')]:
            etree.SubElement(w, '{%s}%s' % (ns, key)).text = value
        etree.SubElement(w, '{%s}wellheadElevation' % ns, uom='m').text = '%.1f' % (212.5 + 3.5 * n)
    body = etree.tostring(root, xml_declaration=True, encoding='ISO-8859-1', pretty_print=True)
    with open(whole('wells', 'kvitnut_wells.xml'), 'wb') as f:
        f.write(body)
    cut('wells', 'kvitnut_wells.xml', body.index(b'KV-19-6') + 30)


def tracks():
    """Twelve features, one to a line. A piece of the seventh is not there."""
    lines = []
    for n in range(1, 13):
        feature = {'type': 'Feature', 'id': 'trk-%02d' % n, 'properties': {'vehicle': 'Snøhare %d' % (1 + n % 3), 'km': round(14.5 + 2.25 * n, 2)},
                   'geometry': {'type': 'Point', 'coordinates': [round(2.31 + 0.011 * n, 4), round(61.21 + 0.004 * n, 4)]}}
        lines.append(json.dumps(feature, ensure_ascii=False))
    with open(whole('tracks', 'kv19_tracks.geojsonl'), 'w', encoding='utf-8', newline='\n') as f:
        f.write('\n'.join(lines) + '\n')
    lines[6] = lines[6][:37] + lines[6][85:]
    os.makedirs(os.path.join(OUT, 'received', 'tracks'), exist_ok=True)
    with open(os.path.join(OUT, 'received', 'tracks', 'kv19_tracks.geojsonl'), 'w', encoding='utf-8', newline='\n') as f:
        f.write('\n'.join(lines) + '\n')


def main():
    for make in (seismic, nodes, properties, navigation, boreholes, wells, tracks):
        make()
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            p = os.path.join(at, n)
            print(os.path.relpath(p, OUT).replace(os.sep, '/'), os.path.getsize(p))


main()

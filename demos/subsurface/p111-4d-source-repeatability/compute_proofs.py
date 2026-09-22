"""Recompute every asserted value by reading the generated navigation back.

A SECOND reader for both dialects, written from the standards rather than
from the engine's `ukooa.rs`:

  UKOOA P1/90 position record, 80 columns: 1 record type, 2-13 line name,
  20-25 point number, 26-35 latitude DDMMSS.SSH, 36-46 longitude DDDMMSS.SSH,
  47-55 easting, 56-64 northing, 65-70 water depth, 71-73 day of year,
  74-79 time hhmmss. Header records start with H.

  IOGP P1/11 position record, comma separated (report 483-1, section 10.1):
  1 identifier, 3 line name, 5 point number, 8 time yyyy:ddd:hh:mm:ss.s,
  10 object short name, 12 receiver group number, 13-14 easting and
  northing (CRS A, projected), 16-17 latitude and longitude (CRS B, decimal
  degrees). S1, R1, P1, N1 and M1 are position records; HC and H1 headers.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
BASE = '1998-06-14_hw98_base_1001.p190'
MONITOR = '2026-08-03_hw26m_monitor_1001.p111'


def unpack(text):
    text = text.strip()
    sign = -1 if text[-1] in 'SW' else 1
    body = text[:-1]
    dot = body.index('.')
    seconds = float(body[dot - 2:])
    minutes = int(body[dot - 4:dot - 2])
    degrees = int(body[:dot - 4])
    return sign * (degrees + minutes / 60 + seconds / 3600)


def read_p190(path):
    rows = []
    with open(path, encoding='ascii') as handle:
        for line in handle:
            line = line.rstrip('\r\n')
            if not line or line[0] == 'H':
                continue
            rows.append({'record_type': line[0], 'line_name': line[1:13].strip(),
                         'point_number': int(line[19:25]),
                         'latitude': unpack(line[25:35]), 'longitude': unpack(line[35:46]),
                         'easting': float(line[46:55]), 'northing': float(line[55:64]),
                         'water_depth': float(line[64:70]), 'day_of_year': int(line[70:73]),
                         'object_name': None})
    return rows


def read_p111(path):
    rows = []
    with open(path, encoding='ascii') as handle:
        for line in handle:
            f = line.rstrip('\n').split(',')
            if f[0] not in ('S1', 'R1', 'P1', 'N1', 'M1'):
                continue
            rows.append({'record_type': f[0], 'line_name': f[2], 'point_number': int(f[4]),
                         'latitude': float(f[15]), 'longitude': float(f[16]),
                         'easting': float(f[12]), 'northing': float(f[13]),
                         # Field 15 is the object's own depth, not water depth.
                         'water_depth': None,
                         'vertical_coordinate': float(f[14]) if f[14] else None,
                         'day_of_year': int(f[7].split(':')[1]), 'object_name': f[9] or None})
    return rows


def show(label, value):
    print('  %-60s %s' % (label, value))


def main():
    base = read_p190(os.path.join(LANDING, BASE))
    monitor = read_p111(os.path.join(LANDING, MONITOR))

    print('Q2  rows by file and record type')
    for name, rows in ((BASE, base), (MONITOR, monitor)):
        kinds = {}
        for r in rows:
            kinds[r['record_type']] = kinds.get(r['record_type'], 0) + 1
        show(name, kinds)
        show('  line names', sorted({r['line_name'] for r in rows}))
        show('  object names', sorted({str(r['object_name']) for r in rows}))
        show('  day of year', sorted({r['day_of_year'] for r in rows}))
    show('total rows', len(base) + len(monitor))

    print('Q3  degrees')
    everything = base + monitor
    show('lat min/max', (round(min(r['latitude'] for r in everything), 6), round(max(r['latitude'] for r in everything), 6)))
    show('lon min/max', (round(min(r['longitude'] for r in everything), 6), round(max(r['longitude'] for r in everything), 6)))
    b1 = [r for r in base if r['point_number'] == 1001][0]
    m1 = [r for r in monitor if r['point_number'] == 1001 and r['record_type'] == 'S1'][0]
    show('base SP1001 lat/lon (6dp)', (round(b1['latitude'], 6), round(b1['longitude'], 6)))
    show('monitor SP1001 lat/lon (6dp)', (round(m1['latitude'], 6), round(m1['longitude'], 6)))
    show('base SP1001 lat/lon (raw)', (repr(b1['latitude']), repr(b1['longitude'])))
    show('base water depth min/max', (min(r['water_depth'] for r in base), max(r['water_depth'] for r in base)))
    show('monitor water depth non-null', sum(1 for r in monitor if r['water_depth'] is not None))
    show('monitor vertical coordinate non-null', sum(1 for r in monitor if r['vertical_coordinate'] is not None))

    print('Q4  both coordinate pairs tell the same story')
    ms = {r['point_number']: r for r in monitor if r['record_type'] == 'S1'}
    worst = 0.0
    for b in base:
        m = ms[b['point_number']]
        grid = math.hypot(m['easting'] - b['easting'], m['northing'] - b['northing'])
        dlat_m = (m['latitude'] - b['latitude']) * 111_320.0
        dlon_m = (m['longitude'] - b['longitude']) * 111_320.0 * math.cos(math.radians(b['latitude']))
        geo = math.hypot(dlat_m, dlon_m)
        worst = max(worst, abs(geo - grid))
    show('worst |geographic dS - grid dS| m', round(worst, 3))

    print('Q6+ repeatability')
    pairs = []
    for b in base:
        m = ms[b['point_number']]
        pairs.append((b['point_number'], math.hypot(m['easting'] - b['easting'], m['northing'] - b['northing'])))
    ds = [d for _, d in pairs]
    show('pairs', len(pairs))
    show('mean dS', repr(sum(ds) / len(ds)))
    show('max dS / at', (round(max(ds), 3), [sp for sp, d in pairs if d == max(ds)]))
    show('min dS', round(min(ds), 3))
    show('within 10 m', sum(1 for d in ds if d <= 10.0))
    show('over 10 m', [(sp, round(d, 2)) for sp, d in pairs if d > 10.0])
    show('max dS excluding current', round(max(d for sp, d in pairs if not 1021 <= sp <= 1025), 3))
    inside = [d for d in ds if d <= 10.0]
    show('mean dS within spec', repr(sum(inside) / len(inside)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Recompute every asserted value by reading the generated P6/11 files back.

A SECOND reader, written from IOGP report 483-6 (the P6/11 specification)
rather than from the engine's `bingrid.rs`:

  - HC,1,4,0 names a CRS: field 6 its number, field 8 its type code, where
    1 is projected and 6 is engineering. A seismic bin grid is an engineering
    CRS; the map is a projected one.
  - H6,1,0,0 names the CRS numbers of the two coordinate tuples in a B6
    record, in fields 7 and 8. H6,2,0,0 does for the M6 records of a perimeter,
    in fields 8 and 9, after its name.
  - A B6 position is seven fields from field 4 on: six coordinates and the
    extension fields. An M6 one is nine from field 5 on: the point number and
    the segment method before them. Either may repeat.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')


def num(text):
    try:
        return float(text)
    except ValueError:
        return None


def read(path):
    with open(path, encoding='ascii') as handle:
        records = [line.strip().split(',') for line in handle if line.strip()]
    types, slots = {}, {}
    for f in records:
        if f[0] == 'HC' and f[1:4] == ['1', '4', '0'] and f[5] and len(f) > 7 and f[7]:
            types[int(f[5])] = int(f[7])
        if f[0] == 'H6' and f[1:4] == ['1', '0', '0']:
            slots['B6'] = (int(f[6]), int(f[7]))
        if f[0] == 'H6' and f[1:4] == ['2', '0', '0']:
            slots['M6'] = (int(f[7]), int(f[8]))
    # These files have both kinds of position in the same two systems.
    assert slots['B6'] == slots['M6']
    a, b = (types.get(crs) for crs in slots['B6'])
    if a == 6 or b == 1:
        grid_first, resolved = True, True
    elif a == 1 or b == 6:
        grid_first, resolved = False, True
    else:
        grid_first, resolved = True, False

    rows = []
    for f in records:
        if f[0] not in ('B6', 'M6'):
            continue
        start, stride, before = (3, 7, 0) if f[0] == 'B6' else (4, 9, 2)
        assert (len(f) - start) % stride == 0, f
        for s in range(0, (len(f) - start) // stride):
            t = f[start + s * stride + before:start + (s + 1) * stride]
            first, second = t[:3], t[3:6]
            grid, world = (first, second) if grid_first else (second, first)
            rows.append({'record_type': f[0], 'set_index': s,
                         'point_number': int(f[start + s * stride]) if f[0] == 'M6' else None,
                         'bin_i': num(grid[0]), 'bin_j': num(grid[1]),
                         'easting': num(world[0]), 'northing': num(world[1]),
                         'crs_resolved': resolved})
    return rows, resolved, grid_first


def show(label, value):
    print('  %-58s %s' % (label, value))


def main():
    files = sorted(f for f in os.listdir(LANDING) if f.endswith('.p611'))
    data = {f: read(os.path.join(LANDING, f)) for f in files}

    print('Q2  rows per file and record type')
    for f, (rows, resolved, grid_first) in data.items():
        show(f, {'B6': sum(1 for r in rows if r['record_type'] == 'B6'),
                 'M6': sum(1 for r in rows if r['record_type'] == 'M6'),
                 'second set rows': sum(1 for r in rows if r['set_index'] == 1),
                 'resolved': resolved, 'grid_first': grid_first})
        b = [r for r in rows if r['record_type'] == 'B6']
        show('   bin_i range / easting range', ((min(r['bin_i'] for r in b), max(r['bin_i'] for r in b)),
                                                 (min(r['easting'] for r in b), max(r['easting'] for r in b))))
    total = sum(len(v[0]) for v in data.values())
    show('total rows', total)

    print('Q4  same grid, three orderings')
    acq = {(r['bin_i'], r['bin_j']): r for r in data[files[0]][0] if r['record_type'] == 'B6'}
    for f in files[1:]:
        other = [r for r in data[f][0] if r['record_type'] == 'B6']
        matched = [r for r in other if (r['bin_i'], r['bin_j']) in acq]
        bad = [r for r in matched if abs(r['easting'] - acq[(r['bin_i'], r['bin_j'])]['easting']) > 0.001
               or abs(r['northing'] - acq[(r['bin_i'], r['bin_j'])]['northing']) > 0.001]
        show('%s matched / disagreeing' % f, (len(matched), len(bad)))

    print('Q5  geometry from the nodes')
    step_i = []
    step_j = []
    for (i, j), r in acq.items():
        if (i + 10, j) in acq:
            o = acq[(i + 10, j)]
            step_i.append(math.hypot(o['easting'] - r['easting'], o['northing'] - r['northing']))
        if (i, j + 10) in acq:
            o = acq[(i, j + 10)]
            step_j.append(math.hypot(o['easting'] - r['easting'], o['northing'] - r['northing']))
    show('I steps count/min/max', (len(step_i), round(min(step_i), 3), round(max(step_i), 3)))
    show('J steps count/min/max', (len(step_j), round(min(step_j), 3), round(max(step_j), 3)))
    o = acq[(1000, 2000)]
    e = acq[(1100, 2000)]
    bearing = math.degrees(math.atan2(e['easting'] - o['easting'], e['northing'] - o['northing'])) % 360
    show('bearing of inline axis', round(bearing, 2))
    show('origin node', (o['easting'], o['northing']))

    print('Q6  perimeter')
    for f, (rows, resolved, grid_first) in data.items():
        m = sorted((r for r in rows if r['record_type'] == 'M6'), key=lambda r: r['point_number'])
        area = 0.0
        for k in range(len(m)):
            a, b = m[k], m[(k + 1) % len(m)]
            area += a['easting'] * b['northing'] - b['easting'] * a['northing']
        area = abs(area) / 2
        show('%s vertices / area m2 / km2' % f, (len(m), round(area, 1), round(area / 1e6, 3)))
        per = sum(math.hypot(m[(k + 1) % len(m)]['easting'] - m[k]['easting'],
                             m[(k + 1) % len(m)]['northing'] - m[k]['northing']) for k in range(len(m)))
        show('%s perimeter m' % f, round(per, 2))
    return 0


if __name__ == '__main__':
    sys.exit(main())

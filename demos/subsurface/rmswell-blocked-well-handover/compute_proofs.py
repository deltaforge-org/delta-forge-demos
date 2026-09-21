"""Recompute every asserted value by reading the generated wells back.

A SECOND reader, written from the format as xtgeo's `_rms_ascii.py` reads it
rather than from the engine's `rmswell.rs`, and parsing the bytes on disk
rather than calling into `generate_data.py`:

  line 1  version, line 2  description, line 3  `<name> <x> <y> [<rkb>]`
  parsed from the right, line 4  the log count (the three coordinates are
  NOT counted), then one definition line per log, then `3 + n` values a row.
  `DISC` logs carry alternating code and name; -999.0 is undefined.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
UNDEFINED = -999.0
NET_FACIES = ('Channel', 'Shoreface')
PHIT_CUTOFF = 0.12


def number(token):
    try:
        return float(token)
    except ValueError:
        return None


def read_well(path):
    with open(path, encoding='ascii') as handle:
        lines = handle.read().split('\n')
    tokens = lines[2].split()
    if len(tokens) >= 4 and all(number(t) is not None for t in tokens[-3:]):
        name, x, y, rkb = ' '.join(tokens[:-3]), float(tokens[-3]), float(tokens[-2]), float(tokens[-1])
    else:
        name, x, y, rkb = ' '.join(tokens[:-2]), float(tokens[-2]), float(tokens[-1]), 0.0
    count = int(lines[3])
    logs = []
    for definition in lines[4:4 + count]:
        parts = definition.split()
        if len(parts) > 1 and parts[1].upper() == 'DISC':
            pairs = parts[2:]
            logs.append((parts[0].lower(), dict((int(pairs[i]), pairs[i + 1]) for i in range(0, len(pairs), 2))))
        else:
            logs.append((parts[0].lower(), None))
    rows = []
    for line in lines[4 + count:]:
        if not line.strip():
            continue
        values = [float(t) for t in line.split()]
        assert len(values) == 3 + count, line
        row = {'well_name': name, 'well_x': x, 'well_y': y, 'well_rkb': rkb,
               'x_utme': values[0], 'y_utmn': values[1], 'z_tvdss': values[2]}
        for (log, codes), value in zip(logs, values[3:]):
            blank = value == UNDEFINED
            if codes is None:
                row[log] = None if blank else value
            else:
                row[log] = None if blank else int(value)
                row[log + '_label'] = None if blank else codes.get(int(value))
        rows.append(row)
    return rows


def show(label, value):
    print('  %-58s %s' % (label, value))


def main():
    files = sorted(f for f in os.listdir(LANDING) if f.endswith('.w'))
    wells = {f: read_well(os.path.join(LANDING, f)) for f in files}
    everything = [r for rows in wells.values() for r in rows]

    print('Q2  one row per sample, head parsed from the right')
    show('total rows', len(everything))
    for f, rows in wells.items():
        r = rows[0]
        show(f, (len(rows), r['well_name'], r['well_x'], r['well_y'], r['well_rkb']))

    print('Q3  code tables belong to the file')
    combos = {}
    for r in everything:
        key = (r['facies'], r['facies_label'])
        combos[key] = combos.get(key, 0) + 1
    for key in sorted(combos):
        show('facies code %s -> %s' % key, combos[key])
    by_code = {}
    for (code, label) in combos:
        by_code.setdefault(code, set()).add(label)
    show('labels per code', {k: sorted(v) for k, v in sorted(by_code.items())})

    print('Q4  -999.0 is null for measured and coded logs alike')
    show('phit nulls', sum(1 for r in everything if r['phit'] is None))
    show('zone nulls', sum(1 for r in everything if r['zone'] is None))
    show('klogh nulls (incl. the well with no KLOGH)', sum(1 for r in everything if r.get('klogh') is None))
    show('klogh present per file', {f: sum(1 for r in rows if r.get('klogh') is not None) for f, rows in wells.items()})
    show('sentinel survivors', sum(1 for r in everything for k, v in r.items()
                                   if isinstance(v, (int, float)) and v == UNDEFINED))

    print('Q5  trajectory')
    for f, rows in wells.items():
        zs = [r['z_tvdss'] for r in rows]
        show('%s tvdss top/base' % f, (min(zs), max(zs)))
        show('%s horizontal displacement m' % f,
             round(((rows[-1]['x_utme'] - rows[0]['x_utme']) ** 2 +
                    (rows[-1]['y_utmn'] - rows[0]['y_utmn']) ** 2) ** 0.5, 1))

    print('Q7+ net to gross')
    for f, rows in wells.items():
        name = rows[0]['well_name']
        zones = {}
        for r in rows:
            zones.setdefault(r['zone_label'], []).append(r)
        for zone, zrows in sorted(zones.items(), key=lambda kv: str(kv[0])):
            net = sum(1 for r in zrows if r['phit'] is not None and r['phit'] >= PHIT_CUTOFF
                      and r['facies_label'] in NET_FACIES)
            show('%s %s samples/net/ntg%%' % (name, zone), (len(zrows), net, round(100.0 * net / len(zrows), 1)))
    for f, rows in wells.items():
        name = rows[0]['well_name']
        hugin = [r for r in rows if r['zone_label'] in ('Hugin_Upper', 'Hugin_Lower')]
        by_label = sum(1 for r in hugin if r['phit'] is not None and r['phit'] >= PHIT_CUTOFF
                       and r['facies_label'] in NET_FACIES)
        by_code = sum(1 for r in hugin if r['phit'] is not None and r['phit'] >= PHIT_CUTOFF
                      and r['facies'] in (1, 2))
        mean_phit = [r['phit'] for r in hugin if r['phit'] is not None and r['phit'] >= PHIT_CUTOFF
                     and r['facies_label'] in NET_FACIES]
        show('%s Hugin samples / net by label / net by code' % name, (len(hugin), by_label, by_code))
        show('%s Hugin net ntg%% by label' % name, round(100.0 * by_label / len(hugin), 1))
        show('%s Hugin net mean phit' % name, round(sum(mean_phit) / len(mean_phit), 4))
        show('%s Hugin net thickness m (0.5 m tvd per sample)' % name, by_label * 0.5)
    hugin_all = [r for r in everything if r['zone_label'] in ('Hugin_Upper', 'Hugin_Lower')]
    net_all = [r for r in hugin_all if r['phit'] is not None and r['phit'] >= PHIT_CUTOFF
               and r['facies_label'] in NET_FACIES]
    show('all wells Hugin samples / net', (len(hugin_all), len(net_all)))
    klogh = [r['klogh'] for r in net_all if r.get('klogh') is not None]
    show('net samples with klogh / mean klogh', (len(klogh), round(sum(klogh) / len(klogh), 1)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

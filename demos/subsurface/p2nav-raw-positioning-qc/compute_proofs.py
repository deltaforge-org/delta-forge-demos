"""Recompute every asserted value by reading the generated P2/11 files back.

A SECOND reader, written from IOGP report 483-2 rather than from the engine's
`p2nav.rs`. A record is comma separated; fields 1 to 4 are its identifier
(the record tag) and the payload starts at field 5. The long form is one row
per payload field, numbered as the specification numbers it, with the
occurrence of each tag counted from zero across the file. The field meanings
used below are the specification's (E2,1,0,0 section 10.1, E2,1,0,1 and
T2,0,5,2 section 10.2).

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')


def num(text):
    try:
        return float(text)
    except ValueError:
        return None


def long_form(path):
    rows = []
    seen = {}
    with open(path, encoding='ascii') as handle:
        for number, line in enumerate(handle, start=1):
            line = line.strip()
            if not line:
                continue
            fields = line.split(',')
            tag = ','.join(fields[:4])
            seen[tag] = seen.get(tag, -1) + 1
            for index in range(4, len(fields)):
                text = fields[index].strip()
                rows.append({'record_class': fields[0], 'record_tag': tag, 'occurrence': seen[tag],
                             'field_number': index + 1, 'text': text or None,
                             'value': num(text) if text else None, 'line': number})
    return rows


def records(rows, tag):
    out = {}
    for r in rows:
        if r['record_tag'] == tag:
            out.setdefault(r['occurrence'], {})[r['field_number']] = r
    return [out[k] for k in sorted(out)]


def seconds(stamp):
    parts = stamp.split(':')
    return int(parts[3]) * 3600 + int(parts[4]) * 60 + float(parts[5])


def show(label, value):
    print('  %-58s %s' % (label, value))


def main():
    files = sorted(f for f in os.listdir(LANDING) if f.endswith('.p211'))
    data = {f: long_form(os.path.join(LANDING, f)) for f in files}

    print('Q2  classes and tags')
    for f, rows in data.items():
        show(f + ' fields', len(rows))
        per = {}
        for r in rows:
            key = (r['record_class'], r['record_tag'])
            per.setdefault(key, set()).add(r['occurrence'])
        show(f + ' records per tag', {'%s %s' % k: len(v) for k, v in sorted(per.items())})
        show(f + ' fields per class', {c: sum(1 for r in rows if r['record_class'] == c)
                                       for c in sorted({r['record_class'] for r in rows})})
    show('total fields', sum(len(r) for r in data.values()))

    print('Q3  additional field lists are kept whole')
    for f, rows in data.items():
        afl = [r for r in rows if r['text'] and ';' in r['text']]
        show(f + ' fields containing a semicolon', len(afl))
        show(f + ' of which E2,1,0,1 field 13', sum(1 for r in afl if r['record_tag'] == 'E2,1,0,1' and r['field_number'] == 13))
        show(f + ' of which with a numeric value', sum(1 for r in afl if r['value'] is not None))
        hc = [r['text'] for r in rows if r['record_tag'] == 'HC,2,1,3' and r['field_number'] >= 11]
        show(f + ' HC,2,1,3 fields 11+', hc)

    print('Q4  shots, gaps, timing')
    for f, rows in data.items():
        ev = records(rows, 'E2,1,0,0')
        sps = [int(e[7]['value']) for e in ev]
        gaps = [(a, b) for a, b in zip(sps, sps[1:]) if b - a != 1]
        times = [seconds(e[9]['text']) for e in ev]
        intervals = [round(b - a, 2) for a, b in zip(times, times[1:])]
        show(f + ' shots / first / last sp', (len(ev), sps[0], sps[-1]))
        show(f + ' gaps', gaps)
        show(f + ' interval min/max', (min(intervals), max(intervals)))
        show(f + ' first/last time', (ev[0][9]['text'], ev[-1][9]['text']))
        show(f + ' line seconds', round(times[-1] - times[0], 2))
        blanks = sum(1 for e in ev if 10 in e and e[10]['text'] is None)
        show(f + ' E2,1,0,0 field 10 blank', blanks)

    print('Q5  network quality')
    for f, rows in data.items():
        at = records(rows, 'E2,1,0,1')
        qc = []
        for a in at:
            uv, dof, mis = a[13]['text'].split(';')
            qc.append((int(a[7]['value']), float(uv), int(dof), float(mis), a[7]['occurrence']))
        flagged = [q for q in qc if q[1] > 2.0]
        show(f + ' attribute records', len(at))
        show(f + ' flagged (uv > 2)', [(q[0], q[1]) for q in flagged])
        show(f + ' max uv / max misclosure', (max(q[1] for q in qc), max(q[3] for q in qc)))
        show(f + ' min dof', min(q[2] for q in qc))
        show(f + ' mean uv', repr(sum(q[1] for q in qc) / len(qc)))
        show(f + ' occurrence of sp 1040/2040', [(q[0], q[4]) for q in qc if q[0] in (1040, 2040)])
        ev = records(rows, 'E2,1,0,0')
        show(f + ' events without attributes / attrs without events',
             (len({int(e[7]['value']) for e in ev} - {q[0] for q in qc}),
              len({q[0] for q in qc} - {int(e[7]['value']) for e in ev})))

    print('Q6  tide')
    for f, rows in data.items():
        td = records(rows, 'T2,0,5,2')
        c = [t[7]['value'] for t in td]
        show(f + ' readings / min / max', (len(td), min(c), max(c)))
        show(f + ' port', {t[5]['value'] for t in td})
    return 0


if __name__ == '__main__':
    sys.exit(main())

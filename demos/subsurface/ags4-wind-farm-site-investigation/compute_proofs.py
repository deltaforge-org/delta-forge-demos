"""Recompute every asserted value by reading the generated AGS4 files back.

A SECOND reader, independent of the engine's `ags4.rs`: each line is split by
Python's own `csv` module, which implements the quoting the AGS4 rules
prescribe (every element quoted, an embedded quote doubled), and the groups
are assembled from the GROUP, HEADING, UNIT, TYPE and DATA descriptors.
A TYPE of nDP, nSF, nSCI or U is numeric; everything else is text; "" is the
AGS null.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import csv
import io
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')


def numeric(code):
    return code == 'U' or re.fullmatch(r'\d+(DP|SF|SCI)', code) is not None


def read(path):
    with open(path, 'rb') as handle:
        raw = handle.read()
    assert b'\r\n' in raw
    groups = []
    for fields in csv.reader(io.StringIO(raw.decode('ascii'), newline='')):
        if not fields:
            continue
        kind = fields[0]
        if kind == 'GROUP':
            groups.append({'name': fields[1], 'rows': []})
        elif kind in ('HEADING', 'UNIT', 'TYPE'):
            groups[-1][kind] = fields[1:]
        elif kind == 'DATA':
            groups[-1]['rows'].append(fields[1:])
    return groups


def long_form(groups):
    out = []
    for g in groups:
        for index, values in enumerate(g['rows']):
            for heading, unit, code, text in zip(g['HEADING'], g['UNIT'], g['TYPE'], values):
                value = float(text) if numeric(code) and text != '' else None
                out.append({'group': g['name'], 'row_index': index, 'heading': heading,
                            'unit': unit or None, 'data_type': code or None,
                            'value': value, 'text': text if text != '' else None})
    return out


def wide(groups, name):
    for g in groups:
        if g['name'] == name:
            rows = []
            for values in g['rows']:
                r = {}
                for heading, code, text in zip(g['HEADING'], g['TYPE'], values):
                    key = heading.lower()
                    if numeric(code):
                        r[key] = float(text) if text != '' else None
                    else:
                        r[key] = text if text != '' else None
                rows.append(r)
            return rows
    raise KeyError(name)


def show(label, value):
    print('  %-60s %s' % (label, value))


def main():
    files = sorted(f for f in os.listdir(LANDING) if f.endswith('.ags'))
    parsed = {f: read(os.path.join(LANDING, f)) for f in files}

    print('Q2  long form: one row per field')
    for f, groups in parsed.items():
        rows = long_form(groups)
        show(f + ' fields', len(rows))
        show(f + ' groups', [(g['name'], len(g['rows']), len(g['HEADING'])) for g in groups])
    allrows = [(f, r) for f, groups in parsed.items() for r in long_form(groups)]
    show('total fields', len(allrows))
    per_group = {}
    for f, r in allrows:
        per_group.setdefault(r['group'], set()).add((f, r['row_index']))
    show('data rows per group (both files)', {k: len(v) for k, v in sorted(per_group.items())})
    headings = {}
    for f, r in allrows:
        headings.setdefault(r['group'], set()).add(r['heading'])
    show('headings per group', {k: len(v) for k, v in sorted(headings.items())})

    print('Q3  quoting')
    descs = [r['text'] for f, r in allrows if r['heading'] == 'GEOL_DESC']
    show('GEOL_DESC fields', len(descs))
    show('GEOL_DESC with a comma', sum(1 for d in descs if ',' in d))
    show('GEOL_DESC with a quote', sum(1 for d in descs if '"' in d))
    show('GEOL_BASE fields numeric', sum(1 for f, r in allrows if r['heading'] == 'GEOL_BASE' and r['value'] is not None))
    show('GEOL_GEOL distinct', sorted({r['text'] for f, r in allrows if r['heading'] == 'GEOL_GEOL'}))

    print('Q4  types, units, nulls')
    show('fields with a value', sum(1 for f, r in allrows if r['value'] is not None))
    show('fields with a numeric type', sum(1 for f, r in allrows if r['data_type'] and numeric(r['data_type'])))
    show('null text fields (AGS null)', sum(1 for f, r in allrows if r['text'] is None))
    show('null text by heading', sorted({(r['heading'], sum(1 for g, s in allrows if s['heading'] == r['heading'] and s['text'] is None)) for f, r in allrows if r['text'] is None}))
    show('LOCA_GL unit/type', sorted({(r['unit'], r['data_type']) for f, r in allrows if r['heading'] == 'LOCA_GL'}))
    show('LOCA_ID texts', sorted(r['text'] for f, r in allrows if r['heading'] == 'LOCA_ID' and r['group'] == 'LOCA'))
    show('LOCA_ID values numeric', sum(1 for f, r in allrows if r['heading'] == 'LOCA_ID' and r['value'] is not None))

    print('Q5  wide LOCA, GEOL, ISPT')
    loca = [dict(r, df_file_name=f) for f, g in parsed.items() for r in wide(g, 'LOCA')]
    geol = [dict(r, df_file_name=f) for f, g in parsed.items() for r in wide(g, 'GEOL')]
    ispt = [dict(r, df_file_name=f) for f, g in parsed.items() for r in wide(g, 'ISPT')]
    show('LOCA rows', len(loca))
    for r in loca:
        show('  %s' % r['loca_id'], (r['loca_gl'], r['loca_fdep'], r['df_file_name'][:10]))
    show('LOCA total drilled m', round(sum(r['loca_fdep'] for r in loca), 2))
    show('LOCA shallowest/deepest seabed', (max(r['loca_gl'] for r in loca), min(r['loca_gl'] for r in loca)))
    show('GEOL rows', len(geol))
    show('ISPT rows', len(ispt))
    refusals = [r for r in ispt if r['ispt_nval'] is None]
    show('ISPT refusals', [(r['loca_id'], r['ispt_top'], r['ispt_rep']) for r in refusals])
    show('ISPT with N', len(ispt) - len(refusals))

    print('Q7+ ground model')
    def unit_of(r):
        for g in geol:
            if g['loca_id'] == r['loca_id'] and g['geol_top'] <= r['ispt_top'] < g['geol_base']:
                return g['geol_geol']
    by_unit = {}
    for r in ispt:
        by_unit.setdefault(unit_of(r), []).append(r)
    for unit, rows in sorted(by_unit.items()):
        ns = [r['ispt_nval'] for r in rows if r['ispt_nval'] is not None]
        show(unit, (len(rows), len(ns), round(sum(ns) / len(ns), 1) if ns else None,
                    min(ns) if ns else None, max(ns) if ns else None,
                    sum(1 for r in rows if r['ispt_nval'] is None)))
    for campaign in ('2026-06-02', '2026-06-16'):
        g = [r for r in geol if r['df_file_name'].startswith(campaign)]
        show('campaign %s strata rows' % campaign, len(g))
    for loc in loca:
        strata = [g for g in geol if g['loca_id'] == loc['loca_id']]
        clay = sum(g['geol_base'] - g['geol_top'] for g in strata if 'CLAY' in g['geol_desc'])
        sand = [g for g in strata if g['geol_geol'] == 'EGMOND GROUND FORMATION'][0]
        tests = [r for r in ispt if r['loca_id'] == loc['loca_id']]
        show('%s strata/clay m/egmond top/egmond thick/spt/refusals/maxN' % loc['loca_id'],
             (len(strata), round(clay, 2), sand['geol_top'], round(sand['geol_base'] - sand['geol_top'], 2),
              len(tests), sum(1 for t in tests if t['ispt_nval'] is None),
              max((t['ispt_nval'] for t in tests if t['ispt_nval'] is not None), default=None)))
    egm = [g for g in geol if g['geol_geol'] == 'EGMOND GROUND FORMATION']
    show('Egmond total thickness over 6 holes', round(sum(g['geol_base'] - g['geol_top'] for g in egm), 2))
    return 0


if __name__ == '__main__':
    sys.exit(main())

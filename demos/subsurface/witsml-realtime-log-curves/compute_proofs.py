"""The asserted values of this demo, computed by lxml (libxml2) and DuckDB from the files the demo
ships.

    pip install lxml duckdb pandas
    python compute_proofs.py

WITSML has no open reader of log data to ask, so the document is taken apart by libxml2 and its
rows are split and typed by DuckDB's CSV and JSON functions, by the mnemonic list each log gives.
"""
import glob
import json
import os
import sys

import duckdb
import pandas as pd
from lxml import etree

HERE = os.path.dirname(os.path.abspath(__file__))


def local(node, name):
    return node.xpath('.//*[local-name()=$n]', n=name)


def text(node, name):
    found = local(node, name)
    return found[0].text if found else None


def feed(path):
    """(names, rows of text, null of each name, well, wellbore) of a document, and its torn rows."""
    root = etree.parse(path).getroot()
    sets = local(root, 'ChannelSet')
    if sets:
        names = [text(local(sets[0], 'Index')[0], 'Mnemonic')] + [text(c, 'Mnemonic') for c in local(sets[0], 'Channel')]
        body = json.loads([d for d in local(sets[0], 'Data') if len(d) == 0][0].text)
        return names, [[None if v is None else str(v) for part in row for v in part] for row in body], {}, None, \
            local(root, 'Wellbore')[0].xpath('string(*[local-name()="Title"])'), 0
    infos = local(root, 'logCurveInfo')
    listed = text(root, 'mnemonicList')
    names = listed.split(',') if listed else [
        text(c, 'mnemonic') for c in sorted(infos, key=lambda c: int(text(c, 'columnIndex')))]
    general = [n for n in local(root, 'nullValue') if etree.QName(n.getparent()).localname == 'log'][0].text
    nulls = {text(c, 'mnemonic'): text(c, 'nullValue') or general for c in infos}
    delimiter = text(root, 'dataDelimiter') or ','
    rows = [d.text.split(delimiter) for d in local(root, 'data')]
    whole = [r for r in rows if len(r) == len(names)]
    return names, whole, nulls, text(root, 'nameWell'), text(root, 'nameWellbore'), len(rows) - len(whole)


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    frames = []
    for path in sorted(glob.glob(os.path.join(HERE, 'data', 'landing', '*.xml'))):
        names, rows, nulls, well, bore, torn = feed(path)
        frame = pd.DataFrame(rows, columns=names)
        for name in names:
            frame.loc[frame[name] == nulls.get(name), name] = None
        frame['file'], frame['well'], frame['bore'] = os.path.basename(path), well, bore
        frame['n'] = range(len(frame))
        frames.append(frame)
        print(os.path.basename(path), names, len(rows), 'torn', torn, '|', well, '|', bore)
    db = duckdb.connect()
    db.register('raw', pd.concat(frames, ignore_index=True))
    db.sql('''CREATE VIEW feed AS SELECT file, well, bore, n, CAST(DEPT AS DOUBLE) dept, CAST(ROP AS DOUBLE) rop,
        CAST(WOB AS DOUBLE) wob, CAST(TQ AS DOUBLE) tq, CAST(GAS AS DOUBLE) gas FROM raw''')
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('rows', '''SELECT file, bore, COUNT(*) n, MIN(dept) top, MAX(dept) base, COUNT(rop) rop, COUNT(wob) wob, COUNT(tq) tq,
        COUNT(gas) gas FROM feed GROUP BY ALL ORDER BY file''')
    ask('means', '''SELECT file, ROUND(AVG(rop), 4) rop, ROUND(AVG(wob), 4) wob, ROUND(AVG(tq), 4) tq, ROUND(AVG(gas), 4) gas,
        ROUND(MAX(rop), 2) fastest, ROUND(MAX(gas), 2) peak_gas FROM feed GROUP BY ALL ORDER BY file''')
    ask('probe', '''SELECT file, dept, rop, wob, tq, gas FROM feed WHERE (file LIKE '%A-12%' AND dept = 1520)
        OR (file LIKE '%B-4%' AND dept IN (2128, 2129)) OR (file LIKE '%C-9%' AND dept = 2805.5) ORDER BY file, dept''')
    ask('missing depth', "SELECT COUNT(*) n FROM feed WHERE file LIKE '%B-4%' AND dept = 2128.5")
    ask('values', 'SELECT SUM((rop IS NOT NULL)::INT + (wob IS NOT NULL)::INT + (tq IS NOT NULL)::INT + (gas IS NOT NULL)::INT) live FROM feed')
    ask('gas shows', 'SELECT bore, COUNT(*) n, MIN(dept) first FROM feed WHERE gas > 2 GROUP BY bore ORDER BY bore')
    ask('energy', '''SELECT bore, ROUND(AVG(wob / rop), 5) wob_per_rop FROM feed WHERE wob IS NOT NULL AND rop > 0
        GROUP BY bore ORDER BY bore''')
    ask('total', 'SELECT COUNT(*) n, COUNT(DISTINCT bore) bores, MIN(dept) lo, MAX(dept) hi, COUNT(tq) tq FROM feed')


if __name__ == '__main__':
    main()

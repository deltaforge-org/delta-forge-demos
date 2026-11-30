"""The asserted values of this demo, computed by dlisio (Equinor's LIS reader) and DuckDB from the files
the demo ships.

    pip install dlisio duckdb pandas
    python compute_proofs.py
"""
import glob
import os
import sys

import dlisio
import duckdb
import pandas as pd
from dlisio.common import Actions, ErrorHandler

HERE = os.path.dirname(os.path.abspath(__file__))


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    frames, tables = [], []
    for path in sorted(glob.glob(os.path.join(HERE, 'data', 'landing', '*.lis'))):
        name = os.path.basename(path)
        with dlisio.lis.load(path, error_handler=ErrorHandler(critical=Actions.SWALLOW)) as files:
            f = files[0]
            print(name, len(files), 'logical file, header', f.header().file_name.strip(), 'reel comment', f.reel.header().comment.strip(),
                  'comments', [c.message for c in f.flic_comment()])
            for number, spec in enumerate(f.data_format_specs(), 1):
                c = dlisio.lis.curves(f, spec)
                frame = pd.DataFrame({n.strip().lower(): c[n].astype(float) for n in c.dtype.names})
                for k in range(len(frame)):
                    for at, curve in enumerate(frame.columns):
                        v = frame.iloc[k, at]
                        frames.append((name, number, k + 1, curve, None if v == -999.25 else float(v)))
            for w in f.wellsite_data():
                for at, row in enumerate(w.table(simple=True), 1):
                    for mnemonic in row.dtype.names:
                        v = row[mnemonic]
                        tables.append((name, w.table_name().strip(), at, mnemonic.strip(), v if isinstance(v, float) else None,
                                       None if isinstance(v, float) else str(v).strip()))
    db = duckdb.connect()
    db.register('v', pd.DataFrame(frames, columns=['file', 'layout', 'frame', 'curve', 'value']))
    db.register('t', pd.DataFrame(tables, columns=['file', 'tab', 'row', 'name', 'value', 'text']))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('layouts', '''SELECT file, layout, COUNT(DISTINCT frame) frames, COUNT(DISTINCT curve) curves, COUNT(*) n, COUNT(value) live
        FROM v GROUP BY ALL ORDER BY ALL''')
    ask('curves', '''SELECT file, layout, curve, ROUND(MIN(value), 4) lo, ROUND(MAX(value), 4) hi, ROUND(AVG(value), 4) mean, COUNT(value) live
        FROM v GROUP BY ALL ORDER BY ALL''')
    ask('tables', 'SELECT * FROM t WHERE file LIKE \'%run2.lis\' ORDER BY tab, row, name')
    ask('same', '''SELECT COUNT(*) n, MAX(ABS(a.value - b.value)) worst FROM v a JOIN v b USING (layout, frame, curve)
        WHERE a.file LIKE '%run2.lis' AND b.file LIKE '%copy.lis' ''')
    ask('repeat', '''SELECT COUNT(*) pairs, ROUND(MAX(ABS(r.value - m.value)), 4) worst, ROUND(AVG(r.value - m.value), 4) shift
        FROM v r JOIN v rd ON rd.file = r.file AND rd.layout = 2 AND rd.frame = r.frame AND rd.curve = 'dept'
        JOIN v md ON md.file = r.file AND md.layout = 1 AND md.curve = 'dept' AND md.value = rd.value
        JOIN v m ON m.file = r.file AND m.layout = 1 AND m.frame = md.frame AND m.curve = 'gr'
        WHERE r.layout = 2 AND r.curve = 'grre' ''')
    ask('pad', '''SELECT MAX(d.value) top, MIN(d.value) base, COUNT(*) n FROM v n JOIN v d USING (file, layout, frame)
        WHERE n.curve = 'nphi' AND n.value IS NULL AND d.curve = 'dept' AND file LIKE '%run2.lis' ''')


if __name__ == '__main__':
    main()

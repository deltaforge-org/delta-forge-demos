"""The asserted values of this demo, computed by dlisio (Equinor's DLIS reader) and DuckDB from the
files the demo ships.

    pip install dlisio duckdb numpy pandas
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
    inventory, curves, waves, meta = [], [], [], []
    for path in sorted(glob.glob(os.path.join(HERE, 'data', 'landing', '*.dlis'))):
        name = os.path.basename(path)
        # dlisio's own way of reading what is before the damage.
        with dlisio.dlis.load(path, error_handler=ErrorHandler(critical=Actions.SWALLOW)) as files:
            for number, f in enumerate(files, 1):
                frames = {fr.name: fr.curves() for fr in f.frames}
                inventory.append((name, number, f.fileheader.id, int(f.fileheader.sequencenr), len(f.frames),
                                  len(f.channels), sum(len(c) for c in frames.values())))
                c = pd.DataFrame({k.lower(): frames['CURVES'][k] for k in ('TDEP', 'GR', 'RHOB', 'NPHI', 'CALI')})
                c['file'], c['logical_file'] = name, number
                curves.append(c)
                w = frames['WAVEFORM']
                for i in range(len(w)):
                    for k, v in enumerate(w['WF1'][i]):
                        waves.append((name, number, i + 1, float(w['WDEP'][i]), k, int(v)))
                o = f.origins[0]
                meta.append((name, number, o.well_name, o.run_nr[0], o.field_name, o.company, o.order_nr,
                             {p.name: p.values[0] for p in f.parameters}['MUD-DENSITY'], f.equipments[0].serial_number,
                             f.comments[0].text[0], f.zones[0].minimum, f.zones[0].maximum, f.tools[0].description))
    db = duckdb.connect()
    db.register('inventory', pd.DataFrame(inventory, columns=['file', 'lf', 'header', 'seq', 'frames', 'channels', 'records']))
    db.register('curves', pd.concat(curves, ignore_index=True))
    db.register('waves', pd.DataFrame(waves, columns=['file', 'lf', 'frame_number', 'depth', 'k', 'v']))
    db.register('meta', pd.DataFrame(meta, columns=['file', 'lf', 'well', 'run', 'field', 'company', 'order_nr', 'mud',
                                                    'serial', 'remark', 'zmin', 'zmax', 'tool']))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('inventory', 'FROM inventory')
    ask('metadata', 'FROM meta')
    ask('passes', '''SELECT file, logical_file, COUNT(*) n, ROUND(MIN(tdep), 4) top, ROUND(MAX(tdep), 4) base,
        ROUND(AVG(gr), 4) gr, ROUND(AVG(rhob), 5) rhob, ROUND(MAX(cali), 2) cali FROM curves GROUP BY ALL ORDER BY ALL''')
    ask('repeat against main', '''SELECT COUNT(*) pairs, ROUND(MAX(ABS(r.gr - m.gr)), 3) worst_gr, ROUND(MAX(ABS(r.rhob - m.rhob)), 4) worst_rhob, COUNT(*) FILTER (WHERE ABS(r.rhob - m.rhob) > 0.025) rhob_out,
        ROUND(AVG(ABS(r.gr - m.gr)), 4) mean_gr FROM curves r JOIN curves m ON m.file = r.file AND m.logical_file = 1
        AND ROUND(m.tdep * 10000) = ROUND(r.tdep * 10000) WHERE r.logical_file = 2''')
    ask('nearest', '''SELECT ROUND(tdep,4) d, ROUND(gr,3) gr, ROUND(rhob,4) rhob, ROUND(nphi,4) nphi FROM curves
        WHERE logical_file = 1 AND file LIKE '%A-7%' ORDER BY tdep LIMIT 3''')
    ask('waveform', '''SELECT file, COUNT(DISTINCT frame_number) frames, COUNT(*) n, MIN(v) lo, MAX(v) hi,
        SUM(v) total, ROUND(MAX(depth), 4) deepest FROM waves WHERE lf = 1 GROUP BY file ORDER BY file''')
    ask('one waveform', "SELECT k, v FROM waves WHERE lf = 1 AND file LIKE '%A-7%' AND frame_number = 100 ORDER BY k")
    ask('values', '''SELECT file, COUNT(*) n FROM (SELECT file, lf FROM waves UNION ALL SELECT file, lf FROM waves
        WHERE k = 0) GROUP BY file''')
    ask('values in all', '''SELECT file, 5 * (SELECT COUNT(*) FROM curves c WHERE c.file = i.file)
        + 17 * (SELECT COUNT(*) FROM waves w WHERE w.file = i.file AND w.k = 0) AS n
        FROM (SELECT DISTINCT file FROM inventory) i ORDER BY file''')
    ask('promised and delivered', '''SELECT (SELECT COUNT(*) FROM waves WHERE file LIKE '%A-9%' AND k = 0) wave_frames,
        (SELECT COUNT(*) FROM curves WHERE file LIKE '%A-9%') curve_frames''')


if __name__ == '__main__':
    main()

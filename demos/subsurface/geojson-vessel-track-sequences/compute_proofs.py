"""The asserted values of this demo, computed by GDAL (through pyogrio) and DuckDB from the files the
demo ships.

    pip install pyogrio geopandas duckdb
    python compute_proofs.py
"""
import glob
import os
import sys

import duckdb
import pandas as pd
import pyogrio

HERE = os.path.dirname(os.path.abspath(__file__))


def read(folder):
    frames = []
    for path in sorted(glob.glob(os.path.join(HERE, 'data', folder, '*'))):
        frame = pyogrio.read_dataframe(path, use_arrow=False)
        plain = pd.DataFrame(frame.drop(columns='geometry'))
        plain['file'] = os.path.basename(path)
        plain['kind'] = [None if g is None else g.geom_type for g in frame.geometry]
        plain['points'] = [None if g is None else len(g.coords) for g in frame.geometry]
        plain['x0'] = [None if g is None else g.coords[0][0] for g in frame.geometry]
        plain['y0'] = [None if g is None else g.coords[0][1] for g in frame.geometry]
        plain['x1'] = [None if g is None else g.coords[-1][0] for g in frame.geometry]
        print(os.path.basename(path), len(plain), list(frame.columns))
        frames.append(plain)
    return pd.concat(frames, ignore_index=True)


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    db = duckdb.connect()
    db.register('positions', read('positions'))
    db.register('tracks', read('lines'))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('files', 'SELECT file, COUNT(*) n, COUNT(kind) fixes, MIN(report) lo, MAX(report) hi FROM positions GROUP BY file ORDER BY file')
    ask('vessels', '''SELECT vessel, COUNT(*) n, COUNT(kind) fixes, COUNT(speed_kn) speeds, ROUND(AVG(speed_kn), 4) mean,
        COUNT(*) FILTER (WHERE on_line) on_line FROM positions GROUP BY vessel ORDER BY vessel''')
    ask('roles', 'SELECT role, COUNT(*) n, COUNT(DISTINCT vessel) vessels, MAX(speed_kn) hi FROM positions GROUP BY role ORDER BY role')
    ask('nofix', 'SELECT report FROM positions WHERE kind IS NULL ORDER BY report')
    ask('one', 'SELECT vessel, speed_kn, x0, y0 FROM positions WHERE report = 12107')
    ask('tracks', 'SELECT file, sail_line, vessel, shots, kind, points, x0, y0, x1 FROM tracks ORDER BY sail_line')
    ask('totals', 'SELECT COUNT(*) n, COUNT(kind) fixes, SUM(speed_kn) s, COUNT(*) FILTER (WHERE on_line) l FROM positions')
    ask('joined', '''SELECT t.sail_line, COUNT(*) reports FROM tracks t JOIN positions p ON p.vessel = t.vessel
        AND LEFT(p.file, 10) = LEFT(t.file, 10) AND p.on_line GROUP BY 1 ORDER BY 1''')


if __name__ == '__main__':
    main()

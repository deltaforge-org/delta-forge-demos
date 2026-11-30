"""The asserted values of this demo, computed by xtgeo (Equinor's grid library) and DuckDB from the file
the demo ships.

    pip install xtgeo duckdb pandas
    python compute_proofs.py
"""
import os
import sys

import duckdb
import numpy as np
import pandas as pd
import xtgeo

HERE = os.path.dirname(os.path.abspath(__file__))
PATH = os.path.join(HERE, 'data', 'model', 'fault_block.grdecl')


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    grid = xtgeo.grid_from_file(PATH, fformat='grdecl')
    ni, nj, nk = grid.dimensions
    corners = grid.get_xyz_corners()
    props = {n: xtgeo.gridproperty_from_file(PATH, fformat='grdecl', name=n, grid=grid) for n in ('PORO', 'PERMX')}
    bulk = grid.get_bulk_volume(name='BULK', asmasked=False)
    actnum = grid.get_actnum().values
    rows = []
    for (i, j, k) in np.ndindex(ni, nj, nk):
        row = dict(i=i + 1, j=j + 1, k=k + 1, active=int(actnum[i, j, k]), bulk=float(bulk.values[i, j, k]))
        row.update({n: float(p.values.data[i, j, k]) for n, p in props.items()})
        for c in range(8):
            for a, axis in enumerate('xyz'):
                row['%s%d' % (axis, c + 1)] = float(corners[3 * c + a].values.data[i, j, k])
        rows.append(row)
    db = duckdb.connect()
    db.register('cells', pd.DataFrame(rows))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    print('dims', ni, nj, nk, 'active', int(actnum.sum()))
    ask('cells', 'SELECT COUNT(*) n, SUM(active) active, MIN(i) i0, MAX(i) i1, MAX(j) j1, MAX(k) k1 FROM cells')
    ask('box', 'SELECT MIN(x1) x0, MAX(x2) x1, MIN(y1) y0, MAX(y3) y1, MIN(z1) z0, MAX(z8) z1 FROM cells')
    ask('a cell', 'SELECT x1, x2, y1, y3, z1, z2, z3, z4, z5, z8 FROM cells WHERE i = 6 AND j = 4 AND k = 2')
    ask('volumes', 'SELECT k, COUNT(*) n, ROUND(SUM(bulk), 0) v FROM cells WHERE active = 1 GROUP BY k ORDER BY k')
    ask('throw', '''SELECT w.k, COUNT(*) pairs, MIN(e.z1 - w.z2) lo, MAX(e.z1 - w.z2) hi FROM cells w JOIN cells e
        ON e.i = w.i + 1 AND e.j = w.j AND e.k = w.k WHERE w.i = 6 GROUP BY w.k ORDER BY w.k''')
    ask('faulted columns', '''SELECT w.i, COUNT(*) n FROM cells w JOIN cells e ON e.i = w.i + 1 AND e.j = w.j AND e.k = w.k
        WHERE ABS(e.z1 - w.z2) > 0.01 GROUP BY w.i''')
    ask('juxtaposed', '''SELECT w.k AS west_layer, e.k AS east_layer, COUNT(*) pairs,
        ROUND(AVG(LEAST(w.z6, e.z5) - GREATEST(w.z2, e.z1)), 3) overlap_m
        FROM cells w JOIN cells e ON e.i = w.i + 1 AND e.j = w.j WHERE w.i = 6
        AND LEAST(w.z6, e.z5) > GREATEST(w.z2, e.z1) GROUP BY 1, 2 ORDER BY 1, 2''')
    ask('sand to sand', '''SELECT COUNT(*) pairs, ROUND(SUM((LEAST(w.z6, e.z5) - GREATEST(w.z2, e.z1)) * 100), 1) area FROM cells w
        JOIN cells e ON e.i = w.i + 1 AND e.j = w.j WHERE w.i = 6 AND w.PERMX > 100 AND e.PERMX > 100
        AND LEAST(w.z6, e.z5) > GREATEST(w.z2, e.z1)''')
    ask('pore volume', 'SELECT ROUND(SUM(bulk * PORO), 1) pv FROM cells WHERE active = 1')
    ask('props', 'SELECT k, ROUND(AVG(PORO), 6) poro, ROUND(AVG(PERMX), 4) perm FROM cells GROUP BY k ORDER BY k')


if __name__ == '__main__':
    main()

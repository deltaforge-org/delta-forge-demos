"""The asserted values of this demo, computed by resqpy and HDF5 (through h5py) and by DuckDB from the
files the demo ships.

    pip install resqpy h5py duckdb
    python compute_proofs.py
"""
import os
import sys

import duckdb
import h5py
import numpy as np
import pandas as pd
import resqpy.model
import resqpy.property
import resqpy.surface

HERE = os.path.dirname(os.path.abspath(__file__))
EPC = os.path.join(HERE, 'data', 'handover', 'skarvtind_sector.epc')


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    model = resqpy.model.Model(EPC)
    kinds = {}
    for part in model.parts():
        kinds[model.type_of_part(part)] = kinds.get(model.type_of_part(part), 0) + 1
    print('parts', len(model.parts()), kinds)
    rows = []
    for part in sorted(model.parts()):
        kind = model.type_of_part(part)
        if kind in ('obj_ContinuousProperty', 'obj_DiscreteProperty', 'obj_CategoricalProperty'):
            prop = resqpy.property.Property(model, uuid=model.uuid_for_part(part))
            a = prop.array_ref(masked=False)
            for (k, j, i), v in np.ndenumerate(a):
                rows.append((prop.title, kind, k, j, i, None if np.isnan(float(v)) else float(v)))
            print(prop.title, kind, a.shape, a.dtype, prop.property_kind(), prop.uom())
    for part in model.parts_list_of_type('PointSetRepresentation'):
        picks = resqpy.surface.PointSet(model, uuid=model.uuid_for_part(part)).full_array_ref()
        print('picks', picks.shape, 'sum', picks.sum(), 'shallowest', picks[:, 2].min(), 'deepest', picks[:, 2].max(), 'fourth', picks[3])
    db = duckdb.connect()
    db.register('cells', pd.DataFrame(rows, columns=['title', 'kind', 'k', 'j', 'i', 'v']))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('properties', '''SELECT title, kind, COUNT(*) n, COUNT(v) live, ROUND(MIN(v), 4) lo, ROUND(MAX(v), 4) hi, ROUND(AVG(v), 5) mean
        FROM cells GROUP BY ALL ORDER BY title''')
    ask('probe', 'SELECT title, ROUND(v, 4) v FROM cells WHERE k = 2 AND j = 3 AND i = 7 ORDER BY title')
    ask('missing', 'SELECT title, k, j, i FROM cells WHERE v IS NULL')
    ask('layers', "SELECT k, COUNT(v) n, ROUND(AVG(v), 6) poro FROM cells WHERE title = 'PORO' GROUP BY k ORDER BY k")
    ask('facies', "SELECT CAST(v AS INT) f, COUNT(*) n FROM cells WHERE title = 'FACIES' GROUP BY 1 ORDER BY 1")
    ask('pore volume', '''SELECT COUNT(*) net_cells, ROUND(SUM(p.v * 10000), 3) pv FROM cells p JOIN cells n USING (k, j, i)
        WHERE p.title = 'PORO' AND n.title = 'NTG' AND n.v = 1 AND p.v IS NOT NULL''')
    ask('perm by facies', '''SELECT CAST(f.v AS INT) facies, ROUND(AVG(p.v), 3) perm FROM cells p JOIN cells f USING (k, j, i)
        WHERE p.title = 'PERMX' AND f.title = 'FACIES' GROUP BY 1 ORDER BY 1''')
    print()
    with h5py.File(EPC[:-4] + '.h5', 'r') as f:
        found = []
        f.visititems(lambda n, o: found.append((n.split('/')[-1], o.shape, str(o.dtype), float(np.nansum(o[()]))))
                     if isinstance(o, h5py.Dataset) else None)
    for x in sorted(found):
        print('hdf5', x)


if __name__ == '__main__':
    main()

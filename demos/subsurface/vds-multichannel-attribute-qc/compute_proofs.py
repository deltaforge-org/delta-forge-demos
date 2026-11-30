"""The asserted values of this demo, computed by OpenVDS (the format's reference implementation) and
DuckDB from the files the demo ships.

    pip install openvds duckdb numpy pandas
    python compute_proofs.py
"""
import os
import sys

import duckdb
import numpy as np
import openvds
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))


def read(path, channel):
    """Every value of a channel, with the annotated coordinate of each axis."""
    handle = openvds.open(openvds.VDSFileOpenOptions(path.replace(os.sep, '/')))
    layout, manager = openvds.getLayout(handle), openvds.getAccessManager(handle)
    count = layout.getDimensionality()
    sizes = [layout.getDimensionNumSamples(d) for d in range(count)]
    names = [layout.getDimensionName(d).lower() for d in range(count)]
    described = layout.getChannelDescriptor(channel)
    coords = [np.linspace(layout.getDimensionMin(d), layout.getDimensionMax(d), sizes[d]) for d in range(count)]
    per_trace = described.mapping == openvds.VolumeDataMapping.PerTrace
    if per_trace:
        sizes[0], coords[0] = described.mappedValueCount, np.arange(described.mappedValueCount)
    request = manager.requestVolumeSubset((0,) * count, tuple(sizes), dimensionsND=openvds.DimensionsND.Dimensions_012,
                                          lod=0, channel=channel, format=openvds.VolumeDataFormat.Format_R32)
    data = np.array(request.data, np.float32).reshape(tuple(reversed(sizes)))
    absent = described.noValue if described.useNoValue else None
    grid = np.meshgrid(*[coords[d] for d in reversed(range(count))], indexing='ij')
    frame = pd.DataFrame({names[d]: grid[count - 1 - d].ravel() for d in range(count)})
    frame['k'] = np.tile(np.arange(sizes[0]), len(frame) // sizes[0])
    values = data.ravel().astype(float)
    frame['v'] = pd.array([None if absent is not None and v == absent else v for v in values], dtype='Float64')
    print(os.path.basename(path), 'channel', channel, described.name, names, sizes, 'per trace' if per_trace else '')
    openvds.close(handle)
    return frame


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    stack = os.path.join(HERE, 'data', 'stack', '2026-07-02_hild_stack.vds')
    db = duckdb.connect()
    for name, frame in [('amp', read(stack, 0)), ('fold', read(stack, 1)), ('live', read(stack, 2)),
                        ('gathers', read(os.path.join(HERE, 'data', 'gathers', '2026-07-03_hild_gathers.vds'), 0))]:
        db.register(name, frame)
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('channels', """SELECT 'amp' c, COUNT(*) n, COUNT(v) live, ROUND(MIN(v), 3) lo, ROUND(MAX(v), 3) hi, ROUND(SUM(ABS(v)), 2) s FROM amp
        UNION ALL SELECT 'fold', COUNT(*), COUNT(v), MIN(v), MAX(v), SUM(v) FROM fold
        UNION ALL SELECT 'live', COUNT(*), COUNT(v), MIN(v), MAX(v), SUM(v) FROM live""")
    ask('agree', """SELECT l.v AS live, COUNT(*) traces, SUM(f.f) AS fold_sum, SUM(a.n) AS amp_live FROM live l
        JOIN (SELECT inline, crossline, SUM(v) f FROM fold GROUP BY ALL) f USING (inline, crossline)
        JOIN (SELECT inline, crossline, COUNT(v) n FROM amp GROUP BY ALL) a USING (inline, crossline)
        GROUP BY l.v ORDER BY l.v""")
    ask('hole', 'SELECT MIN(inline) i0, MAX(inline) i1, MIN(crossline) x0, MAX(crossline) x1, COUNT(*) n FROM live WHERE v = 0')
    ask('probe', """SELECT a.k, ROUND(a.v, 3) amp, f.v fold FROM amp a JOIN fold f USING (inline, crossline, k)
        WHERE inline = 1105 AND crossline = 2014 AND k IN (0, 24, 25, 49) ORDER BY k""")
    ask('z', 'SELECT MIN(sample) z0, MAX(sample) z1 FROM amp')
    ask('fold of the live', """SELECT ROUND(AVG(f.v), 4) mean_fold, MIN(f.v) lo, MAX(f.v) hi FROM fold f
        JOIN live l USING (inline, crossline) WHERE l.v = 1""")
    ask('weighted', """SELECT ROUND(SUM(a.v * a.v * f.v) / SUM(f.v), 4) w FROM amp a JOIN fold f USING (inline, crossline, k)
        WHERE a.v IS NOT NULL""")
    ask('gathers', """SELECT COUNT(*) n, COUNT(DISTINCT (inline, crossline)) places, COUNT(DISTINCT "offset") offsets,
        MIN("offset") o0, MAX("offset") o1, ROUND(SUM(ABS(v)), 2) s FROM gathers""")
    ask('by offset', """SELECT "offset" o, COUNT(*) n, ROUND(MAX(v), 3) hi, ROUND(SQRT(AVG(v * v)), 4) rms FROM gathers
        GROUP BY 1 ORDER BY 1""")
    ask('one gather', """SELECT "offset" o, ROUND(v, 3) v FROM gathers WHERE inline = 1104 AND crossline = 2006 AND k = 20
        ORDER BY 1""")


if __name__ == '__main__':
    main()

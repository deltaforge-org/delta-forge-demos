"""The asserted values of this demo, computed by segyio (Equinor's SEG-Y library) and DuckDB from
the files the demo ships.

    pip install segyio duckdb numpy pandas
    python compute_proofs.py

segyio does not open a file that is cut inside a trace, so it is given a copy of that one cut back
to its last whole trace.
"""
import glob
import os
import sys
import tempfile

import duckdb
import numpy as np
import pandas as pd
import segyio
from segyio import TraceField as T

HERE = os.path.dirname(os.path.abspath(__file__))
WANT = {'field_record': T.FieldRecord, 'trace_number': T.TraceNumber, 'energy_source_point': T.EnergySourcePoint,
        'ensemble': T.CDP, 'trace_id': T.TraceIdentificationCode, 'shot_offset': T.offset,
        'receiver_elevation': T.ReceiverGroupElevation, 'source_elevation': T.SourceSurfaceElevation,
        'datum': T.ReceiverDatumElevation, 'elevation_scalar': T.ElevationScalar,
        'coordinate_scalar': T.SourceGroupScalar, 'source_x': T.SourceX, 'group_x': T.GroupX, 'group_y': T.GroupY,
        'weathering_velocity': T.WeatheringVelocity, 'source_static_ms': T.SourceStaticCorrection,
        'receiver_static_ms': T.GroupStaticCorrection, 'delay_ms': T.DelayRecordingTime,
        'sweep_start_hz': T.SweepFrequencyStart, 'sweep_end_hz': T.SweepFrequencyEnd, 'day_of_year': T.DayOfYear,
        'hour': T.HourOfDay, 'minute': T.MinuteOfHour, 'low_cut_hz': T.LowCutFrequency}


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    traces, samples, reels = [], [], []
    for path in sorted(glob.glob(os.path.join(HERE, 'data', 'landing', '*.sgy'))):
        name = os.path.basename(path)
        body = open(path, 'rb').read()
        size = 240 + 4 * 120
        whole = 3600 + (len(body) - 3600) // size * size
        with tempfile.NamedTemporaryFile(suffix='.sgy', delete=False) as copy:
            copy.write(body[:whole])
        with segyio.open(copy.name, ignore_geometry=True) as f:
            reels.append(dict(file=name, left_over=len(body) - whole,
                              **{str(k): int(v) for k, v in f.bin.items() if int(v)}))
            text = segyio.tools.wrap(f.text[0]).splitlines()
            print(name, [l.strip() for l in text[:5]], len(f.text[0]) // 80)
            head = pd.DataFrame({k: f.attributes(v)[:] for k, v in WANT.items()})
            head['file'], head['n'] = name, np.arange(len(head)) + 1
            traces.append(head)
            data = f.trace.raw[:]
            frame = pd.DataFrame({'file': name, 'n': np.repeat(np.arange(len(data)) + 1, data.shape[1]),
                                  'k': np.tile(np.arange(data.shape[1]), len(data)), 'v': data.ravel().astype(float)})
            samples.append(frame)
        os.unlink(copy.name)
    db = duckdb.connect()
    db.register('traces', pd.concat(traces, ignore_index=True))
    db.register('samples', pd.concat(samples, ignore_index=True))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    for r in reels:
        print(r)
    ask('traces', '''SELECT file, COUNT(*) n, COUNT(DISTINCT field_record) shots, COUNT(*) FILTER (WHERE trace_id = 2) dead,
        MIN(day_of_year) d FROM traces GROUP BY file ORDER BY file''')
    ask('coordinates', '''SELECT file, MIN(source_x) / 10.0 sx0, MAX(source_x) / 10.0 sx1, MIN(group_x) / 10.0 gx0,
        MAX(group_x) / 10.0 gx1, MIN(group_y) / 10.0 gy, MIN(shot_offset) o0, MAX(shot_offset) o1
        FROM traces GROUP BY file ORDER BY file''')
    ask('elevation', '''SELECT file, MIN(receiver_elevation) / 100.0 lo, MAX(receiver_elevation) / 100.0 hi,
        MIN(datum) / 100.0 datum, MIN(source_static_ms) ss0, MAX(source_static_ms) ss1, MIN(receiver_static_ms) rs0,
        MAX(receiver_static_ms) rs1, SUM(source_static_ms + receiver_static_ms) total,
        ROUND(AVG(receiver_elevation) / 100.0, 4) mean FROM traces GROUP BY file ORDER BY file''')
    ask('sweep', '''SELECT COUNT(*) n, MIN(sweep_start_hz) a, MAX(sweep_end_hz) b, MIN(low_cut_hz) c,
        MIN(weathering_velocity) wv FROM traces''')
    ask('clock', '''SELECT file, MIN(hour * 60 + minute) first, MAX(hour * 60 + minute) last FROM traces GROUP BY file ORDER BY file''')
    ask('one trace', '''SELECT * FROM traces WHERE file LIKE '%TS-01%' AND n = 34''')
    ask('static outside', '''SELECT file, COUNT(*) FILTER (WHERE receiver_static_ms
        <> -TRUNC((receiver_elevation - datum) / 190.0)) odd FROM traces GROUP BY file ORDER BY file''')
    ask('energy', '''SELECT s.file, COUNT(*) samples, ROUND(SUM(ABS(v)), 3) total, ROUND(MAX(v), 4) hi, ROUND(MIN(v), 4) lo,
        COUNT(*) FILTER (WHERE v = 0) zero FROM samples s GROUP BY s.file ORDER BY s.file''')
    ask('dead channel energy', '''SELECT t.trace_id, ROUND(SUM(ABS(v)), 3) total, COUNT(DISTINCT (t.file, t.n)) traces FROM samples s
        JOIN traces t ON t.file = s.file AND t.n = s.n GROUP BY t.trace_id ORDER BY t.trace_id''')
    ask('samples of a trace', '''SELECT file, k, ROUND(v, 4) v FROM samples WHERE file LIKE '%TS-03%' AND n = 1 AND k IN (0, 1, 2, 119) ORDER BY k''')


if __name__ == '__main__':
    main()

"""Write three field SEG-Y lines with segyio, an independent SEG-Y library (Equinor).

    pip install segyio numpy
    python generate_data.py

The survey is invented. Line 2 is delivered by a transfer that stopped inside a trace.
"""
import os

import numpy as np
import segyio
from segyio import BinField, TraceField as T

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')
SAMPLES, DT = 120, 4000
CHANNELS = 24


def line(name, number, shots, seed, julian):
    spec = segyio.spec()
    spec.format, spec.samples, spec.tracecount = 5, np.arange(SAMPLES) * DT / 1000.0, shots * CHANNELS
    path = os.path.join(OUT, name)
    with segyio.create(path, spec) as f:
        f.text[0] = segyio.create_text_header({
            1: 'CLIENT NORDHAVET PETROLEUM   AREA TUNDRA SOUTH   CREW 14',
            2: 'LINE TS-%02d   VIBROSEIS   SWEEP 8-72 HZ 12000 MS' % number,
            3: 'DATUM 420 M   REPLACEMENT VELOCITY 1900 M/S',
            4: 'COORDINATES IN DECIMETRES, ELEVATIONS IN CENTIMETRES',
            5: 'SHOT DATE 2026 DAY %d' % julian})
        f.bin.update({BinField.JobID: 5214, BinField.LineNumber: number, BinField.ReelNumber: 900 + number,
                      BinField.Traces: CHANNELS, BinField.AuxTraces: 0, BinField.Interval: DT,
                      BinField.IntervalOriginal: 2000, BinField.Samples: SAMPLES, BinField.SamplesOriginal: 2 * SAMPLES,
                      BinField.Format: 5, BinField.EnsembleFold: 12, BinField.SortingCode: 1,
                      BinField.SweepFrequencyStart: 8, BinField.SweepFrequencyEnd: 72, BinField.SweepLength: 12000,
                      BinField.Sweep: 1, BinField.MeasurementSystem: 1, BinField.SEGYRevision: 1,
                      BinField.TraceFlag: 1})
        n = 0
        for s in range(shots):
            for c in range(CHANNELS):
                near = c - CHANNELS // 2 + (1 if c >= CHANNELS // 2 else 0)
                elevation = 43000 + ((s * 97 + c * 13 + seed * 31) % 60) * 25
                datum = 42000
                f.header[n] = {
                    T.TRACE_SEQUENCE_LINE: n + 1, T.TRACE_SEQUENCE_FILE: n + 1, T.FieldRecord: 100 + s,
                    T.TraceNumber: c + 1, T.EnergySourcePoint: 1000 + 2 * s, T.CDP: 5000 + s * 2 + c,
                    T.CDP_TRACE: 1 + (s % 12),
                    # A dead channel and a reversed one, which the observer logged and the headers say.
                    T.TraceIdentificationCode: 2 if c == 7 else 1,
                    T.NSummedTraces: 1, T.NStackedTraces: 1, T.DataUse: 1, T.offset: near * 50,
                    T.ReceiverGroupElevation: elevation, T.SourceSurfaceElevation: elevation + 150,
                    T.ReceiverDatumElevation: datum, T.SourceDatumElevation: datum, T.ElevationScalar: -100,
                    T.SourceGroupScalar: -10, T.SourceX: 4710000 + s * 1000, T.SourceY: 68210000 + number * 5000,
                    T.GroupX: 4710000 + s * 1000 + near * 500, T.GroupY: 68210000 + number * 5000,
                    T.CoordinateUnits: 1, T.WeatheringVelocity: 820, T.SubWeatheringVelocity: 1900,
                    T.SourceStaticCorrection: -(elevation + 150 - datum) // 190,
                    T.GroupStaticCorrection: -(elevation - datum) // 190,
                    T.TotalStaticApplied: 0, T.DelayRecordingTime: 0 if number != 3 else 40,
                    T.TRACE_SAMPLE_COUNT: SAMPLES, T.TRACE_SAMPLE_INTERVAL: DT,
                    T.Correlated: 2, T.SweepFrequencyStart: 8, T.SweepFrequencyEnd: 72, T.SweepLength: 12000,
                    T.SweepType: 1, T.LowCutFrequency: 6, T.HighCutFrequency: 90, T.YearDataRecorded: 2026,
                    T.DayOfYear: julian, T.HourOfDay: 6 + s // 4, T.MinuteOfHour: (s * 15) % 60, T.SecondOfMinute: 0,
                    T.TimeBaseCode: 4}
                k = np.arange(SAMPLES)
                wave = np.exp(-k / 40.0) * np.cos((k - abs(near)) * 0.35) * (1.0 + 0.1 * ((s + c + seed) % 4))
                f.trace[n] = np.zeros(SAMPLES, np.float32) if c == 7 else np.round(wave, 4).astype(np.float32)
                n += 1
    print(name, os.path.getsize(path))
    return path


def main():
    os.makedirs(OUT, exist_ok=True)
    line('2026-02-11_TS-01.sgy', 1, 20, 1, 42)
    path = line('2026-02-12_TS-02.sgy', 2, 20, 4, 43)
    line('2026-02-13_TS-03.sgy', 3, 12, 9, 44)
    # The transfer of line 2 stopped 100 bytes into the samples of trace 301.
    trace = 240 + 4 * SAMPLES
    body = open(path, 'rb').read()
    open(path, 'wb').write(body[:3600 + 300 * trace + 340])
    print('line 2 cut to', 3600 + 300 * trace + 340)


main()

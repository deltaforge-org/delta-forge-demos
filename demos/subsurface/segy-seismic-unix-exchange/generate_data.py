"""Write one seismic line in ten SEG-Y sample encodings with segyio (Equinor), and as Seismic Unix in both
byte orders with ObsPy. Both are independent of DeltaForge.

    pip install segyio obspy numpy
    python generate_data.py

The line is invented. Its amplitudes are whole numbers between -100 and 100, which every encoding can
hold, so that a difference between two files is a fault and not a rounding. The unsigned encodings hold
them with 128 added.
"""
import os
import warnings

import numpy as np
import segyio
from obspy import Stream, Trace
from obspy.io.segy.segy import SEGYTraceHeader
from segyio import BinField, TraceField as T

warnings.filterwarnings('ignore')
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
TRACES, SAMPLES, DT = 60, 200, 2000
ENCODINGS = [('ibm', 1, 'f4', 0), ('int32', 2, 'i4', 0), ('int16', 3, 'i2', 0), ('ieee32', 5, 'f4', 0),
             ('ieee64', 6, 'f8', 0), ('int8', 8, 'i1', 0), ('uint32', 10, 'u4', 128), ('uint16', 11, 'u2', 128),
             ('uint64', 12, 'u8', 128), ('uint8', 16, 'u1', 128)]


def amplitudes():
    """Three reflectors, one of them dipping, in whole numbers."""
    t = np.arange(SAMPLES)
    out = np.zeros((TRACES, SAMPLES))
    for n in range(TRACES):
        for at, size in [(40, 90.0), (90 + n / 4.0, -70.0), (150, 55.0)]:
            x = (t - at) / 3.0
            out[n] += size * (1 - 2 * x ** 2) * np.exp(-x ** 2)
    # Without the sign of a zero that a small negative number is rounded to.
    return np.clip(np.rint(out), -100, 100) + 0.0


def header(n):
    return {T.TRACE_SEQUENCE_LINE: n + 1, T.TRACE_SEQUENCE_FILE: n + 1, T.FieldRecord: 701 + n // 12,
            T.TraceNumber: 1 + n % 12, T.CDP: 2001 + n, T.TraceIdentificationCode: 1, T.offset: 25 * (n % 12) - 150,
            T.SourceGroupScalar: -10, T.SourceX: 4512005 + 125 * n, T.SourceY: 67890005, T.GroupX: 4512305 + 125 * n,
            T.GroupY: 67890125, T.CDP_X: 4512155 + 125 * n, T.CDP_Y: 67890065, T.TRACE_SAMPLE_COUNT: SAMPLES,
            T.TRACE_SAMPLE_INTERVAL: DT, T.DelayRecordingTime: 100}


def segy(folder, name, code, kind, values):
    os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    path = os.path.join(OUT, folder, name)
    spec = segyio.spec()
    spec.format, spec.samples, spec.tracecount = code, 100 + np.arange(SAMPLES) * DT / 1000.0, TRACES
    with segyio.create(path, spec) as f:
        f.text[0] = segyio.create_text_header({1: 'LINE HX-07  EXCHANGE COPY', 2: 'SAMPLES ARE SEG-Y FORMAT CODE %d' % code,
                                               3: 'RECORDING DELAY 100 MS'})
        f.bin.update({BinField.JobID: 77, BinField.LineNumber: 7, BinField.Interval: DT, BinField.Samples: SAMPLES,
                      BinField.Format: code, BinField.SEGYRevision: 1, BinField.TraceFlag: 1, BinField.SortingCode: 1})
        for n in range(TRACES):
            f.header[n] = header(n)
            f.trace[n] = values[n].astype(kind)
    return path


def unix(folder, name, order, values):
    os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    stream = Stream()
    for n in range(TRACES):
        trace = Trace(values[n].astype('f4'))
        trace.stats.delta = DT / 1e6
        h = header(n)
        trace.stats.su = {'trace_header': SEGYTraceHeader()}
        for key, value in [('trace_sequence_number_within_line', h[T.TRACE_SEQUENCE_LINE]),
                           ('trace_sequence_number_within_segy_file', h[T.TRACE_SEQUENCE_FILE]),
                           ('original_field_record_number', h[T.FieldRecord]),
                           ('trace_number_within_the_original_field_record', h[T.TraceNumber]),
                           ('ensemble_number', h[T.CDP]), ('trace_identification_code', 1),
                           ('distance_from_center_of_the_source_point_to_the_center_of_the_receiver_group', h[T.offset]),
                           ('scalar_to_be_applied_to_all_coordinates', -10),
                           ('source_coordinate_x', h[T.SourceX]), ('source_coordinate_y', h[T.SourceY]),
                           ('group_coordinate_x', h[T.GroupX]), ('group_coordinate_y', h[T.GroupY]),
                           ('delay_recording_time', 100), ('number_of_samples_in_this_trace', SAMPLES),
                           ('sample_interval_in_ms_for_this_trace', DT)]:
            setattr(trace.stats.su.trace_header, key, value)
        stream.append(trace)
    stream.write(os.path.join(OUT, folder, name), format='SU', byteorder=order)


def main():
    values = amplitudes()
    for name, code, kind, more in ENCODINGS:
        segy('encodings/' + name, 'HX-07_%s.sgy' % name, code, kind, values + more)
    # Numbers that a hexadecimal float and a binary one do not both hold exactly.
    fine = np.sin(values / 7.0 + np.arange(SAMPLES) / 13.0) * 1e-3
    segy('fine/ieee32', 'HX-07_fine_ieee32.sgy', 5, 'f4', fine)
    segy('fine/ibm', 'HX-07_fine_ibm.sgy', 1, 'f4', fine)
    # IEEE floats in a file whose header says IBM, which some field systems write.
    path = segy('mislabelled', 'HX-07_mislabelled.sgy', 5, 'f4', values)
    with open(path, 'r+b') as f:
        f.seek(3224)
        f.write((1).to_bytes(2, 'big'))
    unix('su', 'HX-07_big_endian.su', '>', values)
    unix('su', 'HX-07_little_endian.su', '<', values)
    unix('renamed', 'HX-07.dat', '<', values)
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

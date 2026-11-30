"""Write one simulation's restart output three ways with resfo, an independent reader and writer of
ECLIPSE output files (Equinor).

    pip install resfo numpy
    python generate_data.py

The model is invented. The little-endian copy is the first one with the bytes of its words turned,
which is what a simulator on such a machine writes.
"""
import io
import os
import struct

import numpy as np
import resfo

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
CELLS, STEPS = 1500, 4


def step(n):
    i = np.arange(CELLS)
    pressure = (284.0 - 2.5 * n - 0.01 * (i % 50) + 0.5 * np.sin(i / 40.0)).astype(np.float32)
    swat = np.clip(0.2 + 0.03 * n + 0.0002 * (i % 300), 0, 1).astype(np.float32)
    sgas = np.where(i % 100 < 7 * n, 0.05, 0.0).astype(np.float32)
    header = np.zeros(95, np.int32)
    header[64:67], header[8:11] = [1, 1 + n, 2031], [30, 10, 5]
    return [('SEQNUM  ', np.array([n * 10], np.int32)), ('INTEHEAD', header),
            ('LOGIHEAD', np.array([True, False, n % 2 == 1, True])),
            ('DOUBHEAD', np.array([31.0 * n, 0.25, 0.0], np.float64)),
            ('ZWEL    ', [b'OP-1    ', b'WI-2    ', b'GI-3    ']), ('STARTSOL', resfo.MESS),
            ('PRESSURE', pressure), ('SWAT    ', swat), ('SGAS    ', sgas), ('ENDSOL  ', resfo.MESS)]


def turned(body):
    """The same records with every word's bytes in the other order."""
    out, at = io.BytesIO(), 0
    size = kind = None
    while at < len(body):
        n = struct.unpack('>i', body[at:at + 4])[0]
        part = body[at + 4:at + 4 + n]
        if size is None:
            count, kind = struct.unpack('>i', part[8:12])[0], part[12:16]
            part = part[:8] + struct.pack('<i', count) + kind
            left = count
            size = {b'INTE': 4, b'REAL': 4, b'LOGI': 4, b'DOUB': 8, b'CHAR': 8, b'MESS': 0}[kind] if count else None
        else:
            words = {b'INTE': 4, b'REAL': 4, b'LOGI': 4, b'DOUB': 8}.get(kind)
            if words:
                part = b''.join(part[k:k + words][::-1] for k in range(0, len(part), words))
            left -= n // size
            if left == 0:
                size = None
        out.write(struct.pack('<i', n) + part + struct.pack('<i', n))
        at += 8 + n
    return out.getvalue()


def main():
    for folder in ('formatted', 'numbered', 'unified'):
        os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    whole = [kw for n in range(STEPS) for kw in step(n)]
    resfo.write(os.path.join(OUT, 'unified', 'BRAGE_A.UNRST'), whole)
    resfo.write(os.path.join(OUT, 'formatted', 'BRAGE_A.FUNRST'), whole, resfo.Format.FORMATTED)
    for n in range(STEPS):
        buffer = io.BytesIO()
        # One file a step has no SEQNUM: the step is in the file's name.
        resfo.write(buffer, step(n)[1:])
        with open(os.path.join(OUT, 'numbered', 'BRAGE_A.X%04d' % (n * 10)), 'wb') as f:
            f.write(turned(buffer.getvalue()))
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

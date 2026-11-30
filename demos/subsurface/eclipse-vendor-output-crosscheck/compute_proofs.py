"""The asserted values of this demo, computed by resfo (Equinor's reader of ECLIPSE output) and DuckDB
from the files the demo ships.

    pip install resfo duckdb numpy pandas
    python compute_proofs.py

resfo reads big-endian files only, so the little-endian ones are given to it with the bytes of
their words turned; what the values are is resfo's.
"""
import glob
import io
import os
import struct
import sys

import duckdb
import numpy as np
import pandas as pd
import resfo

HERE = os.path.dirname(os.path.abspath(__file__))


def big(body):
    """A little-endian file as a big-endian one."""
    out, at, size, kind, left = io.BytesIO(), 0, None, None, 0
    while at < len(body):
        n = struct.unpack('<i', body[at:at + 4])[0]
        part = body[at + 4:at + 4 + n]
        if size is None:
            count, kind = struct.unpack('<i', part[8:12])[0], part[12:16]
            part, left = part[:8] + struct.pack('>i', count) + kind, count
            size = {b'INTE': 4, b'REAL': 4, b'LOGI': 4, b'DOUB': 8, b'CHAR': 8, b'MESS': 0}[kind] if count else None
        else:
            words = {b'INTE': 4, b'REAL': 4, b'LOGI': 4, b'DOUB': 8}.get(kind)
            if words:
                part = b''.join(part[k:k + words][::-1] for k in range(0, len(part), words))
            left -= n // size
            size = None if left == 0 else size
        out.write(struct.pack('>i', n) + part + struct.pack('>i', n))
        at += 8 + n
    return io.BytesIO(out.getvalue())


def rows(path, kind):
    source = big(open(path, 'rb').read()) if kind == 'numbered' else path
    seen = {}
    for keyword, array in resfo.read(source):
        name = keyword.strip()
        seen[name] = seen.get(name, -1) + 1
        if isinstance(array, resfo.types.MessType):
            continue
        for at, v in enumerate(np.atleast_1d(array)):
            is_text = isinstance(v, (bytes, np.bytes_, str))
            yield (kind, os.path.basename(path), name, seen[name], at, None if is_text else float(v),
                   (v.decode() if isinstance(v, bytes) else str(v)).strip() if is_text else None)


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    found = []
    for kind in ('unified', 'formatted', 'numbered'):
        for path in sorted(glob.glob(os.path.join(HERE, 'data', kind, '*'))):
            found += list(rows(path, kind))
    db = duckdb.connect()
    db.register('out', pd.DataFrame(found, columns=['kind', 'file', 'keyword', 'occurrence', 'element', 'value', 'text']))
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('kinds', '''SELECT kind, COUNT(*) elements, COUNT(DISTINCT keyword) keywords, COUNT(DISTINCT file) files FROM out
        GROUP BY kind ORDER BY kind''')
    ask('pressure', '''SELECT kind, occurrence + (CASE WHEN kind = 'numbered' THEN CAST(file[-4:] AS INT) / 10 ELSE 0 END) step,
        COUNT(*) n, ROUND(AVG(value), 4) mean, ROUND(MIN(value), 3) lo, ROUND(MAX(value), 3) hi FROM out
        WHERE keyword = 'PRESSURE' GROUP BY ALL ORDER BY ALL''')
    ask('agree', '''SELECT b.kind, COUNT(*) n, MAX(ABS(a.value - b.value)) worst, SUM(CASE WHEN a.value <> b.value THEN 1 ELSE 0 END)
        differing FROM out a JOIN out b ON b.keyword = a.keyword AND b.element = a.element AND b.kind <> 'unified'
        AND b.occurrence + (CASE WHEN b.kind = 'numbered' THEN CAST(b.file[-4:] AS INT) / 10 ELSE 0 END) = a.occurrence
        WHERE a.kind = 'unified' AND a.keyword IN ('PRESSURE', 'SWAT', 'SGAS') GROUP BY b.kind ORDER BY b.kind''')
    ask('wells', "SELECT kind, STRING_AGG(text, ',' ORDER BY element) w, COUNT(*) n FROM out WHERE keyword = 'ZWEL' AND occurrence = 0 AND (kind <> 'numbered' OR file LIKE '%0000') GROUP BY kind ORDER BY kind")
    ask('double', "SELECT occurrence, value FROM out WHERE kind = 'unified' AND keyword = 'DOUBHEAD' AND element = 0 ORDER BY 1")
    ask('logi', "SELECT kind, SUM(value) n FROM out WHERE keyword = 'LOGIHEAD' GROUP BY kind ORDER BY kind")
    ask('dims', "SELECT element, value FROM out WHERE kind = 'formatted' AND keyword = 'INTEHEAD' AND occurrence = 3 AND element IN (8, 9, 10, 64, 65, 66) ORDER BY 1")
    ask('gas', "SELECT occurrence, COUNT(*) FILTER (WHERE value > 0) cells, ROUND(SUM(value), 4) s FROM out WHERE kind = 'unified' AND keyword = 'SGAS' GROUP BY 1 ORDER BY 1")
    ask('swat', "SELECT occurrence, ROUND(AVG(value), 6) m FROM out WHERE kind = 'unified' AND keyword = 'SWAT' GROUP BY 1 ORDER BY 1")
    ask('probe', "SELECT kind, file, occurrence, ROUND(value, 4) v FROM out WHERE keyword = 'PRESSURE' AND element = 1234 AND (kind <> 'numbered' OR file LIKE '%0030') AND (kind = 'numbered' OR occurrence = 3) ORDER BY kind")


if __name__ == '__main__':
    main()

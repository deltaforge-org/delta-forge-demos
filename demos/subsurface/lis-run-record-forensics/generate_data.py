"""Write a logging run as LIS-79: header records, well site data, a tool string table, comments and
two frame layouts, and a copy of it that a tape drive gave up on.

    python generate_data.py

The well is invented. dlisio reads the file this writes (compute_proofs.py), which is the check
that it is LIS and not only what this script thinks LIS is.
"""
import os
import struct

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')


def f68(v):
    """Representation code 68: a sign, eight bits of exponent and a 23-bit fraction, all two's complement."""
    if v == 0:
        return struct.pack('>I', 0x40000000)
    import math
    fraction, exponent = math.frexp(abs(v))
    mantissa = int(round(fraction * (1 << 23)))
    if mantissa == 1 << 23:
        mantissa, exponent = mantissa >> 1, exponent + 1
    if v > 0:
        return struct.pack('>I', ((exponent + 128) << 23) | mantissa)
    return struct.pack('>I', 0x80000000 | ((127 - exponent) << 23) | (((1 << 23) - mantissa) & 0x7FFFFF))


def pad(text, n):
    return text.encode('ascii').ljust(n)[:n]


def physical(records, limit=1024):
    """Physical records of no more than a tape block, each with a four-byte header."""
    out = b''
    for kind, body in records:
        whole, at, first = bytes([kind, 0]) + body, 0, True
        while at < len(whole):
            part = whole[at:at + limit - 4]
            more = at + len(part) < len(whole)
            out += struct.pack('>HH', len(part) + 4, (0 if first else 2) | (1 if more else 0)) + part
            at, first = at + len(part), False
    return out


def reel(kind, name, origin, comment):
    return (kind, pad('DFDEMO', 6) + pad('', 6) + pad('26/03/09', 8) + pad('', 2) + pad(origin, 4) + pad('', 2)
            + pad(name, 8) + pad('', 2) + pad('01', 2) + pad('', 2) + pad('', 8) + pad('', 2) + pad(comment, 74))


def file_record(kind, name):
    return (kind, pad(name, 10) + b'  ' + pad('SERVIC', 6) + pad('1.0', 8) + pad('26/03/09', 8) + b' ' + pad('1024', 5) + b'  '
            + pad('LO', 2) + b'  ' + pad('', 10))


def block(kind, code, name, units, value):
    body = (pad(value, len(value)) if code == 65 else f68(value))
    return struct.pack('>BBBB', kind, code, len(body), 0) + pad(name, 4) + pad(units, 4) + body


def table(kind, name, rows):
    body = block(73, 65, 'TYPE', '', name)
    for row in rows:
        for n, (mnemonic, units, value) in enumerate(row):
            body += block(0 if n == 0 else 69, 65 if isinstance(value, str) else 68, mnemonic, units, value)
    return (kind, body)


def spec(name, units, size):
    return pad(name, 4) + pad('DF', 6) + pad('01', 8) + pad(units, 4) + bytes([0, 0, 0, 0]) + struct.pack('>HH', 1, size) \
        + bytes([0, 0, 0, 1, 68, 0, 0, 0, 0, 0])


def entries(spacing, frame, frames):
    out = b''
    for kind, code, value in [(1, 66, 0), (2, 66, 0), (3, 79, frame), (4, 66, 1), (8, 68, spacing), (9, 65, '.1IN'), (12, 68, -999.25),
                              (15, 66, 0)]:
        body = f68(value) if code == 68 else value.encode().ljust(4) if code == 65 else bytes([value]) if code == 66 \
            else struct.pack('>h', value)
        out += bytes([kind, len(body), code]) + body
    return out + bytes([0, 1, 66, 0])


def layout(curves, spacing):
    frame = 4 * len(curves)
    return (64, entries(spacing, frame, 0) + b''.join(spec(n, u, 4) for n, u in curves))


def data(rows, per):
    return [(0, b''.join(f68(v) for row in rows[n:n + per] for v in row)) for n in range(0, len(rows), per)]


def main():
    os.makedirs(OUT, exist_ok=True)
    main_rows = [(2400.0 - 0.5 * i, 55.0 + 0.25 * (i % 40), 2.25 + 0.01 * (i % 20), -999.25 if 10 <= i < 14 else 0.18 + 0.002 * (i % 25))
                 for i in range(180)]
    repeat_rows = [(2350.0 - 0.5 * i, 55.5 + 0.25 * ((i + 20) % 40)) for i in range(60)]
    records = [reel(132, 'REEL', 'DF', 'Norddemo 4, run 2'), reel(130, 'TAPE', 'DF', 'Tape 1 of 1'), file_record(128, 'DFD   .001'),
               table(34, 'CONS', [[('MNEM', '', 'WN  '), ('VALU', '', 'NORDDEMO 4 ')], [('MNEM', '', 'FN  '), ('VALU', '', 'NORDDEMO   ')],
                                  [('MNEM', '', 'RUN '), ('VALU', '', '2          ')], [('MNEM', '', 'TD  '), ('VALU', 'M   ', 2415.5)],
                                  [('MNEM', '', 'BHT '), ('VALU', 'DEGC', 88.5)]]),
               table(34, 'TOOL', [[('MNEM', '', 'GR  '), ('STAT', '', 'ALLO')], [('MNEM', '', 'FDC '), ('STAT', '', 'ALLO')],
                                  [('MNEM', '', 'CNL '), ('STAT', '', 'DISA')]]),
               (232, b'OBSERVER: NEUTRON PAD STICKING BETWEEN 2395 AND 2393'),
               (232, b'REPEAT SECTION LOGGED 2350 TO 2320'),
               layout([('DEPT', 'M'), ('GR', 'GAPI'), ('RHOB', 'G/C3'), ('NPHI', 'V/V')], 0.5)] + data(main_rows, 30) + [
               layout([('DEPT', 'M'), ('GRRE', 'GAPI')], 0.5)] + data(repeat_rows, 30) + [
               file_record(129, 'DFD   .001'), reel(131, 'TAPE', 'DF', 'Tape 1 of 1'), reel(133, 'REEL', 'DF', 'Norddemo 4, run 2')]
    body = physical(records)
    with open(os.path.join(OUT, '2026-03-09_norddemo4_run2.lis'), 'wb') as f:
        f.write(body)
    # The same tape on a drive that gave up in the fourth block of the main pass.
    at = len(physical(records[:8] + records[8:11])) + 700
    with open(os.path.join(OUT, '2026-03-10_norddemo4_run2_copy.lis'), 'wb') as f:
        f.write(body[:at])
    print(len(body), at)


main()

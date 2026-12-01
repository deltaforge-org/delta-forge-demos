"""Write the summary and RFT output of one simulation with resfo, an independent reader and writer of
ECLIPSE output files (Equinor).

    pip install resfo numpy
    python generate_data.py

The field and its wells are invented. What a simulator writes is kept: a specification that names the
vectors by position, a step of values with no names, a file a report step beside the unified one, and
a summary of a run that was still going when it was copied.
"""
import os

import numpy as np
import resfo

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
WELLS = ['OP-1', 'OP-2', 'OP-3', 'WI-1']
BLOCKS = 1200
STEPS = 40
NX, NY = 30, 20


def vectors():
    """(keyword, well or group, number, unit) of each place in a PARAMS array."""
    out = [('TIME', ':+:+:+:+', 0, 'DAYS'), ('FOPR', 'FIELD', 0, 'SM3/DAY'), ('FWCT', 'FIELD', 0, '')]
    for w in WELLS[:3]:
        out += [('WOPR', w, 0, 'SM3/DAY'), ('WWCT', w, 0, ''), ('WBHP', w, 0, 'BARSA')]
    out += [('WWIR', 'WI-1', 0, 'SM3/DAY')]
    # Enough blocks for the arrays to be written in more than one record of a thousand.
    out += [('BPR', ':+:+:+:+', 1 + b, 'BARSA') for b in range(BLOCKS)]
    return out


def params(n):
    days = 9.125 * (n + 1)
    rates = [1800.0 - 12.5 * n, 1350.0 - 6.25 * n, 0.0 if 16 <= n < 20 else 900.0 - 3.125 * n]
    cuts = [0.0 if n < 8 else min(0.02 * (n - 7), 0.6), 0.1 + 0.0078125 * n, 0.25]
    bhps = [240.0 - 0.75 * n, 236.0 - 0.5 * n, 251.0 if 16 <= n < 20 else 229.0 - 0.25 * n]
    water = [r * c / (1 - c) for r, c in zip(rates, cuts)]
    values = [days, sum(rates), sum(water) / (sum(water) + sum(rates))]
    for r, c, b in zip(rates, cuts, bhps):
        values += [r, c, b]
    values += [0.0 if n < 4 else 4200.0]
    values += list(260.0 - 0.2 * n - 0.01 * (np.arange(BLOCKS) % 97))
    return np.array(values, np.float32)


def spec():
    v = vectors()
    text = lambda items: [s.ljust(8).encode() for s in items]
    return [('INTEHEAD', np.array([1, 100], np.int32)), ('RESTART ', text([''] * 9)),
            ('DIMENS  ', np.array([len(v), NX, NY, 10, 0, -1], np.int32)),
            ('KEYWORDS', text(k for k, _, _, _ in v)), ('WGNAMES ', text(w for _, w, _, _ in v)),
            ('NUMS    ', np.array([n for _, _, n, _ in v], np.int32)), ('UNITS   ', text(u for _, _, _, u in v)),
            ('STARTDAT', np.array([1, 1, 2031, 0, 0, 0], np.int32))]


def step(n):
    # A report step every ten time steps.
    head = [('SEQHDR  ', np.array([1 + n // 10], np.int32))] if n % 10 == 0 else []
    return head + [('MINISTEP', np.array([n], np.int32)), ('PARAMS  ', params(n))]


def rft():
    out = []
    for at, (well, days, date, gone) in enumerate([('OP-1', 0.0, (1, 1, 2031), 0.0), ('OP-2', 91.25, (2, 4, 2031), 3.5),
                                                   ('OP-1', 182.5, (2, 7, 2031), 9.25), ('OP-2', 365.0, (1, 1, 2032), 18.0)]):
        k = np.arange(12)
        depth = (2400.0 + 6.5 * k + (20.0 if well == 'OP-2' else 0.0)).astype(np.float32)
        # Oil above the contact at 2445 m and water below it, each with its own gradient.
        contact = 2445.0
        pressure = 248.0 - gone + 0.07 * (np.minimum(depth, contact) - 2400.0) + 0.1 * np.maximum(depth - contact, 0.0)
        swat = np.where(depth > contact, 1.0, 0.15).astype(np.float32)
        name = well.ljust(8).encode()
        out += [('TIME    ', np.array([days], np.float32)), ('DATE    ', np.array(date, np.int32)),
                ('WELLETC ', [b'DAYS    ', name, b'        ', b'METRES  ', b'BARSA   ', b'R       ', b'STANDARD']),
                ('CONIPOS ', np.full(12, 5 + at % 2, np.int32)), ('CONJPOS ', np.full(12, 7, np.int32)),
                ('CONKPOS ', (k + 1).astype(np.int32)), ('DEPTH   ', depth),
                ('PRESSURE', pressure.astype(np.float32)), ('SWAT    ', swat), ('SGAS    ', np.zeros(12, np.float32))]
    return out


def main():
    for folder in ('spec', 'unified', 'steps', 'rft', 'running'):
        os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    resfo.write(os.path.join(OUT, 'spec', 'HAVDEMO_B.SMSPEC'), spec())
    whole = [kw for n in range(STEPS) for kw in step(n)]
    resfo.write(os.path.join(OUT, 'unified', 'HAVDEMO_B.UNSMRY'), whole)
    for report in range(4):
        resfo.write(os.path.join(OUT, 'steps', 'HAVDEMO_B.S%04d' % (report + 1)),
                    [kw for n in range(10 * report, 10 * report + 10) for kw in step(n)])
    resfo.write(os.path.join(OUT, 'rft', 'HAVDEMO_B.RFT'), rft())
    # The run as it was at 26 steps and a part of one, when somebody copied it.
    part = os.path.join(OUT, 'running', 'HAVDEMO_B_LIVE.UNSMRY')
    resfo.write(part, [kw for n in range(26) for kw in step(n)])
    whole_steps = os.path.getsize(part)
    resfo.write(part, [kw for n in range(27) for kw in step(n)])
    with open(part, 'r+b') as f:
        f.truncate(whole_steps + 2500)
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

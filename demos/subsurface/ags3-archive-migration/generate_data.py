"""Write a ground investigation as it was delivered in 1998, in AGS3 with Python's CSV writer, and as it was
issued again, in AGS4 with python-ags4 (the AGS Data Format Working Group's library).

    pip install python-ags4 pandas
    python generate_data.py

The site is invented. The issue again has two mistakes in it, which the migration is to find.
"""
import csv
import os

import pandas as pd
from python_ags4 import AGS4

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
ROCKS = [('MADE GROUND: loose brown, slightly clayey, gravelly SAND', 'MG', 1.2), ('Firm, brown CLAY with "race" nodules', 'GTT', 2.8),
         ('Stiff, fissured, dark grey CLAY', 'LC', 6.5), ('Very dense, yellow SAND', 'THS', 3.0)]
LONG = ('Very stiff, closely fissured, dark grey, silty CLAY, with occasional pockets of fine sand, rare pyrite nodules up to 20 mm '
        'and, between 9.10 and 9.45 m, a band of claystone that was chiselled for 45 minutes, described by the driller as ')
REST = '"hard, blue, and worse than the last".'


def holes():
    for n in range(8):
        yield ('BH%02d' % (n + 1), 'CP' if n % 3 else 'RO', '%.2f' % (534210.5 + 37.25 * n), '%.2f' % (180120.75 + 12.5 * (n % 4)),
               '%.2f' % (4.85 - 0.15 * n), '%.2f' % (13.5 if n != 5 else 16.0))


def strata():
    for n in range(8):
        top = 0.0
        for k, (text, code, thick) in enumerate(ROCKS):
            base = top + thick + (0.1 * n if k == 2 else 0.0)
            yield 'BH%02d' % (n + 1), '%.2f' % top, '%.2f' % base, (LONG + REST) if (n, k) == (5, 2) else text, code
            top = base


def tests():
    for n in range(8):
        for k in range(5):
            blows = 4 + 3 * k + (n * 5 + k * 7) % 6
            # A test that was stopped has no N value.
            yield 'BH%02d' % (n + 1), '%.2f' % (1.0 + 2.5 * k), 'S' if k % 2 else 'C', '' if (n, k) in ((2, 4), (6, 3)) else str(blows)


def ags3(path):
    with open(path, 'w', newline='', encoding='ascii') as f:
        w = csv.writer(f, quoting=csv.QUOTE_ALL, lineterminator='\r\n')

        def group(name, headings, units, rows):
            w.writerow(['**' + name])
            w.writerow(['*' + h for h in headings])
            w.writerow(['<UNITS>'] + units[1:])
            w.writerows(rows)
            f.write('\r\n')

        group('PROJ', ['PROJ_ID', 'PROJ_NAME', 'PROJ_LOC', 'PROJ_AGS'], ['', '', '', ''],
              [['7731', 'Pier 4, river wall', 'Wharf Lane', '3']])
        group('HOLE', ['HOLE_ID', 'HOLE_TYPE', 'HOLE_NATE', 'HOLE_NATN', 'HOLE_GL', 'HOLE_FDEP'], ['', '', 'm', 'm', 'm', 'm'], holes())
        rows = []
        for hole, top, base, text, code in strata():
            # What does not fit on a line goes on under a mark of its own.
            rows.append([hole, top, base, LONG if text.startswith(LONG) else text, code])
            if text.startswith(LONG):
                rows.append(['<CONT>', '', '', REST, ''])
        group('GEOL', ['HOLE_ID', 'GEOL_TOP', 'GEOL_BASE', 'GEOL_DESC', 'GEOL_LEG'], ['', 'm', 'm', '', ''], rows)
        group('ISPT', ['HOLE_ID', 'ISPT_TOP', 'ISPT_TYPE', 'ISPT_NVAL'], ['', 'm', '', ''], tests())
        # A group of the project's own.
        group('?PILE', ['HOLE_ID', '?PILE_DIA', '?PILE_LOAD'], ['', 'mm', 'kN'],
              [['BH01', '600', '1850'], ['BH04', '750', '2600'], ['BH07', '750', '2450']])


def ags4(path):
    tables, headings = {}, {}

    def group(name, columns, units, types, rows):
        headings[name] = ['HEADING'] + columns
        tables[name] = pd.DataFrame([['UNIT'] + units, ['TYPE'] + types] + [['DATA'] + list(r) for r in rows], columns=headings[name])

    group('PROJ', ['PROJ_ID', 'PROJ_NAME'], ['', ''], ['ID', 'X'], [['7731', 'Pier 4, river wall']])
    group('LOCA', ['LOCA_ID', 'LOCA_TYPE', 'LOCA_NATE', 'LOCA_NATN', 'LOCA_GL', 'LOCA_FDEP'], ['', '', 'm', 'm', 'm', 'm'],
          ['ID', 'PA', '2DP', '2DP', '2DP', '2DP'], holes())
    moved = [(h, t, b if (h, t) != ('BH03', '1.20') else '4.10', d, c) for h, t, b, d, c in strata()]
    group('GEOL', ['LOCA_ID', 'GEOL_TOP', 'GEOL_BASE', 'GEOL_DESC', 'GEOL_LEG'], ['', 'm', 'm', '', ''], ['ID', '2DP', '2DP', 'X', 'PA'],
          moved)
    typed = [(h, t, k, v if (h, t) != ('BH07', '6.00') else '51') for h, t, k, v in tests()]
    group('ISPT', ['LOCA_ID', 'ISPT_TOP', 'ISPT_TYPE', 'ISPT_NVAL'], ['', 'm', '', ''], ['ID', '2DP', 'PA', '0DP'], typed)
    AGS4.dataframe_to_AGS4(tables, headings, path)


def main():
    for folder in ('ags3', 'ags4'):
        os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    ags3(os.path.join(OUT, 'ags3', '1998_pier_4.ags'))
    ags4(os.path.join(OUT, 'ags4', '2026_pier_4.ags'))
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

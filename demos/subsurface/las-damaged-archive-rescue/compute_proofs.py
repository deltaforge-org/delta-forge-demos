"""The asserted values of this demo, computed by lasio (the Canadian Well Logging Society
format's established open reader) and by DuckDB, from the files the demo ships.

    pip install lasio duckdb
    python compute_proofs.py

The two damaged files are what they are read to repair, and lasio has no such mode, so lasio is
given each of them with the damaged step taken out: a line whose fields are not the curves' in
one, and in the other the step that has lost a line. Nothing here is this engine's.
"""
import gzip
import io
import os
import sys
import zipfile

import duckdb
import lasio
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data', 'archive')


def texts():
    """(file, member, text) of every LAS file delivered."""
    for name in sorted(os.listdir(DATA)):
        body = open(os.path.join(DATA, name), 'rb').read()
        if name.endswith('.zip'):
            with zipfile.ZipFile(io.BytesIO(body)) as z:
                for member in z.namelist():
                    if member.lower().endswith('.las'):
                        yield name, member, z.read(member).decode('cp1251')
        else:
            if name.endswith('.gz'):
                body = gzip.decompress(body)
            yield name, None, body.decode('cp1251')


def repaired(text):
    """The text without its damaged steps, and how many steps come before the first of them."""
    lines = text.splitlines()
    at = lines.index('~ASCII Log Data') + 1
    curves = sum(1 for l in lines[lines.index('~Curve Information') + 1:lines.index('~Other')])
    if any(l.split()[:2] == ['WRAP.', 'YES'] for l in lines[:at]):
        steps, step = [], []
        for line in lines[at:]:
            if len(line.split()) == 1 and step:
                steps.append(step)
                step = []
            step.append(line)
        steps.append(step)
        whole = [sum(len(l.split()) for l in s) == curves for s in steps]
        kept = [l for s, ok in zip(steps, whole) if ok for l in s]
    else:
        whole = [len(l.split()) == curves for l in lines[at:]]
        kept = [l for l, ok in zip(lines[at:], whole) if ok]
    first = whole.index(False) if False in whole else len(whole)
    return '\n'.join(lines[:at] + kept) + '\n', first


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    rows, lines = [], []
    for name, member, text in texts():
        mended, first = repaired(text)
        log = lasio.read(io.StringIO(mended), engine='normal')
        frame = log.df().reset_index()
        frame.columns = [c.lower() for c in frame.columns]
        frame['df_file_name'], frame['archive_member'] = name, member
        frame['well_well'] = log.well['WELL'].value
        frame['well_srvc'], frame['well_date'] = log.well['SRVC'].value, log.well['DATE'].value
        frame['before_damage'] = [i < first for i in range(len(frame))]
        rows.append(frame)
        # The remarks are the ~Other section, which lasio keeps as text.
        for line in log.other.splitlines():
            if line.strip():
                lines.append((name, member, log.well['WELL'].value, line.strip()))
    logs = pd.concat(rows, ignore_index=True)
    remarks = pd.DataFrame(lines, columns=['df_file_name', 'archive_member', 'well', 'text'])
    db = duckdb.connect()
    db.register('logs', logs)
    db.register('remarks', remarks)
    ask = lambda title, sql: print('\n== %s\n%s' % (title, db.sql(sql).df().to_string(index=False)))
    ask('steps of each file', '''SELECT df_file_name, archive_member, well_well, COUNT(*) steps,
        COUNT(*) FILTER (WHERE before_damage) before_damage, MIN(dept) first_m, MAX(dept) last_m
        FROM logs GROUP BY ALL ORDER BY well_well''')
    ask('gamma', '''SELECT well_well, COUNT(gk) live_gk, COUNT(*) - COUNT(gk) null_gk, ROUND(AVG(gk), 4) mean_gk,
        ROUND(AVG(ngk), 4) mean_ngk FROM logs GROUP BY ALL ORDER BY well_well''')
    ask('curves', 'SELECT COUNT(*) n, COUNT(gk) gk, COUNT(ngk) ngk, COUNT(ps) ps, COUNT(dt) dt, COUNT(k9) k9 FROM logs')
    ask('around the lost line', '''SELECT ROUND(dept, 1) dept, gk, k5, k9 FROM logs
        WHERE df_file_name LIKE '1996%' AND dept BETWEEN 2205.5 AND 2206.5 ORDER BY dept''')
    ask('around the torn line', '''SELECT ROUND(dept, 1) dept, gk, ngk, ps FROM logs
        WHERE df_file_name LIKE '1991%' AND (dept BETWEEN 2107.75 AND 2108.25) ORDER BY dept''')
    ask('steps apart', '''SELECT well_well, COUNT(*) FILTER (WHERE gap > 0.25) gaps, ROUND(MAX(gap), 1) widest FROM
        (SELECT well_well, dept - LAG(dept) OVER (PARTITION BY well_well ORDER BY dept) gap FROM logs)
        GROUP BY ALL ORDER BY well_well''')
    ask('remarks', 'SELECT well, COUNT(*) n FROM remarks GROUP BY ALL ORDER BY well')
    ask('mud', '''SELECT well, CAST(regexp_extract(text, '([0-9]+\\.[0-9]+)', 1) AS DOUBLE) density FROM remarks
        WHERE text LIKE 'Буровой раствор%' ORDER BY well''')
    ask('damage reported', '''SELECT well, text FROM remarks WHERE text LIKE '%потеряна%' OR text LIKE '%не совпала%'
        OR text LIKE '%не найдена%' ORDER BY well''')
    ask('clean sand', '''SELECT well_well, COUNT(*) clean_steps, ROUND(COUNT(*) * 0.2, 1) clean_m FROM logs
        WHERE gk < 4 GROUP BY ALL ORDER BY well_well''')


if __name__ == '__main__':
    main()

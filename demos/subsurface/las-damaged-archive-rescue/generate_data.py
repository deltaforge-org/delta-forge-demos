"""Write the log archive of the Severnaya licence, byte for byte the same on every run.

The wells are invented. The files are LAS 2.0 as Soviet-era archives hold them after a
conversion: Windows-1251 text, remarks in the ~Other section, some delivered in a ZIP, one
compressed on its own, and two damaged on the way.
"""
import gzip
import io
import math
import os
import zipfile

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'archive')
STEP = 0.2

# well, year, first depth, steps, remarks
WELLS = {
    101: (1974, 1800.0, 301, ['Прибор ДРСТ-3, эталонирован 12.03.1974', 'Буровой раствор 1.18 г/см3',
                              'Привязка глубин по ГК']),
    102: (1974, 1750.0, 251, ['Прибор ДРСТ-3, эталонирован 12.03.1974', 'Буровой раствор 1.21 г/см3']),
    103: (1974, 1900.0, 251, ['Прибор ДРСТ-1, эталонировка не найдена', 'Буровой раствор 1.18 г/см3']),
    104: (1983, 2000.0, 201, ['Буровой раствор 1.24 г/см3', 'Привязка глубин по ГК']),
    105: (1991, 2100.0, 151, ['Буровой раствор 1.16 г/см3', 'Копия с дискеты, контрольная сумма не совпала']),
    106: (1996, 2200.0, 60, ['Буровой раствор 1.19 г/см3', 'Копия с ленты, потеряна одна строка']),
}


def reading(well, i, curve):
    """What a curve reads at a step, from its place alone."""
    if curve == 'GK':
        return round(6.0 + 4.0 * math.sin((i + well) / 9.0) + (well % 7) * 0.25, 3)
    if curve == 'NGK':
        return round(2.2 + 0.8 * math.cos((i + 2 * well) / 11.0), 3)
    if curve == 'PS':
        return round(-40.0 + ((i * 7 + well) % 50) * 0.5, 2)
    return round(150.0 + ((i * 13 + well * 3) % 90) * 0.75, 2)


def header(well, wrap, curves):
    year, first, steps, remarks = WELLS[well]
    last = first + (steps - 1) * STEP
    lines = ['~Version Information', ' VERS.   2.0 : CWLS LOG ASCII STANDARD - VERSION 2.0',
             ' WRAP.   %s : %s' % ('YES' if wrap else 'NO', 'Several lines per step' if wrap else 'One line per step'),
             '~Well Information', ' STRT.M %.1f : START DEPTH' % first, ' STOP.M %.1f : STOP DEPTH' % last,
             ' STEP.M %.1f : STEP' % STEP, ' NULL.  -9999 : NULL VALUE',
             ' COMP.  Ухтагеофизика : COMPANY', ' WELL.  Северная %d : WELL' % well, ' FLD .  Северное : FIELD',
             ' LOC .  Печорская синеклиза : LOCATION', ' SRVC.  Экспедиция %d : SERVICE COMPANY' % (1 + well % 3),
             ' DATE.  %d : LOG DATE' % year, ' UWI .  SEV-%d : UNIQUE WELL ID' % well, '~Curve Information',
             ' DEPT.M : Глубина']
    named = {'GK': 'MKR/H : Гамма-каротаж', 'NGK': 'UE : Нейтронный гамма-каротаж', 'PS': 'MV : Потенциал ПС',
             'DT': 'MKS/M : Акустический каротаж'}
    lines += [' %-4s.%s' % (c, named.get(c, 'UE : Канал %s' % c)) for c in curves]
    lines += ['~Other'] + remarks + ['~ASCII Log Data']
    return lines


def rows(well, curves):
    year, first, steps, _ = WELLS[well]
    for i in range(steps):
        values = ['%.1f' % (first + i * STEP)]
        for c in curves:
            # The tool is still warming up for the first three steps.
            values.append('-9999' if c == 'GK' and i < 3 else '%g' % reading(well, i, c))
        yield values


def plain(well, curves):
    lines = header(well, False, curves) + ['  '.join('%9s' % v for v in row) for row in rows(well, curves)]
    return lines


def data(lines):
    return ('\r\n'.join(lines) + '\r\n').encode('cp1251')


def main():
    os.makedirs(OUT, exist_ok=True)
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as z:
        for name, body in [('severnaya_101.las', data(plain(101, ['GK', 'NGK', 'PS']))),
                           ('severnaya_102.las', data(plain(102, ['GK', 'NGK', 'PS']))),
                           ('opis.txt', 'Опись: три скважины, 1974\r\n'.encode('cp1251')),
                           ('severnaya_103.LAS', data(plain(103, ['GK', 'NGK'])))]:
            z.writestr(zipfile.ZipInfo(name, (1998, 5, 4, 12, 0, 0)), body, zipfile.ZIP_DEFLATED)
    write('1974_severnaya.zip', buffer.getvalue())
    write('1983_severnaya_104.las.gz', gzip.compress(data(plain(104, ['GK', 'NGK', 'DT'])), 9, mtime=0))

    # A diskette copy: one line cut inside a number, one that ran into what follows it.
    lines = plain(105, ['GK', 'NGK', 'PS'])
    at = lines.index('~ASCII Log Data') + 1
    lines[at + 40] = lines[at + 40][:18]
    lines[at + 90] = lines[at + 90] + '   7.125'
    write('1991_severnaya_105.las', data(lines))

    # Nine curves, wrapped: the depth alone on a line, then five readings and four. The tape
    # lost the line of four of the 31st step.
    curves = ['GK', 'NGK', 'PS', 'DT', 'K5', 'K6', 'K7', 'K8', 'K9']
    lines = header(106, True, curves)
    for i, row in enumerate(rows(106, curves)):
        lines += [row[0], ' '.join('%9s' % v for v in row[1:6])]
        if i != 30:
            lines.append(' '.join('%9s' % v for v in row[6:]))
    write('1996_severnaya_106.las', data(lines))


def write(name, body):
    with open(os.path.join(OUT, name), 'wb') as f:
        f.write(body)
    print(name, len(body))


main()

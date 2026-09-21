"""Write the two AGS4 site investigation deliveries this demo reads.

Scenario: an offshore wind developer is designing monopile foundations for
the turbine positions of a North Sea array. A geotechnical contractor drills
the positions and delivers factual results in AGS4, the UK transfer format for
ground investigation data, one file per campaign:

  2 June    campaign A   WTG-01, WTG-02, WTG-03
  16 June   campaign B   WTG-04, WTG-05, and legacy borehole 0412 from the
                         2004 site survey, re-logged for the array

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# What the files are built to exercise

An AGS4 file is several tables in one document, each a GROUP with its own
HEADING, UNIT and TYPE rows. Everything that goes wrong in reading one goes
wrong silently:

  - The column count and the column names change partway down the file:
    PROJ, TRAN, LOCA, GEOL, ISPT, ABBR, TYPE and UNIT are all different
    shapes. A single-table reader returns whichever group it met first.
  - Every element is quoted (Rule 5), because descriptions contain commas:
    "Very stiff, dark grey, slightly sandy CLAY". A split on the comma turns
    one description into four columns and shifts every column after it.
  - An embedded quote is doubled: a 2" gravel lens is written 2"".
  - The AGS null is an empty pair of quotes (Rule 12). An SPT that refused
    has no N value, and the refusal is written in ISPT_REP instead.
  - LOCA_ID is TYPE ID, which is text. The legacy borehole is `0412`, and a
    reader that infers a number from the digits reports it as 412.
  - Lines end CRLF (Rule 2a).

The groups and headings are the AGS4 dictionary's own; the ground model is a
southern North Sea sequence (Holocene sand over Bolders Bank clay, Egmond
Ground sand and Swarte Bank clay).
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
CRLF = chr(13) + chr(10)


def row(*fields):
    return ','.join('"%s"' % str(f).replace('"', '""') for f in fields)


def group(name, headings, units, types, data):
    lines = [row('GROUP', name), row('HEADING', *headings), row('UNIT', *units), row('TYPE', *types)]
    for values in data:
        assert len(values) == len(headings), (name, values)
        lines.append(row('DATA', *values))
    return lines


# name, easting, northing, seabed level (m LAT), strata as (base, unit index)
# The final depth is the base of the last stratum.
UNITS = [
    ('Loose to medium dense, grey, slightly silty fine SAND with shell fragments', '102', 'HOLOCENE'),
    ('Very stiff, dark grey, slightly sandy CLAY with occasional 2" gravel lenses', '201', 'BOLDERS BANK FORMATION'),
    ('Very dense, grey, fine to medium SAND', '103', 'EGMOND GROUND FORMATION'),
    ('Hard, dark grey, fissured CLAY', '202', 'SWARTE BANK FORMATION'),
]

CAMPAIGNS = {
    'A': {
        'file': '2026-06-02_wtg_campaign_a.ags',
        'issue': '1', 'date': '2026-06-02',
        'locations': [
            ('WTG-01', 412305.20, 6012840.55, -24.60, [1.80, 9.50, 22.00, 34.50]),
            ('WTG-02', 413410.75, 6012955.10, -25.35, [2.40, 8.20, 24.60, 36.00]),
            ('WTG-03', 414520.40, 6013070.95, -26.10, [1.20, 10.80, 21.40, 33.20]),
        ],
    },
    'B': {
        'file': '2026-06-16_wtg_campaign_b.ags',
        'issue': '2', 'date': '2026-06-16',
        'locations': [
            ('WTG-04', 412360.15, 6014150.30, -25.80, [2.10, 9.00, 23.30, 35.40]),
            ('WTG-05', 413470.60, 6014265.85, -26.95, [1.50, 11.60, 25.20, 37.80]),
            ('0412', 413020.00, 6013610.00, -25.70, [2.00, 9.80, 23.10, 30.50]),
        ],
    },
}

SPT_DEPTHS = [1.00, 4.50, 7.50, 12.00, 16.50, 21.00, 27.00, 31.50]


def spt_at(location_index, depth, unit):
    """(seating blows, main blows, penetration mm, N or None, remark)."""
    base = {0: 8, 1: 22, 2: 44, 3: 38}[unit]
    n = base + (location_index * 3 + int(depth)) % 7
    if unit == 2 and depth >= 16.0 and (location_index + int(depth)) % 3 == 0:
        # Refusal in the dense sand: 50 blows before the full 300 mm, so the
        # test has no N value. The AGS null is "" and the refusal is a remark.
        pen = 75 + 15 * (location_index % 3)
        return (25, 50, pen, None, '50 blows for %d mm' % pen)
    return (max(1, n // 3), n, 300, n, '')


def build(key):
    c = CAMPAIGNS[key]
    lines = []
    lines += group('PROJ',
                   ['PROJ_ID', 'PROJ_NAME', 'PROJ_LOC', 'PROJ_CLNT', 'PROJ_CONT', 'PROJ_ENG'],
                   ['', '', '', '', '', ''],
                   ['ID', 'X', 'X', 'X', 'X', 'X'],
                   [['NSW-2026-GI', 'North Sea Wind Array, Phase 2 Foundations',
                     'Southern North Sea, Block 44/18', 'Array Developer Ltd',
                     'Offshore Geotechnics Ltd', 'Foundation Design Partners']])
    lines.append('')
    lines += group('TRAN',
                   ['TRAN_ISNO', 'TRAN_DATE', 'TRAN_PROD', 'TRAN_STAT', 'TRAN_AGS', 'TRAN_RECV', 'TRAN_DLIM', 'TRAN_RCON'],
                   ['', 'yyyy-mm-dd', '', '', '', '', '', ''],
                   ['X', 'DT', 'X', 'X', 'X', 'X', 'X', 'X'],
                   [[c['issue'], c['date'], 'Offshore Geotechnics Ltd', 'FINAL', '4.1',
                     'Foundation Design Partners', '|', '+']])
    lines.append('')

    loca = []
    geol = []
    ispt = []
    for index, (name, east, north, seabed, bases) in enumerate(c['locations']):
        loca.append([name, 'CP+RC', 'FINAL', '%.2f' % east, '%.2f' % north,
                     'ETRS89 / UTM zone 31N', '%.2f' % seabed, '%.2f' % bases[-1], c['date']])
        top = 0.0
        for unit, base in enumerate(bases):
            desc, leg, geo = UNITS[unit]
            geol.append([name, '%.2f' % top, '%.2f' % base, desc, leg, geo])
            for depth in SPT_DEPTHS:
                if top <= depth < base:
                    seat, main, pen, n, rep = spt_at(index, depth, unit)
                    ispt.append([name, '%.2f' % depth, str(seat), str(main), str(pen),
                                 '' if n is None else str(n), rep])
            top = base

    lines += group('LOCA',
                   ['LOCA_ID', 'LOCA_TYPE', 'LOCA_STAT', 'LOCA_NATE', 'LOCA_NATN', 'LOCA_GREF', 'LOCA_GL', 'LOCA_FDEP', 'LOCA_STAR'],
                   ['', '', '', 'm', 'm', '', 'm', 'm', 'yyyy-mm-dd'],
                   ['ID', 'PA', 'PA', '2DP', '2DP', 'PA', '2DP', '2DP', 'DT'],
                   loca)
    lines.append('')
    lines += group('GEOL',
                   ['LOCA_ID', 'GEOL_TOP', 'GEOL_BASE', 'GEOL_DESC', 'GEOL_LEG', 'GEOL_GEOL'],
                   ['', 'm', 'm', '', '', ''],
                   ['ID', '2DP', '2DP', 'X', 'PA', 'PA'],
                   geol)
    lines.append('')
    lines += group('ISPT',
                   ['LOCA_ID', 'ISPT_TOP', 'ISPT_SEAT', 'ISPT_MAIN', 'ISPT_NPEN', 'ISPT_NVAL', 'ISPT_REP'],
                   ['', 'm', '', '', 'mm', '', ''],
                   ['ID', '2DP', '0DP', '0DP', '0DP', '0DP', 'X'],
                   ispt)
    lines.append('')
    lines += group('ABBR',
                   ['ABBR_HDNG', 'ABBR_CODE', 'ABBR_DESC'],
                   ['', '', ''],
                   ['X', 'X', 'X'],
                   [['LOCA_TYPE', 'CP+RC', 'Cable percussion followed by rotary coring'],
                    ['LOCA_STAT', 'FINAL', 'Final'],
                    ['GEOL_LEG', '102', 'SAND'],
                    ['GEOL_LEG', '103', 'Dense SAND'],
                    ['GEOL_LEG', '201', 'CLAY'],
                    ['GEOL_LEG', '202', 'Hard CLAY']])
    lines.append('')
    lines += group('TYPE',
                   ['TYPE_TYPE', 'TYPE_DESC'],
                   ['', ''],
                   ['X', 'X'],
                   [['0DP', 'Value; no decimal places'],
                    ['2DP', 'Value; 2 decimal places'],
                    ['DT', 'Date time in international format'],
                    ['ID', 'Unique identifier'],
                    ['PA', 'Text listed in ABBR Group'],
                    ['X', 'Text']])
    lines.append('')
    lines += group('UNIT',
                   ['UNIT_UNIT', 'UNIT_DESC'],
                   ['', ''],
                   ['X', 'X'],
                   [['m', 'metre'], ['mm', 'millimetre'], ['yyyy-mm-dd', 'year month day']])
    return (CRLF.join(lines) + CRLF).encode('ascii')


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('AGS4 deliveries for ags4-wind-farm-site-investigation')
    for key in sorted(CAMPAIGNS):
        payload = build(key)
        with open(os.path.join(LANDING, CAMPAIGNS[key]['file']), 'wb') as handle:
            handle.write(payload)
        print('  %-36s %6d bytes' % (CAMPAIGNS[key]['file'], len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

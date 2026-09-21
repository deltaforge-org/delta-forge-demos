"""Write the two ECLIPSE deck revisions this demo reads.

Scenario: a reservoir engineering team keeps its simulation input under change
control. Every revision of the history-match deck is archived into the lake as
it is issued, so a question such as "which wells did revision B add, and which
rate limits did it change" is a query over the archive rather than a diff over
a dozen text files. Revision A was issued on 2 March, revision B on 9 March.

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# What the decks are built to exercise

A deck is keyword text, stitched together from several files by INCLUDE, and
nearly everything that goes wrong in reading one goes wrong silently. Every
construct below comes from the canonical open decks (Norne, SPE1), not from
the reader:

  - Both revisions share their grid and property files and differ in the
    schedule include, the way a real deck history does. Revision B's schedule
    includes a FURTHER file, `wells/infill.inc`, which has to resolve beside
    the schedule that names it, not beside the deck.
  - SATOPTS is followed by `HYSTER  /` at column 1, and ENDSCALE by
    `NODIR   REVERS /`. Both look exactly like keywords until the slash on the
    line says they are records.
  - OIL, WATER, GAS, DISGAS, METRIC and every section marker carry no data at
    all, and must still be reported.
  - `WBHP` then a bare `/` is a summary vector for every well: a keyword whose
    only record is empty. It carries no data and must still be reported.
  - The grid arrays are run-length groups (`300*0.28`), which a structural
    index keeps compressed: four rows, not twelve hundred.
  - `4*` is four DEFAULTED items, not the number four.
  - `EQLDIMS` has prose after its slash with no `--` in front of it.
  - TITLE's data is the next line, whole, commas and all.
  - Revision A has a WCONPROD shut-in parked BELOW `END`, which the simulator
    never reads and nor should anything else.

The include files use the `.inc` extension, which is what keeps them out of
the table: the deck reader lists `.DATA` files only, and DISCOVER samples only
extensions it recognises, so the includes are followed from the deck that
names them rather than read as decks of their own.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
LF = chr(10)

REV_A = '2026-03-02_nordland_rev_a.DATA'
REV_B = '2026-03-09_nordland_rev_b.DATA'


GRID_INC = [
    '-- Nordland Ridge sector model: grid geometry and static properties.',
    '-- 20 x 15 x 4 cells, one run-length group per layer.',
    'DX',
    '  1200*100 /',
    '',
    'DY',
    '  1200*100 /',
    '',
    'DZ',
    '  300*12 300*10 300*8 300*15 /',
    '',
    'TOPS',
    '  300*2000 /',
    '',
    'PORO',
    '  300*0.28 300*0.24 300*0.19 300*0.12 /',
    '',
    'PERMX',
    '  300*850 300*420 300*95 300*12 /',
    '',
    'NTG',
    '  1200*0.85 /',
    '',
    'COPY',
    "  'PERMX' 'PERMY' /",
    "  'PERMX' 'PERMZ' /",
    '/',
    '',
    'MULTIPLY',
    "  'PERMZ' 0.1 /",
    '/',
    '',
]

PROPS_INC = [
    '-- Nordland Ridge: fluid and rock properties.',
    'PVTW',
    '  250 1.03 4.5E-5 0.4 0 /',
    '',
    'DENSITY',
    '  850 1030 0.95 /',
    '',
    'ROCK',
    '  250 5.0E-5 /',
    '',
    'SWOF',
    '-- Sw     krw     krow    Pcow',
    '  0.20   0.000   1.000   0',
    '  0.35   0.020   0.600   0',
    '  0.50   0.090   0.280   0',
    '  0.65   0.230   0.080   0',
    '  0.80   0.450   0.000   0',
    '/',
    '',
]

SCHEDULE_R1_INC = [
    '-- Nordland Ridge schedule, revision A: two producers and one injector.',
    'RPTRST',
    "  'BASIC=2' /",
    '',
    'WELSPECS',
    "  'B-1H'  'NORTH'   5   4  2010  'OIL'   /",
    "  'B-2H'  'NORTH'  12   6  2010  'OIL'   /",
    "  'C-1H'  'SOUTH'   8  11  2010  'WATER' /",
    '/',
    '',
    'COMPDAT',
    "  'B-1H'   5   4  1  2  'OPEN'  1*  1*  0.216 /",
    "  'B-2H'  12   6  1  3  'OPEN'  1*  1*  0.216 /",
    "  'C-1H'   8  11  3  4  'OPEN'  1*  1*  0.216 /",
    '/',
    '',
    'WCONPROD',
    "  'B-1H'  'OPEN'  'ORAT'  2500  4*  180 /",
    "  'B-2H'  'OPEN'  'ORAT'  2000  4*  180 /",
    '/',
    '',
    'WCONINJE',
    "  'C-1H'  'WATER'  'OPEN'  'RATE'  4000  1*  320 /",
    '/',
    '',
    'TSTEP',
    '  12*30.4 /',
    '',
]

SCHEDULE_R2_INC = [
    '-- Nordland Ridge schedule, revision B: the infill producer B-3H is added',
    '-- from its own file, B-2H is cut back after early water, and the forecast',
    '-- runs a second year.',
    'RPTRST',
    "  'BASIC=2' /",
    '',
    'WELSPECS',
    "  'B-1H'  'NORTH'   5   4  2010  'OIL'   /",
    "  'B-2H'  'NORTH'  12   6  2010  'OIL'   /",
    "  'C-1H'  'SOUTH'   8  11  2010  'WATER' /",
    '/',
    '',
    'COMPDAT',
    "  'B-1H'   5   4  1  2  'OPEN'  1*  1*  0.216 /",
    "  'B-2H'  12   6  1  3  'OPEN'  1*  1*  0.216 /",
    "  'C-1H'   8  11  3  4  'OPEN'  1*  1*  0.216 /",
    '/',
    '',
    'INCLUDE',
    "  'wells/infill.inc' /",
    '',
    'WCONPROD',
    "  'B-1H'  'OPEN'  'ORAT'  2500  4*  180 /",
    "  'B-2H'  'OPEN'  'ORAT'  1500  4*  180 /",
    "  'B-3H'  'OPEN'  'ORAT'  1800  4*  180 /",
    '/',
    '',
    'WCONINJE',
    "  'C-1H'  'WATER'  'OPEN'  'RATE'  4500  1*  320 /",
    '/',
    '',
    'TSTEP',
    '  24*30.4 /',
    '',
]

INFILL_INC = [
    '-- Infill producer B-3H, planned in revision B.',
    'WELSPECS',
    "  'B-3H'  'NORTH'  16   9  2015  'OIL'   /",
    '/',
    '',
    'COMPDAT',
    "  'B-3H'  16   9  1  2  'OPEN'  1*  1*  0.216 /",
    '/',
    '',
]


def deck(revision, schedule_file, tail):
    lines = [
        '-- Nordland Ridge sector model, history match deck.',
        '-- Issued under change control; see the revision in TITLE.',
        'RUNSPEC',
        '',
        'TITLE',
        '   Nordland Ridge sector model, history match rev %s' % revision,
        '',
        'DIMENS',
        '  20 15 4 /',
        '',
        'OIL',
        'WATER',
        'GAS',
        'DISGAS',
        '',
        'METRIC',
        '',
        'START',
        "  1 'JAN' 2025 /",
        '',
        'WELLDIMS',
        '  8 50 2 8 /',
        '',
        'TABDIMS',
        '  1 1 20 20 /',
        '',
        'SATOPTS',
        'HYSTER  /',
        '',
        'ENDSCALE',
        'NODIR   REVERS /',
        '',
        'EQLDIMS',
        '  1 1*  20 /   one equilibration region, the rest defaulted',
        '',
        'UNIFOUT',
        '',
        'GRID',
        '',
        'INCLUDE',
        "  'include/grid.inc' /",
        '',
        'PROPS',
        '',
        'INCLUDE',
        "  'include/props.inc' /",
        '',
        'REGIONS',
        '',
        'SATNUM',
        '  1200*1 /',
        '',
        'SOLUTION',
        '',
        'EQUIL',
        '  2100 210 2150 0 1950 0 1 1 0 /',
        '',
        'SUMMARY',
        '',
        'FOPR',
        'FWPR',
        'FGPR',
        'FOPT',
        'FWCT',
        'WBHP',
        '/',
        'WOPR',
        '/',
        '',
        'SCHEDULE',
        '',
        'INCLUDE',
        "  '%s' /" % schedule_file,
        '',
        'END',
    ]
    lines.extend(tail)
    return (LF.join(lines) + LF).encode('ascii')


# Revision A carries a shut-in an engineer parked below END while testing a
# scenario. The simulator stops reading at END, so the shut-in never happened.
PARKED_BELOW_END = [
    '',
    '-- Parked while testing a shut-in scenario. Not part of the run.',
    'WCONPROD',
    "  'B-1H'  'SHUT'  /",
    '/',
]


def write(relative, payload):
    path = os.path.join(LANDING, *relative.split('/'))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'wb') as handle:
        handle.write(payload)
    print('  %-44s %6d bytes' % (relative, len(payload)))


def text(lines):
    return (LF.join(lines) + LF).encode('ascii')


def main():
    print('ECLIPSE decks for eclipse-deck-change-control')
    write(REV_A, deck('A', 'include/schedule_r1.inc', PARKED_BELOW_END))
    write(REV_B, deck('B', 'include/schedule_r2.inc', []))
    write('include/grid.inc', text(GRID_INC))
    write('include/props.inc', text(PROPS_INC))
    write('include/schedule_r1.inc', text(SCHEDULE_R1_INC))
    write('include/schedule_r2.inc', text(SCHEDULE_R2_INC))
    write('include/wells/infill.inc', text(INFILL_INC))
    return 0


if __name__ == '__main__':
    sys.exit(main())

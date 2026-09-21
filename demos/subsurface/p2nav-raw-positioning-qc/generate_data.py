"""Write the two IOGP P2/11 raw positioning files this demo reads.

Scenario: the Hild West 4D monitor survey is being shot, and the onboard QC
geophysicist checks each sail line's raw positioning before the line is
accepted. P2/11 carries what the navigation system actually recorded, before
it was adjusted into the positions a P1/11 post-plot reports: the shot events,
the network adjustment quality figures per shot, and the realtime tide.

  3 August   sail line HW26M-1001, shot points 1001 to 1060
  4 August   sail line HW26M-1002, shot points 2001 to 2050

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# The records, as IOGP report 483-2 (P2/11 v1.1) defines them

  E2,1,0,0  General Event Data: 5 acquisition line reference, 6 preplot line
            reference, 7 acquisition point number, 8 preplot point number,
            9 time, 10 additional data fields.
  E2,1,0,1  Event Attribute Data: 5 to 8 as above, 9 event index number,
            10 time, 11 system reference number, 12 attribute record type
            number, 13 additional data fields, whose items are defined by the
            HC,2,1,3 header: here network unit variance, network degrees of
            freedom and misclosure, written `1.08;3444;3.29` in ONE field.
  T2,0,5,2  Tidal Correction, Realtime: 5 port number, 6 time, 7 correction,
            8 additional data fields.

The header records are the specification's own (HC,1,2,0 time reference,
HC,2,1,3 attribute record type, H2,0,0,1 acquisition line details, H2,1,3,0
general event data definition, H2,0,5,0 tidal port), and their definitions
carry semicolon lists of their own.

# What the files are built to exercise

  - Line 1001 is missing shot point 1037: the gun controller skipped it, so
    there are 59 events for 60 shot points.
  - Line 1002 has a burst of degraded network solutions, shot points 2031 to
    2036, when a tail buoy's positioning dropped out: unit variance above 2.
  - The quality figures live in an Additional Field List, which the reader
    keeps whole so its field number still matches the specification.
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
LF = chr(10)


def clock(seconds_of_day):
    h = int(seconds_of_day // 3600)
    m = int(seconds_of_day % 3600 // 60)
    s = seconds_of_day - h * 3600 - m * 60
    return h, m, s


def stamp(date, seconds_of_day):
    h, m, s = clock(seconds_of_day)
    return '%s:%02d:%02d:%05.2f' % (date, h, m, s)


def line_file(date, line_name, sequence, first_sp, last_sp, missing, degraded, start_s, tide_base):
    lines = [
        'HC,0,0,0,Format Identification,P2/11,1.1',
        'HC,1,2,0,Time Reference System,1,1,0.0,UTC,0,,5',
        'HC,2,1,3,Attribute Record Type Definition,2,1,1,1,3,'
        '2;1;Network Unit Variance;4,4;1;Network Degrees of Freedom;4,7;1;Misclosure;1',
        'H2,0,0,1,Acquisition Line Details,1,%s,%d,Straight' % (line_name, sequence),
        'H2,1,3,0,1,0,',
        'H2,0,5,0,Tidal Correction Definition,1,Stavanger,NOR,5,6,58.9700,5.7331',
    ]
    shot_interval_s = 6.25
    events = []
    attributes = []
    tides = []
    for index, sp in enumerate(range(first_sp, last_sp + 1)):
        seconds = start_s + index * shot_interval_s
        if sp == missing:
            continue
        t = stamp(date, seconds)
        events.append('E2,1,0,0,1,1,%d,%d,%s,' % (sp, sp, t))
        if degraded[0] <= sp <= degraded[1]:
            variance = 2.10 + 0.07 * (sp - degraded[0])
            misclosure = 6.40 + 0.35 * (sp - degraded[0])
            freedom = 3398 + (sp % 5)
        else:
            variance = 1.00 + 0.01 * ((sp * 7) % 23)
            misclosure = 3.10 + 0.02 * ((sp * 11) % 31)
            freedom = 3440 + (sp % 7)
        attributes.append('E2,1,0,1,1,1,%d,%d,,%s,2,1,%.2f;%d;%.2f' % (sp, sp, t, variance, freedom, misclosure))
        if index % 10 == 0:
            correction = tide_base + 0.03 * (index // 10)
            tides.append('T2,0,5,2,1,%s,%.2f,' % (t, correction))
    lines += events + attributes + tides
    return (LF.join(lines) + LF).encode('ascii')


FILES = [
    ('2026-08-03_hw26m_1001.p211',
     dict(date='2026:08:03', line_name='HW26M-1001', sequence=1, first_sp=1001, last_sp=1060,
          missing=1037, degraded=(0, -1), start_s=14 * 3600 + 5 * 60, tide_base=0.84)),
    ('2026-08-04_hw26m_1002.p211',
     dict(date='2026:08:04', line_name='HW26M-1002', sequence=2, first_sp=2001, last_sp=2050,
          missing=None, degraded=(2031, 2036), start_s=9 * 3600 + 40 * 60, tide_base=1.12)),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('IOGP P2/11 raw positioning for p2nav-raw-positioning-qc')
    for name, spec in FILES:
        payload = line_file(**spec)
        with open(os.path.join(LANDING, name), 'wb') as handle:
            handle.write(payload)
        print('  %-32s %6d bytes' % (name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Write the RMS well exports this demo reads.

Scenario: a geomodelling team hands its blocked wells to petrophysics for a
net-to-gross review of the Hugin reservoir. The wells come out of RMS in its
own ASCII well format, which is what a LAS log becomes once it has been loaded
into a project, blocked, zoned and given facies. Two exports arrive a day
apart:

  11 May   the current project (Hugin geomodel v7)   F-11 T2 and F-12
  12 May   the 2019 legacy project, for comparison    F-14

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# What the files are built to exercise

  - Norwegian well names contain spaces and a slash: `NO 15/9-F-11 T2`. The
    head line is `<name> <x> <y> [<rkb>]`, and a reader that takes the first
    token as the name tries to parse `15/9-F-11` as an easting.
  - The kelly bushing height is optional. The legacy project wrote none, so
    F-14's head line ends in two numbers, not three.
  - A discrete log carries its code table on its own definition line, and the
    table belongs to the FILE. The legacy project numbered its facies
    differently: code 1 is Channel in the current project and Shale in the
    legacy one. Grouping by the code merges the two; grouping by the label
    does not.
  - The legacy project never computed permeability, so F-14 has no KLOGH log.
    One table over the three files is the union of their logs.
  - -999.0 marks a missing sample, for a measured and a coded log alike: the
    porosity log starts four samples below the top of each well, and F-12's
    zonation stops five samples above its last sample.
"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
LF = chr(10)

UNDEFINED = '-999.0'

ZONES_V7 = [(0, 'Draupne'), (1, 'Hugin_Upper'), (2, 'Hugin_Lower'), (3, 'Sleipner')]
FACIES_V7 = [(0, 'Shale'), (1, 'Channel'), (2, 'Shoreface'), (3, 'Coal')]
# The 2019 project's own facies table: the same rock, numbered differently,
# and no coal class.
FACIES_2019 = [(0, 'Channel'), (1, 'Shale'), (2, 'Shoreface')]


class Well:
    def __init__(self, file_name, name, x, y, rkb, samples, top_tvdss, dx, dy, dz,
                 zone_breaks, facies_codes, has_klogh, phit_bias, zone_blank_tail):
        self.file_name = file_name
        self.name = name
        self.x = x
        self.y = y
        self.rkb = rkb
        self.samples = samples
        self.top_tvdss = top_tvdss
        self.dx, self.dy, self.dz = dx, dy, dz
        self.zone_breaks = zone_breaks
        self.facies_codes = facies_codes
        self.has_klogh = has_klogh
        self.phit_bias = phit_bias
        self.zone_blank_tail = zone_blank_tail


def zone_at(well, index):
    for code, first_index in reversed(well.zone_breaks):
        if index >= first_index:
            return code
    return well.zone_breaks[0][0]


def facies_name_at(index, zone):
    """The rock, by name. Numbering it is each project's own business."""
    if zone == 0:
        return 'Shale'
    phase = (index * 7) % 11
    if zone == 3 and phase == 0:
        return 'Coal'
    if phase < 5:
        return 'Channel'
    if phase < 8:
        return 'Shoreface'
    return 'Shale'


def phit_at(well, index, facies):
    base = {'Channel': 0.235, 'Shoreface': 0.175, 'Shale': 0.055, 'Coal': 0.02}[facies]
    return round(base + well.phit_bias + 0.012 * math.sin(index / 3.0), 4)


def klogh_at(phit):
    return round(max(0.01, 4200.0 * phit ** 3 / (1.0 - phit) ** 2), 3)


def render(well):
    codes = dict((name, code) for code, name in well.facies_codes)
    logs = [
        'Zone DISC ' + ' '.join('%d %s' % pair for pair in ZONES_V7),
        'Facies DISC ' + ' '.join('%d %s' % pair for pair in well.facies_codes),
        'PHIT UNK lin',
    ]
    if well.has_klogh:
        logs.append('KLOGH mD log')
    head = '%s %.2f %.2f' % (well.name, well.x, well.y)
    if well.rkb is not None:
        head += ' %.1f' % well.rkb
    lines = ['1.0', 'Unknown', head, str(len(logs))] + logs

    for index in range(well.samples):
        x = well.x + well.dx * index
        y = well.y + well.dy * index
        z = well.top_tvdss + well.dz * index
        zone = zone_at(well, index)
        facies_name = facies_name_at(index, zone)
        if facies_name not in codes:
            # The 2019 project has no coal class; it logged coal as shale.
            facies_name = 'Shale'
        phit = phit_at(well, index, facies_name)
        zone_text = UNDEFINED if index >= well.samples - well.zone_blank_tail else '%d' % zone
        phit_text = UNDEFINED if index < 4 else '%.4f' % phit
        values = [zone_text, '%d' % codes[facies_name], phit_text]
        if well.has_klogh:
            values.append(UNDEFINED if index < 4 else '%.3f' % klogh_at(phit))
        lines.append('%.4f %.4f %.4f %s' % (x, y, z, ' '.join(values)))
    return (LF.join(lines) + LF).encode('ascii')


WELLS = [
    Well('2026-05-11_hugin_v7_f-11_t2.w', 'NO 15/9-F-11 T2', 435050.21, 6478572.18, 54.9,
         samples=120, top_tvdss=2560.0, dx=0.42, dy=-0.31, dz=0.5,
         zone_breaks=[(0, 0), (1, 18), (2, 64), (3, 102)],
         facies_codes=FACIES_V7, has_klogh=True, phit_bias=0.0, zone_blank_tail=0),
    Well('2026-05-11_hugin_v7_f-12.w', 'NO 15/9-F-12', 435210.77, 6478391.40, 54.9,
         samples=100, top_tvdss=2571.0, dx=-0.25, dy=0.38, dz=0.5,
         zone_breaks=[(0, 0), (1, 12), (2, 52), (3, 84)],
         facies_codes=FACIES_V7, has_klogh=True, phit_bias=-0.01, zone_blank_tail=5),
    Well('2026-05-12_hugin_2019_f-14.w', 'NO 15/9-F-14', 434880.05, 6478805.62, None,
         samples=90, top_tvdss=2549.0, dx=0.15, dy=0.22, dz=0.5,
         zone_breaks=[(0, 0), (1, 10), (2, 46), (3, 76)],
         facies_codes=FACIES_2019, has_klogh=False, phit_bias=0.005, zone_blank_tail=0),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('RMS wells for rmswell-blocked-well-handover')
    for well in WELLS:
        payload = render(well)
        with open(os.path.join(LANDING, well.file_name), 'wb') as handle:
            handle.write(payload)
        print('  %-36s %-18s %6d bytes' % (well.file_name, well.name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

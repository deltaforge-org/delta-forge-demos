"""Write the three IOGP P6/11 bin grid deliveries this demo reads.

Scenario: the Hild West 3D survey is interpreted in its bin grid, and before
the interpretation project is built the data management team audits every
copy of the grid definition it holds. Three P6/11 files describe the same
grid:

  6 July    the acquisition contractor's release
  20 July   the processing contractor's re-export
  21 July   a legacy copy recovered from the 2019 site survey archive

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# What the files are built to exercise

A P6/11 position record carries each point in two coordinate reference
systems at once: the bin grid (I, J) and the map (easting, northing). The
standard declines to fix which comes first:

    "It is expected that generally CRS #1 will be the bin grid CRS [...]
     However, this is not an absolute rule."

  - The acquisition release puts the bin grid first, as the standard expects.
  - The processing re-export puts the projected CRS first. A reader that
    assumed the order would read easting 455000 as bin I, with no error.
  - The processing re-export also writes TWO node positions per B6 record.
    Fields 4 onwards may repeat, which is seven of them: six coordinates and
    the extension fields, here a node status its software adds. A reader that
    repeated the six would take the status for the start of the next position.
  - The legacy copy declares no CRS types at all, so the order cannot be
    resolved from its header. It follows the standard's expectation, and a
    reader has to say it assumed rather than read the answer.

The grid: inline I 1000 to 1100 and crossline J 2000 to 2080, nodes every 10
bins, bins 12.5 m along I and 25 m along J, I running on a bearing of 120
degrees. The perimeter is the four corners, a 1250 m by 2000 m rectangle.
"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
LF = chr(10)

I0, J0 = 1000, 2000
E0, N0 = 455000.00, 6790000.00
BIN_I_M, BIN_J_M = 12.5, 25.0
BEARING_I = math.radians(120.0)
BEARING_J = math.radians(30.0)

NODES_I = list(range(1000, 1101, 10))
NODES_J = list(range(2000, 2081, 10))
CORNERS = [(1000, 2000), (1100, 2000), (1100, 2080), (1000, 2080)]

CRS_PROJECTED = 'HC,1,4,0,CRS Number/EPSG Code/Type/Name...,%d,23031,1,projected,ED50 / UTM zone 31N'
CRS_BIN_GRID = 'HC,1,4,0,CRS Number/EPSG Code/Type/Name...,%d,,6,engineering,Hild West 3D bin grid'
CRS_UNTYPED = 'HC,1,4,0,CRS Number/EPSG Code/Type/Name...,%d,,,,%s'


def to_map(i, j):
    di = (i - I0) * BIN_I_M
    dj = (j - J0) * BIN_J_M
    east = E0 + di * math.sin(BEARING_I) + dj * math.sin(BEARING_J)
    north = N0 + di * math.cos(BEARING_I) + dj * math.cos(BEARING_J)
    return '%.2f' % east, '%.2f' % north


def tuple_for(i, j, grid_first):
    """One position set: three values per CRS, the height left empty."""
    east, north = to_map(i, j)
    grid = ['%.2f' % i, '%.2f' % j, '']
    world = [east, north, '']
    return grid + world if grid_first else world + grid


# A B6 is three fields and then seven for each position: six coordinates and
# the extension fields, which keep their delimiter when there are none.
NODE_STATUS = '100;;Node status;'


def header(project_date, crs_lines, extensions):
    return [
        'HC,0,0,0,Format Identification,P6/11,1.0',
        'HC,0,1,0,Project Name...,Hild West 3D,HW3D,%s,%s' % (project_date, project_date),
        'HC,1,0,0,Unit Definition...,1,metre,9001',
    ] + crs_lines + [
        'H6,0,1,0,Bin Grid Definition...,Hild West 3D,12.5,25.0,120.0',
        'H6,1,0,0,Bin Node Position Record Definition...,1,1,2,%d' % len(extensions)
        + ''.join(',' + definition for definition in extensions),
        'H6,2,0,0,Survey Perimeter Definition...,1,Total Coverage,1,2,2,Total Coverage,0,',
    ]


def perimeter(grid_first):
    return [','.join(['M6', '0', '1', '1', str(point), '1'] + tuple_for(i, j, grid_first) + [''])
            for point, (i, j) in enumerate(CORNERS, start=1)]


def acquisition():
    lines = header('2026:07:06', [CRS_BIN_GRID % 1, CRS_PROJECTED % 2], [])
    for i in NODES_I:
        for j in NODES_J:
            lines.append(','.join(['B6', '0', '1'] + tuple_for(i, j, True) + ['']))
    return lines + perimeter(True)


def processing():
    # Projected CRS first: slot 1 is the map, slot 2 the bin grid.
    lines = header('2026:07:20', [CRS_PROJECTED % 1, CRS_BIN_GRID % 2], [NODE_STATUS])
    nodes = [(i, j) for i in NODES_I for j in NODES_J]
    for start in range(0, len(nodes), 2):
        pair = nodes[start:start + 2]
        # One extension field, a node status, after each position.
        sets = [value for i, j in pair for value in tuple_for(i, j, False) + ['OK']]
        lines.append(','.join(['B6', '0', '1'] + sets))
    return lines + perimeter(False)


def legacy():
    # The archive copy carries the four corner nodes only, and its CRS
    # records name the systems without typing them.
    lines = header('2019:05:14', [CRS_UNTYPED % (1, 'Hild West 3D bin grid'),
                                  CRS_UNTYPED % (2, 'ED50 / UTM zone 31N')], [])
    for i, j in CORNERS:
        lines.append(','.join(['B6', '0', '1'] + tuple_for(i, j, True) + ['']))
    return lines + perimeter(True)


FILES = [
    ('2026-07-06_hild_west_3d_acquisition.p611', acquisition),
    ('2026-07-20_hild_west_3d_processing.p611', processing),
    ('2026-07-21_hild_west_3d_legacy_2019.p611', legacy),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('IOGP P6/11 bin grids for bingrid-3d-survey-grid-audit')
    for name, build in FILES:
        payload = (LF.join(build()) + LF).encode('ascii')
        with open(os.path.join(LANDING, name), 'wb') as handle:
            handle.write(payload)
        print('  %-44s %6d bytes' % (name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

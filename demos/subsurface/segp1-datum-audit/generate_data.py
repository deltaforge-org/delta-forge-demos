"""Project the latitude and longitude of every position with PROJ (through pyproj), on three ellipsoids.

    pip install pyproj
    python generate_data.py

The navigation is the U.S. Geological Survey's, as it is published and unchanged (public domain):

    https://pubs.usgs.gov/of/2000/0242/nav/shotnav/a1sp1k.seg    Open-File Report 00-242
    https://pubs.usgs.gov/of/2000/0396/nav/shotnav/fire200.seg   Open-File Report 00-396

A SEG-P1 record has a position twice, as an angle and on the map. What PROJ makes of the one is an
independent measure of the other.
"""
import csv
import os

from pyproj import Proj

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data')
ELLIPSOIDS = ['clrk66', 'GRS80', 'clrk80']


def degrees(text, digits):
    """Degrees, minutes and seconds with two implied decimals, and a letter."""
    body = text[:-1]
    value = float(body[:digits]) + float(body[digits:digits + 2] or 0) / 60 + float(body[digits + 2:]) / 100 / 3600
    return -value if text[-1] in 'SW' else value


def main():
    utm = [Proj(proj='utm', zone=18, ellps=e) for e in ELLIPSOIDS]
    os.makedirs(os.path.join(DATA, 'reference'), exist_ok=True)
    with open(os.path.join(DATA, 'reference', 'proj_positions.csv'), 'w', newline='\n', encoding='ascii') as out:
        w = csv.writer(out, lineterminator='\n')
        w.writerow(['source_file', 'line_name', 'point_number', 'map_e', 'map_n'] + [e.lower() + c for e in ELLIPSOIDS for c in ('_e', '_n')])
        written = set()
        for name in ('a1sp1k.seg', 'fire200.seg'):
            with open(os.path.join(DATA, 'navigation', name), encoding='ascii') as f:
                # A header of twenty records, and then a record a position.
                for line in f.read().splitlines()[20:]:
                    if not line.strip():
                        continue
                    latitude, longitude = degrees(line[26:35], 2), degrees(line[35:45], 3)
                    key = (name, line[1:17].strip(), int(line[17:25]), int(line[45:53]), int(line[53:61]))
                    # A position that was fired twice is in the file twice and here once.
                    if key not in written:
                        written.add(key)
                        w.writerow(list(key) + ['%.3f' % v for p in utm for v in p(longitude, latitude)])


main()

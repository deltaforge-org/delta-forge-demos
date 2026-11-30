"""Write the track feeds of a survey fleet as GeoJSON sequences with GDAL (through pyogrio).

    pip install pyogrio shapely geopandas
    python generate_data.py

The vessels are invented.
"""
import os

import geopandas as gpd
import pyogrio
from shapely.geometry import LineString, Point

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
VESSELS = [('Ramform Nord', 'seismic'), ('Havørn', 'seismic'), ('Ø-Guard 3', 'guard'), ('Tekla "T"', 'supply')]


def positions(day):
    rows = []
    for v, (name, role) in enumerate(VESSELS):
        for k in range(30 if v < 2 else 12):
            # A position report with no fix has no geometry.
            fix = not (v == 2 and k in (4, 5))
            rows.append(dict(vessel=name, role=role, report=day * 1000 + v * 100 + k,
                             speed_kn=round(4.2 + 0.1 * ((k * 3 + v) % 9), 1) if fix else None,
                             on_line=bool(v < 2 and 5 <= k < 25),
                             geometry=Point(round(2.10 + 0.02 * k + 0.1 * v, 4), round(61.0 + 0.01 * day + 0.005 * v, 4))
                             if fix else None))
    return gpd.GeoDataFrame(rows, crs='EPSG:4326')


def lines(day):
    rows = []
    for v in range(2):
        start = 2.2 + 0.1 * v
        rows.append(dict(vessel=VESSELS[v][0], sail_line='SL-%d%02d' % (day, v + 1), shots=400 + 20 * v + day,
                         geometry=LineString([(round(start + 0.02 * k, 4), round(61.0 + 0.01 * day + 0.005 * v, 4))
                                              for k in range(20)])))
    return gpd.GeoDataFrame(rows, crs='EPSG:4326')


def write(path, frame, **how):
    path = os.path.join(OUT, path)
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if os.path.exists(path):
        os.remove(path)
    pyogrio.write_dataframe(frame, path, driver='GeoJSONSeq', **how)
    print(os.path.basename(path), os.path.getsize(path), open(path, 'rb').read(1))


def main():
    # One feature to a line, and the same with the record separators of RFC 8142.
    write('positions/2026-08-11_positions.geojsonl', positions(11))
    write('positions/2026-08-12_positions.geojsonseq', positions(12), RS='YES')
    write('lines/2026-08-11_lines.geojsonl', lines(11))
    write('lines/2026-08-12_lines.geojsonseq', lines(12), RS='YES')


main()

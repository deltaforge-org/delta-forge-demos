"""Write a licensing authority's delivery as zipped shapefiles with GDAL (through pyogrio).

    pip install pyogrio shapely geopandas
    python generate_data.py

The licences are invented. The authority withdrew two licences after the export the way dBASE
does, by marking their records deleted, and the shapes stayed in the .shp.
"""
import io
import os
import shutil
import tempfile
import zipfile

import geopandas as gpd
from shapely.geometry import LineString, MultiPolygon, Polygon

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')
HOLDERS = ['Нордхавет Петролеум', 'Печора Газ', 'Oresund Energi', 'Tundra Oil']


def licences():
    rows = []
    for n in range(24):
        x, y = 500000.0 + (n % 6) * 12000.0, 7500000.0 + (n // 6) * 15000.0
        ring = [(x, y), (x, y + 13000), (x + 10000, y + 13000), (x + 10000, y), (x, y)]
        if n % 8 == 5:
            # A producing field cut out of the licence.
            hole = [(x + 3000, y + 4000), (x + 6000, y + 4000), (x + 6000, y + 8000), (x + 3000, y + 8000), (x + 3000, y + 4000)]
            shape = Polygon(ring, [hole])
        elif n % 8 == 2:
            # Two parts of one licence.
            shape = MultiPolygon([Polygon(ring), Polygon([(a + 100000, b) for a, b in ring])])
        else:
            shape = Polygon(ring)
        rows.append(dict(LICENCE='L-%03d' % (100 + n), HOLDER=HOLDERS[n % 4] if n % 4 >= 2 else HOLDERS[n % 2],
                         AWARDED=1996 + n, SHARE_PCT=round(100.0 - n * 1.25, 2), OPERATED=1 if n % 3 else 0,
                         geometry=shape))
    return gpd.GeoDataFrame(rows, crs='EPSG:32639')


def pipelines():
    rows = []
    for n in range(9):
        x = 498000.0 + n * 9000.0
        rows.append(dict(NAME='Труба %d' % (n + 1), DIAM_MM=508 + 102 * (n % 3), PRESS_BAR=70.0 + n * 2.5,
                         geometry=LineString([(x, 7490000.0), (x + 3000, 7520000.0), (x + 1000, 7560000.0)])))
    return gpd.GeoDataFrame(rows, crs='EPSG:32639')


def layer(folder, name, frame, encoding):
    path = os.path.join(folder, name + '.shp')
    frame.to_file(path, engine='pyogrio', driver='ESRI Shapefile', encoding=encoding)
    return path


def mark_deleted(dbf, numbers):
    body = bytearray(open(dbf, 'rb').read())
    start, size = int.from_bytes(body[8:10], 'little'), int.from_bytes(body[10:12], 'little')
    for n in numbers:
        body[start + n * size] = 0x2A
    open(dbf, 'wb').write(body)


def pack(folder, path):
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, 'w', zipfile.ZIP_DEFLATED) as z:
        for name in sorted(os.listdir(folder)):
            body = bytearray(open(os.path.join(folder, name), 'rb').read())
            if name.endswith('.dbf'):
                # The date of last update, which would be today's.
                body[1:4] = bytes([126, 5, 4])
            z.writestr(zipfile.ZipInfo('delivery/' + name, (2026, 5, 4, 9, 0, 0)), bytes(body), zipfile.ZIP_DEFLATED)
    open(path, 'wb').write(buffer.getvalue())
    print(os.path.basename(path), os.path.getsize(path))


def main():
    os.makedirs(OUT, exist_ok=True)
    folder = tempfile.mkdtemp()
    dbf = layer(folder, 'licences', licences(), 'windows-1251')[:-3] + 'dbf'
    mark_deleted(dbf, [7, 19])
    layer(folder, 'pipelines', pipelines(), 'UTF-8')
    pack(folder, os.path.join(OUT, '2026-05-04_authority_delivery.zip'))
    shutil.rmtree(folder)


main()

"""Write a bathymetry delivery as GeoTIFF with GDAL (through rasterio).

    pip install rasterio numpy
    python generate_data.py

The seabed is invented. The four tiles hold one surface cut in quarters, each tile stored in a
different way a vendor really stores one.
"""
import os

import numpy as np
import rasterio
from rasterio.transform import from_origin

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')
N, CELL, WEST, NORTH = 64, 25.0, 452000.0, 6781000.0


def seabed():
    """Depth of a 128 x 128 grid: a slope, a channel across it and a pockmark."""
    r, c = np.mgrid[0:2 * N, 0:2 * N].astype(float)
    z = -310.0 - 0.35 * c - 0.1 * r
    z -= 18.0 * np.exp(-((r - 0.6 * c - 20.0) / 7.0) ** 2)
    z -= 9.0 * np.exp(-(((r - 96) / 4.0) ** 2 + ((c - 30) / 4.0) ** 2))
    return np.round(z, 2).astype(np.float32)


def main():
    os.makedirs(OUT, exist_ok=True)
    z = seabed()
    ways = {
        'nw': dict(compress='deflate', predictor=3, tiled=True, blockxsize=32, blockysize=32),
        'ne': dict(compress='lzw', predictor=2, tiled=False, dtype='int16'),
        'sw': dict(compress='zstd', tiled=True, blockxsize=64, blockysize=64),
        'se': dict(compress='none', tiled=False, BIGTIFF='YES'),
    }
    for name, way in ways.items():
        way = dict(way)
        row, col = (0 if name[0] == 'n' else N), (0 if name[1] == 'w' else N)
        data = z[row:row + N, col:col + N].copy()
        dtype = way.pop('dtype', 'float32')
        nodata = -9999.0
        if name == 'sw':
            # The corner no line of the survey covered.
            data[N - 8:, :8] = nodata
        if dtype == 'int16':
            # Centimetres above a datum 400 m down fit sixteen bits.
            data, nodata = np.round((data + 400.0) * 100).astype(np.int16), -32768
        path = os.path.join(OUT, '2026-05-18_seabed_%s.tif' % name)
        with rasterio.open(path, 'w', driver='GTiff', width=N, height=N, count=1, dtype=dtype, crs='EPSG:32631',
                           nodata=nodata, transform=from_origin(WEST + col * CELL, NORTH - row * CELL, CELL, CELL),
                           **way) as f:
            f.write(data, 1)
        print(os.path.basename(path), os.path.getsize(path))
    # Backscatter over the north west tile: three bands of eight bits.
    r, c = np.mgrid[0:N, 0:N]
    bands = np.stack([(r * 3 + c) % 256, (r + c * 5) % 256, (r * c) % 256]).astype(np.uint8)
    path = os.path.join(HERE, 'data', 'backscatter', '2026-05-18_backscatter_nw.tif')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with rasterio.open(path, 'w', driver='GTiff', width=N, height=N, count=3, dtype='uint8', crs='EPSG:32631',
                       transform=from_origin(WEST, NORTH, CELL, CELL), compress='deflate', interleave='pixel') as f:
        f.write(bands)
    print(os.path.basename(path), os.path.getsize(path))


main()

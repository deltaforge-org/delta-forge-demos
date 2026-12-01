"""Write one map in every compression an archive of maps has, with GDAL (through rasterio) and tifffile.

    pip install rasterio tifffile numpy
    python generate_data.py

The map is invented.
"""
import os
import warnings

import numpy as np
import rasterio
import tifffile
from rasterio.transform import from_origin

warnings.filterwarnings('ignore')
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
W, H = 120, 96


def write(folder, name, bands, kind, **more):
    os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    path = os.path.join(OUT, folder, name)
    with rasterio.open(path, 'w', driver='GTiff', width=bands[0].shape[1], height=bands[0].shape[0], count=len(bands), dtype=kind,
                       crs='EPSG:25832', transform=from_origin(570000.0, 6720000.0, 5.0, 5.0), **more) as f:
        for n, b in enumerate(bands):
            f.write(b.astype(kind), n + 1)
    print(name, os.path.getsize(path))


def main():
    row, col = np.mgrid[0:H, 0:W]
    relief = 110 + 60 * np.sin(col / 17.0) * np.cos(row / 13.0) + 0.3 * row
    grey = np.clip(np.rint(relief), 0, 255).astype('u1')
    for name in ('none', 'packbits', 'lzw', 'deflate', 'zstd', 'lzma', 'lerc', 'lerc_deflate', 'lerc_zstd'):
        more = {'MAX_Z_ERROR': 0} if name.startswith('lerc') else {}
        write('lossless', 'grey_%s.tif' % name, [grey], 'uint8', compress=name.upper(), **more)
    # Tiles instead of strips, and the differences of neighbours instead of values.
    write('lossless', 'grey_tiled_predicted.tif', [grey], 'uint8', compress='DEFLATE', predictor=2, tiled=True, blockxsize=32,
          blockysize=32)

    depth = (relief * 1.37 - 300.0).astype('f4')
    write('bounded', 'depth_exact.tif', [depth], 'float32', compress='DEFLATE', predictor=3)
    for error in (0.01, 0.5, 4.0):
        write('bounded', 'depth_lerc_%s.tif' % str(error).replace('.', '_'), [depth], 'float32', compress='LERC', MAX_Z_ERROR=error)

    write('photograph', 'grey_jpeg.tif', [grey], 'uint8', compress='JPEG', JPEG_QUALITY=90)

    # A drawing, one bit a pixel: a frame, a grid and a road.
    ink = ((row % 24 == 0) | (col % 30 == 0) | (np.abs(col - 0.8 * row - 20) < 1.5) | (row >= H - 2)).astype('u1')
    for name in ('none', 'packbits', 'ccittrle', 'ccittfax3', 'ccittfax4'):
        write('drawings', 'ink_%s.tif' % name, [ink], 'uint8', compress=name.upper(), nbits=1)

    # Three sheets in a file, of different sizes.
    os.makedirs(os.path.join(OUT, 'sheets'), exist_ok=True)
    path = os.path.join(OUT, 'sheets', 'three_sheets.tif')
    with tifffile.TiffWriter(path) as f:
        for n, (h, w) in enumerate([(40, 60), (30, 50), (20, 24)]):
            sheet = (n * 50 + np.add.outer(np.arange(h), 2 * np.arange(w)) % 50).astype('u1')
            f.write(sheet, compression=['zlib', 'lzw', None][n], photometric='minisblack', metadata=None)
    print('three_sheets.tif', os.path.getsize(path))


main()

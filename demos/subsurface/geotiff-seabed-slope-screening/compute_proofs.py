"""The asserted values of this demo, computed by GDAL (through rasterio) and DuckDB from the files
the demo ships.

    pip install rasterio duckdb numpy pandas
    python compute_proofs.py
"""
import glob
import os
import sys

import duckdb
import numpy as np
import pandas as pd
import rasterio

HERE = os.path.dirname(os.path.abspath(__file__))

SLOPES = """WITH g AS (
    SELECT a.x, a.y, a.depth,
           DEGREES(ATAN(SQRT(POWER((e.depth - w.depth) / 50.0, 2) + POWER((n.depth - s.depth) / 50.0, 2)))) AS slope
    FROM seabed a
    JOIN seabed e ON e.x = a.x + 25 AND e.y = a.y
    JOIN seabed w ON w.x = a.x - 25 AND w.y = a.y
    JOIN seabed n ON n.x = a.x AND n.y = a.y + 25
    JOIN seabed s ON s.x = a.x AND s.y = a.y - 25) """


def pixels(path):
    with rasterio.open(path) as f:
        data = f.read(masked=True)
        rows, cols = np.mgrid[0:f.height, 0:f.width]
        xs, ys = rasterio.transform.xy(f.transform, rows.ravel(), cols.ravel())
        frame = pd.DataFrame({'file': os.path.basename(path), 'pixel_row': rows.ravel(), 'pixel_column': cols.ravel(),
                              'x': xs, 'y': ys})
        for b in range(f.count):
            values = data[b].astype(float).filled(np.nan).ravel()
            frame['band_%d' % (b + 1)] = pd.array([None if np.isnan(v) else v for v in values], dtype='Float64')
        print(os.path.basename(path), f.width, f.height, f.dtypes, f.compression, f.crs.to_epsg(), f.nodata)
        return frame


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    tiles = pd.concat([pixels(p) for p in sorted(glob.glob(os.path.join(HERE, 'data', 'landing', '*.tif')))],
                      ignore_index=True)
    back = pixels(glob.glob(os.path.join(HERE, 'data', 'backscatter', '*.tif'))[0])
    db = duckdb.connect()
    db.register('tiles', tiles)
    db.register('back', back)
    db.sql("""CREATE VIEW seabed AS SELECT *, CASE WHEN file LIKE '%_ne.tif' THEN band_1 / 100.0 - 400.0 ELSE band_1 END
              AS depth FROM tiles""")
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('tiles', """SELECT file, COUNT(*) pixels, COUNT(band_1) live, ROUND(MIN(band_1), 2) lo, ROUND(MAX(band_1), 2) hi,
        MIN(x) x0, MAX(x) x1, MIN(y) y0, MAX(y) y1 FROM tiles GROUP BY file ORDER BY file""")
    ask('depth', """SELECT file, ROUND(MIN(depth), 2) deepest, ROUND(MAX(depth), 2) shallowest, ROUND(AVG(depth), 4) mean
        FROM seabed GROUP BY file ORDER BY file""")
    ask('seam', """SELECT COUNT(*) pairs, ROUND(MAX(ABS(e.depth - w.depth)), 2) worst, ROUND(AVG(ABS(e.depth - w.depth)), 4) mean
        FROM seabed w JOIN seabed e ON e.y = w.y AND e.x = w.x + 25 WHERE w.pixel_column = 63 AND e.pixel_column = 0""")
    ask('unconverted seam', """SELECT ROUND(MAX(ABS(e.band_1 - w.band_1)), 2) worst FROM seabed w
        JOIN seabed e ON e.y = w.y AND e.x = w.x + 25 WHERE w.pixel_column = 63 AND e.pixel_column = 0""")
    ask('slopes', SLOPES + """SELECT COUNT(*) n, COUNT(slope) live, ROUND(MAX(slope), 4) steepest,
        COUNT(*) FILTER (WHERE slope > 5) over5, ROUND(AVG(slope), 4) mean FROM g""")
    ask('steepest', SLOPES + "SELECT x, y, ROUND(depth, 2) depth, ROUND(slope, 4) slope FROM g ORDER BY g.slope DESC NULLS LAST LIMIT 3")
    ask('probes', """SELECT file, pixel_row r, pixel_column c, x, y, ROUND(band_1, 2) v FROM tiles WHERE
        (pixel_row, pixel_column) IN ((0, 0), (0, 63), (63, 0), (40, 17)) ORDER BY file, r, c""")
    ask('backscatter', 'SELECT COUNT(*) n, SUM(band_1) b1, SUM(band_2) b2, SUM(band_3) b3, MAX(band_3) hi FROM back')
    ask('backscatter probe', 'SELECT band_1, band_2, band_3 FROM back WHERE pixel_row = 10 AND pixel_column = 20')
    ask('soft', """SELECT COUNT(*) n, ROUND(AVG(t.depth), 4) mean FROM seabed t JOIN back b ON b.x = t.x AND b.y = t.y
        WHERE b.band_1 < 40""")
    ask('all', """SELECT COUNT(*) n, COUNT(depth) live, ROUND(MIN(depth), 2) deepest, ROUND(MAX(depth), 2) shallowest,
        COUNT(DISTINCT x) xs, COUNT(DISTINCT y) ys FROM seabed""")


if __name__ == '__main__':
    main()

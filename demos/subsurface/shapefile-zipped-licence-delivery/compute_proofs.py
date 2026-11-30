"""The asserted values of this demo, computed by GDAL (through pyogrio), GEOS (through shapely) and
DuckDB from the archive the demo ships.

    pip install pyogrio shapely geopandas duckdb
    python compute_proofs.py
"""
import os
import sys

import duckdb
import geopandas as gpd
import pandas as pd
import pyogrio

HERE = os.path.dirname(os.path.abspath(__file__))
ARCHIVE = os.path.join(HERE, 'data', 'landing', '2026-05-04_authority_delivery.zip').replace(os.sep, '/')


def main():
    sys.stdout.reconfigure(encoding='utf-8')
    db = duckdb.connect()
    for name in ('licences', 'pipelines'):
        path = '/vsizip/' + ARCHIVE + '/delivery/%s.shp' % name
        info = pyogrio.read_info(path)
        frame = gpd.read_file(path, engine='pyogrio')
        print(name, len(frame), info['geometry_type'], info['encoding'], list(frame.columns))
        plain = pd.DataFrame(frame.drop(columns='geometry'))
        plain['kind'] = frame.geometry.geom_type
        plain['area'] = frame.geometry.area
        plain['length'] = frame.geometry.length
        plain['minx'], plain['maxy'] = frame.bounds['minx'], frame.bounds['maxy']
        plain['bytes'] = [len(g.wkb) for g in frame.geometry]
        # The coordinates are the end of the well-known binary whatever it calls the shape.
        plain['last_points'] = [g.wkb[-48:].hex() for g in frame.geometry]
        db.register(name, plain)
    ask = lambda t, q: print('\n== %s\n%s' % (t, db.sql(q).df().to_string(index=False)))
    ask('licences', '''SELECT COUNT(*) n, COUNT(DISTINCT LICENCE) licences, MIN(AWARDED) first, MAX(AWARDED) last,
        SUM(SHARE_PCT) share, SUM(OPERATED) operated, COUNT(DISTINCT HOLDER) holders FROM licences''')
    ask('withdrawn', "SELECT COUNT(*) FILTER (WHERE LICENCE IN ('L-107', 'L-119')) n FROM licences")
    ask('holders', '''SELECT HOLDER, COUNT(*) n, ROUND(SUM(SHARE_PCT), 2) share, ROUND(SUM(area) / 1e6, 3) km2 FROM licences
        GROUP BY HOLDER ORDER BY HOLDER''')
    ask('kinds', 'SELECT kind, COUNT(*) n, ROUND(SUM(area) / 1e6, 3) km2 FROM licences GROUP BY kind ORDER BY kind')
    ask('one', "SELECT * FROM licences WHERE LICENCE IN ('L-105', 'L-102') ORDER BY LICENCE")
    ask('bytes', "SELECT LICENCE, bytes, AWARDED FROM licences WHERE LICENCE IN ('L-100', 'L-123') ORDER BY 1")
    ask('pipeline bytes', "SELECT NAME, bytes, last_points FROM pipelines WHERE NAME = 'Труба 5'")
    ask('pipelines', '''SELECT COUNT(*) n, MIN(NAME) first, MAX(NAME) last, SUM(DIAM_MM) d, MAX(PRESS_BAR) p,
        ROUND(SUM(length) / 1000, 4) km FROM pipelines''')
    ask('pipeline', "SELECT NAME, DIAM_MM, PRESS_BAR FROM pipelines WHERE NAME = 'Труба 5'")
    ask('wide', 'SELECT DIAM_MM, COUNT(*) n, SUM(PRESS_BAR) p FROM pipelines GROUP BY 1 ORDER BY 1')


if __name__ == '__main__':
    main()

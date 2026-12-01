"""Write what an RMS project exports, with Equinor's own libraries: roffio for the parameters, xtgeo for the
wells and the surfaces.

    pip install roffio xtgeo numpy pandas
    python generate_data.py

The project is invented.
"""
import os
import warnings

import numpy as np
import pandas as pd
import roffio
import xtgeo

warnings.filterwarnings('ignore')
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
NX, NY, NZ = 20, 15, 10


def parameters():
    """Four parameters of one grid in a file. Undefined is -999, as RMS writes it."""
    i, j, k = np.meshgrid(np.arange(NX), np.arange(NY), np.arange(NZ), indexing='ij')
    facies = ((i // 3 + j // 4 + k) % 4).astype('i4')
    poro = np.round(0.28 - 0.06 * facies + 0.002 * (k % 5) + 0.0005 * i, 4).astype('f4')
    permx = np.round(10.0 ** (5.0 * poro + 1.2), 3).astype('f4')
    zone = (1 + k // 4).astype('i4')
    hole = (i >= 16) & (j <= 2)
    poro[hole], permx[hole], facies[hole] = -999.0, -999.0, -999
    tags = [('filedata', {'filetype': 'parameter'}), ('dimensions', {'nX': NX, 'nY': NY, 'nZ': NZ}),
            ('parameter', {'name': 'PORO', 'data': poro.ravel()}), ('parameter', {'name': 'PERMX', 'data': permx.ravel()}),
            ('parameter', {'name': 'FACIES', 'codeNames': ['Channel', 'Levee', 'Shale', 'Coal'],
                           'codeValues': np.array([0, 1, 2, 3], 'i4'), 'data': facies.ravel()}),
            ('parameter', {'name': 'ZONE', 'codeNames': ['Upper', 'Middle', 'Lower'], 'codeValues': np.array([1, 2, 3], 'i4'),
                           'data': zone.ravel()})]
    os.makedirs(os.path.join(OUT, 'parameters'), exist_ok=True)
    roffio.write(os.path.join(OUT, 'parameters', '2026-06-01_project.roff'), tags)


def wells():
    os.makedirs(os.path.join(OUT, 'wells'), exist_ok=True)
    for n, (name, x, y, rkb) in enumerate([('NO 34/8-T-1 H', 480210.5, 6790120.25, 31.0), ('NO 34/8-T-2', 480875.0, 6790440.5, 31.0),
                                           ('NO 34/8-T-3 A', 481320.75, 6789655.0, 28.5)]):
        rows = 60 + 20 * n
        at = np.arange(rows)
        zone = 1 + np.minimum(at * 3 // rows, 2).astype(float)
        facies = ((at // 5 + n) % 4).astype(float)
        poro = np.round(0.27 - 0.05 * facies + 0.0004 * at, 4)
        perm = np.round(10.0 ** (5.0 * poro + 1.1), 3)
        poro[at % 17 == 3] = np.nan
        zone[:2] = np.nan
        frame = pd.DataFrame({'X_UTME': x + 1.5 * at, 'Y_UTMN': y + 0.75 * at, 'Z_TVDSS': 2310.0 + 12 * n + 0.5 * at,
                              'Zone': zone, 'Facies': facies, 'PHIT': poro, 'KLOGH': perm, 'MDepth': 2450.0 + 0.7 * at})
        well = xtgeo.Well(rkb=rkb, xpos=x, ypos=y, wname=name, df=frame,
                          wlogtypes={'Zone': 'DISC', 'Facies': 'DISC', 'PHIT': 'CONT', 'KLOGH': 'CONT', 'MDepth': 'CONT'},
                          wlogrecords={'Zone': {1: 'Upper', 2: 'Middle', 3: 'Lower'},
                                       'Facies': {0: 'Channel', 1: 'Levee', 2: 'Shale', 3: 'Coal'}})
        well.to_file(os.path.join(OUT, 'wells', 'T-%d.rmswell' % (n + 1)), precision=4)


def surfaces():
    for folder in ('renamed', 'foreign'):
        os.makedirs(os.path.join(OUT, folder), exist_ok=True)
    c, r = np.meshgrid(np.arange(30), np.arange(24), indexing='ij')
    depth = np.round(2300.0 + 1.25 * c + 0.5 * r + 15.0 * np.sin(c / 6.0) * np.cos(r / 5.0), 3)
    make = lambda values: xtgeo.RegularSurface(ncol=30, nrow=24, xinc=50.0, yinc=50.0, xori=480000.0, yori=6789500.0,
                                               rotation=20.0, values=values)
    # Outside a polygon there is no surface.
    top = np.ma.masked_array(depth, mask=(c + r < 6))
    path = os.path.join(OUT, 'renamed', 'top_reservoir.map')
    make(top).to_file(path, fformat='irap_binary')
    # A package that writes 99999 where there is no surface, which the format does not say is undefined.
    base = depth + 40.0 + 0.5 * c
    base[(c >= 25) & (r >= 18)] = 99999.0
    make(base).to_file(os.path.join(OUT, 'foreign', 'base_reservoir.irap'), fformat='irap_ascii')


def main():
    parameters()
    wells()
    surfaces()
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

"""Write a licence round's data exchange with independent libraries: lasio for the logs, dliswriter for the
DLIS, segyio and seismic-zfp for the cube, pyshp for the outlines. The GRDECL is text, written here.

    pip install lasio dliswriter segyio seismic-zfp pyshp numpy
    python generate_data.py

The licences and their wells are invented.
"""
import logging
import os
import tempfile
import warnings

import lasio
import numpy as np
import segyio
import shapefile
from dliswriter import DLISFile
from seismic_zfp.conversion import SegyConverter

warnings.filterwarnings('ignore')
logging.disable(logging.CRITICAL)
HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')


def folder(*parts):
    path = os.path.join(OUT, *parts)
    os.makedirs(path, exist_ok=True)
    return path


def logs():
    for n, (well, field, sub) in enumerate([('NH-21', 'ISBRE', ''), ('NH-22', 'ISBRE', ''), ('NH-30', 'TORSK', 'late')]):
        rows = 80 + 20 * n
        depth = 1500.0 + 0.5 * np.arange(rows)
        las = lasio.LASFile()
        las.well['WELL'].value, las.well['FLD'].value, las.well['COMP'].value = well, field, 'NORDHAVET'
        for key, unit, value in [('BHT', 'DEGC', 61.5 + 4 * n), ('RMF', 'OHMM', 0.125 + 0.25 * n), ('MUD', '', ['KCL', 'OBM', 'KCL'][n])]:
            las.params[key] = lasio.HeaderItem(key, unit=unit, value=value)
        las.append_curve('DEPT', depth, unit='M')
        gr = np.round(60 + 25 * np.sin(depth / 9.0) + n, 3)
        gr[5 * n:5 * n + 4] = np.nan
        las.append_curve('GR', gr, unit='GAPI')
        las.append_curve('RHOB', np.round(2.45 - 0.0008 * (gr - 60) + 0.01 * n, 4), unit='G/C3')
        las.write(os.path.join(folder('logs', sub), well + '.las'), version=2.0, fmt='%.4f')


def passes():
    """Two passes over one interval, which the recorder called by one name."""
    out = DLISFile()
    job = out.add_logical_file(fh_id='NH-21 RUN 2') if hasattr(out, 'add_logical_file') else out
    job.add_origin('JOB', file_set_number=12, company='NORDHAVET', well_name='NH-21')
    for n, rows in enumerate([60, 40]):
        depth = 1500.0 + 0.5 * np.arange(rows)
        gr = (61.0 + 2 * n + 20 * np.sin(depth / 9.0)).astype('f4')
        job.add_frame('PASS', channels=[job.add_channel('TDEP', data=depth, units='m'), job.add_channel('GR', data=gr, units='gAPI')],
                      index_type='BOREHOLE-DEPTH')
    out.write(os.path.join(folder('passes'), 'NH-21_run2.dlis'))


def cube():
    inlines, crosslines, samples = 16, 12, 64
    spec = segyio.spec()
    spec.sorting, spec.format, spec.iline, spec.xline = 2, 5, 189, 193
    spec.samples, spec.ilines, spec.xlines = np.arange(samples) * 4.0, 300 + np.arange(inlines), 700 + 2 * np.arange(crosslines)
    with tempfile.TemporaryDirectory() as at:
        path = os.path.join(at, 'cube.sgy')
        with segyio.create(path, spec) as f:
            n = 0
            for i, il in enumerate(spec.ilines):
                for x, xl in enumerate(spec.xlines):
                    f.header[n] = {segyio.su.iline: int(il), segyio.su.xline: int(xl), segyio.su.cdpx: 4801000 + 250 * i,
                                   segyio.su.cdpy: 67890000 + 250 * x, segyio.su.scalco: -10, segyio.su.cdp: 1 + n,
                                   segyio.su.tracl: 1 + n, segyio.su.ns: samples, segyio.su.dt: 4000}
                    k = np.arange(samples)
                    f.trace[n] = (30 * np.sin((k - 0.5 * i - 0.25 * x) / 4.0)).astype('f4')
                    n += 1
            f.bin.update(tsort=segyio.TraceSortingFormat.INLINE_SORTING, hdt=4000, hns=samples)
        with SegyConverter(path) as c:
            c.run(os.path.join(folder('cube'), 'isbre_near.sgz'), bits_per_voxel=16, blockshape=(4, 4, 128))


def outlines():
    w = shapefile.Writer(os.path.join(folder('outlines'), 'licences'), shapeType=shapefile.POLYGON)
    w.field('LICENCE', 'C', 12)
    w.field('HOLDER', 'C', 24)
    w.field('AREA_KM2', 'N', 10, 2)
    for n, (name, holder) in enumerate([('PL 1201', 'NORDHAVET'), ('PL 1202', 'FJORD ENERGI'), ('PL 1203', 'NORDHAVET')]):
        x, y, side = 480000.0 + 12000 * n, 6789000.0, 4000.0 + 1000 * n
        w.poly([[(x, y), (x, y + side), (x + side, y + side), (x + side, y), (x, y)]])
        w.record(name, holder, side * side / 1e6)
    w.close()


def properties():
    """Properties with no SPECGRID, and edits after them, which is how a converter hands them over."""
    n = 8 * 6 * 5
    poro = 0.18 + 0.001 * (np.arange(n) % 60)
    ntg = 0.5 + 0.0125 * (np.arange(n) % 32)
    lines = ['-- PROPERTIES ONLY, THE GRID IS IN ANOTHER FILE']
    for name, values in [('PORO', poro), ('NTG', ntg)]:
        lines.append(name)
        for at in range(0, n, 8):
            lines.append('  ' + ' '.join('%.4f' % v for v in values[at:at + 8]))
        lines.append('/')
    lines += ['MULTIPLY', "  'PORO' 1.1 /", '/', '']
    with open(os.path.join(folder('properties'), 'isbre_props.grdecl'), 'w', newline='\n') as f:
        f.write('\n'.join(lines))


def main():
    logs()
    passes()
    cube()
    outlines()
    properties()
    for at, _, names in sorted(os.walk(OUT)):
        for n in sorted(names):
            print(n, os.path.getsize(os.path.join(at, n)))


main()

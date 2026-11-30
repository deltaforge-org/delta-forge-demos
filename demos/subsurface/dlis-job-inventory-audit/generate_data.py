"""Write two wireline jobs as DLIS with dliswriter, an independent RP66 V1 writer.

    pip install dliswriter
    python generate_data.py

The wells are invented. One job is delivered whole, the other is the copy of a transfer that
stopped: the same writer's file, cut at a byte.
"""
import functools
import os
from datetime import datetime

import numpy as np
from dliswriter import DLISFile, enums

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')


def curves(rows, first, step, seed):
    i = np.arange(rows)
    depth = first + i * step
    gr = 60 + 35 * np.sin((i + seed) / 13.0)
    rhob = 2.35 + 0.15 * np.cos((i + 2 * seed) / 17.0)
    nphi = 0.21 + 0.06 * np.sin((i + 3 * seed) / 19.0)
    cali = 8.5 + ((i * 7 + seed) % 11) * 0.02
    return depth, gr, rhob, nphi, cali


def waveform(rows, seed):
    """Sixteen samples of a sonic waveform at each depth."""
    i = np.arange(rows)[:, None]
    k = np.arange(16)[None, :]
    return np.round(1000 * np.exp(-k / 6.0) * np.sin((k + (i + seed) % 5) * 0.9)).astype(np.int16)


def logical(file, number, name, well, run, rows, first, seed, remark):
    part = file.add_logical_file(fh_id=name, fh_identifier=str(number), fh_sequence_number=number)
    # dliswriter keeps the sets of a name together across logical files, so each has its own.
    add = lambda what: functools.partial(getattr(part, 'add_' + what), set_name=name)
    add('origin')('DEFINING', file_set_number=41, file_set_name=well, file_number=number, file_type='FINAL',
                  well_name=well, field_name='KVITEBJORN VEST', company='NORDHAVET PETROLEUM', run_number=run,
                  order_number='NW-2291', producer_name='DELTAFORGE DEMO',
                  creation_time=datetime(2026, 4, 2 + run, 6, 30, 0))
    add('equipment')('HILT-B', trademark_name='HILT', eq_type='Tool', serial_number='HB-774%d' % run, status=1)
    density = add('parameter')('MUD-DENSITY', long_name='Density of the drilling fluid', values=[1.22 + 0.02 * run])
    bit = add('parameter')('BIT-SIZE', long_name='Bit size', values=[8.5])
    depth, gr, rhob, nphi, cali = curves(rows, first, 0.1524, seed)
    chan = lambda n, data, **k: add('channel')(n, data=data, **k)
    chans = [chan('TDEP', np.round(depth, 4), units='m'), chan('GR', np.round(gr, 3), units='gAPI'),
             chan('RHOB', np.round(rhob, 4), units='g/cm3'), chan('NPHI', np.round(nphi, 4)),
             chan('CALI', np.round(cali, 2), units='in')]
    add('tool')('TRIPLE', description='Triple combo string', status=1, parameters=[density, bit], channels=chans[1:])
    add('frame')('CURVES', channels=chans, index_type=enums.FrameIndexType.BOREHOLE_DEPTH)
    fine = rows * 3
    wave = [chan('WDEP', np.round(first + np.arange(fine) * 0.0508, 4), units='m'),
            chan('WF1', waveform(fine, seed), units='mV')]
    add('frame')('WAVEFORM', channels=wave, index_type=enums.FrameIndexType.BOREHOLE_DEPTH)
    add('zone')('RESERVOIR', domain='BOREHOLE-DEPTH', maximum=first + 30.0, minimum=first + 10.0)
    add('comment')('REMARK', text=[remark])


def write(name, well, passes):
    file = DLISFile(set_identifier=well)
    for number, args in enumerate(passes, 1):
        logical(file, number, args[0], well, *args[1:])
    path = os.path.join(OUT, name)
    file.write(path, output_chunk_size=2 ** 20)
    print(name, os.path.getsize(path))
    return path


def main():
    os.makedirs(OUT, exist_ok=True)
    write('2026-04-05_34_11-A-7.dlis', '34/11-A-7', [
        ('MAIN PASS', 1, 400, 2810.0, 3, 'Main pass, logged up'),
        ('REPEAT PASS', 2, 150, 2831.9456, 147, 'Repeat pass over the reservoir'),
        ('CASED HOLE', 3, 90, 2790.0, 8, 'After the 7 inch liner')])
    path = write('2026-04-09_34_11-A-9.dlis', '34/11-A-9', [
        ('MAIN PASS', 1, 320, 2950.0, 5, 'Main pass, logged up')])
    # The transfer stopped at two thirds of it.
    body = open(path, 'rb').read()
    cut = len(body) * 2 // 3
    open(path, 'wb').write(body[:cut])
    print('cut to', cut)


main()

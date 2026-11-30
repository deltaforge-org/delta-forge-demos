"""Write a faulted corner-point grid as GRDECL with xtgeo, an independent library (Equinor).

    pip install xtgeo
    python generate_data.py

The model is invented: 12 x 8 x 3 cells of 100 x 100 m, dipping to the east, with a fault after the
sixth column that drops what is east of it by 14 m.
"""
import os

import numpy as np
import xtgeo

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'model')
NI, NJ, NK, THROW, FAULT = 12, 8, 3, 14.0, 6
THICK = [0.0, 8.0, 14.0, 20.0]


def top(i, j):
    return 1850.0 + 3.0 * i + 1.0 * j


def main():
    os.makedirs(OUT, exist_ok=True)
    coord = np.zeros((NI + 1, NJ + 1, 6))
    zcorn = np.zeros((NI + 1, NJ + 1, NK + 1, 4), dtype=np.float32)
    for i in range(NI + 1):
        for j in range(NJ + 1):
            x, y = 455000.0 + 100.0 * i, 6602000.0 + 100.0 * j
            coord[i, j] = [x, y, 1800.0, x, y, 2000.0]
            for k in range(NK + 1):
                for n, ci in enumerate([i - 1, i, i - 1, i]):
                    # The four cells that meet at a node, of which those past the fault are lower.
                    zcorn[i, j, k, n] = top(i, j) + THICK[k] + (THROW if ci >= FAULT else 0.0)
    active = np.ones((NI, NJ, NK), np.int32)
    active[0, :, 2] = 0
    grid = xtgeo.Grid(coord, zcorn, active)
    grid.to_file(os.path.join(OUT, 'fault_block.grdecl'), fformat='grdecl')
    i, j, k = np.meshgrid(np.arange(NI), np.arange(NJ), np.arange(NK), indexing='ij')
    perm = np.round(np.array([850.0, 4.0, 320.0])[k] * (1 + 0.01 * ((i * 3 + j) % 7)), 3)
    poro = np.round(np.array([0.26, 0.09, 0.21])[k] - 0.002 * (j % 4), 4)
    with open(os.path.join(OUT, 'fault_block.grdecl'), 'a', encoding='ascii', newline='\n') as f:
        for name, values in [('PORO', poro), ('PERMX', perm)]:
            # I fastest, then J, then K.
            flat = ['%g' % v for v in values.ravel(order='F')]
            f.write('%s\n' % name)
            f.write('\n'.join('  ' + ' '.join(flat[n:n + 12]) for n in range(0, len(flat), 12)) + '\n/\n\n')
    path = os.path.join(OUT, 'fault_block.grdecl')
    body = open(path, 'rb').read().replace(b'\r\n', b'\n')
    open(path, 'wb').write(body)
    print(os.path.basename(path), len(body), [l for l in body.decode().split('\n') if l.strip().isalpha()][:12])


main()

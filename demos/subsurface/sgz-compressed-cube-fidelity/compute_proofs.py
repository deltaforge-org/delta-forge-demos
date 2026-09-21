"""Recompute every asserted value from the generated files.

The SEG-Y original is read from its bytes: a 3200-byte text header, a
400-byte binary header, then traces of 240 header bytes and big-endian IEEE
floats. The SGZ copies are read from their header block and decoded block by
block with `zfpy`, the Python binding of LLNL's reference ZFP library, which
is independent of both the engine's `zfp.rs` and the encoder in
`generate_data.py`:

    offset of block (bi, bx, bz) = data_start + 4096 * (bz + nbz * (bx + nbx * bi))

each block a fixed-rate ZFP stream of `blockshape` float32 samples.

Needs numpy and zfpy (pip install zfpy). Run from this directory:

    python compute_proofs.py
"""
import math
import os
import struct
import sys

import numpy as np
import zfpy

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
SEGY = os.path.join(LANDING, 'segy', 'hild_west_nearstack.segy')
SGZ_FILES = ['hild_west_nearstack_16bit.sgz', 'hild_west_nearstack_8bit.sgz',
             'hild_west_nearstack_8bit_cube.sgz', 'hild_west_nearstack_4bit.sgz']


def read_segy(path):
    data = open(path, 'rb').read()
    dt = struct.unpack_from('>h', data, 3216)[0]
    ns = struct.unpack_from('>H', data, 3220)[0]
    fmt = struct.unpack_from('>h', data, 3224)[0]
    assert fmt == 5
    traces = {}
    at = 3600
    headers = {}
    while at < len(data):
        h = data[at:at + 240]
        il = struct.unpack_from('>i', h, 188)[0]
        xl = struct.unpack_from('>i', h, 192)[0]
        scalar = struct.unpack_from('>h', h, 70)[0]
        cx = struct.unpack_from('>i', h, 180)[0]
        cy = struct.unpack_from('>i', h, 184)[0]
        traces[(il, xl)] = np.frombuffer(data, dtype='>f4', count=ns, offset=at + 240).astype(np.float64)
        headers[(il, xl)] = (cx / -scalar if scalar < 0 else cx, cy / -scalar if scalar < 0 else cy, cx, cy, scalar)
        at += 240 + 4 * ns
    return dt, ns, traces, headers


def read_sgz(path):
    data = open(path, 'rb').read()

    def i32(at):
        return struct.unpack_from('<i', data, at)[0]
    header_blocks = i32(0)
    nz, nxl, nil = i32(4), i32(8), i32(12)
    z0, xl0, il0, dz, dxl, dil = i32(16), i32(20), i32(24), i32(28), i32(32), i32(36)
    rate = i32(40)
    shape = (i32(44), i32(48), i32(52))
    blocks = i32(56)
    padded = [-(-d // s) * s for d, s in zip((nil, nxl, nz), shape)]
    nb = [p // s for p, s in zip(padded, shape)]
    cube = np.zeros(padded, dtype=np.float32)
    start = header_blocks * 4096
    ztype = zfpy.dtype_to_ztype(np.dtype('float32'))
    for bi in range(nb[0]):
        for bx in range(nb[1]):
            for bz in range(nb[2]):
                offset = start + 4096 * (bz + nb[2] * (bx + nb[1] * bi))
                block = zfpy._decompress(data[offset:offset + 4096], ztype, list(shape), rate=rate)
                cube[bi * shape[0]:(bi + 1) * shape[0], bx * shape[1]:(bx + 1) * shape[1],
                     bz * shape[2]:(bz + 1) * shape[2]] = block
    cube = cube[:nil, :nxl, :nz].astype(np.float64)
    template = {}
    for slot in range(89):
        entry = 980 + slot * 12
        template[i32(entry)] = (i32(entry + 4), i32(entry + 8))
    return dict(nz=nz, nxl=nxl, nil=nil, z0=z0, dz=dz, il0=il0, xl0=xl0, rate=rate, shape=shape,
                blocks=blocks, cube=cube, template=template, size=len(data))


def show(label, value):
    print('  %-60s %s' % (label, value))


def main():
    dt, ns, traces, headers = read_segy(SEGY)
    keys = sorted(traces)
    original = np.array([traces[k] for k in keys]).reshape(32, 16, ns)
    print('SEG-Y')
    show('traces / samples / dt', (len(traces), ns, dt))
    show('inline, crossline range', (keys[0], keys[-1]))
    show('cdp (1000,2000) scaled / raw', headers[(1000, 2000)])
    show('cdp (1031,2015) scaled', headers[(1031, 2015)][:2])
    show('original rms', repr(math.sqrt(float(np.mean(original ** 2)))))
    show('original min / max', (repr(float(original.min())), repr(float(original.max()))))
    idx = np.unravel_index(np.argmin(original), original.shape)
    show('strongest trough at (il, xl, sample)', (1000 + idx[0], 2000 + idx[1], idx[2], repr(float(original[idx]))))

    decoded = {}
    for name in SGZ_FILES:
        s = read_sgz(os.path.join(LANDING, 'sgz', name))
        decoded[name] = s['cube']
        err = s['cube'] - original
        print(name)
        show('rate / blockshape / data blocks / file bytes', (s['rate'], s['shape'], s['blocks'], s['size']))
        show('geometry', (s['nil'], s['nxl'], s['nz'], s['il0'], s['xl0'], s['z0'], s['dz']))
        show('template 71/115/117/181', (s['template'][71], s['template'][115], s['template'][117], s['template'][181]))
        show('rms error', repr(math.sqrt(float(np.mean(err ** 2)))))
        show('max abs error', repr(float(np.abs(err).max())))
        show('exact samples', int(np.sum(err == 0)))
        show('samples within 0.001 / 0.01', (int(np.sum(np.abs(err) <= 0.001)), int(np.sum(np.abs(err) <= 0.01))))
        show('value at strongest trough', repr(float(s['cube'][idx])))
        show('decoded min', repr(float(s['cube'].min())))
        per_trace_err = np.sqrt(np.mean(err ** 2, axis=2))
        show('worst trace rms error / at', (repr(float(per_trace_err.max())),
                                            tuple(int(v) for v in np.unravel_index(np.argmax(per_trace_err), per_trace_err.shape))))
        show('mean trace rms error', repr(float(per_trace_err.mean())))
    a, b = decoded['hild_west_nearstack_8bit.sgz'], decoded['hild_west_nearstack_8bit_cube.sgz']
    show('8bit default vs cube: differing samples', int(np.sum(a != b)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Recompute every asserted value by decoding the generated ZGY files.

A SECOND reader: it parses the bytes on disk (file header, one-byte offset
header, info header, string list, histogram, alpha table, lookup table,
bricks) rather than calling into `generate_data.py`, and decodes each sample
the way OpenZGY does: a lookup entry of 0 is a never-written brick, a high
byte of 0x80 a constant brick with its value in the low bits, anything else a
file offset; K fastest inside a brick; integral storage scaled linearly from
the storage type's range to the coding range; every decoded value rounded to
float32, which is the width the amplitude column has.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import math
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
INT16_FILE = '2026-09-01_hild_west_fullstack_int16.zgy'
FLOAT_FILE = '2026-09-01_hild_west_fullstack_float32.zgy'


def f32(value):
    return struct.unpack('<f', struct.pack('<f', value))[0]


class Zgy:
    def __init__(self, path):
        data = open(path, 'rb').read()
        assert data[:4] == b'VBS\x00'
        self.version = struct.unpack_from('<I', data, 4)[0]
        info = 9
        self.brick = struct.unpack_from('<3i', data, info + 0)
        self.datatype = data[info + 12]
        self.coding = struct.unpack_from('<2f', data, info + 13)
        self.orig = struct.unpack_from('<3f', data, info + 70)
        self.inc = struct.unpack_from('<3f', data, info + 82)
        self.size = struct.unpack_from('<3i', data, info + 94)
        self.gpil = struct.unpack_from('<4f', data, info + 219)
        self.gpxl = struct.unpack_from('<4f', data, info + 235)
        self.gpx = struct.unpack_from('<4d', data, info + 251)
        self.gpy = struct.unpack_from('<4d', data, info + 283)
        slbuf = struct.unpack_from('<I', data, info + 333)[0]
        strings = data[info + 337:info + 337 + slbuf].split(b'\x00')
        self.vertical_unit = strings[4].decode() if len(strings) > 4 else None

        lodsizes, lod = [], 0
        while True:
            dims = tuple(-(-self.size[d] // (self.brick[d] << lod)) for d in range(3))
            lodsizes.append(dims)
            if dims == (1, 1, 1):
                break
            lod += 1
        self.nlods = len(lodsizes)
        offsets, running = [0] * (self.nlods + 1), 0
        for level in range(self.nlods - 1, -1, -1):
            offsets[level] = running
            running += lodsizes[level][0] * lodsizes[level][1] * lodsizes[level][2]
        offsets[self.nlods] = running
        self.lodsizes, self.offsets = lodsizes, offsets
        alpha = sum(-(-self.size[0] // (self.brick[0] << l)) * -(-self.size[1] // (self.brick[1] << l))
                    for l in range(self.nlods))
        at = info + 337 + slbuf + 8 + 4 + 4 + 256 * 8 + alpha * 8
        self.lookup = struct.unpack_from('<%dQ' % running, data, at)
        self.data = data
        if self.datatype == 2:
            self.code, self.width, imin, imax = 'h', 2, -32768.0, 32767.0
            slope = (self.coding[1] - self.coding[0]) / (imax - imin)
            self.scale = (slope, self.coding[0] - slope * imin)
        else:
            self.code, self.width = 'f', 4
            self.scale = (1.0, 0.0)

    def decode_storage(self, storage):
        if self.datatype == 6:
            return storage
        return f32(self.scale[0] * storage + self.scale[1])

    def level(self, lod):
        """{(i, j, k): amplitude} at one level of detail."""
        size = tuple(-(-self.size[d] // (1 << lod)) for d in range(3))
        nx, ny, nz = self.lodsizes[lod]
        bx, by, bz = self.brick
        out = {}
        for bk in range(nz):
            for bj in range(ny):
                for bi in range(nx):
                    entry = self.lookup[self.offsets[lod] + bi + nx * bj + nx * ny * bk]
                    status = entry >> 56
                    if entry == 0:
                        constant = self.decode_storage(0.0)
                    elif status == 0x80:
                        low = entry & 0x00FFFFFFFFFFFFFF
                        if self.datatype == 6:
                            constant = struct.unpack('<f', struct.pack('<I', low & 0xFFFFFFFF))[0]
                        else:
                            constant = self.decode_storage(struct.unpack('<h', struct.pack('<H', low & 0xFFFF))[0])
                    else:
                        constant = None
                    for i in range(bx):
                        for j in range(by):
                            for k in range(bz):
                                gi, gj, gk = bi * bx + i, bj * by + j, bk * bz + k
                                if gi >= size[0] or gj >= size[1] or gk >= size[2]:
                                    continue
                                if constant is not None:
                                    out[(gi, gj, gk)] = constant
                                else:
                                    at = entry + ((i * by + j) * bz + k) * self.width
                                    raw = struct.unpack_from('<' + self.code, self.data, at)[0]
                                    out[(gi, gj, gk)] = self.decode_storage(raw)
        return out, size

    def world(self, inline, crossline):
        (u0, u1, u2), (v0, v1, v2) = self.gpil[:3], self.gpxl[:3]
        det = (u1 - u0) * (v2 - v0) - (u2 - u0) * (v1 - v0)

        def solve(w):
            a = ((w[1] - w[0]) * (v2 - v0) - (w[2] - w[0]) * (v1 - v0)) / det
            b = ((u1 - u0) * (w[2] - w[0]) - (u2 - u0) * (w[1] - w[0])) / det
            return a, b, w[0] - a * u0 - b * v0
        ax, bx_, cx = solve(self.gpx)
        ay, by_, cy = solve(self.gpy)
        return ax * inline + bx_ * crossline + cx, ay * inline + by_ * crossline + cy


def show(label, value):
    print('  %-62s %s' % (label, value))


def main():
    q = Zgy(os.path.join(LANDING, INT16_FILE))
    f = Zgy(os.path.join(LANDING, FLOAT_FILE))

    print('Q2  geometry')
    for name, z in ((INT16_FILE, q), (FLOAT_FILE, f)):
        show(name, dict(version=z.version, size=z.size, brick=z.brick, datatype=z.datatype,
                        coding=z.coding, nlods=z.nlods, lodsizes=z.lodsizes, offsets=z.offsets,
                        unit=z.vertical_unit))
    show('inline range', (q.orig[0], q.orig[0] + (q.size[0] - 1) * q.inc[0]))
    show('crossline range', (q.orig[1], q.orig[1] + (q.size[1] - 1) * q.inc[1]))
    show('z range', (q.orig[2], q.orig[2] + (q.size[2] - 1) * q.inc[2]))
    for il, xl in ((1000, 2000), (1039, 2000), (1000, 2029), (1039, 2029)):
        x, y = q.world(il, xl)
        show('corner %d/%d x,y (2dp)' % (il, xl), (round(x, 2), round(y, 2), repr(x), repr(y)))

    print('Q3  samples')
    cq, _ = q.level(0)
    cf, _ = f.level(0)
    show('samples', (len(cq), len(cf)))
    storage_zero = q.decode_storage(0.0)
    show('int16 storage zero decodes to', repr(storage_zero))
    show('int16 samples at storage zero', sum(1 for v in cq.values() if v == storage_zero))
    show('float samples exactly 0', sum(1 for v in cf.values() if v == 0.0))
    show('int16 clipped at +8 / -8', (sum(1 for v in cq.values() if v == 8.0), sum(1 for v in cq.values() if v == -8.0)))
    show('float beyond +/-8', sum(1 for v in cf.values() if abs(v) > 8.0))
    show('float min/max', (repr(min(cf.values())), repr(max(cf.values()))))
    show('int16 min/max', (repr(min(cq.values())), repr(max(cq.values()))))
    water = [(i, j, k) for (i, j, k) in cq if i >= 32 and k < 32]
    missing = [(i, j, k) for (i, j, k) in cq if i >= 32 and k >= 64]
    show('water column samples / missing samples', (len(water), len(missing)))
    show('water values int16/float', ({cq[p] for p in water}, {cf[p] for p in water}))
    show('missing values int16/float', ({cq[p] for p in missing}, {cf[p] for p in missing}))

    print('Q4  int16 against float32')
    half_step = 16.0 / 65535.0 / 2
    live = [p for p in cq if not (p[0] >= 32 and (p[2] < 32 or p[2] >= 64))]
    unclipped = [p for p in live if abs(cf[p]) <= 8.0]
    clipped = [p for p in live if abs(cf[p]) > 8.0]
    show('live samples / unclipped / clipped', (len(live), len(unclipped), len(clipped)))
    worst = max(abs(cq[p] - cf[p]) for p in unclipped)
    show('worst unclipped |diff| vs half step', (repr(worst), repr(half_step)))
    show('worst clipped |diff|', repr(max(abs(cq[p] - cf[p]) for p in clipped)))
    show('unclipped within half step (+1e-6)', sum(1 for p in unclipped if abs(cq[p] - cf[p]) <= half_step + 1e-6))

    print('Q5  level of detail 1')
    l1q, s1 = q.level(1)
    l1f, _ = f.level(1)
    show('lod1 size', s1)
    show('lod1 traces / samples', (s1[0] * s1[1], s1[2]))
    show('lod1 inline range', (q.orig[0], q.orig[0] + (s1[0] - 1) * 2 * q.inc[0]))
    show('lod1 z range', (q.orig[2], q.orig[2] + (s1[2] - 1) * 2 * q.inc[2]))
    mismatch = sum(1 for (i, j, k), v in l1f.items() if v != cf[(2 * i, 2 * j, 2 * k)])
    show('float lod1 samples that are not full-res at even index', mismatch)
    mismatch_q = sum(1 for (i, j, k), v in l1q.items() if v != cq[(2 * i, 2 * j, 2 * k)])
    show('int16 lod1 samples that are not full-res at even index', mismatch_q)

    print('Q7+ trace attributes')
    for name, cube in ((INT16_FILE, cq), (FLOAT_FILE, cf)):
        rms = {}
        peak = {}
        for (i, j, k), v in cube.items():
            rms.setdefault((i, j), []).append(v)
        stats = {t: (math.sqrt(sum(v * v for v in vs) / len(vs)), max(abs(v) for v in vs)) for t, vs in rms.items()}
        mean_rms = sum(s[0] for s in stats.values()) / len(stats)
        brightest = max(stats.items(), key=lambda kv: kv[1][0])
        show(name + ' traces', len(stats))
        show(name + ' mean rms', repr(mean_rms))
        show(name + ' brightest trace (i,j) rms', (brightest[0], repr(brightest[1][0])))
        show(name + ' max peak', repr(max(s[1] for s in stats.values())))
        show(name + ' rms at i=24 j=14', repr(stats[(24, 14)][0]))
        show(name + ' rms at i=35 j=10', repr(stats[(35, 10)][0]))
    rq = {}
    rf = {}
    for (i, j, k), v in cq.items():
        rq.setdefault((i, j), []).append(v)
    for (i, j, k), v in cf.items():
        rf.setdefault((i, j), []).append(v)
    diffs = [abs(math.sqrt(sum(x * x for x in rq[t]) / 70) - math.sqrt(sum(x * x for x in rf[t]) / 70)) for t in rq]
    show('max per-trace rms difference', repr(max(diffs)))
    show('traces whose rms differs by > 0.01', sum(1 for d in diffs if d > 0.01))
    return 0


if __name__ == '__main__':
    sys.exit(main())

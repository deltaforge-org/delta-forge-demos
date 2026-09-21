"""Write the SEG-Y original and the four SGZ copies this demo reads.

Scenario: a geophysicist is taking the Hild West near-stack cube offshore on a
laptop. The cube is converted from SEG-Y to SGZ, Equinor's ZFP-compressed
seismic format, which keeps the SEG-Y geometry and trace headers and
compresses the amplitudes at a FIXED rate, so a file at n bits per sample is
exactly n/32 of the float32 original. Before choosing a rate, the team
measures what each one costs against the original:

  segy/  hild_west_nearstack.segy          float32 IEEE, the original
  sgz/   hild_west_nearstack_16bit.sgz     rate 16, blocks 4 x 4 x 128
         hild_west_nearstack_8bit.sgz      rate 8,  blocks 4 x 4 x 256
         hild_west_nearstack_8bit_cube.sgz rate 8,  blocks 16 x 16 x 16
         hild_west_nearstack_4bit.sgz      rate 4,  blocks 4 x 4 x 512

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# What the files are built to exercise

  - Fixed rate is the design: every 4096-byte disk block holds `blockshape`
    samples, chosen so that product * rate / 8 == 4096, and the offset of any
    block is a multiplication. The four copies are 1/2, 1/4, 1/4 and 1/8 the
    size of the float32 amplitudes.
  - The compression is LOSSY, and how lossy is a property of the rate.
  - The two 8-bit copies use different disk-block layouts, the default
    (4, 4, 256) that reads sections cheaply and the cube (16, 16, 16). ZFP
    encodes every 4 x 4 x 4 block on its own at the fixed rate, so the layout
    changes which samples share a disk block and not a single decoded value.
  - Trace headers survive as columns: the template stores the coordinate
    scalar as a constant (-100) and CDP X and Y as integer arrays, in
    centimetres exactly as the SEG-Y trace headers had them.

The survey is 32 inlines by 16 crosslines by 512 samples at 4 ms, on the
Hild West bin grid: inline 1000 and crossline 2000 at easting 455000,
northing 6790000, bins 12.5 m by 25 m, inlines on a bearing of 120 degrees.
The amplitudes are a synthetic near stack: dipping reflectors convolved with a
25 Hz Ricker wavelet, with a bright spot over the crest.

The ZFP encoder below is the one in `delta-forge-data/subsurface/generate.py`,
transcribed from the LLNL reference source and checked there to produce
byte-identical output to `zfpy.compress_numpy` on sixteen shape-and-rate
combinations. `compute_proofs.py` decodes these files with `zfpy` itself.
"""
import math
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')

# ---------------------------------------------------------------------------
# ZFP fixed-rate encoder (see the module docstring for its provenance)
# ---------------------------------------------------------------------------

ZFP_BLOCK = 64
ZFP_EBITS = 8
ZFP_EBIAS = 127
ZFP_INTPREC = 32
ZFP_NBMASK = 0xaaaaaaaa
SGZ_DISK_BLOCK = 4096


def zfp_perm3():
    """Coefficients ordered by i + j + k, then by i^2 + j^2 + k^2.

    This is `perm_3` in src/template/codec3.c. The order is what the bit-plane
    coder walks, so getting it wrong decodes plausible-looking noise.
    """
    order = [
        (0, 0, 0),
        (1, 0, 0), (0, 1, 0), (0, 0, 1),
        (0, 1, 1), (1, 0, 1), (1, 1, 0),
        (2, 0, 0), (0, 2, 0), (0, 0, 2),
        (1, 1, 1),
        (2, 1, 0), (2, 0, 1), (0, 2, 1), (1, 2, 0), (1, 0, 2), (0, 1, 2),
        (3, 0, 0), (0, 3, 0), (0, 0, 3),
        (2, 1, 1), (1, 2, 1), (1, 1, 2),
        (0, 2, 2), (2, 0, 2), (2, 2, 0),
        (3, 1, 0), (3, 0, 1), (0, 3, 1), (1, 3, 0), (1, 0, 3), (0, 1, 3),
        (1, 2, 2), (2, 1, 2), (2, 2, 1),
        (3, 1, 1), (1, 3, 1), (1, 1, 3),
        (3, 2, 0), (3, 0, 2), (0, 3, 2), (2, 3, 0), (2, 0, 3), (0, 2, 3),
        (2, 2, 2),
        (3, 2, 1), (3, 1, 2), (1, 3, 2), (2, 3, 1), (2, 1, 3), (1, 2, 3),
        (0, 3, 3), (3, 0, 3), (3, 3, 0),
        (3, 2, 2), (2, 3, 2), (2, 2, 3),
        (1, 3, 3), (3, 1, 3), (3, 3, 1),
        (2, 3, 3), (3, 2, 3), (3, 3, 2),
        (3, 3, 3),
    ]
    return [i + 4 * (j + 4 * k) for (i, j, k) in order]


ZFP_PERM3 = zfp_perm3()


def zfp_s32(value):
    """Wrap to a signed 32-bit integer, which the lifting transform relies on."""
    value &= 0xffffffff
    return value - (1 << 32) if value >= (1 << 31) else value


class ZfpWriter:
    """Bits least significant first, which is what a little-endian word buffer
    of any width reduces to over a byte array."""

    def __init__(self):
        self.bytes = bytearray()
        self.at = 0

    def _ensure(self, upto):
        need = (upto + 7) // 8
        while len(self.bytes) < need:
            self.bytes.append(0)

    def bit(self, value):
        self._ensure(self.at + 1)
        if value & 1:
            self.bytes[self.at >> 3] |= 1 << (self.at & 7)
        self.at += 1

    def bits(self, value, count):
        for i in range(count):
            self.bit((value >> i) & 1)

    def pad_to(self, position):
        self._ensure(position)
        self.at = position


def zfp_int2uint(value):
    """Two's complement to negabinary: (x + NBMASK) ^ NBMASK."""
    return ((value & 0xffffffff) + ZFP_NBMASK) ^ ZFP_NBMASK


def zfp_fwd_lift(p, offset, stride):
    x, y = p[offset], p[offset + stride]
    z, w = p[offset + 2 * stride], p[offset + 3 * stride]
    x = zfp_s32(x + w); x >>= 1; w = zfp_s32(w - x)
    z = zfp_s32(z + y); z >>= 1; y = zfp_s32(y - z)
    x = zfp_s32(x + z); x >>= 1; z = zfp_s32(z - x)
    w = zfp_s32(w + y); w >>= 1; y = zfp_s32(y - w)
    w = zfp_s32(w + (y >> 1)); y = zfp_s32(y - (w >> 1))
    p[offset], p[offset + stride] = x, y
    p[offset + 2 * stride], p[offset + 3 * stride] = z, w


def zfp_fwd_xform(p):
    for z in range(4):
        for y in range(4):
            zfp_fwd_lift(p, 4 * y + 16 * z, 1)
    for x in range(4):
        for z in range(4):
            zfp_fwd_lift(p, 16 * z + x, 4)
    for y in range(4):
        for x in range(4):
            zfp_fwd_lift(p, x + 4 * y, 16)


def zfp_encode_ints(writer, maxbits, maxprec, data):
    """Embedded bit-plane coding with unary group tests."""
    kmin = ZFP_INTPREC - maxprec if ZFP_INTPREC > maxprec else 0
    bits, n, k = maxbits, 0, ZFP_INTPREC
    size = ZFP_BLOCK
    while bits and k > kmin:
        k -= 1
        x = 0
        for i in range(size):
            x += ((data[i] >> k) & 1) << i
        m = min(n, bits)
        bits -= m
        writer.bits(x, m)
        x >>= m
        # Step 3 of encode_few_ints, following the C control flow exactly:
        # the outer loop's `x >>= 1, n++` runs after the inner loop however
        # it ends, including when it ends because n reached size - 1 or the
        # bit budget ran out. Skipping it there writes one bit too many.
        while n < size and bits:
            bits -= 1
            writer.bit(1 if x else 0)
            if not x:
                break
            while n < size - 1 and bits:
                bits -= 1
                bit = x & 1
                writer.bit(bit)
                if bit:
                    break
                x >>= 1
                n += 1
            x >>= 1
            n += 1


def zfp_encode_block(writer, values, maxbits):
    """One 4 x 4 x 4 float32 block into exactly maxbits bits."""
    start = writer.at
    if not any(v != 0.0 for v in values):
        writer.bit(0)
        writer.pad_to(start + maxbits)
        return
    peak = max(abs(v) for v in values)
    emax = max(math.frexp(peak)[1], 1 - ZFP_EBIAS)
    writer.bits(2 * (emax + ZFP_EBIAS) + 1, 1 + ZFP_EBITS)
    scale = 2.0 ** ((ZFP_INTPREC - 2) - emax)
    block = [zfp_s32(int(scale * v)) for v in values]
    zfp_fwd_xform(block)
    # Fixed rate saturates the reference's precision(), so every bit plane is
    # a candidate: maxprec is ZFP_MAX_PREC rather than anything computed.
    ordered = [zfp_int2uint(block[slot]) for slot in ZFP_PERM3]
    zfp_encode_ints(writer, maxbits - (1 + ZFP_EBITS), 64, ordered)
    writer.pad_to(start + maxbits)


def zfp_encode_volume(cube, shape, maxbits):
    """Encode a nested list indexed [s0][s1][s2].

    ZFP's own x is the FASTEST axis, which is the LAST one here. Mapping them
    the other way round encodes every block correctly and still puts each
    value on the wrong sample.
    """
    blocks = [(d + 3) // 4 for d in shape]
    writer = ZfpWriter()
    index = 0
    for bz in range(blocks[0]):
        for by in range(blocks[1]):
            for bx in range(blocks[2]):
                values = [0.0] * ZFP_BLOCK
                for z in range(4):
                    for y in range(4):
                        for x in range(4):
                            gz, gy, gx = bz * 4 + z, by * 4 + y, bx * 4 + x
                            if gz < shape[0] and gy < shape[1] and gx < shape[2]:
                                values[x + 4 * y + 16 * z] = float(cube[gz][gy][gx])
                writer.pad_to(index * maxbits)
                zfp_encode_block(writer, values, maxbits)
                index += 1
    writer.pad_to(blocks[0] * blocks[1] * blocks[2] * maxbits)
    return bytes(writer.bytes)


# ---------------------------------------------------------------------------
# The survey
# ---------------------------------------------------------------------------

N_IL, N_XL, N_Z = 32, 16, 512
IL_MIN, XL_MIN = 1000, 2000
DT_US = 4000
E0, N0 = 455000.0, 6790000.0
BIN_I, BIN_J = 12.5, 25.0
BEARING_I, BEARING_J = math.radians(120.0), math.radians(30.0)
COORDINATE_SCALAR = -100


def world(il, xl):
    di = (il - IL_MIN) * BIN_I
    dj = (xl - XL_MIN) * BIN_J
    return (E0 + di * math.sin(BEARING_I) + dj * math.sin(BEARING_J),
            N0 + di * math.cos(BEARING_I) + dj * math.cos(BEARING_J))


def ricker(t_s, peak_hz=25.0):
    a = (math.pi * peak_hz * t_s) ** 2
    return (1.0 - 2.0 * a) * math.exp(-a)


def trace(i, x):
    """A near-stack trace: four reflectors dipping gently to the south-east,
    each a Ricker wavelet scaled by its reflection coefficient, and a bright
    spot on the second reflector over the crest."""
    crest = math.exp(-((i - 18) ** 2 + (x - 8) ** 2) / 40.0)
    reflectors = [
        (0.300 + 0.0020 * i + 0.0015 * x, 1.8),
        (0.620 + 0.0025 * i + 0.0010 * x - 0.030 * crest, -2.4 - 3.1 * crest),
        (1.100 + 0.0030 * i + 0.0020 * x, 1.2),
        (1.640 + 0.0015 * i + 0.0025 * x, -0.9),
    ]
    samples = []
    for k in range(N_Z):
        t = k * DT_US / 1e6
        value = sum(rc * ricker(t - t0) for t0, rc in reflectors)
        # A wavelet's tail decays towards 1e-30 and below, which no recorded
        # trace carries. It is flushed to zero, as a processing flow's output
        # precision would: left in, a block whose peak is that small asks
        # ZFP's float quantiser for 2^(30 - emax) beyond float32 range.
        if abs(value) < 1e-6:
            value = 0.0
        samples.append(struct.unpack('>f', struct.pack('>f', value))[0])
    return samples


def survey():
    return [[trace(i, x) for x in range(N_XL)] for i in range(N_IL)]


# ---------------------------------------------------------------------------
# SEG-Y, rev 1, big endian, IEEE float (format code 5)
# ---------------------------------------------------------------------------

def segy(cube):
    text_lines = [
        'C 1 HILD WEST 3D NEAR STACK, PSTM, 0 TO 2044 MS',
        'C 2 INLINE 1000-1031 BYTES 189-192, CROSSLINE 2000-2015 BYTES 193-196',
        'C 3 CDP X BYTES 181-184, CDP Y BYTES 185-188, SCALAR -100 BYTES 71-72',
        'C 4 WGS 84 / UTM ZONE 31N, SAMPLE INTERVAL 4 MS, IEEE FLOAT',
        'C 5 SYNTHETIC NEAR STACK WRITTEN FOR THE DELTAFORGE SGZ DEMO',
    ]
    text = ''.join(line.ljust(80) for line in text_lines).ljust(3200).encode('ascii')
    binary = bytearray(400)
    struct.pack_into('>i', binary, 0, 1)            # job id
    struct.pack_into('>i', binary, 4, 1)            # line number
    struct.pack_into('>h', binary, 16, DT_US)       # sample interval
    struct.pack_into('>H', binary, 20, N_Z)         # samples per trace
    struct.pack_into('>h', binary, 24, 5)           # IEEE float
    struct.pack_into('>h', binary, 26, 1)           # ensemble fold
    struct.pack_into('>h', binary, 28, 4)           # trace sorting: stack
    struct.pack_into('>h', binary, 54, 1)           # measurement system: metres
    struct.pack_into('>h', binary, 300, 0x0100)     # revision 1.0
    struct.pack_into('>h', binary, 302, 1)          # fixed length traces
    struct.pack_into('>h', binary, 304, 0)          # no extended headers
    out = bytearray(text + bytes(binary))
    sequence = 0
    for i in range(N_IL):
        for x in range(N_XL):
            sequence += 1
            il, xl = IL_MIN + i, XL_MIN + x
            e, n = world(il, xl)
            header = bytearray(240)
            struct.pack_into('>i', header, 0, sequence)
            struct.pack_into('>i', header, 4, sequence)
            struct.pack_into('>i', header, 20, sequence)
            struct.pack_into('>h', header, 28, 1)
            struct.pack_into('>h', header, 70, COORDINATE_SCALAR)
            struct.pack_into('>h', header, 114, N_Z)
            struct.pack_into('>h', header, 116, DT_US)
            struct.pack_into('>i', header, 180, int(round(e * 100)))
            struct.pack_into('>i', header, 184, int(round(n * 100)))
            struct.pack_into('>i', header, 188, il)
            struct.pack_into('>i', header, 192, xl)
            out += header
            out += struct.pack('>%df' % N_Z, *cube[i][x])
    return bytes(out)


# ---------------------------------------------------------------------------
# SGZ, as seismic-zfp 0.4.4 writes it
# ---------------------------------------------------------------------------

# The 89 SEG-Y trace header words in the order seismic-zfp's template stores
# them, which is by byte position within the 240-byte trace header.
SGZ_HEADER_WORDS = [
    1, 5, 9, 13, 17, 21, 25, 29, 31, 33, 35, 37, 41, 45, 49, 53, 57, 61, 65,
    69, 71, 73, 77, 81, 85, 89, 91, 93, 95, 97, 99, 101, 103, 105, 107, 109,
    111, 113, 115, 117, 119, 121, 123, 125, 127, 129, 131, 133, 135, 137, 139,
    141, 143, 145, 147, 149, 151, 153, 155, 157, 159, 161, 163, 165, 167, 169,
    171, 173, 175, 177, 179, 181, 185, 189, 193, 197, 201, 203, 205, 209, 211,
    213, 215, 217, 219, 223, 225, 229, 231,
]


def sgz(cube, rate, blockshape):
    maxbits = ZFP_BLOCK * rate
    assert blockshape[0] * blockshape[1] * blockshape[2] * rate == SGZ_DISK_BLOCK * 8
    dims = (N_IL, N_XL, N_Z)
    padded = [-(-dims[d] // blockshape[d]) * blockshape[d] for d in range(3)]
    bdims = [padded[d] // blockshape[d] for d in range(3)]
    tracecount = N_IL * N_XL

    variant = {181: [], 185: [], 189: [], 193: []}
    for i in range(N_IL):
        for x in range(N_XL):
            e, n = world(IL_MIN + i, XL_MIN + x)
            variant[181].append(int(round(e * 100)))
            variant[185].append(int(round(n * 100)))
            variant[189].append(IL_MIN + i)
            variant[193].append(XL_MIN + x)
    invariant = {71: COORDINATE_SCALAR, 115: N_Z, 117: DT_US}

    header_blocks = 2
    head = bytearray(SGZ_DISK_BLOCK * header_blocks)

    def put(at, value):
        struct.pack_into('<i', head, at, int(value))

    put(0, header_blocks)
    put(4, N_Z)
    put(8, N_XL)
    put(12, N_IL)
    put(16, 0)
    put(20, XL_MIN)
    put(24, IL_MIN)
    put(28, DT_US)
    put(32, 1)
    put(36, 1)
    put(40, rate)
    put(44, blockshape[0])
    put(48, blockshape[1])
    put(52, blockshape[2])
    data_blocks = bdims[0] * bdims[1] * bdims[2]
    put(56, data_blocks)
    entry_bytes = tracecount * 4
    put(60, entry_bytes)
    put(64, len(variant))
    put(68, tracecount)
    # Version 0.4.4, encoded as SeismicZfpVersion does:
    # major * 1024 * 2048 + minor * 2048 + patch * 2 + 1.
    put(72, 4 * 2048 + 4 * 2 + 1)
    # The value the library fixture writes at 76, in a file seismic-zfp
    # reads back; the reader here does not use the field.
    put(76, 20)
    for slot, code in enumerate(SGZ_HEADER_WORDS):
        entry = 980 + slot * 12
        put(entry, code)
        if code in variant:
            put(entry + 8, code)
        else:
            put(entry + 4, invariant.get(code, 0))

    blob = bytearray(head)
    # Blocks in C order over the block grid, each a self-contained ZFP stream
    # of blockshape. Padding samples are zero, as the reference writer stores.
    for bi in range(bdims[0]):
        for bx in range(bdims[1]):
            for bz in range(bdims[2]):
                block = [[[cube[gi][gx][gz]
                           if (gi < N_IL and gx < N_XL and gz < N_Z) else 0.0
                           for gz in range(bz * blockshape[2], (bz + 1) * blockshape[2])]
                          for gx in range(bx * blockshape[1], (bx + 1) * blockshape[1])]
                         for gi in range(bi * blockshape[0], (bi + 1) * blockshape[0])]
                blob += zfp_encode_volume(block, tuple(blockshape), maxbits)
    assert len(blob) == (header_blocks + data_blocks) * SGZ_DISK_BLOCK

    # Header arrays, in template order, each padded up to 512 bytes.
    stride = 512 + 512 * ((entry_bytes - 1) // 512)
    for code in SGZ_HEADER_WORDS:
        if code in variant:
            packed = b''.join(struct.pack('<i', v) for v in variant[code])
            blob += packed + bytes(stride - len(packed))
    return bytes(blob)


FILES = [
    ('hild_west_nearstack_16bit.sgz', 16, (4, 4, 128)),
    ('hild_west_nearstack_8bit.sgz', 8, (4, 4, 256)),
    ('hild_west_nearstack_8bit_cube.sgz', 8, (16, 16, 16)),
    ('hild_west_nearstack_4bit.sgz', 4, (4, 4, 512)),
]


def main():
    cube = survey()
    os.makedirs(os.path.join(LANDING, 'segy'), exist_ok=True)
    os.makedirs(os.path.join(LANDING, 'sgz'), exist_ok=True)
    print('SEG-Y and SGZ for sgz-compressed-cube-fidelity')
    payload = segy(cube)
    with open(os.path.join(LANDING, 'segy', 'hild_west_nearstack.segy'), 'wb') as handle:
        handle.write(payload)
    print('  %-40s %9d bytes' % ('segy/hild_west_nearstack.segy', len(payload)))
    for name, rate, blockshape in FILES:
        payload = sgz(cube, rate, blockshape)
        with open(os.path.join(LANDING, 'sgz', name), 'wb') as handle:
            handle.write(payload)
        print('  %-40s %9d bytes' % ('sgz/' + name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

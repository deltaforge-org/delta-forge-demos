"""Write the two ZGY copies of the seismic cube this demo reads.

Scenario: before an interpretation project goes live, the geophysics team
audits the ZGY volumes the interpretation software will work from. ZGY is the
bricked form a SEG-Y survey takes once it is in use: the amplitudes cut into
32-sample cubes so a crossline section costs what an inline one does, with a
decimated pyramid above so a zoomed-out view does not read the whole cube.
Two copies of the Hild West full-stack cube were exported on 1 September:

  hild_west_fullstack_int16.zgy     16-bit, quantised to a (-8, 8) range
  hild_west_fullstack_float32.zgy   32-bit float, the master

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# The layout, as OpenZGY writes it

The byte layout is the one `delta-forge-data/subsurface/generate.py` writes
for the library fixture, which was handed back to OpenZGY and agrees with it
on every probe. The facts that decide it:

  - An 8-byte file header, then a ONE-byte offset header (V2 and V3 dropped
    its contents but it still takes a byte), so the info header starts at 9.
  - The brick lookup table runs COARSEST level of detail first.
  - Inside a brick K varies fastest, then J, then I: a trace is contiguous.
  - A lookup entry's high byte is a status: 0 never written, 0x80 a constant
    brick whose value is in the low bits, anything else a file offset.

# What the cube is built to exercise

The cube is 40 inlines by 30 crosslines by 70 samples, in 32-cubes: two
bricks across, one along, three down, with partial bricks on two axes.

  - The water column above the east block is muted: brick (1, 0, 0) is one
    constant brick of 0.0 amplitude. In the int16 copy 0.0 is not exactly
    representable on a symmetric (-8, 8) range, so it is stored as the
    nearest code and reads back as 0.000122.
  - Brick (1, 0, 2), the deepest corner of the east block, was never written:
    the processing aperture ended above it. A never-written brick reads as
    whatever storage zero scales to, 0.000122 in the int16 copy and 0.0 in
    the float copy.
  - Amplitudes beyond +/-8 do not fit the int16 coding range and clip.
  - Levels of detail 1 and 2 are written by taking every second sample of the
    level below on each axis. OpenZGY's own default is a low-pass filter;
    either way a reader must return what the file stores.

The cube sits on the Hild West bin grid: inline 1000 is the grid's I 1000 and
crossline 2000 its J 2000, bins 12.5 m by 25 m, inlines on a bearing of 120
degrees, WGS 84 / UTM zone 31N (the P6/11 audit demo reads the same grid).
"""
import math
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')

MAGIC = b'VBS\x00'
VERSION = 3
FILE_HEADER = 8
OFFSET_HEADER = 1
INFO_HEADER = 337
HIST_HEADER = 8 + 4 + 4 + 256 * 8

INT16, FLOAT32 = 2, 6
STORAGE = {INT16: ('h', 2, -32768.0, 32767.0), FLOAT32: ('f', 4, 0.0, 0.0)}

SIZE = (40, 30, 70)
BRICK = (32, 32, 32)
CODING = (-8.0, 8.0)
ANNOT_ORIG = (1000.0, 2000.0, 1500.0)
ANNOT_INC = (1.0, 1.0, 4.0)

CONSTANTS = {(1, 0, 0): 0.0}
MISSING = {(1, 0, 2)}

E0, N0 = 455000.0, 6790000.0
BIN_I, BIN_J = 12.5, 25.0
BEARING_I, BEARING_J = math.radians(120.0), math.radians(30.0)


def world(inline, crossline):
    di = (inline - 1000.0) * BIN_I
    dj = (crossline - 2000.0) * BIN_J
    return (E0 + di * math.sin(BEARING_I) + dj * math.sin(BEARING_J),
            N0 + di * math.cos(BEARING_I) + dj * math.cos(BEARING_J))


def amplitude(i, j, k):
    """A deterministic full-stack amplitude: a layered response that brightens
    over a structural high, strong enough in places to exceed the int16
    coding range."""
    lateral = 1.0 + 0.6 * math.exp(-((i - 24) ** 2 + (j - 14) ** 2) / 120.0)
    return lateral * (4.2 * math.sin(k / 2.7) + 2.6 * math.cos(k / 6.1 + i / 9.0)) + 1.1 * math.sin(j / 4.0)


def quantise(value, datatype):
    if datatype == FLOAT32:
        return value
    _, _, imin, imax = STORAGE[datatype]
    lo, hi = CODING
    scaled = imin + (value - lo) * (imax - imin) / (hi - lo)
    return int(round(min(imax, max(imin, scaled))))


def lod_geometry():
    """Brick counts per level, and where each level starts in the lookup
    table, coarsest level first."""
    lodsizes, lod = [], 0
    while True:
        dims = tuple(-(-SIZE[d] // (BRICK[d] << lod)) for d in range(3))
        lodsizes.append(dims)
        if dims == (1, 1, 1):
            break
        lod += 1
    offsets, running = [0] * (len(lodsizes) + 1), 0
    for level in range(len(lodsizes) - 1, -1, -1):
        offsets[level] = running
        running += lodsizes[level][0] * lodsizes[level][1] * lodsizes[level][2]
    offsets[len(lodsizes)] = running
    return lodsizes, offsets


def alpha_entries(nlods):
    """One alpha level per BRICK level."""
    return sum(-(-SIZE[0] // (BRICK[0] << lod)) * -(-SIZE[1] // (BRICK[1] << lod)) for lod in range(nlods))


def full_resolution_storage(datatype):
    """What each full-resolution sample is stored as, brick status included.

    A never-written brick is storage zero; a constant brick is its quantised
    constant; everything else is the quantised amplitude.
    """
    cube = {}
    for i in range(SIZE[0]):
        for j in range(SIZE[1]):
            for k in range(SIZE[2]):
                brick = (i // BRICK[0], j // BRICK[1], k // BRICK[2])
                if brick in MISSING:
                    cube[(i, j, k)] = 0 if datatype != FLOAT32 else 0.0
                elif brick in CONSTANTS:
                    cube[(i, j, k)] = quantise(CONSTANTS[brick], datatype)
                else:
                    cube[(i, j, k)] = quantise(amplitude(i, j, k), datatype)
    return cube


def build(datatype):
    code, width, imin, imax = STORAGE[datatype]
    lodsizes, offsets = lod_geometry()
    nlods = len(lodsizes)
    entries = offsets[nlods]
    brick_bytes = BRICK[0] * BRICK[1] * BRICK[2] * width

    strings = b'\x00' * 3 + b'm\x00' + b'ms\x00'
    header_end = (FILE_HEADER + OFFSET_HEADER + INFO_HEADER + len(strings)
                  + HIST_HEADER + alpha_entries(nlods) * 8 + entries * 8)
    data_start = max(1, -(-header_end // brick_bytes)) * brick_bytes

    levels = [full_resolution_storage(datatype)]
    for lod in range(1, nlods):
        below = levels[-1]
        size_below = tuple(-(-SIZE[d] // (1 << (lod - 1))) for d in range(3))
        size_here = tuple(-(-SIZE[d] // (1 << lod)) for d in range(3))
        levels.append({(i, j, k): below[(min(2 * i, size_below[0] - 1),
                                         min(2 * j, size_below[1] - 1),
                                         min(2 * k, size_below[2] - 1))]
                       for i in range(size_here[0]) for j in range(size_here[1]) for k in range(size_here[2])})

    lookup = [0] * entries
    blobs = []
    cursor = data_start
    for lod in range(nlods):
        nx, ny, nz = lodsizes[lod]
        size_here = tuple(-(-SIZE[d] // (1 << lod)) for d in range(3))
        cube = levels[lod]
        for bk in range(nz):
            for bj in range(ny):
                for bi in range(nx):
                    index = offsets[lod] + bi + nx * bj + nx * ny * bk
                    if lod == 0 and (bi, bj, bk) in MISSING:
                        continue
                    if lod == 0 and (bi, bj, bk) in CONSTANTS:
                        raw = quantise(CONSTANTS[(bi, bj, bk)], datatype)
                        if datatype == FLOAT32:
                            low = struct.unpack('<I', struct.pack('<f', raw))[0]
                        else:
                            low = raw & ((1 << (width * 8)) - 1)
                        lookup[index] = (0x80 << 56) | low
                        continue
                    payload = bytearray()
                    for i in range(BRICK[0]):
                        for j in range(BRICK[1]):
                            for k in range(BRICK[2]):
                                gi, gj, gk = bi * BRICK[0] + i, bj * BRICK[1] + j, bk * BRICK[2] + k
                                inside = gi < size_here[0] and gj < size_here[1] and gk < size_here[2]
                                value = cube[(gi, gj, gk)] if inside else (0 if datatype != FLOAT32 else 0.0)
                                payload += struct.pack('<' + code, value)
                    lookup[index] = cursor
                    blobs.append((cursor, bytes(payload)))
                    cursor += brick_bytes

    # Statistics over the full-resolution samples as a reader decodes them.
    if datatype == FLOAT32:
        decoded = [v for v in levels[0].values()]
        coding = (min(decoded), max(decoded))
    else:
        slope = (CODING[1] - CODING[0]) / (imax - imin)
        decoded = [slope * v + (CODING[0] - slope * imin) for v in levels[0].values()]
        coding = CODING
    count = len(decoded)
    total = sum(decoded)
    total_sq = sum(v * v for v in decoded)
    smin, smax = min(decoded), max(decoded)

    corners_il = (ANNOT_ORIG[0], ANNOT_ORIG[0] + (SIZE[0] - 1) * ANNOT_INC[0])
    corners_xl = (ANNOT_ORIG[1], ANNOT_ORIG[1] + (SIZE[1] - 1) * ANNOT_INC[1])
    gp = [(corners_il[0], corners_xl[0]), (corners_il[1], corners_xl[0]),
          (corners_il[0], corners_xl[1]), (corners_il[1], corners_xl[1])]
    gw = [world(il, xl) for il, xl in gp]

    info = bytearray(INFO_HEADER)
    struct.pack_into('<3i', info, 0, *BRICK)
    struct.pack_into('<B', info, 12, datatype)
    struct.pack_into('<2f', info, 13, *coding)
    struct.pack_into('<B', info, 69, datatype)
    struct.pack_into('<3f', info, 70, *ANNOT_ORIG)
    struct.pack_into('<3f', info, 82, *ANNOT_INC)
    struct.pack_into('<3i', info, 94, *SIZE)
    struct.pack_into('<3i', info, 106, 0, 0, 0)
    struct.pack_into('<3i', info, 118, *SIZE)
    struct.pack_into('<q', info, 130, count)
    struct.pack_into('<d', info, 138, total)
    struct.pack_into('<d', info, 146, total_sq)
    struct.pack_into('<f', info, 154, smin)
    struct.pack_into('<f', info, 158, smax)
    struct.pack_into('<3f', info, 162, *ANNOT_ORIG)
    struct.pack_into('<3f', info, 174, *[SIZE[d] * ANNOT_INC[d] for d in range(3)])
    struct.pack_into('<B', info, 186, 3)
    struct.pack_into('<2d', info, 187, 0.0, 0.0)
    struct.pack_into('<2d', info, 203, 0.0, 0.0)
    struct.pack_into('<4f', info, 219, *[p[0] for p in gp])
    struct.pack_into('<4f', info, 235, *[p[1] for p in gp])
    struct.pack_into('<4d', info, 251, *[w[0] for w in gw])
    struct.pack_into('<4d', info, 283, *[w[1] for w in gw])
    struct.pack_into('<B', info, 315, 1)
    struct.pack_into('<d', info, 316, 1.0)
    struct.pack_into('<B', info, 324, 2)
    struct.pack_into('<d', info, 325, 0.001)
    struct.pack_into('<I', info, 333, len(strings))

    hist = bytearray(HIST_HEADER)
    struct.pack_into('<q', hist, 0, count)
    struct.pack_into('<f', hist, 8, smin)
    struct.pack_into('<f', hist, 12, smax)

    blob = bytearray(data_start)
    blob[0:4] = MAGIC
    struct.pack_into('<I', blob, 4, VERSION)
    at = FILE_HEADER + OFFSET_HEADER
    blob[at:at + INFO_HEADER] = info
    at += INFO_HEADER
    blob[at:at + len(strings)] = strings
    at += len(strings)
    blob[at:at + HIST_HEADER] = hist
    at += HIST_HEADER
    at += alpha_entries(nlods) * 8
    struct.pack_into('<%dQ' % entries, blob, at, *lookup)
    for position, payload in blobs:
        if len(blob) < position + len(payload):
            blob.extend(b'\x00' * (position + len(payload) - len(blob)))
        blob[position:position + len(payload)] = payload
    return bytes(blob)


FILES = [
    ('2026-09-01_hild_west_fullstack_int16.zgy', INT16),
    ('2026-09-01_hild_west_fullstack_float32.zgy', FLOAT32),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('ZGY volumes for zgy-interpretation-volume-audit')
    for name, datatype in FILES:
        payload = build(datatype)
        with open(os.path.join(LANDING, name), 'wb') as handle:
            handle.write(payload)
        print('  %-44s %8d bytes' % (name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Write the three VDS copies of the velocity model this demo reads.

Scenario: a depth-imaging team publishes the Hild West PSDM interval velocity
model to OSDU, where volumes live as VDS. The ingestion service was run three
times while its storage settings were being chosen, so the same model exists
in three VDS files, one per compression method a lossless ingest can use:

  hild_west_vint_none.vds   CompressionMethod None
  hild_west_vint_rle.vds    CompressionMethod RLE
  hild_west_vint_zip.vds    CompressionMethod Zip

Before the model is released to the imaging workflow, the team audits that
all three decode to the same velocities and that the model carries no
impossible values.

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# The layout, as OpenVDS writes it

The container, the JSON descriptor, the index pages and the chunk encodings
are the ones `delta-forge-data/subsurface/generate.py` writes for the library
fixture, which OpenVDS 3.4.9 opens and reproduces sample for sample. The facts
that decide it:

  - A .vds file is a HueDataStore, a small object store holding a JSON
    `VolumeDataLayout` and one file per layer, `Dimensions_012LOD0`.
  - DIM0 is the sample axis and the FASTEST, inside a chunk and in the chunk
    index alike: chunk n is brick (n % nb0, n // nb0 % nb1, n // (nb0*nb1)).
  - A chunk is CLIPPED to the volume, and carries its own extent.
  - Compression belongs to the layer, not to a chunk.
  - A chunk with no bytes on disk is classified by the 64-bit value in its
    metadata: 0x01010101 in the high word marks a CONSTANT chunk whose value
    is the float in the low word; all ones marks a chunk that is entirely the
    channel's no-value; anything else is a chunk that was never written.

# What the model is built to exercise

72 depth samples from 1000 m at 25 m, 40 crosslines, 36 inlines, in 32-sample
bricks: three bricks down (the last clipped to 8), two across each lateral
axis (clipped to 8 and to 4). Twelve chunks, of which:

  - chunk 1, depth 1800 to 2575 m under inlines 1000 to 1031 and crosslines
    2000 to 2031, is the salt body, flooded to a constant 4480 m/s. It is a
    constant chunk with no bytes on disk.
  - chunks 9, 10 and 11, the whole depth range under inlines 1032 to 1035 and
    crosslines 2032 to 2039, lie outside the model aperture: no-value chunks,
    which read as the channel's declared no-value, -999.25.
  - chunk 5, the deepest brick under crosslines 2032 to 2039 and inlines 1000
    to 1031, was never written: an ingestion worker failed on it. OpenVDS
    reads a missing chunk as the channel's no-value, so it is told from the
    aperture by the traces that stop short at it.
"""
import json
import math
import os
import struct
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')

STORE_HEADER = 32
NAME_LENGTH = 24
FILETYPE_LAYER = struct.unpack('<i', b'VDS ')[0]
FILETYPE_JSON = struct.unpack('<i', b'JSON')[0]
CONSTANT_MAGIC = 0x01010101
NO_VALUE_HASH = 0xFFFFFFFFFFFFFFFF
STORED_HASH = 0x0eedc7e84005dfa5

N0, N1, N2 = 72, 40, 36
BRICK = 32
DEPTH_MIN, DEPTH_STEP = 1000.0, 25.0
XL_MIN, XL_STEP = 2000.0, 1.0
IL_MIN, IL_STEP = 1000.0, 1.0
NO_VALUE = -999.25
SALT_VELOCITY = 4480.0

CONSTANT_CHUNKS = {1: SALT_VELOCITY}
NO_VALUE_CHUNKS = {9, 10, 11}
ABSENT_CHUNKS = {5}

# RLE flags, from OpenVDS's Rle.cpp. The stream is of fixed-width UNITS, four
# bytes for a float layer.
RLE_EXTENDED = 0x80
RLE_UNIQUE = 0x40
RLE_LENGTH_MASK = 0x3f
RLE_LENGTH_SHIFT = 6
RLE_MAX_RUN = 1 << (RLE_LENGTH_SHIFT + 8)

NONE, RLE, ZIP = 0, 2, 3


def velocity(i0, i1, i2):
    """Interval velocity in m/s: a compaction trend with depth, a gentle
    lateral gradient, and a faster sand interval between 1500 and 1700 m.
    Rounded to whole metres per second, as velocity models are delivered,
    which is also what gives RLE runs to find."""
    depth = DEPTH_MIN + i0 * DEPTH_STEP
    v = 1650.0 + 0.55 * (depth - 1000.0) + 4.0 * i1 - 3.0 * i2
    if 1500.0 <= depth < 1700.0:
        v += 180.0
    return float(round(v))


def rle_emit(out, run_length, is_unique):
    stored = run_length - 1
    first = (stored & RLE_LENGTH_MASK) | (RLE_UNIQUE if is_unique else 0)
    if stored > RLE_LENGTH_MASK:
        out.append(first | RLE_EXTENDED)
        out.append(stored >> RLE_LENGTH_SHIFT)
    else:
        out.append(first)


def rle_compress(payload, unit):
    """A greedy run-length encoding of fixed-width units, the shape the
    library fixture writes and OpenVDS reads."""
    units = [payload[i:i + unit] for i in range(0, len(payload), unit)]
    out = bytearray(struct.pack('<3i', 0, len(payload), unit))
    at = 0
    while at < len(units):
        run = 1
        while at + run < len(units) and units[at + run] == units[at] and run < RLE_MAX_RUN:
            run += 1
        if run > 1:
            rle_emit(out, run, False)
            out += units[at]
            at += run
            continue
        start = at
        while at < len(units):
            if at + 1 < len(units) and units[at + 1] == units[at]:
                break
            at += 1
            if at - start >= RLE_MAX_RUN:
                break
        rle_emit(out, at - start, True)
        for unit_bytes in units[start:at]:
            out += unit_bytes
    struct.pack_into('<i', out, 0, len(out))
    return bytes(out)


def constant_hash(value):
    """{ f32 value; u32 magic }: on a little-endian file the value is the
    LOW word."""
    return (CONSTANT_MAGIC << 32) | struct.unpack('<I', struct.pack('<f', value))[0]


def layout_json():
    stored = [velocity(a, b, c) for c in range(N2) for b in range(N1) for a in range(N0)]
    axes = [
        ('Depth', 'm', N0, DEPTH_MIN, DEPTH_MIN + DEPTH_STEP * (N0 - 1)),
        ('Crossline', 'unitless', N1, XL_MIN, XL_MIN + XL_STEP * (N1 - 1)),
        ('Inline', 'unitless', N2, IL_MIN, IL_MIN + IL_STEP * (N2 - 1)),
    ]
    return {
        'axisDescriptors': [
            {'coordinateMax': hi, 'coordinateMin': lo, 'name': name, 'numSamples': n, 'unit': unit}
            for (name, unit, n, lo, hi) in axes
        ],
        'channelDescriptors': [{
            'allowLossyCompression': False, 'channelMapping': 'Direct',
            'components': 'Components_1', 'discrete': False,
            'format': 'Format_R32', 'integerOffset': 0.0, 'integerScale': 1.0,
            'mappedValues': 1, 'name': 'Vint', 'noValue': NO_VALUE,
            'renderable': True, 'unit': 'm/s', 'useNoValue': True,
            'valueRange': [min(stored), SALT_VELOCITY],
        }],
        'layoutDescriptor': {
            'brickSize': 'BrickSize_%d' % BRICK,
            'brickSize2DMultiplier': 4, 'create2DLODs': False,
            'forceFullResolutionDimension': False,
            'fullResolutionDimension': -1, 'lodLevels': 'LODLevels_None',
            'negativeMargin': 0, 'positiveMargin': 0,
        },
        'metadata': [],
    }


def build(compression):
    nb0, nb1, nb2 = (-(-N0 // BRICK), -(-N1 // BRICK), -(-N2 // BRICK))
    chunk_count = nb0 * nb1 * nb2
    layout_bytes = json.dumps(layout_json(), indent=4, sort_keys=True).encode('utf-8')

    blob = bytearray(STORE_HEADER)
    layout_chunk = len(blob)
    blob += layout_bytes
    layout_index = len(blob)
    blob += struct.pack('<qii', layout_chunk, len(layout_bytes), 0)
    layout_dir = len(blob)
    blob += struct.pack('<qii', 0, 0, 0)
    blob += struct.pack('<q', layout_index)

    entries = []
    for chunk in range(chunk_count):
        b0 = chunk % nb0
        b1 = (chunk // nb0) % nb1
        b2 = chunk // (nb0 * nb1)
        if chunk in ABSENT_CHUNKS:
            entries.append((0, 0, 0))
            continue
        if chunk in NO_VALUE_CHUNKS:
            entries.append((0, 0, NO_VALUE_HASH))
            continue
        if chunk in CONSTANT_CHUNKS:
            entries.append((0, 0, constant_hash(CONSTANT_CHUNKS[chunk])))
            continue
        s0 = min(BRICK, N0 - b0 * BRICK)
        s1 = min(BRICK, N1 - b1 * BRICK)
        s2 = min(BRICK, N2 - b2 * BRICK)
        offset = len(blob)
        # DataBlockDescriptor: dimensionality, clipped sizes, Format_R32,
        # one component.
        blob += struct.pack('<6i', 3, s0, s1, s2, 3, 1)
        payload = bytearray()
        for k in range(s2):
            for j in range(s1):
                for i in range(s0):
                    payload += struct.pack('<f', velocity(b0 * BRICK + i, b1 * BRICK + j, b2 * BRICK + k))
        if compression == RLE:
            blob += rle_compress(bytes(payload), 4)
        elif compression == ZIP:
            blob += zlib.compress(bytes(payload), 6)
        else:
            blob += payload
        entries.append((offset, len(blob) - offset, STORED_HASH))

    layer_index = len(blob)
    for offset, length, chunk_hash in entries:
        blob += struct.pack('<qii', offset, length, 0)
        blob += struct.pack('<Q', chunk_hash)
    layer_dir = len(blob)
    blob += struct.pack('<qii', 0, 0, 0)
    # VDSLayerMetadata: the method, no tolerance, every chunk valid.
    blob += struct.pack('<ifi', compression, 0.0, chunk_count)
    blob += struct.pack('<q', layer_index)

    file_table = len(blob)

    def table_entry(name, page_dir, chunks, per_page, file_type, chunk_metadata, file_metadata):
        raw = struct.pack('<q6i', page_dir, chunks, 0, per_page, file_type, chunk_metadata, file_metadata)
        return raw + name.encode('ascii') + bytes(NAME_LENGTH - len(name))

    blob += table_entry('VolumeDataLayout', layout_dir, 1, 1, FILETYPE_JSON, 0, 0)
    blob += table_entry('Dimensions_012LOD0', layer_dir, chunk_count, 1024, FILETYPE_LAYER, 8, 12)
    struct.pack_into('<12siqii', blob, 0, b'HueDataStore', 1 << 16, file_table, 2, NAME_LENGTH)
    return bytes(blob)


FILES = [
    ('hild_west_vint_none.vds', NONE),
    ('hild_west_vint_rle.vds', RLE),
    ('hild_west_vint_zip.vds', ZIP),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('VDS velocity models for vds-velocity-model-ingest')
    for name, compression in FILES:
        payload = build(compression)
        with open(os.path.join(LANDING, name), 'wb') as handle:
            handle.write(payload)
        print('  %-28s %8d bytes' % (name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

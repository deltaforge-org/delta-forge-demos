"""Recompute every asserted value by decoding the generated VDS files.

A SECOND reader that parses the bytes on disk: the HueDataStore header and
file table, the VolumeDataLayout JSON, the layer's index page, and each chunk.
Chunk metadata of all ones is a no-value chunk, 0x01010101 in the high word a
constant chunk with its value in the low word, an empty chunk anything else was
never written and reads as the no-value, as OpenVDS 3.4 reads it (or as zero, where
the channel has none); a stored chunk is a 24-byte block descriptor and
its linear payload, raw, zlib, or run-length encoded in 4-byte units as
OpenVDS's Rle.cpp does. DIM0 is the fastest axis in a chunk and in the index.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import json
import os
import struct
import sys
import zlib

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
FILES = ['hild_west_vint_none.vds', 'hild_west_vint_rle.vds', 'hild_west_vint_zip.vds']


def rle_decode(data):
    total, payload_len, unit = struct.unpack_from('<3i', data, 0)
    out = bytearray()
    at = 12
    while len(out) < payload_len:
        first = data[at]
        at += 1
        stored = first & 0x3f
        if first & 0x80:
            stored |= data[at] << 6
            at += 1
        length = stored + 1
        if first & 0x40:
            out += data[at:at + unit * length]
            at += unit * length
        else:
            out += data[at:at + unit] * length
            at += unit
    return bytes(out)


def read(path):
    data = open(path, 'rb').read()
    magic, version, file_table, files, name_len = struct.unpack_from('<12siqii', data, 0)
    assert magic == b'HueDataStore'
    table = {}
    for n in range(files):
        at = file_table + n * (32 + name_len)
        page_dir, chunks, _, per_page, file_type, chunk_meta, file_meta = struct.unpack_from('<q6i', data, at)
        name = data[at + 32:at + 32 + name_len].rstrip(b'\x00').decode()
        table[name] = (page_dir, chunks, chunk_meta, file_meta)

    page_dir, _, _, _ = table['VolumeDataLayout']
    index = struct.unpack_from('<q', data, page_dir + 16)[0]
    offset, length, _ = struct.unpack_from('<qii', data, index)
    layout = json.loads(data[offset:offset + length])

    page_dir, chunks, chunk_meta, file_meta = table['Dimensions_012LOD0']
    compression, _, _ = struct.unpack_from('<ifi', data, page_dir + 16)
    index = struct.unpack_from('<q', data, page_dir + 16 + file_meta)[0]
    axes = layout['axisDescriptors']
    sizes = [a['numSamples'] for a in axes]
    brick = int(layout['layoutDescriptor']['brickSize'].split('_')[1])
    nb = [-(-s // brick) for s in sizes]
    channel = layout['channelDescriptors'][0]
    volume = {}
    kinds = {}
    for c in range(chunks):
        at = index + c * (16 + chunk_meta)
        off, ln, _ = struct.unpack_from('<qii', data, at)
        chunk_hash = struct.unpack_from('<Q', data, at + 16)[0]
        b = (c % nb[0], c // nb[0] % nb[1], c // (nb[0] * nb[1]))
        ext = [min(brick, sizes[d] - b[d] * brick) for d in range(3)]
        if chunk_hash == 0xFFFFFFFFFFFFFFFF:
            kind, fill = 'novalue', channel['noValue']
        elif chunk_hash >> 32 == 0x01010101:
            kind, fill = 'constant', struct.unpack('<f', struct.pack('<I', chunk_hash & 0xFFFFFFFF))[0]
        elif ln == 0:
            kind, fill = 'absent', channel['noValue'] if channel['useNoValue'] else 0.0
        else:
            kind, fill = 'stored', None
        kinds[c] = (kind, b, ext)
        if fill is not None:
            values = [fill] * (ext[0] * ext[1] * ext[2])
        else:
            raw = data[off:off + ln]
            dims = struct.unpack_from('<6i', raw, 0)
            assert list(dims[1:4]) == ext
            body = raw[24:]
            payload = {0: lambda x: x, 2: rle_decode, 3: zlib.decompress}[compression](body)
            values = list(struct.unpack('<%df' % (len(payload) // 4), payload))
        n = 0
        for k in range(ext[2]):
            for j in range(ext[1]):
                for i in range(ext[0]):
                    volume[(b[0] * brick + i, b[1] * brick + j, b[2] * brick + k)] = values[n]
                    n += 1
    return dict(layout=layout, compression=compression, sizes=sizes, nb=nb, kinds=kinds,
                volume=volume, chunks=chunks, size=len(data))


def show(label, value):
    print('  %-58s %s' % (label, value))


def main():
    vols = {f: read(os.path.join(LANDING, f)) for f in FILES}
    first = vols[FILES[0]]
    axes = first['layout']['axisDescriptors']
    show('axes', [(a['name'], a['numSamples'], a['coordinateMin'], a['coordinateMax'], a['unit']) for a in axes])
    show('bricks per axis / chunks', (first['nb'], first['chunks']))
    for c, (kind, b, ext) in sorted(first['kinds'].items()):
        show('chunk %d' % c, (kind, b, ext))
    for f, v in vols.items():
        show(f, ('compression', v['compression'], 'bytes', v['size']))
    base = first['volume']
    for f in FILES[1:]:
        show('%s samples differing from none' % f, sum(1 for k, x in vols[f]['volume'].items() if x != base[k]))
    vals = list(base.values())
    show('samples / traces', (len(vals), first['sizes'][1] * first['sizes'][2]))
    show('salt 4480', sum(1 for x in vals if x == 4480.0))
    show('no-value -999.25', sum(1 for x in vals if x == -999.25))
    show('zero', sum(1 for x in vals if x == 0.0))
    live = [x for x in vals if x not in (4480.0, -999.25, 0.0)]
    show('live sediment samples / min / max', (len(live), min(live), max(live)))
    show('mean live velocity', repr(sum(live) / len(live)))

    # Per-trace view: traces that touch each state.
    traces = {}
    for (i0, i1, i2), x in base.items():
        traces.setdefault((i1, i2), []).append(x)
    show('traces wholly no-value', sum(1 for t in traces.values() if all(x == -999.25 for x in t)))
    show('traces incomplete', sum(1 for t in traces.values() if any(x == -999.25 for x in t)
                                  and not all(x == -999.25 for x in t)))
    show('traces through salt', sum(1 for t in traces.values() if any(x == 4480.0 for x in t)))
    show('clean traces', sum(1 for t in traces.values() if all(x != -999.25 for x in t)))
    # A depth slice at 2000 m (sample 40).
    k = int((2000.0 - axes[0]['coordinateMin']) / 25.0)
    sl = [base[(k, j, i)] for j in range(first['sizes'][1]) for i in range(first['sizes'][2])]
    show('slice at 2000 m: sample index, salt, novalue, other', (k, sum(1 for x in sl if x == 4480.0),
                                                             sum(1 for x in sl if x == -999.25),
                                                             len([x for x in sl if x not in (4480.0, -999.25, 0.0)])))
    # Velocity at a probe trace, crossline 2010, inline 1020, depth 1500 and 2000 m.
    for depth in (1000.0, 1500.0, 1775.0, 2000.0, 2775.0):
        kk = int((depth - 1000.0) / 25.0)
        show('v at xl 2010 il 1020 depth %d' % depth, base[(kk, 10, 20)])
        show('v at xl 2035 il 1010 depth %d' % depth, base[(kk, 35, 10)])
    return 0


if __name__ == '__main__':
    sys.exit(main())

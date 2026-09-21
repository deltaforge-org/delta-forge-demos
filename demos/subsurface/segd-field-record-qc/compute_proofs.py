"""Recompute every asserted value by decoding the SEG-D files.

A SECOND reader, written from the SEG-D standard (rev 1, 2 and 3) rather
than from the engine's `segd.rs`, parsing the bytes on disk:

  - A rev 3 record opens with a 128-byte storage unit label, recognised by
    `SD<major>.<minor>` at bytes 5-9 and `RECORD` at bytes 10-15.
  - General header block 1: file number nibbles 0-3, format code 4-7, the
    count of further general header blocks in byte 12's high nibble, the base
    scan interval in byte 23 (binary sixteenths of a millisecond), the record
    length at nibbles 51-53 in tenths of 1.024 s.
  - General header block 2 carries the revision in bytes 11-12; block 3 the
    header size at bytes 25-28.
  - Rev 1 and 2 geometry is the record length over the base scan interval.
    Rev 3 geometry is the 96-byte channel set descriptor: samples at bytes
    13-16, channels 21-23, interval 24-26, trace header extensions byte 28.
  - A trace is a 20-byte BCD header, its 32-byte extensions, then samples:
    8058 is 4-byte IEEE, 8036 3-byte two's complement.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')


def bcd(data, start_nibble, count):
    value = 0
    for n in range(start_nibble, start_nibble + count):
        byte = data[n // 2]
        digit = byte >> 4 if n % 2 == 0 else byte & 0x0F
        assert digit <= 9
        value = value * 10 + digit
    return value


def decode(path):
    data = open(path, 'rb').read()
    base = 128 if data[4:6] == b'SD' and data[9:15] == b'RECORD' else 0
    gh1 = data[base:base + 32]
    file_number = bcd(gh1, 0, 4)
    fmt = bcd(gh1, 4, 4)
    extra = gh1[11] >> 4
    revision = data[base + 32 + 10] if extra >= 1 else 1
    if revision == 3:
        header_size = int.from_bytes(data[base + 64 + 24:base + 64 + 28], 'big')
        csd = data[base + 32 * (1 + extra):base + 32 * (1 + extra) + 96]
        samples = int.from_bytes(csd[12:16], 'big')
        channels = int.from_bytes(csd[20:23], 'big')
        interval = int.from_bytes(csd[23:26], 'big')
        extensions = csd[27]
        offset = base + header_size
    else:
        interval = gh1[22] * 1000 // 16
        record_us = bcd(gh1, 51, 3) * 102_400
        samples = record_us // interval
        channels = None
        extensions = 0
        offset = base + 32 * (1 + extra) + 32
    width = {8058: 4, 8036: 3}[fmt]
    stride = 20 + 32 * extensions + samples * width
    traces = []
    at = offset
    while at + stride <= len(data):
        h = data[at:at + 20]
        body = data[at + 20 + 32 * extensions:at + stride]
        if fmt == 8058:
            values = list(struct.unpack('>%df' % samples, body))
        else:
            values = [int.from_bytes(body[i:i + 3], 'big', signed=True) for i in range(0, len(body), 3)]
        traces.append(dict(file_number=bcd(h, 0, 4), scan_type=bcd(h, 4, 2), channel_set=bcd(h, 6, 2),
                           trace_number=bcd(h, 8, 4), extensions_in_header=h[9], sample_count=samples,
                           sample_interval_us=interval, values=values))
        at += stride
    assert at == len(data), (path, at, len(data))
    return dict(file_number=file_number, format=fmt, revision=revision, samples=samples, interval=interval,
                channels_declared=channels, extensions=extensions, traces=traces)


def show(label, value):
    print('  %-58s %s' % (label, value))


def main():
    files = sorted(f for f in os.listdir(LANDING) if f.endswith('.segd'))
    records = {f: decode(os.path.join(LANDING, f)) for f in files}
    total = 0
    for f, r in records.items():
        total += len(r['traces'])
        show(f, dict(rev=r['revision'], fmt=r['format'], traces=len(r['traces']), samples=r['samples'],
                     interval=r['interval'], ext=r['extensions'], declared_channels=r['channels_declared'],
                     file_number=r['file_number'],
                     cs={t['channel_set'] for t in r['traces']}, st={t['scan_type'] for t in r['traces']},
                     trace_numbers=(min(t['trace_number'] for t in r['traces']), max(t['trace_number'] for t in r['traces']))))
    show('total traces', total)
    per_day = {}
    for f, r in records.items():
        per_day.setdefault(f[:10], [0, 0])
        per_day[f[:10]][0] += 1
        per_day[f[:10]][1] += len(r['traces'])
    show('records / traces per day', per_day)
    by_interval = {}
    for f, r in records.items():
        entry = by_interval.setdefault(r['interval'], [set(), 0, set()])
        entry[0].add(r['file_number'])
        entry[1] += len(r['traces'])
        entry[2].add(r['samples'])
    show('by interval: records / traces / samples', {k: (len(v[0]), v[1], v[2]) for k, v in by_interval.items()})
    for f in ('2026-03-11_fr_1043.segd', '2026-03-13_fr_1047.segd', '2026-03-13_fr_1048.segd'):
        r = records[f]
        peaks = [max(abs(v) for v in t['values']) for t in r['traces']]
        show(f + ' traces with samples / min peak / max peak', (len(r['traces']), round(min(peaks), 1), round(max(peaks), 1)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

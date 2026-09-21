"""Write the RP66 V2 re-issue of the 15/9-F-11 LWD composite.

Scenario: on 13 March the logging contractor re-issues the 15/9-F-11 LWD
composite from its new delivery software, which writes DLIS in RP66 V2. The
petrophysicist has to decide whether the re-issue can replace the original,
and the answer is only yes if it carries exactly the same log.

No real V2 file exists to use: RP66 V2 was published and then almost
universally ignored. So the re-issue is made the way such software would
make it, from the REAL V1 file: every logical record segment keeps its body
byte for byte and is rewrapped in V2's envelopes. The logical content (the
sets, the channels, the frames, the values) is untouched, so a V2 reader that
gets the envelopes right reads the same log as the V1 original, and one that
gets them wrong does not.

    python generate_v2_reissue.py

# The two envelopes, V1 against V2

  visible record header   V1: length (UNORM, 2), 0xFF, version 1
                          V2: length (ULONG, 4), 0xFF, version 2, file
                              sequence number (ULONG, 4), file section
                              number (UNORM, 2): twelve bytes
  visible record trailer  V1: none
                          V2: a copy of the length, four bytes, always
  segment header          V1: length (UNORM, 2), attributes, record type
                          V2: length (ULONG, 4), attributes (2 bytes); the
                              type byte is gone

Both declared lengths span their whole structure, the V2 trailer included.
The attribute BITS are the same in both, which is why the bodies move across
unchanged. That is only safe when no segment uses a checksum or a trailing
length, whose fields sit inside the body; the real file uses padding and
nothing else, which is checked below rather than assumed. The V1 record type
byte can be dropped because every indirectly formatted record in this file is
frame data (type 0), which is also checked. The field layout follows the V2
writer in `delta-forge-data/subsurface/generate.py`, which the engine's V2
path is tested against.

Deterministic: rerunning produces a byte identical file.
"""
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(HERE, 'data', 'landing', 'lwd', '2026-03-11_15_9-F-11_WLC_COMPOSITE_1.dlis')
TARGET = os.path.join(HERE, 'data', 'landing', 'reissue', '2026-03-13_15_9-F-11_WLC_COMPOSITE_1_V2.dlis')

LABEL_BYTES = 80
ATTR_STRUCTURE = 0x80       # explicitly formatted (EFLR) when set
ATTR_CHECKSUM = 0x04
ATTR_TRAILING_LENGTH = 0x02


def v1_segments(data):
    """Every logical record segment of a V1 file, as (attributes, type, body)."""
    at = LABEL_BYTES if data[4:9] == b'V1.00' else 0
    segments = []
    while at < len(data):
        length, marker, version = struct.unpack_from('>HBB', data, at)
        if marker != 0xFF or version != 1:
            raise ValueError('not an RP66 V1 visible record at byte %d' % at)
        end = at + length
        cursor = at + 4
        while cursor < end:
            seg_length, attributes, record_type = struct.unpack_from('>HBB', data, cursor)
            segments.append((attributes, record_type, data[cursor + 4:cursor + seg_length]))
            cursor += seg_length
        if cursor != end:
            raise ValueError('segments overrun their visible record at byte %d' % at)
        at = end
    return segments


def v2_visible_record(attributes, body):
    segment_length = 6 + len(body)
    if segment_length % 2:
        raise ValueError('a V2 segment must be of even length')
    visible_length = 12 + segment_length + 4
    record = bytearray()
    record += struct.pack('>I', visible_length)
    record += bytes([0xFF, 0x02])
    record += struct.pack('>I', 1)              # file sequence number
    record += struct.pack('>H', 1)              # file section number
    record += struct.pack('>I', segment_length)
    record += bytes([attributes, 0x00])
    record += body
    record += struct.pack('>I', visible_length)
    return bytes(record)


def v2_segments(data):
    """Read the V2 file back, as (attributes, body), to check the rewrap."""
    at = LABEL_BYTES
    out = []
    while at < len(data):
        length = struct.unpack_from('>I', data, at)[0]
        assert data[at + 4] == 0xFF and data[at + 5] == 2
        assert struct.unpack_from('>I', data, at + length - 4)[0] == length
        cursor = at + 12
        while cursor < at + length - 4:
            seg_length = struct.unpack_from('>I', data, cursor)[0]
            out.append((data[cursor + 4], data[cursor + 6:cursor + seg_length]))
            cursor += seg_length
        at += length
    return out


def main():
    data = open(SOURCE, 'rb').read()
    label = data[:LABEL_BYTES]
    if label[4:9] != b'V1.00':
        raise ValueError('the source does not open with a V1.00 storage unit label')
    segments = v1_segments(data)
    for attributes, record_type, _ in segments:
        if attributes & (ATTR_CHECKSUM | ATTR_TRAILING_LENGTH):
            raise ValueError('a segment carries a checksum or trailing length; '
                             'its trailer would need V2 widths')
        if not attributes & ATTR_STRUCTURE and record_type != 0:
            raise ValueError('an IFLR of type %d would lose its type in V2' % record_type)

    out = bytearray(label[:4] + b'V2.00' + label[9:])
    for attributes, _, body in segments:
        out += v2_visible_record(attributes, body)

    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    with open(TARGET, 'wb') as handle:
        handle.write(out)

    back = v2_segments(bytes(out))
    assert [(a, b) for a, _, b in segments] == back, 'the rewrap changed a segment'
    eflrs = sum(1 for a, _, _ in segments if a & ATTR_STRUCTURE)
    print('V2 re-issue of 15/9-F-11')
    print('  source   %s  %d bytes' % (os.path.basename(SOURCE), len(data)))
    print('  target   %s  %d bytes' % (os.path.basename(TARGET), len(out)))
    print('  %d segments rewrapped byte for byte: %d EFLR, %d IFLR'
          % (len(segments), eflrs, len(segments) - eflrs))
    return 0


if __name__ == '__main__':
    sys.exit(main())

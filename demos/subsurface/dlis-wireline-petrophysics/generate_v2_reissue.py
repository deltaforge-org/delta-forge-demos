"""Write the RP66 V2 re-issue of the 15/9-F-11 LWD composite.

Scenario: on 13 March the logging contractor re-issues the 15/9-F-11 LWD
composite from its new delivery software, which writes DLIS in RP66 V2. The
petrophysicist has to decide whether the re-issue can replace the original,
and the answer is only yes if it carries exactly the same log.

No V2 file by another producer exists to use: RP66 V2 was published and then
almost universally ignored. So the re-issue is made the way such software
would make it, from the REAL V1 file: the well, its channels and all of its
1637 frames, every sample the same bytes, written as the Energistics edition
of RP66 V2 has them (Part 2 logical format, Part 3 storage units, Part 6 the
basic schema, Part 8 the DLIS schema).

    python generate_v2_reissue.py

# What is different in V2

  storage unit label      V1: 80 bytes             V2: 128 bytes
  visible record          V1: 4-byte header        V2: 12-byte header, and a
                                                   copy of the length at the end
  segment                 V1: 4-byte header with   V2: 6-byte header without
                              a record type            one, 4-byte pad count
  set type                V1: an identifier        V2: tagged with the origin
                                                       of its schema
  a set's objects         V1: not counted          V2: counted
  data record             V1: one frame            V2: a modifier, then a block
                                                       of frames, each channel
                                                       written for all of them
  a channel's name        V1: LONG-NAME            V2: DESCRIPTION
  well, field, company    V1: in ORIGIN            V2: in a DLIS-CONTEXT object
                                                       the ORIGIN refers to
  end of the storage set  V1: nothing              V2: an empty logical file

Deterministic: rerunning produces a byte identical file.
"""
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(HERE, 'data', 'landing', 'lwd', '2026-03-11_15_9-F-11_WLC_COMPOSITE_1.dlis')
TARGET = os.path.join(HERE, 'data', 'landing', 'reissue', '2026-03-13_15_9-F-11_WLC_COMPOSITE_1_V2.dlis')

FRAMES_PER_BLOCK = 25
LONGEST = 4096              # bytes in a visible record

# Representation codes, and the bytes a value of each takes.
FSINGL, SLONG, USHORT, UNORM, ULONG, UVARI, IDENT, ASCII, DTIME, OBNAME, OBJREF, UNITS = (
    2, 14, 15, 16, 17, 18, 19, 20, 21, 23, 24, 27)
WIDTH = {FSINGL: 4, SLONG: 4, USHORT: 1, UNORM: 2, ULONG: 4, DTIME: 8, 26: 1, 7: 8}


# ── Reading V1 ─────────────────────────────────────────────────────────────

class Cursor:
    def __init__(self, data):
        self.data, self.at = data, 0

    def take(self, count):
        if self.at + count > len(self.data):
            raise ValueError('a record ends inside a value')
        self.at += count
        return self.data[self.at - count:self.at]

    def uvari(self):
        first = self.take(1)[0]
        if first < 0x80:
            return first
        if first < 0xC0:
            return (first & 0x3F) << 8 | self.take(1)[0]
        rest = self.take(3)
        return (first & 0x3F) << 24 | rest[0] << 16 | rest[1] << 8 | rest[2]

    def ident(self):
        return self.take(self.take(1)[0]).decode('ascii')

    def obname(self):
        return self.uvari(), self.take(1)[0], self.ident()

    def value(self, code):
        """A value: text as text, anything else as the bytes it is written in."""
        start = self.at
        if code in (IDENT, UNITS):
            return self.ident()
        if code == ASCII:
            return self.take(self.uvari()).decode('ascii')
        if code == OBNAME:
            return self.obname()
        if code == UVARI:
            self.uvari()
            return self.data[start:self.at]
        return self.take(WIDTH[code])


def v1_records(data):
    """Every logical record, as (is a set, type, body)."""
    at, body = 80, b''
    while at < len(data):
        length, marker, version = struct.unpack_from('>HBB', data, at)
        if marker != 0xFF or version != 1:
            raise ValueError('not an RP66 V1 visible record at byte %d' % at)
        cursor, end = at + 4, at + length
        while cursor < end:
            size, attributes, kind = struct.unpack_from('>HBB', data, cursor)
            piece = data[cursor + 4:cursor + size]
            if attributes & 0x1E:
                raise ValueError('an encrypted segment, or a trailer this does not read')
            if attributes & 0x01:
                piece = piece[:-piece[-1]]
            body = piece if not attributes & 0x40 else body + piece
            if not attributes & 0x20:
                yield bool(attributes & 0x80), kind, body
            cursor += size
        at = end


def v1_set(body):
    """(type, [(object name, {label: (code, unit, values)})]) of a set."""
    cursor = Cursor(body)
    descriptor = cursor.take(1)[0]
    if descriptor >> 5 != 7:
        raise ValueError('not a normal set')
    kind = cursor.ident() if descriptor & 0x10 else ''
    if descriptor & 0x08:
        cursor.ident()

    def component(label, count, code, unit):
        descriptor = cursor.take(1)[0]
        if descriptor & 0x10:
            label = cursor.ident()
        if descriptor & 0x08:
            count = cursor.uvari()
        if descriptor & 0x04:
            code = cursor.take(1)[0]
        if descriptor & 0x02:
            unit = cursor.ident()
        values = [cursor.value(code) for _ in range(count)] if descriptor & 0x01 else None
        return descriptor >> 5, label, count, code, unit, values

    template = []
    while cursor.at < len(body) and body[cursor.at] >> 5 != 3:
        role, label, count, code, unit, values = component('', 1, IDENT, '')
        if role != 1:
            raise ValueError('a template component of role %d' % role)
        template.append((label, count, code, unit, values or []))
    objects = []
    while cursor.at < len(body):
        cursor.take(1)
        name = cursor.obname()
        attributes = {label: (code, unit, values) for label, _, code, unit, values in template}
        for label, count, code, unit, default in template:
            if cursor.at >= len(body) or body[cursor.at] >> 5 == 3:
                break
            role, _, _, code, unit, values = component(label, count, code, unit)
            if role == 0:
                attributes.pop(label)
            else:
                attributes[label] = (code, unit, default if values is None else values)
        objects.append((name, attributes))
    return kind, objects


# ── Writing V2 ─────────────────────────────────────────────────────────────

def uvari(value):
    if value < 0x80:
        return bytes([value])
    if value < 0x4000:
        return struct.pack('>H', 0x8000 | value)
    return struct.pack('>I', 0xC0000000 | value)


def ident(text):
    raw = text.encode('ascii')
    return bytes([len(raw)]) + raw


def text(value):
    raw = value.encode('latin-1')
    return uvari(len(raw)) + raw


def ulong(value):
    return struct.pack('>I', value)


def obname(name):
    """OBNAME, whose copy number V2 made a UVARI."""
    origin, copy, identifier = name
    return uvari(origin) + uvari(copy) + ident(identifier)


def v2_set(kind, objects):
    """A set, Part 2 section 8: tagged type, count of objects, then a template of
    labels and codes, and for each object its name and a component per label.

    `objects` is [(name, [(label, code, [encoded values], unit)])], every object
    with the same labels.
    """
    body = bytes([0xE0 | 0x10 | 0x04]) + uvari(1) + ident(kind) + ulong(len(objects))
    for label, code, _, _ in objects[0][1]:
        body += bytes([0x20 | 0x10 | 0x04]) + ident(label) + bytes([code])
    for name, attributes in objects:
        body += bytes([0x60 | 0x10]) + obname(name)
        for (label, code, values, unit), slot in zip(attributes, objects[0][1]):
            assert label == slot[0]
            if values is None:
                body += b'\x00'                                     # absent
                continue
            flags = 0x20 | 0x08 | 0x01 | (0x04 if code != slot[1] else 0) | (0x02 if unit else 0)
            body += bytes([flags]) + uvari(len(values))
            body += bytes([code]) if flags & 0x04 else b''
            body += text(unit) if unit else b''
            body += b''.join(values)
    return body


def v2_segment(attributes, body):
    """Part 2 tables 2 and 5: even, at least sixteen bytes, padded to be so."""
    padding = 0
    while (6 + len(body) + padding) % 2 or 6 + len(body) + padding < 16:
        padding = padding + 1 if padding else 4
    if padding:
        attributes |= 0x01
        body += bytes(padding - 4) + ulong(padding)
    return ulong(6 + len(body)) + bytes([attributes, 0]) + body


def v2_visible_records(sequence, records):
    """Part 2 table 1 and section 6.4. A record goes on where it has to."""
    out, visible = b'', b''

    def wrapped():
        length = ulong(16 + len(visible))
        return length + b'\xff\x02' + struct.pack('>IH', sequence, 1) + visible + length

    for attributes, body in records:
        first = True
        while first or body:
            room = LONGEST - 16 - len(visible) - 6 - 16
            if room < 16:
                out, visible = out + wrapped(), b''
                continue
            piece, body = body[:room], body[room:]
            flags = attributes | (0 if first else 0x40) | (0x20 if body else 0)
            visible += v2_segment(flags, piece)
            first = False
    return out + wrapped()


def v2_label():
    """The storage unit label, Part 3 table 1."""
    label = ('   1' + 'V2.01' + 'RECORD' + 'B2'.ljust(4) + str(LONGEST).rjust(10) + ' ' * 10
             + '13-MAR-2026' + ' ' * 12 + ' ' * 6 + '15/9-F-11 LWD COMPOSITE RE-ISSUE'.ljust(60))
    assert len(label) == 128
    return label.encode('ascii')


def convert(sets, frames):
    """The V1 file's sets and frames as V2 records."""
    header = sets['FILE-HEADER'][0][1]
    origin = sets['ORIGIN'][0][1]
    file_id = header['ID'][2][0].strip()

    def number(attribute):
        cursor = Cursor(attribute[2][0])
        return cursor.uvari() if attribute[0] == UVARI else int.from_bytes(cursor.data, 'big')

    def one(label, code, attribute):
        value = attribute[2][0]
        return (label, code, [text(value) if code == ASCII else ident(value)], '')

    name = (1, 0, 'DEFINING-ORIGIN')
    context = (1, 0, 'WELL')
    records = [
        (0x80, v2_set('FILE-HEADER', [((1, 0, 'FILE'), [
            ('SEQUENCE-NUMBER', ULONG, [ulong(1)], ''), ('ID', ASCII, [text(file_id)], '')])])),
        (0x80, v2_set('ORIGIN', [(name, [
            ('FILE-ID', ASCII, [text(file_id)], ''),
            one('FILE-SET-NAME', IDENT, origin['FILE-SET-NAME']),
            ('FILE-SET-NUMBER', ULONG, [ulong(number(origin['FILE-SET-NUMBER']))], ''),
            ('FILE-NUMBER', ULONG, [ulong(number(origin['FILE-NUMBER']) + 1)], ''),
            one('FILE-TYPE', IDENT, origin['FILE-TYPE']),
            ('CREATION-TIME', DTIME, [bytes([126, 0x23, 13, 9, 0, 0, 0, 0])], ''),
            ('SCHEMA-CODE', ULONG, [ulong(66)], ''),
            ('CONTEXT', OBJREF, [ident('DLIS-CONTEXT') + obname(context)], '')])])),
        (0x80, v2_set('DLIS-CONTEXT', [(context, [
            one('PRODUCT', ASCII, origin['PRODUCT']),
            one('VERSION', ASCII, origin['VERSION']),
            one('WELL-NAME', ASCII, origin['WELL-NAME']),
            one('FIELD-NAME', ASCII, origin['FIELD-NAME']),
            one('COMPANY', ASCII, origin['COMPANY']),
            one('PRODUCER-NAME', ASCII, origin['PRODUCER-NAME'])])])),
        (0x80, v2_set('PARAMETER', [((1, 0, parameter[2]), [
            ('DESCRIPTION', ASCII, [text(attributes['LONG-NAME'][2][0])], ''),
            ('VALUES', attributes['VALUES'][0],
             [text(v) if isinstance(v, str) else v for v in attributes['VALUES'][2]],
             attributes['VALUES'][1])]) for parameter, attributes in sets['PARAMETER']])),
    ]

    # A V1 channel's layout, which is what its samples are cut up by.
    layout = {}
    channels = []
    for channel, attributes in sets['CHANNEL']:
        code = attributes['REPRESENTATION-CODE'][2][0][0]
        elements = 1
        for axis in attributes['DIMENSION'][2]:
            elements *= Cursor(axis).uvari()
        layout[channel[2]] = WIDTH[code] * elements
        long_name = attributes['LONG-NAME'][2]
        channels.append(((1, 0, channel[2]), [
            ('DESCRIPTION', ASCII, [text(long_name[0])] if long_name else None, ''),
            ('REPRESENTATION-CODE', USHORT, [bytes([code])], ''),
            ('UNITS', UNITS, [text(attributes['UNITS'][2][0])], ''),
            ('DIMENSION', ULONG, [ulong(elements)], '')]))
    records.append((0x80, v2_set('CHANNEL', channels)))

    (frame, attributes), = sets['FRAME']
    members = [member[2] for member in attributes['CHANNELS'][2]]
    frame_name = (1, 0, frame[2])
    records.append((0x80, v2_set('FRAME', [(frame_name, [
        ('CHANNELS', OBNAME, [obname((1, 0, member)) for member in members], ''),
        ('FRAMES-PER-IFLR-LIMIT', ULONG, [ulong(FRAMES_PER_BLOCK)], ''),
        ('NUMBER-OF-FRAMES', ULONG, [ulong(len(frames))], '')])])))

    rows = []
    for body in frames:
        cursor = Cursor(body)
        if cursor.obname() != frame:
            raise ValueError('a data record of another frame')
        number_of = cursor.uvari()
        rows.append((number_of, [cursor.take(layout[member]) for member in members]))
        if cursor.at != len(body):
            raise ValueError('frame %d is longer than its channels' % number_of)
    for at in range(0, len(rows), FRAMES_PER_BLOCK):
        block = rows[at:at + FRAMES_PER_BLOCK]
        body = obname(frame_name) + b'\x00' + ulong(len(block))
        body += b''.join(ulong(number_of) for number_of, _ in block)
        for channel in range(len(members)):
            body += b''.join(samples[channel] for _, samples in block)
        records.append((0x00, body))
    records.append((0x00, obname(frame_name) + b'\x01'))             # end of data
    return records, rows


def main():
    with open(SOURCE, 'rb') as handle:
        data = handle.read()
    if data[4:9] != b'V1.00':
        raise ValueError('the source does not open with a V1.00 storage unit label')
    sets, frames = {}, []
    for explicit, kind, body in v1_records(data):
        if explicit:
            name, objects = v1_set(body)
            sets.setdefault(name, []).extend(objects)
        elif kind == 0:
            frames.append(body)
        else:
            raise ValueError('a data record of type %d' % kind)

    records, rows = convert(sets, frames)
    end = [(0x80, v2_set('FILE-HEADER', [((1, 0, 'END'), [
        ('SEQUENCE-NUMBER', ULONG, [ulong(2)], ''),
        ('END-OF-STORAGE-SET', 26, [b'\x01'], '')])]))]
    out = v2_label() + v2_visible_records(1, records) + v2_visible_records(2, end)

    os.makedirs(os.path.dirname(TARGET), exist_ok=True)
    with open(TARGET, 'wb') as handle:
        handle.write(out)
    print('V2 re-issue of 15/9-F-11')
    print('  source   %s  %d bytes' % (os.path.basename(SOURCE), len(data)))
    print('  target   %s  %d bytes' % (os.path.basename(TARGET), len(out)))
    print('  %d frames in blocks of %d, %d channels, %d sets'
          % (len(rows), FRAMES_PER_BLOCK, len(rows[0][1]),
             sum(1 for attributes, _ in records + end if attributes & 0x80)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

"""Write the SEG-D field records this demo reads.

Scenario: a land seismic crew in the Delaware Basin records one SEG-D field
record per vibroseis sweep point and hands each day's records to the QC desk
before they go to the processing centre. Three days of records are written
here:

  11 March   fr_1041 to fr_1043   rev 1, the crew's main recording truck
  12 March   fr_1044 to fr_1046   rev 1, plus fr_1045 from the second truck,
                                  which writes rev 2
  13 March   fr_1047, fr_1048     rev 3, from the nodal system the crew moved
                                  to that morning

Two of the records carry the faults a QC desk exists to find:

  - fr_1044 recorded 18 channels instead of 24, because a receiver line was
    disconnected part way through the swath;
  - fr_1045 came off the second truck, which was still configured for a 2 ms
    sample interval and channel set 2 while every other record is 4 ms on
    channel set 1.

Everything is written from a literal description, so the counts the demo
asserts are known before any reader sees the bytes, and `compute_proofs.py`
decodes the files with a reader of its own. Deterministic: rerunning produces
byte identical files.

    python generate_data.py

# The layout, as the SEG-D standard defines it

Every header is binary-coded decimal unless a field is marked binary, which
is the detail that catches every first implementation: the byte 0x25 is the
number 25.

General header block 1, 32 bytes, all three revisions:

  nibbles 0-3     file number
  nibbles 4-7     format code; 8058 is 32-bit IEEE float, 8036 is 24-bit
                  two's complement integer
  byte 12, high   additional general header blocks (0 for rev 1, 1 for rev 2,
                  2 for rev 3)
  nibbles 23-25   day of year
  byte 23         base scan interval, BINARY, in sixteenths of a millisecond
  byte 26, high   record type (8, a normal record)
  nibbles 51-53   record length, in TENTHS of 1.024 seconds: 020 is 2.048 s
  nibbles 54-55   scan types per record
  nibbles 56-57   channel sets per scan type

The record length starts in byte 26's LOW nibble, below the record type, and
counts tenths: both are corrections made to the reader on 2026-09-03, and
this demo's first generator had them wrong in a way that happened to cancel.
It also wrote 16-bit integers under format code 8048, which is the 4-byte IBM
float. Rewritten here against the standard.

General header block 2 (rev 2 and rev 3) carries the revision in bytes 11 and
12. General header block 3 (rev 3) carries the header size, in bytes, at
bytes 25 to 28.

A rev 3 record opens with a 128-byte ASCII storage unit label, and its
channel set descriptor is 96 bytes: scan type (BCD) in byte 1, channel set
number at bytes 2-3, the sample count at bytes 13-16, the channel count at
21-23 and the sample interval in microseconds at 24-26, all binary, and the
number of trace header extensions at byte 28. Rev 1 and rev 2 descriptors are
32 bytes and state none of that: their geometry is the general header's
record length and base scan interval, one for the whole record.

Every trace is a 20-byte demultiplexed header (file number, scan type,
channel set and trace number in BCD; the count of 32-byte trace header
extensions at byte 10), the extensions, then the samples. The nodal system
writes one extension on fr_1047 and two on fr_1048; this demo leaves their
contents zero, and a reader has to skip them by count.
"""
import math
import os
import struct
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, 'data', 'landing')

GENERAL_HEADER_BYTES = 32
CHANNEL_SET_BYTES_REV12 = 32
CHANNEL_SET_BYTES_REV3 = 96
STORAGE_UNIT_LABEL_BYTES = 128
TRACE_HEADER_BYTES = 20
TRACE_HEADER_EXTENSION_BYTES = 32

FORMAT_IEEE32 = 8058
FORMAT_INT24 = 8036
RECORD_TYPE_NORMAL = 8

# (acquisition date, day of year, file number, revision, traces, samples,
#  interval us, scan type, channel set, trace header extensions, note)
RECORDS = [
    ('2026-03-11', 70, 1041, 1, 24, 512, 4000, 1, 1, 0, 'nominal swath, 24 live channels'),
    ('2026-03-11', 70, 1042, 1, 24, 512, 4000, 1, 1, 0, 'nominal swath, 24 live channels'),
    ('2026-03-11', 70, 1043, 1, 24, 512, 4000, 1, 1, 0, 'nominal swath, 24 live channels'),
    ('2026-03-12', 71, 1044, 1, 18, 512, 4000, 1, 1, 0, 'receiver line 3 down: 18 channels'),
    ('2026-03-12', 71, 1045, 2, 24, 1024, 2000, 1, 2, 0, 'second truck, rev 2, 2 ms, channel set 2'),
    ('2026-03-12', 71, 1046, 1, 24, 512, 4000, 1, 1, 0, 'nominal swath, 24 live channels'),
    ('2026-03-13', 72, 1047, 3, 24, 512, 4000, 1, 1, 1, 'nodal system, rev 3, one extension'),
    ('2026-03-13', 72, 1048, 3, 24, 512, 4000, 1, 1, 2, 'nodal system, rev 3, two extensions'),
]


class Rng:
    """A linear congruential generator, so regeneration is byte identical."""

    def __init__(self, seed):
        self.state = seed & 0xFFFFFFFF

    def next(self):
        self.state = (1103515245 * self.state + 12345) & 0x7FFFFFFF
        return self.state

    def uniform(self, low, high):
        return low + (high - low) * (self.next() / 0x7FFFFFFF)


def set_bcd(buffer, start_nibble, value, digits):
    """Write `digits` binary-coded-decimal digits from a nibble index.

    Nibble n is the high half of byte n // 2 when n is even and the low half
    when it is odd.
    """
    text = str(int(value)).rjust(digits, '0')[-digits:]
    for offset, character in enumerate(text):
        nibble = start_nibble + offset
        index = nibble // 2
        digit = int(character)
        if nibble % 2 == 0:
            buffer[index] = (buffer[index] & 0x0F) | (digit << 4)
        else:
            buffer[index] = (buffer[index] & 0xF0) | digit


def set_binary(buffer, start_byte, value, width):
    buffer[start_byte:start_byte + width] = int(value).to_bytes(width, 'big')


def general_header_1(file_number, revision, samples, interval_us, day_of_year, sample_format):
    block = bytearray(GENERAL_HEADER_BYTES)
    set_bcd(block, 0, file_number, 4)
    set_bcd(block, 4, sample_format, 4)
    set_bcd(block, 20, 26, 2)                          # year, last two digits
    extra_blocks = {1: 0, 2: 1, 3: 2}[revision]
    block[11] = extra_blocks << 4
    set_bcd(block, 23, day_of_year, 3)
    set_bcd(block, 26, 14, 2)                          # hour
    set_bcd(block, 28, 5, 2)                           # minute
    block[22] = interval_us * 16 // 1000               # base scan interval
    record_length_us = samples * interval_us
    tenths = record_length_us // 102_400
    assert tenths * 102_400 == record_length_us, 'record length is not whole tenths'
    set_bcd(block, 50, RECORD_TYPE_NORMAL, 1)
    set_bcd(block, 51, tenths, 3)
    set_bcd(block, 54, 1, 2)                           # one scan type
    set_bcd(block, 56, 1, 2)                           # one channel set per scan type
    return block


def general_header_2(revision):
    block = bytearray(GENERAL_HEADER_BYTES)
    block[10] = revision
    block[11] = 0
    block[31] = 2                                      # general header block number
    return block


def general_header_3(header_bytes):
    block = bytearray(GENERAL_HEADER_BYTES)
    set_binary(block, 24, header_bytes, 4)
    block[31] = 3                                      # general header block number
    return block


def storage_unit_label():
    label = ('   1' + 'SD3.0' + 'RECORD' + '    0').ljust(STORAGE_UNIT_LABEL_BYTES)
    return label.encode('ascii')


def channel_set_rev12():
    return bytearray(CHANNEL_SET_BYTES_REV12)


def channel_set_rev3(scan_type, channel_set, samples, channels, interval_us, extensions):
    block = bytearray(CHANNEL_SET_BYTES_REV3)
    set_bcd(block, 0, scan_type, 2)
    set_binary(block, 1, channel_set, 2)
    set_binary(block, 12, samples, 4)
    set_binary(block, 20, channels, 3)
    set_binary(block, 23, interval_us, 3)
    block[27] = extensions
    return block


def trace_samples(rng, trace, samples, interval_us):
    """A vibroseis correlated trace: a decaying wavelet at the first break,
    whose arrival walks out with offset, plus low-level ambient noise. Time
    is in milliseconds so a 2 ms and a 4 ms record see the same wavelet."""
    first_break_ms = 160 + trace * 12
    values = []
    for sample in range(samples):
        t = sample * interval_us / 1000.0 - first_break_ms
        amplitude = rng.uniform(-40, 40)
        if t >= 0:
            amplitude += math.sin(2 * math.pi * t / 72.0) * math.exp(-t / 360.0) * 9000
        values.append(amplitude)
    return values


def encode(values, sample_format):
    if sample_format == FORMAT_IEEE32:
        return struct.pack('>%df' % len(values), *values)
    out = bytearray()
    for value in values:
        out += (int(round(value)) & 0xFFFFFF).to_bytes(3, 'big')
    return bytes(out)


def field_record(file_number, revision, traces, samples, interval_us, scan_type,
                 channel_set, extensions, day_of_year, seed):
    sample_format = FORMAT_INT24 if revision == 3 else FORMAT_IEEE32
    data = bytearray()
    if revision == 3:
        data += storage_unit_label()
    data += general_header_1(file_number, revision, samples, interval_us, day_of_year, sample_format)
    if revision >= 2:
        data += general_header_2(revision)
    if revision == 3:
        header_bytes = 3 * GENERAL_HEADER_BYTES + CHANNEL_SET_BYTES_REV3
        data += general_header_3(header_bytes)
        data += channel_set_rev3(scan_type, channel_set, samples, traces, interval_us, extensions)
    else:
        data += channel_set_rev12()

    rng = Rng(seed)
    for trace in range(traces):
        header = bytearray(TRACE_HEADER_BYTES)
        set_bcd(header, 0, file_number, 4)
        set_bcd(header, 4, scan_type, 2)
        set_bcd(header, 6, channel_set, 2)
        set_bcd(header, 8, trace + 1, 4)
        header[9] = extensions
        data += header
        data += bytes(TRACE_HEADER_EXTENSION_BYTES * extensions)
        data += encode(trace_samples(rng, trace, samples, interval_us), sample_format)
    return bytes(data)


def main():
    os.makedirs(DATA, exist_ok=True)
    total_traces = 0
    for (day, day_of_year, number, revision, traces, samples, interval_us, scan_type,
         channel_set, extensions, note) in RECORDS:
        payload = field_record(number, revision, traces, samples, interval_us, scan_type,
                               channel_set, extensions, day_of_year, seed=number * 7)
        name = '%s_fr_%d.segd' % (day, number)
        with open(os.path.join(DATA, name), 'wb') as handle:
            handle.write(payload)
        total_traces += traces
        print('  %-28s %8d bytes  rev %d  %3d traces  %4d samples @ %d us  (%s)'
              % (name, len(payload), revision, traces, samples, interval_us, note))
    print()
    print('  %d field records, %d traces in total' % (len(RECORDS), total_traces))
    return 0


if __name__ == '__main__':
    sys.exit(main())

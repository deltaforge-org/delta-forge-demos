"""Write the base and monitor navigation this demo reads.

Scenario: a 4D survey measures how a reservoir changed between two surveys
shot along the same lines, and the difference is only meaningful where the
sources fired in the same place both times. The team audits source
positioning repeatability on preplot line 1001 of the Hild West field:

  14 June 1998   the base survey, delivered in UKOOA P1/90
  3 August 2026  the monitor survey, delivered in IOGP P1/11

Deterministic: rerunning produces byte identical files.

    python generate_data.py

# Two dialects of one format, and what differs between them

  - P1/90 is a fixed-width card image: the column a character sits in is its
    meaning. Latitude and longitude are PACKED, `DDMMSS.SSH`, with the degrees
    right justified.
  - P1/11 is comma separated, with `HC` and `H1` header records, and its
    latitude and longitude are DECIMAL degrees. Fed through the packed parser,
    61.26034871 would read as 61 degrees 26 minutes and 3.4871 seconds and
    still look like a place.
  - The record identifier is `S` in one and `S1` in the other.

The monitor also carries a `P1` record every ten shots for the vessel's
navigation reference point, a positioning object the card image has no field
to name.

Both surveys aim at the same preplot: shot points 1001 to 1040, 25 m apart
on a bearing of 30 degrees, in WGS 84 / UTM zone 31N. The base fired within a
few metres of preplot; so did the monitor, except for shot points 1021 to 1025,
where a crosscurrent pushed the source 14 to 20 m off line.

Geographic coordinates are computed from the grid ones with the transverse
Mercator inverse (Krueger series), so the two agree in both files.
"""
import math
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')
CRLF = chr(13) + chr(10)
LF = chr(10)

# WGS 84 and UTM zone 31N.
A = 6378137.0
F = 1 / 298.257223563
K0 = 0.9996
LON0 = math.radians(3.0)
FALSE_EASTING = 500000.0

SP_FIRST, SP_LAST = 1001, 1040
START_E, START_N = 455000.0, 6790000.0
SP_INTERVAL = 25.0
BEARING = math.radians(30.0)


def utm_to_geographic(easting, northing):
    """Transverse Mercator inverse, Krueger series to n^4 (sub-millimetre)."""
    n = F / (2 - F)
    a_hat = A / (1 + n) * (1 + n ** 2 / 4 + n ** 4 / 64)
    beta = [
        n / 2 - 2 * n ** 2 / 3 + 37 * n ** 3 / 96 - n ** 4 / 360,
        n ** 2 / 48 + n ** 3 / 15 - 437 * n ** 4 / 1440,
        17 * n ** 3 / 480 - 37 * n ** 4 / 840,
        4397 * n ** 4 / 161280,
    ]
    delta = [
        2 * n - 2 * n ** 2 / 3 - 2 * n ** 3 + 116 * n ** 4 / 45,
        7 * n ** 2 / 3 - 8 * n ** 3 / 5 - 227 * n ** 4 / 45,
        56 * n ** 3 / 15 - 136 * n ** 4 / 35,
        4279 * n ** 4 / 630,
    ]
    xi = northing / (K0 * a_hat)
    eta = (easting - FALSE_EASTING) / (K0 * a_hat)
    xi_p = xi - sum(b * math.sin(2 * (j + 1) * xi) * math.cosh(2 * (j + 1) * eta) for j, b in enumerate(beta))
    eta_p = eta - sum(b * math.cos(2 * (j + 1) * xi) * math.sinh(2 * (j + 1) * eta) for j, b in enumerate(beta))
    chi = math.asin(math.sin(xi_p) / math.cosh(eta_p))
    lat = chi + sum(d * math.sin(2 * (j + 1) * chi) for j, d in enumerate(delta))
    lon = LON0 + math.atan2(math.sinh(eta_p), math.cos(xi_p))
    return math.degrees(lat), math.degrees(lon)


def preplot(sp):
    along = (sp - SP_FIRST) * SP_INTERVAL
    return START_E + along * math.sin(BEARING), START_N + along * math.cos(BEARING)


def wobble(sp, salt, size):
    """A deterministic offset in metres, within +/- size."""
    return size * math.sin(sp * 1.7 + salt) * math.cos(sp * 0.37 + 2 * salt)


def base_position(sp):
    e, n = preplot(sp)
    return round(e + wobble(sp, 0.3, 2.5), 1), round(n + wobble(sp, 1.1, 2.5), 1)


def monitor_position(sp):
    e, n = preplot(sp)
    e += wobble(sp, 2.2, 3.0)
    n += wobble(sp, 0.7, 3.0)
    if 1021 <= sp <= 1025:
        # Crosscurrent: pushed off line to the south-east, perpendicular to
        # the 30 degree line, by 14 to 20 m.
        push = 14.0 + 1.5 * (sp - 1021)
        e += push * math.cos(BEARING)
        n -= push * math.sin(BEARING)
    return round(e, 2), round(n, 2)


def packed(value, is_latitude):
    hemisphere = ('N' if value >= 0 else 'S') if is_latitude else ('E' if value >= 0 else 'W')
    value = abs(value)
    degrees = int(value)
    minutes_f = (value - degrees) * 60
    minutes = int(minutes_f)
    seconds = round((minutes_f - minutes) * 60, 2)
    if seconds >= 60.0:
        seconds -= 60.0
        minutes += 1
    if minutes >= 60:
        minutes -= 60
        degrees += 1
    width = 2 if is_latitude else 3
    text = '%*d%02d%05.2f%s' % (width, degrees, minutes, seconds, hemisphere)
    return text


def base_file():
    header = [
        'H0100 SURVEY AREA               HILD WEST 3D BASE                                ',
        'H0101 GENERAL SURVEY DETAILS    MARINE 3D, SINGLE VESSEL, DUAL SOURCE            ',
        'H0102 VESSEL DETAILS            MV SEISMIC PIONEER                    1          ',
        'H0200 DATE OF SURVEY            140698                                           ',
        'H0500 CLIENT                    HILD WEST LICENCE GROUP                          ',
        'H0600 GEOPHYSICAL CONTRACTOR    NORTH SEA SEISMIC                                ',
        'H1400 GEODETIC DATUM AS SURVEYEDWGS 84                                           ',
        'H1500 GEODETIC DATUM AS PLOTTED WGS 84                                           ',
        'H1700 VERTICAL DATUM            LAT                                              ',
        'H1800 PROJECTION                UTM ZONE 31N                                     ',
        'H2600 LINE HW98-1001 SOURCE POSITIONS SHOT POINTS 1001 TO 1040                   ',
    ]
    records = []
    for index, sp in enumerate(range(SP_FIRST, SP_LAST + 1)):
        e, n = base_position(sp)
        lat, lon = utm_to_geographic(e, n)
        depth = 108.0 + 0.3 * index
        seconds = 13 * 3600 + 20 * 60 + index * 10
        hh, mm, ss = seconds // 3600, seconds % 3600 // 60, seconds % 60
        record = 'S%-12s   11 %6d%s%s%9.1f%9.1f%6.1f%3d%02d%02d%02d' % (
            'HW98-1001', sp, packed(lat, True), packed(lon, False), e, n, depth, 165, hh, mm, ss)
        assert len(record) == 79, (len(record), record)
        records.append(record + ' ')
    return (CRLF.join(header + records) + CRLF).encode('ascii')


def decimal(value):
    return '%.8f' % value


def monitor_file():
    lines = [
        'HC,0,0,0,Format Identification,P1/11,1.0',
        'HC,1,2,0,Time Reference System,1,1,0.0,UTC,0,,5',
        'HC,1,3,0,CRS Number/EPSG Code/Name/Source,1,32631,WGS 84 / UTM zone 31N,7.6,2010:11:02,EPSG,EPSG_v7_6.mdb',
        'HC,1,3,0,CRS Number/EPSG Code/Name/Source,2,4326,WGS 84,7.6,2010:11:02,EPSG,EPSG_v7_6.mdb',
        'H1,0,2,0,File Contents Attributes,1,1',
        'H1,1,0,0,Position Record Type Definition,1,4,2,5,1,1,0',
    ]
    for index, sp in enumerate(range(SP_FIRST, SP_LAST + 1)):
        e, n = monitor_position(sp)
        lat, lon = utm_to_geographic(e, n)
        seconds = 14 * 3600 + 5 * 60 + index * 10
        hh, mm, ss = seconds // 3600, seconds % 3600 // 60, seconds % 60
        stamp = '2026:215:%02d:%02d:%04.1f' % (hh, mm, ss)
        lines.append('S1,0,HW26M-1001,,%d,,1,%s,3,SRC1,1,,%.2f,%.2f,,%s,%s,,%s,%s,,2.1,1.1,152.0,1.2,,'
                     % (sp, stamp, e, n, decimal(lat), decimal(lon), decimal(lat), decimal(lon)))
        if (sp - SP_FIRST) % 10 == 0:
            # The vessel's navigation reference point, 180 m ahead of the
            # source along the line.
            ve = e + 180.0 * math.sin(BEARING)
            vn = n + 180.0 * math.cos(BEARING)
            vlat, vlon = utm_to_geographic(ve, vn)
            lines.append('P1,0,HW26M-1001,,%d,,1,%s,1,NRP,1,,%.2f,%.2f,,%s,%s,,%s,%s,,2.0,1.0,150.0,1.1,,'
                         % (sp, stamp, ve, vn, decimal(vlat), decimal(vlon), decimal(vlat), decimal(vlon)))
    return (LF.join(lines) + LF).encode('ascii')


FILES = [
    ('1998-06-14_hw98_base_1001.p190', base_file),
    ('2026-08-03_hw26m_monitor_1001.p111', monitor_file),
]


def main():
    os.makedirs(LANDING, exist_ok=True)
    print('Navigation for p111-4d-source-repeatability')
    for name, build in FILES:
        payload = build()
        with open(os.path.join(LANDING, name), 'wb') as handle:
            handle.write(payload)
        print('  %-38s %6d bytes' % (name, len(payload)))
    return 0


if __name__ == '__main__':
    sys.exit(main())

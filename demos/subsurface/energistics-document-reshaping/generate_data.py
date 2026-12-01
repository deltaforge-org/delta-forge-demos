"""Write documents that are not shaped as the profiles of their formats expect.

    python generate_data.py

The wells are invented. The elements are WITSML 1.4.1.1's and PRODML's, and the GeoJSON is RFC 7946's inside
the envelope a web service put it in.
"""
import json
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data')
WITSML = 'http://www.witsml.org/schemas/1series'
PRODML = 'http://www.prodml.org/schemas/1series'
PARTS = [('bit', 0.3112, 0.25, 92.0), ('rotary steerable', 0.2413, 7.6, 260.5), ('MWD', 0.2096, 9.4, 224.0),
         ('drill collar', 0.2096, 27.9, 219.5), ('heavy weight drill pipe', 0.127, 55.8, 73.4), ('drill pipe', 0.127, 2890.0, 29.0)]


def save(name, text):
    path = os.path.join(OUT, *name.split('/'))
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, 'w', encoding='utf-8', newline='\n') as f:
        f.write(text)
    print(name, len(text.encode('utf-8')))


def tubulars():
    out = ['<?xml version="1.0" encoding="UTF-8"?>', '<tubulars xmlns="%s" version="1.4.1.1">' % WITSML]
    for n, (well, count) in enumerate([('NH-21', 6), ('NH-22', 5), ('NH-30', 4)]):
        out += ['  <tubular uidWell="w-%s" uidWellbore="wb-%d" uid="t-%d">' % (well, n + 1, n + 1), '    <nameWell>%s</nameWell>' % well,
                '    <name>BHA %d</name>' % (4 + n), '    <typeTubularAssy>drilling</typeTubularAssy>']
        for k, (kind, od, length, weight) in enumerate(PARTS[:count]):
            out += ['    <tubularComponent uid="c-%d-%d">' % (n + 1, k + 1), '      <typeTubularComp>%s</typeTubularComp>' % kind,
                    '      <sequence>%d</sequence>' % (k + 1), '      <od uom="m">%.4f</od>' % od,
                    '      <len uom="m">%.2f</len>' % (length + 1.5 * n), '      <wtPerLen uom="kg/m">%.1f</wtPerLen>' % weight,
                    '    </tubularComponent>']
        out += ['  </tubular>']
    save('tubulars/2026-06-11_bha.xml', '\n'.join(out + ['</tubulars>', '']))


def mudlog():
    out = ['<?xml version="1.0" encoding="UTF-8"?>', '<mudLogs xmlns="%s" version="1.4.1.1">' % WITSML,
           '  <mudLog uidWell="w-NH-21" uidWellbore="wb-1" uid="ml-1">', '    <nameWell>NH-21</nameWell>', '    <name>Mud log 12 1/4 in</name>']
    rocks = [('claystone', 80, 'soft, grey'), ('sandstone', 20, 'fine, "clean" & loose'), ('limestone', 10, 'hard, white < buff')]
    for n in range(12):
        out += ['    <geologyInterval uid="gi-%02d">' % n, '      <typeLithology>cuttings</typeLithology>',
                '      <mdTop uom="m">%.1f</mdTop>' % (1500 + 10 * n), '      <mdBottom uom="m">%.1f</mdBottom>' % (1510 + 10 * n)]
        for k in range(1 + n % 3):
            kind, share, text = rocks[k]
            text = text.replace('&', '&amp;').replace('<', '&lt;')
            out += ['      <lithology uid="l-%02d-%d">' % (n, k), '        <type>%s</type>' % kind,
                    '        <lithPc uom="%%">%d</lithPc>' % share, '        <description>%s</description>' % text, '      </lithology>']
        out += ['    </geologyInterval>']
    save('mudlogs/2026-06-12_mudlog.xml', '\n'.join(out + ['  </mudLog>', '</mudLogs>', '']))


def wells():
    """A vendor's own envelope: the objects are two levels below a root that names neither of them."""
    out = ['<?xml version="1.0" encoding="UTF-8"?>', '<export xmlns="%s" made="2026-06-13">' % PRODML, '  <batch no="7">']
    for n in range(10):
        out += ['    <testResult uid="tr-%02d">' % n, '      <well>NH-%d</well>' % (21 + n % 3), '      <choke uom="mm">%.1f</choke>' % (12 + 4 * (n % 4)),
                '      <oilRate uom="m3/d">%.1f</oilRate>' % (310.5 + 24.0 * n), '      <waterRate uom="m3/d">%.1f</waterRate>' % (40.0 + 7.5 * n),
                '    </testResult>']
    save('tests/2026-06-13_welltests.xml', '\n'.join(out + ['  </batch>', '</export>', '']))


def features():
    made = []
    for n in range(9):
        made.append({'type': 'Feature', 'id': 'P%d' % n, 'geometry': {'type': 'Point', 'coordinates': [2.1 + 0.05 * n, 61.2 + 0.02 * (n % 4)]},
                     'properties': {'name': 'Platform %s' % 'ABCDEFGHI'[n], 'depth_m': 110.5 + 3 * n, 'tags': ['manned', 'oil'][: 1 + n % 2]}})
    document = {'service': {'name': 'installations', 'version': 3}, 'payload': {'type': 'FeatureCollection', 'features': made}}
    save('installations/2026-06-14_installations.geojson', json.dumps(document, indent=1) + '\n')


def main():
    tubulars()
    mudlog()
    wells()
    features()


main()

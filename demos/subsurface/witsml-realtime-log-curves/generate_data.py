"""Write the log feeds of three drilling contractors as WITSML 1.3.1.1, 1.4.1.1 and 2.1.

    python generate_data.py

The wells are invented. The 1.4.1.1 feed lists its values in another order than it declares its
curves, as two of the logs published with the PDS WITSML reference server do, and one row of it
was torn on the way.
"""
import json
import math
import os

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, 'data', 'landing')


def step(well, i):
    depth = {'A': 1500.0, 'B': 2100.0, 'C': 2800.0}[well] + i * 0.5
    seed = ord(well)
    rop = round(18.0 + 9.0 * math.sin((i + seed) / 7.0), 2)
    wob = round(9.5 + 0.1 * ((i * 3 + seed) % 40), 1)
    torque = round(14.0 + 5.0 * math.cos((i + seed) / 5.0), 2)
    gas = round(0.8 + 0.05 * ((i * 11 + seed) % 30), 2)
    return depth, rop, wob, torque, gas


def v131(rows):
    info = [('DEPT', 'm'), ('ROP', 'm/h'), ('WOB', 'kkgf'), ('GAS', '%')]
    out = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<logs xmlns="http://www.witsml.org/schemas/131" version="1.3.1.1">',
           '  <log uidWell="W-A" uidWellbore="WB-A1" uid="LOG-A">',
           '    <nameWell>6407/1-A-12 H</nameWell><nameWellbore>A-12 HT2</nameWellbore><name>Drilling mechanics</name>',
           '    <indexType>measured depth</indexType><indexCurve columnIndex="1">DEPT</indexCurve>',
           '    <nullValue>-999.25</nullValue>']
    for n, (mnemonic, unit) in enumerate(info, 1):
        out.append('    <logCurveInfo uid="c%d"><mnemonic>%s</mnemonic><unit>%s</unit><columnIndex>%d</columnIndex>'
                   '<typeLogData>double</typeLogData></logCurveInfo>' % (n, mnemonic, unit, n))
    out.append('    <logData>')
    for i in range(rows):
        depth, rop, wob, torque, gas = step('A', i)
        # The gas trap was bypassed for ten steps.
        out.append('      <data>%.1f,%g,%g,%s</data>' % (depth, rop, wob, '-999.25' if 30 <= i < 40 else '%g' % gas))
    return out + ['    </logData>', '  </log>', '</logs>']


def v1411(rows):
    out = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<logs xmlns="http://www.witsml.org/schemas/1series" version="1.4.1.1">',
           '  <log uidWell="W-B" uidWellbore="WB-B1" uid="LOG-B">',
           '    <nameWell>6407/1-B-4 &amp; B-4 A</nameWell><nameWellbore>B-4 A</nameWellbore><name>Drilling mechanics</name>',
           '    <dataDelimiter>;</dataDelimiter>',
           '    <indexType>measured depth</indexType><indexCurve>DEPT</indexCurve><nullValue>-999.25</nullValue>']
    # Declared with the depth last, listed with the depth first.
    for n, (mnemonic, unit, null) in enumerate([('ROP', 'm/h', None), ('TQ', 'kN.m', '-1'), ('GAS', '%', None),
                                                ('WOB', 'kkgf', None), ('DEPT', 'm', None)], 1):
        out.append('    <logCurveInfo uid="%s"><mnemonic>%s</mnemonic><unit>%s</unit>%s<typeLogData>double</typeLogData>'
                   '</logCurveInfo>' % (mnemonic, mnemonic, unit, '<nullValue>%s</nullValue>' % null if null else ''))
    out += ['    <logData><mnemonicList>DEPT,TQ,ROP,WOB,GAS</mnemonicList><unitList>m,kN.m,m/h,kkgf,%</unitList>']
    for i in range(rows):
        depth, rop, wob, torque, gas = step('B', i)
        values = ['%.1f' % depth, '-1' if i % 25 == 3 else '%g' % torque, '%g' % rop, '%g' % wob, '%g' % gas]
        if i == 57:
            values = values[:3]
        out.append('      <data>%s</data>' % ';'.join(values))
    return out + ['    </logData>', '  </log>', '</logs>']


def v21(rows):
    data = []
    for i in range(rows):
        depth, rop, wob, torque, gas = step('C', i)
        data.append([[depth], [rop, None if i % 20 == 11 else wob, torque, gas]])
    channel = lambda uid, mnemonic, unit: [
        '    <Channel uuid="%s" schemaVersion="2.1">' % uid,
        '      <Citation><Title>%s</Title><Originator>rig</Originator><Creation>2026-06-03T00:00:00Z</Creation>'
        '<Format>demo</Format></Citation>' % mnemonic,
        '      <Mnemonic>%s</Mnemonic><DataKind>double</DataKind><Uom>%s</Uom>' % (mnemonic, unit), '    </Channel>']
    out = ['<?xml version="1.0" encoding="UTF-8"?>',
           '<Log xmlns="http://www.energistics.org/energyml/data/witsmlv2" '
           'xmlns:eml="http://www.energistics.org/energyml/data/commonv2" uuid="b1f0a1de-0000-4000-8000-00000000c001" '
           'schemaVersion="2.1">',
           '  <Citation><Title>Drilling mechanics</Title><Originator>rig</Originator>'
           '<Creation>2026-06-03T00:00:00Z</Creation><Format>demo</Format></Citation>',
           '  <Wellbore><Title>C-9 AY1</Title></Wellbore>',
           '  <ChannelSet uuid="b1f0a1de-0000-4000-8000-00000000c002" schemaVersion="2.1">',
           '    <Index><IndexKind>measured depth</IndexKind><Mnemonic>DEPT</Mnemonic><Uom>m</Uom></Index>']
    for uid, (mnemonic, unit) in enumerate([('ROP', 'm/h'), ('WOB', 'kkgf'), ('TQ', 'kN.m'), ('GAS', '%')], 1):
        out += channel('b1f0a1de-0000-4000-8000-00000000d00%d' % uid, mnemonic, unit)
    out += ['    <Data><Data>%s</Data></Data>' % json.dumps(data, separators=(',', ':'))]
    return out + ['  </ChannelSet>', '</Log>']


def main():
    os.makedirs(OUT, exist_ok=True)
    for name, lines in [('2026-06-01_A-12_mechanics.xml', v131(160)), ('2026-06-02_B-4_mechanics.xml', v1411(140)),
                        ('2026-06-03_C-9_mechanics.xml', v21(120))]:
        body = '\n'.join(lines) + '\n'
        with open(os.path.join(OUT, name), 'w', encoding='utf-8', newline='\n') as f:
            f.write(body)
        print(name, len(body))


main()

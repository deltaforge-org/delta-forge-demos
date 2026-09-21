"""Recompute every asserted value by reading the generated decks back.

This is a SECOND reader, written from the ECLIPSE input grammar rather than
from the engine's `deck.rs`, and it parses the bytes on disk rather than
calling into `generate_data.py`. A proof computed from the formulas that wrote
the files would only prove the formulas agree with themselves.

The grammar, as the simulator reads its own input:

  - A keyword is alone on its line, at column 1, one to eight characters,
    uppercase letters, digits and underscores, and the line holds no `/`.
  - A record is items up to a `/`, across as many lines as it takes.
  - `--` comments to end of line outside quotes; after a `/` the rest of the
    line is ignored whatever it says.
  - `n*v` is n copies of v, `n*` is n defaulted items. Kept compressed here:
    one row per written item, with its repeat count.
  - A multi-record keyword ends at a bare `/`; a single-record one ends at the
    next keyword. Either way the next keyword line closes whatever was open.
  - A keyword with no items at all, including one whose only record is empty,
    is reported as one marker row with record and item index -1.
  - TITLE's data is the next non-blank line, whole.
  - INCLUDE names a file resolved beside the file that names it.
  - END stops the deck.

Standard library only. Run from this directory:

    python compute_proofs.py
"""
import os
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, 'data', 'landing')

REV_A = '2026-03-02_nordland_rev_a.DATA'
REV_B = '2026-03-09_nordland_rev_b.DATA'
SECTIONS = {'RUNSPEC', 'GRID', 'EDIT', 'PROPS', 'REGIONS', 'SOLUTION', 'SUMMARY', 'SCHEDULE'}


def split_line(raw):
    """Tokens, whether a slash closed the line, whether it starts at column 1."""
    tokens = []
    current = ''
    closed = False
    i = 0
    while i < len(raw):
        ch = raw[i]
        if ch in "'\"":
            end = raw.find(ch, i + 1)
            if end < 0:
                end = len(raw)
            tokens.append(raw[i + 1:end])
            current = ''
            i = end + 1
            continue
        if raw.startswith('--', i):
            break
        if ch == '/':
            if current:
                tokens.append(current)
            current = ''
            closed = True
            break
        if ch in ' \t,\r':
            if current:
                tokens.append(current)
            current = ''
        else:
            current += ch
        i += 1
    if current and not closed:
        tokens.append(current)
    column_one = bool(raw) and raw[0] not in ' \t'
    return tokens, closed, column_one


def looks_like_keyword(tokens, closed, column_one):
    if not column_one or closed or len(tokens) != 1:
        return False
    word = tokens[0]
    if not 1 <= len(word) <= 8 or not ('A' <= word[0] <= 'Z'):
        return False
    return all(c.isdigit() or c == '_' or 'A' <= c <= 'Z' for c in word)


def to_number(text):
    try:
        return float(text)
    except ValueError:
        return None


def read_deck(path):
    """The deck as long-form rows, following INCLUDE."""
    rows = []
    occurrences = {}
    state = {'section': None, 'keyword': None, 'finished': False}

    def open_keyword(name, section, line):
        occurrences[name] = occurrences.get(name, -1) + 1
        state['keyword'] = {
            'name': name, 'section': section, 'occurrence': occurrences[name],
            'records': 0, 'items': 0, 'pending': [], 'line': line,
            'title_done': False,
        }

    def close_keyword(file_name):
        kw = state['keyword']
        if kw is not None and kw['items'] == 0:
            rows.append(dict(section=kw['section'], keyword=kw['name'],
                             occurrence=kw['occurrence'], record_index=-1,
                             item_index=-1, text=None, value=None, repeat=1,
                             is_default=False, file=file_name))
        state['keyword'] = None

    def add_record(tokens, file_name):
        kw = state['keyword']
        record = kw['records']
        kw['records'] += 1
        for index, token in enumerate(tokens):
            repeat, text = 1, token
            if '*' in token:
                count, rest = token.split('*', 1)
                if count.isdigit():
                    repeat, text = max(int(count), 1), (rest or None)
                elif token == '*':
                    text = None
            kw['items'] += 1
            rows.append(dict(section=kw['section'], keyword=kw['name'],
                             occurrence=kw['occurrence'], record_index=record,
                             item_index=index, text=text,
                             value=None if text is None else to_number(text),
                             repeat=repeat, is_default=text is None,
                             file=file_name))

    def walk(file_path):
        file_name = os.path.relpath(file_path, LANDING).replace(os.sep, '/')
        with open(file_path, 'rb') as handle:
            lines = handle.read().decode('ascii').split('\n')
        for raw in lines:
            if state['finished']:
                return
            raw = raw.rstrip('\r')
            tokens, closed, column_one = split_line(raw)
            if not tokens and not closed:
                continue
            kw = state['keyword']

            if kw is not None and kw['name'] == 'TITLE' and kw['records'] == 0 and tokens:
                add_record([raw.strip()], file_name)
                close_keyword(file_name)
                continue

            if looks_like_keyword(tokens, closed, column_one) and (kw is None or not kw['pending']):
                close_keyword(file_name)
                name = tokens[0]
                if name == 'END':
                    state['finished'] = True
                    return
                if name in SECTIONS:
                    state['section'] = name
                open_keyword(name, state['section'], 0)
                continue

            if kw is None:
                continue
            kw['pending'].extend(tokens)
            if not closed:
                continue
            record = kw['pending']
            kw['pending'] = []
            if not record and kw['records'] > 0:
                close_keyword(file_name)
                continue
            if kw['name'] == 'INCLUDE':
                add_record(record, file_name)
                close_keyword(file_name)
                walk(os.path.join(os.path.dirname(file_path), *record[0].split('/')))
                continue
            add_record(record, file_name)
        # A file boundary closes whatever keyword was open.
        close_keyword(file_name)

    walk(path)
    return rows


def pivot(rows, keyword, file_suffix=None):
    """One dict per record of `keyword`: item index to row."""
    records = {}
    for r in rows:
        if r['keyword'] != keyword or r['record_index'] < 0:
            continue
        if file_suffix and not r['file'].endswith(file_suffix):
            continue
        records.setdefault((r['occurrence'], r['record_index']), {})[r['item_index']] = r
    return [records[k] for k in sorted(records)]


def show(label, value):
    print('  %-62s %s' % (label, value))


def main():
    decks = {REV_A: read_deck(os.path.join(LANDING, REV_A)),
             REV_B: read_deck(os.path.join(LANDING, REV_B))}

    print('Q2  rows per deck')
    for name, rows in decks.items():
        show('%s rows' % name, len(rows))
        show('%s distinct keywords' % name, len({r['keyword'] for r in rows}))
        show('%s files contributing' % name, len({r['file'] for r in rows}))
    show('total rows', sum(len(r) for r in decks.values()))

    print('Q3  keywords that carry no data')
    for name, rows in decks.items():
        markers = sorted({r['keyword'] for r in rows if r['record_index'] == -1})
        show('%s marker rows' % name, sum(1 for r in rows if r['record_index'] == -1))
        show('%s marker keywords' % name, ', '.join(markers))
    a = decks[REV_A]
    show('rev A SUMMARY marker rows', sum(1 for r in a if r['record_index'] == -1 and r['section'] == 'SUMMARY'))
    show('rev A RUNSPEC marker rows', sum(1 for r in a if r['record_index'] == -1 and r['section'] == 'RUNSPEC'))

    print('Q4  records that look like keywords')
    for kw in ('SATOPTS', 'ENDSCALE', 'EQLDIMS', 'TITLE'):
        items = [(r['item_index'], r['text'], r['is_default']) for r in a if r['keyword'] == kw]
        show('rev A %s items' % kw, items)
    show('rev A rows whose keyword is HYSTER, NODIR or REVERS',
         sum(1 for r in a if r['keyword'] in ('HYSTER', 'NODIR', 'REVERS')))

    print('Q5  INCLUDE followed')
    for name, rows in decks.items():
        includes = [r['text'] for r in rows if r['keyword'] == 'INCLUDE']
        show('%s INCLUDE rows' % name, includes)
        by_file = {}
        for r in rows:
            by_file[os.path.basename(r['file'])] = by_file.get(os.path.basename(r['file']), 0) + 1
        show('%s rows by defining file' % name, dict(sorted(by_file.items())))
    b = decks[REV_B]
    show('rev B WELSPECS occurrences', sorted({(r['occurrence'], os.path.basename(r['file'])) for r in b if r['keyword'] == 'WELSPECS'}))
    show('rev A PORO section', sorted({r['section'] for r in a if r['keyword'] == 'PORO'}))

    print('Q6  run-length groups kept compressed')
    for name, rows in decks.items():
        dims = [r['value'] for r in rows if r['keyword'] == 'DIMENS']
        poro = [r for r in rows if r['keyword'] == 'PORO']
        show('%s DIMENS product' % name, int(dims[0] * dims[1] * dims[2]))
        show('%s PORO rows, sum(repeat)' % name, (len(poro), sum(r['repeat'] for r in poro)))
        show('%s total repeat over grid arrays DX DY DZ TOPS PORO PERMX NTG' % name,
             {k: sum(r['repeat'] for r in rows if r['keyword'] == k)
              for k in ('DX', 'DY', 'DZ', 'TOPS', 'PORO', 'PERMX', 'NTG', 'SATNUM')})
        pv = 0.0
        dz = [r for r in rows if r['keyword'] == 'DZ']
        for d, p in zip(dz, poro):
            pv += d['repeat'] * 100 * 100 * d['value'] * p['value'] * 0.85
        show('%s pore volume m3 (layer groups aligned)' % name, round(pv))
        show('%s defaulted item rows / defaulted items' % name,
             (sum(1 for r in rows if r['is_default']),
              sum(r['repeat'] for r in rows if r['is_default'])))

    print('Q7  END')
    show('rev A WCONPROD rows', sum(1 for r in a if r['keyword'] == 'WCONPROD'))
    show('rev A rows with text SHUT', sum(1 for r in a if r['text'] == 'SHUT'))
    show('rev A WCONPROD occurrences', len({r['occurrence'] for r in a if r['keyword'] == 'WCONPROD'}))

    print('Q9+ change control, per revision')
    for name, rows in decks.items():
        wells = pivot(rows, 'WELSPECS')
        register = [(w[0]['text'], w[1]['text'], int(w[2]['value']), int(w[3]['value']),
                     int(w[4]['value']), w[5]['text'], os.path.basename(w[0]['file'])) for w in wells]
        show('%s well register' % name, '')
        for entry in register:
            print('      ', entry)
        prod = pivot(rows, 'WCONPROD')
        show('%s ORAT limits' % name, [(p[0]['text'], p[3]['value']) for p in prod])
        show('%s total ORAT limit' % name, sum(p[3]['value'] for p in prod))
        inj = pivot(rows, 'WCONINJE')
        show('%s injection rate' % name, [(p[0]['text'], p[4]['value']) for p in inj])
        tstep = [r for r in rows if r['keyword'] == 'TSTEP']
        show('%s TSTEP rows' % name, [(r['text'], r['repeat']) for r in tstep])
        show('%s report steps' % name, sum(r['repeat'] for r in tstep))
        show('%s simulated days (x10 as int)' % name,
             round(sum(r['value'] * r['repeat'] for r in tstep) * 10))
        comp = pivot(rows, 'COMPDAT')
        show('%s completed layers' % name,
             sum(int(c[4]['value']) - int(c[3]['value']) + 1 for c in comp))
        show('%s producers / injectors' % name,
             (sum(1 for w in wells if w[5]['text'] == 'OIL'),
              sum(1 for w in wells if w[5]['text'] == 'WATER')))
        title = [r['text'] for r in rows if r['keyword'] == 'TITLE']
        show('%s title' % name, title)
    return 0


if __name__ == '__main__':
    sys.exit(main())

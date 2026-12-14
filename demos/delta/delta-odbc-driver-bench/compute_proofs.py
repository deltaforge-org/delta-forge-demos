#!/usr/bin/env python3
"""Independent proof for every ASSERT value in queries.sql. DeltaForge is not used.

How the values are obtained:

1. The simulation kernels of df_generate_table are re-implemented here in NumPy
   from their published definitions: SplitMix64 (https://prng.di.unimi.it/splitmix64.c),
   inverse-CDF sampling for the Zipf and the exponential distribution.
2. setup.sql is read as the definition of the data, and DuckDB, a separate SQL
   engine, builds all fourteen tables from those draws at full size.
3. DuckDB runs each query in queries.sql, and every ASSERT is checked against
   DuckDB's answer.
4. The totals that can be worked out on paper (key sums, instalment counts, one
   reading per unit and week) are checked a second time with plain arithmetic.

The one kernel that is not reproduced is `fake` (forum user names): a placeholder
is used, and no ASSERT depends on it. The script reports any ASSERT that does not
hold and exits with 1.

Usage:
    python compute_proofs.py [--db FILE] [--keep] [--reuse] [--show] [--query N]

Needs numpy and duckdb, about 20 GB of free disk and 16 GB of memory.
"""
import argparse
import json
import math
import os
import re
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path

import duckdb
import numpy as np

HERE = Path(__file__).resolve().parent
CHUNK = 10_000_000


# ---------------------------------------------------------------------------
# Simulation kernels
# ---------------------------------------------------------------------------

def seeded_u64(seed, start, stop):
    """SplitMix64 output for (seed, row index), row index counted from 0."""
    with np.errstate(over="ignore"):
        i = np.arange(start, stop, dtype=np.uint64)
        z = np.uint64(seed) ^ (i * np.uint64(0xD1B54A32D192ED03))
        z = z + np.uint64(0x9E3779B97F4A7C15)
        z = (z ^ (z >> np.uint64(30))) * np.uint64(0xBF58476D1CE4E5B9)
        z = (z ^ (z >> np.uint64(27))) * np.uint64(0x94D049BB133111EB)
        return z ^ (z >> np.uint64(31))


def uniform01(seed, start, stop):
    return ((seeded_u64(seed, start, stop) >> np.uint64(11)) | np.uint64(1)).astype(np.float64) / 9007199254740992.0


def zipf_cdf(n, alpha):
    p = 1.0 / np.power(np.arange(1, n + 1, dtype=np.float64), alpha)
    cdf = np.cumsum(p * (1.0 / np.cumsum(p)[-1]))
    cdf[-1] = 1.0
    return cdf


def kernel(col, start, stop):
    kind, seed = col["type"], col.get("seed", 0)
    if kind == "row_index":
        return np.arange(start, stop, dtype=np.int64) + col.get("start", 0)
    if kind == "zipf_int":
        return (np.searchsorted(zipf_cdf(col["n"], col["alpha"]), uniform01(seed, start, stop), side="left") + 1).astype(np.int64)
    if kind == "exponential_distribution":
        return -np.log(1.0 - uniform01(seed, start, stop)) / col["lambda"]
    if kind == "weighted_choice":
        values = np.array(col["values"], dtype=object)
        return values[(seeded_u64(seed, start, stop) % np.uint64(len(values))).astype(np.int64)]
    if kind == "fake":
        return np.full(stop - start, "member", dtype=object)
    raise ValueError(f"kernel {kind!r} is not used by this demo")


# ---------------------------------------------------------------------------
# Reading the SQL files
# ---------------------------------------------------------------------------

TOKEN = re.compile(r"'(?:[^']|'')*'|--[^\n]*|\d+\.\d+|\w+|\s+|.", re.S)


def statements(text):
    """Statements without comments. String literals are left untouched."""
    out, cur = [], []
    for tok in TOKEN.findall(text):
        if tok.startswith("--"):
            continue
        if tok == ";":
            out.append("".join(cur).strip())
            cur = []
        else:
            cur.append(tok)
    out.append("".join(cur).strip())
    return [s for s in out if s]


def split_args(tokens, i):
    """Arguments of the call whose '(' is tokens[i]; returns (args, index after ')')."""
    depth, args, cur = 0, [], []
    while True:
        tok = tokens[i]
        if tok in "([{" and tok:
            depth += 1
            if depth > 1:
                cur.append(tok)
        elif tok in ")]}" and tok:
            depth -= 1
            if depth == 0:
                args.append("".join(cur).strip())
                return args, i + 1
            cur.append(tok)
        elif tok == "," and depth == 1:
            args.append("".join(cur).strip())
            cur = []
        else:
            cur.append(tok)
        i += 1


def to_duckdb(sql, generators=None):
    """The few spellings that differ between the two SQL dialects."""
    tokens = [t for t in TOKEN.findall(sql) if not t.startswith("--")]
    out, i = [], 0
    while i < len(tokens):
        tok = tokens[i]
        nxt = tokens[i + 1] if i + 1 < len(tokens) else ""
        name = tok.lower()
        if nxt == "(" and name == "df_generate_table":
            args, i = split_args(tokens, i + 1)
            generators.append((int(args[0]), json.loads(args[1].strip("'").replace("''", "'"))))
            out.append(f"simulated_{len(generators) - 1}")
        elif nxt == "(" and name == "named_struct":
            args, i = split_args(tokens, i + 1)
            out.append("{" + ", ".join(f"{to_duckdb(k)}: {to_duckdb(v)}" for k, v in zip(args[::2], args[1::2])) + "}")
        elif nxt == "(" and name == "map":
            args, i = split_args(tokens, i + 1)
            out.append("MAP {" + ", ".join(f"{to_duckdb(k)}: {to_duckdb(v)}" for k, v in zip(args[::2], args[1::2])) + "}")
        elif nxt == "(" and name == "array":
            out.append("list_value")
            i += 1
        elif nxt == "(" and name == "element_at":
            out.append("list_extract")
            i += 1
        elif name == "x" and nxt.startswith("'"):
            out.append(f"from_hex({nxt})")
            i += 2
        elif re.fullmatch(r"\d+\.\d+", tok):
            out.append(tok + "e0")  # a DOUBLE, as in DeltaForge; DuckDB would read a DECIMAL
            i += 1
        else:
            out.append(tok)
            i += 1
    return "".join(out)


def create_table(stmt):
    name = re.search(r"EXISTS\s+(\S+)", stmt).group(1)
    tokens = TOKEN.findall(stmt)
    cols, _ = split_args_types(tokens, tokens.index("("))
    keep = []
    for col in cols:
        if col.upper().startswith(("PRIMARY KEY", "FOREIGN KEY")):
            continue
        col = re.sub(r"ARRAY<(\w+)>", r"\1[]", col)
        col = re.sub(r"MAP<(\w+), (\w+)>", r"MAP(\1, \2)", col)
        while "<" in col:
            col = re.sub(r"STRUCT<([^<>]*)>", lambda m: "STRUCT(" + m.group(1).replace(":", "") + ")", col)
        keep.append(col)
    return f"CREATE TABLE {name} ({', '.join(keep)})"


def split_args_types(tokens, i):
    """split_args, with < and > counted as brackets (STRUCT<...> in a column list)."""
    depth, args, cur = 0, [], []
    while True:
        tok = tokens[i]
        if tok in ("(", "<"):
            depth += 1
            if depth > 1:
                cur.append(tok)
        elif tok in (")", ">"):
            depth -= 1
            if depth == 0:
                args.append(re.sub(r"\s+", " ", "".join(cur)).strip())
                return args, i + 1
            cur.append(tok)
        elif tok == "," and depth == 1:
            args.append(re.sub(r"\s+", " ", "".join(cur)).strip())
            cur = []
        else:
            cur.append(tok)
        i += 1


def simulate(con, index, cols, start, stop):
    import pyarrow as pa
    data = {c["name"]: kernel(c, start, stop) for c in cols}
    con.register(f"simulated_{index}", pa.table({k: pa.array(v) for k, v in data.items()}))


def build(con, setup, log):
    con.execute("CREATE SCHEMA acme")
    for stmt in statements(setup):
        stmt = stmt.replace("{{zone_name}}.", "")
        head = stmt[:24].upper()
        if head.startswith(("CREATE ZONE", "CREATE SCHEMA")):
            continue
        if head.startswith("CREATE DELTA TABLE"):
            con.execute(create_table(stmt))
            continue
        target = re.match(r"INSERT INTO (\S+)", stmt).group(1)
        began, gens = time.time(), []
        sql = to_duckdb(stmt, gens)
        rows = max((n for n, _ in gens), default=0)
        if rows > CHUNK:
            # A row-by-row statement: the same result in slices, with bounded memory.
            assert len(gens) == 1
            for start in range(0, rows, CHUNK):
                simulate(con, 0, gens[0][1], start, min(start + CHUNK, rows))
                con.execute(sql)
        else:
            for k, (n, cols) in enumerate(gens):
                simulate(con, k, cols, 0, n)
            con.execute(sql)
        for k in range(len(gens)):
            con.unregister(f"simulated_{k}")
        count = con.execute(f"SELECT count(*) FROM {target}").fetchone()[0]
        log(f"  {target:<28} {count:>12,} rows  {time.time() - began:6.1f} s")


# ---------------------------------------------------------------------------
# Checking the ASSERTs
# ---------------------------------------------------------------------------

def literal(text):
    text = text.strip()
    if text.upper() == "NULL":
        return None
    if text.upper() in ("TRUE", "FALSE"):
        return text.upper() == "TRUE"
    if text.startswith("'"):
        return text[1:-1].replace("''", "'")
    return Decimal(text)


def same(actual, expected):
    if actual is None or expected is None:
        return actual is expected
    if isinstance(expected, bool) or isinstance(actual, bool):
        return actual is expected or actual == expected
    if isinstance(expected, Decimal):
        if isinstance(actual, float):
            return math.isclose(actual, float(expected), rel_tol=1e-12, abs_tol=1e-12)
        return Decimal(actual) == expected
    return str(actual) == expected


OPS = {"=": same, ">=": lambda a, b: a >= type(a)(b), "<=": lambda a, b: a <= type(a)(b),
       ">": lambda a, b: a > type(a)(b), "<": lambda a, b: a < type(a)(b), "!=": lambda a, b: not same(a, b)}
VALUE = re.compile(r"VALUE (\w+) (?:(IS NOT NULL|IS NULL)|(>=|<=|!=|=|>|<) ('(?:[^']|'')*'|\S+))(?: WHERE (\w+) = ('(?:[^']|'')*'|\S+))?$")


def check(assertion, names, rows):
    """Returns (ok, what DuckDB says)."""
    body = assertion[len("ASSERT "):].strip()
    m = re.match(r"ROW_COUNT = (\d+)$", body)
    if m:
        return len(rows) == int(m.group(1)), len(rows)
    m = VALUE.match(body)
    if m:
        col, null, op, want, where_col, where_val = m.groups()
        # Without WHERE, DeltaForge looks at the first row only.
        hit = rows[:1] if where_col is None else [r for r in rows if same(r[names.index(where_col)], literal(where_val))]
        if not hit:
            return False, "no such row"
        got = [r[names.index(col)] for r in hit]
        if null:
            return all((v is None) == (null == "IS NULL") for v in got), got
        return all(OPS[op](v, literal(want)) for v in got), got[0] if len(got) == 1 else got
    if body.startswith("RESULT SET INCLUDES"):
        missing = []
        for tup in re.findall(r"\(((?:'(?:[^']|'')*'|[^()'])*)\)", body):
            want = [literal(v) for v in re.findall(r"'(?:[^']|'')*'|[^,\s]+", tup)]
            if not any(len(r) == len(want) and all(same(a, b) for a, b in zip(r, want)) for r in rows):
                missing.append(tup)
        return not missing, f"missing: {missing}"
    raise ValueError(f"ASSERT form not understood: {assertion}")


def query_blocks(text):
    """(title, [asserts], sql) for each statement in queries.sql."""
    title, asserts, sql = "", [], []
    for line in text.replace("\r\n", "\n").split("\n"):
        m = re.match(r"-- (Query \d+.*|VERIFY.*)", line)
        if m:
            title = m.group(1)
        elif line.startswith("ASSERT "):
            asserts.append(line.strip())
        elif line.startswith("--") or (not line.strip() and not sql):
            continue
        elif not sql and asserts and line.startswith("    ("):
            asserts[-1] += " " + line.strip()
        else:
            sql.append(line)
            if line.rstrip().endswith(";"):
                yield title, asserts, "\n".join(sql).rstrip().rstrip(";")
                asserts, sql = [], []


def on_paper(con, log):
    """Totals that need no engine at all: n rows with keys 1..n sum to n(n+1)/2."""
    keys = {"customers": ("customer_id", 20_000), "product_catalog": ("product_id", 1_000_000), "sales_orders": ("order_id", 500_000),
            "payments": ("payment_id", 5_000_000), "manufactured_units": ("unit_id", 2_000_000), "service_cases": ("case_id", 5_000_000),
            "case_visit_reports": ("case_id", 5_000_000), "telemetry_readings": ("reading_id", 100_000_000),
            "knowledge_articles": ("article_id", 100_000), "document_archive": ("document_id", 50_000), "community_posts": ("post_id", 2_000_000)}
    bad = 0
    for table, (key, n) in keys.items():
        got = con.execute(f"SELECT count(*), sum({key})::HUGEINT, min({key}), max({key}) FROM acme.{table}").fetchone()
        if tuple(int(v) for v in got) != (n, n * (n + 1) // 2, 1, n):
            bad += 1
            log(f"  MISMATCH {table}: {got}")
    # 2,000,000 units read once in each of 50 weeks.
    got = con.execute("SELECT count(*), min(c), max(c) FROM (SELECT count(*) c FROM acme.telemetry_readings GROUP BY reading_date_key)").fetchone()
    if got != (50, 2_000_000, 2_000_000):
        bad += 1
        log(f"  MISMATCH readings per week: {got}")
    # Twenty orders hold 80 units: 500,000 / 20 * 80.
    if con.execute("SELECT sum(quantity) FROM acme.sales_orders").fetchone()[0] != 500_000 // 20 * 80:
        bad += 1
        log("  MISMATCH units ordered")
    log(f"  {len(keys) + 2} totals checked by arithmetic, {bad} wrong")
    return bad


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("--db", help="DuckDB file to use (default: a temporary one)")
    ap.add_argument("--keep", action="store_true", help="keep the DuckDB file")
    ap.add_argument("--reuse", action="store_true", help="do not rebuild the tables, --db already holds them")
    ap.add_argument("--show", action="store_true", help="print DuckDB's result for every query")
    ap.add_argument("--query", type=int, help="only this query number")
    ap.add_argument("--setup", default=HERE / "setup.sql")
    ap.add_argument("--queries", default=HERE / "queries.sql")
    args = ap.parse_args()
    log = lambda s: print(s, flush=True)

    db = Path(args.db) if args.db else Path(tempfile.mkdtemp(prefix="acme_proof_")) / "acme.duckdb"
    if not args.reuse and db.exists():
        db.unlink()
    con = duckdb.connect(str(db))
    con.execute("SET integer_division = true")
    con.execute("SET preserve_insertion_order = false")
    wrong = 0
    try:
        if not args.reuse:
            log("Building the fourteen tables in DuckDB")
            build(con, Path(args.setup).read_text(encoding="utf-8"), log)
        if not args.query:
            log("Checking by arithmetic")
            wrong += on_paper(con, log)
        total = 0
        for title, asserts, sql in query_blocks(Path(args.queries).read_text(encoding="utf-8")):
            number = re.match(r"Query (\d+)", title)
            if args.query and (not number or int(number.group(1)) != args.query):
                continue
            began = time.time()
            cur = con.execute(to_duckdb(sql.replace("{{zone_name}}.", ""), []))
            names = [d[0] for d in cur.description]
            rows = cur.fetchall()
            log(f"{title}  ({time.time() - began:.1f} s)")
            if args.show:
                log("    " + " | ".join(names))
                for r in rows[:40]:
                    log("    " + " | ".join(str(v)[:60] for v in r))
            for a in asserts:
                ok, got = check(a, names, rows)
                total += 1
                if not ok:
                    wrong += 1
                    log(f"    WRONG  {a}   DuckDB: {got}")
        log(f"{total} ASSERT values checked, {wrong} wrong")
    finally:
        con.close()
        if not args.keep and not args.reuse:
            os.remove(db)
    return 1 if wrong else 0


if __name__ == "__main__":
    sys.exit(main())

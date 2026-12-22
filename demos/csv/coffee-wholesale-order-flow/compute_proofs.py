"""Expected values for the coffee wholesale order flow demo.

A second model of what the flow is documented to do, written on Python's own
csv module rather than on the engine: each run sees the files that have
arrived so far, loads only those it has not loaded, types a text column by
its values (a whole number BIGINT, a number with decimals DECIMAL(38,s), a
day DATE, anything else STRING, at a share of 0.8 of a file's values), adds a
column a file brings, moves a column to STRING by a rewrite when a file's
values of it are words, holds a file whose declared column (bags BIGINT) has
a value that is not a whole number, and applies rows by key: a new key
inserted ('I'), a key whose other columns changed updated ('U', nulls equal
to nulls), an unchanged key left as it was, keeping the file it came from.

Run it from anywhere: python compute_proofs.py
"""

import csv
import os
import re
from decimal import Decimal

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, "data", "landing")
KEY = "order_id"
DECLARED = {"bags": "BIGINT"}
THRESHOLD = 0.8

WHOLE = re.compile(r"^-?\d+$")
DECIMAL = re.compile(r"^-?\d+\.(\d+)$")
DAY = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def read(name):
    with open(os.path.join(LANDING, name), newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def infer(values):
    """The type a file's values of a column read as, or None when it has none."""
    present = [value for value in values if value != ""]
    if not present:
        return None
    share = lambda pattern: sum(1 for value in present if pattern.match(value)) / len(present)
    if share(WHOLE) >= THRESHOLD:
        return "BIGINT"
    if share(DECIMAL) >= THRESHOLD or share(WHOLE) + share(DECIMAL) >= THRESHOLD and share(DECIMAL) > 0:
        scale = max(len(DECIMAL.match(value).group(1)) for value in present if DECIMAL.match(value))
        return "DECIMAL(38,%d)" % scale
    if share(DAY) >= THRESHOLD:
        return "DATE"
    return "STRING"


def family(data_type):
    return "number" if data_type == "BIGINT" or data_type.startswith("DECIMAL") else data_type.lower()


class Flow:
    def __init__(self):
        self.columns = {}  # name -> type, in the order they were made
        self.rows = {}  # order_id -> row
        self.ledger = {}  # file -> {"state", "loaded_rows", "reason"}
        self.changes = []  # (run, column, from, to, how, outcome, rows)
        self.run_number = 0

    def run(self, arrived, dry_run=False):
        """One run of the flow over the files that have arrived."""
        if not dry_run:
            self.run_number += 1
        planned = []
        for name in arrived:
            if name in self.ledger:
                continue  # its bytes are the ones loaded or held: nothing to do
            rows = read(name)
            header = list(rows[0].keys())
            types = {}
            for column in header:
                if column in DECLARED:
                    types[column] = DECLARED[column]
                else:
                    types[column] = infer([row[column] for row in rows])
            bad = [
                row[column]
                for column, declared in DECLARED.items()
                for row in rows
                if declared == "BIGINT" and row[column] != "" and not WHOLE.match(row[column])
            ]
            if bad:
                planned.append((name, "held"))
                if not dry_run:
                    self.ledger[name] = {"state": "held", "loaded_rows": None, "bad": bad}
                continue
            changes = []
            # The first run makes the table with the file's columns; a change is
            # what a later file asks of a table that is there.
            making = not self.columns
            for column in header:
                found = types[column]
                stored = self.columns.get(column)
                if column not in self.columns and making:
                    self.columns[column] = found or "STRING"
                elif column not in self.columns:
                    changes.append((column, None, found or "STRING", "added", "applied", None))
                elif found is not None and family(found) != family(stored):
                    to = "STRING" if "string" in (family(found), family(stored)) else found
                    changes.append((column, stored, to, "rewrite", "applied", len(self.rows)))
            planned.append((name, "planned", changes))
            if dry_run:
                continue
            for column, _, to, _, _, _ in changes:
                self.columns[column] = to
            self.changes.extend((self.run_number,) + change for change in changes)
            for row in rows:
                self.apply(row, name, header)
            self.ledger[name] = {"state": "loaded", "loaded_rows": len(rows), "bad": []}
        return planned

    def apply(self, row, name, header):
        values = {column: (row.get(column, "") or None) for column in self.columns}
        key = int(row[KEY])
        stored = self.rows.get(key)
        if stored is None:
            values.update(status_flag="I", file=name, key=key)
            self.rows[key] = values
            return
        compared = [column for column in self.columns if column != KEY]
        if any(stored.get(column) != values.get(column) for column in compared):
            values.update(status_flag="U", file=name, key=key)
            self.rows[key] = values
        # otherwise unchanged: the row, its status and its file stay


def report(flow, label):
    rows = flow.rows.values()
    print("== %s" % label)
    print("  orders:", len(flow.rows))
    print("  inserted (I):", sum(1 for row in rows if row["status_flag"] == "I"))
    print("  updated (U):", sum(1 for row in rows if row["status_flag"] == "U"))
    print("  files in ledger:", len(flow.ledger))
    for name, entry in sorted(flow.ledger.items()):
        print("   ", name, entry["state"], entry["loaded_rows"], entry["bad"])
    print("  cafe_code type:", flow.columns.get("cafe_code"))
    print("  changes:", len(flow.changes))
    for change in flow.changes:
        print("   ", change)


def amounts(flow):
    total_bags = sum(int(row["bags"]) for row in flow.rows.values())
    gross = sum(Decimal(row["bags"]) * Decimal(row["unit_price"]) for row in flow.rows.values())
    net = sum(
        Decimal(row["bags"]) * Decimal(row["unit_price"]) * (Decimal(100) - Decimal(row.get("discount_pct") or 0)) / 100
        for row in flow.rows.values()
    )
    return total_bags, gross, net


def main():
    days = [
        "orders_2026-12-01.csv",
        "orders_2026-12-02.csv",
        "orders_2026-12-03.csv",
        "orders_2026-12-04.csv",
        "orders_2026-12-04_resend.csv",
    ]
    flow = Flow()

    flow.run(days[:1])
    report(flow, "Monday: the first export")
    print("  types:", flow.columns)
    print("  bags, gross, net:", amounts(flow))

    flow.run(days[:2])
    report(flow, "Tuesday: a second export with a new column")
    for key in (1003, 1005, 1009):
        row = flow.rows[key]
        print("  ", key, row["status"], row["status_flag"], row["file"], row.get("discount_pct"))
    print("  discount_pct null:", sum(1 for row in flow.rows.values() if row.get("discount_pct") is None))

    plan = flow.run(days[:3], dry_run=True)
    print("== Wednesday, dry run: plan", plan)
    report(flow, "after the dry run (nothing written)")

    flow.run(days[:3])
    report(flow, "Wednesday: café codes with letters")
    for key in (1001, 1009, 1014):
        row = flow.rows[key]
        print("  ", key, row["cafe_code"], row["status"], row["status_flag"], row["file"])

    flow.run(days[:3])
    report(flow, "Wednesday again: nothing new")

    flow.run(days[:4])
    report(flow, "Thursday: a value that is not a whole number")

    flow.run(days[:5])
    report(flow, "Friday: the corrected Thursday export")
    row = flow.rows[1019]
    print("   1019 bags:", row["bags"], "file:", row["file"])

    total_bags, gross, net = amounts(flow)
    statuses = {}
    for row in flow.rows.values():
        statuses[row["status"]] = statuses.get(row["status"], 0) + 1
    print("== VERIFY")
    print("  orders:", len(flow.rows), "cafes:", len({row["cafe_code"] for row in flow.rows.values()}))
    print("  statuses:", statuses)
    print("  total bags:", total_bags, "gross:", gross, "net:", net, "rounded:", net.quantize(Decimal("0.01")))
    print("  letter cafe codes:", sum(1 for row in flow.rows.values() if not WHOLE.match(row["cafe_code"])))


if __name__ == "__main__":
    main()

#!/usr/bin/env python3
"""Price audit mapper (Hadoop Streaming).

Input : raw all_stocks_5yr.csv lines (date,open,high,low,close,volume,Name).
Output: Name<TAB>date<TAB>open<TAB>high<TAB>low<TAB>close<TAB>volume

The first two fields form the sort key (ticker, date), so each reducer receives
one ticker's rows in date order (secondary sort). Raw values are passed through
unchanged; all validation happens in the reducer.
"""
import csv
import sys

HEADER = ["date", "open", "high", "low", "close", "volume", "Name"]
counts = {"input_rows": 0, "header_rows": 0, "wrong_field_count": 0}

for row in csv.reader(sys.stdin):
    if row == HEADER:
        counts["header_rows"] += 1
        continue
    counts["input_rows"] += 1
    if len(row) != 7:
        counts["wrong_field_count"] += 1
        row = (row + [""] * 7)[:7]
    date, o, h, l, c, v, name = (x.strip() for x in row)
    # An empty ticker sorts first and is rejected by the reducer.
    print("\t".join([name, date, o, h, l, c, v]))

for k, n in counts.items():
    sys.stderr.write(f"reporter:counter:price_audit_map,{k},{n}\n")

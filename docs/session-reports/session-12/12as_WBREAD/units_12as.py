#!/usr/bin/env python3
"""12as-WBREAD 2b (FL9): for each wording-batch row, every other row of the lane list of record with the same unit key, with its lane.
usage: units_12as.py <lanes.tsv> <batch ids file>"""
import csv, sys
from collections import defaultdict
lanes = list(csv.DictReader(open(sys.argv[1], encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
ids = [l.strip() for l in open(sys.argv[2]) if l.strip()]
by = defaultdict(list)
for r in lanes: by[r["unit_key"]].append(r)
units = {}
for i in ids:
    u = next(r for r in lanes if r["id"] == i)["unit_key"]; units.setdefault(u, []).append(i)
slow_units = 0
for u, mine in units.items():
    others = [r for r in by[u] if r["id"] not in ids]
    lanes_in = sorted({r["lane"] or "-" for r in by[u]})
    slow = any(r["lane"] == "SLOW" for r in by[u])
    slow_units += slow
    print(f"{u}: batch rows {', '.join(mine)}; other rows: " + (", ".join(f"{r['id']} ({r['lane'] or 'no lane'}, {r['state']})" for r in others) or "none")
          + f"; lanes in the unit {lanes_in}" + ("  <- holds a SLOW row: by FL9 its rows go slow" if slow else ""))
print(f"units {len(units)}; units holding a SLOW row {slow_units}")

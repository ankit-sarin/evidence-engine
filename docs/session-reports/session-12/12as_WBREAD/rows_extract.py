#!/usr/bin/env python3
"""12as-WBREAD 2a: each batch row's lane-list columns and its plan rows (found by first cell). usage: rows_extract.py <batch ids file> <out.json>"""
import csv, sys, re, json
lanes = {r["id"]: r for r in csv.DictReader(open("docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv"), delimiter="\t", quoting=csv.QUOTE_NONE)}
ids = [l.strip() for l in open(sys.argv[1]) if l.strip()]
plan = open("docs/plan/ENGINE_REFACTOR_PLAN.md").read().split("\n")
def cells(line):
    if not line.startswith("|"): return None
    out, cur, i, b = [], "", 1, line.rstrip()
    while i < len(b):
        c = b[i]
        if c == "\\" and b[i+1:i+2] == "|": cur += "\\|"; i += 2; continue
        if c == "|": out.append(cur.strip()); cur = ""; i += 1; continue
        cur += c; i += 1
    if cur.strip(): out.append(cur.strip())
    return out
out = {}
for rid in ids:
    L = lanes[rid]
    hits = [(k + 1, l) for k, l in enumerate(plan) if (c := cells(l)) and c[0].strip("*` ") == rid]
    out[rid] = {k: L[k] for k in ("class", "package", "state", "lane", "wording_on_path", "unit_key", "targets_first", "targets_second")}
    out[rid]["plan_rows"] = hits
json.dump(out, open(sys.argv[2], "w"), indent=1)
for rid in ids:
    o = out[rid]
    print(f"=== {rid} | class {o['class']} | {o['package']} | {o['state']} | {o['lane']} | WOP {o['wording_on_path']} | unit {o['unit_key']} | plan rows {len(o['plan_rows'])} at {[k for k,_ in o['plan_rows']]}")

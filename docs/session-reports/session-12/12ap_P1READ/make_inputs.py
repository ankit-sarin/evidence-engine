"""12ap-P1READ 2c: the readers' batches from rows_12ap_p1read.tsv, by unit (A: U12, U13, U39; B: U01, U03, U04, U05; C: U02, U06 to U11, U14; D: the six P7 rows).
Each row: its id, kind, plan line at HEAD, text, and for P1 rows the test ids the row or its unit names (the sort's acceptance_tests_named cell, names and places)
and its unit. No other column of the sort is given. usage: make_inputs.py <rows tsv> <work dir>"""
import csv, json, os, sys
R = list(csv.DictReader(open(sys.argv[1], encoding="utf-8"), delimiter="\t"))
B = {"A": {"U12", "U13", "U39"}, "B": {"U01", "U03", "U04", "U05"}, "C": {"U02", "U06", "U07", "U08", "U09", "U10", "U11", "U14"}}
def batch(r):
    if r["kind"] != "P1": return "D"
    return next(k for k, v in B.items() if r["unit"] in v)
for b in "ABCD":
    rows = [{"id": r["id"], "kind": r["kind"], "plan_line": int(r["plan_line_head"]), "text": r["row_text"],
             **({"unit": r["unit"], "tests_named": r["acceptance_tests_named"]} if r["kind"] == "P1" else {})} for r in R if batch(r) == b]
    for read in ("first", "second"):
        d = os.path.join(sys.argv[2], f"{read}_{b}"); os.makedirs(d, exist_ok=True); json.dump(rows, open(f"{d}/input.json", "w"), indent=1, ensure_ascii=False)
    print(b, len(rows), [r["id"] for r in rows])

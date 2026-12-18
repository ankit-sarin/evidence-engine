"""12ap-P1READ 2d (T4): the two reads joined into verdicts_12ap_p1read.tsv. A P1 row's verdict of record is the two reads' verdict where they agree, DIFFER where
they do not (a DIFFER is not CLOSABLE). A P7 row carries both reads' T3 answers and whether they agree, nothing decided. Refuses (exit 1, no file written) on an id
missing from either read or from the row list, an id repeated, or an empty required cell. Prints the figures the read-out uses.
usage, repo root: python3 -I -B join_p1read.py <rows tsv> <first tsv> <second tsv> <out tsv>"""
import csv, sys
from collections import Counter
rd = lambda p: list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
R, A, B = rd(sys.argv[1]), rd(sys.argv[2]), rd(sys.argv[3])
bad = []
for name, X in (("first", A), ("second", B)):
    c = Counter(x["id"] for x in X); bad += [f"{name}: {k} repeated" for k, v in c.items() if v > 1]
    bad += [f"{name}: {r['id']} missing" for r in R if r["id"] not in c] + [f"{name}: {k} not a row" for k in c if k not in {r['id'] for r in R}]
A, B = {x["id"]: x for x in A}, {x["id"]: x for x in B}
for r in R:
    for name, X in (("first", A), ("second", B)):
        x = X.get(r["id"])
        if not x: continue
        need = ("verdict",) if r["kind"] == "P1" else ("sends", "holds", "record")
        bad += [f"{name}: {r['id']} empty {k}" for k in need if x.get(k, "-") in ("", "-", None)]
if bad: print("REFUSED:\n  " + "\n  ".join(bad)); sys.exit(1)
out = []
for r in R:
    a, b = A[r["id"]], B[r["id"]]
    if r["kind"] == "P1":
        v = a["verdict"] if a["verdict"] == b["verdict"] else "DIFFER"
        out.append([r["id"], r["kind"], r["class"], r["unit"], v, a["verdict"], b["verdict"], a["code"], b["code"], a["tests"], b["tests"], a["owed"], b["owed"], a["why"], b["why"], "-", "-", a["noticed"], b["noticed"]])
    else:
        sa, sb, ha, hb = a["sends"].split(" @ ")[0], b["sends"].split(" @ ")[0], a["holds"].split(" @ ")[0], b["holds"].split(" @ ")[0]
        v = f"sends {sa if sa == sb else 'DIFFER'}; holds {ha if ha == hb else 'DIFFER'}"
        out.append([r["id"], r["kind"], r["class"], r["package"], v, f"sends {sa}; holds {ha}", f"sends {sb}; holds {hb}", a["sends"], b["sends"], a["holds"], b["holds"], "-", "-", "-", "-", a["record"], b["record"], a["noticed"], b["noticed"]])
H = ["id", "kind", "class", "unit_or_package", "verdict_of_record", "first", "second", "code_or_sends_first", "code_or_sends_second", "tests_or_holds_first",
     "tests_or_holds_second", "owed_first", "owed_second", "why_first", "why_second", "record_first", "record_second", "noticed_first", "noticed_second"]
with open(sys.argv[4], "w", encoding="utf-8") as f:
    f.write("\t".join(H) + "\n" + "".join("\t".join(o) + "\n" for o in out))
P1 = [o for o in out if o[1] == "P1"]; c = Counter(o[4] for o in P1)
print(f"P1 rows {len(P1)} by verdict of record: {dict(sorted(c.items()))}")
for k in ("CLOSABLE", "OWED", "NO-TEST", "STILL-OPEN", "UNSURE", "DIFFER"):
    print(f"{k}: {[o[0] for o in P1 if o[4] == k]}")
print("DIFFER pairs: " + "; ".join(f"{o[0]} {o[5]}/{o[6]}" for o in P1 if o[4] == "DIFFER"))
for o in out:
    if o[1] != "P1": print(f"P7 {o[0]}: {o[4]} (first: {o[5]}; second: {o[6]})")

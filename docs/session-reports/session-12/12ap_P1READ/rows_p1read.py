"""12ap-P1READ 2a (T1, I4): the rows read. The OPEN lines of 12ap_SORT/rows_p1_12ap_sort.tsv (P1) and the six P7 rows R867(d) names, each with its text from
the plan at HEAD (the row with the id and an Evidence cell, matched by its cell count, R716(b)) and, for P1 rows, the sort's columns. Refuses if the OPEN count
is not 33, if a P7 id is not a row of the lane list of record (12ap_RELANE/lanes_12ap_relane.tsv), or if a row is not found exactly once.
usage, repo root: python3 -I -B rows_p1read.py <out.tsv>"""
import csv, sys
S = "docs/session-reports/session-12"; P7 = ["INT-h12-2", "INT-i12-41", "INT-i12-42", "INT-l12-4", "INT-l12-13", "INT-l12-17"]
plan = open("docs/plan/ENGINE_REFACTOR_PLAN.md", encoding="utf-8").read().split("\n")
R = [r for r in csv.DictReader(open(f"{S}/12ap_SORT/rows_p1_12ap_sort.tsv", encoding="utf-8"), delimiter="\t") if r["state"] == "OPEN"]
lanes = {r["id"]: r for r in csv.DictReader(open(f"{S}/12ap_RELANE/lanes_12ap_relane.tsv", encoding="utf-8"), delimiter="\t")}
assert len(R) == 33, f"OPEN rows {len(R)}, not 33 (I4)"
assert all(i in lanes for i in P7), f"P7 ids not in the lane list of record: {[i for i in P7 if i not in lanes]} (I4)"
def row(i, sort_line=None):
    """the sort's line where it still begins with the id; else the one row with the id and six or more cells (R716(b))"""
    if sort_line and plan[int(sort_line) - 1].startswith(f"| {i} |"): return int(sort_line), plan[int(sort_line) - 1]
    hits = [n for n, l in enumerate(plan, 1) if l.startswith(f"| {i} |") and l.rstrip().endswith("|") and len(l.strip().strip("|").split(" | ")) >= 6]
    assert len(hits) == 1, f"{i}: {len(hits)} rows with six or more cells"
    return hits[0], plan[hits[0] - 1]
cols = ["unit", "unit_landed_at", "acceptance_tests_named", "collected_by_the_gate_of_record", "named_but_not_collected", "still_owed_by_its_own_words", "closed_by", "other_closing_words"]
out = []
for r in R:
    n, t = row(r["id"], r["plan_line"]); out.append([r["id"], "P1", r["class"], "P1", str(n), r["plan_line"], t] + [r[c] for c in cols])
for i in P7:
    n, t = row(i); L = lanes[i]; out.append([i, "P7-pin", L["class"], L["package"], str(n), "-", t] + ["-"] * len(cols))
with open(sys.argv[1], "w", encoding="utf-8") as f:
    f.write("\t".join(["id", "kind", "class", "package", "plan_line_head", "plan_line_sort", "row_text"] + cols) + "\n")
    for o in out: f.write("\t".join(x.replace("\t", " ") for x in o) + "\n")
moved = [o[0] for o in out if o[5] != "-" and o[4] != o[5]]
cells = {o[0]: len(o[6].strip().strip("|").split(" | ")) for o in out}
print(f"cells per row: {sorted(set(cells.values()))}; rows with fewer than six: {[k for k, v in cells.items() if v < 6]}")
print(f"rows {len(out)}: P1 OPEN {len(R)}, P7 pin {len(P7)}; P1 rows whose plan line moved since the sort: {moved or 'none'}; P7 lanes {[lanes[i]['lane'] for i in P7]}")

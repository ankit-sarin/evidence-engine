"""12ap-U42 item 0, 1b (R873(c)): the thirty-three closing notes, composed from 12ap_P1READ/verdicts_12ap_p1read.tsv and 12ap_SORT/rows_p1_12ap_sort.tsv, in the
closing note's form of record (INT-i12-10's, f9f455e): "*Note <date> (12ap-U42 item 0, R873(c)):* **CLOSED** on <unit> (`<full hashes>`), by R514: ... Class and
package unchanged. Counted until P1 closes (R607(d), R753(d)(ii))." Full hashes from the sort's unit_landed_at, resolved by git rev-parse. Each note is appended
to its row's last cell (the row of 12ap_P1READ/rows_12ap_p1read.tsv's plan line, which must begin "| <id> |"), nothing else in the row changed.
usage, repo root: python3 -I -B notes_u42.py <date> <notes out> [--apply]"""
import csv, re, subprocess, sys
S = "docs/session-reports/session-12"; DATE, OUT = sys.argv[1], sys.argv[2]; P = "docs/plan/ENGINE_REFACTOR_PLAN.md"
rd = lambda p: {r["id"]: r for r in csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE)}
V, SORT, ROWS = rd(f"{S}/12ap_P1READ/verdicts_12ap_p1read.tsv"), rd(f"{S}/12ap_SORT/rows_p1_12ap_sort.tsv"), rd(f"{S}/12ap_P1READ/rows_12ap_p1read.tsv")
full = lambda h: subprocess.run(["git", "rev-parse", "--verify", f"{h}^{{commit}}"], capture_output=True, text=True, check=True).stdout.strip()
tids = lambda cell: list(dict.fromkeys(x.split(" @ ")[0] for x in cell.split(" ; "))) if cell not in ("", "-") else []   # each test once, in the read's order
REST = {"B-F17": ("the pyproject read", "P7"), "INT-i12-5": ("attempt 1's path", "the decision made after the rehearsal"),
        "INT-i12-69": ("its recorded form", "P6's Phase A with migration 023"), "INT-m12-2": ("its check", "the first live-tier run"),
        "INT-w12-1": ("its arm", "the cloud work after the tag"), "INT-g12-1": ("a decision on locating every cited run", "the PI")}
END = "Class and package unchanged. Counted until P1 closes (R607(d), R753(d)(ii))."
def unit(i):
    s = SORT[i]; u = s["unit"].strip(); land = s["unit_landed_at"].strip()
    hs = [full(h) for h in re.findall(r"\b[0-9a-f]{7,40}\b", re.sub(r"^U\d\d:", "", land))]
    assert hs, (i, land)
    return u, ", ".join(f"`{h}`" for h in hs)
def tests(v):
    a, b = tids(v["tests_or_holds_first"]), tids(v["tests_or_holds_second"])
    if not a and not b: return "no collected test is named by either read of 12ap-P1READ"
    if set(a) == set(b): return "the collected tests both reads of 12ap-P1READ name, " + ", ".join(f"`{t}`" for t in a)
    part = lambda n, x: f"the {n} read names " + (", ".join(f"`{t}`" for t in x) if x else "none")
    return "the collected tests the reads of 12ap-P1READ name, " + "; ".join((part("first", a), part("second", b)))
notes = {}
for i, v in V.items():
    if v["kind"] != "P1":
        if i == "INT-h12-2":
            notes[i] = (f"*Note {DATE} (12ap-U42 item 0, R873(c)):* **CLOSED** by R873(c): its mechanism is refuted at HEAD by both reads of 12ap-P1READ "
                        f"(`verdicts_12ap_p1read.tsv`, holds \"no\" in each), U13, the comparison rehearsal, having run and closed (R670(b), R670(d)). {END}")
        continue
    u, h = unit(i); head = f"*Note {DATE} (12ap-U42 item 0, R873(c)):* **CLOSED** on {u} ({h}), by R514"
    if v["verdict_of_record"] == "CLOSABLE": notes[i] = f"{head}: {tests(v)}. {END}"
    elif i == "A-7":
        notes[i] = (f"{head}: its extract-path half, {tests(v)}. Its swallow at `scripts/run_pipeline.py:181` is C56's, in P7 (R873(b) decision 2). {END}")
    elif i in REST:
        what, where = REST[i]
        notes[i] = (f"{head}, capability beyond its test staying in its owning state (R514; R873(c)): {tests(v)}. Its remainder, {what}, goes to {where} "
                    f"(R873(b) decision 3). {END}")
assert len(notes) == 33 and "INT-l12-12" not in notes, (len(notes), sorted(set(V) - set(notes)))
open(OUT, "w", encoding="utf-8").write("".join(f"{i}\t{ROWS[i]['plan_line_head']}\t{n}\n" for i, n in notes.items()))
for i, n in notes.items(): print(f"{i}: {n}")
if "--apply" in sys.argv:
    L = open(P, encoding="utf-8", newline="").read().split("\n")
    for i, n in notes.items():
        k = int(ROWS[i]["plan_line_head"]) - 1; l = L[k]
        assert l.startswith(f"| {i} |") and l.endswith(" |"), (i, l[:60])
        L[k] = l[:-2] + " " + n + " |"
    open(P, "w", encoding="utf-8", newline="").write("\n".join(L)); print(f"applied {len(notes)} notes to {P}")

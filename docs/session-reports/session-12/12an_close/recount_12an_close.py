"""12an-CLOSE — the R510 recount for session 12an, from the plan. Read-only. No row was opened in 12an and no class moved; one unit landed (U35) and
one row closed (INT-j12-33), and the dated units lines moved twice (the 12an open's correction to 40 / 38, R853(c), and this closeout's 40 / 39), so
12am_close/recount_12am_close.py's own expectation (39 / 39) has not held since the 12an open (R854(c)).
usage, from the repository root:
    recount_12an_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> <plan at 7265c08> <plan at 0fa9748> <plan at 90e4f98> docs/plan/ENGINE_REFACTOR_PLAN.md
  (the first thirteen files are `git show <commit>:…` of the plan; the thirteenth is the plan at the 12am closeout, on which 12am's script's own
  expectation holds, so that script reproduces its JSON)
Writes recount_12an_close.json beside itself and prints it.
Baseline: 12am_close/recount_12am_close.py run on those thirteen plans, which must reproduce its committed JSON byte for byte (sha256
6f230d80…8c97, the 291 of the chain), and through it 12al_close/recount_12al_close.py (6d225449…354e), 12ak_close/recount_12ak_close.py and the
chain back to recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run this script in a scratch clone before a
commit (R673(b)).
Delta, read from the given plan: none in the rows. The row set, its classes and its packages are the baseline's; every table 12ak's script
reads is read again on the given plan and must yield the same rows (a row opened since would fail the assertion below). Its own expectation
(R859(b), E1 of the 12an-CLOSE brief): 291 rows, Class 1 / 2 / 3 = 95 / 59 / 137, 0 unclassed; no row opened; every package's rows the
baseline's; the fix_units field the baseline's; the plan's last dated fix-unit line 40 / 39 (R853(c)'s count); INT-j12-33 CLOSED and counted
(R859(b)), beside the rows the baseline counts closed. R510 for session 12an: rows in 0, rows out 0, no class move."""
import contextlib, hashlib, io, json, os, re, sys
ARGS = sys.argv[1:14]; PLAN = sys.argv[14]; D = "docs/session-reports/session-12"
BASE = f"{D}/12am_close/recount_12am_close.py"; BASE_JSON = f"{D}/12am_close/recount_12am_close.json"
BASE_SHA256 = "6f230d8077c1c7f506847a1aa754e7f689e61a81114073a46cffb05d9aa38c97"  # the 291 of the chain, the 12am closeout's committed JSON
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12am JSON is not the chain's 291"
G = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12am_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), G)
    except SystemExit as e: assert e.code == 0, "recount_12am_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12am_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12am_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0}
own, pk, cells, g = dict(G["own"]), dict(G["pk"]), G["cells"], G["g"]   # g: the 12ak script's names, as the 12am script holds them
fix_units_n = base["fix_units"]

# the given plan: the tables 12ak's script reads must hold the same rows there, and section L must hold no table of a later session
text = open(PLAN, encoding="utf-8").read()
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
reread = []
for n, TABLE in enumerate(g["TABLES"]):
    assert step2.count(TABLE) == 1, f"the table {TABLE} is not in section L once"
    body = step2.split(TABLE)[1]
    for later in g["TABLES"][n + 1:]:
        body = body.split(later)[0]
    reread += [cells(l)[0] for l in body.split("\n") if l.startswith("| INT-")]
assert reread == [o["id"] for o in g["opened"]], f"the 12ak tables hold other rows on this plan: {reread}"
later_tables = re.findall(r"^\*\*L \((12a[l-z]|12b[a-z]) additions[^)]*\)\.\*\*", step2, flags=re.M)
assert not later_tables, f"section L holds a table this script does not read: {later_tables}"
opened = []

dated = re.findall(r"^\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", text, flags=re.M)[-1]
from collections import Counter
per = Counter(own.values())
now = {"rows": len(own), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in own.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
bp = base["by_package_and_class"]["whole_list"]
CLOSED = ["INT-j12-33"]
row33 = [l for l in text.split("\n") if l.startswith("| INT-j12-33 ") and len(cells(l)) == 6]
expected = {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0, "rows_opened": [],
            "fix_units": base["fix_units"], "dated_units": 40, "dated_done": 39}
holds = (now == {k: expected[k] for k in ("rows", "class_1", "class_2", "class_3", "without_class")}
         and opened == []
         and by_package == bp
         and fix_units_n == expected["fix_units"]
         and all(r in own for r in CLOSED + base["closed_this_session_still_counted"])
         and len(row33) == 1 and "**CLOSED**" in row33[0] and own["INT-j12-33"] == "2"
         and (int(dated[0]), int(dated[1])) == (expected["dated_units"], expected["dated_done"]))
out = json.dumps({"baseline_12am": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "rows_opened": {"count": 0, "rows": []}, "class_moves": [], "now": now,
                  "r510_session_12an": {"rows_in": 0, "rows_in_ids": [], "rows_out": 0, "class_moves": 0},
                  "closed_this_session_still_counted": CLOSED,
                  "by_package_and_class": {"whole_list": by_package}, "fix_units": fix_units_n,
                  "fix_units_literal_12w": base["fix_units_literal_12w"],
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12an_close.json"), "w", encoding="utf-8") as f:
    f.write(out + "\n")
print(out)
sys.exit(0 if holds else 1)

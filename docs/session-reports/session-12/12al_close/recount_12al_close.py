"""12al-CLOSE — the R510 recount for session 12al, from the plan. Read-only. No row was opened in 12al and no class moved; one unit landed (U33) and
one row closed (INT-j12-31), so the dated units line moved and 12ak_close/recount_12ak_close.py's own expectation (39 / 37) no longer holds.
usage, from the repository root:
    recount_12al_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> <plan at 7265c08> docs/plan/ENGINE_REFACTOR_PLAN.md
  (the first eleven files are `git show <commit>:…` of the plan; the eleventh is the plan 12ak's recount ran on, its close's item 0, so that
  script reproduces its JSON)
Writes recount_12al_close.json beside itself and prints it.
Baseline: 12ak_close/recount_12ak_close.py run on those eleven plans, which must reproduce its committed JSON byte for byte (sha256
ab92b3e1…6066, the 291 of the chain), and through it 12ai_close/recount_12ai_close.py (7f1de39c…0f00, the 289) and the chain back to
recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run this script in a scratch clone before a commit (R673(b)).
Delta, read from the given plan: none in the rows. The row set, its classes and its packages are the baseline's; every table 12ak's script
reads is read again on the given plan and must yield the same rows (a row opened since would fail the assertion below). Its own expectation
(R845(b)): 291 rows, Class 1 / 2 / 3 = 95 / 59 / 137, 0 unclassed; no row opened; every package's rows the baseline's; the fix_units field the
baseline's; the plan's last dated fix-unit line 39 / 38; INT-j12-31 CLOSED and counted (R845(b)), beside the four the baseline counts closed.
R510 for session 12al: rows in 0, rows out 0, no class move."""
import contextlib, hashlib, io, json, os, re, sys
ARGS = sys.argv[1:12]; PLAN = sys.argv[12]; D = "docs/session-reports/session-12"
BASE = f"{D}/12ak_close/recount_12ak_close.py"; BASE_JSON = f"{D}/12ak_close/recount_12ak_close.json"
BASE_SHA256 = "ab92b3e16b817adc181075698ba5c5712610276f9a8b5d8f996c57ba3ae96066"  # the 291 of the chain, as the 12ak close and the 12al open record it
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12ak JSON is not the chain's 291"
g = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12ak_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), g)
    except SystemExit as e: assert e.code == 0, "recount_12ak_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12ak_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12ak_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0}
own, pk, cells = dict(g["own"]), dict(g["pk"]), g["cells"]
fix_units_n = base["fix_units"]

# the given plan: the two tables 12ak's script reads must hold the same rows there, and section L must hold no table of a later session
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
CLOSED = ["INT-j12-31"]
row31 = [l for l in text.split("\n") if l.startswith("| INT-j12-31 ") and len(cells(l)) == 6]
expected = {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0, "rows_opened": [],
            "fix_units": base["fix_units"], "dated_units": 39, "dated_done": 38}
holds = (now == {k: expected[k] for k in ("rows", "class_1", "class_2", "class_3", "without_class")}
         and opened == []
         and by_package == bp
         and fix_units_n == expected["fix_units"]
         and all(r in own for r in CLOSED + base["closed_this_session_still_counted"])
         and len(row31) == 1 and "**CLOSED**" in row31[0] and own["INT-j12-31"] == "2"
         and (int(dated[0]), int(dated[1])) == (expected["dated_units"], expected["dated_done"]))
out = json.dumps({"baseline_12ak": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "rows_opened": {"count": 0, "rows": []}, "class_moves": [], "now": now,
                  "r510_session_12al": {"rows_in": 0, "rows_in_ids": [], "rows_out": 0, "class_moves": 0},
                  "closed_this_session_still_counted": CLOSED,
                  "by_package_and_class": {"whole_list": by_package}, "fix_units": fix_units_n,
                  "fix_units_literal_12w": base["fix_units_literal_12w"],
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12al_close.json"), "w", encoding="utf-8") as f:
    f.write(out + "\n")
print(out)
sys.exit(0 if holds else 1)

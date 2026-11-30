"""12ak-CLOSE — the R510 recount with the "L (12ak additions, R836)" and "L (12ak additions, R839)" tables, from the plan. Read-only.
usage, from the repository root:
    recount_12ak_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> docs/plan/ENGINE_REFACTOR_PLAN.md
  (the first ten files are `git show <commit>:…` of the plan; the tenth is the plan 12ai's recount ran on, its close's item 0, so that
  script reproduces its JSON)
Writes recount_12ak_close.json beside itself and prints it.
Baseline: 12ai_close/recount_12ai_close.py run on those ten plans, which must reproduce its committed JSON byte for byte (sha256
7f1de39c…0f00, the 289 of the chain, which the 12aj closeout re-ran unchanged), and through it the chain back to recount_12l_r624.py. It
writes its own JSON beside itself, so run this script in a scratch clone before a commit (R673(b)).
Delta, read from the given plan: every row of the "L (12ak additions, R836)" and "L (12ak additions, R839)" tables enters with the leading
digit of its Class cell and the first package its Owning-package cell names, as 12ai_close/recount_12ai_close.py reads its table (R836(b):
INT-ak12-1; R839(c): INT-ak12-2). No class move. Its own expectation (R840(a), R837(a)): 291 rows, Class 1 / 2 / 3 = 95 / 59 / 137, 0
unclassed; rows opened [INT-ak12-1, INT-ak12-2] at ("1", "P1") and ("3", "P7"); P1 and P7 one row more than the baseline's, P4, P5 and P6
as the baseline's; the fix_units field the baseline's; the plan's last dated fix-unit line 39 / 37; INT-j12-18, INT-ak12-1, INT-l12-2 and
INT-j12-19 CLOSED and counted (R837(b), R840(b)). R510 for session 12ak: rows in 2, rows out 0, no class move."""
import contextlib, hashlib, io, json, os, re, sys
ARGS = sys.argv[1:11]; PLAN = sys.argv[11]; D = "docs/session-reports/session-12"
BASE = f"{D}/12ai_close/recount_12ai_close.py"; BASE_JSON = f"{D}/12ai_close/recount_12ai_close.json"
BASE_SHA256 = "7f1de39c4b6e1f09c60e904db1c66336d9a5efdcca34f92fc5d86b775f8f0f00"  # the 289 of the chain, as the 12ai and 12aj closes record it
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12ai JSON is not the chain's 289"
g = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12ai_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), g)
    except SystemExit as e: assert e.code == 0, "recount_12ai_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12ai_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12ai_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 289, "class_1": 94, "class_2": 59, "class_3": 136, "without_class": 0}
own, pk, cells = dict(g["own"]), dict(g["pk"]), g["cells"]
fix_units_n = base["fix_units"]

text = open(PLAN, encoding="utf-8").read()
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
TABLES = ["**L (12ak additions, R836).**", "**L (12ak additions, R839).**"]
opened = []
for n, TABLE in enumerate(TABLES):
    assert step2.count(TABLE) == 1, f"the table {TABLE} is not in section L once"
    body = step2.split(TABLE)[1]
    for later in TABLES[n + 1:]:
        body = body.split(later)[0]   # a table's rows end where the next 12ak table's head begins
    for line in body.split("\n"):
        if line.startswith("| INT-"):
            c = cells(line); assert c[0] not in own
            o = {"id": c[0], "class": c[2][0], "package": re.search(r"P\d", c[3]).group(0), "ruling": c[4]}
            opened.append(o); own[o["id"]] = o["class"]; pk[o["id"]] = o["package"]

dated = re.findall(r"^\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", text, flags=re.M)[-1]
from collections import Counter
per = Counter(own.values())
now = {"rows": len(own), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in own.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
bp = base["by_package_and_class"]["whole_list"]
CLOSED = ["INT-j12-18", "INT-ak12-1", "INT-l12-2", "INT-j12-19"]
expected = {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0, "rows_opened": ["INT-ak12-1", "INT-ak12-2"],
            "P1_rows": bp["P1"]["rows"] + 1, "P4_rows": bp["P4"]["rows"], "P5_rows": bp["P5"]["rows"], "P6_rows": bp["P6"]["rows"],
            "P7_rows": bp["P7"]["rows"] + 1, "fix_units": base["fix_units"], "dated_units": 39, "dated_done": 37}
holds = (now == {k: expected[k] for k in ("rows", "class_1", "class_2", "class_3", "without_class")}
         and [o["id"] for o in opened] == expected["rows_opened"]
         and [(o["class"], o["package"]) for o in opened] == [("1", "P1"), ("3", "P7")]
         and all(by_package[p]["rows"] == expected[f"{p}_rows"] for p in ("P1", "P4", "P5", "P6", "P7"))
         and fix_units_n == expected["fix_units"]
         and all(r in own for r in CLOSED)
         and (int(dated[0]), int(dated[1])) == (expected["dated_units"], expected["dated_done"]))
out = json.dumps({"baseline_12ai": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "rows_opened": {"count": len(opened), "rows": opened}, "class_moves": [], "now": now,
                  "r510_session_12ak": {"rows_in": len(opened), "rows_in_ids": [o["id"] for o in opened], "rows_out": 0, "class_moves": 0},
                  "closed_this_session_still_counted": CLOSED,
                  "by_package_and_class": {"whole_list": by_package}, "fix_units": fix_units_n,
                  "fix_units_literal_12w": base["fix_units_literal_12w"],
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12ak_close.json"), "w", encoding="utf-8") as f:
    f.write(out + "\n")
print(out)
sys.exit(0 if holds else 1)

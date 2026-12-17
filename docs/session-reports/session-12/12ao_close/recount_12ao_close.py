"""12ao-CLOSE — the R510 recount for session 12ao, with the "L (12ao additions, R863)" table, from the plan. Read-only. One row was opened in 12ao
(INT-ao12-1, R862(b)(3), R863(d)), one unit landed (U36) and one row closed (INT-i12-10), and the dated units line moved to 40 / 40, so
12an_close/recount_12an_close.py's own expectation (no table later than 12ak's; 40 / 39) does not hold on the plan after the 12ao closeout's item 0.
usage, from the repository root:
    recount_12ao_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> <plan at 7265c08> <plan at 0fa9748> <plan at 90e4f98> <plan at 12f9437> docs/plan/ENGINE_REFACTOR_PLAN.md
  (the first fourteen files are `git show <commit>:…` of the plan; the fourteenth is the plan at the 12an closeout, on which 12an's script's own
  expectation holds, so that script reproduces its JSON)
Writes recount_12ao_close.json beside itself and prints it.
Baseline: 12an_close/recount_12an_close.py run on those fourteen plans, which must reproduce its committed JSON byte for byte (sha256
1eb9f15f…428d, the 291 of the chain), and through it 12am_close/recount_12am_close.py, 12al_close/recount_12al_close.py,
12ak_close/recount_12ak_close.py and the chain back to recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run
this script in a scratch clone before a commit (R673(b)).
Delta, read from the given plan, in 12ak_close/recount_12ak_close.py's form for a table opened in the session: every row of the "L (12ao
additions, R863)" table enters with the leading digit of its Class cell and the first package its Owning-package cell names (R863(d):
INT-ao12-1). Every table 12ak's script reads is read again on the given plan, each cut where the next table's head begins, and must yield the
same rows; section L holds no table later than the 12ao one. No class move. Its own expectation (R863(b), (d); E1 of the 12ao-CLOSE brief): 292
rows, Class 1 / 2 / 3 = 95 / 59 / 138, 0 unclassed; rows opened [INT-ao12-1] at ("3", "P7"); P7 one row more than the baseline's and every
other package the baseline's; the fix_units field the baseline's; the plan's last dated fix-unit line 40 / 40 (R853(c)'s count); INT-i12-10
CLOSED and counted (R863(b)), beside the rows the baseline counts closed. R510 for session 12ao: rows in 1, rows out 0, no class move."""
import contextlib, hashlib, io, json, os, re, sys
ARGS = sys.argv[1:15]; PLAN = sys.argv[15]; D = "docs/session-reports/session-12"
BASE = f"{D}/12an_close/recount_12an_close.py"; BASE_JSON = f"{D}/12an_close/recount_12an_close.json"
BASE_SHA256 = "1eb9f15fb57544ac57c8c30178bcdfae0b33f2d827264e2d035166e89ed3428d"  # the 291 of the chain, the 12an closeout's committed JSON
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12an JSON is not the chain's 291"
G = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12an_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), G)
    except SystemExit as e: assert e.code == 0, "recount_12an_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12an_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12an_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 291, "class_1": 95, "class_2": 59, "class_3": 137, "without_class": 0}
own, pk, cells, g = dict(G["own"]), dict(G["pk"]), G["cells"], G["g"]   # g: the 12ak script's names, as the chain holds them
fix_units_n = base["fix_units"]

# the given plan: the tables 12ak's script reads hold the same rows there; the 12ao table's rows enter; no table later than it
text = open(PLAN, encoding="utf-8").read()
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
TABLES = ["**L (12ao additions, R863).**"]
ALL = g["TABLES"] + TABLES
reread = []
for n, TABLE in enumerate(g["TABLES"]):
    assert step2.count(TABLE) == 1, f"the table {TABLE} is not in section L once"
    body = step2.split(TABLE)[1]
    for later in ALL[n + 1:]:
        body = body.split(later)[0]   # a table's rows end where the next table's head begins
    reread += [cells(l)[0] for l in body.split("\n") if l.startswith("| INT-")]
assert reread == [o["id"] for o in g["opened"]], f"the 12ak tables hold other rows on this plan: {reread}"
opened = []
for n, TABLE in enumerate(TABLES):
    assert step2.count(TABLE) == 1, f"the table {TABLE} is not in section L once"
    body = step2.split(TABLE)[1]
    for later in TABLES[n + 1:]:
        body = body.split(later)[0]
    for line in body.split("\n"):
        if line.startswith("| INT-"):
            c = cells(line); assert c[0] not in own
            o = {"id": c[0], "class": c[2][0], "package": re.search(r"P\d", c[3]).group(0), "ruling": c[4]}
            opened.append(o); own[o["id"]] = o["class"]; pk[o["id"]] = o["package"]
heads = re.findall(r"^\*\*L \((12[a-z]+) additions[^)]*\)\.\*\*", step2, flags=re.M)
assert heads[-1] == "12ao" and heads.count("12ao") == 1, f"section L's last table is not the 12ao one: {heads[-3:]}"

dated = re.findall(r"^\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", text, flags=re.M)[-1]
from collections import Counter
per = Counter(own.values())
now = {"rows": len(own), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in own.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
bp = base["by_package_and_class"]["whole_list"]
CLOSED = ["INT-i12-10"]
row10 = [l for l in text.split("\n") if l.startswith("| INT-i12-10 ") and len(cells(l)) == 6]
expected = {"rows": 292, "class_1": 95, "class_2": 59, "class_3": 138, "without_class": 0, "rows_opened": ["INT-ao12-1"],
            "P7_rows": bp["P7"]["rows"] + 1, "fix_units": base["fix_units"], "dated_units": 40, "dated_done": 40}
holds = (now == {k: expected[k] for k in ("rows", "class_1", "class_2", "class_3", "without_class")}
         and [o["id"] for o in opened] == expected["rows_opened"]
         and [(o["class"], o["package"]) for o in opened] == [("3", "P7")]
         and by_package["P7"]["rows"] == expected["P7_rows"]
         and all(by_package[p] == bp[p] for p in bp if p != "P7") and set(by_package) == set(bp)
         and fix_units_n == expected["fix_units"]
         and all(r in own for r in CLOSED + base["closed_this_session_still_counted"])
         and len(row10) == 1 and "**CLOSED**" in row10[0] and own["INT-i12-10"] == "1"
         and (int(dated[0]), int(dated[1])) == (expected["dated_units"], expected["dated_done"]))
out = json.dumps({"baseline_12an": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "rows_opened": {"count": len(opened), "rows": opened}, "class_moves": [], "now": now,
                  "r510_session_12ao": {"rows_in": len(opened), "rows_in_ids": [o["id"] for o in opened], "rows_out": 0, "class_moves": 0},
                  "closed_this_session_still_counted": CLOSED,
                  "by_package_and_class": {"whole_list": by_package}, "fix_units": fix_units_n,
                  "fix_units_literal_12w": base["fix_units_literal_12w"],
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12ao_close.json"), "w", encoding="utf-8") as f:
    f.write(out + "\n")
print(out)
sys.exit(0 if holds else 1)

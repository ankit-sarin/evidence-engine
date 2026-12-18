"""12ap-CLOSE — the R510 recount at P1's close (R876(c), R869(d)), from the plan. Read-only on the repository. No row was opened in 12ap; one unit landed
(U42) and INT-l12-12 closed on it at the 12ap closeout's item 0, whose dated units line records P1's close: from that line a CLOSED pre-tag row is no longer
counted (R753(d)(ii), R876(c)), and R510 for this package close records the rows out (every row CLOSED at that line) and the rows in (none).
usage, from the repository root:
    recount_12ap_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> <plan at 7265c08> <plan at 0fa9748> <plan at 90e4f98> <plan at 12f9437> <plan at 84339c2> docs/plan/ENGINE_REFACTOR_PLAN.md
  (the first fifteen files are `git show <commit>:…` of the plan; the fifteenth is the plan at the 12ao closeout, on which 12ao's script's own
  expectation holds, so that script reproduces its JSON)
Writes recount_12ap_close.json beside itself and prints it.
Baseline: 12ao_close/recount_12ao_close.py run on those fifteen plans, which must reproduce its committed JSON byte for byte (sha256 073c1fa5…182a, the
292 of the chain), and through it the chain back to recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run this script in a
scratch clone before a commit (R673(b)).
Delta, read from the given plan (R876(c)): the plan holds the one dated units line that records P1's close ("*Dated … (12ap-CLOSE item 0, R876(b),
R876(c)):*", "P1 closed"); each row of the chain is found in the plan's Step 2 by its first cell (an id with a part letter, "X(a)", by its row X), as
12ap_SORT/census_rows_12ap_sort.py finds it; a row whose line carries the closing mark "**CLOSED**" (bare or dated), with no later note that reopens
it, leaves the count. Section L holds no table later than the 12ao one (no row opened). No class move. Its own expectation (R876(c); E2 of the
12ap-CLOSE brief): rows in 0; every P1 row out (64); INT-j12-51 and INT-h12-2 among the rows out; the rows left 292 less the rows out; the plan's last
dated fix-unit line 41 / 41."""
import contextlib, hashlib, io, json, os, re, sys
from collections import Counter
ARGS = sys.argv[1:16]; PLAN = sys.argv[16]; D = "docs/session-reports/session-12"
BASE = f"{D}/12ao_close/recount_12ao_close.py"; BASE_JSON = f"{D}/12ao_close/recount_12ao_close.json"
BASE_SHA256 = "073c1fa5ddcce605347ac00d0403daabb98e22d92b8a762040f3884518fc182a"  # the 292 of the chain, the 12ao closeout's committed JSON
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12ao JSON is not the chain's 292"
G = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12ao_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), G)
    except SystemExit as e: assert e.code == 0, "recount_12ao_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12ao_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12ao_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 292, "class_1": 95, "class_2": 59, "class_3": 138, "without_class": 0}
own, pk, cells = dict(G["own"]), dict(G["pk"]), G["cells"]

# the given plan
text = open(PLAN, encoding="utf-8").read(); L = text.split("\n")
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
heads = re.findall(r"^\*\*L \((12[a-z]+) additions[^)]*\)\.\*\*", step2, flags=re.M)
assert heads[-1] == "12ao" and heads.count("12ao") == 1, f"section L's last table is not the 12ao one (a row opened in 12ap?): {heads[-3:]}"
closeline = [l for l in L if l.startswith("*Dated ") and "(12ap-CLOSE item 0, R876(b), R876(c)):*" in l and "P1 closed" in l]
assert len(closeline) == 1, f"the dated units line recording P1's close is not in the plan once: {len(closeline)}"
dated = re.findall(r"^\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", text, flags=re.M)[-1]

# each row's line in Step 2, by its first cell, as the sort finds it; the closing mark by the sort's rule
MARK = re.compile(r"\*\*CLOSED(?: 20\d\d-\d\d-\d\d)?\*\*"); REOPEN = re.compile(r"this row is reopened for")
a = next(i for i, l in enumerate(L) if l.startswith("## Step 2 ")); z = L.index("## Step 3 — Solutions")
lines = {}
for i in range(a, z):
    if L[i].startswith("| "): lines.setdefault(L[i].strip().strip("|").split(" | ")[0].strip().strip("*` "), []).append(L[i])
def closed(t):
    m = list(MARK.finditer(t)); return bool(m) and not REOPEN.search(t, m[-1].end())
state, located = {}, {}
for rid in own:
    key = rid if rid in lines else (rid.split("(")[0] if re.fullmatch(r"\S+\([a-z]\)", rid) else rid)
    w = lines.get(key, []); located[rid] = len(w)
    assert len(w) >= 1, f"{rid}: not found in Step 2"
    state[rid] = closed(w[0])
out_ids = sorted(r for r in own if state[r]); left = {r: c for r, c in own.items() if not state[r]}
per = Counter(left.values())
now = {"rows": len(left), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in left.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
out_by = {}
for rid in out_ids: out_by.setdefault(pk[rid], Counter())[own[rid]] += 1
out_by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(out_by.items())}
p1 = sorted(r for r in own if pk[r] == "P1")
expected = {"rows_in": 0, "p1_rows_out": len(p1), "among_out": ["INT-j12-51", "INT-h12-2"], "rows_left": 292 - len(out_ids), "dated_units": 41, "dated_done": 41}
holds = (all(state[r] for r in p1) and len(p1) == 64 and all(r in out_ids for r in expected["among_out"])
         and now["rows"] == expected["rows_left"] and (int(dated[0]), int(dated[1])) == (expected["dated_units"], expected["dated_done"]))
res = json.dumps({"baseline_12ao": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "p1_close_line": closeline[0][:120] + "…",
                  "r510_p1_close": {"rows_in": 0, "rows_in_ids": [], "rows_out": len(out_ids), "rows_out_ids": out_ids, "class_moves": 0,
                                    "rows_out_by_package_and_class": out_by_package},
                  "rows_found_more_than_once_in_step2": sorted(r for r, n in located.items() if n > 1),
                  "now": now, "by_package_and_class": {"whole_list": by_package},
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12ap_close.json"), "w", encoding="utf-8") as f:
    f.write(res + "\n")
print(res)
sys.exit(0 if holds else 1)

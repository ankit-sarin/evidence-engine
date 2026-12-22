"""12at-CLOSE — the R510 recount at the wording batch's close (R883(b) clause 7, R897(e), R898(d)), from the plan. Read-only on the repository. No row was
opened in 12aq to 12at; no fix unit landed. The wording batch, the first fast package, merged at ec4c5e4, and the item 0 of 12at-FL7 (86cb17f, R897(b) and
R897(d)) marked rows CLOSED: a row whose line carries the closing mark at that commit leaves the count.
usage, from the repository root:
    recount_12at_close.py <plan at d7bafc4> <plan at 8b2c388> <plan at 1e15b50> <plan at 8659035> <plan at 52be363> <plan at 95873b5> <plan at 2f73fd6> <plan at df3e721> <plan at 4884bc3> <plan at 45980ce> <plan at 7265c08> <plan at 0fa9748> <plan at 90e4f98> <plan at 12f9437> <plan at 84339c2> <plan at 8282028> <plan at 86cb17f>
  (the seventeen files are `git show <commit>:…` of the plan; the sixteenth is the plan at the 12ap closeout's item 0, on which 12ap's script's own
  expectation holds, so that script reproduces its JSON; the seventeenth is the plan at 12at-FL7's item 0, on which the delta is read)
Writes recount_12at_close.json beside itself and prints it.
Baseline: 12ap_close/recount_12ap_close.py run on the first sixteen plans, which must reproduce its committed JSON byte for byte (sha256 19a05384…1e42, the
226 of the chain), and through it the chain back to recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run this script in a
scratch clone before a commit (R673(b)).
Delta, read from the seventeenth plan (R897): each row the 12ap recount left is found in that plan's Step 2 by its first cell, by 12ap's script's own rule
(an id with a part letter, "X(a)", by its row X); a row whose line carries the closing mark "**CLOSED**" (bare or dated), with no later note that reopens
it, leaves the count, 12ap's script's `closed`. Section L holds no table later than the 12ao one (no row opened). No class move. Its own expectation (X3 of
the 12at-CLOSE brief): rows in 0; rows out nineteen, the seventeen of R897(b) with A-9 and I20 (R897(d)), all Class 3 in P7; the rows left 207, by class
69 / 33 / 105, P7 holding 102; the plan's last dated fix-unit line 41 / 41."""
import contextlib, hashlib, io, json, os, re, sys
from collections import Counter
assert len(sys.argv) == 18, "seventeen plans"
ARGS = sys.argv[1:17]; PLAN = sys.argv[17]; D = "docs/session-reports/session-12"
BASE = f"{D}/12ap_close/recount_12ap_close.py"; BASE_JSON = f"{D}/12ap_close/recount_12ap_close.json"
BASE_SHA256 = "19a05384d332037f3ffb67a88e8d14963127ed1e37e5c33548402167ff2a1e42"  # the 226 of the chain, the 12ap closeout's committed JSON
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12ap JSON is not the chain's 226"
G = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12ap_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), G)
    except SystemExit as e: assert e.code == 0, "recount_12ap_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12ap_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12ap_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 226, "class_1": 69, "class_2": 33, "class_3": 124, "without_class": 0}
own, pk, closed = dict(G["left"]), dict(G["pk"]), G["closed"]
assert len(own) == 226

# the given plan
text = open(PLAN, encoding="utf-8").read(); L = text.split("\n")
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
heads = re.findall(r"^\*\*L \((12[a-z]+) additions[^)]*\)\.\*\*", step2, flags=re.M)
assert heads[-1] == "12ao" and heads.count("12ao") == 1, f"section L's last table is not the 12ao one (a row opened since?): {heads[-3:]}"
dated = re.findall(r"^\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", text, flags=re.M)[-1]

# each row's line in Step 2, by its first cell, by 12ap's script's rule
a = next(i for i, l in enumerate(L) if l.startswith("## Step 2 ")); z = L.index("## Step 3 — Solutions")
lines = {}
for i in range(a, z):
    if L[i].startswith("| "): lines.setdefault(L[i].strip().strip("|").split(" | ")[0].strip().strip("*` "), []).append(L[i])
state, located = {}, {}
for rid in own:
    key = rid if rid in lines else (rid.split("(")[0] if re.fullmatch(r"\S+\([a-z]\)", rid) else rid)
    w = lines.get(key, []); located[rid] = len(w)
    assert len(w) >= 1, f"{rid}: not found in Step 2"
    state[rid] = closed(w[0])
# rows in: a six-cell INT- row of this plan that the sixteenth plan does not hold
six = lambda t: {l.strip().strip("|").split(" | ")[0].strip() for l in t.split("\n") if l.startswith("| INT-") and len(l.strip().strip("|").split(" | ")) == 6}
in_ids = sorted(six(text) - six(open(ARGS[15], encoding="utf-8").read()))
out_ids = sorted(r for r in own if state[r]); left = {r: c for r, c in own.items() if not state[r]}
per = Counter(left.values())
now = {"rows": len(left), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in left.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
out_by = {}
for rid in out_ids: out_by.setdefault(pk[rid], Counter())[own[rid]] += 1
out_by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(out_by.items())}
expected = {"rows_in": 0, "rows_out": 19, "rows_out_ids": sorted(["A-4a", "A-8", "HK-WITHMODEL", "INT-g12-3", "INT-g12-5", "INT-i12-40", "INT-i12-78", "INT-i12-79", "INT-i12-80",
            "INT-i12-81", "INT-i12-82", "INT-i12-85", "INT-i12-86", "INT-i12-88", "INT-i12-89", "INT-l12-5", "INT-l12-21", "A-9", "I20"]),
            "rows_left": 207, "by_class": [69, 33, 105], "p7_left": 102, "dated_units": 41, "dated_done": 41}
holds = (in_ids == [] and out_ids == expected["rows_out_ids"] and out_by_package == {"P7": {"class_1": 0, "class_2": 0, "class_3": 19, "rows": 19}}
         and now["rows"] == 207 and [now["class_1"], now["class_2"], now["class_3"]] == expected["by_class"] and by_package["P7"]["rows"] == 102
         and (int(dated[0]), int(dated[1])) == (41, 41))
res = json.dumps({"baseline_12ap": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "delta_plan_sha256": hashlib.sha256(text.encode()).hexdigest(),
                  "r510_wording_batch_close": {"rows_in": len(in_ids), "rows_in_ids": in_ids, "rows_out": len(out_ids), "rows_out_ids": out_ids, "class_moves": 0,
                                               "rows_out_by_package_and_class": out_by_package},
                  "rows_found_more_than_once_in_step2": sorted(r for r, n in located.items() if n > 1),
                  "now": now, "by_package_and_class": {"whole_list": by_package},
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12at_close.json"), "w", encoding="utf-8") as f:
    f.write(res + "\n")
print(res)
sys.exit(0 if holds else 1)

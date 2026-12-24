"""12av-CLOSE — the R510 recount at the third fast package's close (R883(b) clause 7, R908(b), R910(b), R910(d)), from the plan. Read-only on the repository.
No fix unit landed. The third fast package, merged at e5433d2, and the item 0 of 12av-FL7 (ad9da8f, R908(b)) marked rows CLOSED: a row whose line carries the
closing mark leaves the count; and one row was opened at this closeout's item 0 (948138f, R910(b)): it enters it.
usage, from the repository root:
    recount_12av_close.py <the eighteen plans recount_12au_close.py takes, in its order> <plan at 948138f>
  (the nineteen files are `git show <commit>:…` of the plan; the first eighteen are at d7bafc4 8b2c388 1e15b50 8659035 52be363 95873b5 2f73fd6 df3e721 4884bc3
  45980ce 7265c08 0fa9748 90e4f98 12f9437 84339c2 8282028 86cb17f fe63c55; the nineteenth is the plan at this closeout's item 0, on which the delta is read)
Writes recount_12av_close.json beside itself and prints it.
Baseline: 12au_close/recount_12au_close.py run on the first eighteen plans, which must reproduce its committed JSON byte for byte (sha256 85c79f4b…9a57, the
203 of the chain), and through it the chain back to recount_12l_r624.py. Each script of the chain writes its own JSON beside itself, so run this script in a
scratch clone before a commit (R673(b)).
Delta, read from the nineteenth plan, two things. Out (R908(b)): each row the 12au recount left is found in that plan's Step 2 by its first cell, by 12ap's
script's own rule (an id with a part letter, "X(a)", by its row X); a row whose line carries the closing mark "**CLOSED**" (bare or dated), with no later note
that reopens it, leaves the count, 12ap's script's `closed`. In (R910(b)): a six-cell INT- row that the plan at fe63c55 does not hold enters the count, with
the class (the leading digit of its Class cell) and the package (the first token of its Owning-package cell) its own cells give; section L's last table is the
12av one and holds that row alone. No class move. Its own expectation (X3 of the 12av-CLOSE brief): rows in one, INT-av12-1, Class 1 in P4; rows out two,
INT-i12-17 and INT-j12-9, both Class 1 in P4; 203 less two and one more leaves 202, by class 68 / 33 / 101, P4 holding 34; the plan's last dated fix-unit
line 41 / 41."""
import contextlib, hashlib, io, json, os, re, sys
from collections import Counter
assert len(sys.argv) == 20, "nineteen plans"
ARGS = sys.argv[1:19]; PLAN = sys.argv[19]; D = "docs/session-reports/session-12"
BASE = f"{D}/12au_close/recount_12au_close.py"; BASE_JSON = f"{D}/12au_close/recount_12au_close.json"
BASE_SHA256 = "85c79f4b1f13bce8c2adf1c7479b03b952922c4a56611d9a31d4c259e71a9a57"  # the 203 of the chain, the 12au closeout's committed JSON
committed = open(BASE_JSON, encoding="utf-8").read()
assert hashlib.sha256(committed.encode()).hexdigest() == BASE_SHA256, "the 12au JSON is not the chain's 203"
G = {"__file__": os.path.abspath(BASE)}; argv = sys.argv; sys.argv = ["recount_12au_close.py", *ARGS]
buf = io.StringIO()
with contextlib.redirect_stdout(buf):
    try: exec(open(BASE, encoding="utf-8").read(), G)
    except SystemExit as e: assert e.code == 0, "recount_12au_close.py no longer reproduces"
sys.argv = argv
assert open(BASE_JSON, encoding="utf-8").read() == committed, "recount_12au_close.py rewrote its committed JSON differently"
assert buf.getvalue() == committed, "recount_12au_close.py's output is not its committed JSON"
base = json.loads(buf.getvalue())
assert base["now"] == {"rows": 203, "class_1": 69, "class_2": 33, "class_3": 101, "without_class": 0}
own, pk, closed = dict(G["left"]), dict(G["pk"]), G["closed"]
assert len(own) == 203

# the given plan
text = open(PLAN, encoding="utf-8").read(); L = text.split("\n")
step2 = text[text.index("\n### L. "):text.index("\n### Not engine defects")]
heads = re.findall(r"^\*\*L \((12[a-z]+) additions[^)]*\)\.\*\*", step2, flags=re.M)
assert heads[-2:] == ["12ao", "12av"] and heads.count("12av") == 1, f"section L's last two tables are not the 12ao and the 12av ones: {heads[-3:]}"
last_table = [l.strip().strip("|").split(" | ")[0].strip() for l in step2[step2.index("\n**L (12av additions"):].split("\n") if l.startswith("| ") and not l.startswith(("| # |", "| --- |"))]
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
# rows in: a six-cell INT- row of this plan that the eighteenth plan (fe63c55) does not hold, with its own cells' class and package
six = lambda t: {(c := [x.strip() for x in l.strip().strip("|").split(" | ")])[0]: (c[2][:1], c[3].split()[0]) for l in t.split("\n") if l.startswith("| INT-") and len(l.strip().strip("|").split(" | ")) == 6}
rows6 = six(text); in_ids = sorted(set(rows6) - set(six(open(ARGS[17], encoding="utf-8").read())))
assert last_table == in_ids and not set(in_ids) & set(own), f"the 12av table does not hold the rows in alone: {last_table} {in_ids}"
assert all(rows6[r][0] in "123" and re.fullmatch(r"P\d", rows6[r][1]) for r in in_ids) and not any(closed(lines[r][0]) for r in in_ids)
out_ids = sorted(r for r in own if state[r]); left = {r: c for r, c in own.items() if not state[r]}
left_before = len(left)
for r in in_ids: left[r] = rows6[r][0]; pk[r] = rows6[r][1]
per = Counter(left.values())
now = {"rows": len(left), "class_1": per["1"], "class_2": per["2"], "class_3": per["3"], "without_class": per["none"]}
table = {}
for rid, c in left.items(): table.setdefault(pk[rid], Counter())[c] += 1
by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(table.items())}
out_by = {}
for rid in out_ids: out_by.setdefault(pk[rid], Counter())[own[rid]] += 1
out_by_package = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(out_by.items())}
expected = {"rows_in": 1, "rows_in_ids": ["INT-av12-1"], "rows_out": 2, "rows_out_ids": ["INT-i12-17", "INT-j12-9"],
            "rows_left": 202, "by_class": [68, 33, 101], "p4_left": 34, "dated_units": 41, "dated_done": 41}
holds = (in_ids == expected["rows_in_ids"] and rows6["INT-av12-1"] == ("1", "P4") and left_before == 201 and out_ids == expected["rows_out_ids"] and out_by_package == {"P4": {"class_1": 2, "class_2": 0, "class_3": 0, "rows": 2}}
         and now["rows"] == 202 and [now["class_1"], now["class_2"], now["class_3"]] == expected["by_class"] and by_package["P4"]["rows"] == 34
         and (int(dated[0]), int(dated[1])) == (41, 41))
res = json.dumps({"baseline_12au": base["now"], "baseline_json_sha256": hashlib.sha256(committed.encode()).hexdigest(),
                  "delta_plan_sha256": hashlib.sha256(text.encode()).hexdigest(),
                  "r510_third_fast_package_close": {"rows_in": len(in_ids), "rows_in_ids": in_ids, "rows_in_class_and_package": {r: list(rows6[r]) for r in in_ids}, "rows_out": len(out_ids), "rows_out_ids": out_ids, "class_moves": 0,
                                               "rows_out_by_package_and_class": out_by_package},
                  "rows_found_more_than_once_in_step2": sorted(r for r, n in located.items() if n > 1),
                  "now": now, "by_package_and_class": {"whole_list": by_package},
                  "fix_units_dated_lines": {"units": int(dated[0]), "done": int(dated[1])},
                  "expected": expected, "expected_holds": holds}, indent=1, sort_keys=True, ensure_ascii=False)
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "recount_12av_close.json"), "w", encoding="utf-8") as f:
    f.write(res + "\n")
print(res)
sys.exit(0 if holds else 1)

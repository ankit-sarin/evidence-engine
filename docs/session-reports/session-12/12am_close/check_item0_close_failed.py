"""12am-CLOSE item-0 check, written for this brief (R794(i), R772(c)) from the 12al closeout's check_item0_close.py (0fa9748): one block (R851,
from Section 1), one row CLOSED, the dated units line with its clause, the brief file; no standing rule. It first prints what its line filter does
with an empty line and with a header line. Read-only; run from the repo root after `git add`; prints its evidence; exits 0 only if every
assertion holds. Per-commit values from the arguments or the files checked (R742(b)); every place found from HEAD's lines and the staged
diff's hunks.
usage: python3 -I -B check_item0_close.py <scratch dir>"""
import hashlib, json, re, subprocess, sys
S = sys.argv[1]; P = "docs/plan/ENGINE_REFACTOR_PLAN.md"
RULES = ["docs/plan/STANDING_RULES.md", "docs/plan/standing_rules_ids.txt", "docs/plan/standing_rules_glosses.json"]
O = "docs/session-reports/session-12/12am_open"; BRIEF = "docs/session-reports/session-12/12am_CLOSE/brief_12am_CLOSE.md"
BLOCKS = [(249, "R851")]; RF = {t: f"{O}/{t.lower()}.txt" for _, t in BLOCKS}; PREV0 = "R850"; ROWS = ["INT-j12-32"]; ENGINE = "c653598e2f25f2a1bbdaff6522d5317c7361dad1"
TAG = BLOCKS[-1][1]
MINUS = lambda l: l.startswith("-") and not l.startswith("---")   # a removed line of a -U0 diff
print("line filter self-test (a removed line is one that starts with '-' and is not the '---' header):", [(repr(x), MINUS(x)) for x in ("", "--- a/plan", "+++ b/plan", "@@ -1 +1 @@", "-| INT-x |", "+| INT-x |")])
run = lambda *a: subprocess.run(list(a), capture_output=True, text=True, check=True).stdout
head = lambda p: run("git", "show", f"HEAD:{p}"); staged = lambda p: run("git", "show", f":{p}")
sha = lambda b: hashlib.sha256(b).hexdigest(); fails = []
def ok(c, m): print(("PASS " if c else "FAIL ") + m); c or fails.append(m)
six = lambda l: l.startswith("| INT-") and len(l.strip().strip("|").split(" | ")) == 6
got = {tuple(l.split("\t")) for l in run("git", "diff", "--cached", "--name-status").split("\n")[:-1]}
ok(got == {("M", P), ("A", BRIEF)} | {("A", f) for f in RF.values()}, f"staged set is exactly the three paths, the plan, r851.txt and the brief file: {sorted(got)}")
ok(run("git", "diff", "--name-only") == "" and run("git", "ls-files", "--others", "--exclude-standard") == "", "nothing unstaged, nothing untracked")
ns = run("git", "diff", "--cached", "--numstat"); print("numstat:\n" + ns.rstrip())
num = {l.split("\t")[2]: (int(l.split("\t")[0]), int(l.split("\t")[1])) for l in ns.strip().split("\n")}
br = staged(BRIEF); brb = br.encode(); print(f"brief file: sha256 {sha(brb)}, {len(brb)} B, {brb.count(b'\n')} lines")
ok(br.startswith("CLAUDE CODE\n") and br.endswith("  STOP-12AM-CLOSE\n") and not br.endswith("\n\n"), "brief file runs 'CLAUDE CODE' through the STOP-12AM-CLOSE line, one trailing newline")
m = re.search(r"r851\.txt: sha256 ([0-9a-f]{64}),\n\s+(\d+) bytes, (\d+) lines, one trailing newline\.", br)
raw = staged(RF["R851"]).encode(); g = (sha(raw), len(raw), raw.count(b"\n"))
ok(bool(m) and g == (m.group(1), int(m.group(2)), int(m.group(3))), f"{RF['R845']} = {g[0][:8]}…, {g[1]} B, {g[2]} lines, equal to Section 1's hash")
ok(br.split("===== BEGIN r851.txt =====\n")[1].split("===== END r851.txt =====")[0] == staged(RF["R851"]), "the brief's r851.txt section equal to the staged r851.txt")
today = run("date", "-u", "+%F").strip(); prev = PREV0
for n, t in BLOCKS:
    r = subprocess.run(["python3", "-I", "docs/session-reports/tools/transcribe_ruling.py", RF[t], str(n), f"{S}/block{n}.json", "--check-plan", P], capture_output=True, text=True)
    ok(r.returncode == 0, (r.stdout + r.stderr).strip())
    meta = json.load(open(f"{S}/block{n}.json"))
    ok(meta["transcribed"] == today and meta["tag"] == t and meta["prev_ends"] == prev, f"block{n}.json transcribed {meta['transcribed']} = today's UTC date; tag {meta['tag']}; prev_ends {meta['prev_ends']}")
    prev = t
old, new = head(P), staged(P); OL, NL = old.split("\n"), new.split("\n")
def delivered(row):
    a = f"----- BEGIN delivered, {row} -----\n"; i = br.index(a) + len(a)
    ls = [l for l in br[i:br.index(f"----- END delivered, {row} -----", i)].split("\n") if l.strip()]; assert len(ls) == 1; return ls[0].strip()
idx = {}
for row in ROWS:
    j = [i for i, l in enumerate(OL) if l.startswith(f"| {row} ") and six(l)]; ok(len(j) == 1, f"one six-cell {row} row at HEAD (line {[x + 1 for x in j]})"); idx[row] = j[0]
exp = list(OL)
HUNKS = [(int(m.group(1)), int(m.group(2) or 1), int(m.group(4) or 1)) for m in
         re.finditer(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@", run("git", "diff", "--cached", "-U0", "--", P), flags=re.M)]
above = lambda j: sum(nn - on for a, on, nn in HUNKS if (a if on else a + 1) + on - 1 < j + 1)   # lines inserted above HEAD line j + 1 (R838(b), R742(b))
for row, j in idx.items():
    want = OL[j][:-2].rstrip() + f" *Note {today} (12am-CLOSE item 0, R851(b)):* **CLOSED** on U34 (`{ENGINE}`), by R514: {delivered(row)} Class and package unchanged. Counted until P1 closes (R607(d), R753(d)(ii)). |"
    k = j + above(j)
    ok(NL[k] == want and six(NL[k]) and OL[j].strip().strip("|").split(" | ")[:5] == NL[k].strip().strip("|").split(" | ")[:5],
       f"{row} (HEAD line {j + 1}, staged line {k + 1}: {above(j)} lines inserted above it): HEAD's row + the tagged CLOSED note in the model's form at the end of its last cell, the delivered text the brief's; six cells; first five cells unchanged")
    exp[j] = want
W12 = "**L (12w additions, R707).**"
units = lambda L: [i for i, l in enumerate(L) if l.startswith("*Dated ") and L[i + 1] == "" and (L[i + 2].startswith(W12) or L[i + 2].startswith("*Dated "))]
last = max(i for i in units(OL) if OL[i + 2].startswith(W12))   # HEAD's last units line: the last "*Dated " line followed by a blank and the 12w head
anchor = max(i for i, l in enumerate(NL) if l.startswith("*Dated ") and NL[i + 1] == "" and NL[i + 2].startswith(W12))
ok(OL[last + 1] == "", f"HEAD's last units line is line {last + 1} ('{OL[last][:48]}…'), a blank after it and then the 12w head")
dated = NL[anchor]
ok(dated.startswith(f"*Dated {today} (12am-CLOSE item 0, R851(b)):* U34 landed at `{ENGINE[:7]}`") and NL[anchor + 1] == "", "the dated units line is the staged plan's last '*Dated ' line followed by a blank and the 12w head")
ok(anchor == last + 2 and NL[anchor - 1] == "" and NL[anchor - 2] == OL[last], "the units line two lines above it is HEAD's last units line, unchanged, at HEAD's line number")
print(f"  staged :{last + 1} {NL[last][:52]}… | :{anchor + 1} {NL[anchor][:44]}… | :{anchor + 3} {NL[anchor + 2][:30]}…")
print("  dated line: " + dated)
exp[last + 2:last + 2] = [dated, ""]
if exp[-1] == "": exp = exp[:-1]
ok(NL[:len(exp)] == exp, f"the staged plan's first {len(exp)} lines = HEAD's with the one row replaced and the dated line and its blank added, nothing else")
gen = "".join(subprocess.run(["python3", "-I", "docs/session-reports/tools/transcribe_ruling.py", RF[t], str(n), f"{S}/block{n}.json"], capture_output=True, text=True, check=True).stdout for n, t in BLOCKS)
ok("\n".join(NL[len(exp):]).strip("\n") == gen.strip("\n"), "what follows is exactly the block as the tool renders it")
minus = [l[1:] for l in run("git", "diff", "--cached", "-U0", "--", P).split("\n") if MINUS(l)]
ok(num[P][1] == len(ROWS) and sorted(minus) == sorted(OL[j] for j in idx.values()), f"the plan's '−' lines are one, HEAD's one row and nothing else (read: +{num[P][0]} / −{num[P][1]})")
eo = [l for l in OL if l.startswith("The decision log in this file ends at R")]; en = [l for l in NL if l.startswith("The decision log in this file ends at R")]
ok(en[:len(eo)] == eo and len(en) == len(eo) + 1, f"every earlier ends-at line kept, one added: {len(eo)} -> {len(en)}")
lo, ln_ = old.count("\n"), new.count("\n"); ok(ln_ == lo + num[P][0] - num[P][1], f"plan lines {lo} + {num[P][0]} − {num[P][1]} = {ln_}")
print(f"plan staged: sha256 {sha(new.encode())}, {len(new.encode())} B, {ln_} lines")
ok(new.endswith(f"\nThe decision log in this file ends at {TAG}.\n") and en.count(f"The decision log in this file ends at {TAG}.") == 1, f"last line '…ends at {TAG}.', once")
ok(all(new.count(f"\n**Block {n}.**") == 1 for n, _ in BLOCKS) and "\n**Block 250.**" not in new, "one Block 249, no Block 250")
ro, rn = sum(map(six, OL)), sum(map(six, NL)); ok(ro == rn, f"six-cell INT- rows {ro} before, {rn} after")
ca = "----- BEGIN clause -----\n"; ci = br.index(ca) + len(ca); cl = [l for l in br[ci:br.index("----- END clause -----", ci)].split("\n") if l.strip()]
ok(len(cl) == 1 and f"P1's fix units 39, done 39 (U01–U34, U37–U41); {cl[0].strip()}. Rows " in dated, "the dated line carries the units figures followed by the brief's clause")
rc = json.load(open(f"{S}/1d_recount_stdout.txt"))["now"]
ok(f"Rows {rc['rows']} ({rc['class_1']} / {rc['class_2']} / {rc['class_3']}, {rc['without_class']} unclassed)" in dated, f"the dated line's counts are the recount's on this plan: {rc}")
for f in RULES:
    hb, wb = run("git", "rev-parse", f"HEAD:{f}").strip(), run("git", "hash-object", f).strip()
    ok(hb == wb and f not in num, f"{f} byte-equal to HEAD's (blob {hb[:12]}), not staged")
print("RESULT:", "PASS" if not fails else f"FAIL ({len(fails)})"); sys.exit(0 if not fails else 1)

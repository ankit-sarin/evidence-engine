#!/usr/bin/env python3
"""12at-WB1 step 4 (FL4): the program check over the branch, base to tip. strip_docstrings and doc_in_use are 12as_WBREAD/wbread_12as.py's own,
imported as they are; the diff is read by checklib.read_diff (R890(c)); every other assertion is by hand, no operation applying, and marked HAND.
usage, repository root: check_12at_wb1.py <base> <tip> <base reach.tsv> <tip reach.tsv> <pin output> <pin reference> <tip tree dir> <control dir>"""
import ast, csv, importlib.util, os, re, subprocess, sys
base, tip, rb, rt, pin, pinref, tree, cdir = sys.argv[1:]
S12 = "docs/session-reports/session-12"
def load(name, p):
    s = importlib.util.spec_from_file_location(name, p); m = importlib.util.module_from_spec(s); sys.modules[name] = m; s.loader.exec_module(m); return m
w = load("wbread_12as", f"{S12}/12as_WBREAD/wbread_12as.py"); cl = load("checklib", "docs/session-reports/tools/checklib.py")
def git(*a): return subprocess.run(["git", *a], capture_output=True, text=True, check=True, env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"}).stdout
ROWS = ["A-4a", "A-8", "HK-ARCH", "HK-WITHMODEL", "INT-g12-3", "INT-g12-5", "INT-i12-40", "INT-i12-78", "INT-i12-79", "INT-i12-80", "INT-i12-81",
        "INT-i12-82", "INT-i12-85", "INT-i12-86", "INT-i12-88", "INT-i12-89", "INT-l12-5", "INT-l12-21"]
places = {}
for r in csv.DictReader(open(f"{S12}/12as_WBREAD/rows_12as_wbread.tsv", encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE):
    places.setdefault(r["id"], set()).add(r["file"])
res = []
def rec(k, how, text, ok): res.append(ok); print(f"{k} {how} | {text} | {bool(ok)}")
def ns(a, b): return [tuple(l.split("\t")) for l in git("diff", "--no-renames", "--name-status", a, b).split("\n") if l]

def ok_path(st, p, exists_both):
    if p.startswith("docs/inventory/"): return True
    if st != "M": return False
    return p.startswith("docs/architecture/") or (p.endswith(".py") and not p.startswith("tests/") and exists_both(p))
both = lambda p: all(subprocess.run(["git", "cat-file", "-e", f"{r}:{p}"], capture_output=True).returncode == 0 for r in (base, tip))
def f4a(lst): return [p for st, p in lst if not ok_path(st, p, both)]
def stripped(src): return w.strip_docstrings(ast.parse(src))
def f4b(a, b): return stripped(a) == stripped(b)
def table(p): return [{k: v for k, v in r.items() if k not in ("first", "last")} for r in csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE)]
def f4e(a, b): return [(x, y) for x, y in zip(a, b) if x != y] + ([("length", len(a), len(b))] if len(a) != len(b) else [])

log = [l.split("\x1f") for l in git("log", "--reverse", "--format=%H%x1f%s", f"{base}..{tip}").split("\n") if l]
commits = {}
for h, s in log:
    m = [r for r in ROWS if re.search(rf": {re.escape(r)} — ", s)]
    commits.setdefault(m[0] if len(m) == 1 else ("inventory" if s.startswith("docs(inventory)") else "?"), []).append(h)
rec("G2", "HAND", f"{len(log)} commits; one for each of the 18 rows, one for the inventory, none other", set(commits) == set(ROWS) | {"inventory"} and all(len(v) == 1 for v in commits.values()))
owner = lambda p: [r for r, hs in commits.items() for h in hs if p in [q for _, q in ns(f"{h}^", h)]]
changed = ns(base, tip); pys = [p for _, p in changed if p.endswith(".py")]
fd = cl.read_diff(git("diff", "--no-renames", base, tip))
rec("4a", "read_diff", f"the diff's {len(fd)} files are the name-status list's {len(changed)}", sorted(f.path for f in fd) == sorted(p for _, p in changed))
bad = f4a(changed); rec("4a", "HAND", f"every changed path allowed ({len(pys)} .py, {len(changed) - len(pys)} documents); not allowed: {[(p, owner(p)) for p in bad]}", not bad)
for p in pys:
    eq = f4b(git("show", f"{base}:{p}"), git("show", f"{tip}:{p}")); rows = []
    if not eq: rows = [r for r in owner(p) for h in commits[r] if not f4b(git("show", f"{h}^:{p}"), git("show", f"{h}:{p}"))]
    rec("4b", "strip_docstrings", f"{p}: tree without docstrings equal at base and tip" + (f"; FAILS for {rows}" if rows else ""), eq)
use = {p: w.doc_in_use(os.path.join(tree, p)) for p in pys}
rec("4c", "doc_in_use", f"no changed .py file holds __doc__: {[p for p, v in use.items() if v]}", not any(use.values()))
for r in ROWS:
    fs = {p for h in commits.get(r, []) for _, p in ns(f"{h}^", h)}
    ok = bool(fs) and (all(p.startswith("docs/architecture/") for p in fs) if r == "HK-ARCH" else fs <= places[r])
    rec("4d", "HAND", f"{r} {commits.get(r, ['-'])[0][:7]}: {sorted(fs)}", ok)
rec("4d", "HAND", "the inventory commit changes only docs/inventory/", all(p.startswith("docs/inventory/") for h in commits.get("inventory", []) for _, p in ns(f"{h}^", h)))
A, B = table(rb), table(rt); d = f4e(A, B)
lines = sum(1 for x, y in zip(open(rb), open(rt)) if x != y)
rec("4e", "HAND", f"reach tables equal in every column but first/last: {len(A)} and {len(B)} rows, {len(d)} differ; {lines} lines differ in line numbers (a reading)", not d)
for x in d: print("   ", x)
rec("4f", "HAND", "pin tuples at the tip byte-equal to 12as_close/pin_tuples_close.json", open(pin, "rb").read() == open(pinref, "rb").read())
# 4g controls, on scratch copies
os.makedirs(cdir)
p = "engine/utils/ollama_client.py"; src = git("show", f"{tip}:{p}"); assert src.count("\nRATIO_MIN = 0.19\n") == 1
open(f"{cdir}/ollama_client.py", "w").write(src.replace("\nRATIO_MIN = 0.19\n", "\nRATIO_MIN = 0.20\n"))
c1 = f4b(git("show", f"{base}:{p}"), open(f"{cdir}/ollama_client.py").read())
c2 = not f4a(changed + [("M", "tests/test_auditor.py")])
t = open(rt, encoding="utf-8").read().split("\n"); i = next(i for i, l in enumerate(t) if l.split("\t")[5:6] == ["yes"]); c = t[i].split("\t"); c[5] = "no"; t[i] = "\t".join(c)
open(f"{cdir}/reach_one_verdict.tsv", "w", encoding="utf-8").write("\n".join(t)); c3 = not f4e(A, table(f"{cdir}/reach_one_verdict.tsv"))
for n, v, what in (("4b", c1, "one working line of ollama_client.py changed: equal"), ("4a", c2, "a path under tests/ added: holds"), ("4e", c3, "one reach verdict changed: equal")):
    print(f"CONTROL {n} | {what} {v} (planted: False)")
print("CONTROLS " + ("UNPROVEN" if c1 or c2 or c3 else "failed as planted"))
ok = all(res) and not (c1 or c2 or c3); print(f"PROGRAM-CHECK {'PASS' if ok else 'FAIL'}"); sys.exit(0 if ok else 1)

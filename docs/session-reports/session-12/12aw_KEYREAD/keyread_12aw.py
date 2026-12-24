"""12aw-KEYREAD: finds every path, place and fix file of keyread_data_12aw.py at HEAD, runs the search, counts, writes the TSV.
usage: keyread_12aw.py <reach tsv made at HEAD> <out tsv> <out txt>     (run from the repository root; reads git's HEAD tree only)
A place is known by its text, which must occur once; `<HERE>` marks the line meant, else the first. An unclassed search hit stops the run."""
import ast, csv, collections, re, subprocess, sys
sys.path.insert(0, __file__.rsplit("/", 1)[0])
import keyread_data_12aw as D
REACH, OUT, TXT = sys.argv[1:4]
S12 = "docs/session-reports/session-12/"
git = lambda *a: subprocess.run(["git", *a], capture_output=True, text=True, check=True).stdout
_src = {}
def src(p):
    if p not in _src: _src[p] = git("show", f"HEAD:{p}")
    return _src[p]
TREE = set(git("ls-tree", "-r", "--name-only", "HEAD").split("\n"))
def defs(p, memo={}):
    if p in memo: return memo[p]
    out = []
    def w(n, pre):
        for c in ast.iter_child_nodes(n):
            if isinstance(c, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                q = f"{pre}.{c.name}" if pre else c.name; out.append((c.lineno, c.end_lineno, q)); w(c, q)
            else: w(c, pre)
    if p.endswith(".py"): w(ast.parse(src(p)), "")
    memo[p] = out; return out
def enclosing(p, n):
    q = "<module>"
    for a, b, name in defs(p):
        if a <= n <= b: q = name
    return q
def at(p, anchor):
    here = anchor.split("<HERE>")[0].count("\n") if "<HERE>" in anchor else 0
    a = anchor.replace("<HERE>", "")
    s = src(p); k = s.count(a)
    if k != 1: sys.exit(f"STOP anchor occurs {k} times in {p}: {anchor!r}")
    n = s[:s.index(a)].count("\n") + 1 + here
    line = s.split("\n")[n - 1]
    return n, line.strip()
def first(p, a):
    n = next((n for n, l in enumerate(src(p).split("\n"), 1) if l.startswith(a)), None)
    if n is None: sys.exit(f"STOP {p}: {a}")
    return n, a.strip()
def kind(p):
    if p.startswith("tests/"): return "TEST"
    if p.startswith("analysis/"): return "ANALYSIS"
    if p.startswith("engine/") or p.startswith("scripts/"): return "ENGINE"
    if p.endswith(".md"): return "DOCUMENT"
    return "OTHER"
say = []; p_ = lambda s="": say.append(s)
tab = lambda f: list(csv.DictReader((l for l in open(f, encoding="utf-8") if not l.startswith("#")), delimiter="\t", quoting=csv.QUOTE_NONE))
R = {(r["path"], r["qualname"]): r for r in tab(REACH)}
def reached(p, q):
    r = R.get((p, q))
    if r is None: return "NOT IN THE TABLE"
    s = [x for x in ("PATH", "RESCREEN", "MEASURE") if r[x] == "yes"]
    return "REACHED (" + ", ".join(s) + ")" if s else "not reached"

# ---- paths
rows, PATHDEF = [], collections.defaultdict(set)
started = {i for _, _, _, ids, _ in D.START for i in ids.split()}   # on the start list = an item of T4's list holds it
for (i, f, a, d, akind, ident, else_, t1, t2, start, unit, more, join) in D.PATHS:
    start = "START" if i in started else "ADDED"
    n, line = at(f, a); q = enclosing(f, n); PATHDEF[(f, q)].add(i)
    for m in more:
        if m != "<module>" and m not in {x[2] for x in defs(f)}: sys.exit(f"STOP {i}: no def {m} in {f}")
        PATHDEF[(f, m)].add(i)
    j = ""
    if join: jn, jl = at(f, join); j = f"{enclosing(f, jn)}:{jn} {jl}"
    rows.append(dict(id=i, file=f, d=q, n=n, line=line, dir=d, kind=akind, ident=ident, els=else_, t1=t1, t2=t2, start=start, unit=unit, join=j))
key = lambda s: s.split(":")[0]
rows.sort(key=lambda x: x["id"])
p_("# paths")
for d in ("READS", "WRITES"):
    r = [x for x in rows if x["dir"] == d]
    p_(f"{d}: {len(r)}; on the start list {sum(x['start']=='START' for x in r)}, added by the search {sum(x['start']=='ADDED' for x in r)}")
    c = collections.Counter(key(x["ident"]) for x in r); p_("  by identifier: " + ", ".join(f"{k} {c[k]}" for k in ("ID", "EE-ID", "EE-COLUMN", "OTHER")))
    if d == "READS":
        c1, c2 = collections.Counter(key(x["t1"]) for x in r), collections.Counter(key(x["t2"]) for x in r)
        p_("  R596(c)'s trigger: " + ", ".join(f"{k} {c1[k]}" for k in ("YES", "NO", "NOT-ESTABLISHED"))); p_("  R596(d)'s cross-check: " + ", ".join(f"{k} {c2[k]}" for k in ("PRESENT", "ABSENT")))
        p_("  both answers: " + ", ".join(f"{a}/{b} {n}" for (a, b), n in sorted(collections.Counter((key(x["t1"]), key(x["t2"])) for x in r).items())))
    else:
        p_(f"  carrying the key and nothing of the paper to check it by: {sum(x['t2'].startswith('nothing') for x in r)}")
p_(f"all paths: {len(rows)}, in {len({x['file'] for x in rows})} files")
p_("reached defs that hold a path's line: " + "; ".join(sorted({f"{x['id']} {x['d']} {reached(x['file'], x['d'])}" for x in rows if reached(x['file'], x['d']).startswith('REACHED')})))
p_("PATHLINES")
for x in rows:
    p_(f"- **{x['id']}** {x['dir']}, {x['start'].lower()}: `{x['file']}` `{x['d']}` line {x['n']}, {x['kind']}; {x['ident']}" + (f"; trigger {key(x['t1'])}, cross-check {key(x['t2'])}" if x["dir"] == "READS" else "") + ".")
p_("PATHDETAIL")
for x in rows:
    p_(f"- **{x['id']}** `{x['line']}`" + (f" The key meets the paper at `{x['join']}`." if x["join"] else "") + f" Also there: {x['els']}. " + (f"Trigger {x['t1']}. Cross-check {x['t2']}." if x["dir"] == "READS" else f"An importer could check the key against: {x['t2']}."))

# ---- start list
p_("# start list")
for where, f, d, ids, note in D.START:
    here = f in TREE
    if here and d and d not in {x[2] for x in defs(f)}: sys.exit(f"STOP start list: {d} not in {f}")
    if note == "GONE" and here: sys.exit(f"STOP {f} is there")
    for i in ids.split():
        if i not in {x["id"] for x in rows}: sys.exit("STOP " + i)
        if d and i not in PATHDEF[(f, d)]: p_(f"  note: {i} is held by another def than {d} of {f}")
    p_(f"- {where}: `{f}`" + (f" `{d}`" if d else "") + ": " + ("gone from HEAD" if not here else (", ".join(ids.split()) if ids else "") + (("; " if ids else "") + note if note else "")))
# lane-list targets are the ones named
lane = [r.split("\t") for r in src(S12 + "12ap_RELANE/lanes_12ap_relane.tsv").split("\n")]
hdr = next(r for r in lane if "unit_key" in r or "unit key" in r)
uk = [i for i, h in enumerate(hdr) if h.startswith("unit") and "key" in h][0]
p_("# lane list: " + " | ".join(hdr))
for rid in ("INT-i12-77", "INT-j12-7", "INT-j12-8"):
    r = next(x for x in lane if x[0] == rid); same = [x[0] for x in lane if len(x) > uk and x[uk] == r[uk] and x[0] != rid]
    p_(f"{rid}: " + " | ".join(r)); p_(f"  other rows of the unit key {r[uk]}: {', '.join(same) or 'none'}")

# ---- search
files = sorted(f for f in TREE if f.startswith(("engine/", "scripts/", "analysis/")) and f.endswith((".py", ".sh")))
hits, cls = collections.OrderedDict(), collections.Counter(); per = collections.Counter(); un = []
for f in files:
    for n, l in enumerate(src(f).split("\n"), 1):
        for name, pat in D.PATTERNS:
            if re.search(pat, l):
                q = enclosing(f, n); per[name] += 1
                c = "PATH " + " ".join(sorted(PATHDEF[(f, q)])) if (f, q) in PATHDEF else None
                if c is None: c = next(("PATH " + i for g, dq, i in D.ALSO if g == f and re.match(dq, q)), None)
                if c is None: c = next((k for ff, dq, k in D.NOT if re.match(ff, f) and re.fullmatch(dq, q)), None)
                if c is None: un.append((f, q, n, l.strip()[:90])); continue
                hits.setdefault((f, q, c), []).append((name[:2], n)); cls[c.split()[0]] += 1
if un: print(*un, sep="\n"); sys.exit(f"STOP {len(un)} hits not classed")
p_(f"# search: {len(files)} .py and .sh files under engine/, scripts/, analysis/ at HEAD")
for name, pat in D.PATTERNS: p_(f"- {name}: `{pat}`: {per[name]} hits")
p_(f"all hits {sum(per.values())} in {len(hits)} defs: on a path {cls['PATH']}; no path: " + "; ".join(f"{k} {v} {cls[k]}" for k, v in D.N.items()))
p_("HITS file, def, class, pattern:line")
for (f, q, c), h in hits.items(): p_(f"{f}\t{q}\t{c}\t" + " ".join(f"{a}:{n}" for a, n in h))
noh = [x["id"] for x in rows if not any(c.startswith("PATH") and x["id"] in c.split() for (_, _, c) in hits)]
p_("paths no hit of the search falls on: " + (", ".join(noh) or "none"))

# ---- the places of the two rows, found again (X4)
p_("# places of 12av_C1READ"); places = []
for f in [f for f in sorted(TREE) if f.startswith(S12 + "12av_C1READ/") and f.endswith(".tsv")]:
    L = [r.split("\t") for r in src(f).split("\n") if r and not r.startswith("#")]
    places += [dict(zip(L[0], r)) for r in L[1:] if r[0] in ("INT-j12-7", "INT-j12-8") and dict(zip(L[0], r))["what"] == "place"]
p_(f"lines of the two rows there: {len(places)}")
moved = 0
for x in places:
    f, t, n0 = x["file"], x["the_line"], x["line"]
    now = [n for n, l in enumerate(src(f).split("\n"), 1) if l.strip() == t.strip()] if f in TREE else []
    same = str(n0) in map(str, now); moved += not same
    p_(f"- {list(x.values())[0]} `{f}` `{t.strip()}`: line {n0} then, {', '.join(map(str, now)) or 'NOT FOUND'} now" + ("" if same else " <- NOT THE SAME"))
    x.update(now=now, f=f, t=t.strip())
p_(f"places not at their 12av line: {moved}")
p_("# findings of the two rows"); 
for r in D.FINDINGS: p_("- " + " ".join(r[:2]) + f": {r[2]}: {r[3]}; unit {r[4]}")
n, line = at(*D.PLACE_F5); p_(f"F5's statement: `{D.PLACE_F5[0]}` {enclosing(D.PLACE_F5[0], n)}:{n} `{line}`")

# ---- units
p_("# units"); fix = []
ids = src(S12 + "12av_close/collected_ids_12av_close.txt").split("\n")
for u, title, closes, ff, shape, heads, facts, waits, after in D.UNITS:
    p_(f"UNIT {u}: {title}"); p_(f"- closes: {closes}")
    allr = []
    for f, ds in ff:
        k = kind(f); new = f not in TREE
        if ds is None:
            c = sum(i.startswith(f + "::") for i in ids); p_(f"- fix file `{f}`: {k}; " + ("a new file" if new else f"{c} ids collected at 12av's close")); fix.append((u, f, "-", 0, "", k, "-"))
        for q in ds or []:
            if q != "<module>" and q not in {x[2] for x in defs(f)}: sys.exit(f"STOP unit {u}: {q}")
            n = 1 if q == "<module>" else next(a for a, b, x in defs(f) if x == q); w = reached(f, q); allr.append(w)
            p_(f"- fix file `{f}` `{q}`: {k}; {w}"); fix.append((u, f, q, n, src(f).split("\n")[n - 1].strip(), k, w))
    for f in D.INV: p_(f"- fix file `{f}`: {kind(f)}; regenerated, it holds the changed files' line numbers"); fix.append((u, f, "-", 0, "", kind(f), "-"))
    p_(f"- test: {shape}")
    for f, a in heads: n, l = at(f, a); p_(f"  HEAD line it fails on: `{f}` {enclosing(f, n)}:{n} `{l}`")
    
    for f, ds in ff:
        if f in D.TESTDB: n, l = first(f, D.TESTDB[f]); p_(f"  where the test's files are: `{f}`:{n} `{l}`")
        elif ds: p_(f"  lines of `{f}` that name ollama: {sum('ollama' in l for l in src(f).splitlines())}")
    p_("- opens the live database, writes under data/, loads a model, needs a migration: " + ", ".join(facts.split()))
    r = [w for w in allr if w.startswith("REACHED")]
    p_(f"- waits on {waits}; after {after}"); p_("- changed defs a seed reaches: " + (f"{len(r)} of {len(allr)}" ) + "; from PATH: " + str(sum("PATH" in w for w in r)))
p_("# tests that patch a changed def by its name")
tests = sorted(f for f in TREE if f.startswith("tests/") and f.endswith(".py")); k = 0
for f, q in sorted({(f, q) for _, f, q, *_ in fix if kind(f) in ("ENGINE", "ANALYSIS") and q != "<module>"}):
    m = f[:-3].replace("/", ".") + "." + q
    h = [(t, n, l.strip()) for t in tests for n, l in enumerate(src(t).split("\n"), 1) if m in l or (re.search(r"patch\.object|setattr", l) and re.search(r"[\"']" + re.escape(q) + r"[\"']", l))]
    k += len(h); p_(f"- `{m}`: " + ("; ".join(f"`{t}`:{n} `{l}`" for t, n, l in h) or "none"))
p_(f"hits {k}")

# ---- reach diff and the tree
base = {(r["path"], r["qualname"]): r for r in tab(S12 + "12ap_RELANE/reach_12ap_relane.tsv")}
A = set(open(REACH, encoding="utf-8").read().split("\n")); B = set(open(S12 + "12ap_RELANE/reach_12ap_relane.tsv", encoding="utf-8").read().split("\n"))
p_("# reach table"); p_(f"lines of HEAD's table not in the table of record {len(A - B)}, of the record not in HEAD's {len(B - A)}")
V = ("PATH", "RESCREEN", "MEASURE", "SCHEMA")
ch = [(k, [f"{v} {base[k][v]} -> {R[k][v]}" for v in V if base[k][v] != R[k][v]]) for k in R if k in base and any(base[k][v] != R[k][v] for v in V)]
named = {(x["file"], x["d"]) for x in rows} | {(f, q) for _, f, q, *_ in fix} | set(PATHDEF)
p_(f"defs in both whose verdict changed {len(ch)}; of defs this read names: " + ("; ".join(f"{k[0]}::{k[1]} {', '.join(v)}" for k, v in ch if k in named) or "none"))
p_("defs this read names that the record does not hold: " + (", ".join(sorted(f"{a}::{b}" for a, b in named if (a, b) in R and (a, b) not in base)) or "none"))
diff = git("diff", "--name-only", "e5433d2ced2960353798668c12fd60347e4f3f15", "HEAD", "--", "engine", "tests", "scripts", "analysis", "review_specs").split()
p_(f"# paths under engine, tests, scripts, analysis, review_specs that differ from e5433d2 at HEAD: {len(diff)}")

# ---- TSV
cols = "row_id item file def line_number line direction artifact_kind identifier else_carried_or_checked trigger_r596c cross_check_r596d finding_stands proposed_unit file_kind reached".split()
clean = lambda s: re.sub(r"[\t\r\n]+", " ", str(s))
with open(OUT, "w", encoding="utf-8") as fh:
    w = lambda *v: fh.write("\t".join(map(clean, v)) + "\n")
    w(*cols)
    for x in rows: w("INT-i12-77", x["id"], x["file"], x["d"], x["n"], x["line"], x["dir"], x["kind"], x["ident"], x["els"], x["t1"] if x["dir"] == "READS" else "-", x["t2"], "-", x["unit"], kind(x["file"]), reached(x["file"], x["d"]))
    for x in places:
        if "f" in x: w(list(x.values())[0], "place", x["f"], enclosing(x["f"], x["now"][0]) if x["now"] else "-", x["now"][0] if x["now"] else "-", x["t"], "-", "-", "-", "-", "-", "-", "STANDS" if x["now"] else "CHANGED", {"INT-j12-7": "U1"}.get(list(x.values())[0], "U1 U2 U7"), kind(x["f"]), reached(x["f"], enclosing(x["f"], x["now"][0])) if x["now"] else "-")
    n, l = at(*D.PLACE_F5); w("INT-j12-8", "place, R908(b)", D.VD, enclosing(D.VD, n), n, l, "-", "-", "-", "-", "-", "-", "STANDS", "U2", "ENGINE", reached(D.VD, enclosing(D.VD, n)))
    for u, f, q, n, l, k, w_ in fix: w("fix file", u, f, q, n or "-", l or "-", "-", "-", "-", "-", "-", "-", "-", u, k, w_)
open(TXT, "w", encoding="utf-8").write("\n".join(say) + "\n")
print("written", len(rows), "paths", len(places), "places", len(fix), "fix lines")

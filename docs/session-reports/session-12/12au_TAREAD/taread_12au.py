#!/usr/bin/env python3
"""12au-TAREAD step 2: the package read of seven test and analysis rows. Files are read as text and syntax trees only; nothing is imported from
the tree or executed. Which places and fix files belong to a row, the FL3 shape (T5), FL2's facts (T6) and any UNCLEAR are CC's judgement, held
below as data; a place's line is found by its content, which must occur exactly once in its file; kind (T3), reach (T4) and verdict (T7) are computed.

usage, from the repository root:
  taread_12au.py rows <lanes.tsv> <plan> <old places.tsv> <reach.tsv> <out rows.tsv>   2a to 2d and the table
  taread_12au.py reachdiff <reach of record> <reach at HEAD>                            X3
  taread_12au.py modules                INT-m12-5: docs/architecture/modules.md against git's file list
  taread_12au.py copies                 INT-p12-1, INT-m12-3: the full copies of the live database in tests/, by syntax tree
  taread_12au.py imports                HK-12C: names the two scripts import from the tree that the named module does not define; uses of MODEL
  taread_12au.py background             INT-ad12-3: the tests that reach mkdir, and the names they patch
  taread_12au.py dirs                   2e: a listing of the data directories
  taread_12au.py tests <collected_ids>  2f
  taread_12au.py fill <template.md> <plan> <rows.tsv> <out.md>   the read-out: @@ROW id@@ and @@PLACES id@@ filled from the plan and the table"""
import ast, csv, os, re, subprocess, sys
from collections import Counter, OrderedDict
from datetime import datetime, timezone

IDS = ["HK-12C", "B12", "C38", "INT-m12-3", "INT-m12-5", "INT-p12-1", "INT-ad12-3"]
T022 = "tests/migrations/test_022_run_kinds_and_audit_tables.py"
JP2, BG, CE = "tests/analysis/paper1/test_judge_pass2.py", "tests/test_background.py", "tests/test_cloud_extraction.py"
ST, PR, MD = "tests/test_codebook_staleness.py", "tests/test_codebook_provenance.py", "docs/architecture/modules.md"
AB, SM = "analysis/eval/run_local_ab.py", "analysis/eval/smoke_regression01.py"
M022 = "engine/migrations/022_run_kinds_and_audit_tables.py"

# (row, file, the text that finds the line). None: new code, no line at HEAD.
PLACES = [
 ("HK-12C", AB, "    MODEL,\n    build_extraction_prompt,"),
 ("HK-12C", AB, "        resp = ollama_chat(model=MODEL, messages=_pass2_messages(prompt, trace), **kwargs)"),
 ("HK-12C", SM, "    MODEL,\n    _LAST_PASS1_TELEMETRY,"),
 ("HK-12C", SM, "                    arm=MODEL, condition=\"POSTFIX\", paper_id=pid, stratum=\"smoke\",\n                    ok=True,"),
 ("B12", CE, "        corpus = (\"FT_ELIGIBLE\", \"EXTRACTED\", \"AI_AUDIT_COMPLETE\","),
 ("B12", "tests/_corpus_fixture.py", "_ELIGIBLE_FROM_STATUS = ("),
 ("C38", T022, None),
 ("C38", M022, "        conn.execute(\"BEGIN\")"),
 ("C38", T022, "    with pytest.raises(sqlite3.OperationalError):\n        after_conn.execute(\"UPDATE paper_events"),
 ("INT-m12-3", JP2, "    shutil.copy2(src_db, dest / \"review.db\")"),
 ("INT-m12-5", "tests/test_architecture_modules_doc.py", None),
 ("INT-m12-5", MD, "| `test_audit_adjudication.py` |"),
 ("INT-m12-5", MD, "| `test_retry_failed.py` |"),
 ("INT-p12-1", ST, "    shutil.copy2(LIVE_DB, dest)"),
 ("INT-p12-1", PR, "    shutil.copy2(LIVE_DB, dest)"),
 ("INT-ad12-3", BG, "maybe_background(\"screening\", review_name=\"myreview\")"),
 ("INT-ad12-3", BG, "maybe_background(\"extraction\", review_name=\"test_review\")"),
 ("INT-ad12-3", BG, "maybe_background(\"pipeline\", review_name=\"my_review\")"),
 ("INT-ad12-3", BG, "                            maybe_background(\"test\")\n\n            tmux_cmd"),
 ("INT-ad12-3", "engine/utils/background.py", "    log_dir.mkdir(parents=True, exist_ok=True)"),
]
# (row, file, the defs the fix would change or None, what the fix does there)
FIX = [
 ("HK-12C", AB, ["<module>", "run_paper"], "drop MODEL from the import; take the model from the resolver"),
 ("HK-12C", SM, ["<module>", "main"], "the same"),
 ("HK-12C", "tests/test_eval_scripts_import.py", None, "each script imports"),
 ("HK-12C", "docs/inventory/entry_points.json", None, "regenerated, only if a recorded line moves"),
 ("HK-12C", "docs/inventory/entry_points.md", None, "regenerated, only if a recorded line moves"),
 ("B12", CE, None, "EXTRACT_FAILED added to the tuple; one new test"),
 ("C38", T022, None, "new tests, one or more per postcondition"),
 ("INT-m12-3", JP2, None, "the copy through sqlite3's backup call into tmp_path; one new test"),
 ("INT-m12-5", "tests/test_architecture_modules_doc.py", None, "the document against the tree"),
 ("INT-m12-5", MD, None, "rows added or marked retired until the test holds"),
 ("INT-p12-1", ST, None, "db_copy no longer makes a full copy per test"),
 ("INT-p12-1", PR, None, "the same"),
 ("INT-ad12-3", BG, None, "the data root patched to tmp_path in the four launching tests, and asserted"),
]
SHAPE = {"HK-12C": "FAILS-FIRST", "B12": "FAILS-FIRST", "C38": "PIN", "INT-m12-3": "FAILS-FIRST", "INT-m12-5": "FAILS-FIRST",
         "INT-p12-1": "FAILS-FIRST", "INT-ad12-3": "FAILS-FIRST"}
# T6: live database read or copied; writes under data/; loads a model; migration on a database not its own
FL2 = {"HK-12C": "no no no no", "B12": "no no no no", "C38": "no no no no", "INT-m12-3": "yes no no no", "INT-m12-5": "no no no no",
       "INT-p12-1": "yes no no no", "INT-ad12-3": "no no no no"}
UNCLEAR = {}


def rd(p): return open(p, encoding="utf-8").read()
def tsv(p): return list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
def ls(*a): return [x for x in subprocess.run(["git", "ls-files", *a], capture_output=True, text=True, check=True).stdout.split("\n") if x]


def kind(p):
    for pre, k in (("tests/", "TEST"), ("analysis/", "ANALYSIS"), ("engine/", "ENGINE"), ("scripts/", "ENGINE"), ("docs/", "DOCUMENT")):
        if p.startswith(pre): return k
    return "OTHER"


def at(path, anchor):
    if anchor is None: return "-", "(new code; no line at HEAD)"
    t = rd(path)
    if t.count(anchor) != 1: raise SystemExit(f"REFUSED: found {t.count(anchor)} times in {path}: {anchor!r}")
    n = t.count("\n", 0, t.index(anchor)) + 1
    return n, t.split("\n")[n - 1].strip()


def enclosing(path, line):
    best = "<module>"
    def walk(node, pre):
        nonlocal best
        for ch in ast.iter_child_nodes(node):
            if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                q = f"{pre}.{ch.name}" if pre else ch.name
                if ch.lineno <= line <= ch.end_lineno: best = q
                walk(ch, q)
            else: walk(ch, pre)
    walk(ast.parse(rd(path)), ""); return best


def cells(l): return [c.strip() for c in re.split(r"(?<!\\)\|", l.strip().strip("|"))] if l.startswith("|") else []


def rows(lanes_p, plan_p, old_p, reach_p, out_p):
    lanes, plan = tsv(lanes_p), rd(plan_p).split("\n")
    reach = {(r["path"], r["qualname"]): r for r in tsv(reach_p)}
    old = {(r["id"], r["file"], r["line"]) for r in tsv(old_p)}
    def seeds(path, q):
        if kind(path) not in ("ANALYSIS", "ENGINE"): return "n/a"
        r = reach.get((path, q))
        if r is None: raise SystemExit(f"REFUSED: {path}::{q} is not in the reach table")
        s = [x for x in ("PATH", "RESCREEN", "MEASURE") if r[x] == "yes"]
        return f"{q}: " + ("REACHED " + "+".join(s) if s else "not REACHED")
    print("== 2a. lane list")
    for i in IDS:
        L = next(r for r in lanes if r["id"] == i)
        sib = [f"{r['id']} ({r['lane']})" for r in lanes if r["unit_key"] == L["unit_key"] and r["id"] != i]
        print(f"{i}: class {L['class']}, {L['package']}, {L['state']}, {L['lane']}, unit {L['unit_key']}, others of the unit: {sib or 'none'}")
    print("== 2a. plan lines whose first cell is the id")
    for i in IDS:
        hits = [(n, l) for n, l in enumerate(plan, 1) if (c := cells(l)) and c[0].strip("*` ") == i]
        print(f"{i}: {len(hits)} at {[n for n, _ in hits]}; holding **CLOSED**: {sum('**CLOSED**' in l for _, l in hits)}")
        for n, l in hits: print(f"  {n}: {l}")
    print("== 2b to 2d")
    out, verdict = [], OrderedDict()
    for i in IDS:
        fl = dict(zip(("live_read_or_copy", "writes_under_data", "loads_a_model", "migration_not_its_own"), FL2[i].split()))
        fx = [(p, d, w, [seeds(p, q) for q in d] if d else ["n/a"]) for r, p, d, w in FIX if r == i]
        reached = [f"{p}::{x}" for p, _, _, s in fx for x in s if ": REACHED" in x]
        bad = [k for k, v in fl.items() if v == "yes" and k != "live_read_or_copy"]
        if i in UNCLEAR: v = "UNCLEAR: " + UNCLEAR[i]
        elif bad: v = "FL2: " + ", ".join(bad)
        elif reached: v = "REACHED-LINE: " + ", ".join(reached)
        elif any(kind(p) == "OTHER" for p, *_ in fx): v = "UNCLEAR: a fix file of kind OTHER"
        else: v = "FITS"
        verdict[i] = v
        U = next(r for r in lanes if r["id"] == i)["unit_key"]; f2 = "; ".join(f"{k} {x}" for k, x in fl.items())
        for r, p, a in PLACES:
            if r != i: continue
            n, line = at(p, a)
            s = seeds(p, enclosing(p, n)) if a and kind(p) in ("ANALYSIS", "ENGINE") else "n/a"
            src = "in 12as_WBREAD's table" if (i, p, str(n)) in old else "added by this read"
            out.append([i, U, "place", p, str(n), line, kind(p), s, SHAPE[i], f2, v, src])
        for p, d, w, s in fx:
            out.append([i, U, "fix file", p, "-", "-", kind(p) , "; ".join(s), SHAPE[i], f2, v, ("at HEAD" if os.path.exists(p) else "new") + ": " + w])
    with open(out_p, "x", encoding="utf-8") as f:
        f.write("\t".join(["id", "unit_key", "what", "file", "line", "the_line", "kind", "reached", "fl3_shape", "fl2_facts", "verdict", "note"]) + "\n")
        for r in out: f.write("\t".join(c.replace("\t", " ") for c in r) + "\n")
    pl = [r for r in out if r[2] == "place"]; ff = [r for r in out if r[2] == "fix file"]
    print(f"rows {len(IDS)}; places {len(pl)} ({sum(r[11].startswith('added') for r in pl)} added by this read); fix files {len(ff)} ({sum(r[11].startswith('new') for r in ff)} new)")
    for name, c in (("verdict", Counter(v.split(':')[0] for v in verdict.values())), ("FL3 shape", Counter(SHAPE.values())), ("fix file kind", Counter(r[6] for r in ff))):
        print(f"by {name}: " + ", ".join(f"{k} {n}" for k, n in sorted(c.items())))
    print("fix files with a REACHED def: " + str(sum(": REACHED" in r[7] for r in ff)))
    missing = sorted(o for o in old if o[0] in IDS and o[2] != "-" and not any((r[0], r[3], r[4]) == o for r in pl))
    print(f"places of 12as_WBREAD's table for these rows not found at the same file and line: {missing or 'none'}")
    for i in IDS: print(f"{i}: {verdict[i]} | {SHAPE[i]} | " + ", ".join(r[3] for r in ff if r[0] == i))


def reachdiff(a, b):
    A, B = rd(a).split("\n"), rd(b).split("\n")
    ra, rb = ({(r["path"], r["qualname"], r["kind"], k): r for r in t for k in [0]} for t in (tsv(a), tsv(b)))
    if len(ra) != len(tsv(a)) or len(rb) != len(tsv(b)): raise SystemExit("REFUSED: a key is not unique")
    v = ["PATH", "RESCREEN", "MEASURE", "SCHEMA", "any_seed_12ap_trace_T2"]
    both = set(ra) & set(rb)
    print(f"lines {len(A) - 1} and {len(B) - 1}; keys in one only {len(set(ra) ^ set(rb))}; lines that differ {sum(ra[k] != rb[k] for k in both)}; verdict columns that differ {sum(ra[k][c] != rb[k][c] for k in both for c in v)}")


def modules():
    t = rd(MD).split("\n"); sec = ""; tab, heads, hfiles = [], [], []
    for n, l in enumerate(t, 1):
        m = re.match(r"## (\S+/) ", l)
        if m: sec = m[1]
        if (m := re.match(r"\| \*?\(?`([^`]+\.(?:py|sh))`", l)): tab.append((n, sec, m[1], "etired" in l))
        if (m := re.match(r"### `([^`]+\.py)`", l)): heads.append((n, sec, m[1], "RETIRED" in l))
    names = {}
    for f in ls("engine", "scripts", "analysis", "tests"): names.setdefault((f.split("/")[0], os.path.basename(f)), f)
    print(f"table rows naming a file {len(tab)}, marked retired {sum(r[3] for r in tab)}; headings naming a file {len(heads)}, marked retired {sum(r[3] for r in heads)}")
    print("rows not marked retired that name no file at HEAD:")
    for n, s, f, r in tab + heads:
        if not r and (s.split("/")[0], f) not in names: print(f"  {MD}:{n} {f} (section {s}): {t[n - 1]}")
    print("rows marked retired whose file is at HEAD: " + str([f for n, s, f, r in tab + heads if r and (s.split('/')[0], f) in names]))
    for root in ("scripts", "engine", "analysis", "tests"):
        have = {f for n, s, f, r in tab + heads if s.startswith(root + "/")}
        fs = [f for f in ls(root) if f.endswith((".py", ".sh")) and os.path.basename(f) != "__init__.py"]
        if root == "tests": fs = [f for f in fs if os.path.basename(f).startswith("test_")]
        no = [f for f in fs if os.path.basename(f) not in have]
        print(f"{root}/: files {len(fs)}, without a row or heading {len(no)}" + (": " + ", ".join(no) if root == "scripts" else ""))


def copies():
    tot = 0
    for f in ls("tests"):
        if not f.endswith(".py"): continue
        src = rd(f); tree = ast.parse(src)
        fns = [n for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)]
        for fn in fns:
            for c in ast.walk(fn):
                if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute) and c.func.attr in ("copy", "copy2", "copyfile") and c.args \
                   and isinstance(c.args[0], ast.Name) and c.args[0].id in ("LIVE_DB", "src_db"):
                    fx = [ast.unparse(d) for d in fn.decorator_list]
                    users = [g.name + (" [" + ", ".join(ast.unparse(d) for d in g.decorator_list) + "]" if g.decorator_list else "") for g in fns if g.name.startswith("test_") and fn.name in [a.arg for a in g.args.args]]
                    print(f"{f}:{c.lineno} {ast.unparse(c)} in {fn.name} {fx}; tests that take it {len(users)}: {', '.join(users)}"); tot += 1
    print(f"calls {tot}; live review.db {os.stat('data/surgical_autonomy/review.db').st_size} B")


def imports():
    def defined(mod):
        p = mod.replace(".", "/"); p = p + ".py" if os.path.exists(p + ".py") else p + "/__init__.py"
        s = set()
        for n in ast.walk(ast.parse(rd(p))):
            if isinstance(n, (ast.FunctionDef, ast.ClassDef, ast.AsyncFunctionDef)): s.add(n.name)
            elif isinstance(n, (ast.Import, ast.ImportFrom)): s |= {(a.asname or a.name).split(".")[0] for a in n.names}
            elif isinstance(n, ast.Name) and isinstance(n.ctx, ast.Store): s.add(n.id)
        return s
    for f in (AB, SM):
        t = ast.parse(rd(f)); miss = []; k = 0
        for n in ast.walk(t):
            if isinstance(n, ast.ImportFrom) and n.module.split(".")[0] in ("engine", "analysis"):
                d = defined(n.module)
                for a in n.names:
                    k += 1
                    if a.name not in d and not os.path.exists(n.module.replace(".", "/") + f"/{a.name}.py"): miss.append(f"{n.module}.{a.name}")
        uses = [(n.lineno, enclosing(f, n.lineno)) for n in ast.walk(t) if isinstance(n, ast.Name) and n.id == "MODEL"]
        print(f"{f}: names imported from the tree {k}, not defined there {miss}; uses of MODEL {uses}")


def background():
    t = ast.parse(rd(BG))
    for c in ast.walk(t):
        if not isinstance(c, ast.FunctionDef) or not c.name.startswith("test_"): continue
        calls = [n for n in ast.walk(c) if isinstance(n, ast.Call)]
        run = next((n for n in calls if isinstance(n.func, ast.Name) and n.func.id == "maybe_background"), None)
        if run is None: continue
        pat = [ast.literal_eval(n.args[0]) for n in calls if isinstance(n.func, ast.Name) and n.func.id == "patch" and n.args]
        launches = "subprocess.run" in pat
        print(f"{c.name}: {ast.unparse(run)}; patches {pat}; takes tmp_path {'tmp_path' in [a.arg for a in c.args.args]}, uses it {any(isinstance(n, ast.Name) and n.id == 'tmp_path' for n in ast.walk(c))}; reaches the mkdir (subprocess.run patched): {launches}")


def dirs():
    for d in ("data/my_review", "data/myreview", "data/review", "data/test_review"):
        if not os.path.isdir(d): print(f"{d}: absent"); continue
        ent = [os.path.join(r, x) for r, ds, fs in os.walk(d) for x in ds + fs]
        by = sum(os.lstat(e).st_size for e in ent if os.path.isfile(e))
        nw = max(os.lstat(e).st_mtime for e in ent + [d])
        ig = subprocess.run(["git", "check-ignore", "-v", d], capture_output=True, text=True).stdout.strip()
        print(f"{d}: exists; entries {len(ent)} {ent}; bytes in files {by}; newest mtime {datetime.fromtimestamp(nw, timezone.utc):%Y-%m-%d %H:%M:%S} UTC; tracked files {len(ls(d))}; check-ignore prints {ig!r}")


def tests(ids_p):
    ids = [l for l in rd(ids_p).split("\n") if "::" in l]
    print(f"ids {len(ids)}")
    for p in OrderedDict.fromkeys(p for _, p, _, _ in FIX):
        if kind(p) == "TEST": print(f"{p}: ids {sum(i.startswith(p + '::') for i in ids)}")
    for p in OrderedDict.fromkeys(p for _, p, _, _ in FIX):
        b = os.path.basename(p); stem = b.rsplit(".", 1)[0]
        r = subprocess.run(["/usr/bin/grep", "-rnE", "--include=*.py", r"\b" + (re.escape(stem) + r"\b" if b.endswith(".py") else re.escape(b)), "tests/"], capture_output=True, text=True).stdout.split("\n")
        r = [l for l in r if l]
        print(f"{b}: named in tests/ on {len(r)} lines")
        for l in r: print("    " + l[:230])
    print("ids named for the two scripts of HK-12C: " + str([i for i in ids if AB in i or SM in i]))


def fill(tpl, plan_p, rows_p, out_p):
    plan, tab = rd(plan_p).split("\n"), tsv(rows_p)
    def row(m):
        L = [(n, l) for n, l in enumerate(plan, 1) if (c := cells(l)) and c[0].strip("*` ") == m[1]]
        return "\n\n".join(f"Plan line {n} (a reading):\n\n> {l}" for n, l in L)
    def places(m):
        a = ["| place | line | quoted | reach | from |", "|---|---|---|---|---|"]
        for r in tab:
            if r["id"] == m[1] and r["what"] == "place":
                q = r["the_line"].replace("|", "\\|"); a.append(f"| `{r['file']}` | {r['line']} | `` {q} `` | {r['reached']} | {r['note']} |")
        b = ["", "| fix file | kind | reach | what |", "|---|---|---|---|"]
        b += [f"| `{r['file']}` | {r['kind']} | {r['reached']} | {r['note']} |" for r in tab if r["id"] == m[1] and r["what"] == "fix file"]
        return "\n".join(a + b)
    t = re.sub(r"@@ROW ([\w-]+)@@", row, rd(tpl)); t = re.sub(r"@@PLACES ([\w-]+)@@", places, t)
    if "@@" in t: raise SystemExit("REFUSED: a mark is left")
    with open(out_p, "x", encoding="utf-8") as f: f.write(t)


if __name__ == "__main__":
    {f.__name__: f for f in (rows, reachdiff, modules, copies, imports, background, dirs, tests, fill)}[sys.argv[1]](*sys.argv[2:])

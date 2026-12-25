"""12ax-U2READ 2a, 2b, 2f, 2g: finds the quoted lines of sites_12ax_data.py at HEAD, sets each def's reach beside it, and searches engine/, scripts/ and
analysis/ (syntax trees only, nothing imported) for every string constant and keyword that names a table or column of T2 to T4, so that a def no entry
covers is reported. Line numbers are readings. usage, from the repository root: sites_12ax.py <reach.tsv>   (exit 1: a quoted line gone, or a def not covered)"""
import ast, collections, csv, re, subprocess, sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parent)); sys.dont_write_bytecode = True
import sites_12ax_data as D
bad = []
reach = {(r["path"], r["qualname"]): [s for s in ("PATH", "RESCREEN", "MEASURE") if r[s] == "yes"] for r in csv.DictReader(open(sys.argv[1], encoding="utf-8"), delimiter="\t")}
def rc(f, d): v = reach.get((f, d)); return "not in the table" if v is None else ("REACHED: " + ", ".join(v) if v else "not reached")
def defs(tree):
    out = []
    def go(n, q):
        for c in ast.iter_child_nodes(n):
            if isinstance(c, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)): out.append((q + c.name, c.lineno, c.end_lineno)); go(c, q + c.name + ".")
            else: go(c, q)
    go(tree, ""); return out
txt, trees, dd = {}, {}, {}
def load(f):
    if f not in txt: t = Path(f).read_text(encoding="utf-8"); txt[f] = t.split("\n"); trees[f] = ast.parse(t); dd[f] = defs(trees[f])
def find(f, d, q):
    load(f); span = next(((a, b) for n, a, b in dd[f] if n == d), None)
    ns = [i for i, l in enumerate(txt[f], 1) if l.strip() == q and span and span[0] <= i <= span[1]]
    if not ns: bad.append(f"GONE {f} {d}: {q}")
    return ", ".join(map(str, ns)) or "GONE"
def cell(s): return s.replace("|", "\\|")
def q(s): return ("`` " + s + " ``") if "`" in s else "`" + cell(s) + "`"
print("@@HASH\n| hash | | file, def, line | the line | what | reach |\n|---|---|---|---|---|---|")
for col, k, f, d, l, w in D.HASH: print(f"| {col} | {k} | `{f}` `{d}` {find(f, d, l)} | {q(l)} | {cell(w)} | {rc(f, d)} |")
print("@@READ\n| | reads | file, def, line | the line | which row | what it does | reach |\n|---|---|---|---|---|---|---|")
for n, (c, f, d, l, a, w) in enumerate(D.READ, 1): print(f"| RD{n} | {c} | `{f}` `{d}` {find(f, d, l)} | {q(l)} | {a} | {cell(w)} | {rc(f, d)} |")
print("@@WRITE\n| | writes | file, def, line | the line | what makes it run | which rows | recorded beside it | reach |\n|---|---|---|---|---|---|---|---|")
for n, (c, f, d, l, m, r, b) in enumerate(D.WRITE, 1): print(f"| WR{n} | {c} | `{f}` `{d}` {find(f, d, l)} | {q(l)} | {cell(m)} | {r} | {cell(b)} | {rc(f, d)} |")
RX = re.compile(r"full_text_assets|pdf_local_path|pdf_quality_check_status|pdf_content_hash|pdf_hash|SELECT (\w+\.)?\* FROM papers")
cov = {(e[2], e[3]) for e in D.HASH} | {(e[1], e[2]) for e in D.READ} | {(e[1], e[2]) for e in D.WRITE}; hits = collections.Counter(); nf = 0
for f in sorted(subprocess.run(["git", "ls-files", "--", "engine", "scripts", "analysis"], capture_output=True, text=True, check=True).stdout.split()):
    if not f.endswith(".py"): continue
    load(f); nf += 1
    for n in ast.walk(trees[f]):
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and RX.search(n.value):
            inside = [x for x in dd[f] if x[1] <= n.lineno <= x[2]]; hits[(f, max(inside, key=lambda x: x[1])[0] if inside else "<module>")] += 1
print("@@COVER"); print(f"files read: {nf}; string constants that name one: {sum(hits.values())}, in {len(hits)} places (a def, or a file's module level)")
print(f"places covered by an entry of the tables: {sum(k in cov for k in hits)}; named as neither reading nor writing: {sum(k in D.OTHER and k not in cov for k in hits)}; not covered: {sum(k not in cov and k not in D.OTHER for k in hits)}")
for k in sorted(hits):
    if k not in cov: print(f"- `{k[0]}` `{k[1]}`: {D.OTHER.get(k, 'NOT COVERED')}")
    if k not in cov and k not in D.OTHER: bad.append(f"NOT COVERED {k}")
non = subprocess.run(["git", "grep", "-lE", "full_text_assets|pdf_local_path|pdf_quality_check_status|pdf_content_hash|pdf_hash", "HEAD", "--", "engine", "scripts", "analysis"], capture_output=True, text=True).stdout.split()
print("files tracked there, not .py, that name one: " + (", ".join(x[5:] for x in non if not x.endswith(".py")) or "none"))
print("@@U2LINES")
for l in ('"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",', "SET download_status = 'success',"): print(f"- {q(l)}: at HEAD line {find(D.VD, 'verify_downloads', l)}")
print("@@TESTS"); ids = Path("docs/session-reports/session-12/12aw_close/collected_ids_12aw_close.txt").read_text(encoding="utf-8").split("\n")
for t in ("test_verify_downloads", "test_u1_verify_downloads_name_and_path", "test_u1b_verify_downloads_exact_name"): print(f"- `tests/{t}.py`: {sum(x.startswith(f'tests/{t}.py::') for x in ids)} ids")
print("@@PATCH"); names = []; imps = []
for f in sorted(subprocess.run(["git", "ls-files", "--", "tests"], capture_output=True, text=True, check=True).stdout.split()):
    if not f.endswith(".py"): continue
    load(f)
    for n in ast.walk(trees[f]):
        if isinstance(n, ast.Call):
            fn = ast.unparse(n.func); args = " ".join(ast.unparse(a) for a in n.args[:2])
            if ("patch" in fn or "setattr" in fn) and re.search(r"verify_downloads|verify_hashes", args): names.append(f"- `{f}`:{n.lineno} `{txt[f][n.lineno - 1].strip()}`")
        if isinstance(n, ast.ImportFrom) and (re.search("verify_downloads", n.module or "") or any(a.name in ("verify_downloads", "verify_hashes") for a in n.names)): imps.append(f"- `{f}`:{n.lineno} imports {', '.join(a.name for a in n.names)}")
print(f"calls of patch or setattr in tests/ whose target names either: {len(names)}"); print("\n".join(names + ["files that import from the module, or import either name:"] + imps))
print("@@END"); print("\n".join(bad) or "every quoted line found; every place covered"); sys.exit(bool(bad))

"""12ap-SORT 2d (census_run7_12ap_sort.py): the files under engine/, scripts/ and analysis/ that each entry point of 2b reaches by import statements. Syntax trees
only (ast.parse of each file's text); nothing under the three roots is imported or executed.
usage, from the repository root: census_run7_12ap_sort.py [<out.tsv>]     (prints census_run7_12ap_sort.txt; the .tsv has one line per file for the join)
Followed, to the end: import X, from X import Y (Y tried as a submodule first), relative forms, at any depth of the file (function bodies, try blocks, if
TYPE_CHECKING included); every parent package's __init__.py; a bare module name that is a sibling .py of the importing file. NOT followed, and listed:
importlib / __import__ / runpy / exec calls, and subprocess or os.system calls whose arguments hold a Python file, "python" or sys.executable.
What it shows: a file that is OUT, and that no unfollowed place in an IN file could reach, cannot be executed by the entry point. What it cannot show: that a
file that is IN is executed."""
import ast, os, re, subprocess, sys, tempfile
from pathlib import Path
ROOTS = ("engine", "scripts", "analysis")
ENTRY = {  # 2b: (reading, the entry point)
 "path_narrow": ["scripts/run_pipeline.py"],
 "path_wide": ["scripts/run_pipeline.py", "engine/agents/ft_screener.py", "scripts/run_cloud_extraction.py"],
 "measure_narrow": ["engine/analysis/concordance.py"],
 "measure_wide": ["engine/analysis/concordance.py", "engine/exporters/__init__.py", "analysis/paper1/judge_cli.py", "analysis/paper1/export_disagreement_pairs.py", "analysis/paper1/pass2_full.py"]}
def files(root):
    if (root / ".git").exists(): l = subprocess.run(["git", "ls-files", *ROOTS], capture_output=True, text=True, check=True, cwd=root).stdout.split("\n")
    else: l = [str(p.relative_to(root)) for r in ROOTS for p in (root / r).rglob("*.py")]
    return sorted(x for x in l if x.endswith(".py"))
def imports(root, f, F):
    """the files f's import statements name (parents' __init__.py included), and the module names under the roots that resolve to no file"""
    tree = ast.parse((root / f).read_text(encoding="utf-8")); out, bad = set(), set(); pk = f.split("/")[:-1]
    def mod(parts):
        for n in range(1, len(parts)):
            i = "/".join(parts[:n]) + "/__init__.py"
            if i in F: out.add(i)
        p = "/".join(parts)
        if p + ".py" in F: out.add(p + ".py"); return True
        if p + "/__init__.py" in F: out.add(p + "/__init__.py"); return True
        return p.count("/") == 0 and parts[0] in ROOTS
    for n in ast.walk(tree):
        if isinstance(n, ast.Import):
            for a in n.names:
                q = a.name.split(".")
                if q[0] in ROOTS: mod(q) or bad.add(a.name)
                elif "/".join(pk + [q[0]]) + ".py" in F: out.add("/".join(pk + [q[0]]) + ".py")
        elif isinstance(n, ast.ImportFrom):
            if n.level: base = pk[:len(pk) - (n.level - 1)] + (n.module.split(".") if n.module else [])
            else:
                base = (n.module or "").split(".")
                if base[0] not in ROOTS:
                    if "/".join(pk + base) + ".py" in F: out.add("/".join(pk + base) + ".py")
                    continue
            ok = mod(base)
            for a in n.names:
                q = "/".join(base + [a.name])
                if q + ".py" in F or q + "/__init__.py" in F: mod(base + [a.name]); ok = True
            if not ok: bad.add(".".join(base))
    return out, bad
def unfollowed(root, f):
    src = (root / f).read_text(encoding="utf-8"); res = []
    for n in ast.walk(ast.parse(src)):
        if not isinstance(n, ast.Call): continue
        name = ast.unparse(n.func); seg = " ".join(ast.unparse(n).split())
        dyn = re.search(r"(^|\.)(import_module|__import__|run_module|run_path|spec_from_file_location|exec_module|exec|execfile)$", name)
        sub = re.search(r"(^|\.)(run|Popen|call|check_call|check_output|system|execv|execvp)$", name) and re.search(r"subprocess|\bos\b|^(run|Popen|call|check_call|check_output)$", name) and re.search(r"\.py\b|python|sys\.executable", seg)
        if dyn or sub:
            lit = [c.value for c in ast.walk(n) if isinstance(c, ast.Constant) and isinstance(c.value, str) and (".py" in c.value or re.match(r"(engine|scripts|analysis)[./]", c.value))]
            res.append((f, n.lineno, name, lit, seg[:170]))
    return res
def closure(g, starts):
    seen, todo = set(), list(starts)
    while todo:
        f = todo.pop()
        if f in seen: continue
        seen.add(f); todo += g[f]
    return seen
def graph(root):
    F = files(root); S = set(F); g, bad = {}, {}
    for f in F:
        g[f], b = imports(root, f, S)
        g[f] |= {"/".join(f.split("/")[:n]) + "/__init__.py" for n in range(1, f.count("/") + 1)} & S
        if b: bad[f] = b
    return F, g, bad
def controls():
    with tempfile.TemporaryDirectory(dir=os.environ.get("SORT_SCRATCH", os.path.expanduser("~/scratch/12ap-sort/work"))) as t:
        r = Path(t)
        for p, s in {"scripts/entry.py": "import engine.a\n", "engine/__init__.py": "", "engine/a.py": "def f():\n    from engine import b\n    from .c import d\n", "engine/b.py": "", "engine/c.py": "d = 1\n", "engine/orphan.py": "import engine.a\n", "analysis/x.py": ""}.items():
            (r / p).parent.mkdir(parents=True, exist_ok=True); (r / p).write_text(s)
        F, g, _ = graph(r); c = closure(g, ["scripts/entry.py"])
        res = {"a file nothing imports is OUT (engine/orphan.py)": "engine/orphan.py" in F and "engine/orphan.py" not in c, "a file imported only inside a function body is IN (engine/b.py, engine/c.py)": {"engine/b.py", "engine/c.py"} <= c, "the entry point itself is IN": "scripts/entry.py" in c}
    for k, v in res.items(): print(f"control: {k}: {'HOLDS' if v else 'FAILS'}")
    return all(res.values())
if __name__ == "__main__":
    print("# census_run7_12ap_sort.txt — 2d, syntax trees only; the program's docstring states what it follows and what it can show")
    if not controls(): sys.exit("STOP: a negative control failed")
    root = Path("."); F, g, bad = graph(root); C = {}
    print(f"files under the three roots: {len(F)}")
    for k, e in ENTRY.items():
        C[k] = closure(g, e); lines = sum((root / f).read_text(encoding="utf-8").count("\n") for f in C[k])
        print(f"{k}: from {', '.join(e)}: IN {len(C[k])} files ({lines} lines), OUT {len(F) - len(C[k])}")
    print(f"import names under the roots that resolve to no file: {({k: sorted(v) for k, v in bad.items()}) or 'none'}")
    U = [u for f in F for u in unfollowed(root, f)]
    print(f"\n-- places the census cannot follow: {len(U)} under the three roots; {sum(1 for u in U if u[0] in C['path_wide'] | C['measure_wide'])} of them in a file that is IN somewhere")
    for f, l, n, lit, seg in U: print(f"{f}:{l} {n} literal {lit or 'none'} IN[{' '.join(k for k in C if f in C[k]) or 'nowhere'}] :: {seg}")
    print("\n-- every file: path narrow, path wide, measurement narrow, measurement wide")
    for f in F: print("  ".join("IN " if f in C[k] else "OUT" for k in ENTRY), f)
    if len(sys.argv) > 1:
        open(sys.argv[1], "w").write("file\t" + "\t".join(ENTRY) + "\n" + "".join(f + "\t" + "\t".join("IN" if f in C[k] else "OUT" for k in ENTRY) + "\n" for f in F))

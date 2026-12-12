"""12an-U35A — census for U35's Phase A ("Opt-in and the manifest enforced by the extractor classes"; INT-j12-33), in 12am_U34A/census_u34a.py's form.
Read-only: AST, and plain text lines where a string is the subject; no scanned module is imported, no database is opened.
usage, from the repository root: python3 -I census_u35a.py   (stdout: sections, then counts)
  (a) every construction of CloudExtractorBase, OpenAIExtractor or AnthropicExtractor under engine/, scripts/, analysis/ and tests/: a call
      of one of the three names (bare or as an attribute), a call of a class DEFINED IN THE SAME FILE with one of the three among its bases
      (a subclass, to any depth within the file), a call through a subscript of EXTRACTORS, and a `__new__` that names one of them (an
      instance built without the constructor); and every class definition that has one of the three among its bases;
  (b) every call of a method named run, extract_paper, extract_with_completeness or send, in the files that name one of the three classes
      or `run_cloud_extraction` (a file-level filter, stated because `run` is also subprocess.run's name); calls whose receiver is
      `subprocess`, or that are `pytest.main`-like, are left out by name;
  (c) every read or write of an attribute named run_id in the cloud path's own files (engine/cloud/, scripts/run_cloud_extraction.py), every
      WRITE of one anywhere in the four trees, and in tests/ every read or write of one in a file that names one of the three classes;
  (d) every read of enabled_arms: the attribute, and a string constant that holds the word (AST), and (PLAIN TEXT) every other line;
  (e) every call of init_cloud_tables;
  (f) every call of sqlite3.connect (or a bare connect) in the cloud path's own files and in engine/migrations/014_cloud_tables.py, with its
      argument as written and its mode (ro when the argument holds mode=ro; otherwise read-write, creating the file);
  (g) every call of open_run with its cloud_arms argument as written (absent = the default, no cloud arm);
  (h) every place CloudArmNotEnabled or DirtyTree is raised (a raise statement naming it), caught (an except clause naming it) or expected
      (a pytest.raises naming it), and every other line that names either (PLAIN TEXT);
  (i) Q4, lexical: for each test function in tests/ whose own body builds one of the three classes (as (a) defines it), or uses a fixture or
      helper of its file that does: whether its body or such a helper calls open_run or run_arm; whether it assigns run_id; which of run,
      extract_paper, extract_with_completeness and send it calls by name. The count of record for what each test REACHES at run time is the
      probe's PART 6 (the tests run under an observer); this section is what the source says.
Declared completeness: direct names, attributes, literals and text lines. A class reached through a variable bound to it under another name,
a subclass defined in another file, a construction through a factory in another file, a method reached through a variable or getattr, a
string built from pieces, and anything in a tree the lists do not name are not seen. (i) is lexical: a test that reaches a constructor
through a fixture or helper defined in another file (conftest.py, a shared fixture module) is not seen there, and a method named in a test
may never be reached at run time; PART 6 of the probe measures both."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "analysis", "tests"]
CLASSES = {"CloudExtractorBase", "OpenAIExtractor", "AnthropicExtractor"}
METHODS = {"run", "extract_paper", "extract_with_completeness", "send"}
CLOUD_FILES = lambda p: p.parts[:2] == ("engine", "cloud") or str(p) == "scripts/run_cloud_extraction.py"


def scopes(tree):
    out = {}
    def walk(node, name):
        for ch in ast.iter_child_nodes(node):
            n = f"{name}.{ch.name}" if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else name
            out[id(ch)] = n; walk(ch, n)
    walk(tree, "<module>"); return out


def line(src, n): return src.splitlines()[n - 1].strip()[:150]
def files(trees): return sorted(p for t in trees for p in Path(t).rglob("*.py") if "__pycache__" not in p.parts)
def last(node): return node.attr if isinstance(node, ast.Attribute) else (node.id if isinstance(node, ast.Name) else None)


def local_subclasses(tree):
    """names of classes defined in this file with one of the three among their bases, to any depth within the file"""
    known = set(CLASSES); found = {}
    changed = True
    while changed:
        changed = False
        for n in ast.walk(tree):
            if isinstance(n, ast.ClassDef) and n.name not in found and any(last(b) in known for b in n.bases):
                found[n.name] = n; known.add(n.name); changed = True
    return found


def builds(node, sub):
    """the construction sites inside `node`: (lineno, kind, name)"""
    out = []
    for n in ast.walk(node):
        if isinstance(n, ast.Call):
            f = n.func; nm = last(f)
            if nm in CLASSES: out.append((n.lineno, "call", nm))
            elif nm in sub: out.append((n.lineno, "call of a local subclass", nm))
            elif isinstance(f, ast.Subscript) and last(f.value) == "EXTRACTORS": out.append((n.lineno, "call through EXTRACTORS[...]", "EXTRACTORS"))
            elif nm == "__new__" and any(last(x) in CLASSES | set(sub) for x in [getattr(f, "value", None), *n.args] if x is not None):
                out.append((n.lineno, "__new__ (no constructor)", ast.unparse(n)[:60]))
    return out


rows = collections.defaultdict(list)
for p in files(TREES):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sc = scopes(t); L = src.splitlines(); seen = set()
    sub = local_subclasses(t)
    names_cloud = any(c in src for c in CLASSES) or "run_cloud_extraction" in src
    for name, node in sub.items():
        rows["(a) class definitions with one of the three among the bases"].append(f"{p}:{node.lineno} {sc.get(id(node), '')} | bases {[ast.unparse(b) for b in node.bases]}")
    for ln, kind, nm in builds(t, sub):
        owner = next((sc[id(n)] for n in ast.walk(t) if isinstance(n, ast.Call) and n.lineno == ln and id(n) in sc), "")
        rows[f"(a) constructions: {kind}"].append(f"{p}:{ln} {owner} | {nm} | {line(src, ln)}")
    for n in ast.walk(t):
        if isinstance(n, ast.Call):
            f = n.func; nm = last(f)
            if names_cloud and isinstance(f, ast.Attribute) and nm in METHODS and ast.unparse(f.value) not in ("subprocess", "sp", "pytest"):
                rows[f"(b) calls of .{nm}( in files that name the cloud path"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {ast.unparse(f.value)[:40]} | {line(src, n.lineno)}")
            if nm == "init_cloud_tables":
                rows["(e) calls of init_cloud_tables"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
            if nm == "connect" and (CLOUD_FILES(p) or str(p) == "engine/migrations/014_cloud_tables.py"):
                arg = ", ".join(ast.unparse(a) for a in n.args)[:70]
                rows["(f) sqlite3.connect in the cloud path's files"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | argument {arg} | mode {'ro (mode=ro)' if 'mode=ro' in arg else 'read-write, creates the file'}")
            if nm == "open_run":
                ca = next((ast.unparse(k.value) for k in n.keywords if k.arg == "cloud_arms"), None)
                rows["(g) calls of open_run" + (", cloud_arms given" if ca is not None else ", no cloud_arms argument")].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | cloud_arms {ca if ca is not None else '(absent)'}")
            if nm == "raises" and any(last(a) in ("CloudArmNotEnabled", "DirtyTree") for a in n.args):
                rows["(h) expected (pytest.raises)"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}"); seen.add(("h", n.lineno))
        if isinstance(n, ast.Attribute) and n.attr == "run_id":
            w = isinstance(n.ctx, ast.Store)
            if CLOUD_FILES(p) or w or (p.parts[0] == "tests" and any(c in src for c in CLASSES)):
                where = "the cloud path's own files" if CLOUD_FILES(p) else ("tests that name the classes" if p.parts[0] == "tests" and any(c in src for c in CLASSES) else "elsewhere (writes only)")
                rows[f"(c) run_id {'WRITE' if w else 'read'} — {where}"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {ast.unparse(n.value)[:40]} | {line(src, n.lineno)}")
        if isinstance(n, ast.Attribute) and n.attr == "enabled_arms":
            rows["(d) enabled_arms: attribute read" if not isinstance(n.ctx, ast.Store) else "(d) enabled_arms: attribute WRITE"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}"); seen.add(("d", n.lineno))
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and "enabled_arms" in n.value:
            for ln in range(n.lineno, (n.end_lineno or n.lineno) + 1):
                if "enabled_arms" in L[ln - 1] and ("d", ln) not in seen:
                    rows["(d) enabled_arms: string constant"].append(f"{p}:{ln} {sc.get(id(n), '')} | {line(src, ln)}"); seen.add(("d", ln))
        if isinstance(n, ast.Raise) and n.exc is not None and last(n.exc.func if isinstance(n.exc, ast.Call) else n.exc) in ("CloudArmNotEnabled", "DirtyTree"):
            rows["(h) raised"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}"); seen.add(("h", n.lineno))
        if isinstance(n, ast.ExceptHandler) and n.type is not None and any(last(x) in ("CloudArmNotEnabled", "DirtyTree") for x in ast.walk(n.type)):
            rows["(h) caught (except clause)"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}"); seen.add(("h", n.lineno))
    for i, l in enumerate(L, 1):
        if "enabled_arms" in l and ("d", i) not in seen:
            rows["(d) enabled_arms: PLAIN TEXT (comment, docstring part, name)"].append(f"{p}:{i} | {l.strip()[:150]}")
        if ("CloudArmNotEnabled" in l or "DirtyTree" in l) and ("h", i) not in seen:
            rows["(h) other lines naming CloudArmNotEnabled or DirtyTree (PLAIN TEXT)"].append(f"{p}:{i} | {l.strip()[:150]}")

# (i) Q4, lexical
tot = collections.Counter()
for p in files(["tests"]):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sub = local_subclasses(t)
    if not (any(c in src for c in CLASSES) or "run_cloud_extraction" in src): continue
    funcs = {n.name: n for n in ast.walk(t) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))}
    def closure(fn):
        """the function with every same-file function it names (helpers, fixtures taken as arguments), transitively"""
        seen_, todo = {}, [fn]
        while todo:
            f = todo.pop()
            if f.name in seen_: continue
            seen_[f.name] = f
            used = {x.id for x in ast.walk(f) if isinstance(x, ast.Name)} | {a.arg for a in f.args.args + f.args.kwonlyargs}
            todo += [funcs[u] for u in used if u in funcs and u not in seen_]
        return list(seen_.values())
    for fn in sorted((f for f in funcs.values() if f.name.startswith("test_")), key=lambda f: f.lineno):
        own = builds(fn, sub); cl = closure(fn)
        via = [b for f in cl if f is not fn for b in builds(f, sub)]
        if not own and not via: continue
        allcalls = {last(c.func) for f in cl for c in ast.walk(f) if isinstance(c, ast.Call)}
        opens = sorted(allcalls & {"open_run", "run_arm", "main"})
        sets = any(isinstance(x, ast.Attribute) and x.attr == "run_id" and isinstance(x.ctx, ast.Store) for f in cl for x in ast.walk(f))
        meth = sorted(allcalls & METHODS)
        kinds = sorted({k for _, k, _ in own + via})
        rows["(i) Q4 lexical: test functions that build one of the classes (own body or a same-file helper or fixture)"].append(
            f"{p}:{fn.lineno} {fn.name} | builds: {'own body' if own else 'via ' + str(sorted({f.name for f in cl if f is not fn and builds(f, sub)}))} {kinds} | "
            f"calls open_run/run_arm/main: {opens or 'no'} | assigns run_id: {sets} | calls by name: {meth or 'none'}")
        tot["test functions that build one of the classes (lexical)"] += 1
        tot["  of those, with an open_run / run_arm / main call in the body or a helper"] += bool(opens)
        tot["  of those, assigning run_id in the body or a helper"] += bool(sets)
        tot["  of those, with neither (no run opened and no run_id assigned, lexically)"] += (not opens and not sets)
        for m in METHODS: tot[f"  of those, calling .{m}( by name"] += (m in meth)
        tot["  of those, with neither and calling run/extract_paper/extract_with_completeness/send by name"] += (not opens and not sets and bool(meth))

for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")
print("\n== (i) Q4, lexical tallies (the run-time counts are the probe's PART 6)")
for k, v in tot.items(): print(f"{k}: {v}")

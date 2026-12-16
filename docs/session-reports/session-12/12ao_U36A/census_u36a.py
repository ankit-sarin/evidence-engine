"""12ao-U36A — census for U36's Phase A ("The cloud prompt is built from the codebook the manifest hashed"; INT-i12-10), in
12an_U35A/census_u35a.py's form. Read-only: AST, and plain text lines where a string is the subject; no scanned module is imported, no
database is opened.
usage, from the repository root: python3 -I census_u36a.py   (stdout: sections, then counts)
  (a) Q4: every call of build_extraction_prompt, expected_field_names, load_codebook, load_codebook_beside, load_codebook_for and
      codebook_path_for under engine/, scripts/, analysis/ and tests/ (a bare name or an attribute), with its arguments as written, whether a
      codebook path (or override) is passed, and the path's source as the census CLASSES it from the argument's text:
        "beside a database"  — the text holds db_path, db.db_path, .parent, _review_dir, review_dir or a load_codebook_beside call;
        "a review id"        — no path passed and the call takes a review id (load_codebook_for, codebook_path_for, and the
                               two builders' `else load_codebook_for(spec.review_id)` branch);
        "a command-line argument" — the text holds args. or argv;
        "a literal"          — the argument is a string constant or a Path(...) of one;
        "a variable (not decided)" — any other expression: named, not guessed;
  (b) every read of _review_dir, _codebook, codebook_hash, codebook_sha256 and expected_fields under engine/cloud/ (an attribute load);
  (c) every module-level name bound to the data root: a module-level assignment whose target is named DATA_ROOT or whose value names
      DATA_ROOT, and every `from … import DATA_ROOT`; then every read (a Name load) of DATA_ROOT under the four trees, and every
      `patch.object(<module>, "DATA_ROOT", …)` / `monkeypatch.setattr(<module>, "DATA_ROOT", …)` line (PLAIN TEXT, tests);
  (d) every read of args.db, and every list or tuple literal that holds the string "--db" (AST), with its file and line;
  (e) every call of data_root_for;
  (f) every call of open_run and of opening_refusals, with its codebook argument as written (keyword codebook=, or the second positional
      argument of opening_refusals), absent stated.
Declared completeness: direct names, attributes, literals and text lines. A function reached through a variable bound to it under another
name, a call through getattr, an import alias of another name (except `import … as` of the six names, which is followed within its file),
a path built in another function and passed in, and anything in a tree the lists do not name are not seen. The classification of (a) is
the census's reading of the argument's TEXT and nothing else: a variable named `path` is "not decided" even where the function's caller
passed a database's directory. What each test REACHES at run time (a database outside the data root; the codebook beside it) is measured
by the probe's PART 6, not here."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "analysis", "tests"]
FUNCS = {"build_extraction_prompt": 2, "expected_field_names": 1, "load_codebook": 0, "load_codebook_beside": 0,
         "load_codebook_for": 1, "codebook_path_for": None}   # index of the path argument (None: takes none)
ATTRS = {"_review_dir", "_codebook", "codebook_hash", "codebook_sha256", "expected_fields"}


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


def path_arg(call, name):
    i = FUNCS[name]
    kw = {"build_extraction_prompt": "codebook_path", "expected_field_names": "codebook_path", "load_codebook": "path",
          "load_codebook_beside": "db_path", "load_codebook_for": "override"}.get(name)
    for k in call.keywords:
        if k.arg == kw: return k.value
    if i is not None and len(call.args) > i: return call.args[i]
    return None


def classify(name, arg):
    if name == "codebook_path_for": return "a review id (no path; data_root_for(review_id))"
    if arg is None or (isinstance(arg, ast.Constant) and arg.value is None):
        if name in ("build_extraction_prompt", "expected_field_names", "load_codebook_for"):
            return "NO PATH — a review id (load_codebook_for(spec.review_id), the data root)"
        return "no argument"
    t = ast.unparse(arg)
    if name == "load_codebook_beside" or re.search(r"db_path|db\.db_path|\.parent|_review_dir|review_dir|load_codebook_beside", t):
        return "beside a database"
    if re.search(r"\bargs\.|argv", t): return "a command-line argument"
    if isinstance(arg, ast.Constant) or (isinstance(arg, ast.Call) and last(arg.func) == "Path" and arg.args and isinstance(arg.args[0], ast.Constant)):
        return "a literal"
    if re.search(r"codebook_path_for|data_root_for|DATA_ROOT", t): return "a review id (data root)"
    return "a variable (not decided)"


rows = collections.defaultdict(list); tally = collections.Counter()
for p in files(TREES):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sc = scopes(t); L = src.splitlines()
    alias = {a.asname: a.name for n in ast.walk(t) if isinstance(n, ast.ImportFrom) for a in n.names if a.asname and a.name in FUNCS}
    for n in ast.walk(t):
        if isinstance(n, ast.Call):
            nm = last(n.func); nm = alias.get(nm, nm)
            if nm in FUNCS:
                arg = path_arg(n, nm); c = classify(nm, arg)
                rows[f"(a) calls of {nm}"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | path arg: {ast.unparse(arg)[:70] if arg is not None else '(none)'} | source: {c} | {line(src, n.lineno)}")
                tally[(p.parts[0], nm, c)] += 1
            if nm == "data_root_for":
                rows["(e) calls of data_root_for"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
            if nm in ("open_run", "opening_refusals"):
                cbk = next((ast.unparse(k.value) for k in n.keywords if k.arg == "codebook"), None)
                if cbk is None and nm == "opening_refusals" and len(n.args) > 1: cbk = ast.unparse(n.args[1])
                rows[f"(f) calls of {nm}"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | codebook: {cbk if cbk is not None else '(absent)'}")
        if isinstance(n, ast.Attribute) and n.attr in ATTRS and p.parts[:2] == ("engine", "cloud") and isinstance(n.ctx, ast.Load):
            rows[f"(b) reads of .{n.attr} under engine/cloud/"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
        if isinstance(n, ast.Attribute) and n.attr == "db" and last(n.value) == "args" and isinstance(n.ctx, ast.Load):
            rows["(d) reads of args.db"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
        if isinstance(n, (ast.List, ast.Tuple)) and any(isinstance(e, ast.Constant) and e.value == "--db" for e in n.elts):
            rows["(d) list or tuple literals holding \"--db\""].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
        if isinstance(n, ast.Name) and n.id == "DATA_ROOT" and isinstance(n.ctx, ast.Load):
            rows["(c) reads of DATA_ROOT"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
    for n in t.body:
        if isinstance(n, (ast.Assign, ast.AnnAssign)):
            targets = n.targets if isinstance(n, ast.Assign) else [n.target]
            tn = [ast.unparse(x) for x in targets]
            if any("DATA_ROOT" in x for x in tn) or (n.value is not None and "DATA_ROOT" in ast.unparse(n.value)):
                rows["(c) module-level names bound to the data root (assignment)"].append(f"{p}:{n.lineno} | {line(src, n.lineno)}")
        if isinstance(n, ast.ImportFrom) and any(a.name == "DATA_ROOT" for a in n.names):
            rows["(c) module-level names bound to the data root (from … import DATA_ROOT)"].append(f"{p}:{n.lineno} | from {n.module} import DATA_ROOT")
    for n in ast.walk(t):   # imports of DATA_ROOT inside a function (not module-level; listed apart)
        if isinstance(n, ast.ImportFrom) and any(a.name == "DATA_ROOT" for a in n.names) and n not in t.body:
            rows["(c) function-level imports of DATA_ROOT"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | from {n.module} import DATA_ROOT")
    for i, l in enumerate(L, 1):
        if '"DATA_ROOT"' in l or "'DATA_ROOT'" in l:
            rows["(c) lines patching DATA_ROOT by name (PLAIN TEXT)"].append(f"{p}:{i} | {l.strip()[:150]}")

for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")
print("\n== (a) by tree, function and source of the codebook path")
for (tree, nm, c), v in sorted(tally.items()): print(f"{tree} | {nm} | {c}: {v}")

"""12am-U34A — census for U34's Phase A ("A non-integer `retry-after` does not abort the run"; INT-j12-32), in 12al_U33A/census_u33a.py's form.
Read-only: AST, and plain text lines where a string is the subject; no scanned module is imported, no database is opened.
usage, from the repository root: python3 -I census_u34a.py   (stdout: sections, then counts)
  (a) every read of a response's or an exception's headers under engine/, scripts/, analysis/ and tests/: every attribute named
      `headers` (WRITE when stored to), with its receiver, and every keyword argument or dict-literal key named headers;
  (b) every string "retry-after" or "retry_after": a string constant that holds either (AST), a name or attribute retry_after (AST),
      and (PLAIN TEXT) every other line that holds either, comments and docstrings included;
  (c) every call of sleep (time.sleep, a bare sleep, or any attribute named sleep), with its enclosing function and its argument as
      written;
  (d) every except clause inside a function named run in engine/cloud/: the class it names, its line span, whether its body holds a
      raise statement, and every call its body makes, as written — the calls are where the body can raise before it finishes; the
      reading of each is the read-out's (Q1), not the census's;
  (e) every place an exception class of a pinned SDK is named: an attribute of `openai` or `anthropic` (or of a name bound to either,
      or of their _exceptions modules) whose name ends in Error, or the names APIStatusError / APIError;
  (f) every test function whose body names RateLimitError or a `headers` attribute, keyword or key, with the lines that do;
  (g) for the record, lines holding retry-after or retry_after in CLAUDE.md, docs/architecture/ and docs/inventory/, and in
      requirements.txt the three pins.
Declared completeness: direct names, attributes, literals and text lines. A header read through a variable holding the headers
object under another name, a sleep reached through a variable or reflection, an exception class bound to another name and then named
by it, a string built from pieces, and anything in a tree the lists do not name are not seen. (d) reads functions named `run` in
engine/cloud/ only: an except clause in a function they call is not listed there. (e) reports by attribute name: an attribute ending
in Error on a receiver other than the two SDK modules is not listed."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "analysis", "tests"]
WORDS = ["retry-after", "retry_after"]


def scopes(tree):
    out = {}
    def walk(node, name):
        for ch in ast.iter_child_nodes(node):
            n = f"{name}.{ch.name}" if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else name
            out[id(ch)] = n; walk(ch, n)
    walk(tree, "<module>"); return out


def line(src, n): return src.splitlines()[n - 1].strip()[:150]
def files(trees): return sorted(p for t in trees for p in Path(t).rglob("*.py") if "__pycache__" not in p.parts)


rows = collections.defaultdict(list)
for p in files(TREES):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sc = scopes(t); seen = set()
    for n in ast.walk(t):
        if isinstance(n, ast.Attribute) and n.attr == "headers":
            rows["(a) attribute .headers"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {'WRITE' if isinstance(n.ctx, ast.Store) else 'read'} | receiver {ast.unparse(n.value)[:50]} | {line(src, n.lineno)}")
        if isinstance(n, ast.Call):
            for kw in n.keywords:
                if kw.arg == "headers":
                    rows["(a) keyword argument headers="].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {line(src, n.lineno)}")
            f = n.func; name = f.attr if isinstance(f, ast.Attribute) else (f.id if isinstance(f, ast.Name) else None)
            if name == "sleep":
                recv = ast.unparse(f.value)[:30] if isinstance(f, ast.Attribute) else "(bare name)"
                rows["(c) calls of sleep"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {recv} | argument {', '.join(ast.unparse(a) for a in n.args)[:80]}")
        if isinstance(n, ast.Dict):
            for k in n.keys:
                if isinstance(k, ast.Constant) and k.value == "headers":
                    rows["(a) dict-literal key 'headers'"].append(f"{p}:{k.lineno} {sc.get(id(k), '')} | {line(src, k.lineno)}")
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and any(w in n.value for w in WORDS):
            for ln in range(n.lineno, (n.end_lineno or n.lineno) + 1):
                if any(w in src.splitlines()[ln - 1] for w in WORDS):
                    rows["(b) retry-after / retry_after"].append(f"{p}:{ln} {sc.get(id(n), '')} | string constant | {line(src, ln)}"); seen.add(ln)
        if (isinstance(n, ast.Name) and n.id == "retry_after") or (isinstance(n, ast.Attribute) and n.attr == "retry_after"):
            if n.lineno not in seen:
                rows["(b) retry-after / retry_after"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | name {'WRITE' if isinstance(n.ctx, ast.Store) else 'read'} | {line(src, n.lineno)}"); seen.add(n.lineno)
        if isinstance(n, ast.Attribute) and (n.attr.endswith("Error") or n.attr in ("APIStatusError", "APIError")):
            recv = ast.unparse(n.value)
            if re.fullmatch(r"(openai|anthropic)(\._exceptions)?", recv):
                rows[f"(e) {recv.split('.')[0]}.<…Error> named"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {recv}.{n.attr} | {line(src, n.lineno)}")
        if isinstance(n, ast.FunctionDef) and n.name == "run" and p.parts[:2] == ("engine", "cloud"):
            for h in (x for x in ast.walk(n) if isinstance(x, ast.ExceptHandler)):
                calls = sorted({ast.unparse(c.func) for s in h.body for c in ast.walk(s) if isinstance(c, ast.Call)})
                has_raise = any(isinstance(x, ast.Raise) for s in h.body for x in ast.walk(s))
                rows["(d) except clauses inside run() in engine/cloud/"].append(
                    f"{p}:{h.lineno}–{h.end_lineno} {sc.get(id(n), '')} | except {ast.unparse(h.type) if h.type else '(bare)'} | raise statement in body: {has_raise} | calls in body: {calls}")
    for i, l in enumerate(src.splitlines(), 1):
        if any(w in l for w in WORDS) and i not in seen:
            rows["(b) retry-after / retry_after"].append(f"{p}:{i} | PLAIN TEXT | {l.strip()[:150]}")
for p in files(["tests"]):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); L = src.splitlines()
    for fn in (n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")):
        hits = [(i, L[i - 1].strip()[:130]) for i in range(fn.lineno, (fn.end_lineno or fn.lineno) + 1) if re.search(r"RateLimitError|\bheaders\b", L[i - 1])]
        if hits:
            rows["(f) tests naming RateLimitError or headers"].append(f"{p}:{fn.lineno} {fn.name}" + "".join(f"\n      :{i} {l}" for i, l in hits))
for extra in [Path("CLAUDE.md"), *sorted(Path("docs/architecture").rglob("*")), *sorted(Path("docs/inventory").rglob("*"))]:
    if extra.is_file():
        for i, l in enumerate(extra.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            if any(w in l for w in WORDS):
                rows["(g) retry-after / retry_after outside the four trees"].append(f"{extra}:{i} | {l.strip()[:170]}")
for i, l in enumerate(Path("requirements.txt").read_text().splitlines(), 1):
    if re.match(r"(openai|anthropic|httpx)==", l): rows["(g) the pins, requirements.txt"].append(f"requirements.txt:{i} | {l}")
for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")

"""12ak-U31B step 2b — census before the edit, in 12aj_U31A/census_u31a.py's form: its sections (a) and (g) re-run at HEAD with its own
code, and one section added. Read-only: AST; no scanned module is imported, no database is opened.
usage, from the repository root: python3 -I census_u31b.py   (stdout: sections, then counts)
  (a) every call of parse_response_to_spans under engine/, scripts/, tests/ and analysis/, with its enclosing function and receiver;
  (g) test functions coupled to the null, the missing-key and the coercion behaviour, and (g') those that call the parser or a
      transport's extract_paper with string values only — census_u31a.py's rule, unchanged: each with the value shapes its span literals hold;
  (h) ADDED: every test function, in any test file, whose body names extracted_data (a string constant holding it — a SQL column or a
      dict key — an attribute or a keyword argument), with every assert of it whose source names extracted_data; and every test
      function that passes a NAMED object to parse_response_to_spans and reads that name again afterwards (the caller's object after
      the call), with the lines that read it.
Declared completeness: as census_u31a.py's — direct names, attributes and literals; a span built outside a dict literal, a read made
through a helper, or a call through a variable is not seen. The selected runs and the gate find what this cannot (R725(b))."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "tests", "analysis"]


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
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sc = scopes(t)
    for n in ast.walk(t):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "parse_response_to_spans":
            rows["(a) calls of parse_response_to_spans"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {ast.unparse(n.func.value)} | {line(src, n.lineno)}")

def value_kinds(fn):
    kinds = []
    for d in (x for x in ast.walk(fn) if isinstance(x, ast.Dict)):
        keys = [k.value if isinstance(k, ast.Constant) else None for k in d.keys]
        if "field_name" not in keys or not ({"value", "source_snippet", "confidence", "tier"} & set(keys)):
            continue   # a span literal: a dict naming a field and at least one other span key
        if "value" not in keys:
            kinds.append("no value key")
        else:
            v = d.values[keys.index("value")]
            if isinstance(v, ast.Constant):
                if v.value is None: kinds.append("None")
                elif isinstance(v.value, bool): kinds.append("bool")
                elif isinstance(v.value, (int, float)): kinds.append(type(v.value).__name__)
                elif v.value == "": kinds.append("empty string")
            elif isinstance(v, (ast.List, ast.Tuple)): kinds.append("list")
            elif isinstance(v, ast.Dict): kinds.append("dict")
        if "source_snippet" not in keys:
            kinds.append("no source_snippet key")
    return sorted(set(kinds))


for p in sorted(Path("tests").rglob("*.py")):
    src = p.read_text(encoding="utf-8")
    if "engine.cloud" not in src:
        continue
    t = ast.parse(src)
    for fn in (n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")):
        names = {x.attr for x in ast.walk(fn) if isinstance(x, ast.Attribute)} | {x.id for x in ast.walk(fn) if isinstance(x, ast.Name)}
        strs = {x.value for x in ast.walk(fn) if isinstance(x, ast.Constant) and isinstance(x.value, str)}
        why = sorted(names & {"parse_response_to_spans", "extract_paper", "_last_salvage", "canonical_absence_sentinel"}) + sorted(strs & {"empty_string_to_null"})
        kinds = value_kinds(fn)
        if not (why or kinds):
            continue
        key = "(g) tests coupled — holding a null, missing-key, non-string or empty value, or a missing snippet" if kinds else "(g') tests that call the parser or extract_paper with string values only"
        asserts = [ast.unparse(a.test)[:110] for a in ast.walk(fn) if isinstance(a, ast.Assert)]
        rows[key].append(f"{p}:{fn.lineno} {fn.name} | names {why} | value kinds {kinds} | params {[a.arg for a in fn.args.args if a.arg != 'self']}"
                         + ("".join(f"\n      assert {a}" for a in asserts) if kinds else f" | asserts {len(asserts)}"))

for p in files(["tests"]):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src)
    for fn in (n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")):
        strs = [x.value for x in ast.walk(fn) if isinstance(x, ast.Constant) and isinstance(x.value, str)]
        named = any("extracted_data" in s for s in strs) or any(isinstance(x, ast.Attribute) and x.attr == "extracted_data" for x in ast.walk(fn)) \
            or any(isinstance(x, ast.keyword) and x.arg == "extracted_data" for x in ast.walk(fn))
        if named:
            asserts = [ast.unparse(a.test)[:150] for a in ast.walk(fn) if isinstance(a, ast.Assert) and "extracted_data" in ast.unparse(a)]
            rows["(h) tests naming extracted_data"].append(f"{p}:{fn.lineno} {fn.name} | asserts naming it {len(asserts)}" + "".join(f"\n      assert {a}" for a in asserts))
        for c in (x for x in ast.walk(fn) if isinstance(x, ast.Call) and isinstance(x.func, ast.Attribute) and x.func.attr == "parse_response_to_spans"):
            if c.args and isinstance(c.args[0], ast.Name):
                later = sorted({x.lineno for x in ast.walk(fn) if isinstance(x, ast.Name) and x.id == c.args[0].id and x.lineno > c.lineno})
                rows["(h') tests passing a named object to the parser"].append(
                    f"{p}:{c.lineno} {fn.name} | argument {c.args[0].id} | read again after the call at lines {later or 'none'}"
                    + "".join(f"\n      :{n} {line(src, n)}" for n in later))
for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")

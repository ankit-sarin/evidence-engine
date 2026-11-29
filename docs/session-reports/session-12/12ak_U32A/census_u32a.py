"""12ak-U32A — census for U32's Phase A ("Both transports store one response the same way"; INT-j12-19), in 12aj_U31A/census_u31a.py's
form. Read-only: AST, and plain text lines where a string is the subject; no scanned module is imported, no database is opened.
usage, from the repository root: python3 -I census_u32a.py   (stdout: sections, then counts)
  (a) every call of an attribute named extract_paper, and every call of an attribute named run whose file names a cloud transport
      (OpenAIExtractor, AnthropicExtractor, engine.cloud or EXTRACTORS), under engine/, scripts/, tests/ and analysis/, with its
      enclosing function and receiver;
  (b) every read or write of a "notes" key or column under the four trees: a subscript or .get() with the constant "notes", a keyword
      argument named notes, and (PLAIN TEXT) every line of a string constant that holds the word notes inside SQL naming a cloud table;
  (c) every occurrence of the string empty_string_to_null (PLAIN TEXT lines, comments and strings included) under the four trees,
      and, for the record, in CLAUDE.md, docs/architecture/ and docs/inventory/;
  (d) every string constant under the four trees that names cloud_evidence_spans, with its SQL verb and the columns of that table it
      names (matched against the table's eight columns);
  (e) the tests of Q3: every test function, in any test file, whose body holds a span literal (a dict with a "field_name" key and at
      least one other span key) whose "value" is the empty string, whitespace only or None, or that names empty_string_to_null, or
      whose name holds "empty" or "null" and whose file names engine.cloud — each with its parameters and its assert statements.
Declared completeness: direct names, attributes, literals and text lines; a call through a variable or reflection, a span built
outside a dict literal (a helper, a comprehension), SQL assembled from pieces, or a reference in a tree the lists do not name is not
seen. (e) reports what a test's own body holds; a behaviour reached only through a shared helper is not attributed."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "tests", "analysis"]
COLS = ["id", "cloud_extraction_id", "field_name", "value", "source_snippet", "confidence", "tier", "notes"]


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
    cloudy = bool(re.search(r"OpenAIExtractor|AnthropicExtractor|engine\.cloud|EXTRACTORS", src))
    for n in ast.walk(t):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute):
            if n.func.attr == "extract_paper":
                rows["(a) calls of extract_paper"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {ast.unparse(n.func.value)[:40]} | {line(src, n.lineno)}")
            if n.func.attr == "run" and cloudy and not ast.unparse(n.func.value).startswith(("subprocess", "asyncio")):
                rows["(a') calls of .run in files naming a cloud transport"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {ast.unparse(n.func.value)[:40]} | {line(src, n.lineno)}")
            if n.func.attr == "get" and n.args and isinstance(n.args[0], ast.Constant) and n.args[0].value == "notes":
                rows["(b) notes read or written"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | .get('notes') | {line(src, n.lineno)}")
            for kw in n.keywords:
                if kw.arg == "notes":
                    rows["(b) notes read or written"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | keyword notes= | {line(src, n.lineno)}")
        if isinstance(n, ast.Subscript) and isinstance(n.slice, ast.Constant) and n.slice.value == "notes":
            kind = "WRITE" if isinstance(n.ctx, ast.Store) else "read"
            rows["(b) notes read or written"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | [\"notes\"] {kind} | {line(src, n.lineno)}")
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and "cloud_evidence_spans" in n.value:
            verbs = sorted(set(re.findall(r"\b(SELECT|INSERT|UPDATE|DELETE|CREATE|DROP|ALTER|PRAGMA)\b", n.value)))
            cols = [c for c in COLS if re.search(rf"\b{c}\b", n.value)]
            star = " *" if re.search(r"SELECT\s+(\w+\.)?\*|COUNT\(\*\)", n.value) else ""
            rows["(d) SQL or text naming cloud_evidence_spans"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {verbs or 'no verb'}{star} | columns {cols}")
            if "notes" in cols:
                rows["(b') SQL naming cloud_evidence_spans.notes"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {verbs}")
    for i, l in enumerate(src.splitlines(), 1):
        if "empty_string_to_null" in l:
            rows["(c) empty_string_to_null (text lines, the four trees)"].append(f"{p}:{i} | {l.strip()[:150]}")
for extra in [Path("CLAUDE.md"), *sorted(Path("docs/architecture").rglob("*")), *sorted(Path("docs/inventory").rglob("*"))]:
    if extra.is_file():
        hits = [i for i, l in enumerate(extra.read_text(encoding="utf-8", errors="replace").splitlines(), 1) if "empty_string_to_null" in l]
        if hits:
            rows["(c') empty_string_to_null outside the four trees (count, lines)"].append(f"{extra} | {len(hits)} | lines {hits}")


def value_kinds(fn):
    kinds = []
    for d in (x for x in ast.walk(fn) if isinstance(x, ast.Dict)):
        keys = [k.value if isinstance(k, ast.Constant) else None for k in d.keys]
        if "field_name" not in keys or not ({"value", "source_snippet", "confidence", "tier"} & set(keys)) or "value" not in keys:
            continue
        v = d.values[keys.index("value")]
        if isinstance(v, ast.Constant):
            if v.value is None: kinds.append("None")
            elif v.value == "": kinds.append("empty string")
            elif isinstance(v.value, str) and not v.value.strip(): kinds.append("whitespace only")
    return sorted(set(kinds))


for p in files(["tests"]):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); cloudy = "engine.cloud" in src
    for fn in (n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")):
        strs = {x.value for x in ast.walk(fn) if isinstance(x, ast.Constant) and isinstance(x.value, str)}
        kinds = value_kinds(fn); named = "empty_string_to_null" in strs
        by_name = cloudy and bool(re.search(r"empty|null", fn.name))
        if not (kinds or named or by_name):
            continue
        asserts = [ast.unparse(a.test)[:120] for a in ast.walk(fn) if isinstance(a, ast.Assert)]
        rows["(e) tests of an empty, whitespace or None value, or naming empty_string_to_null"].append(
            f"{p}:{fn.lineno} {fn.name} | value kinds {kinds} | names the string {named} | params {[a.arg for a in fn.args.args if a.arg != 'self']}"
            + "".join(f"\n      assert {a}" for a in asserts))
for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")

"""12al-U33A — census for U33's Phase A ("--max-cost counts every paid attempt"; INT-j12-31), in 12ak_U32A/census_u32a.py's form.
Read-only: AST, and plain text lines where a string is the subject; no scanned module is imported, no database is opened.
usage, from the repository root: python3 -I census_u33a.py   (stdout: sections, then counts)
  (a) every read and write of cost_usd, total_cost, total_cost_usd, max_cost and max_cost_usd under engine/, scripts/, tests/ and
      analysis/: a subscript or .get() with the constant (WRITE when stored to or augmented), a dict-literal key, a keyword argument,
      a function parameter, an attribute (args.max_cost) — and (PLAIN TEXT) every other line of a string constant that holds the word;
  (b) every read and write of the two price attributes (cost_input_per_m, cost_output_per_m) and of the spec's price fields
      (input_per_m, output_per_m), as attributes, keywords, annotated fields and text;
  (c) every read of a provider usage field in engine/cloud/ (an attribute, or the constant in getattr / hasattr): .usage,
      prompt_tokens, completion_tokens, completion_tokens_details, reasoning_tokens, input_tokens, output_tokens, thinking_tokens,
      cache_creation_input_tokens, cache_read_input_tokens, prompt_tokens_details, cached_tokens, total_tokens;
  (d) every call of an attribute named run, extract_paper, extract_with_completeness or send in a file that names a cloud transport
      (OpenAIExtractor, AnthropicExtractor, engine.cloud, EXTRACTORS or CloudExtractorBase), and every call of record_call (a name
      or an attribute) anywhere in the four trees, with its enclosing function, receiver and the keywords it passes;
  (e) every string constant under the four trees that reads as SQL (it holds SELECT, INSERT, UPDATE, CREATE or ALTER) and names a cost
      or token column (cost_usd, input_tokens, output_tokens, reasoning_tokens), with its verbs, the tables it names among the cloud
      and run tables, and those columns;
  (f) every test function with an assert statement whose text holds "cost", with those asserts; and every test file that holds
      max_cost (PLAIN TEXT);
  (g) for the record, lines holding --max-cost or max_cost in CLAUDE.md, docs/architecture/ and docs/inventory/.
Declared completeness: direct names, attributes, literals and text lines; a call through a variable or reflection, a key built from
pieces, SQL assembled from pieces, a usage field read by a name not listed in (c), or a reference in a tree the lists do not name is
not seen. (d) reports calls by attribute name in files that name a cloud transport: a call of `run` on another object in such a file
is listed and marked by its receiver, and a cloud call in a file that names none of the five words is not seen."""
import ast, collections, re
from pathlib import Path

TREES = ["engine", "scripts", "tests", "analysis"]
COST = ["cost_usd", "total_cost", "total_cost_usd", "max_cost", "max_cost_usd"]
PRICE = ["cost_input_per_m", "cost_output_per_m", "input_per_m", "output_per_m"]
USAGE = ["usage", "prompt_tokens", "completion_tokens", "completion_tokens_details", "reasoning_tokens", "input_tokens", "output_tokens",
         "thinking_tokens", "cache_creation_input_tokens", "cache_read_input_tokens", "prompt_tokens_details", "cached_tokens", "total_tokens"]
CALLS = ["run", "extract_paper", "extract_with_completeness", "send"]
SQLCOLS = ["cost_usd", "input_tokens", "output_tokens", "reasoning_tokens"]
TABLES = ["cloud_extractions", "cloud_evidence_spans", "run_calls", "run_manifests", "run_stage_configs", "extractions"]


def scopes(tree):
    out = {}
    def walk(node, name):
        for ch in ast.iter_child_nodes(node):
            n = f"{name}.{ch.name}" if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else name
            out[id(ch)] = n; walk(ch, n)
    walk(tree, "<module>"); return out


def line(src, n): return src.splitlines()[n - 1].strip()[:140]
def files(trees): return sorted(p for t in trees for p in Path(t).rglob("*.py") if "__pycache__" not in p.parts)


rows = collections.defaultdict(list)
for p in files(TREES):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src); sc = scopes(t)
    cloudy = bool(re.search(r"OpenAIExtractor|AnthropicExtractor|engine\.cloud|EXTRACTORS|CloudExtractorBase", src))
    in_cloud = p.parts[:2] == ("engine", "cloud")
    seen = collections.defaultdict(set)   # term -> line numbers already attributed by an AST node
    aug = {id(n.target) for n in ast.walk(t) if isinstance(n, ast.AugAssign)}

    def add(group, term, n, kind):
        rows[f"{group} {term}"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {kind} | {line(src, n.lineno)}"); seen[term].add(n.lineno)

    for n in ast.walk(t):
        if isinstance(n, ast.Subscript) and isinstance(n.slice, ast.Constant) and isinstance(n.slice.value, str):
            v = n.slice.value
            if v in COST:
                add("(a)", v, n, "[…] WRITE" if isinstance(n.ctx, ast.Store) or id(n) in aug else "[…] read")
        if isinstance(n, ast.Call):
            f = n.func
            if isinstance(f, ast.Attribute) and f.attr == "get" and n.args and isinstance(n.args[0], ast.Constant) and n.args[0].value in COST:
                add("(a)", n.args[0].value, n, ".get() read")
            for kw in n.keywords:
                if kw.arg in COST: add("(a)", kw.arg, n, "keyword argument (passed)")
                if kw.arg in PRICE: add("(b)", kw.arg, n, "keyword argument (passed)")
            if isinstance(f, ast.Name) and f.id in ("getattr", "hasattr") and len(n.args) > 1 and isinstance(n.args[1], ast.Constant) and n.args[1].value in USAGE and in_cloud:
                add("(c)", n.args[1].value, n, f"{f.id}() read")
            name = f.attr if isinstance(f, ast.Attribute) else (f.id if isinstance(f, ast.Name) else None)
            recv = ast.unparse(f.value)[:40] if isinstance(f, ast.Attribute) else "(bare name)"
            if name in CALLS and isinstance(f, ast.Attribute) and cloudy and not recv.startswith(("subprocess", "asyncio")):
                rows[f"(d) calls of .{name} in files naming a cloud transport"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {recv} | {line(src, n.lineno)}")
            if name == "record_call":
                kws = [k.arg for k in n.keywords if k.arg]
                rows["(d) calls of record_call"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | receiver {recv} | keywords {kws}")
        if isinstance(n, ast.Dict):
            for k in n.keys:
                if isinstance(k, ast.Constant) and k.value in COST: add("(a)", k.value, k, "dict-literal key WRITE")
        if isinstance(n, ast.arg) and n.arg in COST: add("(a)", n.arg, n, "function parameter")
        if isinstance(n, ast.Attribute):
            if n.attr in COST: add("(a)", n.attr, n, "attribute " + ("WRITE" if isinstance(n.ctx, ast.Store) else "read"))
            if n.attr in PRICE: add("(b)", n.attr, n, "attribute " + ("WRITE" if isinstance(n.ctx, ast.Store) else "read"))
            if n.attr in USAGE and in_cloud: add("(c)", n.attr, n, "attribute read")
        if isinstance(n, ast.AnnAssign) and isinstance(n.target, ast.Name) and n.target.id in PRICE: add("(b)", n.target.id, n, "annotated field (declared)")
        if isinstance(n, ast.Constant) and isinstance(n.value, str) and re.search(r"\b(SELECT|INSERT|UPDATE|CREATE|ALTER)\b", n.value):
            cols = [c for c in SQLCOLS if re.search(rf"\b{c}\b", n.value)]
            if cols:
                verbs = sorted(set(re.findall(r"\b(SELECT|INSERT|UPDATE|CREATE|ALTER)\b", n.value)))
                tabs = [x for x in TABLES if re.search(rf"\b{x}\b", n.value)]
                agg = " SUM" if re.search(r"SUM\(", n.value) else ""
                rows["(e) SQL text naming a cost or token column"].append(f"{p}:{n.lineno} {sc.get(id(n), '')} | {verbs}{agg} | tables {tabs} | columns {cols}")
    for i, l in enumerate(src.splitlines(), 1):
        for term in COST:
            if re.search(rf"(?<![A-Za-z0-9_]){term}(?![A-Za-z0-9_])", l) and i not in seen[term]:
                rows[f"(a) {term}"].append(f"{p}:{i} | PLAIN TEXT | {l.strip()[:140]}")
        for term in PRICE:
            if re.search(rf"(?<![A-Za-z0-9_]){term}(?![A-Za-z0-9_])", l) and i not in seen[term]:
                rows[f"(b) {term}"].append(f"{p}:{i} | PLAIN TEXT | {l.strip()[:140]}")
for p in files(["tests"]):
    src = p.read_text(encoding="utf-8"); t = ast.parse(src)
    if "max_cost" in src:
        rows["(f') test files holding max_cost (text)"].append(f"{p} | lines {[i for i, l in enumerate(src.splitlines(), 1) if 'max_cost' in l]}")
    for fn in (n for n in ast.walk(t) if isinstance(n, ast.FunctionDef) and n.name.startswith("test_")):
        asserts = [(a.lineno, ast.unparse(a.test)[:130]) for a in ast.walk(fn) if isinstance(a, ast.Assert) and "cost" in ast.unparse(a.test)]
        if asserts:
            rows["(f) tests with an assert on a cost"].append(f"{p}:{fn.lineno} {fn.name}" + "".join(f"\n      :{n} assert {a}" for n, a in asserts))
for extra in [Path("CLAUDE.md"), *sorted(Path("docs/architecture").rglob("*")), *sorted(Path("docs/inventory").rglob("*"))]:
    if extra.is_file():
        for i, l in enumerate(extra.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
            if "max-cost" in l or "max_cost" in l:
                rows["(g) --max-cost / max_cost outside the four trees"].append(f"{extra}:{i} | {l.strip()[:170]}")
for k in sorted(rows):
    print(f"\n-- {k}: {len(rows[k])}")
    for r in rows[k]: print("  " + r)
print("\n== counts")
for k in sorted(rows): print(f"{k}: {len(rows[k])}")

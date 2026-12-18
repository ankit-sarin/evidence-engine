"""12ap-OPENSCRIPT-A 2c: session_open_check.py read by its syntax tree (not imported, not run): its SECTIONS, and for each section function the
expected-file keys it reads (v["..."], v.get("..."), and x["..."] for the loop over v in repos), the commands it runs (sh(...)'s literal first arguments), the files it opens and its rows' names.
usage, repo root: python3 -I -B tool_read.py <commit>"""
import ast, hashlib, subprocess, sys
src = subprocess.run(["git", "show", f"{sys.argv[1]}:docs/session-reports/tools/session_open_check.py"], capture_output=True, text=True, check=True).stdout
print(f"session_open_check.py at {sys.argv[1]}: sha256 {hashlib.sha256(src.encode()).hexdigest()}, {src.count(chr(10))} lines")
T = ast.parse(src)
secs = next(ast.literal_eval(n.value) for n in T.body if isinstance(n, ast.Assign) and getattr(n.targets[0], "id", "") == "SECTIONS")
print("SECTIONS:", len(secs), ", ".join(secs))
F = {n.name: n for n in T.body if isinstance(n, ast.FunctionDef)}
def lit(x):
    try: return ast.literal_eval(x)
    except Exception: return ast.unparse(x)
for s in secs:
    f = F[s]; keys, cmds, rows, opens = [], [], [], []
    for n in ast.walk(f):
        if isinstance(n, ast.Subscript) and isinstance(n.value, ast.Name) and n.value.id in ("v", "x"): keys.append(lit(n.slice))
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "get" and getattr(n.func.value, "id", "") in ("v", "x"): keys.append(lit(n.args[0]))
        if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "sh": cmds.append(" ".join(str(lit(a)) for a in n.args[:3]))
        if isinstance(n, ast.Call) and getattr(n.func, "id", "") == "row": rows.append(ast.unparse(n.args[0])[:70])
        if isinstance(n, ast.Call) and getattr(n.func, "id", "") in ("open", "H") or (isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr in ("read_text", "read_bytes", "listdir", "stat")):
            opens.append(ast.unparse(n)[:60])
    print(f"\n[{s}] lines {f.lineno}-{f.end_lineno}\n  keys: {sorted(set(map(str, keys)))}\n  commands: {cmds}\n  rows: {rows}\n  reads: {sorted(set(opens))}")

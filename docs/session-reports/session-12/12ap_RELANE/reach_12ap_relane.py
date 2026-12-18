"""12ap-RELANE 2a (reach_12ap_relane.py, made from 12ap_TRACE/reach_12ap_trace.py at cd3d523 by replacement): which defs under engine/, scripts/ and analysis/ each seed of T1 can reach by name, and which classes are SCHEMA
classes (T3). Syntax trees only: every file is read as text and parsed with ast; nothing under the three roots is imported or executed. The import closure
is census_run7_12ap_sort.py's (12ap_SORT/, loaded by path; it too reads syntax trees only).

T1, the seeds: PATH = scripts/run_pipeline.py's module level, main() and run_pipeline(), with the calls of _stage_search, _stage_screen, _stage_parse and
_stage_export not followed (a call to one of them is skipped whole, its arguments included, wherever it stands in the closure); RESCREEN =
engine/agents/ft_screener.py's module level and main(); MEASURE = engine/analysis/concordance.py's module level and main().
T2, reach by name: the files are the seed file's import closure. A def (function, method or class, nested ones included) is REACHED when it lies in a seed
def, or when an identifier equal to its name (a Name read, or an Attribute's attr) occurs in the body of a REACHED def or at the module level of a file of
the closure. Module level means every statement outside a def's body, with a class body's own statements, a def's decorators, defaults, annotations and a
class's bases counted at the level where they run. A REACHED class reaches all its methods. Places it cannot follow are listed: importlib.import_module,
__import__, exec, eval, runpy, getattr with a non-literal name, and a string constant naming a module or a callable under the roots. When such a place lies
in REACHED code and names what it could load, every def of each module it could load is REACHED and that module's import closure joins the files; where it
names nothing loadable (getattr on an object) it is listed as such and loads nothing.
T2 as R868(b) corrects it, the mode of record here: (i) the `if __name__ == "__main__":` block of a file that is not the seed file is not followed (its
statements are not module level for this purpose); (ii) the name main marks only the def of that name in the naming file. Nothing else in T2 changes. This
is reach_12ap_trace.py's guard=True reading, now the default.
T3, SCHEMA: the classes whose model_json_schema() engine/core/effective_config.py's _format returns, and every class whose name occurs in a field
annotation of a SCHEMA class (a class-body annotated assignment), to the end; a name resolves to every class of that name under the three roots.

The .tsv has one line per def (its last column, any_seed_12ap_trace_T2, is the 12ap-TRACE brief's T2 before R868(b), every file's __main__ block followed and the name main matched across files; it enters no lane), then one line per file whose qualname is <module> (kind module): its module level, REACHED for a seed when the file is in
that seed's set of files.
usage, from the repository root (or a fixture root): reach_12ap_relane.py <out.tsv> <out.txt>      controls: reach_12ap_relane.py --controls <fixture dir>"""
import ast, importlib.util, os, re, sys
from pathlib import Path
CENSUS = "docs/session-reports/session-12/12ap_SORT/census_run7_12ap_sort.py"
SEEDS = {"PATH": ("scripts/run_pipeline.py", ("main", "run_pipeline"), ("_stage_search", "_stage_screen", "_stage_parse", "_stage_export")),
         "RESCREEN": ("engine/agents/ft_screener.py", ("main",), ()),
         "MEASURE": ("engine/analysis/concordance.py", ("main",), ())}
FMT = ("engine/core/effective_config.py", "_format")
ROOTS = ("engine", "scripts", "analysis")
DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)


def load_census(repo):
    spec = importlib.util.spec_from_file_location("census_run7_12ap_sort", Path(repo) / CENSUS)
    m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m); return m


class Def:
    __slots__ = ("file", "qual", "name", "node", "first", "last", "parent", "kind")
    def __init__(s, file, qual, node, parent):
        s.file, s.qual, s.name, s.node, s.parent = file, qual, node.name, node, parent
        s.first, s.last = node.lineno, node.end_lineno
        s.kind = "class" if isinstance(node, ast.ClassDef) else "function"


def run_parts(node):
    """the expressions of a def statement that run where the statement stands: decorators, defaults, annotations, bases, keywords"""
    out = list(node.decorator_list)
    if isinstance(node, ast.ClassDef): out += node.bases + [k.value for k in node.keywords]
    else:
        a = node.args; out += a.defaults + [d for d in a.kw_defaults if d is not None]
        out += [x.annotation for x in a.posonlyargs + a.args + a.kwonlyargs + [a.vararg, a.kwarg] if x is not None and x.annotation is not None]
        if node.returns is not None: out.append(node.returns)
    return out


def names_in(nodes, skip):
    """identifiers (Name reads, Attribute attrs) in the given nodes, def bodies excluded, a call to a name in skip excluded whole; with each line"""
    out = []
    def walk(n):
        if isinstance(n, ast.Call):
            f = n.func; nm = f.id if isinstance(f, ast.Name) else f.attr if isinstance(f, ast.Attribute) else None
            if nm in skip: return
        if isinstance(n, DEFS):
            for x in run_parts(n): walk(x)
            if isinstance(n, ast.ClassDef):
                for b in n.body:
                    if not isinstance(b, (ast.FunctionDef, ast.AsyncFunctionDef)): walk(b)
                    else:
                        for x in run_parts(b): walk(x)
            return
        if isinstance(n, ast.Name) and isinstance(n.ctx, ast.Load): out.append((n.id, n.lineno))
        elif isinstance(n, ast.Attribute): out.append((n.attr, n.lineno))
        for c in ast.iter_child_nodes(n): walk(c)
    for n in nodes: walk(n)
    return out


def body_names(d, skip):
    """the identifiers of a def's own body (nested defs as statements: their run-parts only; a class's methods are its own defs)"""
    n = d.node
    return names_in(n.body, skip) if not isinstance(n, ast.ClassDef) else names_in([b for b in n.body if not isinstance(b, (ast.FunctionDef, ast.AsyncFunctionDef))], skip)


def unfollowed(tree, f, modnames):
    """the places of one file the instrument cannot follow: (line, what, the modules it could load, the def it names or None)"""
    res = []
    for n in ast.walk(tree):
        if isinstance(n, ast.Call):
            nm = ast.unparse(n.func); seg = " ".join(ast.unparse(n).split())[:120]
            if re.search(r"(^|\.)(import_module|__import__|run_path|run_module)$", nm):
                a = n.args[0] if n.args else None
                if isinstance(a, ast.Constant) and isinstance(a.value, str): mods = [m for m in modnames if m == a.value]; how = f"literal {a.value!r}"
                elif isinstance(a, ast.JoinedStr):
                    pre = "".join(v.value for v in a.values[:1] if isinstance(v, ast.Constant)); mods = [m for m in modnames if m.startswith(pre) and pre]; how = f"prefix {pre!r}"
                else: mods = None; how = "name not determined"
                res.append((n.lineno, f"{nm}: {seg}", mods, None, how))
            elif re.search(r"(^|\.)(exec|eval)$", nm) and nm in ("exec", "eval", "builtins.exec", "builtins.eval"):
                res.append((n.lineno, f"{nm}: {seg}", None, None, "code not determined"))
            elif nm == "getattr" and len(n.args) >= 2 and not (isinstance(n.args[1], ast.Constant)):
                res.append((n.lineno, f"getattr: {seg}", [], None, "an object's attribute; no module named"))
        elif isinstance(n, ast.Constant) and isinstance(n.value, str) and re.fullmatch(r"(engine|scripts|analysis)(\.\w+)+(:\w+)?", n.value):
            v = n.value.replace(":", "."); parts = v.split(".")
            mods = [m for m in modnames if m == v]; name = None
            if not mods and ".".join(parts[:-1]) in modnames: mods = [".".join(parts[:-1])]; name = parts[-1]
            res.append((n.lineno, f"string {n.value!r}", mods, name, "a string naming " + ("a module" if not name else "a callable")))
    return res


def analyse(root, census, guard=True):   # guard=True is T2 as R868(b) corrects it; guard=False is the 12ap-TRACE brief's T2
    root = Path(root); F, g, _ = census.graph(root); S = set(F)
    mod_of = {f[:-3].replace("/", ".").removesuffix(".__init__"): f for f in F}
    trees = {f: ast.parse((root / f).read_text(encoding="utf-8")) for f in F}
    defs, by_name, kids = [], {}, {}
    for f in F:
        def walk(node, prefix, parent):
            for c in ast.iter_child_nodes(node):
                if isinstance(c, DEFS):
                    d = Def(f, prefix + c.name, c, parent); defs.append(d); by_name.setdefault((f, c.name), []).append(d)
                    if parent is not None: kids.setdefault(id(parent), []).append(d)
                    walk(c, prefix + c.name + ".", d)
                elif not isinstance(c, (ast.Lambda,)): walk(c, prefix, parent)
        walk(trees[f], "", None)
    places = {f: unfollowed(trees[f], f, mod_of) for f in F}
    def enclosing(f, line):
        best = None
        for d in defs:
            if d.file == f and d.first <= line <= d.last and (best is None or d.first >= best.first): best = d
        return best
    out = {}
    for key, (seed_file, seed_defs, skip) in SEEDS.items():
        if seed_file not in S: raise SystemExit(f"seed file {seed_file} not under the roots")
        files = set(census.closure(g, [seed_file])); reached, why = set(), {}
        idx = {}
        for d in defs: idx.setdefault(d.name, []).append(d)
        def look(nm, f):   # R868(b)(ii): the name main resolves to defs of the naming file alone
            return [d for d in idx.get(nm, ()) if not guard or nm != 'main' or d.file == f]
        def mod_body(f):   # R868(b)(i): a file's `if __name__ == "__main__":` block is not followed unless the file is the seed's
            if not guard or f == seed_file: return trees[f].body
            return [s for s in trees[f].body if not (isinstance(s, ast.If) and " ".join(ast.unparse(s.test).split()) in ('__name__ == "__main__"', "__name__ == '__main__'"))]
        todo = []
        def reach(d, reason):
            if id(d) in reached or d.file not in files: return
            reached.add(id(d)); why[id(d)] = reason; todo.append(d)
        def add_files(new):
            fresh = set(new) - files; files.update(fresh)
            for f in sorted(fresh): todo.append(("module", f))
            return fresh
        for f in sorted(files): todo.append(("module", f))
        for d in defs:
            if d.file == seed_file and d.parent is None and d.name in seed_defs: reach(d, "seed")
        def load(src, ln, mods, name, how):
            add_files(set().union(*[census.closure(g, [mod_of[m]]) for m in mods]))
            for m in mods:
                for t in defs:
                    if t.file == mod_of[m] and (name is None or t.name == name): reach(t, f"{src}:{ln} could load {m} ({how})")
        while todo:
            x = todo.pop()
            if isinstance(x, tuple):   # a file joins: its module-level names, and its module-level places
                f = x[1]
                for nm, ln in names_in(mod_body(f), skip):
                    for d in look(nm, f): reach(d, f"{f} module level:{ln} names {nm}")
                for ln, what, mods, name, how in places[f]:
                    if enclosing(f, ln) is None and mods: load(f"{f} module level", ln, mods, name, how)
                continue
            d = x; src = f"{d.file}::{d.qual}"
            for nm, ln in body_names(d, skip):
                for t in look(nm, d.file): reach(t, f"{src}:{ln} names {nm}")
            for k in kids.get(id(d), ()):
                if d.kind == "class" and k.kind == "function": reach(k, f"method of REACHED class {src}")
                if why[id(d)] == "seed" or why[id(d)].startswith("lies in seed"): reach(k, f"lies in seed {src}")
            for ln, what, mods, name, how in places[d.file]:
                if enclosing(d.file, ln) is d and mods: load(src, ln, mods, name, how)
        active = []
        for f in sorted(files):
            for ln, what, mods, name, how in places[f]:
                e = enclosing(f, ln)
                if e is None or id(e) in reached: active.append((f, ln, what, mods, how))
        out[key] = dict(files=files, reached=reached, why=why, active=active, skipped_calls=[(f, ln) for f in sorted(files) for n in ast.walk(trees[f]) if isinstance(n, ast.Call) and (n.func.id if isinstance(n.func, ast.Name) else n.func.attr if isinstance(n.func, ast.Attribute) else None) in skip for ln in [n.lineno]])
    # T3
    schema, sw = set(), {}
    fmt = [d for d in defs if d.file == FMT[0] and d.qual == FMT[1]]
    if len(fmt) != 1: raise SystemExit(f"{FMT[0]}::{FMT[1]}: {len(fmt)} defs")
    start = sorted({n.func.value.id for n in ast.walk(fmt[0].node) if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute) and n.func.attr == "model_json_schema" and isinstance(n.func.value, ast.Name)})
    classes = {}
    for d in defs:
        if d.kind == "class": classes.setdefault(d.name, []).append(d)
    todo = [(c, f"{FMT[0]}::_format returns {c.name}.model_json_schema()") for nm in start for c in classes.get(nm, [])]
    while todo:
        c, r = todo.pop()
        if id(c) in schema: continue
        schema.add(id(c)); sw[id(c)] = r
        for b in c.node.body:
            if isinstance(b, ast.AnnAssign):
                for n in ast.walk(b.annotation):
                    nm = n.id if isinstance(n, ast.Name) else n.attr if isinstance(n, ast.Attribute) else n.value if isinstance(n, ast.Constant) and isinstance(n.value, str) else None
                    for t in classes.get(nm, []): todo.append((t, f"field annotation of {c.file}::{c.qual}:{b.lineno} names {nm}"))
    bases = sorted({(c.file, c.qual, ast.unparse(b)) for c in defs if id(c) in schema for b in c.node.bases})
    return dict(F=F, trees=trees, defs=defs, out=out, schema=schema, sw=sw, start=start, bases=bases, places=places)


def in_schema(d, A):
    p = d
    while p is not None:
        if id(p) in A["schema"]: return True
        p = p.parent
    return False


def controls(fixture, census):
    fx = Path(fixture)
    files = {
        "scripts/run_pipeline.py": "from engine import a\nfrom engine.k import K\n\ndef run_pipeline():\n    a.go(cb_callback)\n    _stage_parse(cb_unfollowed)\n    K()\n\ndef _stage_parse(x):\n    return x\n\ndef main():\n    run_pipeline()\n\ndef helper_named_nowhere():\n    pass\n\nif __name__ == '__main__':\n    main()\n",
        "engine/__init__.py": "",
        "engine/a.py": "def go(f):\n    return f()\n\ndef cb_callback():\n    pass\n\ndef cb_unfollowed():\n    pass\n\ndef orphan_def():\n    pass\n\ndef only_in_main_block():\n    pass\n\ndef main():\n    pass\n\nif __name__ == '__main__':\n    only_in_main_block()\n",
        "engine/k.py": "class K:\n    def m_never_named(self):\n        pass\n",
        "engine/far.py": "def go():\n    pass\n",
        "engine/core/__init__.py": "",
        "engine/core/effective_config.py": "from engine.core.models import Top\n\ndef _format(stage, spec):\n    return Top.model_json_schema()\n",
        "engine/core/models.py": "class Inner:\n    \"\"\"doc\"\"\"\n    y: int\n\nclass Top:\n    x: list[Inner]\n\nclass Unrelated:\n    z: int\n",
        "engine/agents/__init__.py": "", "engine/agents/ft_screener.py": "def main():\n    pass\n",
        "engine/analysis/__init__.py": "", "engine/analysis/concordance.py": "def main():\n    pass\n",
        "analysis/__init__.py": ""}
    for p, s in files.items():
        (fx / p).parent.mkdir(parents=True, exist_ok=True); (fx / p).write_text(s)
    A = analyse(fx, census); P = A["out"]["PATH"]; AO = analyse(fx, census, guard=False); O = AO["out"]["PATH"]   # O: the 12ap-TRACE T2, the negative control for the two R868(b) controls
    def r(f, q): return any(d.file == f and d.qual == q and id(d) in P["reached"] for d in A["defs"])
    def ro(f, q): return any(d.file == f and d.qual == q and id(d) in O["reached"] for d in AO["defs"])
    def sc(q): return any(d.qual == q and id(d) in A["schema"] for d in A["defs"])
    res = {"a def nothing names is not REACHED (engine/a.py::orphan_def; scripts/run_pipeline.py::helper_named_nowhere)": not r("engine/a.py", "orphan_def") and not r("scripts/run_pipeline.py", "helper_named_nowhere"),
           "a def named only as an argument (a callback) is REACHED (engine/a.py::cb_callback)": r("engine/a.py", "cb_callback"),
           "a def named only inside a call T1 does not follow is not REACHED (engine/a.py::cb_unfollowed; and _stage_parse itself)": not r("engine/a.py", "cb_unfollowed") and not r("scripts/run_pipeline.py", "_stage_parse"),
           "a method of a REACHED class is REACHED (engine/k.py::K.m_never_named)": r("engine/k.py", "K") and r("engine/k.py", "K.m_never_named"),
           "a def in a module the closure does not hold is not REACHED (engine/far.py::go, its name named in the seed)": not r("engine/far.py", "go") and r("engine/a.py", "go"),
           "a class named in a SCHEMA class's field annotation is SCHEMA (Inner, from Top's list[Inner]); a class not so named is not (Unrelated)": sc("Top") and sc("Inner") and not sc("Unrelated"),
           "R868(b)(i): a def named only inside a non-seed file's `if __name__ == \"__main__\":` block is not REACHED (engine/a.py::only_in_main_block)": not r("engine/a.py", "only_in_main_block"),
           "R868(b)(ii): a def named main in file X is not REACHED by a seed that names only its own main (engine/a.py::main not REACHED; scripts/run_pipeline.py::main REACHED)": not r("engine/a.py", "main") and r("scripts/run_pipeline.py", "main")}
    neg = {"under the 12ap-TRACE T2, engine/a.py::only_in_main_block is REACHED (control 7 could fail)": ro("engine/a.py", "only_in_main_block"),
           "under the 12ap-TRACE T2, engine/a.py::main is REACHED (control 8 could fail)": ro("engine/a.py", "main")}
    for k, v in res.items(): print(f"control: {k}: {'HOLDS' if v else 'FAILS'}")
    for k, v in neg.items(): print(f"negative control: {k}: {'yes' if v else 'NO'}")
    return all(res.values()) and all(neg.values())


if __name__ == "__main__":
    repo = os.getcwd(); census = load_census(repo)
    if sys.argv[1] == "--controls":
        sys.exit(0 if controls(sys.argv[2], census) else 1)
    A = analyse(repo, census); out, L = A["out"], []
    V = analyse(repo, census, guard=False)   # the 12ap-TRACE brief's T2, for comparison only: every file's `if __name__ == "__main__":` block followed, and the name main matched across files
    vk = {(d.file, d.qual): any(id(d) in V["out"][k]["reached"] for k in SEEDS) for d in V["defs"]}
    p = lambda *a: L.append(" ".join(str(x) for x in a))
    with open(sys.argv[1], "w") as t:
        t.write("path\tqualname\tkind\tfirst\tlast\tPATH\tRESCREEN\tMEASURE\tSCHEMA\tany_seed_12ap_trace_T2\n")
        for d in A["defs"]:
            t.write("\t".join([d.file, d.qual, d.kind, str(d.first), str(d.last)] + ["yes" if id(d) in out[k]["reached"] else "no" for k in SEEDS] + ["yes" if in_schema(d, A) else "no", "yes" if vk[(d.file, d.qual)] else "no"]) + "\n")
        for f in A["F"]:   # one line per file for its module level (T2: every module-level statement of a file of the closure is REACHED)
            t.write("\t".join([f, "<module>", "module", "1", str(A["trees"][f].body[-1].end_lineno if A["trees"][f].body else 0)] + ["yes" if f in out[k]["files"] else "no" for k in SEEDS] + ["no", "yes" if any(f in V["out"][k]["files"] for k in SEEDS) else "no"]) + "\n")
    p("# reach_12ap_relane.txt — 2a, syntax trees only, T2 as R868(b) corrects it; the program's docstring states T1 to T3 as it implements them")
    p(f"files under the three roots: {len(A['F'])}; defs: {len(A['defs'])} ({sum(d.kind == 'class' for d in A['defs'])} classes, {sum(d.kind == 'function' for d in A['defs'])} functions and methods)")
    tot = lambda ds: sum(d.last - d.first + 1 for d in ds)
    for k in SEEDS:
        o = out[k]; ds = [d for d in A["defs"] if id(d) in o["reached"]]; inf = [d for d in A["defs"] if d.file in o["files"]]
        p(f"{k}: seed {SEEDS[k][0]} ({', '.join(SEEDS[k][1])}); files {len(o['files'])}; defs in those files {len(inf)}, REACHED {len(ds)} ({100 * len(ds) / max(1, len(inf)):.0f}%); def lines REACHED {tot(ds)} of {tot(inf)}")
    U = [d for d in A["defs"] if any(id(d) in out[k]["reached"] for k in SEEDS)]
    p(f"any seed: defs REACHED {len(U)} of {len(A['defs'])}; def lines {tot(U)} of {tot(A['defs'])}")
    sd = [d for d in A["defs"] if in_schema(d, A)]
    p(f"SCHEMA: from _format's returns {A['start']}: {sum(1 for d in sd if d.kind == 'class' and id(d) in A['schema'])} classes, {len(sd)} defs counting their methods, {tot([d for d in sd if id(d) in A['schema']])} lines")
    for d in A["defs"]:
        if id(d) in A["schema"]: p(f"  SCHEMA {d.file}::{d.qual} ({d.first}-{d.last}) <- {A['sw'][id(d)]}")
    p("  their bases (T3 follows field annotations only; listed so a base that carries fields is seen): " + "; ".join(f"{f}::{q}({b})" for f, q, b in A["bases"]))
    W = [d for d in V["defs"] if any(id(d) in V["out"][k]["reached"] for k in SEEDS)]
    p(f"the 12ap-TRACE brief's T2, for comparison only (every file's `if __name__ == \"__main__\":` block followed, the name main matched across files): defs REACHED from any seed {len(W)} of {len(V['defs'])}; def lines {tot(W)}; "
      + "; ".join(f"{k} {sum(1 for d in V['defs'] if id(d) in V['out'][k]['reached'])}" for k in SEEDS))
    mains = [d for d in A["defs"] if d.name == "main" and any(id(d) in out[k]["reached"] for k in SEEDS)]
    p(f"defs named main REACHED from some seed by T2 as corrected: {len(mains)}: " + ", ".join(sorted(d.file for d in mains)))
    p("\n-- E1: _stage_search, _stage_screen and _stage_parse in PATH's reach, and what reached each")
    for nm in ("_stage_search", "_stage_screen", "_stage_parse", "_stage_export", "_stage_extract", "_stage_audit"):
        for d in A["defs"]:
            if d.file == SEEDS["PATH"][0] and d.qual == nm: p(f"  {nm}: {'REACHED by ' + out['PATH']['why'][id(d)] if id(d) in out['PATH']['reached'] else 'not REACHED'}")
    p("  calls not followed (T1), each skipped whole: " + ", ".join(f"{f}:{l}" for f, l in out["PATH"]["skipped_calls"]))
    p("\n-- unfollowed places (T2): every one under the three roots; ACTIVE where it lies in REACHED code or at the module level of a file of that seed's set")
    for f in sorted(A["places"]):
        for ln, what, mods, name, how in A["places"][f]:
            act = [k for k in SEEDS if any(x[0] == f and x[1] == ln for x in out[k]["active"])]
            p(f"  {f}:{ln} {what} | {how} | could load: {('none' if mods == [] else 'not determined' if mods is None else ', '.join(mods))} | ACTIVE in: {' '.join(act) or 'none'}")
    p("\n-- per seed, why each REACHED def of a file outside the seed's import closure was reached (modules added by an unfollowed place)")
    for k in SEEDS:
        base = A["out"][k]["files"]; extra = sorted({d.file for d in A["defs"] if id(d) in out[k]["reached"] and out[k]["why"][id(d)].find("could load") >= 0})
        p(f"  {k}: {', '.join(extra) or 'none'}")
    open(sys.argv[2], "w").write("\n".join(L) + "\n"); print("\n".join(L[:12]))

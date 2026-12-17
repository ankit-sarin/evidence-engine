"""12ap-SORT 2a, 2c, 2g (census_rows_12ap_sort.py): the rows of the pre-tag list, from the recount chain; their text and the code they name; the join.
Text and syntax trees only: no file under engine/, scripts/ or analysis/ is imported or executed. The one script executed is the recount chain
(docs/session-reports/session-12/12ao_close/recount_12ao_close.py), in a scratch clone made for it.

usage, from the repository root (mode "ids": from the root of the recount clone):
  census_rows_12ap_sort.py ids <out ids.tsv> <plan at d7bafc4> ... <plan at 12f9437> docs/plan/ENGINE_REFACTOR_PLAN.md   (the chain's fifteen arguments)
  census_rows_12ap_sort.py census <ids.tsv> <out census.tsv> [<out texts.json>]      (prints census_rows_12ap_sort.txt's 2c part)
  census_rows_12ap_sort.py p1 <census.tsv> <out rows_p1_12ap_sort.tsv> <texts.json>
  census_rows_12ap_sort.py join <work dir> <out dir>      (reads the readers' lines, census.tsv and the import census; writes rows_first, rows_second and rows_12ap_sort.tsv; refuses as 2g orders)
  census_rows_12ap_sort.py report <rows_12ap_sort.tsv> <rows_p1_12ap_sort.tsv>     (every figure of the read-out's blocking answers, from the two committed tables alone)
  In the join a lane is computed twice, under the narrow and the wide reading of Run 7's path and measurement (T2).
Declared limits: a row's code is what its own cells name in backticks or as a word ending .py; a name written otherwise is not seen. CLOSED is the mark
"**CLOSED**" (or the record's older "CLOSED" forms listed under CLOSE below) in the row's own line."""
import ast, contextlib, hashlib, io, json, re, subprocess, sys
from collections import Counter, defaultdict
from pathlib import Path
PLAN = "docs/plan/ENGINE_REFACTOR_PLAN.md"; D = "docs/session-reports/session-12"
def ids_mode(out, args):
    s = f"{D}/12ao_close/recount_12ao_close.py"; G = {"__name__": "chain", "__file__": str(Path(s).resolve())}; argv = sys.argv; sys.argv = [s, *args]; buf = io.StringIO(); rc = None
    with contextlib.redirect_stdout(buf):
        try: exec(compile(open(s, encoding="utf-8").read(), s, "exec"), G)
        except SystemExit as e: rc = e.code
    sys.argv = argv; own, pk = G["own"], G["pk"]; j = json.loads(buf.getvalue())
    assert rc == 0 and set(own) == set(pk), (rc, len(own), len(pk))
    committed = subprocess.run(["git", "show", f"HEAD:{D}/12ao_close/recount_12ao_close.json"], capture_output=True, text=True, check=True).stdout
    tab = defaultdict(Counter)
    for i, c in own.items(): tab[pk[i]][c] += 1
    got = {p: {"class_1": t["1"], "class_2": t["2"], "class_3": t["3"], "rows": sum(t.values())} for p, t in sorted(tab.items())}
    print(f"chain exit {rc}; ids {len(own)}; JSON printed byte-equal to the committed one: {buf.getvalue() == committed}; counts by package and class equal to that JSON's: {got == j['by_package_and_class']['whole_list']}")
    for p, t in got.items(): print(f"  {p}: {t['rows']} ({t['class_1']} / {t['class_2']} / {t['class_3']})")
    assert buf.getvalue() == committed and got == j["by_package_and_class"]["whole_list"] and len(own) == 292
    open(out, "w", encoding="utf-8").write("id\tclass\tpackage\n" + "".join(f"{i}\t{own[i]}\t{pk[i]}\n" for i in own))
MARK = re.compile(r"\*\*CLOSED(?: 20\d\d-\d\d-\d\d)?\*\*")            # the record's closing mark (R3), bare or with its date
REOPEN = re.compile(r"this row is reopened for")
OTHER = re.compile(r"\*\*CODE CLOSED[^*]*\*\*|:\* CLOSED at `[0-9a-f]+`|\*\*closed\*\* by|\*\*items? \([a-z]\)[^*]* closed\*\*")
cell0 = lambda l: l.strip().strip("|").split(" | ")[0].strip()
def rows_of_plan():
    """id -> [(line number, text)] of Step 2's table lines whose first cell is that id"""
    L = open(PLAN, encoding="utf-8").read().split("\n"); a = next(i for i, l in enumerate(L) if l.startswith("## Step 2 ")); z = L.index("## Step 3 — Solutions"); r = defaultdict(list)
    for i in range(a, z):
        if L[i].startswith("| "): r[cell0(L[i]).strip("*` ")].append((i + 1, L[i]))
    return r
def closed(t):
    """(state, what says so): the last mark decides; a later note that reopens the row undoes it"""
    m = list(MARK.finditer(t)); o = [x.group(0) for x in OTHER.finditer(t)]
    if m:
        k = m[-1]
        if REOPEN.search(t, k.end()): return "OPEN", "its mark of an earlier closing is undone by a later note that reopens it", o
        s = t[k.start():k.end() + 260]; c = re.search(r"`([0-9a-f]{7,40})`", s); r = re.search(r"R\d{3}(?:\([a-z]\))?", s); n = re.findall(r"\*Note (20[^*]*?):\*", t[:k.start()])
        return "CLOSED", f"{k.group(0)} {('on ' + c.group(1)) if c else ''}; note {n[-1] if n else '(status cell)'}{'; ' + r.group(0) if r else ''}", o
    return "OPEN", "", o
CODE = ("engine/", "scripts/", "analysis/", "tests/")
def index():
    F = subprocess.run(["git", "ls-files"], capture_output=True, text=True, check=True).stdout.split("\n")[:-1]; defs = defaultdict(set); per = {}
    for f in F:
        if f.endswith(".py") and f.startswith(CODE):
            top, mem = set(), set()
            for n in ast.parse(open(f, encoding="utf-8").read()).body:
                names = [n.name] if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)) else [x.id for x in ast.walk(n) if isinstance(x, ast.Name) and isinstance(x.ctx, ast.Store)] if isinstance(n, (ast.Assign, ast.AnnAssign)) else []
                top |= set(names)
                if isinstance(n, ast.ClassDef):
                    for k in n.body:
                        for x in ([k.name] if isinstance(k, (ast.FunctionDef, ast.AsyncFunctionDef)) else [y.id for y in ast.walk(k) if isinstance(y, ast.Name) and isinstance(y.ctx, ast.Store)] if isinstance(k, (ast.Assign, ast.AnnAssign)) else []): mem |= {f"{n.name}.{x}", x}
            per[f] = top | mem
            for x in per[f]: defs[x].add(f)
    return F, defs, per
def resolve(tok, F, defs, per):
    """(FOUND | NOT FOUND | NOT CODE, files, kind)"""
    t = tok.strip().strip("“”\"',;").rstrip("."); t = re.sub(r"^[0-9a-f]{7,40}:(?=\w+/)", "", t)
    if re.fullmatch(r"[0-9a-f…]{6,64}", t) and re.search(r"\d", t): return "NOT CODE", [], "hash"
    m = re.match(r"^([\w./+-]+\.(?:py|sh|yaml|yml|json|md|txt|toml|csv|html))(?:(?:::?|:)(.*))?$", t)
    if m:
        p, rest = m.group(1).lstrip("./"), (m.group(2) or "").strip("` ()"); hit = [f for f in F if f == p or f.endswith("/" + p)]
        code = [f for f in hit if f.startswith(CODE)]; hit = code or hit
        if not hit: return "NOT FOUND", [p], "file"
        nm = re.sub(r"\(.*$", "", rest).split("::")[-1]
        if re.fullmatch(r"[A-Za-z_][\w.]*", nm or "") and hit[0].endswith(".py") and hit[0] in per:
            ok = [f for f in hit if nm in per[f] or nm.split(".")[-1] in per[f]]
            return ("FOUND", ok, "definition") if ok else ("NOT FOUND", hit, f"definition {nm} in a file that is found")
        return "FOUND", hit, "file"
    call = t.endswith("()") or bool(re.match(r"^[\w.]+\(.*\)$", t)); n = re.sub(r"\(.*$", "", t)
    if not re.fullmatch(r"[A-Za-z_]\w*(?:(?:\.|::)\w+)*", n): return "NOT CODE", [], ""
    q = re.split(r"\.|::", n)
    if len(q) == 1:
        f = sorted(defs.get(n, ()))
        return ("FOUND", f, "name") if f and (len(n) > 3) else ("NOT FOUND", [], "call") if call and len(n) > 3 else ("NOT CODE", [], "")
    for k in range(len(q), 0, -1):                      # engine.x.y[.name] / module.name / Class.name
        p = "/".join(q[:k]); hit = [f for f in F if f in (p + ".py", p + "/__init__.py") or f.endswith("/" + p + ".py")]; hit = [f for f in hit if f.startswith(CODE)]
        if hit:
            r = q[k:]
            if not r: return "FOUND", hit, "module"
            ok = [f for f in hit if ".".join(r) in per.get(f, ()) or r[-1] in per.get(f, ())]
            return ("FOUND", ok, "definition") if ok else ("NOT FOUND", hit, f"definition {'.'.join(r)} in a file that is found")
    f = sorted(defs.get(".".join(q[-2:]), ()))
    return ("FOUND", f, "member") if f else ("NOT FOUND", [], "dotted") if call else ("NOT CODE", [], "dotted name of no file or class here")
def census_mode(ids, out, texts=None):
    R = rows_of_plan(); F, defs, per = index(); I = [l.split("\t") for l in open(ids, encoding="utf-8").read().split("\n")[1:] if l]; rec = []; T = {}
    print("# 2c: rows located in the plan's Step 2, their closing mark, the code they name")
    for i, c, p in I:
        w = R.get(i, []); note = ""
        if not w and re.fullmatch(r"\w+\([a-z]\)", i): w = R.get(i.split("(")[0], []); note = f"no row of its own: the chain counts part {i[-3:]} of row {i.split('(')[0]}"
        if len(w) != 1 or note: print(f"E1: {i}: {len(w)} line(s) {[n for n, _ in w]} {note}")
        n, t = w[0]; st, why, oth = closed(t); toks = re.findall(r"`([^`]+)`", t) + [x for x in re.findall(r"(?<![`\w/.-])[\w./-]+\.py\b", re.sub(r"`[^`]*`", " ", t))]; seen = {}
        for k in toks:
            if k not in seen: seen[k] = resolve(k, F, defs, per)
        # beside the brief's rule, and kept apart: words outside backticks that hold a dot or a slash and resolve to a file or definition under the three roots
        plain = sorted({f for w_ in set(re.findall(r"[A-Za-z_][\w/]*(?:\.|/|::)[\w./:]*\w", re.sub(r"`[^`]*`", " ", t))) for s, fs, kd in [resolve(w_, F, defs, per)] if s == "FOUND" and kd != "name" for f in fs if f.startswith(CODE[:3]) and f.endswith(".py")})
        roots = sorted({f for s, fs, _ in seen.values() if s == "FOUND" for f in fs if f.startswith(CODE[:3]) and f.endswith(".py")}); tests = sorted({f for s, fs, _ in seen.values() if s == "FOUND" for f in fs if f.startswith("tests/")})
        # a code file the row names that is not at HEAD: a .py path that resolves to nothing, documentation paths apart
        gone = sorted({fs[0] for k, (s, fs, kd) in seen.items() if s == "NOT FOUND" and kd == "file" and fs[0].endswith((".py", ".sh"))})
        rec.append(dict(id=i, cls=c, pkg=p, line=n, state=st, closed_by=why, other_closing_words="; ".join(oth), code_files=roots, plain_files=[f for f in plain if f not in roots], test_files=tests, not_found=gone, defs_not_found=sorted(k for k, (s, fs, kd) in seen.items() if s == "NOT FOUND" and kd != "file"), cells=len(t.strip().strip("|").split(" | ")), tokens=dict(Counter(s for s, _, _ in seen.values()))))
        T[i] = t
    cols = ["id", "class", "package", "plan_line", "state", "closed_by", "other_closing_words", "code_files", "code_files_plain_words", "test_files", "files_not_found", "names_not_found", "tokens_found", "tokens_not_found", "tokens_not_code"]
    with open(out, "w", encoding="utf-8") as f:
        f.write("\t".join(cols) + "\n")
        for r in rec: f.write("\t".join(str(x).replace("\t", " ") or "-" for x in (r["id"], r["cls"], r["pkg"], r["line"], r["state"], r["closed_by"], r["other_closing_words"], " ".join(r["code_files"]), " ".join(r["plain_files"]), " ".join(r["test_files"]), " ".join(r["not_found"]), " | ".join(r["defs_not_found"]), r["tokens"].get("FOUND", 0), r["tokens"].get("NOT FOUND", 0), r["tokens"].get("NOT CODE", 0))) + "\n")
    if texts: json.dump(T, open(texts, "w", encoding="utf-8"), ensure_ascii=False, indent=0)
    print(f"rows {len(rec)}; CLOSED {sum(r['state'] == 'CLOSED' for r in rec)}; OPEN {sum(r['state'] == 'OPEN' for r in rec)}")
    strict = [r["id"] for r in rec if "**CLOSED**" in T[r["id"]]]; print(f"rows whose text holds the bare mark '**CLOSED**': {len(strict)}; CLOSED by a dated mark only: {[r['id'] for r in rec if r['state'] == 'CLOSED' and r['id'] not in strict]}")
    print(f"rows with a mark undone by a later reopening note (OPEN): {[r['id'] for r in rec if 'undone' in r['closed_by']]}")
    print(f"OPEN rows with closing words that are not the mark: {[(r['id'], r['pkg'], r['other_closing_words']) for r in rec if r['state'] == 'OPEN' and r['other_closing_words']]}")
    print("package: class 1 / 2 / 3, CLOSED then OPEN")
    for p in sorted({r["pkg"] for r in rec}):
        g = lambda s: [sum(r["pkg"] == p and r["state"] == s and r["cls"] == k for r in rec) for k in "123"]; print(f"  {p}: CLOSED {sum(g('CLOSED'))} ({' / '.join(map(str, g('CLOSED')))}); OPEN {sum(g('OPEN'))} ({' / '.join(map(str, g('OPEN')))})")
    op = [r for r in rec if r["state"] == "OPEN"]; nc = [r["id"] for r in op if not r["code_files"] and not r["test_files"] and not r["not_found"]]
    sa = [r["id"] for r in op if r["not_found"] and not r["code_files"] and not r["test_files"]]
    print(f"OPEN rows that name no code file (none found under engine/, scripts/, analysis/ or tests/, none missing): {len(nc)}: {nc}")
    print(f"  of those, rows that name code in plain words, outside backticks (this program's added pass, not the brief's rule): {sum(1 for r in op if r['id'] in nc and r['plain_files'])}; naming none either way: {[r['id'] for r in op if r['id'] in nc and not r['plain_files']]}")
    print(f"OPEN rows of which no named code file is found at HEAD: {len(sa)}: {[(r['id'], r['pkg'], r['not_found']) for r in op if r['id'] in sa]}")
    print(f"OPEN rows that name a found file and also one not found: {[(r['id'], r['pkg'], r['not_found']) for r in op if r['not_found'] and r['id'] not in sa]}")
    print(f"OPEN rows naming a definition not found in a file that is: {[(r['id'], r['defs_not_found']) for r in op if r['defs_not_found'] and r['pkg'] != 'P1']}")
    return rec
# 2h(ii). Words of a P1 row that say something is still owed, each a verbatim piece of that row (checked by p1_mode); a row not listed says nothing is owed
OWED = {"B-F17": "(e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as \"not packaged by design\"",
 "INT-w12-1": "The row stays open for the Anthropic arm only (F15).",
 "INT-m12-2": "at the first live-tier run (EVIDENCE_ENGINE_LIVE_TIERS=1), any test marked network or integration but not ollama that is refused by the Ollama fence is reported and re-marked",
 "INT-i12-5": "attempt 1's path is decided on that evidence",
 "A-7": "extends this row — Class 3, P7", "INT-i12-69": "its recorded form is set by P6's Phase A with 023"}
LATER_UNIT = {"INT-l12-1": "U04", "INT-l12-12": "U14", "INT-l12-14": "U12", "INT-l12-18": "U06", "INT-l12-20": "U07", "INT-l12-25": "U12", "INT-m12-1": "U12", "INT-m12-2": "U12", "INT-m12-4": "U12", "INT-p12-2": "U13", "INT-w12-1": "U39", "INT-ak12-1": "U31", "INT-l12-2": "U31", "INT-s12-1": "U38", "INT-r12-1": "U37", "INT-ai12-1": "U41", "INT-v12-1": "U39"}  # rows opened after the package plan: each unit is in the row's own package cell, text or note (checked)
P1A = f"{D}/12l_P1A/12l_P1A.md"
def units():
    """unit -> (rows, [(acceptance test, line)]) from the package plan's section 3"""
    L = open(P1A, encoding="utf-8").read().split("\n"); a = next(i for i, l in enumerate(L) if l.startswith("## 3. Unit plan")); z = next(i for i, l in enumerate(L) if l.startswith("## 4. ")); u = None; U = {}
    for i in range(a, z):
        m = re.match(r"### (U\d\d) — (.*)", L[i])
        if m: u = m.group(1); U[u] = [[], [], m.group(2)]
        elif u and L[i].startswith("- **Rows:**"): U[u][0] = [x for x in re.split(r",\s*", L[i].split("**", 2)[2].strip()) if x != "none"]
        elif u and "**Acceptance test**" in L[i]: U[u][1] += [(x, i + 1) for x in re.findall(r"`(test_\w+)`", L[i])[:1]]
    return U
def p1_mode(census, out, texts):
    T = json.load(open(texts, encoding="utf-8")); C = [l.split("\t") for l in open(census, encoding="utf-8").read().split("\n")[1:] if l]; U = units(); plan = open(PLAN, encoding="utf-8").read(); PL = plan.split("\n"); byrow = defaultdict(list)
    for u, (rows, _, _) in U.items():
        for r in rows: byrow[r].append(u)
    collected = open(f"{D}/12ao_close/collected_ids_12ao_close.txt", encoding="utf-8").read().split("\n"); names = {re.sub(r"\[.*$", "", x.split("::")[-1]) for x in collected if x}
    land = defaultdict(list)                                     # unit -> commits, from "Uxx landed ... at `hash`( and `hash`)" anywhere in the plan, and from commit subjects "(P1 Uxx"
    for m in re.finditer(r"\b(U\d\d)(?: \([^)]{0,60}\))?(?:'s commit \d)? landed (?:with \w+ )?at `([0-9a-f]{7,40})`(?: and `([0-9a-f]{7,40})`)?", plan):
        for h in m.groups()[1:]:
            if h and h[:7] not in land[m.group(1)]: land[m.group(1)].append(h[:7])
    subj = [l.split("|", 2) for l in subprocess.run(["git", "log", "--reverse", "--format=%h|%cI|%s", "a579915..HEAD"], capture_output=True, text=True, check=True).stdout.split("\n") if l]
    src = {u: "a 'landed at' sentence" for u in land}
    for k in range(1, 42):                                       # a unit with no such sentence: its non-docs commits, by subject
        u = f"U{k:02d}"
        if u not in land:
            h = [s[0][:7] for s in subj if re.match(r"(fix|feat|refactor|test|chore|perf)\b", s[2]) and re.search(rf"(?<![A-Za-z0-9]){u}(?![0-9])", s[2])]
            if h: land[u] = h; src[u] = "commit subjects"
    for r in C:                                                  # still none: the commit in the closing note of a CLOSED row of that unit
        m = re.search(r"`?([0-9a-f]{7})[0-9a-f]*;", r[5]) if r[2] == "P1" and r[4] == "CLOSED" else None
        for u in byrow.get(r[0], []):
            if m and u not in land: land[u] = [m.group(1)]; src[u] = f"{r[0]}'s closing note"
    rec = []
    for r in C:
        if r[2] != "P1": continue
        i, c, n, st, why = r[0], r[1], r[3], r[4], r[5]; t = T[i]; us = byrow.get(i) or []
        if not us:
            if i in LATER_UNIT: us = [LATER_UNIT[i]]; assert us[0] in t or us[0] in plan, i
            else: us = sorted(set(re.findall(r"CLOSED\*\* on (U\d\d)", t))) or sorted(set(re.findall(r"\b(U(?:3[7-9]|4[01]))\b", t)))[:1]
        own = sorted({x for x in re.findall(r"\btest_[a-z0-9_]{12,}\b", t) if f"/{x}.py" not in t and not re.search(x + r"\.py", t)})
        plan_tests = [(x, f"{P1A}:{ln}") for u in us for x, ln in U.get(u, ([], [], ""))[1]]
        tests = plan_tests or [(x, f"plan:{n}") for x in own]; got = [x for x, _ in tests if x in names]
        o = OWED.get(i, "")
        if o: assert " ".join(o.split()) in " ".join(t.split()), f"{i}: the owed words are not in the row"
        rec.append([i, c, n, " ".join(us) or "-", st, why or "-", r[6], o or ("-" if st == "CLOSED" else "nothing: no words of the row say what is still owed"), (m.group(1) and f"its own note: {m.group(1)}" if (m := re.search(r"CLOSED at `([0-9a-f]{7})`", r[6])) else " ".join(f"{u}:{'+'.join(land.get(u, [])) or '?'}" for u in us)) or "-", " ; ".join(f"{x} ({w})" for x, w in tests) or "none named", f"{len(got)} of {len(tests)}", " ".join(x for x, _ in tests if x not in names) or "-"])
    open(out, "w", encoding="utf-8").write("id\tclass\tplan_line\tunit\tstate\tclosed_by\tother_closing_words\tstill_owed_by_its_own_words\tunit_landed_at\tacceptance_tests_named\tcollected_by_the_gate_of_record\tnamed_but_not_collected\n" + "".join("\t".join(x) + "\n" for x in rec))
    op = [x for x in rec if x[4] == "OPEN"]; allc = [x for x in op if x[10].split(" of ")[0] == x[10].split(" of ")[1] != "0"]; some = [x for x in op if 0 < int(x[10].split()[0]) < int(x[10].split()[2])]
    print("# 2h(ii), (iii): P1"); print(f"P1 rows {len(rec)}: CLOSED by their mark {len(rec) - len(op)}; OPEN {len(op)}")
    print(f"OPEN rows for which the record names an acceptance test and the gate of record collected every one named: {len(allc)}: {[x[0] for x in allc]}")
    print(f"OPEN rows with some of the tests named collected: {len(some)}: {[(x[0], x[10], x[11]) for x in some]}")
    print(f"OPEN rows with none named, or none of those named collected: {[(x[0], x[9][:60], x[11]) for x in op if int(x[10].split()[0]) == 0]}")
    print(f"OPEN rows whose own words say something is owed: {[x[0] for x in op if x[0] in OWED]}"); print(f"OPEN rows with closing words that are not the mark: {[(x[0], x[6]) for x in op if x[6] != '-']}")
    nounit = [u for x in rec for u in x[3].split() if u != "-" and u not in land]; print(f"units whose commits are read from subjects, the plan holding no 'landed at' sentence: { {u: land[u] for u in sorted(land) if src.get(u) == 'commit subjects'} }; from a closing note: { {u: land[u] for u in sorted(land) if 'closing note' in src.get(u, '')} }; with none: {sorted(set(nounit))}")
    print("\n# section 6: for each P1 unit, the first and the last commit of a579915..HEAD whose subject names it (UTC)")
    allu = [f"U{k:02d}" for k in range(1, 42)]
    for u in allu:
        h = [s for s in subj if re.search(rf"(?<![A-Za-z0-9]){u}(?![0-9])", s[2])]
        h2 = h or []
        print(f"  {u}: " + (f"{len(h2)} commits; first {h2[0][0]} {h2[0][1][:19]}Z; last {h2[-1][0]} {h2[-1][1][:19]}Z" if h2 else "no subject names it"))
PARTS = ("s1", "s2", "s3", "s4")
def load_read(w, who):
    """the six batches' answers, id -> record, each id once"""
    out = {}
    for b in "ABCDEF":
        for l in open(f"{w}/{who}_{b}/output.jsonl", encoding="utf-8"):
            if l.strip():
                r = json.loads(l); assert r["id"] not in out, r["id"]; r["batch"] = b; out[r["id"]] = r
    return out
def clean(x): return " ".join(str(x).replace("\t", " ").split())
def write_read(recs, order, out, who):
    keys = [("s1", 0), ("s2", 1), ("s3", 1), ("s4", 0), ("pin", 0)] + ([("fix", 0), ("run7_executes", 1), ("run7_reads", 1), ("test_possible", 0)] if who == "first" else [])
    h = ["id", "reader"]
    for k, w in keys: h += ([f"{k}_touches"] if k == "fix" else [f"{k}_narrow", f"{k}_wide"] if w else [k]) + ([f"{k}_reason"] if k == "pin" else [f"{k}_what"] if k == "test_possible" else []) + [f"{k}_tag", f"{k}_source", f"{k}_line"]
    h += ["unit_key"] if who == "first" else []; R = ["\t".join(h)]
    for i in order:
        r = recs[i]; c = [i, f"{who}-{r['batch']}"]
        for k, w in keys:
            a = r.get(k)
            if a is None: c += (["(by census)"] * (2 if w else 1)) + ["-"] * 3; continue
            c += ([" ".join(a["touches"])] if k == "fix" else [a["a"], a["w"]] if w else [a["a"]]) + ([clean(a["why"])] if k == "pin" else [clean(a["what"])] if k == "test_possible" else []) + [a["tag"], a["src"], clean(a["q"])]
        R.append("\t".join(c + ([r["unit_key"]] if who == "first" else [])))
    open(out, "w", encoding="utf-8").write("\n".join(R) + "\n")
def join_mode(w, outdir):
    C = [l.split("\t") for l in open(f"{w}/census.tsv", encoding="utf-8").read().split("\n") if l]; H, C = C[0], [dict(zip(C[0], r)) for r in C[1:]]; ids = [l.split("\t") for l in open(f"{w}/ids.tsv", encoding="utf-8").read().split("\n")[1:] if l]
    run7 = {l.split("\t")[0]: l.split("\t")[1:] for l in open(f"{w}/run7.tsv", encoding="utf-8").read().split("\n")[1:] if l}; A, B = load_read(w, "first"), load_read(w, "second")
    cf = lambda r: [f for k in ("code_files", "code_files_plain_words", "test_files") for f in r[k].split() if f != "-"]
    aside = {r["id"] for r in C if r["state"] == "OPEN" and r["package"] != "P1" and r["files_not_found"] != "-" and not cf(r)}
    need = [r["id"] for r in C if r["state"] == "OPEN" and r["package"] != "P1" and r["id"] not in aside]
    if set(A) != set(need) or set(B) != set(need): sys.exit(f"REFUSED: first lacks {sorted(set(need) - set(A))} or has {sorted(set(A) - set(need))}; second lacks {sorted(set(need) - set(B))} or has {sorted(set(B) - set(need))}")
    write_read(A, need, f"{outdir}/rows_first_12ap_sort.tsv", "first"); write_read(B, need, f"{outdir}/rows_second_12ap_sort.tsv", "second")
    def q3(r):
        f = cf(r)
        if not f: return {"run7_executes": "NO CODE", "run7_reads": "NO CODE"}
        if any(re.match(r"engine/migrations/\d{3}_", x) for x in f): return {}          # 2d: the runner's import_module names the migrations
        x = [run7.get(g, ["OUT"] * 4) for g in f]; d = {}
        if all(v[1] == "OUT" for v in x): d["run7_executes"] = "NO-BY-CENSUS"
        if all(v[3] == "OUT" for v in x): d["run7_reads"] = "NO-BY-CENSUS"
        return d
    cols = H + ["lane_narrow", "lane_wide", "differ", "slow_because_narrow", "slow_because_wide"] + [f"{p}_{n}" for p in ("s1", "s2_narrow", "s2_wide", "s3_narrow", "s3_wide", "s4", "pin") for n in ("first", "second")] + ["fix_touches", "run7_executes_narrow", "run7_executes_wide", "run7_reads_narrow", "run7_reads_wide", "test_possible", "test_or_why_not", "unit_key"]
    rows = []
    for r in C:
        i = r["id"]
        if i not in A: rows.append([r[h] for h in H] + (["SET ASIDE"] * 2 if i in aside else ["not read"] * 2) + ["-"] * (len(cols) - len(H) - 2)); continue
        a, b = A[i], B[i]; g = lambda x, p, wide: x[p]["w"] if wide and p in ("s2", "s3") else x[p]["a"]; why = {}
        for wide in (0, 1): why[wide] = [p for p in PARTS if g(a, p, wide) != "no" or g(b, p, wide) != "no"]
        dif = [p + ("" if p in ("s1", "s4", "pin") else "_wide" if wide else "_narrow") for p in PARTS + ("pin",) for wide in ((0, 1) if p in ("s2", "s3") else (0,)) if g(a, p, wide) != g(b, p, wide)]
        z = q3(r); e = [z[k] if k in z else (a[k]["w"] if wd else a[k]["a"]) for k in ("run7_executes", "run7_reads") for wd in (0, 1)]
        rows.append([r[h] for h in H] + ["SLOW" if why[0] else "FAST", "SLOW" if why[1] else "FAST", "DIFFER: " + " ".join(dif) if dif else "agree", " ".join(why[0]) or "-", " ".join(why[1]) or "-"]
                    + [x for p, wd in (("s1", 0), ("s2", 0), ("s2", 1), ("s3", 0), ("s3", 1), ("s4", 0), ("pin", 0)) for x in (g(a, p, wd), g(b, p, wd))] + [" ".join(a["fix"]["touches"])] + e + [a["test_possible"]["a"], clean(a["test_possible"]["what"]), a["unit_key"]])
    # 2g's refusals
    if [x[0] for x in rows] != [x[0] for x in ids] or len({x[0] for x in rows}) != len(rows): sys.exit("REFUSED: an id is missing, repeated or out of order")
    bad = [(x[0], cols[k]) for x in rows for k, v in enumerate(x) if v == "" or len(x) != len(cols)]
    if bad: sys.exit(f"REFUSED: empty cells {bad[:10]}")
    if Counter((x[2], x[1]) for x in rows) != Counter((p, c) for _, c, p in ids): sys.exit("REFUSED: counts by package and class differ from 2a's")
    open(f"{outdir}/rows_12ap_sort.tsv", "w", encoding="utf-8").write("\t".join(cols) + "\n" + "".join("\t".join(x) + "\n" for x in rows)); report(f"{outdir}/rows_12ap_sort.tsv")
def report(path):
    L = [l.split("\t") for l in open(path, encoding="utf-8").read().split("\n") if l]; R = [dict(zip(L[0], x)) for x in L[1:]]; Q = [r for r in R if r["lane_wide"] in ("SLOW", "FAST")]; P = sorted({r["package"] for r in Q}); tri = lambda X: f"{len(X)} ({' / '.join(str(sum(r['class'] == k for r in X)) for k in '123')})"
    print(f"# 2g, 2i: computed from {Path(path).name}"); print(f"rows {len(R)}; read twice {len(Q)}; not read {sum(r['lane_wide'] == 'not read' for r in R)} (P1's {sum(r['package'] == 'P1' for r in R)} and {sum(r['package'] != 'P1' and r['state'] == 'CLOSED' for r in R)} CLOSED outside P1); set aside {[r['id'] for r in R if r['lane_wide'] == 'SET ASIDE']}")
    for n in ("narrow", "wide"):
        print(f"\nlane, {n} reading: package: SLOW (class 1 / 2 / 3); FAST (class 1 / 2 / 3)")
        for p in P + ["all"]:
            X = [r for r in Q if p in (r["package"], "all")]; print(f"  {p}: SLOW {tri([r for r in X if r['lane_' + n] == 'SLOW'])}; FAST {tri([r for r in X if r['lane_' + n] == 'FAST'])}")
        sl = [r for r in Q if r["lane_" + n] == "SLOW"]; print(f"  SLOW by the part that made it slow (a row may have several): {dict(sorted(Counter(p for r in sl for p in r['slow_because_' + n].split()).items()))}; by the exact set: {dict(Counter(r['slow_because_' + n] for r in sl).most_common())}")
        unk = [r["id"] for r in sl if not any(r[f"{p}_{w}"] == "yes" for p in ("s1", f"s2_{n}", f"s3_{n}", "s4") for w in ("first", "second"))]; print(f"  SLOW only because an answer is unknown: {len(unk)}: {unk}")
        one = [r["id"] for r in sl if not any(all(r[f"{p}_{w}"] != "no" for p in [q]) for q in ("s1", f"s2_{n}", f"s3_{n}", "s4") for w in ("first",)) or not any(r[f"{q}_second"] != "no" for q in ("s1", f"s2_{n}", f"s3_{n}", "s4"))]; print(f"  SLOW by one read alone (the other answered no to all four): {len(one)}: {one}")
        f = [r for r in Q if r["lane_" + n] == "FAST"]; c1 = [r for r in f if r["class"] == "1"]; print(f"  FAST rows that are Class 1: {len(c1)}: {[(r['id'], r['package']) for r in c1]}")
        print(f"  FAST rows by whether a failing test can exist: yes {sum(r['test_possible'] == 'yes' for r in f)}, no {sum(r['test_possible'] == 'no' for r in f)}; by package " + "; ".join(f"{p} {sum(r['package'] == p and r['test_possible'] == 'yes' for r in f)} / {sum(r['package'] == p and r['test_possible'] == 'no' for r in f)}" for p in P))
    mv = [r["id"] for r in Q if r["lane_narrow"] != r["lane_wide"]]; print(f"\nrows FAST under the narrow reading and SLOW under the wide: {len(mv)}: {mv}")
    d = [r for r in Q if r["differ"] != "agree"]; print(f"rows marked DIFFER: {len(d)} of {len(Q)}; by part {dict(Counter(x for r in d for x in r['differ'].split()[1:]).most_common())}; rows whose LANE the two reads would give differently: " + "; ".join(f"{n} {sum((any(r[f'{p}_first'] != 'no' for p in ('s1', f's2_{n}', f's3_{n}', 's4'))) != (any(r[f'{p}_second'] != 'no' for p in ('s1', f's2_{n}', f's3_{n}', 's4'))) for r in Q)}" for n in ("narrow", "wide")))
    for r in d: print(f"  {r['id']} ({r['package']}, class {r['class']}): " + "; ".join(f"{x} {r[x + '_first']} / {r[x + '_second']}" for x in r["differ"].split()[1:]))
    pa = [r for r in Q if "affecting" in (r["pin_first"], r["pin_second"])]; print(f"\npin: affecting by either read {len(pa)}: {[(r['id'], r['package'], r['pin_first'], r['pin_second']) for r in pa]}; unknown by either and affecting by neither: {[(r['id'], r['package']) for r in Q if 'unknown' in (r['pin_first'], r['pin_second']) and r not in pa]}")
    print("\noption C: OPEN rows outside P1 whose code Run 7 neither executes nor its measurement reads")
    NOS = ("no", "NO-BY-CENSUS")
    for n in ("narrow", "wide"):
        X = [r for r in Q if r["run7_executes_" + n] in NOS and r["run7_reads_" + n] in NOS]; cen = [r for r in X if r["run7_executes_" + n] == r["run7_reads_" + n] == "NO-BY-CENSUS"]; rd = [r for r in X if r["run7_executes_" + n] == r["run7_reads_" + n] == "no"]
        print(f"  {n}: {tri(X)}; by package " + "; ".join(f"{p} {tri([r for r in X if r['package'] == p])}" for p in P)); print(f"    both by census {tri(cen)}; both by reading {tri(rd)}; one each way {tri([r for r in X if r not in cen and r not in rd])}; of these rows, lane SLOW {sum(r['lane_' + n] == 'SLOW' for r in X)}, FAST {sum(r['lane_' + n] == 'FAST' for r in X)}")
    nc = [r for r in Q if r["run7_executes_wide"] == "NO CODE"]; print(f"  NO CODE (the row names none, so neither question is answered; not in the counts above): {tri(nc)}: {[r['id'] for r in nc]}"); un = [r["id"] for r in Q if "unknown" in (r["run7_executes_narrow"], r["run7_executes_wide"], r["run7_reads_narrow"], r["run7_reads_wide"])]; print(f"  unknown in either question: {len(un)}: {un}")
    c3 = [r for r in R if r["class"] == "3" and r["package"] != "P1"]; print(f"\nClass 3 rows outside P1: {len(c3)}; SLOW {sum(r['lane_narrow'] == 'SLOW' for r in c3)} narrow, {sum(r['lane_wide'] == 'SLOW' for r in c3)} wide; candidate units whatever the lane: {len({(r['package'], r['unit_key']) for r in Q})}")
    print("\n2i: candidate units (rows grouped by unit_key within a package and lane; a proposal of the first read, INFERRED)")
    for n in ("narrow", "wide"):
        G = defaultdict(list)
        for r in Q: G[(r["package"], r["lane_" + n], r["unit_key"])].append(r["id"])
        print(f"  {n}: " + "; ".join(f"{p} SLOW {sum(k[:2] == (p, 'SLOW') for k in G)}, FAST {sum(k[:2] == (p, 'FAST') for k in G)}" for p in P) + f"; all SLOW {sum(k[1] == 'SLOW' for k in G)}, FAST {sum(k[1] == 'FAST' for k in G)}")
        sp = {k[2] for k in G if (k[0], "SLOW", k[2]) in G and (k[0], "FAST", k[2]) in G}; print(f"    keys split over both lanes of one package: {len(sp)}: {sorted(sp)}")
        if n == "wide":
            for p in P:
                for k, v in sorted(((k, v) for k, v in G.items() if k[0] == p), key=lambda kv: (-len(kv[1]), kv[0]))[:5]: print(f"    {p} {k[1]} {k[2]}: {len(v)}: {' '.join(v)}")
def p1_report(path):
    L = [l.split("\t") for l in open(path, encoding="utf-8").read().split("\n") if l]; X = [dict(zip(L[0], x)) for x in L[1:]]; op = [x for x in X if x["state"] == "OPEN"]; n = lambda x: tuple(int(v) for v in x["collected_by_the_gate_of_record"].split(" of "))
    print(f"\n# P1, computed from {Path(path).name}"); print(f"rows {len(X)}; CLOSED by their mark {len(X) - len(op)}; OPEN {len(op)} (class {' / '.join(str(sum(x['class'] == k for x in op)) for k in '123')})")
    print(f"OPEN rows whose named acceptance tests were all collected by the gate of record: {sum(n(x)[0] == n(x)[1] > 0 for x in op)}; OPEN rows with none named or not all collected: {[x['id'] for x in op if not n(x)[0] == n(x)[1] > 0]}"); print(f"OPEN rows whose own words say something is owed: {[x['id'] for x in op if not x['still_owed_by_its_own_words'].startswith('nothing')]}")
if __name__ == "__main__":
    if sys.argv[1] == "ids": ids_mode(sys.argv[2], sys.argv[3:])
    elif sys.argv[1] == "census": census_mode(sys.argv[2], sys.argv[3], *sys.argv[4:5])
    elif sys.argv[1] == "p1": p1_mode(sys.argv[2], sys.argv[3], sys.argv[4])
    elif sys.argv[1] == "join": join_mode(sys.argv[2], sys.argv[3])
    elif sys.argv[1] == "report":
        report(sys.argv[2]); p1_report(sys.argv[3])

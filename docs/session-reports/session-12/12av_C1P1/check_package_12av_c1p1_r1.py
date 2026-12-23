#!/usr/bin/env python3
"""12av-C1P1-R1 step 3: the program check over fast/12av-c1p1 as resumed (R907(c)), two rows restored, base (main) to tip (FL4, R902(d) control 3 as R906(d) reads it).
checklib's O3 (nothing under scripts/, analysis/, review_specs/) and read_diff (4c(4)) are used where they apply; every other assertion has no
operation for it and is by hand, marked HAND (R890(c)). It checks out the base, each row's test and fix commits and the tip in this checkout and ends
on the branch. A failure names its row; a crash is a stop. A row is on by its "restore:" commit and off by a later "revert:" commit naming it.
usage (repository root, branch checked out, tree clean): check_package_12av_c1p1_r1.py --evidence DIR"""
import argparse, ast, csv, importlib.util, io, os, re, shutil, subprocess, sys, tokenize
from collections import Counter
from pathlib import Path

BRANCH, S12, INV = "fast/12av-c1p1", "docs/session-reports/session-12", "docs/inventory/"
BASE, EVD, TQH = "84a8cd9e73381c14283151184ad9144ac72d2d27", f"{S12}/12av_C1P1/", "tests/test_pdf_quality_html.py"
QC, QH = "engine/acquisition/pdf_quality_check.py", "engine/acquisition/pdf_quality_html.py"
PQ, PP = "engine/parsers/parse_quality.py", "engine/parsers/pdf_parser.py"
TPQ, TPF = "tests/test_parse_quality.py", "tests/test_parse_failures.py"
ROWS = {   # row: files ROWS names, new test ids
    "INT-j12-9": ([QC, "tests/test_pdf_quality_check.py"], [f"tests/test_pdf_quality_check.py::{t}" for t in (
        "test_a_confirmed_paper_is_not_checked_again", "test_a_paper_confirmed_while_the_run_is_under_way_stays_confirmed")]),
    "INT-i12-17": ([PQ, PP, TPQ, TPF], [f"{TPQ}::test_page_markers_alone_are_empty_text[{n}]" for n in (1, 2, 3)]
                   + [f"{TPF}::test_T1_branch_17_blank_pages_through_the_real_page_framing[{n}]" for n in (1, 2)]),
}
COMMITS = {"INT-j12-9": ("247ee7c4f113258486b2b33ff22aebcb43a9efd6", "1ee468cb2e5f06a4a135e00a3e6e082df499f9dc"),
           "INT-i12-17": ("9abe1b78bcbc11ff715670ac35050ea3fe291c77", "cd659f9b248113b964899c8c3cdaf137fb5095e2")}   # test, fix
ENGINE3 = [QC, PQ, PP]
SEEDS, LINECOLS = ("PATH", "RESCREEN", "MEASURE"), ("first", "last")
DEFS = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
ENV = {k: v for k, v in os.environ.items() if k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}


def git(*a):
    r = subprocess.run(["git", *a], capture_output=True, env=ENV)
    if r.returncode: raise SystemExit(f"CRASH: git {a}: {r.stderr.decode()}")
    return r.stdout.decode()


def name_status(a, b):
    z = git("diff", "--no-renames", "--name-status", "-z", a, b).split("\0")[:-1]
    return list(zip(z[0::2], z[1::2]))


def bad_paths(changed, allowed):
    """4a's reading of a list of (status, path): the entries that are neither a named file nor under docs/inventory/ or
    12av_C1P1/, and any deletion"""
    return [(s, p) for s, p in changed if s == "D" or not (p in allowed or p.startswith((INV, EVD)))
            or (p.startswith("engine/") and p not in ENGINE3) or p.startswith(("scripts/", "analysis/", "review_specs/", "data/"))]


def row_of(path): return next((r for r, (fs, _) in ROWS.items() if path in fs), None)


def table(path):
    with open(path, newline="", encoding="utf-8") as f: return list(csv.DictReader(f, delimiter="\t"))


def index(rows):
    d = {}
    for r in rows: d.setdefault((r["path"], r["qualname"]), []).append(r)
    return d


def reach_compare(base, tip):
    """4c(1) to (3): (problems of each, a reading)"""
    verdict = [c for c in base[0] if c not in LINECOLS]; B, T = index(base), index(tip); p1, p2, p3 = [], [], []
    for k in sorted(set(B) | set(T)):
        b, t = B.get(k, []), T.get(k, [])
        if not t: p2.append(k)
        elif not b:
            p3.append(k)
        elif [[r[c] for c in verdict] for r in b] != [[r[c] for c in verdict] for r in t]: p1.append(k)
    return p1, p2, p3, f"base {len(base)} lines, tip {len(tip)}; tip only {sorted(k for k in T if k not in B)}; verdict columns {verdict}"


def positions(a, b, path):
    """[(side, line number, text)] of a -> b for one file, from a zero-context diff"""
    out = []; o = n = 0
    for l in git("diff", "--no-renames", "-U0", a, b, "--", path).split("\n"):
        m = re.match(r"@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@", l)
        if m: o, n = int(m.group(1)), int(m.group(2))
        elif o or n:
            if l.startswith("-"): out.append(("removed", o, l[1:])); o += 1
            elif l.startswith("+"): out.append(("added", n, l[1:])); n += 1
    return out


def not_working(src):
    """line numbers that are blank outside a string, a comment alone, or in a docstring"""
    lines = src.split("\n"); out = {i + 1 for i, l in enumerate(lines) if not l.strip()}
    for t in tokenize.generate_tokens(io.StringIO(src).readline):
        if t.type == tokenize.COMMENT and lines[t.start[0] - 1].lstrip().startswith("#"): out.add(t.start[0])
    for node in ast.walk(ast.parse(src)):
        if isinstance(node, DEFS + (ast.Module,)) and node.body and isinstance(node.body[0], ast.Expr) and isinstance(node.body[0].value, ast.Constant) \
                and isinstance(node.body[0].value.value, str): out |= set(range(node.body[0].lineno, node.body[0].end_lineno + 1))
    return out


def judge_lines(path, changes, srcs, tables):
    """4c(4), (5): problems and the number of working lines read. changes: [(side, line, text)]; srcs, tables: by side"""
    bad, working = [], 0
    skip = {s: not_working(x) for s, x in srcs.items()}
    classes = {s: [(n.lineno, n.end_lineno) for n in ast.walk(ast.parse(x)) if isinstance(n, ast.ClassDef)] for s, x in srcs.items()}
    for side, ln, text in changes:
        assert srcs[side].split("\n")[ln - 1] == text, (path, side, ln)
        if ln in skip[side]: continue
        working += 1
        rows = [r for r in tables[side] if r["path"] == path and int(r["first"]) <= ln <= int(r["last"])]
        defs = [r for r in rows if r["kind"] != "module"]
        if any(a <= ln <= b for a, b in classes[side]): bad.append(f"(5) {path} {side} {ln}: inside a class statement: {text!r}")
        if defs:
            inner = max(defs, key=lambda r: int(r["first"]))
            if any(inner[s] != "no" for s in SEEDS): bad.append(f"(4) {path} {side} {ln}: in {inner['qualname']}, REACHED: {text!r}")
        else: bad.append(f"(4) {path} {side} {ln}: at module level: {text!r}")
    return bad, working


def asserts(src): return Counter(ast.unparse(n) for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Assert))
def missing(base_src, tip_src): return list((asserts(base_src) - asserts(tip_src)).elements())


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--evidence", required=True); a = ap.parse_args()
    ev = Path(a.evidence).resolve(); ev.mkdir(parents=True, exist_ok=False); (ev / "controls").mkdir()
    out, failed, unproven, whole_fail = [], {}, [], []
    def rec(item, how, text, ok, row=None):
        out.append(f"({item}) {how} | {text} | {bool(ok)}")
        if not ok: (failed.setdefault(row, []) if row else whole_fail).append(item)
    base, tip = git("rev-parse", "main").strip(), git("rev-parse", BRANCH).strip()
    assert base == BASE and git("rev-parse", "HEAD").strip() == tip and not git("status", "--porcelain") and git("merge-base", base, tip).strip() == base
    commits = git("log", "--reverse", "--format=%H %s", f"{base}..{tip}").splitlines(); own = {r: list(COMMITS[r]) for r in ROWS}; restored = {}
    for line in commits:
        h, subj = line.split(" ", 1); named = [r for r in ROWS if re.search(re.escape(r) + r"(?!\d)", subj)]
        if subj.startswith("restore:"):
            assert len(named) == 1 and named[0] not in restored; restored[named[0]] = h
        elif subj.startswith("revert:") and named: restored.pop(named[0], None)
    on = [r for r in ROWS if r in restored]; off = [r for r in ROWS if r not in restored]
    out.append(f"base {base}; tip {tip}; commits {len(commits)}; rows on the branch {on}, restored by {[restored[r][:7] for r in on]}; off {off}")
    sp = importlib.util.spec_from_file_location("checklib", "docs/session-reports/tools/checklib.py")
    cl = importlib.util.module_from_spec(sp); sp.loader.exec_module(cl)
    # 4a
    whole = name_status(base, tip); allowed = [f for r in on for f in ROWS[r][0]]
    (ev / "4a_paths.txt").write_text("\n".join(f"{s}\t{p}" for s, p in whole) + "\n")
    b = bad_paths(whole, allowed); rec("4a", "HAND", f"the branch's {len(whole)} changed paths are files ROWS names or under {INV} or 12av_C1P1/; outside: {b}", not b)
    dirs = ["scripts", "analysis", "review_specs"]; o3 = cl.blobs_unchanged(".", dirs=dirs, ignored="not examined", rev=base)
    rec("4a", "O3", f"{', '.join(dirs)} hold the base's blobs, as directories", o3.holds)
    held = git("rev-parse", f"{tip}:{QH}") == git("rev-parse", f"{base}:{QH}"); gone = not git("ls-tree", tip, "--", TQH).strip()
    rec("4a", "HAND", f"INT-j12-10 is off: {QH} has the base's blob id {held}; {TQH} absent {gone}", held and gone)
    for r in on:
        for h in [*own[r], restored[r]]:
            b = bad_paths(name_status(h + "^", h), ROWS[r][0]); rec("4a", "HAND", f"{r} {h[:7]}: its files only; outside: {b}", not b, r)
    # 4b, and the reach tables: commits checked out in this checkout
    try:
        for r in on:
            ids = ROWS[r][1]
            for kind, h, want in (("test", own[r][0], "FAILED"), ("fix", own[r][1], "PASSED"), ("tip", tip, "PASSED")):
                git("checkout", "-q", "--detach", h)
                p = subprocess.run([".venv/bin/python", "-m", "pytest", *ids, "-v", "-p", "no:cacheprovider", "--tb=short", f"--basetemp={ev}/bt_{r}_{kind}"],
                                   capture_output=True, text=True, env=ENV)
                (ev / f"4b_{r}_{kind}.txt").write_text(f"commit {h}\n{p.stdout}{p.stderr}\npytest exit {p.returncode}\n")
                got = {m.group(1): m.group(2) for m in re.finditer(r"^(tests/\S+) (PASSED|FAILED|ERROR|SKIPPED|XFAIL|XPASS)", p.stdout, re.M)}
                rec("4b", "HAND", f"{r} at {'the tip' if kind == 'tip' else f'its {kind} commit'} {h[:7]}: {dict(Counter(got.values()))} of {len(ids)} new ids (wanted every one {want}), exit {p.returncode}",
                    set(got) == set(ids) and set(got.values()) == {want}, r)
        for name, h in (("base", base), ("tip", tip)):
            git("checkout", "-q", "--detach", h)
            p = subprocess.run([".venv/bin/python", "-B", f"{S12}/12ap_RELANE/reach_12ap_relane.py", str(ev / f"reach_{name}.tsv"), str(ev / f"reach_{name}.txt")],
                               capture_output=True, text=True, env=ENV)
            if p.returncode: raise SystemExit(f"CRASH: reach at {name}: {p.stderr}")
    finally:
        git("checkout", "-q", BRANCH)
    assert git("rev-parse", "HEAD").strip() == tip and not git("status", "--porcelain")
    # 4c
    B, T = table(ev / "reach_base.tsv"), table(ev / "reach_tip.tsv"); p1, p2, p3, said = reach_compare(B, T); out.append(f"(4c) reading: {said}")
    rec("4c(1)", "HAND", f"a def in both tables has the same verdict columns; other: {p1}", not p1)
    rec("4c(2)", "HAND", f"no def in the base's table alone; found: {p2}", not p2)
    rec("4c(3)", "HAND", f"no def in the tip's table alone; found: {p3}", not p3)
    src = {}
    for path in ENGINE3:
        src[path] = {"removed": git("show", f"{base}:{path}"), "added": git("show", f"{tip}:{path}")}
        fds = cl.read_diff(git("diff", "--no-renames", base, tip, "--", path)); ch = positions(base, tip, path)
        if not fds and not ch: out.append(f"(4c) reading: {path} not changed"); continue
        same = len(fds) == 1 and list(fds[0].added) == [t for s, _, t in ch if s == "added"] and list(fds[0].removed) == [t for s, _, t in ch if s == "removed"]
        if not same: raise SystemExit(f"CRASH: read_diff and the zero-context diff differ for {path}")
        bad, n = judge_lines(path, ch, src[path], {"removed": B, "added": T})
        for k in ("(4)", "(5)"):
            v = [x for x in bad if x.startswith(k)]
            rec(f"4c{k}", "read_diff + HAND", f"{path}: +{len(fds[0].added)} / -{len(fds[0].removed)}, working lines {n}; "
                f"{'outside a not-REACHED def (or level)' if k == '(4)' else 'inside a class statement'}: {v}", not v, row_of(path))
    # 4d
    for p in (TPQ, TPF):
        s0, s1 = git("show", f"{base}:{p}"), git("show", f"{tip}:{p}"); miss = missing(s0, s1)
        rec("4d", "HAND", f"{p}: {sum(asserts(s0).values())} assert statements at the base, {sum(asserts(s1).values())} at the tip, missing: {miss}", not miss, "INT-i12-17")
    # 4e
    p = subprocess.run([".venv/bin/python", "-B", f"{S12}/12l_U04/pin_tuples.py", "review_specs/surgical_autonomy.yaml",
                        "data/surgical_autonomy/extraction_codebook.yaml"], capture_output=True, env=ENV)
    if p.returncode: raise SystemExit(f"CRASH: pin_tuples: {p.stderr.decode()}")
    (ev / "pin_tuples_tip.json").write_bytes(p.stdout); eq = p.stdout == Path(f"{S12}/12au_close/pin_tuples_close.json").read_bytes()
    rec("4e", "HAND", "pin_tuples.py at the tip byte-equal to 12au_close/pin_tuples_close.json", eq)
    # 4f, on scratch copies
    VD = "engine/acquisition/verify_downloads.py"; c1 = bad_paths(whole + [("M", VD)], allowed)
    shutil.copy(ev / "reach_tip.tsv", ev / "controls/reach_mutated.tsv"); M = table(ev / "controls/reach_mutated.tsv")
    m = M[len(M) // 2]; m["PATH"] = "no" if m["PATH"] == "yes" else "yes"
    with open(ev / "controls/reach_mutated.tsv", "w", newline="") as f: w = csv.DictWriter(f, list(M[0]), delimiter="\t"); w.writeheader(); w.writerows(M)
    c2 = reach_compare(B, table(ev / "controls/reach_mutated.tsv"))[0]
    tip_pq = src[PQ]["added"]; mut = tip_pq + "PLANTED = 1\n"; (ev / "controls/parse_quality_mutated.py").write_text(mut)
    ln = len(tip_pq.split("\n")); wide = [dict(r) for r in T]
    for r in wide:
        if r["path"] == PQ and r["kind"] == "module": r["last"] = str(ln)
    c3, _ = judge_lines(PQ, positions(base, tip, PQ) + [("added", ln, "PLANTED = 1")], {"removed": src[PQ]["removed"], "added": mut}, {"removed": B, "added": wide})
    s1 = git("show", f"{tip}:{TPF}"); node = next(n for n in ast.walk(ast.parse(git("show", f"{base}:{TPF}"))) if isinstance(n, ast.Assert) and n.lineno == n.end_lineno)
    taken = git("show", f"{base}:{TPF}").split("\n")[node.lineno - 1]; mut = s1.replace(taken, taken[:len(taken) - len(taken.lstrip())] + "pass", 1)
    assert mut != s1; (ev / "controls/test_parse_failures_mutated.py").write_text(mut); c4 = missing(git("show", f"{base}:{TPF}"), mut)
    for name, got in ((f"4a, {VD} added to the changed paths", c1), ("4c(1), one PATH verdict changed", c2),
                      (f"4c(4), one assignment added at module level of {PQ}", [x for x in c3 if "PLANTED" in x and x.startswith('(4)')]), (f"4d, one assert statement taken out of {TPF}", c4)):
        out.append(f"CONTROL {name}: fails {bool(got)} (planted: True): {got}")
        if not got: unproven.append(name)
    ok = not (failed or whole_fail or unproven)
    out.append(f"PACKAGE-CHECK {'PASS' if ok else 'FAIL'}; failed by row {failed}; failed whole {whole_fail}; unproven {unproven}")
    print("\n".join(out)); (ev / "check_package_12av_c1p1_r1.txt").write_text("\n".join(out) + "\n")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())

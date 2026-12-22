#!/usr/bin/env python3
"""12au-TA1 step 4: the program check over fast/12au-ta1, base (the 1e commit) to tip (FL4). checklib's O3 is used where it applies (nothing under
engine/, scripts/, review_specs/); every other assertion has no operation for it and is by hand, marked HAND (R890(c)). It checks out the base, each
row's two commits and the tip in this checkout and ends on the branch. A failure names its row; a crash is a stop.
usage (repository root, branch checked out, tree clean): check_package_12au_ta1.py --evidence DIR"""
import argparse, ast, csv, importlib.util, os, shutil, subprocess, sys
from collections import Counter
from pathlib import Path

BRANCH, S12 = "fast/12au-ta1", "docs/session-reports/session-12"
BG = "tests/test_background.py"
AB, SM = "analysis/eval/run_local_ab.py", "analysis/eval/smoke_regression01.py"
DOC, INV = "docs/architecture/modules.md", "docs/inventory/"
ROWS = {   # row: files ROWS names (the new test file by the name it was given), ids
    "HK-12C": ([AB, SM, "tests/test_review_paths.py", "tests/test_analysis_imports_resolve.py", DOC], ["tests/test_analysis_imports_resolve.py"]),
    "INT-m12-5": (["tests/test_architecture_modules_doc.py", DOC], ["tests/test_architecture_modules_doc.py"]),
    "INT-p12-1": (["tests/test_codebook_staleness.py", "tests/test_codebook_provenance.py", "tests/test_live_copies_per_run.py"],
                  ["tests/test_live_copies_per_run.py"]),
    "INT-ad12-3": ([BG], [f"{BG}::TestMaybeBackground::{t}" for t in ("test_launches_tmux_and_exits", "test_session_name_format",
                   "test_log_path_in_tmux_command", "test_background_flag_not_in_relaunched_command")]),
}
ENV = {k: v for k, v in os.environ.items() if k not in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")}


def git(*a, raw=False):
    r = subprocess.run(["git", *a], capture_output=True, env=ENV)
    if r.returncode: raise SystemExit(f"CRASH: git {a}: {r.stderr.decode()}")
    return r.stdout if raw else r.stdout.decode()


def name_status(a, b):
    z = git("diff", "--no-renames", "--name-status", "-z", a, b).split("\0")[:-1]
    return list(zip(z[0::2], z[1::2]))


def bad_paths(changed, allowed):
    """4a's reading of one list of (status, path): the entries outside its terms"""
    out = []
    for s, p in changed:
        if p in (AB, SM): ok = s == "D"
        else: ok = not p.startswith(("engine/", "scripts/", "review_specs/", "data/", "analysis/")) and s != "D"
        if not (ok and (p in allowed or (INV in allowed and p.startswith(INV)))): out.append((s, p))
    return out


def table(path):
    with open(path, newline="", encoding="utf-8") as f: rows = list(csv.DictReader(f, delimiter="\t"))
    return rows


def reach_compare(base, tip):
    """4c: (problems, readings)"""
    cols = list(base[0]); lines = [c for c in cols if c in LINECOLS]; verdict = [c for c in cols if c not in LINECOLS]
    key = lambda r: (r["path"], r["qualname"])
    def index(rows):
        d = {}
        for r in rows: d.setdefault(key(r), []).append(r)
        return d
    B, T = index(base), index(tip); bad = []
    for k in sorted(set(B) | set(T)):
        b, t = B.get(k, []), T.get(k, [])
        if not t:
            bad += [f"base only, outside the retired files or REACHED: {k}" for r in b
                    if k[0] not in (AB, SM) or any(r[c] != "no" for c in ("PATH", "RESCREEN", "MEASURE"))]
        elif not b: bad.append(f"tip only: {k}")
        elif [[r[c] for c in verdict] for r in b] != [[r[c] for c in verdict] for r in t]: bad.append(f"verdict columns differ: {k}")
    gone = [k for k in B if k not in T]
    return bad, f"base {len(base)} defs, tip {len(tip)}; base only {sum(len(B[k]) for k in gone)}, by file {dict(Counter(k[0] for k in gone))}; verdict columns {verdict}; line columns {lines}"


def asserts(src): return Counter(ast.unparse(n) for n in ast.walk(ast.parse(src)) if isinstance(n, ast.Assert))
def missing(base_src, tip_src): return list((asserts(base_src) - asserts(tip_src)).elements())


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--evidence", required=True); a = ap.parse_args()
    ev = Path(a.evidence).resolve(); ev.mkdir(parents=True, exist_ok=False); (ev / "controls").mkdir()
    out, failed, unproven, stop = [], {}, [], []
    def rec(item, how, text, ok, row=None):
        out.append(f"({item}) {how} | {text} | {bool(ok)}")
        if not ok: failed.setdefault(row or "package", []).append(item)
    base, tip = git("rev-parse", "main").strip(), git("rev-parse", BRANCH).strip()
    assert git("rev-parse", "HEAD").strip() == tip and not git("status", "--porcelain")
    commits = git("log", "--reverse", "--format=%H %s", f"{base}..{tip}").splitlines()
    assert git("merge-base", base, tip).strip() == base
    out.append(f"base {base}; tip {tip}; commits {len(commits)}")
    own, inv = {r: [] for r in ROWS}, []
    for line in commits:
        h, subj = line.split(" ", 1); named = [r for r in ROWS if r in subj]
        if len(named) == 1: own[named[0]].append(h)
        elif not named and subj.startswith("docs(inventory):"): inv.append(h)
        else: raise SystemExit(f"CRASH: a commit of no one row: {line}")
    assert all(len(v) == 2 for v in own.values()) and len(inv) <= 1
    sp = importlib.util.spec_from_file_location("checklib", "docs/session-reports/tools/checklib.py")
    cl = importlib.util.module_from_spec(sp); sp.loader.exec_module(cl)
    # 4a
    whole = name_status(base, tip); allowed = [f for fs, _ in ROWS.values() for f in fs] + [INV]
    (ev / "4a_paths.txt").write_text("\n".join(f"{s}\t{p}" for s, p in whole) + "\n")
    rec("4a", "HAND", f"the branch's {len(whole)} changed paths are files ROWS names or under {INV}; outside: {bad_paths(whole, allowed)}", not bad_paths(whole, allowed))
    dirs = ["engine", "scripts", "review_specs"]
    o3 = cl.blobs_unchanged(".", dirs=dirs, ignored="not examined", rev=base)
    rec("4a", "O3", f"{', '.join(dirs)} hold the base's blobs, as directories", o3.holds); (ev / "4a_o3.txt").write_text("\n".join(o3.lines()) + "\n")
    rec("4a", "HAND", f"under analysis/ the two retired files alone, both deleted; under data/ no tracked path: {[x for x in whole if x[1].startswith(('analysis/', 'data/'))]}",
        sorted(x for x in whole if x[1].startswith(("analysis/", "data/"))) == [("D", AB), ("D", SM)])
    for r, hs in own.items():
        for h in hs:
            b = bad_paths(name_status(h + "^", h), ROWS[r][0]); rec("4a", "HAND", f"{r} {h[:7]}: its files only; outside: {b}", not b, r)
    for h in inv:
        n = name_status(h + "^", h); rec("4a", "HAND", f"inventory {h[:7]}: {n}", all(p.startswith(INV) for _, p in n))
    # 4b, 4c: commits checked out in this checkout
    reach = f"{S12}/12ap_RELANE/reach_12ap_relane.py"
    try:
        for r, (t, f) in own.items():
            for kind, h, want in (("test", t, 1), ("fix", f, 0)):
                git("checkout", "-q", "--detach", h)
                p = subprocess.run([".venv/bin/python", "-m", "pytest", *ROWS[r][1], "-q", "-p", "no:cacheprovider", "--tb=short",
                                    f"--basetemp={ev}/bt_{r}_{kind}"], capture_output=True, text=True, env=ENV)
                (ev / f"4b_{r}_{kind}.txt").write_text(f"commit {h}\n{p.stdout}{p.stderr}\npytest exit {p.returncode}\n")
                last = [l for l in p.stdout.splitlines() if l.strip()][-1]
                rec("4b", "HAND", f"{r} at its {kind} commit {h[:7]}: exit {p.returncode}, {last!r} (wanted exit {want})", p.returncode == want, r)
        for name, h in (("base", base), ("tip", tip)):
            git("checkout", "-q", "--detach", h)
            p = subprocess.run([".venv/bin/python", "-B", reach, str(ev / f"reach_{name}.tsv"), str(ev / f"reach_{name}.txt")], capture_output=True, text=True, env=ENV)
            if p.returncode: raise SystemExit(f"CRASH: reach at {name}: {p.stderr}")
    finally:
        git("checkout", "-q", BRANCH)
    assert git("rev-parse", "HEAD").strip() == tip and not git("status", "--porcelain")
    B, T = table(ev / "reach_base.tsv"), table(ev / "reach_tip.tsv")
    bad, said = reach_compare(B, T); rec("4c", "HAND", f"{said}; problems {bad}", not bad)
    # 4d
    for s, p in whole:
        if s == "M" and p.startswith("tests/") and p.endswith(".py"):
            src = git("show", f"{base}:{p}"); miss = missing(src, git("show", f"{tip}:{p}")); row = next(r for r, (fs, _) in ROWS.items() if p in fs)
            rec("4d", "HAND", f"{p}: {sum(asserts(src).values())} assert statements at the base, missing at the tip: {miss}", not miss, row)
    # 4e
    p = subprocess.run([".venv/bin/python", "-B", f"{S12}/12l_U04/pin_tuples.py", "review_specs/surgical_autonomy.yaml",
                        "data/surgical_autonomy/extraction_codebook.yaml"], capture_output=True, env=ENV)
    if p.returncode: raise SystemExit(f"CRASH: pin_tuples: {p.stderr.decode()}")
    (ev / "pin_tuples_tip.json").write_bytes(p.stdout); eq = p.stdout == Path(f"{S12}/12at_close/pin_tuples_close.json").read_bytes()
    out.append(f"(4e) HAND | pin_tuples.py at the tip byte-equal to 12at_close/pin_tuples_close.json | {eq}")
    if not eq: stop.append("4e")
    # 4f, on scratch copies
    c1 = bad_paths(whole + [("M", "engine/core/database.py")], allowed + ["engine/core/database.py"])
    shutil.copy(ev / "reach_tip.tsv", ev / "controls/reach_mutated.tsv"); M = table(ev / "controls/reach_mutated.tsv")
    vc = "PATH"; m = M[len(M) // 2]; m[vc] = "no" if m[vc] == "yes" else "yes"
    with open(ev / "controls/reach_mutated.tsv", "w", newline="") as f: w = csv.DictWriter(f, list(M[0]), delimiter="\t"); w.writeheader(); w.writerows(M)
    c2, _ = reach_compare(B, table(ev / "controls/reach_mutated.tsv"))
    src = git("show", f"{tip}:{BG}"); base_bg = git("show", f"{base}:{BG}"); taken = 'assert "| tee" in tmux_cmd'
    assert src.count(taken) == 1; mut = src.replace(taken, "pass"); (ev / "controls/test_background_mutated.py").write_text(mut)
    c3 = missing(base_bg, mut)
    for name, got in (("4a, a path under engine/ added", c1), (f"4c, one {vc} verdict changed", c2), ("4d, one assert statement taken out", c3)):
        out.append(f"CONTROL {name}: fails {bool(got)} (planted: True): {got}")
        if not got: unproven.append(name)
    out.append(f"PACKAGE-CHECK {'PASS' if not (failed or unproven or stop) else 'FAIL'}; failed {failed}; unproven {unproven}; stop {stop}")
    print("\n".join(out)); (ev / "check_package_12au_ta1.txt").write_text("\n".join(out) + "\n")
    return 0 if not (failed or unproven or stop) else 1


LINECOLS = ("first", "last")
if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""The controls of checklib.py's diff reader (12aq-SL1FIX 2a/2c; R878(b), step 1).

usage, from anywhere:
  checklib_controls.py --work <empty directory under ~/scratch>

Builds seven cases, each a staged change in its own scratch repository under --work (git commands run only there), and reads each at -U0 and at
git's default width. For each case and width it prints git's own numstat, what each filter of record returns (T3 of the 12aq-SL1FIX brief: F1
l[:1] in "+-" over the text split on "\\n"; F2 l.startswith("-") and not l.startswith("---") over the same lines; F3 l[:1] in "+-" and l[:3] not in
("+++", "---") over .splitlines()), and what checklib.read_diff returns. Then the refusals: a binary patch (both forms git prints), a combined diff,
and a hunk with one line fewer and one line more than its header says.

It holds when, on every case and width, the reader's counts equal numstat's and its lines equal the lines the case removed and added; when each of
F1, F2 and F3 differs from numstat on at least one case; and when each refusal raises. Writes <work>/checklib_controls.txt (the table) and prints it;
exit 0 only then. If checklib.py is not beside this file, the reader's columns read "not built" and the exit is 1 (2a, before 2b).
"""
import argparse, hashlib, importlib.util, os, subprocess, sys
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument("--work", required=True)
a = ap.parse_args()
W = Path(a.work).expanduser().resolve()
assert str(W).startswith(str(Path.home() / "scratch") + "/") and (not W.exists() or not any(W.iterdir())), "--work must be an empty directory under ~/scratch"
W.mkdir(parents=True, exist_ok=True)
LIB = Path(__file__).resolve().parent / "checklib.py"
if LIB.is_file():
    spec = importlib.util.spec_from_file_location("checklib", LIB); checklib = importlib.util.module_from_spec(spec); spec.loader.exec_module(checklib)
else:
    checklib = None
ENV = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C", "GIT_CONFIG_GLOBAL": "/dev/null", "GIT_CONFIG_SYSTEM": "/dev/null"}
ID = ["-c", "user.name=control", "-c", "user.email=control@localhost", "-c", "core.autocrlf=false", "-c", "init.defaultBranch=main"]


def git(*x, cwd, raw=False):
    r = subprocess.run(["git", *ID, *x], cwd=cwd, capture_output=True, env=ENV, check=True)
    return r.stdout if raw else r.stdout.decode("utf-8")


def repo(name, files):
    d = W / name; d.mkdir(); git("init", "-q", cwd=d)
    for p, b in files.items(): (d / p).write_bytes(b)
    git("add", "-A", cwd=d); git("commit", "-q", "-m", "old", cwd=d); return d


def stage(d, files):
    for p, b in files.items(): (d / p).write_bytes(b)
    git("add", "-A", cwd=d)


# (name, old files, new files, expected {path: (removed, added)})
CASES = [
    ("i_one_line_replaced", {"f.txt": b"a\nb\nc\n"}, {"f.txt": b"a\nB\nc\n"}, {"f.txt": (["b"], ["B"])}),
    ("ii_removed_two_hyphens", {"f.txt": b"x\n--flag\n---\ny\n"}, {"f.txt": b"x\ny\n"}, {"f.txt": (["--flag", "---"], [])}),
    ("iii_added_two_plus", {"f.txt": b"x\ny\n"}, {"f.txt": b"x\n++a\n+++\ny\n"}, {"f.txt": ([], ["++a", "+++"])}),
    ("iv_empty_lines", {"f.txt": b"a\n\nb\nc\n"}, {"f.txt": b"a\nb\nc\n\n\n"}, {"f.txt": ([""], ["", ""])}),
    ("v_no_newline_at_end", {"f.txt": b"a\nb"}, {"f.txt": b"a\nc"}, {"f.txt": (["b"], ["c"])}),
    ("vi_two_files", {"f.txt": b"a\nb\nc\n", "g.txt": b"1\n2\n"}, {"f.txt": b"a\nB\nc\n", "g.txt": b"1\n2\n3\n"},
     {"f.txt": (["b"], ["B"]), "g.txt": ([], ["3"])}),
    ("vii_one_hyphen_one_plus", {"f.txt": b"a\n-\nb\n"}, {"f.txt": b"a\n+\nb\n"}, {"f.txt": (["-"], ["+"])}),
]
F1 = lambda t: [l for l in t.split("\n") if l[:1] in "+-"]
F2 = lambda t: [l for l in t.split("\n") if l.startswith("-") and not l.startswith("---")]
F3 = lambda t: [l for l in t.splitlines() if l[:1] in "+-" and l[:3] not in ("+++", "---")]
rows = []; holds = True; differs = {"F1": 0, "F2": 0, "F3": 0}
for name, old, new, want in CASES:
    d = repo(name, old); stage(d, new)
    ns = {}
    for l in git("diff", "--cached", "--numstat", cwd=d).splitlines():
        ad, rm, p = l.split("\t"); ns[p] = (int(ad), int(rm))
    nadd = sum(v[0] for v in ns.values()); nrem = sum(v[1] for v in ns.values())
    for width, flag in (("-U0", ["-U0"]), ("default", [])):
        t = git("diff", "--cached", *flag, cwd=d)
        f1 = F1(t); f2 = F2(t); f3 = F3(t)
        f1d = len(f1) != nadd + nrem; f2d = len(f2) != nrem; f3d = (sum(1 for l in f3 if l[:1] == "+"), sum(1 for l in f3 if l[:1] == "-")) != (nadd, nrem)
        differs["F1"] += f1d; differs["F2"] += f2d; differs["F3"] += f3d
        f1s = f"{len(f1)}{' incl. the empty string' if '' in f1 else ''}{' DIFFERS' if f1d else ''}"
        f2s = f"-{len(f2)} {[l[1:] for l in f2]}{' DIFFERS' if f2d else ''}"
        f3s = f"+{sum(1 for l in f3 if l[:1] == '+')} -{sum(1 for l in f3 if l[:1] == '-')}{' DIFFERS' if f3d else ''}"
        if checklib:
            got = {f.path: (list(f.removed), list(f.added)) for f in checklib.read_diff(t)}
            cnt = {p: (len(v[1]), len(v[0])) for p, v in got.items()}
            ok = cnt == ns and got == want
            rs = "; ".join(f"{p} -{len(v[0])} +{len(v[1])} {v[0]}/{v[1]}" for p, v in got.items()) + (" EQUAL" if ok else " WRONG")
        else:
            ok = False; rs = "not built"
        holds &= ok
        rows.append(f"{name} | {width} | +{nadd} -{nrem} | {f1s} | {f2s} | {f3s} | {rs}")
for k, v in differs.items():
    if not v: holds = False
# ---- the refusals
ref = []
def refuses(label, text):
    global holds
    if not checklib: ref.append(f"{label} | not built"); holds = False; return
    try:
        checklib.read_diff(text); ref.append(f"{label} | returned (no refusal) | FAIL"); holds = False
    except checklib.DiffRefused as e:
        ref.append(f"{label} | refused: {e} | PASS")
d = repo("binary", {"b.bin": b"\x00\x01\x02"}); stage(d, {"b.bin": b"\x00\x03\x04"})
refuses("binary, 'Binary files … differ'", git("diff", "--cached", cwd=d))
refuses("binary, --binary 'GIT binary patch'", git("diff", "--cached", "--binary", cwd=d))
d = repo("combined", {"f.txt": b"a\nb\nc\n"})
git("checkout", "-q", "-b", "side", cwd=d); stage(d, {"f.txt": b"a\nSIDE\nc\n"}); git("commit", "-q", "-m", "side", cwd=d)
git("checkout", "-q", "main", cwd=d); stage(d, {"f.txt": b"a\nMAIN\nc\n"}); git("commit", "-q", "-m", "main", cwd=d)
subprocess.run(["git", *ID, "merge", "-q", "side"], cwd=d, capture_output=True, env=ENV)
stage(d, {"f.txt": b"a\nBOTH\nc\n"}); git("commit", "-q", "--no-edit", cwd=d)
cc = git("show", "--cc", "--format=", "HEAD", cwd=d)
refuses("combined (git show --cc of a merge)", cc)
d = repo("short_long", {"f.txt": b"a\nb\nc\n"}); stage(d, {"f.txt": b"a\nB\nC\nc\n"}); t = git("diff", "--cached", cwd=d)
L = t.split("\n"); k = next(i for i, l in enumerate(L) if l == "+C")
refuses("a hunk one line fewer than its header", "\n".join(L[:k] + L[k + 1:]))
refuses("a hunk one line more than its header (default width)", "\n".join(L[:k] + ["+planted"] + L[k:]))
U = git("diff", "--cached", "-U0", cwd=d).split("\n"); ku = next(i for i, l in enumerate(U) if l == "+C")
refuses("a hunk one line more than its header (-U0, after its last line)", "\n".join(U[:ku + 1] + ["+planted"] + U[ku + 1:]))
L2 = t.split("\n"); k2 = next(i for i, l in enumerate(L2) if l.startswith("@@"))
refuses("a hunk header with its body cut off at the end of the text", "\n".join(L2[:k2 + 2]))
TAB = [f"# checklib.py diff-reader controls (12aq-SL1FIX 2a/2c); checklib.py sha256 {hashlib.sha256(LIB.read_bytes()).hexdigest() if LIB.is_file() else 'not built'}; "
       f"git {git('--version', cwd=W).strip().split()[-1]}",
       "case | width | numstat (added, removed) | F1 returns | F2 returns (removed) | F3 returns | reader"] + rows
TAB += ["", f"filters differing from numstat, cases × widths of {len(rows)}: F1 {differs['F1']}, F2 {differs['F2']}, F3 {differs['F3']}", "", "refusal | outcome"] + ref
TAB += ["", f"checklib controls: {'HOLD' if holds else 'DO NOT HOLD'}"]
(W / "checklib_controls.txt").write_text("\n".join(TAB) + "\n", encoding="utf-8"); print("\n".join(TAB))
sys.exit(0 if holds else 1)

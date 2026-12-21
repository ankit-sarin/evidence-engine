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

The eight operations O1 to O8 (12ar-CHECKLIB steps 2 and 4; R878(b) step 2, R884(c)) follow, each with its rows of three kinds: (g) a good input
on which the operation must say the thing holds; (b) a known bad input on which it must say it does not hold, or refuse, as planted; (w) a way of
record that the census or R5 names as passing wrongly, run on a bad input and shown to pass, beside the operation's own answer. O1 to O3 run git
in repositories of their own under --work; each of their calls is wrapped in the no-write proof of T5 (the bytes of .git/index and a listing of
the repository, before and after). O8's held-list rows run under a recorder over the opening calls. T1 and T6 are read off the module. An
operation checklib.py does not hold reads "not built" on each of its rows, and the exit is then 1. Written under --work: checklib_controls.txt
and the cases' own repositories and files; nothing else.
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
# ---- the eight operations O1 to O8 (12ar-CHECKLIB steps 2 and 4; R878(b) step 2, R884(c)). Each row is (g) a good input that must hold,
# (b) a known bad input that must read "does not hold" or "refused" as planted, or (w) a way of record shown passing on a bad input beside the
# operation's own answer. Every case is built under --work; git runs only in repositories made there.
import builtins, contextlib, io, re as _re, stat as _stat
OPS = {"O1": ("staged_set",), "O2": ("nothing_else",), "O3": ("blobs_unchanged",), "O4": ("appended", "inserted"), "O5": ("kind_count",),
       "O6": ("find_row",), "O7": ("labelled_value",), "O8": ("scan", "held_paths", "scan_held")}
built = {o: checklib is not None and hasattr(checklib, "CheckRefused") and all(hasattr(checklib, n) for n in ns) for o, ns in OPS.items()}
orows = []; oholds = {o: True for o in OPS}; kinds = {"g": 0, "b": 0, "w": 0}; proofs = []


def answer(fn):
    """what the operation answered: ("holds" | "does not hold" | "refused" | "crashed", result or reason)"""
    try:
        r = fn()
    except checklib.CheckRefused as e:
        return "refused", str(e)
    except Exception as e:                                         # noqa: BLE001 — a crash is an answer the row records
        return "crashed", f"{type(e).__name__}: {e}"
    return ("holds" if r.holds else "does not hold"), r


def show(r):
    if isinstance(r, str): return r[:160]
    return " / ".join(l for l in r.lines()[1:4])[:220]


def row(op, kind, case, planted, fn, check=None):
    """planted is a set of acceptable answers; check(result) is an extra condition on a returned result"""
    kinds[kind] += 1
    if not built[op]:
        orows.append(f"{op} | {kind} | {case} | {'/'.join(sorted(planted))} | not built | not built"); oholds[op] = False; return None
    got, r = answer(fn)
    ok = got in planted and (check is None or got == "refused" or check(r))
    if not ok: oholds[op] = False
    orows.append(f"{op} | {kind} | {case} | {'/'.join(sorted(planted))} | {got}: {show(r)} | {'AS PLANTED' if ok else 'NOT AS PLANTED'}")
    return r


def way(op, case, way_desc, way_passes, fn, op_planted=("does not hold", "refused"), check=None):
    """(w): the way of record run on the bad input must pass; the operation must answer as planted"""
    kinds["w"] += 1
    wp = bool(way_passes)
    if not built[op]:
        orows.append(f"{op} | w | {case} | way: {way_desc}: {'passes' if wp else 'does not pass'} | operation: not built | not built")
        oholds[op] = False; return
    got, r = answer(fn)
    ok = wp and got in op_planted and (check is None or got == "refused" or check(r))
    if not ok: oholds[op] = False
    orows.append(f"{op} | w | {case} | way: {way_desc}: {'passes' if wp else 'does not pass'} | operation: {got}: {show(r)} | "
                 f"{'AS PLANTED' if ok else 'NOT AS PLANTED'}")


def mk(name, files, modes=None):
    """a scratch repository under --work with files committed (parents made)"""
    d = W / name; d.mkdir(); git("init", "-q", cwd=d)
    for p, b in files.items(): (d / p).parent.mkdir(parents=True, exist_ok=True); (d / p).write_bytes(b)
    for p, m in (modes or {}).items(): os.chmod(d / p, m)
    git("add", "-A", cwd=d); git("commit", "-q", "-m", "base", cwd=d); return d


def put(d, p, b):
    (d / p).parent.mkdir(parents=True, exist_ok=True); (d / p).write_bytes(b)


def listing(d):
    """every path under the repository, .git included, with its size, mode and mtime: the before-and-after of T5"""
    out = []
    for root, dirs, files in os.walk(d):
        for n in sorted(dirs + files):
            st = os.lstat(os.path.join(root, n)); out.append((os.path.relpath(os.path.join(root, n), d), st.st_size, st.st_mode, st.st_mtime_ns))
    return sorted(out)


def nowrite(op, case, d, fn):
    """T5 (R822): the bytes of .git/index and the listing of the repository, before and after one call of the operation"""
    if not built[op]: return fn
    def wrapped():
        ib = (d / ".git" / "index").read_bytes() if (d / ".git" / "index").exists() else None; lb = listing(d)
        try:
            return fn()
        finally:
            ia = (d / ".git" / "index").read_bytes() if (d / ".git" / "index").exists() else None; la = listing(d)
            same = ib == ia and lb == la
            proofs.append(f"{op} | {case} | .git/index bytes {'equal' if ib == ia else 'CHANGED'}; listing of {len(lb)} paths {'equal' if lb == la else 'CHANGED'}")
            if not same: oholds[op] = False
    return wrapped


R = lambda o, n: getattr(checklib, n) if built[o] else None
# ---- O1: the staged set, each file's status
if True:
    base = {"f.txt": b"f\n", "g.txt": b"g\n", "h.txt": b"h\n", "a b.txt": b"space\n"}
    def o1repo(name):
        d = mk(name, base)
        put(d, "f.txt", b"F\n"); put(d, "n.txt", b"new\n"); os.remove(d / "h.txt"); put(d, "a b.txt", b"SPACE\n"); put(d, "é.txt", b"e\n")
        git("add", "-A", cwd=d); return d
    good = [("M", "f.txt"), ("A", "n.txt"), ("D", "h.txt"), ("M", "a b.txt"), ("A", "é.txt")]
    d = o1repo("o1")
    ss = R("O1", "staged_set")
    row("O1", "g", "the staged set as declared (M, A, D, a space, a non-ASCII name)", {"holds"}, nowrite("O1", "g as declared", d, lambda: ss(d, good)))
    row("O1", "b", "one path more declared", {"does not hold"}, nowrite("O1", "one more", d, lambda: ss(d, good + [("A", "extra.txt")])))
    row("O1", "b", "one path fewer declared (n.txt left out)", {"does not hold"}, nowrite("O1", "one fewer", d, lambda: ss(d, [p for p in good if p[1] != "n.txt"])))
    wrong = [("M", "n.txt") if p == ("A", "n.txt") else p for p in good]
    row("O1", "b", "the right path, the wrong status (M declared for an added file)", {"does not hold"}, nowrite("O1", "wrong status", d, lambda: ss(d, wrong)))
    row("O1", "b", "a deleted file declared as modified", {"does not hold"},
        nowrite("O1", "deleted as M", d, lambda: ss(d, [("M", "h.txt") if p == ("D", "h.txt") else p for p in good])))
    row("O1", "b", "a deleted file left out of the declared list", {"does not hold"}, nowrite("O1", "deleted left out", d, lambda: ss(d, [p for p in good if p[0] != "D"])))
    row("O1", "b", "the space path declared with an underscore", {"does not hold"},
        nowrite("O1", "space as underscore", d, lambda: ss(d, [("M", "a_b.txt") if p[1] == "a b.txt" else p for p in good])))
    row("O1", "b", "the non-ASCII path declared in ASCII (e.txt)", {"does not hold"},
        nowrite("O1", "non-ASCII as ASCII", d, lambda: ss(d, [("A", "e.txt") if p[1] == "é.txt" else p for p in good])))
    nr = W / "o1_not_a_repo"; nr.mkdir(); (nr / "f.txt").write_bytes(b"x\n")
    row("O1", "b", "a directory that is not a repository", {"refused"}, lambda: ss(nr, good))
    if built["O1"]:
        orig = checklib._sets_equal
        checklib._sets_equal = lambda a, b: True                   # the comparison sabotaged: the self-proof must catch it
        try:
            row("O1", "b", "self-proof: the comparison made to say 'equal' always", {"refused"}, lambda: ss(d, good))
        finally:
            checklib._sets_equal = orig
    else:
        row("O1", "b", "self-proof: the comparison made to say 'equal' always", {"refused"}, lambda: None)
    names = set(git("diff", "--cached", "--name-only", "-z", cwd=d).split("\0")) - {""}
    way("O1", "names only, on the wrong-status input (R5: --name-only does not tell A from M)", "names equal the declared names",
        names == {p for _, p in wrong}, nowrite("O1", "w names only", d, lambda: ss(d, wrong)))

# ---- O2: nothing else changed
if True:
    def o2repo(name):
        d = mk(name, {".gitignore": b"*.log\n", "d.txt": b"d\n", "e.txt": b"e\n"}); put(d, "d.txt", b"D\n"); git("add", "d.txt", cwd=d); return d
    ne = R("O2", "nothing_else")
    d = o2repo("o2_good")
    row("O2", "g", "the declared path staged, nothing else; ignored not examined", {"holds"},
        nowrite("O2", "g not examined", d, lambda: ne(d, ["d.txt"], ignored="not examined")), check=lambda r: any("not examined" in l for l in r.lines()))
    row("O2", "g", "the declared path staged, nothing else; ignored examined, none present", {"holds"},
        nowrite("O2", "g examined", d, lambda: ne(d, ["d.txt"], ignored="examined")))
    d = o2repo("o2_untracked_new_dir"); put(d, "newdir/u.txt", b"u\n")
    row("O2", "b", "an untracked file in a new directory (listed as the file)", {"does not hold"},
        nowrite("O2", "untracked new dir", d, lambda: ne(d, ["d.txt"], ignored="not examined")), check=lambda r: "newdir/u.txt" in " ".join(r.difference))
    d = o2repo("o2_modified_unstaged"); put(d, "e.txt", b"E\n")
    row("O2", "b", "a tracked file modified and not staged", {"does not hold"}, nowrite("O2", "modified unstaged", d, lambda: ne(d, ["d.txt"], ignored="not examined")))
    d = o2repo("o2_declared_changed_again"); put(d, "d.txt", b"D again\n")
    row("O2", "b", "a declared path staged and then changed again in the working tree", {"does not hold"},
        nowrite("O2", "declared changed again", d, lambda: ne(d, ["d.txt"], ignored="not examined")))
    d = o2repo("o2_deleted_unstaged"); os.remove(d / "e.txt")
    row("O2", "b", "a tracked file deleted in the working tree, not staged (added by CC)", {"does not hold"},
        nowrite("O2", "deleted unstaged", d, lambda: ne(d, ["d.txt"], ignored="not examined")))
    d = o2repo("o2_staged_beyond"); put(d, "e.txt", b"E\n"); git("add", "e.txt", cwd=d)
    row("O2", "b", "a path staged beyond the declared set (added by CC)", {"does not hold"},
        nowrite("O2", "staged beyond", d, lambda: ne(d, ["d.txt"], ignored="not examined")))
    dig = o2repo("o2_ignored"); put(dig, "x.log", b"ignored\n")
    row("O2", "b", "a file git ignores, examined", {"does not hold"},
        nowrite("O2", "ignored examined", dig, lambda: ne(dig, ["d.txt"], ignored="examined")), check=lambda r: "x.log" in " ".join(r.difference))
    row("O2", "g", "a file git ignores, not examined: holds and says ignored files were not looked at", {"holds"},
        nowrite("O2", "ignored not examined", dig, lambda: ne(dig, ["d.txt"], ignored="not examined")),
        check=lambda r: any("not examined" in l for l in r.lines()))
    row("O2", "b", "the ignored argument other than its two values", {"refused"}, lambda: ne(dig, ["d.txt"], ignored="no"))
    nr2 = W / "o2_not_a_repo"; nr2.mkdir(); (nr2 / "f.txt").write_bytes(b"x\n")
    row("O2", "b", "a directory that is not a repository", {"refused"}, lambda: ne(nr2, ["d.txt"], ignored="not examined"))
    others = [p for p in git("ls-files", "--others", "--exclude-standard", "-z", cwd=dig).split("\0") if p]
    way("O2", "the listing that leaves ignored files out, on the ignored-file input (R5)", "ls-files --others --exclude-standard lists nothing",
        others == [], nowrite("O2", "w ignored", dig, lambda: ne(dig, ["d.txt"], ignored="examined")))
    st = subprocess.run(["git", "status", "--porcelain"], cwd=nr2, capture_output=True, env={**ENV, "GIT_CEILING_DIRECTORIES": str(nr2.parent)})
    way("O2", "a command run without reading its exit status, on the not-a-repository input (R5)", f"git status --porcelain printed nothing (exit {st.returncode}, not read)",
        st.stdout == b"", lambda: ne(nr2, ["d.txt"], ignored="not examined"), op_planted=("refused",))

# ---- O3: files unchanged, by blob id
if True:
    o3files = {"top.txt": b"top\n", "dir/a.txt": b"a\n", "dir/b.txt": b"b\n", "dir/x.sh": b"echo x\n", "dir/sub/c.txt": b"c\n", "other.txt": b"o\n",
               ".gitignore": b"*.pyc\n"}
    bu = R("O3", "blobs_unchanged")
    def o3(name, fn=None):
        d = mk(name, o3files, {"dir/x.sh": 0o644})
        if fn: fn(d)
        return d
    def call(d, files=("top.txt",), dirs=("dir",), ignored="not examined"):
        return nowrite("O3", d.name, d, lambda: bu(d, files=list(files), dirs=list(dirs), ignored=ignored))
    d = o3("o3_good"); row("O3", "g", "nothing changed", {"holds"}, call(d))
    d = o3("o3_elsewhere", lambda d: put(d, "other.txt", b"O\n")); row("O3", "g", "a change outside the declared paths only", {"holds"}, call(d))
    d = o3("o3_wt_only", lambda d: put(d, "dir/a.txt", b"A\n")); row("O3", "b", "a change in the working tree only", {"does not hold"}, call(d))
    def idx_only(d):
        put(d, "dir/a.txt", b"A\n"); git("add", "dir/a.txt", cwd=d); put(d, "dir/a.txt", b"a\n")
    d = o3("o3_index_only", idx_only); row("O3", "b", "a change in the index only (staged, working tree put back)", {"does not hold"}, call(d))
    d = o3("o3_added_untracked", lambda d: put(d, "dir/sub/new.txt", b"n\n"))
    row("O3", "b", "a file added under a declared directory (untracked)", {"does not hold"}, call(d))
    def added_staged(d):
        put(d, "dir/new.txt", b"n\n"); git("add", "dir/new.txt", cwd=d)
    d = o3("o3_added_staged", added_staged); row("O3", "b", "a file added under a declared directory (staged; added by CC)", {"does not hold"}, call(d))
    d = o3("o3_deleted", lambda d: os.remove(d / "dir/b.txt")); row("O3", "b", "a file deleted", {"does not hold"}, call(d))
    d = o3("o3_mode", lambda d: os.chmod(d / "dir/x.sh", 0o755)); row("O3", "b", "a mode changed (644 to 755)", {"does not hold"}, call(d))
    d = o3("o3_top_changed", lambda d: put(d, "top.txt", b"TOP\n")); row("O3", "b", "a declared file changed (added by CC)", {"does not hold"}, call(d))
    d = o3("o3_not_at_head"); row("O3", "b", "a declared file that HEAD does not have (added by CC)", {"does not hold"}, call(d, files=("absent.txt",)))
    d = o3("o3_ignored", lambda d: put(d, "dir/m.pyc", b"\x00"))
    row("O3", "b", "a file git ignores under a declared directory, examined (added by CC)", {"does not hold"}, call(d, ignored="examined"))
    row("O3", "g", "the same, ignored not examined: holds and says so (added by CC)", {"holds"}, call(d, ignored="not examined"),
        check=lambda r: any("not examined" in l for l in r.lines()))
    nr3 = W / "o3_not_a_repo"; nr3.mkdir(); (nr3 / "top.txt").write_bytes(b"x\n")
    row("O3", "b", "a directory that is not a repository (added by CC)", {"refused"}, lambda: bu(nr3, files=["top.txt"], dirs=[], ignored="not examined"))

# ---- O4: append-only and insertion, by bytes
if True:
    ap_, ins = R("O4", "appended"), R("O4", "inserted")
    row("O4", "g", "append: two lines appended", {"holds"}, lambda: ap_(b"a\nb\n", b"a\nb\nc\nd\n"), check=lambda r: r.value == b"c\nd\n")
    row("O4", "g", "append: an old text with no last newline, ended by the new text before its lines (added by CC)", {"holds"},
        lambda: ap_(b"a\nb", b"a\nb\nc\n"), check=lambda r: r.value == b"\nc\n")
    row("O4", "b", "append: one byte changed inside the old part", {"does not hold"}, lambda: ap_(b"a\nb\nc\n", b"a\nB\nc\nd\n"))
    row("O4", "b", "append: an old text with no last newline, continued on its last line", {"does not hold"}, lambda: ap_(b"a\nb", b"a\nbc\n"),
        check=lambda r: any("last line" in l for l in r.lines()))
    row("O4", "b", "append: str and bytes mixed (added by CC)", {"refused"}, lambda: ap_("a\n", b"a\nb\n"))
    row("O4", "g", "insert: a run of two lines, its place by the line before and the line after", {"holds"},
        lambda: ins(b"a\nb\nc\n", b"a\nb\nX\nY\nc\n", 2), check=lambda r: len(r.value) == 1 and r.value[0][1] == b"b\n" and r.value[0][2] == b"c\n")
    row("O4", "g", "insert: equal neighbours, every place reported, holds", {"holds"},
        lambda: ins(b"a\nb\nb\nc\n", b"a\nb\nb\nb\nc\n", 1), check=lambda r: len(r.value) == 3)
    row("O4", "g", "insert: at the very end, no line after (added by CC)", {"holds"}, lambda: ins(b"a\n", b"a\nZ\n", 1),
        check=lambda r: len(r.value) == 1 and r.value[0][2] is None)
    row("O4", "g", "insert: at the very start, no line before (added by CC)", {"holds"}, lambda: ins(b"a\n", b"Z\na\n", 1),
        check=lambda r: len(r.value) == 1 and r.value[0][1] is None)
    row("O4", "b", "insert: one byte changed inside the old part", {"does not hold"}, lambda: ins(b"a\nb\nc\n", b"a\nB\nX\nY\nc\n", 2))
    row("O4", "b", "insert: two runs put in", {"does not hold"}, lambda: ins(b"a\nb\nc\n", b"a\nX\nb\nY\nc\n", 2))
    row("O4", "b", "insert: a run put in and a line removed", {"does not hold"}, lambda: ins(b"a\nb\nc\n", b"a\nX\nY\nc\n", 1))
    row("O4", "b", "insert: a run of the wrong number of lines (2 put in, 1 declared)", {"does not hold"}, lambda: ins(b"a\nb\nc\n", b"a\nX\nY\nb\nc\n", 1))
    row("O4", "b", "insert: a number of lines below one (added by CC)", {"refused"}, lambda: ins(b"a\n", b"a\n", 0))
    old, new = b"a\nb\n", b"A\nb\nc\n"
    way("O4", "the appended text measured from the old text's length when a line above changed (R769)",
        f"new[len(old):] = {new[len(old):]!r}, one whole line, read as the append", new[len(old):] == b"c\n", lambda: ap_(old, new))

# ---- O5: lines of a kind, counted before and after
if True:
    kc = R("O5", "kind_count")
    T0 = "| id | a | b | c | d | e |\n| INT-i12-1 | 1 | 2 | 3 | 4 | 5 |\n| INT-i12-2 | 1 | 2 | 3 | 4 | 5 |\n"
    six_esc = "| INT-i12-3 | p \\| q | 2 | 3 | 4 | 5 |\n"                  # six cells: one cell holds an escaped pipe
    five_esc = "| INT-i12-3 | p \\| q | 2 | 3 | 4 |\n"                  # five cells: a plain split counts six
    RK = ("row", "INT-", 6)
    row("O5", "g", "a six-cell row with an escaped pipe added, change 1", {"holds"}, lambda: kc(T0, T0 + six_esc, RK, 1))
    row("O5", "b", "a five-cell row with an escaped pipe in a cell added, change 1 declared", {"does not hold"}, lambda: kc(T0, T0 + five_esc, RK, 1))
    DS = ("start", "*Dated 2026-12-21 UTC")
    row("O5", "g", "a line of the longer declared start added, change 1", {"holds"}, lambda: kc("x\n", "x\n*Dated 2026-12-21 UTC, by R887.*\n", DS, 1))
    row("O5", "b", "a line that begins '*Dated ' and is not of the longer declared start (R838)", {"does not hold"},
        lambda: kc("x\n", "x\n*Dated rows are listed below.*\n", DS, 1))
    row("O5", "b", "a change of two where one was declared", {"does not hold"},
        lambda: kc("x\n", "x\n*Dated 2026-12-21 UTC, a.*\n*Dated 2026-12-21 UTC, b.*\n", DS, 1))
    LK = ("line", "The decision log in this file ends at R887.")
    row("O5", "g", "a whole line: the last line changed to the new 'ends at', change 1 (added by CC)", {"holds"},
        lambda: kc("…\nThe decision log in this file ends at R886.\n", "…\nThe decision log in this file ends at R887.\n", LK, 1))
    row("O5", "b", "a whole line with a trailing space is not the line (added by CC)", {"does not hold"},
        lambda: kc("…\n", "…\nThe decision log in this file ends at R887. \n", LK, 1))
    row("O5", "b", "a kind of no known form (added by CC)", {"refused"}, lambda: kc("a\n", "a\n", ("prefix", "a"), 0))
    plain = lambda t: sum(1 for l in t.split("\n") if l.startswith("| INT-") and len(l.strip().strip("|").split("|")) == 6)
    way("O5", "cells counted by a plain split on the pipe, on the escaped-pipe row (R656(b))",
        f"plain-split count {plain(T0)} -> {plain(T0 + five_esc)}, change 1 as declared", plain(T0 + five_esc) - plain(T0) == 1,
        lambda: kc(T0, T0 + five_esc, RK, 1))
    typed = 3                                                       # typed when the old text held two such rows, to expect one more
    longer = T0 + "| INT-i12-9 | 1 | 2 | 3 | 4 | 5 |\n"             # the old text one line longer since: three rows, and nothing is added
    way("O5", "a typed total, on a text one line longer", f"typed total {typed} equals the new text's count {plain(longer)}",
        plain(longer) == typed, lambda: kc(longer, longer, RK, 1))

# ---- O6: a row found by its content
if True:
    fr = R("O6", "find_row")
    TT = ("| id | a | b |\n| INT-i12-4 | four | x |\n| INT-i12-41 | forty-one | x |\n| INT-i12-7 | seven | x |\n"
          "| INT-i12-7 | seven | x | wide |\n")
    row("O6", "g", "INT-i12-4 found, not INT-i12-41", {"holds"}, lambda: fr(TT, "INT-i12-4"), check=lambda r: r.value == "| INT-i12-4 | four | x |")
    row("O6", "b", "an id that is the start of another id, the shorter absent", {"refused"},
        lambda: fr("| INT-i12-41 | forty-one | x |\n", "INT-i12-4"), check=None)
    row("O6", "g", "one id on two rows of different cell counts, found with the count declared", {"holds"},
        lambda: fr(TT, "INT-i12-7", cells=4), check=lambda r: r.value.endswith("| wide |"))
    row("O6", "b", "the same id, the count not declared: refused with the number found", {"refused"}, lambda: fr(TT, "INT-i12-7"))
    row("O6", "b", "the id absent", {"refused"}, lambda: fr(TT, "INT-i12-99"))
    ins_above = "| id | a | b |\n| INT-i12-1 | new | x |\n| INT-i12-2 | new | x |\n" + TT.split("\n", 1)[1]
    row("O6", "g", "the row after lines were put in above it", {"holds"}, lambda: fr(ins_above, "INT-i12-41"),
        check=lambda r: r.value == "| INT-i12-41 | forty-one | x |")
    head_no = next(i for i, l in enumerate(TT.split("\n")) if l.startswith("| INT-i12-41 "))
    at_no = ins_above.split("\n")[head_no]
    way("O6", "the row sought at HEAD's line number after an insertion above (R838)", f"line {head_no + 1} read: {at_no!r}, a row, taken as found",
        at_no.startswith("| INT-") and not at_no.startswith("| INT-i12-41 "), lambda: fr(ins_above, "INT-i12-41"), op_planted=("holds",),
        check=lambda r: r.value == "| INT-i12-41 | forty-one | x |")

# ---- O7: a labelled value read from a file's text
if True:
    lv = R("O7", "labelled_value")
    TX = "script sha256: 1111\nsl1_check.py sha256: 2222\nother: x\n"
    row("O7", "g", "the label whole at a line's start", {"holds"}, lambda: lv(TX, "sl1_check.py sha256", ": "), check=lambda r: r.value == "2222")
    row("O7", "b", "the label absent, a different label present ('script sha256')", {"refused"}, lambda: lv("script sha256: 1111\n", "sl1_check.py sha256", ": "))
    row("O7", "b", "the label absent, a longer label present ('sl1_check.py sha256 at HEAD')", {"refused"},
        lambda: lv("sl1_check.py sha256 at HEAD: 3333\n", "sl1_check.py sha256", ": "))
    two = "sl1_check.py sha256: 2222\nx\nsl1_check.py sha256: 4444\n"
    row("O7", "b", "the label on two lines", {"refused"}, lambda: lv(two, "sl1_check.py sha256", ": "))
    row("O7", "b", "the label only in the middle of a line", {"refused"}, lambda: lv("the sl1_check.py sha256: 2222\n", "sl1_check.py sha256", ": "))
    row("O7", "b", "an empty value", {"refused"}, lambda: lv("sl1_check.py sha256: \n", "sl1_check.py sha256", ": "))
    row("O7", "g", "a value on the text's last line with no newline after it (added by CC)", {"holds"},
        lambda: lv("a: 1\nsl1_check.py sha256: 5555", "sl1_check.py sha256", ": "), check=lambda r: r.value == "5555")
    m = _re.search(r"sl1_check\.py sha256: (.*)", two)
    way("O7", "a pattern search that takes the first match, on the two-line input (R879)", f"re.search returned {m.group(1)!r}",
        m is not None, lambda: lv(two, "sl1_check.py sha256", ": "))

# ---- O8: a scan for literals or paths, with an explicit boundary rule
if True:
    sc, hp, sh = R("O8", "scan"), R("O8", "held_paths"), R("O8", "scan_held")
    row("O8", "b", "a needle beside an underscore, rule alnum (R882): found", {"does not hold"},
        lambda: sc(["needle"], "alnum", texts={"t": "x_needle_y\n"}), check=lambda r: len(r.value) == 1)
    row("O8", "b", "a needle at a text's first and last characters: both found", {"does not hold"},
        lambda: sc(["needle"], "alnum", texts={"t": "needle in the middle, needle"}), check=lambda r: len(r.value) == 2)
    row("O8", "g", "rule alnum: the needle inside a longer word is not found", {"holds"}, lambda: sc(["needle"], "alnum", texts={"t": "needles and haystack\n"}))
    row("O8", "g", "rule components: evidence-engine does not match evidence-engine-x", {"holds"},
        lambda: sc(["evidence-engine"], "components", paths=["projects/evidence-engine-x/a.txt"]))
    row("O8", "b", "rule components: evidence-engine found as a whole component", {"does not hold"},
        lambda: sc(["evidence-engine"], "components", paths=["projects/evidence-engine/a.txt"]), check=lambda r: len(r.value) == 1)
    row("O8", "b", "a needle inside double quotation marks (R777)", {"does not hold"},
        lambda: sc(["needle"], "alnum", texts={"t": 'it says "needle" here\n'}), check=lambda r: len(r.value) == 1)
    row("O8", "b", "a needle inside single and curly quotation marks (R777)", {"does not hold"},
        lambda: sc(["needle"], "alnum", texts={"t": "it says 'needle' and \u2018needle\u2019 and \u201cneedle\u201d\n"}), check=lambda r: len(r.value) == 3)
    row("O8", "b", "rule none: a plain substring found inside a word (added by CC)", {"does not hold"},
        lambda: sc(["needle"], "none", texts={"t": "needles\n"}), check=lambda r: len(r.value) == 1)
    row("O8", "b", "an empty needle", {"refused"}, lambda: sc([""], "alnum", texts={"t": "x\n"}))
    row("O8", "b", "a boundary rule of no known form (added by CC)", {"refused"}, lambda: sc(["needle"], "word", texts={"t": "x\n"}))
    if built["O8"]:
        orig = checklib._find
        checklib._find = lambda text, needle, rule: []             # the finder sabotaged: the self-proof must catch it
        try:
            row("O8", "b", "self-proof: the finder made to find nothing", {"refused"}, lambda: sc(["needle"], "alnum", texts={"t": "a needle\n"}))
        finally:
            checklib._find = orig
    else:
        row("O8", "b", "self-proof: the finder made to find nothing", {"refused"}, lambda: None)
    way("O8", "a word-boundary pattern, on the underscore input (R882)", "\\bneedle\\b finds nothing in 'x_needle_y'",
        _re.search(r"\bneedle\b", "x_needle_y\n") is None, lambda: sc(["needle"], "alnum", texts={"t": "x_needle_y\n"}),
        check=lambda r: len(r.value) == 1)
    way("O8", "an own-lane test by startswith with no boundary (R5)", "'~/projects/evidence-engine-x/a'.startswith('~/projects/evidence-engine') is True",
        "~/projects/evidence-engine-x/a".startswith("~/projects/evidence-engine"),
        lambda: sc(["~/projects/evidence-engine"], "components", paths=["~/projects/evidence-engine-x/a"]), op_planted=("holds",))
    # the held list: a list of its own in the record's row form, whose listed paths do not exist; a recorder over the opening calls
    own = W / "o8_held" / "held_files_test.txt"; own.parent.mkdir()
    listed = ["~/scratch/12zz-none/held_a.txt", "~/scratch/12zz-none/sub/held b.txt", "~/scratch/12zz-none/held_c.txt"]
    own.write_text("# held files, a list of this control's own\n# ruling | path | sha256 | bytes | lines\n"
                   + "".join(f"R000(a) | {p} | {'0' * 64} | 1 | 1\n" for p in listed) + "# count: 3\n", encoding="utf-8")
    assert not any(Path(p).expanduser().exists() for p in listed)
    rec = []

    @contextlib.contextmanager
    def recorder():
        saved = {"bo": builtins.open, "io": io.open, "oo": os.open, "st": os.stat, "ls": os.lstat, "ld": os.listdir, "sd": os.scandir}
        def w(f):
            def g(p, *a, **k):
                rec.append(os.fsdecode(p) if isinstance(p, (str, bytes, os.PathLike)) else repr(p)); return f(p, *a, **k)
            return g
        builtins.open, io.open, os.open = w(saved["bo"]), w(saved["io"]), w(saved["oo"])
        os.stat, os.lstat, os.listdir, os.scandir = w(saved["st"]), w(saved["ls"]), w(saved["ld"]), w(saved["sd"])
        try:
            yield
        finally:
            builtins.open, io.open, os.open = saved["bo"], saved["io"], saved["oo"]
            os.stat, os.lstat, os.listdir, os.scandir = saved["st"], saved["ls"], saved["ld"], saved["sd"]

    def touched(paths):
        exp = set(paths) | {os.path.expanduser(p) for p in paths}
        return [p for p in rec if p in exp or any(p.endswith(q.lstrip("~")) for q in paths)]
    if built["O8"]:
        rec.clear()
        with recorder():
            got = answer(lambda: sh(str(own), "components", texts={"staged.md": f"a line naming {listed[1]} in a file\n"},
                                     paths=["docs/x.md", "scratch/12zz-none/held_c.txt"]))
        t = touched(listed); opened = sorted(set(rec))
        ok = got[0] == "does not hold" and len(got[1].value) == 1 and not t and opened == [str(own)]
        if not ok: oholds["O8"] = False
        kinds["b"] += 1
        orows.append(f"O8 | b | the held list (its own, 3 rows, listed paths absent): one listed path named in a text | does not hold | "
                     f"{got[0]}: hits {len(got[1].value) if got[0] != 'refused' else '-'}; opening calls recorded {len(rec)}, on {opened}; listed paths touched {len(t)} | "
                     f"{'AS PLANTED' if ok else 'NOT AS PLANTED'}")
        proofs.append(f"O8 | own held list | opening and listing calls recorded: {len(rec)}, every one on the list itself; listed paths opened, listed or stat'ed: {len(t)}")
        bad = W / "o8_held" / "held_files_bad.txt"; bad.write_text("R000(a) | ~/scratch/12zz-none/a.txt | x\n", encoding="utf-8")
        row("O8", "b", "a held list with a row not of the record's form (added by CC)", {"refused"}, lambda: hp(str(bad)))
        REAL = Path(__file__).resolve().parent.parent / "session-12" / "12aq_close" / "held_files_close.txt"
        rec.clear()
        with recorder():
            try: g2 = ("holds", hp(str(REAL)))
            except checklib.CheckRefused as e: g2 = ("refused", str(e))
        real_paths = list(g2[1]) if g2[0] == "holds" else []
        t2 = touched(real_paths); opened2 = sorted(set(rec))
        ok2 = g2[0] == "holds" and len(real_paths) > 0 and not t2 and opened2 == [str(REAL)]
        if not ok2: oholds["O8"] = False
        kinds["g"] += 1
        orows.append(f"O8 | g | the list of record parsed for its rows only (12aq_close/held_files_close.txt) | holds | "
                     f"{g2[0]}: {len(real_paths)} rows; opening calls {len(rec)}, on the list only {opened2 == [str(REAL)]}; listed paths touched {len(t2)} | "
                     f"{'AS PLANTED' if ok2 else 'NOT AS PLANTED'}")
        proofs.append(f"O8 | list of record | {len(real_paths)} rows read; opening and listing calls {len(rec)}, every one on the list itself; listed paths opened, listed or stat'ed: {len(t2)}")
    else:
        for label, k in (("the held list (its own, 3 rows, listed paths absent): one listed path named in a text", "b"),
                         ("a held list with a row not of the record's form (added by CC)", "b"),
                         ("the list of record parsed for its rows only (12aq_close/held_files_close.txt)", "g")):
            kinds[k] += 1; orows.append(f"O8 | {k} | {label} | - | not built | not built"); oholds["O8"] = False

# ---- T1 and T6, of the module as a whole
trow = []
if all(built.values()):
    import ast
    src = LIB.read_text(encoding="utf-8"); tree_ = ast.parse(src)
    mods = sorted({(n.module or "").split(".")[0] for n in ast.walk(tree_) if isinstance(n, ast.ImportFrom)}
                  | {a.name.split(".")[0] for n in ast.walk(tree_) if isinstance(n, ast.Import) for a in n.names})
    nonstd = [m for m in mods if m not in sys.stdlib_module_names]
    t1a = not nonstd
    probe = ("import sys, importlib.util\nev = []\n"
             "sys.addaudithook(lambda e, a: ev.append((e, str(a[0]) if a else '')) if e in ('open', 'subprocess.Popen', 'os.system', 'os.exec', 'os.posix_spawn', 'os.fork') else None)\n"
             f"spec = importlib.util.spec_from_file_location('checklib', {str(LIB)!r}); m = importlib.util.module_from_spec(spec); spec.loader.exec_module(m)\n"
             "import os\nprint('\\n'.join(f'{e}\\t{a}' for e, a in ev if e != 'open' or not (a.startswith(sys.prefix) or a.startswith(sys.base_prefix) or a.endswith('checklib.py') or '/__pycache__/checklib.' in a)))\n")
    pr = subprocess.run([sys.executable, "-I", "-B", "-c", probe], capture_output=True, text=True)
    t1b = pr.returncode == 0 and pr.stdout.strip() == ""
    opens = [n for n in ast.walk(tree_) if isinstance(n, ast.Call) and getattr(n.func, "id", getattr(n.func, "attr", None)) in ("open", "read_text", "read_bytes", "write_text", "write_bytes")]
    trow.append(f"T1 | imports {mods}; outside the standard library: {nonstd or 'none'} | {'AS PLANTED' if t1a else 'NOT AS PLANTED'}")
    trow.append(f"T1 | import under an audit hook: opens beyond the interpreter's own files and checklib.py, and commands run: "
                f"{pr.stdout.strip() or 'none'}{(' (exit ' + str(pr.returncode) + ': ' + pr.stderr.strip()[-200:] + ')') if pr.returncode else ''} | {'AS PLANTED' if t1b else 'NOT AS PLANTED'}")
    t6 = len(opens) == 1
    trow.append(f"T6 | calls that open or write a file in checklib.py: {len(opens)} (lines {[n.lineno for n in opens]}; the held list's one read) | {'AS PLANTED' if t6 else 'NOT AS PLANTED'}")
    if not (t1a and t1b and t6): holds = False
else:
    trow.append("T1 | not built | not built"); trow.append("T6 | not built | not built"); holds = False
for o, v in oholds.items():
    if not v: holds = False

TAB = [f"# checklib.py diff-reader controls (12aq-SL1FIX 2a/2c); checklib.py sha256 {hashlib.sha256(LIB.read_bytes()).hexdigest() if LIB.is_file() else 'not built'}; "
       f"git {git('--version', cwd=W).strip().split()[-1]}",
       "case | width | numstat (added, removed) | F1 returns | F2 returns (removed) | F3 returns | reader"] + rows
TAB += ["", f"filters differing from numstat, cases × widths of {len(rows)}: F1 {differs['F1']}, F2 {differs['F2']}, F3 {differs['F3']}", "", "refusal | outcome"] + ref
TAB += ["", f"# the eight operations (12ar-CHECKLIB); built: {', '.join(f'{o} {'yes' if v else 'not built'}' for o, v in built.items())}",
        "op | kind | case | planted | answer | verdict"] + orows
TAB += ["", f"rows by kind: g {kinds['g']}, b {kinds['b']}, w {kinds['w']}; operations as planted: "
        f"{', '.join(f'{o} {'yes' if v else 'NO'}' for o, v in oholds.items())}"]
TAB += ["", "T5 no-write proof (R822) | case | outcome"] + [f"T5 | {p}" for p in proofs] + ["", "term | reading | verdict"] + trow
TAB += ["", f"checklib controls: {'HOLD' if holds else 'DO NOT HOLD'}"]
(W / "checklib_controls.txt").write_text("\n".join(TAB) + "\n", encoding="utf-8"); print("\n".join(TAB))
sys.exit(0 if holds else 1)

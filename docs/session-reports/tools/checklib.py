#!/usr/bin/env python3
"""Tested check operations (R878(b); R884(c)). Nine operations: the diff reader of 12aq-SL1FIX, and the eight of 12ar-CHECKLIB, O1 to O8.
checklib_controls.py is their controls. No operation is adopted by this file: a brief that uses one says so (12ar-CHECKLIB).

read_diff(text) takes the text of a unified diff as git diff or git show prints it, whole (any context width, one file or several, with whatever git
prints before the first file), and returns, for each file in order, a FileDiff: its path, its removed lines and its added lines, in order, each the
line's own text without its sign. What a line is, is decided by the counts in its hunk header ("@@ -a,b +c,d @@": b lines of the old side and d of the
new follow), never by a line's leading characters alone and never by taking headers out by their look. "\\ No newline at end of file" is not a line of
the file. The text is split on "\\n" only (str.splitlines would also split a line at a form feed or a line separator inside it). It refuses, by raising
DiffRefused with its reason, what it cannot read exactly: a binary patch; a combined diff; a hunk with fewer or more lines than its header says; a
quoted path it cannot decode. It never returns a partial reading.

The eight answer with a Result (whether the thing holds, what was expected, what was found, the difference, notes, and a value; .lines() prints it
for an evidence file) or refuse by raising CheckRefused with the reason. A git command that exits other than 0 is a refusal.
  O1 staged_set(repo, declared): the staged (status, path) pairs, renames not detected, against a declared list; it first proves itself with one
     invented path more, which must read "does not hold", else it refuses.
  O2 nothing_else(repo, declared, ignored=): beyond the declared paths nothing staged or untracked, and no path differing between the index and the
     working tree; ignored files "examined" or "not examined", and the result says which.
  O3 blobs_unchanged(repo, files=, dirs=, ignored=, rev="HEAD"): each declared file and every file under each declared directory has in the index
     and the working tree the blob id and mode rev has; added or deleted files under a declared directory do not hold. git status is not used.
  O4 appended(old, new) and inserted(old, new, n): append-only by bytes, the appended bytes returned; one run of n whole lines put in, every place
     it can be returned by the line before and the line after.
  O5 kind_count(old, new, kind, change): lines of a kind (a whole-line start, a whole line, or a table row by its first cell's start and its number
     of cells, "\\|" not a cell's end) counted before and after; holds when new less old is the declared change.
  O6 find_row(text, first_cell, cells=None): the one row whose whole first cell is first_cell (and cell count, where declared); refused unless one.
  O7 labelled_value(text, label, sep): the value of the one line that starts with the whole label and the separator; refused unless one, or empty.
  O8 scan(needles, rule, texts=, paths=), held_paths(list_path), scan_held(list_path, rule, texts=, paths=): needles sought under a required boundary
     rule ("none", "alnum", "components"), every hit returned with where it is; it first proves itself on a control text with each needle planted.
     The held files are scanned by their list: the list is read, no listed path is opened, listed or hashed.

O1, O2 and O3 run git, reading commands only, each named in its docstring, with paths read NUL-separated, GIT_OPTIONAL_LOCKS=0 and
GIT_CEILING_DIRECTORIES set to the repository's parent; they write nothing. O8 runs no command, writes nothing, and opens one file only, the held list
it is given. read_diff, O4, O5, O6 and O7 run no command, open no file and write nothing. The module imports only the standard library, and runs no
command and reads or writes nothing when it is imported. Every per-use value comes from the operations' arguments (R742(b)).
"""
import re
from dataclasses import dataclass

HUNK = re.compile(r"@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@(?: .*)?$")
NO_NEWLINE = "\\ No newline at end of file"


class DiffRefused(ValueError):
    """the text is not a unified diff this reader can read exactly"""


@dataclass(frozen=True)
class FileDiff:
    path: str
    removed: tuple
    added: tuple


def _unquote(p):
    """git's C-style quoting of a path ("a/\\303\\251.txt"); an unquoted path is returned as it is"""
    if not p.startswith('"'): return p
    if not p.endswith('"') or len(p) < 2: raise DiffRefused(f"a quoted path not closed: {p!r}")
    s, out, i = p[1:-1], bytearray(), 0
    esc = {"a": 7, "b": 8, "t": 9, "n": 10, "v": 11, "f": 12, "r": 13, '"': 34, "\\": 92}
    while i < len(s):
        c = s[i]
        if c != "\\": out += c.encode("utf-8"); i += 1; continue
        n = s[i + 1:i + 2]
        if n in esc: out.append(esc[n]); i += 2
        elif re.fullmatch(r"[0-7]{3}", s[i + 1:i + 4]): out.append(int(s[i + 1:i + 4], 8)); i += 4
        else: raise DiffRefused(f"a quoted path with an escape this reader does not know: {p!r}")
    try: return out.decode("utf-8")
    except UnicodeDecodeError: raise DiffRefused(f"a quoted path that is not UTF-8: {p!r}")


def _side(p, prefix):
    p = _unquote(p.split("\t")[0]) if p.startswith('"') else p.split("\t")[0]
    if p == "/dev/null": return None
    return p[len(prefix):] if p.startswith(prefix) else p


def read_diff(text):
    if not isinstance(text, str): raise DiffRefused(f"the input is {type(text).__name__}, not str")
    L = text.split("\n"); i = 0; n = len(L); files = []
    while i < n and not L[i].startswith("diff "): i += 1          # whatever git prints before the first file
    while i < n:
        line = L[i]
        if line.startswith(("diff --cc ", "diff --combined ")): raise DiffRefused(f"a combined diff at line {i + 1}: {line[:80]!r}")
        if not line.startswith("diff --git "): raise DiffRefused(f"line {i + 1} is not a file header where one must be: {line[:80]!r}")
        head = line; i += 1; old = new = rename_to = None
        # the extended header: every line up to the first hunk header or the next file
        while i < n and not L[i].startswith(("@@", "diff ")):
            h = L[i]
            if h.startswith("Binary files ") or h == "GIT binary patch": raise DiffRefused(f"a binary patch at line {i + 1}: {h[:80]!r}")
            if h.startswith("--- "): old = _side(h[4:], "a/")
            elif h.startswith("+++ "): new = _side(h[4:], "b/")
            elif h.startswith("rename to "): rename_to = _unquote(h[len("rename to "):])
            elif h == "" and i == n - 1: break                         # the empty string after the text's last newline
            i += 1
        path = new or old or rename_to
        if path is None:
            m = re.match(r'diff --git (?:a/(.*) b/(.*)|"a/.*" "b/(.*)")$', head)
            if not m: raise DiffRefused(f"cannot name the file of {head[:80]!r}")
            path = _unquote('"' + m.group(3) + '"') if m.group(3) is not None else m.group(2)
        removed, added = [], []
        while i < n and L[i].startswith("@@"):
            if L[i].startswith("@@@"): raise DiffRefused(f"a combined hunk at line {i + 1}: {L[i][:80]!r}")
            m = HUNK.match(L[i])
            if not m: raise DiffRefused(f"a hunk header this reader cannot read at line {i + 1}: {L[i][:80]!r}")
            o = int(m.group(2)) if m.group(2) is not None else 1; w = int(m.group(4)) if m.group(4) is not None else 1
            hi = i; i += 1
            while o > 0 or w > 0:
                if i >= n: raise DiffRefused(f"the hunk at line {hi + 1} has fewer lines than its header says (text ends)")
                b = L[i]
                if b == NO_NEWLINE: i += 1; continue
                s, body = b[:1], b[1:]
                if s == " " and o > 0 and w > 0: o -= 1; w -= 1
                elif s == "-" and o > 0: removed.append(body); o -= 1
                elif s == "+" and w > 0: added.append(body); w -= 1
                else: raise DiffRefused(f"the hunk at line {hi + 1} does not hold the lines its header counts: line {i + 1} is {b[:80]!r} with {o} old and {w} new to come")
                i += 1
            while i < n and L[i] == NO_NEWLINE: i += 1
            if i < n and L[i][:1] in (" ", "-", "+"):
                raise DiffRefused(f"the hunk at line {hi + 1} has more lines than its header says: line {i + 1} is {L[i][:80]!r}")
        files.append(FileDiff(path, tuple(removed), tuple(added)))
        # after a file: the next file, or the end; an empty last element is the text's trailing newline
        while i < n and not L[i].startswith("diff "):
            if L[i] == "" and i == n - 1: i += 1; break
            raise DiffRefused(f"line {i + 1} follows a file's last hunk and is not a file header: {L[i][:80]!r}")
    return files


# ---- the eight operations O1 to O8 (12ar-CHECKLIB, R878(b) step 2, R884(c)); everything above this line is the reader as it stood at a649ded
import os, subprocess
from dataclasses import field

IGNORED_VALUES = ("examined", "not examined")
RULES = ("none", "alnum", "components")


class CheckRefused(ValueError):
    """the operation cannot answer exactly, and says why (T3)"""


@dataclass(frozen=True)
class Result:
    """an answer (T4): whether the thing holds, what was expected, what was found, the difference, notes, and the value returned"""
    op: str
    holds: bool
    expected: tuple
    found: tuple
    difference: tuple
    notes: tuple = ()
    value: object = field(default=None, compare=False)

    def lines(self):
        out = [f"{self.op}: {'HOLDS' if self.holds else 'DOES NOT HOLD'}"]
        out += [f"  expected: {x}" for x in self.expected] or ["  expected: (nothing)"]
        out += [f"  found: {x}" for x in self.found] or ["  found: (nothing)"]
        out += [f"  difference: {x}" for x in self.difference] or ["  difference: none"]
        out += [f"  note: {x}" for x in self.notes]
        return out


# -- git, for O1 to O3 only (T5): reading commands only, optional locks off, every exit status read
def _git(repo, *args):
    top = os.path.abspath(os.fspath(repo))
    env = {**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C", "GIT_CEILING_DIRECTORIES": os.path.dirname(top)}
    r = subprocess.run(["git", *args], cwd=top, capture_output=True, env=env)
    if r.returncode != 0:
        raise CheckRefused(f"git {' '.join(args[:3])} exited {r.returncode} in {top}: {r.stderr.decode('utf-8', 'replace').strip()[:300]}")
    return r.stdout


def _top(repo):
    """the repository's top, which must be the directory given; a directory that is not a repository is refused by git's exit"""
    top = os.path.abspath(os.fspath(repo))
    if not os.path.isdir(top): raise CheckRefused(f"not a directory: {top}")
    got = _git(top, "rev-parse", "--show-toplevel").decode("utf-8").rstrip("\n")
    if os.path.realpath(got) != os.path.realpath(top): raise CheckRefused(f"{top} is not the top of its repository ({got})")
    return top


def _z(b):
    """NUL-separated output to a list of str; a path that is not UTF-8 is refused"""
    try:
        parts = b.decode("utf-8").split("\0")
    except UnicodeDecodeError:
        raise CheckRefused("git printed a path that is not UTF-8")
    if parts and parts[-1] == "": parts.pop()
    return parts


def _name_status(top, rev="HEAD"):
    """(status, path) staged against rev: git diff-index --cached --no-renames --name-status -z"""
    p = _z(_git(top, "diff-index", "--cached", "--no-renames", "--name-status", "-z", rev, "--"))
    if len(p) % 2: raise CheckRefused("diff-index printed an odd number of fields")
    out = [(p[i], p[i + 1]) for i in range(0, len(p), 2)]
    for s, path in out:
        if s not in ("A", "M", "D", "T"): raise CheckRefused(f"a staged status this operation does not read: {s} {path}")
    return out


def _sets_equal(a, b):
    return set(a) == set(b)


def staged_set(repo, declared):
    """O1. The staged (status, path) pairs, renames not detected, against a declared list of (status, path). Git: rev-parse --show-toplevel,
    diff-index --cached --no-renames --name-status -z HEAD. Before it answers it proves itself: the declared list with one invented path more
    must read "does not hold", else it refuses."""
    top = _top(repo)
    want = [(str(s), str(p)) for s, p in declared]
    if len(set(want)) != len(want): raise CheckRefused("the declared list names a pair twice")
    got = _name_status(top)
    inv = "\0invented"
    while any(p == inv for _, p in got + want): inv += "-"
    if _sets_equal(got, want + [("A", inv)]): raise CheckRefused("self-proof failed: the declared list with one invented path more read as equal")
    holds = _sets_equal(got, want)
    diff = tuple(f"staged, not declared: {s} {p}" for s, p in sorted(set(got) - set(want))) + tuple(
        f"declared, not staged: {s} {p}" for s, p in sorted(set(want) - set(got)))
    return Result("O1 staged set", holds, tuple(f"{s} {p}" for s, p in sorted(want)), tuple(f"{s} {p}" for s, p in sorted(got)), diff,
                  ("renames not detected; self-proof with one invented path more: does not hold, as it must",))


def _wt_mode(path):
    st = os.lstat(path)
    if _stat_islnk(st.st_mode): raise CheckRefused(f"a symbolic link, which this operation does not read: {path}")
    if not _stat_isreg(st.st_mode): raise CheckRefused(f"not a regular file: {path}")
    return "100755" if st.st_mode & 0o100 else "100644"


def _stat_islnk(m):
    return (m & 0o170000) == 0o120000


def _stat_isreg(m):
    return (m & 0o170000) == 0o100000


def _hash(top, paths):
    """blob ids of working-tree files as git add would store them: git hash-object (no -w: nothing is written)"""
    if not paths: return {}
    out = _git(top, "hash-object", "--", *paths).decode("ascii").split("\n")
    if out[-1] == "": out.pop()
    if len(out) != len(paths): raise CheckRefused("hash-object printed a different number of ids than paths given")
    return dict(zip(paths, out))


def _worktree_changes(top):
    """paths whose working tree differs from the index: git diff-files -z, stat-dirty entries settled by hash-object"""
    p = _z(_git(top, "diff-files", "-z", "--no-renames"))
    if len(p) % 2: raise CheckRefused("diff-files printed an odd number of fields")
    out, check = [], []
    for i in range(0, len(p), 2):
        meta, path = p[i].lstrip(":").split(" "), p[i + 1]
        if len(meta) != 5: raise CheckRefused(f"diff-files printed a line this operation cannot read: {p[i]}")
        sm, dm, sh, dh, st = meta
        if st == "D": out.append(("deleted", path))
        elif st == "U": raise CheckRefused(f"an unmerged path: {path}")
        elif sm != dm: out.append(("modified (mode)", path))
        elif set(dh) == {"0"}: check.append((path, sh))
        else: out.append(("modified", path))
    if check:
        h = _hash(top, [c[0] for c in check])
        out += [("modified", p) for p, sh in check if h[p] != sh]
    return out


def nothing_else(repo, declared, *, ignored):
    """O2. Beyond the declared paths nothing is staged or untracked, and no path at all differs between the index and the working tree
    (modified or deleted, declared or not). ignored is required: "examined" or "not examined". Git: rev-parse --show-toplevel, diff-index --cached
    --no-renames --name-status -z HEAD, diff-files -z, hash-object (no -w), ls-files --others --exclude-standard -z, and when examined ls-files
    --others --ignored --exclude-standard -z. Every untracked file is listed, never only its directory. A declared path that is untracked holds:
    missing staging is O1's to find (R888(d))."""
    if ignored not in IGNORED_VALUES: raise CheckRefused(f"ignored must be one of {IGNORED_VALUES}, not {ignored!r}")
    top = _top(repo)
    dec = {str(p) for p in declared}
    staged = _name_status(top)
    wt = _worktree_changes(top)
    untracked = _z(_git(top, "ls-files", "--others", "--exclude-standard", "-z"))
    ign = _z(_git(top, "ls-files", "--others", "--ignored", "--exclude-standard", "-z")) if ignored == "examined" else []
    diff = [f"staged beyond the declared set: {s} {p}" for s, p in staged if p not in dec]
    diff += [f"working tree differs from the index: {k} {p}" for k, p in wt]
    diff += [f"untracked beyond the declared set: {p}" for p in untracked if p not in dec]
    diff += [f"ignored by git, beyond the declared set: {p}" for p in ign if p not in dec]
    found = [f"staged: {s} {p}" for s, p in staged] + [f"working tree: {k} {p}" for k, p in wt] + [f"untracked: {p}" for p in untracked]
    found += [f"ignored: {p}" for p in ign]
    note = ("ignored files examined: every file git ignores was listed" if ignored == "examined"
            else "ignored files not examined: files git ignores were not looked at")
    return Result("O2 nothing else changed", not diff, tuple(f"at most: {p}" for p in sorted(dec)), tuple(found), tuple(diff), (note,))


def blobs_unchanged(repo, *, files=(), dirs=(), ignored, rev="HEAD"):
    """O3. Each declared file, and every file under each declared directory, has in the index and in the working tree the blob id and the mode
    rev has; a file under a declared directory that rev lacks (in the index, untracked, or ignored when examined) or that is deleted does not hold.
    git status is not used. Git: rev-parse --show-toplevel, ls-tree -r -z --full-tree rev, ls-files -s -z, ls-files --others --exclude-standard
    -z, ls-files --others --ignored --exclude-standard -z when examined, hash-object (no -w). The ignored-files choice is a required argument,
    "examined" or "not examined", and the result says which; a symbolic link, an unmerged path and a declared directory that holds no file at rev
    are refused (R888(d))."""
    if ignored not in IGNORED_VALUES: raise CheckRefused(f"ignored must be one of {IGNORED_VALUES}, not {ignored!r}")
    files, dirs = [str(f) for f in files], [str(d).rstrip("/") for d in dirs]
    if not files and not dirs: raise CheckRefused("nothing declared")
    top = _top(repo)
    under = lambda p: p in files or any(p.startswith(d + "/") for d in dirs)
    head = {}
    for e in _z(_git(top, "ls-tree", "-r", "-z", "--full-tree", rev)):
        meta, path = e.split("\t", 1); m, t, h = meta.split(" ")
        if under(path):
            if t != "blob": raise CheckRefused(f"{path} at {rev} is a {t}, not a blob")
            head[path] = (m, h)
    for d in dirs:
        if not any(p.startswith(d + "/") for p in head): raise CheckRefused(f"the declared directory {d}/ holds no file at {rev}")
    index = {}
    for e in _z(_git(top, "ls-files", "-s", "-z")):
        meta, path = e.split("\t", 1); m, h, stage = meta.split(" ")
        if under(path):
            if stage != "0": raise CheckRefused(f"an unmerged path: {path}")
            index[path] = (m, h)
    others = [p for p in _z(_git(top, "ls-files", "--others", "--exclude-standard", "-z")) if under(p)]
    ign = [p for p in _z(_git(top, "ls-files", "--others", "--ignored", "--exclude-standard", "-z")) if under(p)] if ignored == "examined" else []
    present = [p for p in sorted(head) if os.path.lexists(os.path.join(top, p))]
    wt_mode = {p: _wt_mode(os.path.join(top, p)) for p in present}
    wt_blob = _hash(top, present)
    diff = []
    for f in files:
        if f not in head: diff.append(f"declared file not at {rev}: {f}")
    for p, (m, h) in sorted(head.items()):
        if p not in index: diff.append(f"deleted from the index: {p}")
        elif index[p] != (m, h): diff.append(f"index differs from {rev}: {p} {index[p][0]} {index[p][1]} against {m} {h}")
        if p not in wt_blob: diff.append(f"deleted from the working tree: {p}")
        else:
            if wt_blob[p] != h: diff.append(f"working tree differs from {rev}: {p} blob {wt_blob[p]} against {h}")
            if wt_mode[p] != m: diff.append(f"working tree mode differs from {rev}: {p} {wt_mode[p]} against {m}")
    diff += [f"in the index, not at {rev}: {p}" for p in sorted(set(index) - set(head))]
    diff += [f"untracked, not at {rev}: {p}" for p in others]
    diff += [f"ignored by git, not at {rev}: {p}" for p in ign]
    note = ("ignored files examined under the declared directories" if ignored == "examined"
            else "ignored files not examined: files git ignores under the declared directories were not looked at")
    return Result("O3 unchanged by blob id", not diff, (f"{len(head)} files at {rev}: index and working tree with {rev}'s blob id and mode",),
                  (f"{len(index)} in the index, {len(wt_blob)} in the working tree, {len(others)} untracked, {len(ign)} ignored",),
                  tuple(diff), (note,))


# -- O4 to O7: no command is run, no file is opened, nothing is written
def _same_type(old, new):
    if type(old) is not type(new) or not isinstance(old, (bytes, str)): raise CheckRefused("old and new must both be bytes or both be str")


def appended(old, new):
    """O4(a). The old bytes are the start of the new; the appended bytes are the value. An old text that does not end in a newline and is
    continued on its last line does not hold; one that the new text ends with a newline before its own lines holds (R888(d))."""
    _same_type(old, new)
    nl = b"\n" if isinstance(old, bytes) else "\n"
    if not new.startswith(old):
        k = next((i for i in range(min(len(old), len(new))) if old[i:i + 1] != new[i:i + 1]), min(len(old), len(new)))
        line = old[:k].count(nl) + 1
        return Result("O4 append-only", False, ("the old text, whole, then the appended text",), (f"{len(new)} B new, {len(old)} B old",),
                      (f"the old text is not the start of the new: first difference at byte {k}, line {line}",))
    app = new[len(old):]
    if old and not old.endswith(nl) and app and not app.startswith(nl):
        return Result("O4 append-only", False, ("the old text, whole, then the appended text",), (f"appended {app[:40]!r}",),
                      ("the old text does not end in a newline, and the new text continues its last line",), value=app)
    return Result("O4 append-only", True, ("the old text, whole, then the appended text",), (f"appended {len(app)} B, {app.count(nl)} newlines",),
                  (), (() if app else ("nothing appended",)), value=app)


def _lines(t):
    nl = b"\n" if isinstance(t, bytes) else "\n"
    parts = t.split(nl)
    out = [p + nl for p in parts[:-1]]
    if parts[-1]: out.append(parts[-1])
    return out


def inserted(old, new, n):
    """O4(b). The new text is the old with one run of n whole lines put in and nothing else changed. The value is every place it can be, as
    (lines put in, the line before or None, the line after or None, index): where equal neighbours allow more than one place, all are given."""
    _same_type(old, new)
    if not isinstance(n, int) or isinstance(n, bool) or n < 1: raise CheckRefused(f"the number of lines must be an int of at least 1, not {n!r}")
    a, b = _lines(old), _lines(new)
    exp = (f"the old text's {len(a)} lines with one run of {n} lines put in",)
    if len(b) != len(a) + n:
        return Result("O4 insertion", False, exp, (f"{len(b)} lines",), (f"{len(b) - len(a)} lines more than the old text, not {n}",))
    p = 0
    while p < len(a) and a[p] == b[p]: p += 1
    s = 0
    while s < len(a) and a[len(a) - 1 - s] == b[len(b) - 1 - s]: s += 1
    places = [(tuple(b[k:k + n]), a[k - 1] if k else None, a[k] if k < len(a) else None, k) for k in range(max(0, len(a) - s), min(p, len(a)) + 1)]
    if not places:
        return Result("O4 insertion", False, exp, (f"{len(b)} lines; the same first {p} and last {s}",),
                      ("no single run of whole lines makes the new text from the old",))
    return Result("O4 insertion", True, exp, tuple(f"put in after line {k} (before {bf!r}, after {af!r}): {len(r)} lines" for r, bf, af, k in places),
                  (), ((f"{len(places)} places give the same new text",) if len(places) > 1 else ()), value=places)


def _cells(line):
    """a table row's cells: the line starts with '|'; a pipe written '\\|' is not a cell's end (R656(b)); None if not a row"""
    if not line.startswith("|"): return None
    cells, cur, i, body = [], "", 1, line.rstrip()
    while i < len(body):
        c = body[i]
        if c == "\\" and body[i + 1:i + 2] == "|": cur += "\\|"; i += 2; continue
        if c == "|": cells.append(cur.strip()); cur = ""; i += 1; continue
        cur += c; i += 1
    if cur.strip(): cells.append(cur.strip())
    return cells


def _is_kind(line, kind):
    if kind[0] == "start": return line.startswith(kind[1])
    if kind[0] == "line": return line == kind[1]
    c = _cells(line)
    return c is not None and len(c) == kind[2] and c[0].startswith(kind[1])


def _check_kind(kind):
    ok = (isinstance(kind, tuple) and ((len(kind) == 2 and kind[0] in ("start", "line") and isinstance(kind[1], str) and kind[1])
          or (len(kind) == 3 and kind[0] == "row" and isinstance(kind[1], str) and kind[1] and isinstance(kind[2], int) and kind[2] > 0)))
    if not ok: raise CheckRefused(f"a kind must be ('start', s), ('line', s) or ('row', first-cell start, cells), not {kind!r}")


def kind_count(old, new, kind, change):
    """O5. Lines of a declared kind counted in the old text and the new (split on "\\n" only); holds when new less old equals the declared change.
    The value is (old count, new count)."""
    _check_kind(kind)
    if not (isinstance(old, str) and isinstance(new, str)): raise CheckRefused("old and new must be str")
    if not isinstance(change, int) or isinstance(change, bool): raise CheckRefused(f"the change must be an int, not {change!r}")
    co = sum(1 for l in old.split("\n") if _is_kind(l, kind)); cn = sum(1 for l in new.split("\n") if _is_kind(l, kind))
    return Result("O5 lines of a kind", cn - co == change, (f"{kind!r}: new less old = {change}",), (f"old {co}, new {cn}: {cn - co}",),
                  (() if cn - co == change else (f"{cn - co - change:+d} against the declared change",)), value=(co, cn))


def find_row(text, first_cell, cells=None):
    """O6. The one table row whose whole first cell is first_cell (and, where declared, whose number of cells is cells); its text is the
    value. Found other than once: refused with the number found. A line number is never how the row is known."""
    if not isinstance(text, str) or not isinstance(first_cell, str) or not first_cell: raise CheckRefused("text and a non-empty first cell, as str")
    if cells is not None and (not isinstance(cells, int) or cells < 1): raise CheckRefused(f"cells must be a positive int, not {cells!r}")
    hits = [l for l in text.split("\n") if (c := _cells(l)) is not None and c and c[0] == first_cell and (cells is None or len(c) == cells)]
    if len(hits) != 1:
        raise CheckRefused(f"{len(hits)} rows with the first cell {first_cell!r}{'' if cells is None else f' and {cells} cells'}; exactly one is needed")
    return Result("O6 row by content", True, (f"one row, first cell {first_cell!r}" + ("" if cells is None else f", {cells} cells"),),
                  (hits[0],), (), value=hits[0])


def labelled_value(text, label, sep):
    """O7. The one line that starts with the whole label followed by the separator; the rest of that line, less its end, is the value.
    Not exactly one such line, or an empty value: refused."""
    if not all(isinstance(x, str) for x in (text, label, sep)) or not label or not sep: raise CheckRefused("text, a non-empty label and separator, as str")
    lead = label + sep
    hits = [l for l in text.split("\n") if l.startswith(lead)]
    if len(hits) != 1: raise CheckRefused(f"{len(hits)} lines start with {lead!r}; exactly one is needed")
    v = hits[0][len(lead):].rstrip("\r")
    if not v: raise CheckRefused(f"the line {hits[0]!r} carries an empty value")
    return Result("O7 labelled value", True, (f"one line starting {lead!r}",), (hits[0],), (), value=v)


# -- O8: a scan with an explicit boundary rule; it runs no command, and opens one file only: a held list it is given
def _bound(c, rule):
    """is the character c (None at the text's ends) a boundary under the rule"""
    if c is None or rule == "none": return True
    if rule == "alnum": return not c.isalnum()
    return not (c.isalnum() or c in "._-~")                       # components: a path component's own characters are not boundaries


def _find(text, needle, rule):
    out, i = [], text.find(needle)
    while i >= 0:
        before = text[i - 1] if i else None; after = text[i + len(needle)] if i + len(needle) < len(text) else None
        if _bound(before, rule) and _bound(after, rule): out.append(i)
        i = text.find(needle, i + 1)
    return out


def _path_hits(path, needle):
    """components: the needle's components are a run of the path's components"""
    pc, nc = path.split("/"), needle.split("/")
    return [k for k in range(len(pc) - len(nc) + 1) if pc[k:k + len(nc)] == nc]


def _self_proof(needles, rule):
    for n in needles:
        if "\0" in n: raise CheckRefused(f"a needle holding a NUL: {n!r}")
        if _find("\0" + n + "\0", n, rule) != [1]: raise CheckRefused(f"self-proof failed: the planted needle {n!r} was not found under rule {rule}")
        if rule != "none" and _find(f"a{n}a", n, rule): raise CheckRefused(f"self-proof failed: {n!r} found inside 'a…a' under rule {rule}")


def scan(needles, rule, *, texts=None, paths=None):
    """O8. Each needle sought in each text given (a dict of name to str) and each path given, under the boundary rule, which is required:
    "none"; "alnum" (no letter or digit beside: an underscore, a hyphen, a dot, a slash and the text's ends are boundaries, R882); or
    "components" (whole path components: evidence-engine does not match evidence-engine-x; in a path list the needle's components must be a run of
    the path's; a dot, an underscore, a hyphen and a tilde are a component's own characters, not boundaries, R888(d)). Holds when nothing is found; every hit is the value, with where it is. Before it answers it proves itself on a control text with
    each needle planted, which it must find, else it refuses. An empty needle is refused."""
    if rule not in RULES: raise CheckRefused(f"the boundary rule must be one of {RULES}, not {rule!r}")
    needles = list(needles)
    if not needles or any(not isinstance(n, str) or not n for n in needles): raise CheckRefused("every needle must be a non-empty str")
    if texts is None and paths is None: raise CheckRefused("nothing to scan: give texts or paths")
    _self_proof(needles, rule)
    hits = []
    for name, t in (texts or {}).items():
        if not isinstance(t, str): raise CheckRefused(f"text {name!r} is not str")
        for n in needles:
            for i in _find(t, n, rule):
                ln = t.count("\n", 0, i) + 1; col = i - (t.rfind("\n", 0, i) + 1) + 1
                hits.append((name, n, f"line {ln}, column {col}"))
    for p in (paths or []):
        for n in needles:
            if (_path_hits(p, n) if rule == "components" else _find(p, n, rule)):
                hits.append(("path list", n, p))
    return Result("O8 scan", not hits, (f"none of {len(needles)} needles, rule {rule}",),
                  (f"{len(texts or {})} texts, {len(paths or [])} paths scanned",), tuple(f"{a}: {b!r} at {c}" for a, b, c in hits),
                  ("self-proof: each needle planted in a control text and found",), value=hits)


def held_paths(list_path):
    """The paths of a held-files list in the record's row form ("ruling | path | sha256 | bytes | lines"; lines starting '#' and empty lines
    skipped). It opens the list and nothing else: no listed path is opened, listed or hashed. A row of another form is refused."""
    with open(list_path, encoding="utf-8") as f:
        text = f.read()
    out = []
    for k, l in enumerate(text.split("\n"), 1):
        if not l.strip() or l.startswith("#"): continue
        c = [x.strip() for x in l.split(" | ")]
        if len(c) != 5 or not c[1] or not (len(c[2]) == 64 and all(ch in "0123456789abcdef" for ch in c[2])) or not c[3].isdigit() or not c[4].isdigit():
            raise CheckRefused(f"line {k} of the held list is not of the row form ruling | path | sha256 | bytes | lines")
        out.append(c[1])
    if not out: raise CheckRefused("the held list holds no row")
    return tuple(out)


def scan_held(list_path, rule, *, texts=None, paths=None):
    """O8 for the held files: the list's paths, read by held_paths, used as needles against the texts and paths given."""
    return scan(held_paths(list_path), rule, texts=texts, paths=paths)

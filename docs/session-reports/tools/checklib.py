#!/usr/bin/env python3
"""Tested check operations (R878(b)). Step 1 holds one operation, the diff reader; checklib_controls.py is its controls.

read_diff(text) takes the text of a unified diff as git diff or git show prints it, whole (any context width, one file or several, with whatever git
prints before the first file), and returns, for each file in order, a FileDiff: its path, its removed lines and its added lines, in order, each the
line's own text without its sign.

What a line is, is decided by the counts in its hunk header ("@@ -a,b +c,d @@": b lines of the old side and d of the new follow), never by a line's
leading characters alone and never by taking headers out by their look. "\\ No newline at end of file" is not a line of the file. The text is split on
"\\n" only (str.splitlines would also split a line at a form feed or a line separator inside it).

It refuses, by raising DiffRefused with its reason, what it cannot read exactly: a binary patch; a combined diff; a hunk with fewer or more lines than
its header says; a quoted path it cannot decode. It never returns a partial reading. It runs no command, opens no file, writes nothing and imports only
the standard library; every per-use value comes from its arguments (R742(b)).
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

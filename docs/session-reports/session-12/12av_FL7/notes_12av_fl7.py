"""12av-FL7 item 0, 2b (R908(b), (d); R907(c); R906(b)): the six row notes, made from 12au_FL7/notes_12au_fl7.py.
The texts are read from the brief file beside this program, never retyped; the row commits (R2) are checked against the git log and the notes. Each note
is appended to its row's last cell: the one plan line that begins "| <id> |" and has more than two cells (B4), found at run time; nothing else in the row
changed. No row is added.
usage, repo root: python3 -I -B notes_12av_fl7.py <date> <notes out> [--apply]"""
import re, subprocess, sys
from pathlib import Path
DATE, OUT = sys.argv[1], sys.argv[2]; P = "docs/plan/ENGINE_REFACTOR_PLAN.md"
B = (Path(__file__).resolve().parent / "brief_12av_FL7.md").read_text(encoding="utf-8").split("\n")
def between(name, start):
    b = f"        ----- BEGIN {name} -----"; assert B.count(b) == 1, name
    i = B.index(b); assert B[i + 2] == f"        ----- END {name} -----" and B[i + 1].startswith("        " + start), name
    return B[i + 1][8:]
r2 = " ".join(l.strip() for l in B[next(k for k, l in enumerate(B) if l.startswith("    R2. ")):next(k for k, l in enumerate(B) if l.startswith("    R3. "))])
COMMIT = {m[1]: re.findall(r"[0-9a-f]{40}", m[2]) for m in re.finditer(r"(INT-[a-z]+12-\d+)(.*?)(?=INT-|$)", r2)}
CLOSE, OPEN = ("INT-j12-9", "INT-i12-17"), ("INT-j12-10", "INT-j12-7", "INT-j12-8", "INT-i12-77")
assert [(i, len(h)) for i, h in COMMIT.items()] == [("INT-j12-9", 3), ("INT-i12-17", 3), ("INT-j12-10", 2)], COMMIT
notes = {i: between(f"the closing note of {i}", "*Note <date> (") for i in CLOSE} | {i: between(f"the dated note of {i}", "*Note <date> (") for i in OPEN}
notes = {i: n.replace("<date>", DATE) for i, n in notes.items()}
for i, hs in COMMIT.items():
    for h in hs:
        s = subprocess.run(["git", "log", "-1", "--format=%s", h], capture_output=True, text=True, check=True).stdout; assert i in s and f"`{h}`" in notes[i], (i, h, s)
assert len(notes) == 6 and [i for i, n in notes.items() if "**CLOSED**" in n] == list(CLOSE) and not any("|" in n or "<" in n for n in notes.values())
L = open(P, encoding="utf-8", newline="").read().split("\n"); cells = lambda l: len(re.split(r"(?<!\\)\|", l)) - 2; at = {}
for i in notes:
    k = [k for k, l in enumerate(L) if l.startswith(f"| {i} |") and cells(l) > 2]; assert len(k) == 1 and L[k[0]].endswith(" |") and "**CLOSED**" not in L[k[0]], (i, k)
    at[i] = k[0]
open(OUT, "x", encoding="utf-8").write("".join(f"{i}\t{at[i] + 1}\t{n}\n" for i, n in notes.items()))
for i, n in notes.items(): print(f"{i} (line {at[i] + 1}): {n}")
if "--apply" in sys.argv:
    for i, n in notes.items(): L[at[i]] = L[at[i]][:-2] + " " + n + " |"
    open(P, "w", encoding="utf-8", newline="").write("\n".join(L)); print(f"applied {len(notes)} notes to {P}")

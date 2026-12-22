"""12at-FL7 item 0, 2b (R897(b) to (d)): the twenty-one row notes, made from 12ap_U42/notes_u42.py. The note texts and the row commits (R3) are read from
the brief file beside this program, never retyped; a row commit is checked against the git log. Each note is appended to its row's last cell: the one plan
line that begins "| <id> |" and has more than two cells (B4), found at run time; nothing else in the row changed.
usage, repo root: python3 -I -B notes_12at_fl7.py <date> <notes out> [--apply]"""
import re, subprocess, sys
from pathlib import Path
DATE, OUT = sys.argv[1], sys.argv[2]; P = "docs/plan/ENGINE_REFACTOR_PLAN.md"
B = (Path(__file__).resolve().parent / "brief_12at_FL7.md").read_text(encoding="utf-8").split("\n")
def between(name):
    i = B.index(f"        ----- BEGIN {name} -----"); assert B[i + 2] == f"        ----- END {name} -----" and B[i + 1].startswith("        *Note <date> ")
    return B[i + 1][8:].replace("<date>", DATE)
r3 = " ".join(B[next(k for k, l in enumerate(B) if l.startswith("    R3. ")):next(k for k, l in enumerate(B) if l.startswith("    R4. "))])
COMMIT = dict(re.findall(r"((?:A|HK|INT)-[\w-]+)\s+([0-9a-f]{40})", r3)); assert len(COMMIT) == 18, COMMIT
for i, h in COMMIT.items():
    s = subprocess.run(["git", "log", "-1", "--format=%s", h], capture_output=True, text=True, check=True).stdout; assert f": {i} — " in s, (i, s)
notes = {i: between("the closing note of a package row").replace("<commit>", h) for i, h in COMMIT.items() if i != "HK-ARCH"}
notes |= {i: between("the closing note of an already-met row") for i in ("A-9", "I20")}
notes |= {i: between(f"the dated note of {i}") for i in ("HK-ARCH", "A-5")}
assert len(notes) == 21 and sum("**CLOSED**" in n for n in notes.values()) == 19 and not any("|" in n or "<" in n for n in notes.values())
L = open(P, encoding="utf-8", newline="").read().split("\n"); cells = lambda l: len(re.split(r"(?<!\\)\|", l)) - 2; at = {}
for i in notes:
    k = [k for k, l in enumerate(L) if l.startswith(f"| {i} |") and cells(l) > 2]; assert len(k) == 1 and L[k[0]].endswith(" |") and "**CLOSED**" not in L[k[0]], (i, k)
    at[i] = k[0]
open(OUT, "x", encoding="utf-8").write("".join(f"{i}\t{at[i] + 1}\t{n}\n" for i, n in notes.items()))
for i, n in notes.items(): print(f"{i} (line {at[i] + 1}): {n}")
if "--apply" in sys.argv:
    for i, n in notes.items(): L[at[i]] = L[at[i]][:-2] + " " + n + " |"
    open(P, "w", encoding="utf-8", newline="").write("\n".join(L)); print(f"applied {len(notes)} notes to {P}")

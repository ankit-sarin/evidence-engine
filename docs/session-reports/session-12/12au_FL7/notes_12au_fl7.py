"""12au-FL7 item 0, 2b and 2c (R902(b), (c); R901(d)): the eight row notes and the two retention-ledger rows, made from 12at_FL7/notes_12at_fl7.py.
The texts are read from the brief file beside this program, never retyped; the row commits (R2) are checked against the git log and the notes. Each note
is appended to its row's last cell: the one plan line that begins "| <id> |" and has more than two cells (B4), found at run time; nothing else in the row
changed. The two rows go straight after the retention ledger's last row (R3), the empty line after it kept.
usage, repo root: python3 -I -B notes_12au_fl7.py <date> <notes out> [--apply]"""
import re, subprocess, sys
from pathlib import Path
DATE, OUT = sys.argv[1], sys.argv[2]; P = "docs/plan/ENGINE_REFACTOR_PLAN.md"
B = (Path(__file__).resolve().parent / "brief_12au_FL7.md").read_text(encoding="utf-8").split("\n")
def between(name, start):
    b = f"        ----- BEGIN {name} -----"; assert B.count(b) == 1, name
    i = B.index(b); assert B[i + 2] == f"        ----- END {name} -----" and B[i + 1].startswith("        " + start), name
    return B[i + 1][8:]
r2 = " ".join(l.strip() for l in B[next(k for k, l in enumerate(B) if l.startswith("    R2. ")):next(k for k, l in enumerate(B) if l.startswith("    R3. "))])
COMMIT = {i: (t, f) for i, t, f in re.findall(r"((?:HK|INT)-[\w-]+) ([0-9a-f]{40}) and ([0-9a-f]{40})", r2)}
CLOSE, OPEN = ("HK-12C", "INT-m12-5", "INT-p12-1", "INT-ad12-3"), ("C38", "B12", "INT-m12-3", "HK-ARCH"); assert tuple(COMMIT) == CLOSE, COMMIT
notes = {i: between(f"the closing note of {i}", "*Note <date> (") for i in CLOSE} | {i: between(f"the dated note of {i}", "*Note <date> (") for i in OPEN}
notes = {i: n.replace("<date>", DATE) for i, n in notes.items()}
for i, hs in COMMIT.items():
    for h in hs:
        s = subprocess.run(["git", "log", "-1", "--format=%s", h], capture_output=True, text=True, check=True).stdout; assert i in s and f"`{h}`" in notes[i], (i, h, s)
assert len(notes) == 8 and [i for i, n in notes.items() if "**CLOSED**" in n] == list(CLOSE) and not any("|" in n or "<" in n for n in notes.values())
L = open(P, encoding="utf-8", newline="").read().split("\n"); cells = lambda l: len(re.split(r"(?<!\\)\|", l)) - 2; at = {}
rows = [between(f"the retention row of {n}", "| `analysis/eval/" + n) for n in ("run_local_ab.py", "smoke_regression01.py")]; assert [cells(r) for r in rows] == [3, 3]
for i in notes:
    k = [k for k, l in enumerate(L) if l.startswith(f"| {i} |") and cells(l) > 2]; assert len(k) == 1 and L[k[0]].endswith(" |") and "**CLOSED**" not in L[k[0]], (i, k)
    at[i] = k[0]
r = [k for k, l in enumerate(L) if l.startswith("| `scripts/backfill_cloud_spans.py` and its 1 generated test case")]; assert len(r) == 1 and L[r[0] + 1] == "" and cells(L[r[0]]) == 3, r
open(OUT, "x", encoding="utf-8").write("".join(f"{i}\t{at[i] + 1}\t{n}\n" for i, n in notes.items()) + "".join(f"retention row {j}\t{r[0] + 1 + j}\t{t}\n" for j, t in enumerate(rows, 1)))
for i, n in notes.items(): print(f"{i} (line {at[i] + 1}): {n}")
for j, t in enumerate(rows, 1): print(f"retention row {j} (new line {r[0] + 1 + j}): {t}")
if "--apply" in sys.argv:
    for i, n in notes.items(): L[at[i]] = L[at[i]][:-2] + " " + n + " |"
    L[r[0] + 1:r[0] + 1] = rows
    open(P, "w", encoding="utf-8", newline="").write("\n".join(L)); print(f"applied {len(notes)} notes and {len(rows)} rows to {P}")

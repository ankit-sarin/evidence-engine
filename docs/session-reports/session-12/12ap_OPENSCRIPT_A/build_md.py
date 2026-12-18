"""12ap-OPENSCRIPT-A 2f: fills every command block of the read-out with its command's output, run from the repository root on the committed paths.
A command block is a fence opened by the line ```cmd, whose next line is "$ <command>"; everything after that line up to the closing fence is replaced
by the command's stdout (stderr refused: a command that writes to stderr or exits nonzero = exit 1, the file not written). Idempotent: run on its own
output it rewrites the same bytes. usage, repo root: python3 -I -B build_md.py <read-out .md> [--check]  (--check: exit 1 if any block would change)"""
import subprocess, sys
p = sys.argv[1]; check = "--check" in sys.argv
L = open(p, encoding="utf-8").read().split("\n"); out = []; i = 0; changed = 0; n = 0
while i < len(L):
    out.append(L[i])
    if L[i] == "```cmd":
        cmd = L[i + 1]; assert cmd.startswith("$ "), cmd; out.append(cmd)
        j = i + 2
        while L[j] != "```": j += 1
        r = subprocess.run(["bash", "-c", cmd[2:]], capture_output=True, text=True)
        if r.returncode or r.stderr: print(f"REFUSED: {cmd}\n rc {r.returncode} stderr {r.stderr[:300]}"); sys.exit(1)
        new = r.stdout.rstrip("\n").split("\n") if r.stdout.strip() else []
        changed += new != L[i + 2:j]; n += 1
        out += new; out.append("```"); i = j + 1; continue
    i += 1
print(f"{n} command blocks; {changed} changed")
if check: sys.exit(1 if changed else 0)
open(p, "w", encoding="utf-8").write("\n".join(out))

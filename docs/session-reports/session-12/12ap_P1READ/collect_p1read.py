"""12ap-P1READ 2c: each read's batches, each re-checked by validate_p1read.py (0 problems or a refusal), into one table per read.
usage, repo root: python3 -I -B collect_p1read.py <work dir> <validator> <out dir>"""
import os, subprocess, sys
W, V, O = sys.argv[1:4]
for read in ("first", "second"):
    rows = []
    for b in "ABCD":
        d = os.path.join(W, f"{read}_{b}"); t = os.path.join(d, "read.tsv")
        r = subprocess.run([sys.executable, "-I", "-B", V, f"{d}/input.json", f"{d}/output.jsonl", "--tsv", t], capture_output=True, text=True)
        print(f"{read}_{b}: {r.stdout.strip().splitlines()[-1]}")
        if r.returncode: sys.exit(f"REFUSED: {read}_{b} has problems:\n{r.stdout}")
        L = open(t, encoding="utf-8").read().rstrip("\n").split("\n"); hdr = L[0]; rows += L[1:]
    open(os.path.join(O, f"verdicts_{read}_12ap_p1read.tsv"), "w", encoding="utf-8").write(hdr + "\n" + "\n".join(rows) + "\n")
    print(f"{read}: {len(rows)} rows")

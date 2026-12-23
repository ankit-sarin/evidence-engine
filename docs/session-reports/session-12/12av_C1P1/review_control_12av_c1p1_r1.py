#!/usr/bin/env python3
"""12av-C1P1-R1 step 4c: R902(d)'s second control as R907(b) reads it, on the reviewer's own words. A row stays only if its "Fix:" line begins yes, its
"Test:" line begins yes and its "Doubts:" line is none; "Else:" and "Observations:" take no row off. A row or label lacking = taken off.
usage: review_control_12av_c1p1_r1.py <review>      controls on planted answers: --controls"""
import re, sys
ROWS, LABELS = ["INT-j12-9", "INT-i12-17"], ("Fix", "Test", "Else", "Doubts", "Observations")


def judge(text):
    got, cur = {r: {} for r in ROWS}, None
    for l in text.split("\n"):
        m = re.match(r"#*\s*(INT-\S+)\s*$", l)
        if m: cur = m.group(1); continue
        m = re.match(rf"({'|'.join(LABELS)}):\s*(.*)$", l)
        if m and cur in got:
            assert m.group(1) not in got[cur], (cur, m.group(1)); got[cur][m.group(1)] = m.group(2).strip()
    out = {}
    for r in ROWS:
        g = got[r]; lack = [k for k in LABELS if k not in g]
        f, t = (bool(re.match(r"yes\b", g.get(k, ""), re.I)) for k in ("Fix", "Test")); d = bool(re.fullmatch(r"none\.?", g.get("Doubts", ""), re.I))
        out[r] = (not lack and f and t and d, f"labels missing {lack}; Fix yes {f}; Test yes {t}; Doubts none {d}")
    return out


if __name__ == "__main__":
    if sys.argv[1] == "--controls":
        good = "\n".join(f"## {r}\nFix: yes. a\nTest: yes. b\nElse: nothing\nDoubts: none\nObservations: 1. x" for r in ROWS)
        cases = {"as it should be": good, "a doubt stated": good.replace("Doubts: none", "Doubts: 1. y", 1), "a label lacking": good.replace("Doubts: none\n", "", 1),
                 "a test partly": good.replace("Test: yes", "Test: partly", 1), "a row lacking": good.split("\n## ")[0]}
        for n, t in cases.items(): print(f"CONTROL {n}: stays {[v[0] for v in judge(t).values()]}")
    else:
        for r, (ok, why) in judge(open(sys.argv[1], encoding="utf-8").read()).items(): print(f"{r}: {why} -> {'STAYS' if ok else 'TAKEN OFF'}")

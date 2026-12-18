"""12ap-P1READ 2b: the clauses 12ap_SORT/12ap_SORT.md §2 quotes for a package's close, found again in the plan at HEAD with their places (whitespace-normalised,
words verbatim, R756(b)); no new reading of them. R753(d)(ii), which §2 cites from §1, is found by its own words. usage, repo root: python3 -I -B closes_p1read.py"""
import re
N = lambda s: re.sub(r"\s+", " ", s).strip()
md = open("docs/session-reports/session-12/12ap_SORT/12ap_SORT.md", encoding="utf-8").read()
sec = md[md.index("### What the record says a package close"):md.index("### Each row of P1")]
plan = open("docs/plan/ENGINE_REFACTOR_PLAN.md", encoding="utf-8").read().split("\n")
def find(q):
    q = N(q); hits = []
    for i in range(len(plan)):
        if q.split(" ")[0] not in plan[i]: continue
        acc = ""
        for j in range(i, min(i + 40, len(plan))):
            acc = N(acc + " " + plan[j])
            if q in acc: hits.append((i + 1, j + 1)); break
            if len(acc) > len(q) + 2000: break
    return sorted(set(h for h in hits if not any(o != h and h[0] <= o[0] and o[1] <= h[1] for o in hits)))   # the innermost spans
quotes = [(m.group(1), m.group(2)) for m in re.finditer(r'^- `plan`:([\d–]+)(?:, row [^:]+)?: "(.*)"$', sec, re.M)]
quotes.append(("§1", "(ii) a closed pre-tag row is counted on the list until P1 closes"))
for was, q in quotes:
    h = find(q)
    print(f"sort's place {was} -> at HEAD {', '.join(f'{a}' if a == b else f'{a}–{b}' for a, b in h) or 'NOT FOUND'}: \"{q}\"")
print(f"clauses: {len(quotes)}; found {sum(1 for w, q in quotes if find(q))}")

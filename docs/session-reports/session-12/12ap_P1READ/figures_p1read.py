"""12ap-P1READ 2e: the read-out's computed figures from the committed tables. P1 rows by verdict of record and by class; the CLOSABLE rows with their test ids
(both reads'); the OWED rows with what is owed (both reads'); the other verdicts listed; E2's reading from rows_12ap_p1read.tsv (the sort's columns) set beside
the verdicts; the agreement of the two reads; the noticed notes; the six P7 rows' T3 answers whole. usage, repo root: python3 -I -B figures_p1read.py <rows tsv> <verdicts tsv>"""
import csv, re, sys
from collections import Counter
rd = lambda p: list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
R = {r["id"]: r for r in rd(sys.argv[1])}; V = rd(sys.argv[2]); P1 = [v for v in V if v["kind"] == "P1"]
print(f"P1 OPEN rows read: {len(P1)}; P7 pin rows read: {len(V) - len(P1)}")
c = Counter(v["verdict_of_record"] for v in P1); print("by verdict of record:", dict(sorted(c.items())))
print("by verdict and class:", dict(sorted(Counter((v["verdict_of_record"], v["class"]) for v in P1).items())))
print(f"the two reads agree on {sum(v['first'] == v['second'] for v in P1)} of {len(P1)} P1 rows")
print("first read by verdict:", dict(sorted(Counter(v["first"] for v in P1).items())), "; second:", dict(sorted(Counter(v["second"] for v in P1).items())))
tid = lambda s: sorted(set(re.findall(r"(tests/\S+?) @ ", s)))
print("\nCLOSABLE, with test ids (first | second):")
for v in P1:
    if v["verdict_of_record"] == "CLOSABLE": print(f"  {v['id']} (class {v['class']}, {v['unit_or_package']}): {tid(v['tests_or_holds_first'])} | {tid(v['tests_or_holds_second'])}")
cl = [v for v in P1 if v["verdict_of_record"] == "CLOSABLE"]; same = [v["id"] for v in cl if tid(v["tests_or_holds_first"]) == tid(v["tests_or_holds_second"])]
print(f"CLOSABLE rows whose two reads name the same test ids: {len(same)} of {len(cl)}; partly different: {[v['id'] for v in cl if v['id'] not in same]}")
print("\nOWED, what is owed (first | second):")
for v in P1:
    if v["verdict_of_record"] == "OWED": print(f"  {v['id']}: {v['owed_first']} | {v['owed_second']}")
for k in ("NO-TEST", "STILL-OPEN", "UNSURE", "DIFFER"):
    print(f"\n{k}:"); [print(f"  {v['id']} (class {v['class']}): {v['first']} / {v['second']}") for v in P1 if v["verdict_of_record"] == k]
print("\nE2's reading (the sort's columns, rows_12ap_p1read.tsv):")
allc = [i for i, r in R.items() if r["kind"] == "P1" and re.fullmatch(r"(\d+) of \1", r["collected_by_the_gate_of_record"])]
notc = [i for i, r in R.items() if r["kind"] == "P1" and r["named_but_not_collected"] not in ("-", "")]
owed = [i for i, r in R.items() if r["kind"] == "P1" and not r["still_owed_by_its_own_words"].startswith("nothing")]
print(f"  named tests all collected: {len(allc)} (E2: 30); a named test not collected: {notc} (E2: A-11, INT-l12-12, INT-l12-18); owed by their own words: {owed} (E2: B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2, INT-w12-1)")
vr = {v["id"]: v["verdict_of_record"] for v in P1}
print(f"  their verdicts of record: not collected {[(i, vr[i]) for i in notc]}; owed {[(i, vr[i]) for i in owed]}")
print("\nnoticed (first | second), not acted on (R509):")
for v in V:
    if v["noticed_first"] not in ("-", "") or v["noticed_second"] not in ("-", ""): print(f"  {v['id']}: {v['noticed_first']} | {v['noticed_second']}")
print("\nthe six P7 pin rows, T3's answers whole (first, then second; nothing decided):")
for v in V:
    if v["kind"] == "P1": continue
    print(f"\n  {v['id']} (class {v['class']}, {v['unit_or_package']}): {v['verdict_of_record']}")
    for read, s, h, rec in (("first", v["code_or_sends_first"], v["tests_or_holds_first"], v["record_first"]), ("second", v["code_or_sends_second"], v["tests_or_holds_second"], v["record_second"])):
        print(f"    {read}: sends {s}\n    {read}: holds {h}\n    {read}: record {rec}")

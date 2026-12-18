"""12ap-TRACE 2d (lanes_12ap_trace.py): the join. Reads rows_12ap_sort.tsv (12ap_SORT/), reach_12ap_trace.tsv and the two reads of 2c; writes the two
targets tables and lanes_12ap_trace.tsv, one line per row of rows_12ap_sort.tsv under one header line; then prints the figures of "The blocking answers".
T5, the lane of record: SLOW when any of (L1) its package is P6; (L2) either read of the sort answered yes or unknown to s1 or s4; (L3) a BEHAVIOUR target is
REACHED from any seed; (L4) any target lies in a SCHEMA class; (L5) a target does not resolve to a def (or a file's <module> line) of the reach table and lies
under engine/, scripts/ or analysis/; (L6) either read of 2c answers UNKNOWN. Otherwise FAST. A FAST row with a WORDING target that is REACHED is
WORDING-ON-PATH. Rows the sort did not read (P1, CLOSED, SET ASIDE) carry no lane.
The estimate's rule (R867(e), decision 1's C, as the brief's 2d words it): SLOW if the sort's narrow lane is SLOW, or its package is P6, or its first read has
run7_executes_narrow or run7_reads_narrow other than "no", "NO-BY-CENSUS" or "NO CODE" and test_possible "yes", or it is one of eleven named rows.
Its main_local column is a sensitivity reading and enters no lane: L3-without-main-guards where a BEHAVIOUR target stays REACHED when no file's
`if __name__ == "__main__":` block but the seed's is followed and the name main resolves within its own file (reach_12ap_trace.tsv's last column).
Refuses to write lanes_12ap_trace.tsv if an id is missing or repeated, a required cell is empty, or its counts by package and class differ from the sort's.
usage, from the repository root:
  lanes_12ap_trace.py join <rows_12ap_sort.tsv> <reach.tsv> <reads dir> <out dir>    (reads dir holds first_<X>/ and second_<X>/ with output.jsonl)
  lanes_12ap_trace.py report <lanes_12ap_trace.tsv>                                   (the figures, from the committed table alone)"""
import csv, glob, json, os, sys
from collections import Counter, defaultdict
NAMED = ("A-6", "A14", "B-F13", "C48", "INT-i12-20", "INT-i12-22", "INT-i12-35", "INT-i12-48", "INT-j12-29", "INT-j12-30", "J8")
ROOTS = ("engine/", "scripts/", "analysis/")
SEEDS = ("PATH", "RESCREEN", "MEASURE")
tsv = lambda p: list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
clean = lambda x: " ".join(str(x).replace("\t", " ").split())
HEAD = ["id", "class", "package", "state", "read", "targets_first", "targets_second", "lane", "slow_because", "wording_on_path", "lane_first_alone",
        "lane_second_alone", "slow_only_by_L6", "main_local", "sort_lane_narrow", "sort_lane_wide", "estimate_lane", "estimate_because", "unit_key", "noticed"]


def reads(d, who):
    out = {}
    for f in sorted(glob.glob(os.path.join(d, f"{who}_*", "output.jsonl"))):
        for l in open(f, encoding="utf-8"):
            if l.strip():
                o = json.loads(l)
                if o["id"] in out: raise SystemExit(f"REFUSED: {o['id']} read twice in the {who} read")
                out[o["id"]] = o
    return out


def resolve(t, R):
    p, q = t.split("::", 1)
    return R.get((p, q))


def judge(o, R):
    """one read's L3 to L6, its targets as cells, and the WORDING targets that are REACHED"""
    L, cells, wop = set(), [], []
    tg = o["targets"]
    if tg == "UNKNOWN": return {"L6"}, [f"UNKNOWN: {o.get('why', '')}"], wop
    if tg == "NONE": return L, ["NONE"], wop
    for x in tg:
        r = resolve(x["t"], R); seeds = [k for k in SEEDS if r and r[k] == "yes"]
        if r is None and x["t"].startswith(ROOTS): L.add("L5")
        if r is not None and r["SCHEMA"] == "yes": L.add("L4")
        if x["kind"] == "BEHAVIOUR" and seeds: L.add("L3")
        if x["kind"] == "BEHAVIOUR" and r is not None and r["any_seed_without_main_guards"] == "yes": L.add("L3-without-main-guards")
        if x["kind"] == "WORDING" and seeds: wop.append(x["t"])
        cells.append(f"{x['t']} {x['kind']} [{'REACHED ' + '+'.join(seeds) if seeds else 'not REACHED' if r else 'UNRESOLVED'}{' SCHEMA' if r and r['SCHEMA'] == 'yes' else ''}]")
    return L, cells, wop


def join(rows_p, reach_p, d, outd):
    S = tsv(rows_p); R = {(r["path"], r["qualname"]): r for r in tsv(reach_p)}
    F, B = reads(d, "first"), reads(d, "second")
    out, tg = [], {"first": [], "second": []}
    for r in S:
        rid = r["id"]; L1 = r["package"] == "P6"
        L2 = any(r[k] in ("yes", "unknown") for k in ("s1_first", "s1_second", "s4_first", "s4_second"))
        sorted_ = r["lane_narrow"] in ("FAST", "SLOW")
        e_because = []
        if sorted_:
            if r["lane_narrow"] == "SLOW": e_because.append("sort narrow SLOW")
            if r["package"] == "P6": e_because.append("P6")
            if (r["run7_executes_narrow"] not in ("no", "NO-BY-CENSUS", "NO CODE") or r["run7_reads_narrow"] not in ("no", "NO-BY-CENSUS", "NO CODE")) and r["test_possible"] == "yes": e_because.append("on Run 7's code, testable")
            if rid in NAMED: e_because.append("named")
        est = ("SLOW" if e_because else "FAST") if sorted_ else "-"
        line = dict(id=rid, **{"class": r["class"]}, package=r["package"], state=r["state"], sort_lane_narrow=r["lane_narrow"], sort_lane_wide=r["lane_wide"],
                    estimate_lane=est, estimate_because=" + ".join(e_because) or "-", unit_key=r["unit_key"] or "-")
        if not sorted_:
            line.update(read="not sorted (" + ("P1" if r["package"] == "P1" else "CLOSED" if r["state"] == "CLOSED" else r["lane_narrow"]) + ")", targets_first="-", targets_second="-", lane="-",
                        slow_because="-", wording_on_path="-", lane_first_alone="-", lane_second_alone="-", slow_only_by_L6="-", main_local="-", noticed="-")
            out.append(line); continue
        base = (["L1"] if L1 else []) + (["L2"] if L2 else [])
        if base:
            line.update(read="not read: " + " ".join(base), targets_first="-", targets_second="-", lane="SLOW", slow_because=" ".join(base),
                        wording_on_path="-", lane_first_alone="SLOW", lane_second_alone="SLOW", slow_only_by_L6="no", main_local="-", noticed="-")
            out.append(line); continue
        if rid not in F or rid not in B: raise SystemExit(f"REFUSED: {rid} has no {'first' if rid not in F else 'second'} read")
        (Lf, cf, wf), (Lb, cb, wb) = judge(F[rid], R), judge(B[rid], R)
        for who, o, c in (("first", F[rid], cf), ("second", B[rid], cb)):
            tgt = o["targets"]
            if isinstance(tgt, list):
                for x, cell in zip(tgt, c): tg[who].append([rid, cell.split(" [")[0].split(" ")[0], x["kind"], cell.split(" [", 1)[1].rstrip("]"), x["src"], clean(x["q"])])
            else: tg[who].append([rid, tgt, "-", "-", o.get("src", "-"), clean(o.get("q", "")) + (f" | why: {clean(o['why'])}" if tgt == "UNKNOWN" else "")])
        ml = "L3-without-main-guards" if "L3-without-main-guards" in (Lf | Lb) else "-"; Lf.discard("L3-without-main-guards"); Lb.discard("L3-without-main-guards")
        Ls = sorted(Lf | Lb); lane = "SLOW" if Ls else "FAST"
        line.update(read="both", targets_first="; ".join(cf), targets_second="; ".join(cb), lane=lane, slow_because=" ".join(Ls) or "-",
                    wording_on_path=("WORDING-ON-PATH: " + ", ".join(sorted(set(wf + wb)))) if lane == "FAST" and (wf or wb) else "-",
                    lane_first_alone="SLOW" if Lf else "FAST", lane_second_alone="SLOW" if Lb else "FAST", slow_only_by_L6="yes" if Ls == ["L6"] else "no", main_local=ml,
                    noticed=" / ".join(clean(o["noticed"]) for o in (F[rid], B[rid]) if o.get("noticed")) or "-")
        out.append(line)
    ids = [l["id"] for l in out]
    if len(ids) != len(set(ids)) or set(ids) != {r["id"] for r in S}: raise SystemExit("REFUSED: an id missing or repeated")
    for l in out:
        for k in HEAD:
            if not str(l.get(k, "")).strip(): raise SystemExit(f"REFUSED: {l['id']} has an empty {k}")
    if Counter((l["package"], l["class"]) for l in out) != Counter((r["package"], r["class"]) for r in S): raise SystemExit("REFUSED: counts by package and class differ")
    extra = (set(F) | set(B)) - {l["id"] for l in out if l["read"] == "both"}
    if extra: raise SystemExit(f"REFUSED: reads for rows not to be read: {sorted(extra)}")
    for who in ("first", "second"):
        with open(os.path.join(outd, f"targets_{who}_12ap_trace.tsv"), "w", encoding="utf-8") as f:
            f.write("id\ttarget\tkind\treach\tsrc\tq\n"); f.writelines("\t".join(clean(c) for c in x) + "\n" for x in tg[who])
    with open(os.path.join(outd, "lanes_12ap_trace.tsv"), "w", encoding="utf-8") as f:
        f.write("\t".join(HEAD) + "\n"); f.writelines("\t".join(clean(l[k]) for k in HEAD) + "\n" for l in out)
    print(f"wrote lanes_12ap_trace.tsv: {len(out)} rows; targets_first {len(tg['first'])} lines, targets_second {len(tg['second'])} lines")


def report(p):
    T = tsv(p); Q = [l for l in T if l["lane"] in ("SLOW", "FAST")]
    cl = lambda X: " / ".join(str(sum(l["class"] == k for l in X)) for k in "123")
    print(f"# computed by: lanes_12ap_trace.py report {p}")
    print(f"rows {len(T)}; with a lane of record {len(Q)}; read twice {sum(l['read'] == 'both' for l in Q)}; not read, SLOW by L1 or L2 {sum(l['read'].startswith('not read') for l in Q)}; no lane: " + ", ".join(f"{k} {v}" for k, v in Counter(l['read'] for l in T if l['lane'] == '-').items()))
    print("\nlane of record by package (class 1 / 2 / 3):")
    for pk in sorted({l["package"] for l in Q}) + ["all"]:
        X = [l for l in Q if pk in ("all", l["package"])]; s = [l for l in X if l["lane"] == "SLOW"]; f = [l for l in X if l["lane"] == "FAST"]
        print(f"  {pk}: rows {len(X)}; SLOW {len(s)} ({cl(s)}); FAST {len(f)} ({cl(f)})")
    print("\nSLOW rows by L (a row may have several): " + ", ".join(f"{k} {v}" for k, v in sorted(Counter(x for l in Q if l["lane"] == "SLOW" for x in l["slow_because"].split()).items())))
    print("SLOW rows by their first L alone: " + ", ".join(f"{k} {v}" for k, v in sorted(Counter(l["slow_because"].split()[0] for l in Q if l["lane"] == "SLOW").items())))
    f1 = [l for l in Q if l["lane"] == "FAST" and l["class"] == "1"]
    print(f"\nFAST and Class 1: {len(f1)}: " + "; ".join(f"{pk}: " + ", ".join(l["id"] for l in f1 if l["package"] == pk) for pk in sorted({l["package"] for l in f1})))
    d = [l for l in Q if l["lane"] != l["estimate_lane"]]
    print(f"\nthe estimate's rule: SLOW {sum(l['estimate_lane'] == 'SLOW' for l in Q)}, FAST {sum(l['estimate_lane'] == 'FAST' for l in Q)} (R867(e)'s reading: 104 / 122)")
    print(f"rows whose lane of record differs from the estimate's rule: {len(d)}")
    for l in d: print(f"  {l['id']} ({l['package']}, class {l['class']}): record {l['lane']} [{l['slow_because']}], estimate {l['estimate_lane']} [{l['estimate_because']}]")
    wb = [l for l in Q if l["lane"] == "FAST" and l["read"] == "both" and all(c.split(" [")[0].endswith(" WORDING") or c == "NONE" for side in ("targets_first", "targets_second") for c in l[side].split("; "))]
    print(f"\nFAST rows whose targets are all WORDING or NONE in both reads (the wording batch): {len(wb)} ({cl(wb)}); WORDING-ON-PATH among them {sum(l['wording_on_path'] != '-' for l in wb)}")
    for l in wb: print(f"  {l['id']} ({l['package']}){'  WORDING-ON-PATH' if l['wording_on_path'] != '-' else ''}")
    wp = [l for l in Q if l["wording_on_path"] != "-"]
    print(f"FAST rows marked WORDING-ON-PATH, all: {len(wp)}: " + ", ".join(l["id"] for l in wp))
    ch = [l for l in Q if l["read"] == "both" and l["lane_first_alone"] != l["lane_second_alone"]]
    print(f"\nrows on which the two reads' targets give different lanes: {len(ch)}")
    for l in ch: print(f"  {l['id']} ({l['package']}): first alone {l['lane_first_alone']}, second alone {l['lane_second_alone']}; record SLOW [{l['slow_because']}]")
    l6 = [l["id"] for l in Q if l["slow_only_by_L6"] == "yes"]
    ml = [l for l in Q if l["slow_because"] == "L3" and "L3-without-main-guards" not in l["main_local"]]
    print(f"\nsensitivity, not the lane of record (reach_12ap_trace.txt): rows SLOW by L3 alone that no BEHAVIOUR target of either read keeps REACHED when no file's __main__ block but the seed's is followed and the name main resolves within its own file: {len(ml)} ({cl(ml)})")
    for pk in sorted({l["package"] for l in ml}): print(f"  {pk}: " + ", ".join(l["id"] for l in ml if l["package"] == pk))
    print(f"\nrows SLOW only by L6: {len(l6)}: {', '.join(l6) or 'none'}")
    print("\ncandidate units (the sort's unit_key) by lane of record:")
    for pk in sorted({l["package"] for l in Q}) + ["all"]:
        X = [l for l in Q if pk in ("all", l["package"])]
        print(f"  {pk}: SLOW {len({(l['package'], l['unit_key']) for l in X if l['lane'] == 'SLOW'})}, FAST {len({(l['package'], l['unit_key']) for l in X if l['lane'] == 'FAST'})}")
    print("\nnoticed by a reader (gone, fixed or mis-described), not acted on:")
    for l in Q:
        if l["noticed"] not in ("-", ""): print(f"  {l['id']}: {l['noticed']}")


if __name__ == "__main__":
    if sys.argv[1] == "join": join(*sys.argv[2:6])
    elif sys.argv[1] == "report": report(sys.argv[2])
    else: raise SystemExit(__doc__)

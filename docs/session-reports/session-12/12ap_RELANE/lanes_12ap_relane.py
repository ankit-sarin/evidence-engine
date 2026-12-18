"""12ap-RELANE 2b (lanes_12ap_relane.py, made from 12ap_TRACE/lanes_12ap_trace.py at cd3d523 by replacement): the join, with no new read. Reads
rows_12ap_sort.tsv (12ap_SORT/), reach_12ap_relane.tsv (T2 as R868(b) corrects it), and the committed targets_first_12ap_trace.tsv and
targets_second_12ap_trace.tsv (12ap_TRACE/; each target's kind as read, its reach cell ignored and recomputed); takes the 12ap-TRACE lane and the readers'
noticed items from the committed lanes_12ap_trace.tsv; writes lanes_12ap_relane.tsv, one line per row of rows_12ap_sort.tsv under one header line; then
prints the figures.
T5, the lane of record: SLOW when any of (L1) its package is P6; (L2) either read of the sort answered yes or unknown to s1 or s4; (L3) a BEHAVIOUR target is
REACHED from any seed; (L4) any target lies in a SCHEMA class; (L5) a target does not resolve to a def (or a file's <module> line) of the reach table and lies
under engine/, scripts/ or analysis/; (L6) either read of 2c answers UNKNOWN. Otherwise FAST. A FAST row with a WORDING target that is REACHED is
WORDING-ON-PATH. Rows the sort did not read (P1, CLOSED, SET ASIDE) carry no lane.
The estimate's rule (R867(e), decision 1's C, as the brief's 2d words it): SLOW if the sort's narrow lane is SLOW, or its package is P6, or its first read has
run7_executes_narrow or run7_reads_narrow other than "no", "NO-BY-CENSUS" or "NO CODE" and test_possible "yes", or it is one of eleven named rows.
Its lane_12ap_trace and slow_because_12ap_trace columns are the committed lanes_12ap_trace.tsv's lane and slow_because, and enter no lane.
Refuses to write lanes_12ap_relane.tsv if an id is missing or repeated, a required cell is empty, or its counts by package and class differ from the sort's.
usage, from the repository root:
  lanes_12ap_relane.py join <rows_12ap_sort.tsv> <reach.tsv> <targets_first.tsv> <targets_second.tsv> <lanes_12ap_trace.tsv> <out dir>
  lanes_12ap_relane.py report <lanes_12ap_relane.tsv>                                  (the figures, from the committed table alone)"""
import csv, glob, json, os, sys
from collections import Counter, defaultdict
NAMED = ("A-6", "A14", "B-F13", "C48", "INT-i12-20", "INT-i12-22", "INT-i12-35", "INT-i12-48", "INT-j12-29", "INT-j12-30", "J8")
ROOTS = ("engine/", "scripts/", "analysis/")
SEEDS = ("PATH", "RESCREEN", "MEASURE")
tsv = lambda p: list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
clean = lambda x: " ".join(str(x).replace("\t", " ").split())
HEAD = ["id", "class", "package", "state", "read", "targets_first", "targets_second", "lane", "slow_because", "wording_on_path", "lane_first_alone",
        "lane_second_alone", "slow_only_by_L6", "lane_12ap_trace", "slow_because_12ap_trace", "sort_lane_narrow", "sort_lane_wide", "estimate_lane", "estimate_because", "unit_key", "noticed"]


def reads(p, who):
    """one read from its committed targets table: per row a list of {t, kind, src, q}, or NONE / UNKNOWN with its src and q (the reach cell is not used)"""
    out = {}
    for r in tsv(p):
        rid, t = r["id"], r["target"]
        if t in ("NONE", "UNKNOWN"):
            if rid in out: raise SystemExit(f"REFUSED: {rid} has {t} beside another line in the {who} read")
            q, _, why = r["q"].partition(" | why: "); out[rid] = {"targets": t, "src": r["src"], "q": q, "why": why}
        else:
            o = out.setdefault(rid, {"targets": []})
            if not isinstance(o["targets"], list) or r["kind"] not in ("BEHAVIOUR", "WORDING"): raise SystemExit(f"REFUSED: {rid}: line {t} {r['kind']} in the {who} read")
            o["targets"].append({"t": t, "kind": r["kind"], "src": r["src"], "q": r["q"]})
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
        if x["kind"] == "WORDING" and seeds: wop.append(x["t"])
        cells.append(f"{x['t']} {x['kind']} [{'REACHED ' + '+'.join(seeds) if seeds else 'not REACHED' if r else 'UNRESOLVED'}{' SCHEMA' if r and r['SCHEMA'] == 'yes' else ''}]")
    return L, cells, wop


def join(rows_p, reach_p, first_p, second_p, trace_p, outd):
    S = tsv(rows_p); R = {(r["path"], r["qualname"]): r for r in tsv(reach_p)}
    F, B = reads(first_p, "first"), reads(second_p, "second")
    TR = {}
    for r in tsv(trace_p):
        if r["id"] in TR: raise SystemExit(f"REFUSED: {r['id']} twice in {trace_p}")
        TR[r["id"]] = r
    if set(TR) != {r["id"] for r in S}: raise SystemExit(f"REFUSED: {trace_p}'s ids differ from the sort's")
    out = []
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
                    estimate_lane=est, estimate_because=" + ".join(e_because) or "-", unit_key=r["unit_key"] or "-",
                    lane_12ap_trace=TR[rid]["lane"], slow_because_12ap_trace=TR[rid]["slow_because"])
        if not sorted_:
            line.update(read="not sorted (" + ("P1" if r["package"] == "P1" else "CLOSED" if r["state"] == "CLOSED" else r["lane_narrow"]) + ")", targets_first="-", targets_second="-", lane="-",
                        slow_because="-", wording_on_path="-", lane_first_alone="-", lane_second_alone="-", slow_only_by_L6="-", noticed="-")
            out.append(line); continue
        base = (["L1"] if L1 else []) + (["L2"] if L2 else [])
        if base:
            line.update(read="not read: " + " ".join(base), targets_first="-", targets_second="-", lane="SLOW", slow_because=" ".join(base),
                        wording_on_path="-", lane_first_alone="SLOW", lane_second_alone="SLOW", slow_only_by_L6="no", noticed="-")
            out.append(line); continue
        if rid not in F or rid not in B: raise SystemExit(f"REFUSED: {rid} has no {'first' if rid not in F else 'second'} read")
        (Lf, cf, wf), (Lb, cb, wb) = judge(F[rid], R), judge(B[rid], R)
        Ls = sorted(Lf | Lb); lane = "SLOW" if Ls else "FAST"
        line.update(read="both", targets_first="; ".join(cf), targets_second="; ".join(cb), lane=lane, slow_because=" ".join(Ls) or "-",
                    wording_on_path=("WORDING-ON-PATH: " + ", ".join(sorted(set(wf + wb)))) if lane == "FAST" and (wf or wb) else "-",
                    lane_first_alone="SLOW" if Lf else "FAST", lane_second_alone="SLOW" if Lb else "FAST", slow_only_by_L6="yes" if Ls == ["L6"] else "no",
                    noticed=TR[rid]["noticed"] or "-")
        out.append(line)
    ids = [l["id"] for l in out]
    if len(ids) != len(set(ids)) or set(ids) != {r["id"] for r in S}: raise SystemExit("REFUSED: an id missing or repeated")
    for l in out:
        for k in HEAD:
            if not str(l.get(k, "")).strip(): raise SystemExit(f"REFUSED: {l['id']} has an empty {k}")
    if Counter((l["package"], l["class"]) for l in out) != Counter((r["package"], r["class"]) for r in S): raise SystemExit("REFUSED: counts by package and class differ")
    extra = (set(F) | set(B)) - {l["id"] for l in out if l["read"] == "both"}
    if extra: raise SystemExit(f"REFUSED: reads for rows not to be read: {sorted(extra)}")
    with open(os.path.join(outd, "lanes_12ap_relane.tsv"), "w", encoding="utf-8") as f:
        f.write("\t".join(HEAD) + "\n"); f.writelines("\t".join(clean(l[k]) for k in HEAD) + "\n" for l in out)
    print(f"wrote lanes_12ap_relane.tsv: {len(out)} rows, from {sum(len(o['targets']) if isinstance(o['targets'], list) else 1 for o in F.values())} first-read and {sum(len(o['targets']) if isinstance(o['targets'], list) else 1 for o in B.values())} second-read target lines")


def report(p):
    T = tsv(p); Q = [l for l in T if l["lane"] in ("SLOW", "FAST")]
    cl = lambda X: " / ".join(str(sum(l["class"] == k for l in X)) for k in "123")
    print(f"# computed by: lanes_12ap_relane.py report {p}")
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
    mv = [l for l in Q if l["lane"] != l["lane_12ap_trace"]]
    print(f"\nrows whose lane differs from lanes_12ap_trace.tsv: {len(mv)} ({cl(mv)}); SLOW to FAST {sum(l['lane'] == 'FAST' for l in mv)}, FAST to SLOW {sum(l['lane'] == 'SLOW' for l in mv)}")
    for l in mv: print(f"  {l['id']} ({l['package']}, class {l['class']}): 12ap-TRACE {l['lane_12ap_trace']} [{l['slow_because_12ap_trace']}], now {l['lane']} [{l['slow_because']}]")
    ch2 = [l for l in Q if l["lane"] == l["lane_12ap_trace"] == "SLOW" and l["slow_because"] != l["slow_because_12ap_trace"]]
    print(f"rows SLOW in both whose L changed: {len(ch2)}" + "".join(f"\n  {l['id']}: 12ap-TRACE [{l['slow_because_12ap_trace']}], now [{l['slow_because']}]" for l in ch2))
    print(f"\nrows SLOW only by L6: {len(l6)}: {', '.join(l6) or 'none'}")
    print("\ncandidate units (the sort's unit_key) by lane of record:")
    for pk in sorted({l["package"] for l in Q}) + ["all"]:
        X = [l for l in Q if pk in ("all", l["package"])]
        print(f"  {pk}: SLOW {len({(l['package'], l['unit_key']) for l in X if l['lane'] == 'SLOW'})}, FAST {len({(l['package'], l['unit_key']) for l in X if l['lane'] == 'FAST'})}")
    print("\nnoticed by a reader (gone, fixed or mis-described), not acted on:")
    for l in Q:
        if l["noticed"] not in ("-", ""): print(f"  {l['id']}: {l['noticed']}")


if __name__ == "__main__":
    if sys.argv[1] == "join": join(*sys.argv[2:8])
    elif sys.argv[1] == "report": report(sys.argv[2])
    else: raise SystemExit(__doc__)

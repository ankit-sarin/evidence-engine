#!/usr/bin/env python3
"""12ay-C1READ step 2: the package read of six Class 1 rows, in 12av_C1READ/c1read_12av.py's form. Repository files are read as text and syntax
trees only; nothing of the tree is imported or executed. Which findings a row holds, which places and fix files belong to it, whether a finding
stands (T3), the FL3 shape (T7), FL2's facts (T8) and any UNCLEAR are CC's judgement, held below as data. A place's line is found by its content,
which must occur exactly once in its file (<HERE> in an anchor marks the line meant). Kind (T4), named or not (T5), reach (T6) and the verdict
(T9) are computed.

usage, from the repository root:
  c1read_12ay.py rows <lanes.tsv> <plan> <reach.tsv> <out rows.tsv>      2a to 2d and the table
  c1read_12ay.py reachdiff <reach of record> <reach at HEAD>             X3
  c1read_12ay.py evidence                                                each row's evidence sections, by their headings
  c1read_12ay.py beside <plan>                                           2e: installed pyalex, the declaration, the queries of record (text only)
  c1read_12ay.py tests <collected_ids>                                   2f
  c1read_12ay.py fill <template.md> <plan> <rows.tsv> <out.md>           the read-out: @@ROW id@@ and @@PLACES id@@ filled"""
import ast, csv, os, re, subprocess, sys
from collections import Counter, OrderedDict

IDS = ["B-F07", "E-METHODS", "B-F08", "INT-g2-1", "INT-j12-16", "INT-i12-72"]
WITH = ["C36", "B-F06"]
S12 = "docs/session-reports/session-12/"
MS, OA, PM, RP = "engine/exporters/methods_section.py", "engine/search/openalex.py", "engine/search/pubmed.py", "scripts/run_pipeline.py"
IE, SP = "engine/adjudication/import_extraction_entry.py", "engine/core/review_spec.py"
TE, TA, TP, TR = "tests/test_exporters.py", "tests/test_openalex.py", "tests/test_pubmed.py", "tests/test_run_pipeline_starts.py"
EJ, EM, RQ = "docs/inventory/entry_points.json", "docs/inventory/entry_points.md", "requirements.txt"
EVID = [("B-F07", S12 + "12f_triage_rows.md", "### F07 "), ("B-F07", S12 + "12i_review_w1/readers/W1-F4.md", "### W1-F4-C1 "), ("B-F07", S12 + "12j_review_w2/readers/L08.md", "### L08-C7 "),
        ("E-METHODS", S12 + "12a_ELICIT-A.md", "**2.5 Methods section.**"), ("B-F08", S12 + "12f_triage_rows.md", "### F08 "),
        ("INT-g2-1", S12 + "12f_triage_rows.md", "### INT-g2-1 "), ("INT-g2-1", S12 + "12g_measurements.md", "### The one OpenAlex query"),
        ("INT-j12-16", S12 + "12j_review_w2/readers/L10.md", "### L10-C10 "), ("INT-i12-72", S12 + "12i_review_w1.md", "| 8 | `scripts/run_pipeline.py::_stage_search` ")]

# (row, label): (stands, what the finding is)
FINDINGS = OrderedDict([
 (("B-F07", "1"), ("STANDS", "an enabled cloud arm is said to have performed extraction, with no call made (12f F07 i)")),
 (("B-F07", "2"), ("STANDS", "three sources in one paragraph: abstract model from the spec, FT models from all decision rows, extraction and audit from one run (F07 ii; R524)")),
 (("B-F07", "3"), ("STANDS", "a declared stage with no call still names its model (F07 iii)")),
 (("B-F07", "4"), ("STANDS", "with one model the count is not shown, zero included (F07 iv)")),
 (("B-F07", "5"), ("STANDS", "an export-only run prints [MODEL NOT SPECIFIED] over results earlier runs produced (F07 v; R524)")),
 (("B-F07", "6"), ("STANDS", "the study count is studies_included, the audited papers (F07 vi, C36; R515: the eligible papers)")),
 (("B-F07", "7"), ("STANDS", "the FT verifier leaves the sentence when decision rows exist")),
 (("B-F07", "8"), ("STANDS", "'dual-pass' reads as a second look (R570)")),
 (("B-F07", "9"), ("STANDS", "an imported review is said to have been searched and screened by the engine (W1-F4-C1, methods half)")),
 (("B-F07", "10"), ("STANDS", "the imported mark of a parsed text is read by nothing (L08-C7, Class 3)")),
 (("E-METHODS", "11"), ("STANDS", "the two-pass sentence is fixed text, also for an elicited run (R349)")),
 (("E-METHODS", "12"), ("STANDS", "n counts papers with any recorded call, whatever its outcome, and the text does not say so (R364)")),
 (("E-METHODS", "13"), ("STANDS", "the auditor's object, and that located evidence comes from the locator, are not stated (R447)")),
 (("B-F08", "a"), ("ALREADY-MET", "pyalex is unpinned")),
 (("B-F08", "b"), ("STANDS", "a result shorter than the advertised count is returned as complete")),
 (("INT-g2-1", "a"), ("STANDS", "retrieval stops at pyalex's n_max default of 10,000 with no error")),
 (("INT-j12-16", "a"), ("STANDS", "a record without a TI field is dropped")),
 (("INT-j12-16", "b"), ("STANDS", "a short efetch batch is accepted")),
 (("INT-j12-16", "c"), ("STANDS", "fewer ids than ESearch counted are accepted")),
 (("INT-j12-16", "d"), ("STANDS", "the docstring says the list is deduplicated; nothing deduplicates it")),
 (("INT-i12-72", "a"), ("STANDS", "both databases are searched whatever spec.search_strategy.databases lists")),
])
# (row, finding, file, the text that finds the line, "evidence" when the row's evidence or the lane list's targets hold it, else "added")
PLACES = [
 ("B-F07", "1", MS, "        for name in spec.cloud.enabled_arms", "evidence"),
 ("B-F07", "1", MS, "            f\"Concordance extraction was additionally performed by \"", "evidence"),
 ("B-F07", "2", MS, "    abstract_primary = spec.screening_models.primary or \"[MODEL NOT SPECIFIED]\"", "evidence"),
 ("B-F07", "2", MS, "        \"SELECT model, COUNT(DISTINCT paper_id) as cnt FROM ft_screening_decisions GROUP BY model\"", "evidence"),
 ("B-F07", "3", MS, "        \"LEFT JOIN run_calls rc ON rc.run_id = sc.run_id AND rc.stage = sc.stage \"", "evidence"),
 ("B-F07", "3", MS, "        \"LEFT JOIN paper_events pe ON pe.run_id = sc.run_id AND pe.to_state = 'audited_ai' \"", "evidence"),
 ("B-F07", "4", MS, "        extraction_model_str = next(iter(extraction_model_counts))", "evidence"),
 ("B-F07", "4", MS, "        audit_model_str = next(iter(audit_model_counts))", "evidence"),
 ("B-F07", "5", MS, "        extraction_model_str = \"[MODEL NOT SPECIFIED]\"", "evidence"),
 ("B-F07", "5", RP, "        stages.extend(_PIPELINE_STAGE_CONFIGS.get(name, ()))", "evidence"),
 ("B-F07", "6", MS, "    included_for_extraction = flow[\"studies_included\"]", "evidence"),
 ("B-F07", "7", MS, "        methods += f\"Full-text screening was performed by {ft_desc}. \"", "evidence"),
 ("B-F07", "8", MS, "        f\"Title-abstract screening was performed using a dual-pass local LLM \"", "evidence"),
 ("B-F07", "9", MS, "        f\"A systematic search was conducted across {databases} \"", "evidence"),
 ("B-F07", "9", MS, "        ft_primary = spec.ft_screening_models.primary or \"[MODEL NOT SPECIFIED]\"", "evidence"),
 ("B-F07", "10", IE, "among the import manifest's `inputs` (11c R-c): no `parsed_text_refs` column can", "evidence"),
 ("B-F07", "9", MS, "    screened_in = flow[\"studies_included\"] + flow[\"full_text_assessed\"]", "added"),
 ("E-METHODS", "11", MS, "        f\"Data extraction was performed using {extraction_model_str} with a two-pass \"", "evidence"),
 ("E-METHODS", "12", MS, "        \"SELECT sc.model_name, COUNT(DISTINCT rc.paper_id) \"", "evidence"),
 ("E-METHODS", "13", MS, "    methods += f\"Cross-model verification was performed by {audit_model_str}.\"", "evidence"),
 ("B-F08", "a", RQ, "pyalex==0.20", "evidence"),
 ("B-F08", "b", OA, "    logger.info(\"OpenAlex total: %d citations\", len(citations))\n<HERE>    return citations", "evidence"),
 ("B-F08", "b", OA, "            except StopIteration:\n<HERE>                return", "evidence"),
 ("B-F08", "b", OA, "    title = work.get(\"title\")\n    if not title:\n<HERE>        return None", "evidence"),
 ("INT-g2-1", "a", OA, "    paginator = works_query.paginate(per_page=_PER_PAGE)", "evidence"),
 ("INT-j12-16", "a", PM, "    title = rec.get(\"TI\")\n    if not title:\n<HERE>        return None", "evidence"),
 ("INT-j12-16", "a", PM, "            if citation:", "evidence"),
 ("INT-j12-16", "b", PM, "        records = _efetch(batch_ids)", "evidence"),
 ("INT-j12-16", "b", PM, "    return citations", "evidence"),
 ("INT-j12-16", "c", PM, "        pmids.extend(batch[\"IdList\"])", "evidence"),
 ("INT-j12-16", "c", PM, "    return pmids", "added"),
 ("INT-j12-16", "d", PM, "    Returns a deduplicated list of Citation objects.", "evidence"),
 ("INT-i12-72", "a", RP, "    pm_cits = search_pubmed(spec)", "evidence"),
 ("INT-i12-72", "a", RP, "    oa_cits = search_openalex(spec)", "evidence"),
 ("INT-i12-72", "a", MS, "    databases = \", \".join(spec.search_strategy.databases)", "evidence"),
 ("INT-i12-72", "a", SP, "    databases: list[str]", "added"),
]
INV = "regenerated, only if a line number it records moves"
# (row, file, the defs the fix would change or None, what the fix does there)
FIX = [
 ("B-F07", MS, ["generate_methods_section", "_query_ft_screening_models", "_run_extraction_models", "_run_audit_models"], "each clause from what is recorded (decision rows, the runs behind the exported arm's claims), a visible placeholder otherwise; the count from n_eligible, which the flow already returns"),
 ("B-F07", TE, None, "new tests; assertions of up to five existing tests edited (section 4)"),
 ("E-METHODS", MS, ["generate_methods_section", "_run_extraction_models"], "the method sentence by the run's stage kinds; what n counts; the auditor's object"),
 ("E-METHODS", TE, None, "new tests; the same existing assertions"),
 ("B-F08", OA, ["search_openalex", "_paginate_with_retry"], "keep the first page's meta count, count the works received, raise when fewer"),
 ("B-F08", TA, None, "new offline tests, the transport faked"),
 ("INT-g2-1", OA, ["_paginate_with_retry"], "n_max=None"),
 ("INT-g2-1", TA, None, "new offline test, the transport faked"),
 ("INT-j12-16", PM, ["search_pubmed", "_esearch"], "compare ids with Count and records with ids, and refuse a shortfall; records without a TI as ruled"),
 ("INT-j12-16", TP, None, "new offline tests, Entrez faked"),
 ("INT-i12-72", RP, ["_stage_search"], "search only the databases the spec lists; refuse a name the engine has no client for"),
 ("INT-i12-72", TR, None, "new tests on its scratch review"),
 ("INT-i12-72", EJ, None, INV), ("INT-i12-72", EM, None, INV),
]
SHAPE = {i: "FAILS-FIRST" for i in IDS}
FACTS = ("live_read_or_copy", "writes_under_data", "loads_a_model", "migration_not_its_own", "outside_request", "install_or_pin")
FL2 = {i: "no no no no no no" for i in IDS}
UNCLEAR = {"B-F07": "finding 9 (with the search sentence of every review): no run records a search, so 'the run's recorded calls' supports the search sentence for no review; what should support it is not stated",
           "INT-j12-16": "finding a: what to do with a record that has no TI (refuse the search, or count and name it): neither the row nor its reader states a fix"}


def rd(p): return open(p, encoding="utf-8").read()
def tsv(p): return list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
def cells(l): return [c.strip() for c in re.split(r"(?<!\\)\|", l.strip().strip("|"))] if l.startswith("|") else []
def git(*a): return subprocess.run(["git", *a], capture_output=True, text=True, check=True).stdout


def kind(p):
    for pre, k in (("tests/", "TEST"), ("analysis/", "ANALYSIS"), ("engine/", "ENGINE"), ("scripts/", "ENGINE"), ("docs/", "DOCUMENT")):
        if p.startswith(pre): return k
    return "OTHER"


def at(path, anchor):
    t, bare = "\n" + rd(path), "\n" + anchor.replace("<HERE>", "")
    whole = [m.start() for m in re.finditer(re.escape(bare) + (r"(?=\n)" if path == PM and anchor.startswith("    return") else ""), t)]
    if len(whole) != 1: raise SystemExit(f"REFUSED: found {len(whole)} times in {path}: {anchor!r}")
    n = t.count("\n", 0, whole[0] + 1 + max(anchor.find("<HERE>"), 0))
    return n, t[1:].split("\n")[n - 1].strip()


def enclosing(path, line):
    best = "<module>"
    def walk(node, pre):
        nonlocal best
        for ch in ast.iter_child_nodes(node):
            if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                q = f"{pre}.{ch.name}" if pre else ch.name
                if ch.lineno <= line <= ch.end_lineno: best = q
                walk(ch, q)
            else: walk(ch, pre)
    walk(ast.parse(rd(path)), ""); return best


def plan_rows(plan, i): return [(n, l) for n, l in enumerate(plan, 1) if (c := cells(l)) and c[0].strip("*` ") == i]


def rows(lanes_p, plan_p, reach_p, out_p):
    lanes, plan = tsv(lanes_p), rd(plan_p).split("\n")
    reach = {(r["path"], r["qualname"]): r for r in tsv(reach_p)}
    tracked = set(git("ls-files").split("\n")) - {""}
    def seeds(path, q):
        if kind(path) not in ("ANALYSIS", "ENGINE"): return "n/a"
        r = reach.get((path, q))
        if r is None: raise SystemExit(f"REFUSED: {path}::{q} is not in the reach table")
        s = [x for x in ("PATH", "RESCREEN", "MEASURE") if r[x] == "yes"]
        return f"{q}: " + ("REACHED " + "+".join(s) if s else "not REACHED")
    lane = {r["id"]: r for r in lanes}
    print("== 2a. lane list")
    for i in IDS + WITH:
        L = lane.get(i)
        if L is None: print(f"{i}: no line in the lane list"); continue
        sib = [f"{r['id']} ({r['lane']})" for r in lanes if r["unit_key"] == L["unit_key"] and r["id"] != i]
        print(f"{i}: class {L['class']}, {L['package']}, {L['state']}, {L['lane']}, unit {L['unit_key']}, others of the unit: {', '.join(sib) or 'none'}; targets first: {L['targets_first']}; second: {L['targets_second']}; noticed: {L['noticed']}")
    print("== 2a. plan lines whose first cell is the id")
    named = {}
    for i in IDS + WITH:
        hits = plan_rows(plan, i); text = " ".join(l for _, l in hits)
        if i in lane: text += " " + lane[i]["targets_first"] + " " + lane[i]["targets_second"]
        cand = set(re.findall(r"\b(?:engine|scripts|analysis|tests|docs|review_specs|data)/[\w./-]*\w", text)) | {t for t in re.findall(r"[\w./-]*\w", text) if t in tracked}
        named[i] = sorted(cand)
        print(f"{i}: {len(hits)} at {[n for n, _ in hits]}; holding **CLOSED**: {sum('**CLOSED' in l for _, l in hits)}; paths named (T5): {named[i]}")
    print("== module levels of the ENGINE fix files, a reading")
    for p in OrderedDict.fromkeys(p for _, p, _, _ in FIX):
        if kind(p) == "ENGINE": print(f"{p} {seeds(p, '<module>')}")
    print("== 2b to 2d")
    out, verdict = [], OrderedDict()
    for i in IDS:
        fl = dict(zip(FACTS, FL2[i].split())); assert len(FL2[i].split()) == len(FACTS)
        fx = [(p, d, w, [seeds(p, q) for q in d] if d else ["n/a"]) for r, p, d, w in FIX if r == i]
        nm = lambda p: "listed apart" if kind(p) in ("TEST", "DOCUMENT") else "NAMED" if p in named[i] else "NOT-NAMED"
        F = {k[1]: v[0] for k, v in FINDINGS.items() if k[0] == i}; v = []
        gone = [k for k, s in F.items() if s != "STANDS"]
        if gone: v.append("NOT-STANDING: finding " + ", ".join(gone) + f" of {len(F)} ({', '.join(F[k] for k in gone)})")
        bad = []
        if (o := [p for p, *_ in fx if nm(p) == "NOT-NAMED"]): bad.append("OUTSIDE-NAMED: " + ", ".join(o))
        if (o := [f"{p}::{x}" for p, _, _, s in fx for x in s if ": REACHED" in x]): bad.append("REACHED-LINE: " + ", ".join(o))
        if (o := [k for k, x in fl.items() if x == "yes" and k != "live_read_or_copy"]): bad.append("FL2: " + ", ".join(o))
        if (o := [f"{r['id']}" for r in lanes if r["unit_key"] == lane[i]["unit_key"] and r["lane"] == "SLOW"]): bad.append("FL9: " + ", ".join(o))
        v += bad
        if not bad and len(gone) < len(F): v.insert(0, "FITS")
        if i in UNCLEAR: v.append("UNCLEAR: " + UNCLEAR[i])
        verdict[i] = "; ".join(v)
        U = lane[i]["unit_key"]; f2 = "; ".join(f"{k} {x}" for k, x in fl.items()); st = "; ".join(f"{k} {s}" for k, s in F.items())
        for r, k, p, a, src in PLACES:
            if r != i: continue
            n, line = at(p, a)
            out.append([i, U, "place", k, p, str(n), line, kind(p), nm(p), seeds(p, enclosing(p, n)) if kind(p) in ("ANALYSIS", "ENGINE") else "n/a",
                        F[k], SHAPE[i], f2, verdict[i], "from the evidence or the targets" if src == "evidence" else "added by this read"])
        for p, d, w, s in fx:
            out.append([i, U, "fix file", "-", p, "-", "-", kind(p), nm(p), "; ".join(s), st, SHAPE[i], f2, verdict[i], ("at HEAD" if os.path.exists(p) else "new") + ": " + w])
    with open(out_p, "x", encoding="utf-8") as f:
        f.write("\t".join(["id", "unit_key", "what", "finding", "file", "line", "the_line", "kind", "named", "reached", "stands", "fl3_shape", "fl2_facts", "verdict", "note"]) + "\n")
        for r in out: f.write("\t".join(c.replace("\t", " ") for c in r) + "\n")
    pl = [r for r in out if r[2] == "place"]; ff = [r for r in out if r[2] == "fix file"]
    print(f"rows {len(IDS)}; findings {len(FINDINGS)}; places {len(pl)} ({sum(r[14].startswith('added') for r in pl)} added by this read); fix files {len(ff)}, distinct {len({r[4] for r in ff})} ({len({r[4] for r in ff if r[14].startswith('new')})} new)")
    print("findings with no place: " + (", ".join(f"{a} {b}" for a, b in FINDINGS if not any(r[0] == a and r[3] == b for r in pl)) or "none"))
    vc = Counter(w for v in verdict.values() for w in re.findall(r"(?:^|; )(FITS|NOT-STANDING|OUTSIDE-NAMED|REACHED-LINE|FL2|FL9|UNCLEAR)\b", v))
    for name, c in (("verdict (a row may have more than one)", vc), ("finding", Counter(v[0] for v in FINDINGS.values())), ("FL3 shape", Counter(SHAPE.values())),
                    ("fix file kind", Counter(r[7] for r in ff)), ("fix file named", Counter(r[8] for r in ff))):
        print(f"by {name}: " + ", ".join(f"{k} {n}" for k, n in sorted(c.items())))
    print("fix files with a REACHED def: " + str(sum(": REACHED" in r[9] for r in ff)))
    for i in IDS: print(f"{i}: {verdict[i]} | {SHAPE[i]} | " + ", ".join(f"{r[4]} [{r[8]}]" for r in ff if r[0] == i))


def reachdiff(a, b):
    ta, tb = tsv(a), tsv(b)
    ra, rb = ({(r["path"], r["qualname"], r["kind"]): r for r in t} for t in (ta, tb))
    if len(ra) != len(ta) or len(rb) != len(tb): raise SystemExit("REFUSED: a key is not unique")
    v = ["PATH", "RESCREEN", "MEASURE", "SCHEMA", "any_seed_12ap_trace_T2"]; both = set(ra) & set(rb)
    only = Counter(k[0] for k in set(ra) ^ set(rb))
    print(f"lines {len(ta)} and {len(tb)}; keys in one only {len(set(ra) ^ set(rb))}; lines that differ {sum(ra[k] != rb[k] for k in both)}; verdict columns that differ {sum(ra[k][c] != rb[k][c] for k in both for c in v)}")
    d = {(p, q) for _, p, ds, _ in FIX if ds for q in ds}
    bad = [k for k in d if [ra[k + ("function",)][c] for c in v] != [rb[k + ("function",)][c] for c in v]]
    print(f"defs this read's fixes name {len(d)}; whose verdict differs: {bad or 'none'}")
    for p, n in sorted(only.items()): print(f"  keys in one only, by file: {p} {n}")


def evidence():
    for i, p, h in EVID:
        t = rd(p).split("\n"); hit = [n for n, l in enumerate(t) if l.startswith(h)]
        if len(hit) != 1: raise SystemExit(f"REFUSED: {len(hit)} lines begin {h!r} in {p}")
        a = hit[0]; stop = ("#", "**2.6") if h.startswith("**") else ("#",)
        b = a + 1 if h.startswith("|") else next((n for n in range(a + 1, len(t)) if t[n].startswith(stop)), len(t))
        print(f"{i}: {p}, lines {a + 1} to {b}: {t[a][:110]}")
    r = subprocess.run(["git", "ls-files", "docs"], capture_output=True, text=True).stdout.split("\n")
    print("E-METHODS: files under docs/ named for the report 12a-E-CALL: " + (", ".join(x for x in r if re.search(r"E[-_]CALL", x)) or "none"))


def beside(plan_p):
    site = ".venv/lib/python3.12/site-packages/"
    print("== pyalex, the installed metadata: " + "; ".join(l for l in rd(site + "pyalex-0.20.dist-info/METADATA").split("\n")[:4] if l.startswith(("Name", "Version"))))
    for n, l in enumerate(rd(RQ).split("\n"), 1):
        if l.startswith(("pyalex", "biopython")): print(f"{RQ}:{n}: {l}")
    print("tracked files that declare pyalex: " + git("grep", "-lE", "^pyalex", "--", "*.txt", "*.toml", "*.cfg", "*.lock").strip())
    print("pinned at: " + git("log", "-S", "pyalex==0.20", "--format=%h %ad %s", "--date=short", "--", RQ).strip()[:150])
    api = rd(site + "pyalex/api.py").split("\n")
    for a in ("def paginate(self, method", "if self.n_max and self.n >= self.n_max", "if self._next_value is None or self._is_max()", "r = self.endpoint_class._get_from_url(", "self._next_value = r.meta[\"next_cursor\"]",
              "self.n = self.n + len(r)", "max_retries=0", "res_json[\"results\"], res_json[\"meta\"]"):
        h = [(n, l.strip()) for n, l in enumerate(api, 1) if a in l]; print("  pyalex/api.py " + " | ".join(f"{n}: {l}" for n, l in h))
    print("== the search terms in the spec's history")
    old, new = "review_specs/surgical_autonomy_v1.yaml", "review_specs/surgical_autonomy.yaml"
    def block(t):
        L = t.split("\n"); a = L.index("search_strategy:"); b = next(n for n in range(a + 1, len(L)) if re.match(r"[a-z#]", L[n])); return "\n".join(L[a:b]).rstrip()
    prev = None
    for c in git("log", "--reverse", "--format=%h %ad", "--date=iso", "--", old, new).strip().split("\n"):
        h = c.split()[0]; files = git("ls-tree", "-r", "--name-only", h, "--", "review_specs").split("\n"); t = block(git("show", f"{h}:{new if new in files else old}"))
        if t != prev: print(f"-- from {c}\n{t}"); prev = t
    print("the block at HEAD is the last one: " + str(prev == block(rd(new))))
    print("== the OpenAlex type filter in the client's history")
    for h in git("log", "--reverse", "--format=%h %ad", "--date=iso", "-G", "type=\"article", "--", OA).strip().split("\n"): print("  " + h + " " + next(l.strip() for l in git("show", f"{h.split()[0]}:{OA}").split("\n") if "type=\"article" in l))
    D = "data/surgical_autonomy/"
    for p in ("exports/methods_section.md", "expanded_search/expanded_search_results.csv", "expanded_search/stats.json"):
        print(f"  {D}{p} last written " + subprocess.run(["date", "-u", "-r", D + p, "+%FT%TZ"], capture_output=True, text=True).stdout.strip())
    print("  the stored methods text's queries: " + re.search(r"using the following queries: (.*?)\. ", rd(D + "exports/methods_section.md"))[1])
    r = subprocess.run(["/usr/bin/grep", "-rlE", "OpenAlex query:|PubMed query:", D, "--include=*.log", "--include=*.txt"], capture_output=True, text=True); print("  logs under data/surgical_autonomy/ holding the client's own query line: " + (r.stdout.strip() or "none"))
    print("  " + next(l for l in rd(new).split("\n") if l.startswith("prospero_id")))
    print("== Run 7's command of record"); print(next(l for l in rd(plan_p).split("\n") if l.startswith("| 2026-10-01 | R350 ")))
    n, l = at(RP, "        if start_idx <= STAGES.index(\"search\"):"); print(f"{RP}:{n}: {l}")
    n, l = at(RP, "STAGES = (\"search\", \"screen\", \"parse\", \"extract\", \"audit\", \"export\")"); print(f"{RP}:{n}: {l}")
    b = rd(site + "Bio/Entrez/__init__.py"); print("Bio/Entrez names a paging ceiling (10,000 or 9,999): " + str(bool(re.search(r"10,?000|9,?999", b))))
    print("Bio/Medline's key list: " + " | ".join(l.strip() for l in rd(site + "Bio/Medline/__init__.py").split("\n") if re.search(r"^\s+(TI|TT|BTI|CTI)\s", l)))


def grep(pat):
    r = subprocess.run(["/usr/bin/grep", "-rnE", "--include=*.py", pat, "tests/"], capture_output=True, text=True)
    if r.returncode not in (0, 1): raise SystemExit("CRASH grep")
    return sorted(l for l in r.stdout.split("\n") if l)


def tests(ids_p):
    ids = [l for l in rd(ids_p).split("\n") if "::" in l]
    print(f"ids {len(ids)}")
    for p in OrderedDict.fromkeys(p for _, p, _, _ in FIX):
        if kind(p) == "TEST": print(f"{p}: ids {sum(i.startswith(p + '::') for i in ids)}; at HEAD {os.path.exists(p)}")
    defs = OrderedDict()
    for _, p, d, _ in FIX:
        if kind(p) == "ENGINE": defs.setdefault(p, []); defs[p] += [x for x in d if x not in defs[p]]
    def show(t, h): print(f"{t} {len(h)} lines"); [print("    " + l[:200]) for l in h]
    for p, ds in defs.items():
        mod = p[:-3].replace("/", "."); base = os.path.basename(p); short = base[:-3]
        for d in ds: show(f"{p}::{d}: patched by name on", grep(rf"{re.escape(mod)}\.{d}[\"']|setattr\([^,]+, [\"']{d}[\"']"))
        show(f"{base}: named as a file in tests/ on", grep(re.escape(base)))
        show(f"{short}: with getsource, sha256 or read_text on", [l for l in grep(r"getsource|sha256|read_text") if re.search(rf"\b{short}\b", l)])
    show("stages patched in a loop, _stage_search among them, on", grep(r"\"_stage_search\""))
    show("run_pipeline's search clients patched on", grep(r"setattr\(\w+, \"search_(pubmed|openalex)\""))
    show("the current methods wording asserted on", [l for l in grep(r"dual-pass|two-pass|Cross-model verification|MODEL NOT SPECIFIED|RUN_EXTRACTOR (not )?in|screening_models\.primary in methods") if l.startswith(TE)])


def fill(tpl, plan_p, rows_p, out_p):
    plan, tab = rd(plan_p).split("\n"), tsv(rows_p)
    row = lambda m: "\n\n".join(f"Plan line {n} (a reading):\n\n> {l}" for n, l in plan_rows(plan, m[1]))
    def places(m):
        a = ["| finding | place | line | quoted | reach | stands | from |", "|---|---|---|---|---|---|---|"]
        for r in tab:
            if r["id"] == m[1] and r["what"] == "place":
                q = r["the_line"].replace("|", "\\|"); a.append(f"| {r['finding']} | `{r['file']}` | {r['line']} | `` {q} `` | {r['reached']} | {r['stands']} | {r['note']} |")
        b = ["", "| fix file | kind | named | reach | what |", "|---|---|---|---|---|"]
        b += [f"| `{r['file']}` | {r['kind']} | {r['named']} | {r['reached']} | {r['note']} |" for r in tab if r["id"] == m[1] and r["what"] == "fix file"]
        return "\n".join(a + b)
    t = re.sub(r"@@ROW ([\w-]+)@@", row, rd(tpl)); t = re.sub(r"@@PLACES ([\w-]+)@@", places, t)
    t = re.sub(r"@@OUT ([\w./-]+)@@", lambda m: rd(os.path.join(os.path.dirname(tpl), m[1])).rstrip("\n"), t)
    if "@@" in t: raise SystemExit("REFUSED: a mark is left")
    with open(out_p, "x", encoding="utf-8") as f: f.write(t)


if __name__ == "__main__":
    {f.__name__: f for f in (rows, reachdiff, evidence, beside, tests, fill)}[sys.argv[1]](*sys.argv[2:])

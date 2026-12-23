#!/usr/bin/env python3
"""12av-C1READ step 2: the package read of five Class 1 rows. Files are read as text and syntax trees only; nothing is imported from the tree
or executed. Which places and fix files belong to a row, whether its finding stands (T3), the FL3 shape (T7), FL2's facts (T8) and any UNCLEAR
are CC's judgement, held below as data. A place's line is found by its content, which must occur exactly once in its file (<HERE> in an anchor
marks the line meant). Kind (T4), named or not (T5), reach (T6) and the verdict (T9) are computed.

usage, from the repository root:
  c1read_12av.py rows <lanes.tsv> <plan> <reach.tsv> <out rows.tsv>      2a to 2d and the table
  c1read_12av.py reachdiff <reach of record> <reach at HEAD>             X3
  c1read_12av.py readers                                                 each row's section of its reader file, by its heading
  c1read_12av.py tests <collected_ids>                                   2f
  c1read_12av.py fill <template.md> <plan> <rows.tsv> <out.md>           the read-out: @@ROW id@@ and @@PLACES id@@ filled"""
import ast, csv, os, re, subprocess, sys
from collections import Counter, OrderedDict

IDS = ["INT-j12-7", "INT-j12-8", "INT-j12-9", "INT-j12-10", "INT-i12-17"]
S12 = "docs/session-reports/session-12/"
READER = {"INT-j12-7": (S12 + "12j_review_w2/readers/L10.md", "L10-C1"), "INT-j12-8": (S12 + "12j_review_w2/readers/L10.md", "L10-C2"),
          "INT-j12-9": (S12 + "12j_review_w2/readers/L10.md", "L10-C3"), "INT-j12-10": (S12 + "12j_review_w2/readers/L10.md", "L10-C4"),
          "INT-i12-17": (S12 + "12i_review_w1/readers/L07.md", "L07-C1")}
VD, QC, QH, QI = (f"engine/acquisition/{n}.py" for n in ("verify_downloads", "pdf_quality_check", "pdf_quality_html", "pdf_quality_import"))
PP, PQ, DB = "engine/parsers/pdf_parser.py", "engine/parsers/parse_quality.py", "engine/core/database.py"
TV, TQ, TF, TO = "tests/test_verify_downloads.py", "tests/test_parse_quality.py", "tests/test_parse_failures.py", "tests/test_parse_ocr_tier.py"
TC, TH = "tests/test_pdf_quality_check.py", "tests/test_pdf_quality_html.py"
EJ, EM = "docs/inventory/entry_points.json", "docs/inventory/entry_points.md"

# (row, file, the text that finds the line, "reader" when the reader's section or the lane list's targets hold it, else "added")
PLACES = [
 ("INT-j12-7", VD, "    ee_part = ee_identifier or \"EE-000\"", "reader"),
 ("INT-j12-7", VD, "    return f\"{ee_part}_{author_part}_{year_part}.pdf\"", "reader"),
 ("INT-j12-7", VD, "            if new_path.exists() and new_path != old_path:", "reader"),
 ("INT-j12-7", VD, "            actual_path = pdf_dir / canon", "reader"),
 ("INT-j12-7", VD, "    ee_match = re.match(r\"^(EE-\\d+)\", stem)", "added"),
 ("INT-j12-7", TV, "        assert result == \"EE-000_Smith_2023.pdf\"", "reader"),
 ("INT-j12-8", VD, "        is_valid, reason = _validate_pdf(pdf_path)", "reader"),
 ("INT-j12-8", VD, "            actual_path = pdf_dir / canon", "reader"),
 ("INT-j12-8", VD, "            renamed.append((pdf_path, canonical_path, pid))", "added"),
 ("INT-j12-8", VD, "        if pid in paper_index:", "reader"),
 ("INT-j12-8", VD, "        if ee_id in ee_index:", "reader"),
 ("INT-j12-8", VD, "                    \"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?\",", "reader"),
 ("INT-j12-8", DB, "CREATE TABLE IF NOT EXISTS full_text_assets (\n    id                  INTEGER PRIMARY KEY,\n<HERE>    paper_id            INTEGER NOT NULL REFERENCES papers(id),", "reader"),
 ("INT-j12-8", PP, "            \"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1\",", "added"),
 ("INT-j12-9", QC, "               OR p.pdf_quality_check_status != 'AI_CHECKED')", "reader"),
 ("INT-j12-9", QC, "                           pdf_quality_check_status = 'AI_CHECKED'\n                       WHERE id = ?\"\"\",", "reader"),
 ("INT-j12-9", QI, "                        \"UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?\",", "reader"),
 ("INT-j12-9", "scripts/parse_expanded_corpus.py", "          AND p.pdf_quality_check_status = 'HUMAN_CONFIRMED'", "reader"),
 ("INT-j12-10", QH, "'PARSED', 'FT_ELIGIBLE', 'EXTRACTED', 'HUMAN_AUDIT_COMPLETE'\n        )\n<HERE>          AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL\n        ORDER BY p.ee_identifier\n    \"\"\").fetchall()\n    return [dict(r) for r in rows]\n\n\ndef _query_section2", "reader"),
 ("INT-j12-10", QH, "        WHERE p.pdf_quality_check_status = 'AI_CHECKED'", "reader"),
 ("INT-j12-10", QH, "          AND (p.pdf_ai_language != 'English' OR p.pdf_ai_content_type != 'full_manuscript')", "added"),
 ("INT-j12-10", QH, "        WHERE p.pdf_quality_check_status IN ('AI_CHECKED', 'HUMAN_CONFIRMED')", "reader"),
 ("INT-j12-10", QH, "             AND (pdf_ai_language != 'English' OR pdf_ai_content_type != 'full_manuscript')", "added"),
 ("INT-j12-10", QH, "    total_all = total_visible + finalized[\"confirmed\"] + finalized[\"excluded\"]", "reader"),
 ("INT-j12-10", QH, "  document.getElementById('countAttempt').textContent = attempt;\n<HERE>  document.getElementById('finalBtn').disabled = (needs > 0);", "added"),
 ("INT-j12-10", QC, "            stats[\"failed\"] += 1", "reader"),
 ("INT-i12-17", PP, "            pages.append(f\"<!-- Page {i + 1} -->\\n{text}\")", "reader"),
 ("INT-i12-17", PP, "            pages_md.append(f\"<!-- Page {page_num + 1} -->\\n{page_text}\")", "reader"),
 ("INT-i12-17", PP, "            if not stripped or (is_reroute and len(stripped) < scanned_threshold):", "reader"),
 ("INT-i12-17", PP, "    if not markdown or not markdown.strip():", "added"),
 ("INT-i12-17", PQ, "        \"is_empty\": not raw.strip(),", "reader"),
 ("INT-i12-17", PQ, "    if m[\"is_empty\"]:", "reader"),
 ("INT-i12-17", TF, "def test_T1_branch_17_cascade_empty(digital_pdf, db):", "reader"),
 ("INT-i12-17", TO, "def test_total_failure_still_writes_the_attempt_rows(digital_pdf, db):", "reader"),
]
INV = "regenerated, only if a line number it records moves"
# (row, file, the defs the fix would change or None, what the fix does there)
FIX = [
 ("INT-j12-7", VD, ["canonical_filename", "_match_file_to_paper", "verify_downloads"], "a name that holds the paper's own id when it has no ee_identifier, and a match rule that reads that name back"),
 ("INT-j12-7", TV, None, "new test; test_no_ee_id edited only if the EE-000 fallback goes"),
 ("INT-j12-7", EJ, None, INV), ("INT-j12-7", EM, None, INV),
 ("INT-j12-8", VD, ["verify_downloads", "_match_file_to_paper"], "record the path of the file that was validated; repoint only the asset row that describes it; the second half as ruled"),
 ("INT-j12-8", TV, None, "new tests"),
 ("INT-j12-8", EJ, None, INV), ("INT-j12-8", EM, None, INV),
 ("INT-j12-9", QC, ["_get_papers_to_check", "run_quality_check"], "leave HUMAN_CONFIRMED out of the selection, and out of the UPDATE"),
 ("INT-j12-9", TC, None, "new tests, the model call stubbed"),
 ("INT-j12-9", EJ, None, INV),
 ("INT-j12-10", QH, ["generate_quality_html", "main"], "the minimum fix: name and count the unclassified papers, keep Export Final off (one new query function beside)"),
 ("INT-j12-10", TH, None, "new tests of the generated text"),
 ("INT-j12-10", EJ, None, INV), ("INT-j12-10", EM, None, INV),
 ("INT-i12-17", PQ, ["compute_metrics"], "is_empty true for a text that is only page markers and separators"),
 ("INT-i12-17", PP, ["parse_pdf"], "the same text is unusable, so never selected"),
 ("INT-i12-17", TQ, None, "new test of the gate"),
 ("INT-i12-17", TF, None, "new test of the cascade, through the real page framing"),
 ("INT-i12-17", EJ, None, INV), ("INT-i12-17", EM, None, INV),
]
STANDS = {i: "STANDS" for i in IDS}
SHAPE = {i: "FAILS-FIRST" for i in IDS}
# T8: live database read or copied; writes under data/; loads a model; migration on a database not its own
FL2 = {i: "no no no no" for i in IDS}
UNCLEAR = {"INT-j12-8": "the second half (matches file to paper on the key alone): the row states no fix for it, and R596(d) puts the fix of key-alone joins with INT-i12-77, package P5"}


def rd(p): return open(p, encoding="utf-8").read()
def tsv(p): return list(csv.DictReader(open(p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE))
def cells(l): return [c.strip() for c in re.split(r"(?<!\\)\|", l.strip().strip("|"))] if l.startswith("|") else []


def kind(p):
    for pre, k in (("tests/", "TEST"), ("analysis/", "ANALYSIS"), ("engine/", "ENGINE"), ("scripts/", "ENGINE"), ("docs/", "DOCUMENT")):
        if p.startswith(pre): return k
    return "OTHER"


def at(path, anchor):
    t, bare = rd(path), anchor.replace("<HERE>", "")
    if t.count(bare) != 1: raise SystemExit(f"REFUSED: found {t.count(bare)} times in {path}: {bare!r}")
    n = t.count("\n", 0, t.index(bare) + max(anchor.find("<HERE>"), 0)) + 1
    return n, t.split("\n")[n - 1].strip()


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
    def seeds(path, q):
        if kind(path) not in ("ANALYSIS", "ENGINE"): return "n/a"
        r = reach.get((path, q))
        if r is None: raise SystemExit(f"REFUSED: {path}::{q} is not in the reach table")
        s = [x for x in ("PATH", "RESCREEN", "MEASURE") if r[x] == "yes"]
        return f"{q}: " + ("REACHED " + "+".join(s) if s else "not REACHED")
    print("== 2a. lane list")
    named = {}
    for i in IDS:
        L = next(r for r in lanes if r["id"] == i)
        sib = [f"{r['id']} ({r['lane']})" for r in lanes if r["unit_key"] == L["unit_key"] and r["id"] != i]
        print(f"{i}: class {L['class']}, {L['package']}, {L['state']}, {L['lane']}, unit {L['unit_key']}, others of the unit: {sib or 'none'}; targets {L['targets_second']}")
    print("== 2a. plan lines whose first cell is the id")
    for i in IDS:
        hits = plan_rows(plan, i); inv = [l for _, l in hits if len(cells(l)) == 6]
        if len(inv) != 1: raise SystemExit(f"REFUSED: {len(inv)} six-cell rows for {i}")
        L = next(r for r in lanes if r["id"] == i)
        named[i] = sorted(set(re.findall(r"\b(?:engine|scripts|analysis|tests|docs|review_specs|data)/[\w./-]*\w", inv[0] + " " + L["targets_first"] + " " + L["targets_second"])))
        print(f"{i}: {len(hits)} at {[n for n, _ in hits]}; holding **CLOSED**: {sum('**CLOSED**' in l for _, l in hits)}; paths named (T5): {named[i]}")
    print("== module levels of the ENGINE fix files, a reading")
    for p in OrderedDict.fromkeys(p for _, p, _, _ in FIX):
        if kind(p) == "ENGINE": print(f"{p} {seeds(p, '<module>')}")
    print("== 2b to 2d")
    out, verdict = [], OrderedDict()
    for i in IDS:
        fl = dict(zip(("live_read_or_copy", "writes_under_data", "loads_a_model", "migration_not_its_own"), FL2[i].split()))
        fx = [(p, d, w, [seeds(p, q) for q in d] if d else ["n/a"]) for r, p, d, w in FIX if r == i]
        nm = lambda p: "listed apart" if kind(p) in ("TEST", "DOCUMENT") else "NAMED" if p in named[i] else "NOT-NAMED"
        v = []
        if STANDS[i] != "STANDS": v.append("NOT-STANDING")
        if (o := [p for p, *_ in fx if nm(p) == "NOT-NAMED"]): v.append("OUTSIDE-NAMED: " + ", ".join(o))
        if (o := [f"{p}::{x}" for p, _, _, s in fx for x in s if ": REACHED" in x]): v.append("REACHED-LINE: " + ", ".join(o))
        if (o := [k for k, x in fl.items() if x == "yes" and k != "live_read_or_copy"]): v.append("FL2: " + ", ".join(o))
        if not v: v.append("FITS")
        if i in UNCLEAR: v.append("UNCLEAR: " + UNCLEAR[i])
        verdict[i] = "; ".join(v)
        U = next(r for r in lanes if r["id"] == i)["unit_key"]; f2 = "; ".join(f"{k} {x}" for k, x in fl.items())
        for r, p, a, src in PLACES:
            if r != i: continue
            n, line = at(p, a)
            out.append([i, U, "place", p, str(n), line, kind(p), nm(p), seeds(p, enclosing(p, n)) if kind(p) in ("ANALYSIS", "ENGINE") else "n/a",
                        STANDS[i], SHAPE[i], f2, verdict[i], "from the reader or the targets" if src == "reader" else "added by this read"])
        for p, d, w, s in fx:
            out.append([i, U, "fix file", p, "-", "-", kind(p), nm(p), "; ".join(s), STANDS[i], SHAPE[i], f2, verdict[i], ("at HEAD" if os.path.exists(p) else "new") + ": " + w])
    with open(out_p, "x", encoding="utf-8") as f:
        f.write("\t".join(["id", "unit_key", "what", "file", "line", "the_line", "kind", "named", "reached", "stands", "fl3_shape", "fl2_facts", "verdict", "note"]) + "\n")
        for r in out: f.write("\t".join(c.replace("\t", " ") for c in r) + "\n")
    pl = [r for r in out if r[2] == "place"]; ff = [r for r in out if r[2] == "fix file"]
    print(f"rows {len(IDS)}; places {len(pl)} ({sum(r[13].startswith('added') for r in pl)} added by this read); fix files {len(ff)}, distinct {len({r[3] for r in ff})} ({len({r[3] for r in ff if r[13].startswith('new')})} new)")
    vc = Counter(x.split(":")[0] for v in verdict.values() for x in re.split(r"; (?=[A-Z0-9-]+(?::|$))", v))
    for name, c in (("verdict (a row may have more than one)", vc), ("finding", Counter(STANDS.values())), ("FL3 shape", Counter(SHAPE.values())),
                    ("fix file kind", Counter(r[6] for r in ff)), ("fix file named", Counter(r[7] for r in ff))):
        print(f"by {name}: " + ", ".join(f"{k} {n}" for k, n in sorted(c.items())))
    print("fix files with a REACHED def: " + str(sum(": REACHED" in r[8] for r in ff)))
    for i in IDS: print(f"{i}: {verdict[i]} | {STANDS[i]} | {SHAPE[i]} | " + ", ".join(f"{r[3]} [{r[7]}]" for r in ff if r[0] == i))


def reachdiff(a, b):
    ta, tb = tsv(a), tsv(b)
    ra, rb = ({(r["path"], r["qualname"], r["kind"]): r for r in t} for t in (ta, tb))
    if len(ra) != len(ta) or len(rb) != len(tb): raise SystemExit("REFUSED: a key is not unique")
    v = ["PATH", "RESCREEN", "MEASURE", "SCHEMA", "any_seed_12ap_trace_T2"]; both = set(ra) & set(rb)
    print(f"lines {len(ta)} and {len(tb)}; keys in one only {len(set(ra) ^ set(rb))}; lines that differ {sum(ra[k] != rb[k] for k in both)}; verdict columns that differ {sum(ra[k][c] != rb[k][c] for k in both for c in v)}")
    d = {(p, q) for _, p, ds, _ in FIX if ds for q in ds}
    bad = [k for k in d if [ra[k + ("function",)][c] for c in v] != [rb[k + ("function",)][c] for c in v]]
    print(f"defs this read's fixes name {len(d)}; whose verdict differs: {bad or 'none'}")
    for k in sorted(set(ra) ^ set(rb)): print("  in one only: " + " ".join(k))


def readers():
    for i, (p, h) in READER.items():
        t = rd(p).split("\n"); a = next(n for n, l in enumerate(t) if l.startswith(f"### {h} "))
        b = next(n for n in range(a + 1, len(t)) if t[n].startswith("##"))
        print(f"== {i}: {p}, lines {a + 1} to {b}\n" + "\n".join(t[a:b]).rstrip() + "\n")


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
    for p, ds in defs.items():
        mod = p[:-3].replace("/", "."); base = os.path.basename(p); short = base[:-3]
        for d in ds:
            h = grep(rf"{re.escape(mod)}\.{d}[\"']|setattr\([^,]+, [\"']{d}[\"']")
            print(f"{p}::{d}: patched by name on {len(h)} lines"); [print("    " + l[:220]) for l in h]
        h = [l for l in grep(rf"{re.escape(base)}|{re.escape(p)}")]
        print(f"{base}: named as a file in tests/ on {len(h)} lines"); [print("    " + l[:220]) for l in h]
        h = [l for l in grep(r"getsource|sha256|read_text") if re.search(rf"\b{short}\b", l)]
        print(f"{short}: on a line with getsource, sha256 or read_text: {len(h)}"); [print("    " + l[:220]) for l in h]
    h = grep(r"parse_with_(pymupdf|vision)\", return_value=\"\s*\"")
    print(f"INT-i12-17: tests that fake pymupdf or vision with a blank string: {len(h)} lines"); [print("    " + l[:220]) for l in h]


def fill(tpl, plan_p, rows_p, out_p):
    plan, tab = rd(plan_p).split("\n"), tsv(rows_p)
    row = lambda m: "\n\n".join(f"Plan line {n} (a reading):\n\n> {l}" for n, l in plan_rows(plan, m[1]))
    def places(m):
        a = ["| place | line | quoted | reach | from |", "|---|---|---|---|---|"]
        for r in tab:
            if r["id"] == m[1] and r["what"] == "place":
                q = r["the_line"].replace("|", "\\|"); a.append(f"| `{r['file']}` | {r['line']} | `` {q} `` | {r['reached']} | {r['note']} |")
        b = ["", "| fix file | kind | named | reach | what |", "|---|---|---|---|---|"]
        b += [f"| `{r['file']}` | {r['kind']} | {r['named']} | {r['reached']} | {r['note']} |" for r in tab if r["id"] == m[1] and r["what"] == "fix file"]
        return "\n".join(a + b)
    t = re.sub(r"@@ROW ([\w-]+)@@", row, rd(tpl)); t = re.sub(r"@@PLACES ([\w-]+)@@", places, t)
    if "@@" in t: raise SystemExit("REFUSED: a mark is left")
    with open(out_p, "x", encoding="utf-8") as f: f.write(t)


if __name__ == "__main__":
    {f.__name__: f for f in (rows, reachdiff, readers, tests, fill)}[sys.argv[1]](*sys.argv[2:])

#!/usr/bin/env python3
"""12as-WBREAD (Phase A of the wording batch): the places of the batch's 29 rows at HEAD, each place's kind decided by program (T2), docstrings
in use (T3), reach (2d), each row's verdict (T4) and, for WORDING-ONLY rows, the proposed fix (T5).

Which places belong to a row, the proposed words, and the ALREADY-MET and UNCLEAR verdicts are CC's judgement, written below as data (PLACES,
JUDGED). Everything else is computed: a place's line is found by its anchor text (which must occur exactly once in its file); its kind comes from
the file's tokens and syntax tree for a .py file (COMMENT, DOCSTRING, STRING, CODE), else DOCUMENT or OTHER by T2's rule; a place marked new is
code a fix would add (a new test), kind CODE, line "-". Nothing under engine/, scripts/ or analysis/ is imported or executed: files are read as
text, tokenized and parsed.

usage, from the repository root:
  wbread_12as.py rows <lanes.tsv> <reach.tsv> <out rows.tsv>     the table and the figures (stdout)
  wbread_12as.py astcheck <scratch dir>                           2f: each WORDING-ONLY .py file's tree with docstrings removed, before and after
                                                                  the proposed fix on a scratch copy; then the control (one working line changed)
  wbread_12as.py testgrep                                         2g: tests/ grepped for each WORDING-ONLY place's file name and its old words"""
import ast, csv, io, os, re, subprocess, sys, tokenize
from collections import Counter, OrderedDict

ROOTS = ("engine/", "scripts/", "analysis/")
NEW = "NEW"


def P(row, path, anchor, old=None, new=None):
    """one place: the row, the file, the anchor text that finds it (NEW for code a fix would add), and for a WORDING-ONLY row the exact old
    text and the proposed new text (T5)"""
    return dict(row=row, path=path, anchor=anchor, old=old, new=new)


# CC's judgement: the places of each row, and the proposed words.
PLACES = [
    P("A-4a", "analysis/eval/run_qualgap01.py", "Point the shared client at `host`, disarm the restart branch, return version.",
      "    branch so a foreign experiment is protected whether or not this is set.\n    \"\"\"",
      "    branch so a foreign experiment is protected whether or not this is set.\n\n"
      "    It assigns `oc._client` and never restores it. That is safe only because this is\n"
      "    a one-shot CLI: nothing imports it and it opens no manifest (A-4a).\n    \"\"\""),
    P("A-5", "engine/elicitation/units.py", "**Layering note.** `analysis.provenance.segment` is imported rather than forked."),
    P("A-5", "engine/parsers/parse_quality.py", "imported (`analysis.provenance.segment.sentences`), following the precedent in"),
    P("A-8", "engine/utils/ollama_client.py", "# PROVISIONAL under CONST-PROV-01. Both ratios are tokens per character of",
      "# was cut.\nRATIO_MIN = 0.19",
      "# was cut.\n#\n# Measured on marked Pass-1 text in 12g (12g_RA-B.md RB-5; 12g_RB-A.md §7): 0.258\n"
      "# tokens per request character at the median, 0.297 at most, both above\n# RATIO_MIN (A-8, R564).\nRATIO_MIN = 0.19"),
    P("A-9", "docs/plan/ENGINE_REFACTOR_PLAN.md", "Class 3, P7, as a recorded measurement with no code change. Reopens if a review's parsed texts carry soft hyphens"),
    P("HK-ROOTDB", "evidence_engine.db", None),
    P("HK-12C", "analysis/eval/run_local_ab.py", "MODEL,\n    build_extraction_prompt,\n    extract_pass1_reasoning,"),
    P("HK-12C", "analysis/eval/smoke_regression01.py", "MODEL,\n    _LAST_PASS1_TELEMETRY,"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "   - Pass 2: `screen_paper(pass_number=2, role=\"primary\")` with same primary model, full exclusion criteria",
      "   - Pass 2: `screen_paper(pass_number=2, role=\"primary\")` with same primary model, full exclusion criteria",
      "   - Pass 2: `screen_paper(pass_number=2, role=\"primary\")` with the same primary model and the same simplified exclusion criteria; the two passes send byte-identical requests (INT-g12-5)"),
    P("HK-ARCH", "docs/architecture/modules.md", "ARM=\"openai_o4_mini_high\", reasoning_effort=high",
      "ARM=\"openai_o4_mini_high\", reasoning_effort=high", "the arm is the spec-declared name (`arm_name`; the `ARM` class constant was retired at C20), reasoning_effort=high"),
    P("HK-ARCH", "docs/architecture/modules.md", "ARM=\"anthropic_sonnet_4_6\", extended thinking",
      "ARM=\"anthropic_sonnet_4_6\", extended thinking", "the arm is the spec-declared name (`arm_name`; the `ARM` class constant was retired at C20), extended thinking"),
    P("HK-ARCH", "docs/architecture/state-machine.md", "pending → invalid_snippet ellipsis bridging detected (INVALID_SNIPPET_RE match)",
      "pending → invalid_snippet ellipsis bridging detected (INVALID_SNIPPET_RE match)",
      "pending → invalid_snippet ellipsis bridging detected (an INVALID_SNIPPET_RE match is necessary, not sufficient, since 7074305)"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "**Module:** `engine/agents/auditor.py`",
      "**Module:** `engine/agents/auditor.py`", "**Module:** `engine/agents/auditor.py`, over the event store (`papers.status` is not read)"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "2. **Candidate selection:** Papers at EXTRACTED with pending evidence spans",
      "2. **Candidate selection:** Papers at EXTRACTED with pending evidence spans",
      "2. **Candidate selection:** corpus papers whose processing axis reads `extracted`"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "**DB transitions:** EXTRACTED → AI_AUDIT_COMPLETE",
      "**DB transitions:** EXTRACTED → AI_AUDIT_COMPLETE",
      "**Events written:** processing `extracted` → `audited_ai`; `papers.status` is not moved (EXTRACTED and AI_AUDIT_COMPLETE are retired, R160b)"),
    P("HK-ARCH", "docs/architecture/workflow.md", "`run_pipeline.py` auto-completes after audit stage",
      "`run_pipeline.py` auto-completes after audit stage", "`run_pipeline.py` auto-completes after the audit stage when no paper is still `extracted`"),
    P("HK-ARCH", "docs/architecture/models.md", "**Model digest tracking:** `ollama.show()` captures exact model hash at extraction time.",
      "**Model digest tracking:** `ollama.show()` captures exact model hash at extraction time.",
      "**Model digest tracking:** `fetch_model_digest()` reads each model's digest from `/api/tags` through the engine client (U18; `get_model_digest` and its `ollama.show()` route are retired, C15), and the run manifest records it per stage."),
    P("HK-ARCH", "docs/architecture/modules.md", "- `get_model_digest(model_name)` — Exact model hash via `ollama.show()`",
      "- `get_model_digest(model_name)` — Exact model hash via `ollama.show()`",
      "- `fetch_model_digest(...)` (`ollama_client.py`) — the model's digest from `/api/tags` through the engine client (U18); `get_model_digest` is retired (C15)"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "**Model digest tracking:** Captures extractor + auditor model digests via `get_model_digest()` at run start.",
      "**Model digest tracking:** Captures extractor + auditor model digests via `get_model_digest()` at run start.",
      "**Model digest tracking:** Captures each stage's model digest via `fetch_model_digest()` (`/api/tags`, U18) when the run manifest is opened."),
    P("HK-ARCH", "docs/architecture/modules.md", "- `check_ollama_env()` — Validates required systemd env vars (OLLAMA_FLASH_ATTENTION, OLLAMA_MAX_LOADED_MODELS)",
      "- `check_ollama_env()` — Validates required systemd env vars (OLLAMA_FLASH_ATTENTION, OLLAMA_MAX_LOADED_MODELS)",
      "- `check_ollama_env()` — Validates the service's environment: `_CORRECTNESS_ENV`'s three variables (OLLAMA_FLASH_ATTENTION, OLLAMA_MAX_LOADED_MODELS, OLLAMA_KV_CACHE_TYPE) must match; `_PERFORMANCE_ENV`'s OLLAMA_NUM_PARALLEL is warned on"),
    P("HK-ARCH", "docs/architecture/pipeline.md", "- **Empty parsed text guard:** `parse_pdf()` raises `ValueError` if all three parser tiers return empty text",
      "- **Empty parsed text guard:** `parse_pdf()` raises `ValueError` if all three parser tiers return empty text",
      "- **Empty parsed text guard:** `parse_pdf()` raises `ParseFailed(parse_cascade_empty)` if all three parser tiers return empty text"),
    P("HK-WITHMODEL", "engine/core/effective_config.py", "\"\"\"A caller-named model (the preflight target, a `model=` override).\"\"\"",
      "\"\"\"A caller-named model (the preflight target, a `model=` override).\"\"\"",
      "\"\"\"A caller-named model: a `model=` override (the auditor, the vision parser, the PDF quality check).\n\n"
      "        Preflight does not use this; it resolves through `stage_config(model=)`.\n        \"\"\""),
    P("INT-g12-3", "engine/core/events.py", "`run_id` is required (R68). `run_marker` is accepted only from a migration.",
      "    `run_id` is required (R68). `run_marker` is accepted only from a migration.\n",
      "    `run_id` is required (R68). `run_marker` is accepted only from a migration.\n\n"
      "    `payload.state_at_write` is the state at the write, before any locate event: an\n"
      "    `asserted` claim carries \"asserted without locatable evidence\" even when it is\n"
      "    located a moment later. No reader uses it (RD-3; INT-g12-3).\n"),
    P("INT-g12-3", "engine/core/effective.py", "against; the reader does not consult it.",
      "against; the reader does not consult it.",
      "against; the reader does not consult it. It is the state at the write, before\nany locate event, so every `asserted` claim carries \"asserted without locatable\n"
      "evidence\", including one located a moment later (INT-g12-3)."),
    P("INT-g12-5", "engine/agents/screener.py", "Run dual-pass primary screening on all INGESTED papers.",
      "Run dual-pass primary screening on all INGESTED papers.",
      "Run dual-pass primary screening on all INGESTED papers.\n\n"
      "    The two passes send byte-identical requests (one model, one prompt, temperature\n"
      "    0, no seed), so pass 2 can differ from pass 1 only through the server's call\n"
      "    history. A long-standing design fact (RD-6, INT-g12-5); keeping, changing or\n"
      "    dropping pass 2 is decided at S4."),
    P("INT-i12-40", "engine/elicitation/prompts.py", "\"\"\"The Pass-2 user message that replaces the free-form reasoning trace.",
      "\"\"\"The Pass-2 user message that replaces the free-form reasoning trace.",
      "\"\"\"The Pass-2 priming text. It is nested inside the legacy Pass-2 wrapper, in the\n"
      "    place the free-form reasoning trace takes there; it does not replace the trace\n    message (the nesting is pinned by test)."),
    P("INT-i12-78", "engine/core/extraction_events.py", "then nothing in the run path calls this module.",
      "Built and tested here; the extractor is wired to it at the flip, after 2(d), so\nthat R111 (no dual write) and R112 (readers before writers) both hold. Until\n"
      "then nothing in the run path calls this module.",
      "The run path calls it: `extractor.extract_paper`, `record_failure` and\n`record_selection_refusals`, and `pipeline.extract_paper_elicited`. It was wired\n"
      "in at the flip, after 2(d), so that R111 (no dual write) and R112 (readers\nbefore writers) both hold."),
    P("INT-i12-79", "engine/core/selection.py", "This is the only caller of `reuse_key` in the engine.",
      "This is the only caller of `reuse_key` in the engine.", "`reuse_key` has two callers in the engine: this module and\n`extraction_events._identity`."),
    P("INT-i12-79", "engine/core/reuse_key.py", "**Consumer: session 9.** Nothing calls this in session 8 (R92).",
      "**Consumer: session 9.** Nothing calls this in session 8 (R92).",
      "**Consumers:** `selection` and `extraction_events._identity` (first wired in\nsession 9; R92)."),
    P("INT-i12-80", "engine/core/paper_state.py", "# joins the run faults `outcome_for_exception` propagates rather than maps",
      "# joins the run faults `outcome_for_exception` propagates rather than maps\n# (`engine/core/extraction_events.py`): `CodebookContractError`,\n"
      "# `ExhaustedWithoutRecord`, `EventRefused`, `RunAborted`, and now\n# `FileExistsError` (the R99 guard, `engine/parsers/pdf_parser.py`).",
      "# is raised on the parse path, which does not pass through\n# `outcome_for_exception` (`engine/core/extraction_events.py`). That function\n"
      "# re-raises the run faults of `run_fault_classes()` and maps everything else;\n# a `FileExistsError` reaching it would map to `REASON_UNCLASSIFIED_ERROR`."),
    P("INT-i12-81", "engine/core/events.py", "# the FK refuses an unknown arm, naming it",
      "return  # the FK refuses an unknown arm, naming it",
      "return  # the arms FK refuses an unknown arm: sqlite3.IntegrityError, naming nothing"),
    P("INT-i12-82", "engine/core/extraction_telemetry.py", "`outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted',",
      "    `outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted',\n    'incomplete_ceiling', 'contract_retry', 'contract_exhausted', 'error'.",
      "    `outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted',\n    'incomplete_ceiling', 'contract_retry', 'contract_exhausted',\n"
      "    'unparseable_retry', 'unparseable_exhausted', 'below_floor',\n    'input_exceeds_context', 'error'."),
    P("INT-i12-85", "engine/agents/extractor.py", "stamps it on every claim lands (slice 2(c)); nothing reads it yet.",
      "    `parsed_text_ref` is the text identity selection resolved (9b-2a). It is\n    accepted now so the call shape does not change when the event writer that\n"
      "    stamps it on every claim lands (slice 2(c)); nothing reads it yet.",
      "    `parsed_text_ref` is the text identity selection resolved (9b-2a). It is\n    passed to `legacy_record(parsed_text=...)` and to `extract_paper_elicited`,\n"
      "    which stamp it on every claim; a claim without it is refused."),
    P("INT-i12-86", "engine/agents/extractor.py", "# _ollama_chat_with_retry is kept as a thin pass-through for internal callers.",
      "# Retry and timeout logic now lives in engine.utils.ollama_client.ollama_chat.\n# _ollama_chat_with_retry is kept as a thin pass-through for internal callers.\n",
      "# Retry and timeout logic now lives in engine.utils.ollama_client.ollama_chat.\n"),
    P("INT-i12-88", "engine/agents/extractor.py", "spec: ReviewSpec (used for field ordering and schema hash).",
      "spec: ReviewSpec (used for field ordering and schema hash).",
      "spec: ReviewSpec (supplies `review_id` only, and only when no\n            codebook_path is given)."),
    P("INT-i12-89", "engine/agents/extractor.py", "# override must compare against its own review (MIGRATE R1).",
      "    # The codebook beside THIS database — a run under a data_root\n    # override must compare against its own review (MIGRATE R1).",
      "    # The codebook beside THIS database (MIGRATE R1); its hash is logged\n    # below and compared with nothing."),
    P("B12", "tests/test_cloud_extraction.py", "corpus = (\"FT_ELIGIBLE\", \"EXTRACTED\", \"AI_AUDIT_COMPLETE\","),
    P("C38", "tests/migrations/test_022_run_kinds_and_audit_tables.py", NEW),
    P("I20", "tests/test_ollama_preflight.py", "side_effect=ConnectionError(\"dead\")):\n                with patch(\"engine.utils.ollama_client._client.ps\",\n                           return_value={\"models\": []}):\n                    with pytest.raises(RuntimeError, match=\"pre-flight check failed\"):\n                        require_preflight([\"broken:7b\"]"),
    P("INT-l12-5", "engine/elicitation/pipeline.py", "own hash — `run_pass1` attached it to the exception (:145).",
      "own hash — `run_pass1` attached it to the exception (:145).",
      "own hash — `run_pass1` attached it to the exception (`exc.request_hash`)."),
    P("INT-l12-21", "engine/core/citation_guard.py", "\"\"\"An extraction carries a value with no evidence behind it.",
      "\"\"\"An extraction carries a value with no evidence behind it.",
      "\"\"\"An extraction carries a value the write boundary refuses: one with no\n    evidence behind it, a blank value, or a non-value token used as a value (the\n"
      "    codes are in the message; the class name is the narrowest of them)."),
    P("INT-m12-3", "tests/analysis/paper1/test_judge_pass2.py", "shutil.copy2(src_db, dest / \"review.db\")"),
    P("INT-m12-5", "tests/test_architecture_modules_doc.py", NEW),
    P("INT-p12-1", "tests/test_codebook_staleness.py", "shutil.copy2(LIVE_DB, dest)"),
    P("INT-p12-1", "tests/test_codebook_provenance.py", "shutil.copy2(LIVE_DB, dest)"),
    P("INT-ad12-3", "tests/test_background.py", "maybe_background(\"pipeline\", review_name=\"my_review\")"),
    P("INT-ad12-3", "engine/utils/background.py", "log_dir.mkdir(parents=True, exist_ok=True)"),
]

# CC's judgement: verdicts the kinds do not decide (T4), each with the line that shows it.
JUDGED = {
    "A-5": ("ALREADY-MET", "the row's own resolution is 'None; a layering decision. Documented in the module docstrings.', and the "
            "docstrings carry it: units.py's 'Layering note' and parse_quality.py's 'The segmenter itself IS imported' (the places)"),
    "A-9": ("ALREADY-MET", "ruled (R572) 'a recorded measurement with no code change', and the plan's row records it (the place)"),
    "I20": ("ALREADY-MET", "the one fix the row names, patching the live `ps` read in test_raises_on_failure, is in place (the place, "
            "tests/test_ollama_preflight.py); the rest of the row is a measurement of gate time with no fix named"),
}


def kind_py(text, path, anchor):
    """(line, kind, docstring node line or None) for the anchor's first character, from tokens and the syntax tree"""
    off = text.index(anchor)
    line = text.count("\n", 0, off) + 1
    col = off - (text.rfind("\n", 0, off) + 1)
    tree = ast.parse(text, path)
    doclines = set()
    for node in [tree] + [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]:
        b = getattr(node, "body", [])
        if b and isinstance(b[0], ast.Expr) and isinstance(b[0].value, ast.Constant) and isinstance(b[0].value.value, str):
            doclines.add((b[0].lineno, b[0].end_lineno))
    for tok in tokenize.generate_tokens(io.StringIO(text).readline):
        (sl, sc), (el, ec) = tok.start, tok.end
        inside = (sl, sc) <= (line, col) < (el, ec) or ((sl, sc) <= (line, col) and (line, col) <= (el, ec) and sl == el == line and sc <= col < ec)
        if not inside: continue
        if tok.type == tokenize.COMMENT: return line, "COMMENT"
        if tok.type == tokenize.STRING or tok.type in (getattr(tokenize, "FSTRING_START", -1), getattr(tokenize, "FSTRING_MIDDLE", -1)):
            return line, ("DOCSTRING" if any(a == sl and b == el for a, b in doclines) else "STRING")
        return line, "CODE"
    return line, "CODE"


def named_by_code(path):
    base = os.path.basename(path)
    r = subprocess.run(["grep", "-rlF", "--include=*.py", base, *[r.rstrip("/") for r in ROOTS]], capture_output=True, text=True)
    return [l for l in r.stdout.split("\n") if l]


def place_kind(p):
    path, anchor = p["path"], p["anchor"]
    if anchor == NEW:
        return "-", "CODE" if path.endswith(".py") else "OTHER", "a new file a fix would add (absent at HEAD)" if not os.path.exists(path) else "new code in an existing file"
    if path.endswith(".py"):
        text = open(path, encoding="utf-8").read()
        if text.count(anchor) != 1: raise SystemExit(f"REFUSED: anchor found {text.count(anchor)} times in {path}: {anchor!r}")
        line, kind = kind_py(text, path, anchor)
        return line, kind, ""
    if anchor is None:
        return "-", ("DOCUMENT" if path.startswith("docs/") else "OTHER"), "the whole file"
    text = open(path, encoding="utf-8").read()
    if text.count(anchor) != 1: raise SystemExit(f"REFUSED: anchor found {text.count(anchor)} times in {path}: {anchor!r}")
    line = text.count("\n", 0, text.index(anchor)) + 1
    if path.startswith("docs/"): return line, "DOCUMENT", ""
    if path.endswith((".md", ".txt")) and not named_by_code(path): return line, "DOCUMENT", ""
    return line, "OTHER", ""


def doc_in_use(path):
    """lines of the file that hold the name __doc__ (a NAME or attribute token)"""
    text = open(path, encoding="utf-8").read()
    return [t.start[0] for t in tokenize.generate_tokens(io.StringIO(text).readline) if t.type == tokenize.NAME and t.string == "__doc__"]


def enclosing(path, line):
    tree = ast.parse(open(path, encoding="utf-8").read(), path)
    best = None
    def walk(node, prefix):
        nonlocal best
        for ch in ast.iter_child_nodes(node):
            if isinstance(ch, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                q = f"{prefix}.{ch.name}" if prefix else ch.name
                first = min([ch.lineno] + [d.lineno for d in ch.decorator_list])
                if first <= line <= ch.end_lineno: best = q
                walk(ch, q)
            else:
                walk(ch, prefix)
    walk(tree, "")
    return best or "<module>"


def rows(lanes_p, reach_p, out_p):
    lanes = {r["id"]: r for r in csv.DictReader(open(lanes_p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE)}
    reach = {(r["path"], r["qualname"]): r for r in csv.DictReader(open(reach_p, encoding="utf-8"), delimiter="\t", quoting=csv.QUOTE_NONE)}
    by_row = OrderedDict()
    for p in PLACES:
        line, kind, note = place_kind(p)
        use = "-"
        if kind == "DOCSTRING":
            d = doc_in_use(p["path"]); use = f"IN-USE ({p['path']} holds __doc__ at {d})" if d else "not in use (no __doc__ in the file)"
        reached = "n/a (not a .py file under the three roots)"
        if p["path"].endswith(".py") and p["path"].startswith(ROOTS):
            if line == "-": reached = "n/a (new code)"
            else:
                q = enclosing(p["path"], line); r = reach.get((p["path"], q))
                seeds = [s for s in ("PATH", "RESCREEN", "MEASURE") if r and r[s] == "yes"]
                reached = f"{q}: " + (("REACHED " + "+".join(seeds)) if seeds else ("not REACHED" if r else "not in the reach table"))
        src_line = "-"
        if line != "-": src_line = open(p["path"], encoding="utf-8").read().split("\n")[line - 1].strip()
        by_row.setdefault(p["row"], []).append(dict(p, line=line, kind=kind, use=use, reached=reached, src=src_line, note=note))
    out = []
    verdicts = OrderedDict()
    for rid, places in by_row.items():
        if rid in JUDGED:
            v, why = JUDGED[rid]
        else:
            bad = [pl for pl in places if pl["kind"] in ("STRING", "CODE", "OTHER") or pl["use"].startswith("IN-USE")]
            v = "NEEDS-WORKING-LINE" if bad else "WORDING-ONLY"
            why = ("; ".join(f"{pl['path']}:{pl['line']} is {pl['kind']}" + (" in use" if pl['use'].startswith("IN-USE") else "") for pl in bad)
                   if bad else "every place COMMENT, DOCSTRING or DOCUMENT, none in use")
        verdicts[rid] = (v, why)
        L = lanes[rid]
        for pl in places:
            fix = pl["new"] if v == "WORDING-ONLY" and pl["new"] is not None else "-"
            out.append([rid, L["class"], L["package"], L["unit_key"], L["wording_on_path"], pl["path"], str(pl["line"]), pl["src"], pl["kind"],
                        pl["use"], pl["reached"], v, why, fix.replace("\n", "\\n")])
    head = ["id", "class", "package", "unit_key", "lane_list_mark", "file", "line", "the_line", "kind", "docstring_in_use", "reached", "verdict",
            "verdict_because", "proposed_fix"]
    with open(out_p, "x", encoding="utf-8") as f:
        f.write("\t".join(head) + "\n")
        for r in out: f.write("\t".join(" ".join(c.replace("\t", " ").split("\n")) if i != 13 else c.replace("\t", " ") for i, c in enumerate(r)) + "\n")
    ids = list(lanes_order(lanes_p, by_row))
    print(f"rows {len(by_row)}; places {len(out)}")
    print("rows by verdict: " + ", ".join(f"{k} {v}" for k, v in sorted(Counter(v for v, _ in verdicts.values()).items())))
    for k in ("WORDING-ONLY", "NEEDS-WORKING-LINE", "ALREADY-MET", "UNCLEAR"):
        print(f"  {k}: " + ", ".join(r for r in ids if verdicts[r][0] == k))
    print("places by kind: " + ", ".join(f"{k} {v}" for k, v in sorted(Counter(r[8] for r in out).items())))
    print("DOCSTRING places in use: " + str(sum(1 for r in out if r[9].startswith("IN-USE"))))
    rc = Counter("not REACHED" if "not REACHED" in r[10] else ("REACHED" if ": REACHED" in r[10] else r[10].split(" (")[0]) for r in out)
    print("places by reach: " + ", ".join(f"{k} {v}" for k, v in sorted(rc.items())))
    for rid in ids:
        print(f"{rid}: {verdicts[rid][0]} — {verdicts[rid][1]}")


def lanes_order(lanes_p, by_row):
    return [r for r in by_row]


def strip_docstrings(tree):
    for node in [tree] + [n for n in ast.walk(tree) if isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef))]:
        b = node.body
        if b and isinstance(b[0], ast.Expr) and isinstance(b[0].value, ast.Constant) and isinstance(b[0].value.value, str):
            node.body = b[1:] or [ast.Pass()]
    return ast.dump(tree, include_attributes=False)


def astcheck(sdir):
    os.makedirs(sdir, exist_ok=False)
    wording = {p["row"] for p in PLACES if p["new"] is not None}
    files = OrderedDict()
    for p in PLACES:
        if p["new"] is not None and p["path"].endswith(".py") and p["row"] not in JUDGED: files.setdefault(p["path"], []).append(p)
    allok = True
    for path, ps in files.items():
        text = open(path, encoding="utf-8").read(); new = text
        for p in ps:
            if new.count(p["old"]) != 1: raise SystemExit(f"REFUSED: old text found {new.count(p['old'])} times in {path} ({p['row']})")
            new = new.replace(p["old"], p["new"])
        dst = os.path.join(sdir, path.replace("/", "__"))
        open(dst, "x", encoding="utf-8").write(new)
        eq = strip_docstrings(ast.parse(text)) == strip_docstrings(ast.parse(new))
        allok &= eq
        print(f"{path}: {len(ps)} place(s) applied to {dst}; tree without docstrings {'equal' if eq else 'NOT EQUAL'} before and after")
    # control: one working line changed on a scratch copy
    path = "engine/utils/ollama_client.py"; text = open(path, encoding="utf-8").read()
    ctl = text.replace("RATIO_MIN = 0.19", "RATIO_MIN = 0.20", 1)
    open(os.path.join(sdir, "control__ollama_client.py"), "x", encoding="utf-8").write(ctl)
    c = strip_docstrings(ast.parse(text)) == strip_docstrings(ast.parse(ctl))
    print(f"CONTROL {path} with RATIO_MIN = 0.19 changed to 0.20: tree without docstrings {'equal (UNPROVEN)' if c else 'not equal, as planted'}")
    print(f"ASTCHECK {'PASS' if allok and not c else 'FAIL'}")


def testgrep():
    for p in PLACES:
        if p["new"] is None or p["row"] in JUDGED: continue
        base = os.path.basename(p["path"])
        r = subprocess.run(["grep", "-rnF", "--include=*.py", base, "tests/"], capture_output=True, text=True)
        hits = [l for l in r.stdout.split("\n") if l]
        words = [w.strip().strip('"').strip() for w in p["old"].split("\n") if len(w.strip()) > 25]
        wh = []
        for w in words:
            r2 = subprocess.run(["grep", "-rnF", "--include=*.py", w, "tests/"], capture_output=True, text=True)
            wh += [l for l in r2.stdout.split("\n") if l]
        print(f"{p['row']} {p['path']}: file name '{base}' in tests/: {len(hits)}; old words in tests/: {len(wh)}")
        for l in hits + wh: print(f"    {l[:220]}")


if __name__ == "__main__":
    if sys.argv[1] == "rows": rows(*sys.argv[2:5])
    elif sys.argv[1] == "astcheck": astcheck(sys.argv[2])
    elif sys.argv[1] == "testgrep": testgrep()

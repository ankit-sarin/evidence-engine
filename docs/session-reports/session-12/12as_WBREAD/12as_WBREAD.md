# 12as-WBREAD — the package read (Phase A) of the wording batch

*Read-only read-out, session 12as, 2026-12-21 UTC. Item 0 `79b6e03` (SL2's dated line; R893 and R894 as Blocks 291 and 292; the brief file). Engine tree equal to `300d3b6`'s. No row is fixed, marked, closed, moved or noted. No gate, no pytest, no model call, no live write. Every count is computed by a program in this directory and quoted from its output; which places belong to a row, the proposed words, and the ALREADY-MET and UNCLEAR verdicts are CC's judgement, written as data in `wbread_12as.py` (`PLACES`, `JUDGED`). This read-out recommends nothing as decided.*

Files beside it:

- `rows_12as_wbread.tsv` is the table: one line per place, 48 lines with the header. Its columns are row id, class, package, unit key, lane-list mark, file, line, the line, kind, docstring in use, reached, verdict, why, and the proposed fix with its newlines written `\n`.
- `wbread_12as.py` makes the table (`rows`), the tree comparison (`astcheck`) and the test grep (`testgrep`).
- `units_12as.py` makes section (2).
- `rows_extract.py` finds each row's lane-list columns and plan lines (section 2a).

## (1) The blocking answers

From `wbread_12as.py rows`, quoted:

```
rows 29; places 47
rows by verdict: ALREADY-MET 3, NEEDS-WORKING-LINE 8, WORDING-ONLY 18
  WORDING-ONLY: A-4a, A-8, HK-ARCH, HK-WITHMODEL, INT-g12-3, INT-g12-5, INT-i12-40, INT-i12-78, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-85, INT-i12-86, INT-i12-88, INT-i12-89, INT-l12-5, INT-l12-21
  NEEDS-WORKING-LINE: HK-ROOTDB, HK-12C, B12, C38, INT-m12-3, INT-m12-5, INT-p12-1, INT-ad12-3
  ALREADY-MET: A-5, A-9, I20
  UNCLEAR:
```

**The 18 WORDING-ONLY rows.**

- Every place of these rows is a COMMENT, DOCSTRING or DOCUMENT place, and no docstring among them is read through `__doc__`.
- Their proposed words are in the table's last column. They are proposals for the package brief and are not applied.
- HK-ARCH holds 13 of the 47 places, all lines of `docs/architecture/`.

**The 8 NEEDS-WORKING-LINE rows, each with the place that makes it so.**

| row | place | kind | what the fix is |
|---|---|---|---|
| HK-ROOTDB | `evidence_engine.db` (0 B, untracked, ignored by `.gitignore`'s `*.db`) | OTHER | removing a file; no commit can carry it, since git does not track it |
| HK-12C | `analysis/eval/run_local_ab.py:34` and `analysis/eval/smoke_regression01.py:28`, `MODEL,` in `from engine.agents.extractor import (` | CODE | `engine/agents/extractor.py` defines no `MODEL`; the sort's test is "run_local_ab.py and smoke_regression01.py import without error, or are gone" |
| B12 | `tests/test_cloud_extraction.py:88`, `corpus = ("FT_ELIGIBLE", "EXTRACTED", "AI_AUDIT_COMPLETE",` | CODE | a test fixture's status tuple |
| C38 | a new test beside `tests/migrations/test_022_run_kinds_and_audit_tables.py` | CODE | the five postconditions as tests |
| INT-m12-3 | `tests/analysis/paper1/test_judge_pass2.py:478`, `shutil.copy2(src_db, dest / "review.db")` | CODE | the fixture's copy through the online backup API |
| INT-m12-5 | a new test (no file at HEAD) | CODE | the sort's test: every script on disk has a row in `modules.md`, and every row not marked retired names a file that exists |
| INT-p12-1 | `tests/test_codebook_staleness.py:95` and `tests/test_codebook_provenance.py:30`, `shutil.copy2(LIVE_DB, dest)` | CODE | fewer full copies of the live database per run |
| INT-ad12-3 | `tests/test_background.py:111`, `maybe_background("pipeline", review_name="my_review")`, and `engine/utils/background.py:50`, `log_dir.mkdir(parents=True, exist_ok=True)` (REACHED PATH+RESCREEN) | CODE | the test makes `data/my_review/logs/` for real; `data/my_review`, `data/myreview` and `data/review` exist on disk |

Seven of the eight are the rows the 12ap sort gave `fix_touches` "tests" or "analysis docs": B12, C38, INT-m12-3, INT-m12-5, INT-p12-1, INT-ad12-3 and HK-12C. The lane tool put them in the wording batch because both reads gave them targets NONE: the reads looked for engine targets, and a test file is not one.

**The 3 ALREADY-MET rows** (CC's judgement, each with the line that shows it):

- **A-5.** The row's own resolution is "None; a layering decision. Documented in the module docstrings." The docstrings carry it:
  - `engine/elicitation/units.py:21`: "**Layering note.** `analysis.provenance.segment` is imported rather than forked."
  - `engine/parsers/parse_quality.py:17`: "imported (`analysis.provenance.segment.sentences`), following the precedent in".
  - `engine/elicitation/contracts.py` imports the segmenter (line 52) and its docstring does not mention it (finding 5).
- **A-9.** Ruled by R572 "a recorded measurement with no code change". The plan's row records it at line 475: "Class 3, P7, as a recorded measurement with no code change. Reopens if a review's parsed texts carry soft hyphens".
- **I20.** The one fix the row names is in place: `test_raises_on_failure` patches the live `ps` read at `tests/test_ollama_preflight.py:226`, `with patch("engine.utils.ollama_client._client.ps",`. R785(f)'s note records the same. The rest of the row is a measurement of gate time, and it names no fix.

**UNCLEAR:** none. HK-12C's own words, "The 12c notes", place nothing (finding 2). The row is placed by the 12ap sort's reading of it, the two broken imports.

## (2) Units (FL9)

From `units_12as.py`: "units 21; units holding a SLOW row 0". Twenty of the 21 units hold batch rows only.

The one that does not is `core-docstring-batch`. It holds the batch rows HK-WITHMODEL, INT-g12-3, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82 and INT-l12-21, and two FAST, OPEN rows outside the batch, INT-i12-55 and INT-i12-83. No unit of the batch goes slow by FL9.

## (3) Places by kind and by reach

From `wbread_12as.py rows`:

```
places by kind: CODE 11, COMMENT 6, DOCSTRING 15, DOCUMENT 14, OTHER 1
DOCSTRING places in use: 0
places by reach: REACHED 20, n/a 23, not REACHED 4
```

- **Reach** is read in the reach table made by `12ap_RELANE/reach_12ap_relane.py` at this HEAD (finding 1). The 23 n/a places are documents, tests, the `.db` file and the two new tests.
- **The 4 not REACHED:**
  - A-4a's `run_qualgap01.py::bind_runtime`;
  - HK-12C's two module-level imports in `analysis/eval/`;
  - INT-g12-5's `screener.py::run_screening`.
- **Against the lane list's WORDING-ON-PATH marks:**
  - Every place of a row the lane list marks WORDING-ON-PATH is REACHED, and every REACHED wording place is in a row so marked.
  - Two exceptions are ALREADY-MET rows, not marked: A-5's two module docstrings (REACHED PATH+RESCREEN+MEASURE).
  - INT-ad12-3's `background.py:50` is CODE, REACHED PATH+RESCREEN, in a row the lane list does not mark.

## (4) What the package's program check will stand on (2f)

- **The pin tuples.** `12l_U04/pin_tuples.py review_specs/surgical_autonomy.yaml data/surgical_autonomy/extraction_codebook.yaml` is byte-equal to `12ar_close/pin_tuples_close.json` ("pin tuples BYTE-EQUAL").
- **The engine tree.** `git diff --stat 300d3b65389cb2666f1e79bef74252ee060ac809 HEAD -- engine tests scripts analysis review_specs` prints nothing.
- **The tree comparison** (`wbread_12as.py astcheck`). Each of the 15 `.py` files that holds a WORDING-ONLY place had its proposed fix applied to a scratch copy, the repository file untouched. Each read "tree without docstrings equal before and after". The control, `ollama_client.py` with `RATIO_MIN = 0.19` changed to `0.20` on a scratch copy, read "not equal, as planted". The program printed "ASTCHECK PASS", so the comparison is proved.

## (5) Tests that read a place's file (2g)

From `wbread_12as.py testgrep`:

- **No test in `tests/` holds any of the old words** a proposed fix would change: "old words in tests/: 0" for every WORDING-ONLY place.
- **No `docs/architecture/` file name appears in `tests/`.**
- **Tests that read a WORDING-ONLY place's file as text,** each hit quoted:
  - `tests/test_extraction_events.py:565`, `home = REPO / "engine" / "core" / "paper_state.py"`, in `test_t12_the_reason_codes_are_spelled_only_in_the_vocabulary`. It refuses a reason code in quotes in any engine file but `paper_state.py`. The proposed words add no quoted `REASON_*` value to any other engine file; this was checked by program on the scratch copies (finding 7).
  - `tests/test_selection.py:249`, `home = REPO / "engine" / "core" / "events.py"`, in `test_t9_no_module_reads_a_payload_by_a_literal_key_name`. It reads every engine file's text for a payload read by a literal key name. `events.py` and `reuse_key.py` are excluded, and no proposed word is a payload read.
  - `tests/test_reuse_key.py:58`, `if "reuse_key(" in f.read_text() and f.name != "reuse_key.py"]`, and line 59 `assert sorted(callers) == ["engine/core/extraction_events.py", "engine/core/selection.py"]`. No proposed word contains `reuse_key(`.
  - `tests/test_codebook_loader.py:99`, `for rel in ("engine/agents/extractor.py", "engine/elicitation/classes.py",`. It refuses two glob strings, and no proposed word holds them.
  - `tests/test_effective_config.py:158–159`, which parses `screener.py`, `extractor.py` and `pipeline.py` as syntax trees. Section (4) found their trees without docstrings unchanged.
  - `tests/test_lock_census.py:49–50` and `137–138`, which name `ollama_client.py`, `extractor.py` and `screener.py` for the lock census, a syntax-tree read.
  - `tests/test_u18_one_host.py:111` and `142`, which name `extractor.py` and `ollama_client.py`.
  - `tests/test_review_paths.py:179`, `"analysis/eval/run_qualgap01.py",`.
- **No test pins a WORDING-ONLY place's file by hash** among the hits.
- These are readings for the package's suite run (FL5), and decide nothing here.

## (6) Method

1. **Row list (2a).** `12ap_RELANE/lanes_12ap_relane.py report` on `lanes_12ap_relane.tsv` printed "FAST rows whose targets are all WORDING or NONE in both reads (the wording batch): 29 (0 / 0 / 29); WORDING-ON-PATH among them 15". Its 29 ids equal T1's in the same order. `rows_extract.py` read each row's class, package, state, lane, mark and unit key from the lane list, and found its plan rows by first cell: all 29 are class 3, P7, OPEN, FAST. Each row's text, from its first plan row, is in the appendix.
2. **Places (2c).** For each row, CC placed every location where its wording stands at HEAD or where its fix would go, by reading the row, its dated notes and the code. Each place is located by an anchor text that must occur exactly once in its file; the program refuses otherwise. The kind is the program's:
   - `.py` files: from `tokenize` and `ast` (T2).
   - Other files: DOCUMENT under `docs/` or for an unnamed `.md`/`.txt`, else OTHER.
   - Code a fix would add: CODE.

   Nothing under `engine/`, `scripts/` or `analysis/` was imported or executed. In-use (T3) is whether the file holds the name `__doc__`.
3. **Reach (2d).** The enclosing def of each `.py` place under the three roots is found by `ast` and looked up in the reach table.
4. **Verdict (2e).** T4's rule, by program, from the kinds, with CC's ALREADY-MET judgements (`JUDGED`).

## (7) Findings (listed, not acted on)

1. **The reach table predates `300d3b6`.** `reach_12ap_relane.py`, run at this HEAD into scratch, is not byte-equal to `12ap_RELANE/reach_12ap_relane.tsv`. Six lines differ, all in `engine/core/locator.py`'s `first`/`last` columns, and every reach column is equal. `300d3b6` (U42) changed `locator.py` after the table was committed at `7ebe5c4`. This read uses the new table (sha256 `930df3db…17f8`, in scratch).
2. **HK-12C's own words, "The 12c notes", name nothing a read can place.** The row is placed by the 12ap sort's finding 5 (`12ap_SORT.md:489`), the two broken `MODEL` imports, as R867(g) put it.
3. **The batch holds seven rows whose fix is in test code or `analysis/` code.** These are B12, C38, INT-m12-3, INT-m12-5, INT-p12-1, INT-ad12-3 and HK-12C, plus HK-ROOTDB, the removal of an untracked file. None can be fixed in comments, docstrings or documents alone (FL4's wording-row test).
4. **INT-l12-21's class name.** The row says the class name and the first line of its docstring are narrower than what it carries. Only the first line is a wording place; renaming `UncitedValueError` would be a working-line change. The proposal changes the docstring only and says so.
5. **A-5's "Documented in the module docstrings."** Two of the three importing modules document the layering. `engine/elicitation/contracts.py` imports the segmenter and its docstring does not mention it.
6. **INT-i12-82's list misses one more outcome.** `extraction_telemetry.record_call`'s docstring also omits `below_floor`, which `extractor.py:893` passes as `outcome="below_floor"`. The proposal lists it with the row's three.
7. **HK-ARCH's notes cite line numbers that have moved, and miss one stale line.**
   - The notes' `modules.md:376` (the digest route) is at line 379, and their `modules.md:381` (the checked variables) is at line 384.
   - `docs/architecture/pipeline.md:142` also says "raises `ValueError`" for an empty cascade. The notes do not name it.
   - The R650(g) note's global `CLAUDE.md` "300s" is outside this repository and is not a place.
8. **HK-ARCH's lead clause, "the retired auditor."** `engine/agents/auditor.py` exists at HEAD (`with_model` is called from it at line 72). What is stale is `pipeline.md` §10's selection and transitions, as R682(c)(ii) records.
9. **Two FAST rows outside the batch share a unit.** INT-i12-55 and INT-i12-83 share `core-docstring-batch` with seven batch rows (section (2)).

## (8) What could not be established read-only

- **Whether each proposed wording is true in every detail of behaviour.** Each was written from the row, its notes and a read of the code at HEAD. That holds particularly for HK-ARCH's §10 lines on the auditor's selection and events. The package's review (FL6) is where they are checked.
- **Whether the suite passes with the proposed words applied.** No pytest was run. Section (5) lists the tests that read the files as text.
- **Whether HK-ROOTDB's empty file is used by anything outside the repository's code.** No code under the three roots names `evidence_engine.db` as a path that the reach table follows; a reading only.

## Appendix: each row's text at HEAD (its first plan row, found by first cell)

**A-4a** (plan line 469, a reading):

| A-4a | `run_qualgap01.bind_runtime` assigns `oc._client` and never restores it — in a one-shot CLI nothing imports and that opens no manifest. → None needed; note only. | 3 | P7 (Class 3, R540) | R541 — no ruling of its own; as the 12f table proposed | `12f_triage_rows.md` |

**A-5** (plan line 471, a reading):

| A-5 | Three engine imports of `analysis.provenance.segment.sentences` (`elicitation/units.py`, `elicitation/contracts.py`, `parsers/parse_quality.py` — the last on the unconditional parse path). The elicited path does **not** use `analysis/eval/elicit01/units.py`; it has its own port. Documented in the module docstrings. → None; a layering decision. | 3 | P7 | R530 | `12f_triage_rows.md` *Note 2026-10-11 (12l-R612, R612(q)):* handoff obligation, with no change of class or package — R612(q): "U01's and U04's handoffs first read A-5, INT-i12-39 and INT-i12-40. Any part of them that changes text inside the pin rides in that unit (R543 form)." |

**A-8** (plan line 474, a reading):

| A-8 | Token inflation from `[Sn]` markers against the input-fit estimate — **n/a — measured in 12g**. | — (measured in 12g; the 12f table gives it no class) | — (12g runtime discovery, R540) | — (classed after 12g's measurement, R509) | `12f_triage_rows.md` *Note 2026-10-08 (12g close, R564):* measured (`12g_RA-B.md` RB-5; `12g_RB-A.md` §7): 0.258 tokens per request character at the median on marked Pass-1 text, 0.297 at most, against the guard's 0.19 floor. Class 3, P7: record the measured ratio beside the provisional constants. |

**A-9** (plan line 475, a reading):

| A-9 | Hyphenation / soft-hyphen / ligature misses — **n/a — measured in 12g**. | — (measured in 12g; the 12f table gives it no class) | P1 (locator-2, from 12g's measurements) | R534 | `12f_triage_rows.md` *Note 2026-10-08 (12g close, R563):* 0 on Rehearsal A's sample (`12g_RA-B.md` §7). Decided after the 12h read RD-2. *Note 2026-10-09 (12h rulings, R572):* RD-2 read (`12h_RD-2.md`): of 3,562 Run 6 legacy spans, de-hyphenation, ligature folding and soft-hyphen removal recover 0 each; no parsed text contains a soft hyphen. Class 3, P7, as a recorded measurement with no code change. Reopens if a review's parsed texts carry soft hyphens or line-break hyphenation. No locator-2 before the tag. |

**HK-ROOTDB** (plan line 488, a reading):

| HK-ROOTDB | Root-level `evidence_engine.db`, 0 B | 3 | P7 | the retention ledger (R338) |

**HK-12C** (plan line 489, a reading):

| HK-12C | The 12c notes | 3 | P7 | the 12e closure's "Next" |

**HK-ARCH** (plan line 490, a reading):

| HK-ARCH | Architecture docs still describe the retired auditor | 3 | P7 | the 12e closure's "Next" *Note 2026-10-09 (12h rulings, R570):* ADJ-RD6-1 folds in (`12h_RD-6.md`: `docs/architecture/pipeline.md` describes pass 2 as using "full exclusion criteria", which no commit implements); no new row. *Note 2026-10-15 (12o-U12-C6 resume):* `docs/architecture/modules.md`'s entries for `OpenAIExtractor` and `AnthropicExtractor` still give `ARM=` class constants, retired at C20 (`tests/test_effective_config.py::test_no_cloud_extractor_carries_a_class_constant_arm` pins their absence); recorded here, the file not edited. *Note 2026-10-15 (12p-CLOSE, R650(g)):* F5 (`12p_U13A.md` §8): the global CLAUDE.md's "300s" for a 32B model is stale against `ollama_client.py:68`'s `900.0`; the code is the fact. No row. *Note 2026-10-19 (12s-U15A item 0, R676(d)(i)):* `docs/architecture/state-machine.md`'s line "pending → invalid_snippet ellipsis bridging detected (INVALID_SNIPPET_RE match)" is stale for `audit_span` since `7074305`: a regex match is necessary but no longer sufficient (`12s_U14B.md` F5). *Note 2026-10-20 (12t-CLOSE, R682(c)(ii)):* `docs/architecture/pipeline.md` §10 AUDIT predates the event store and is stale independent of U15 (`12t_U15B.md` §6, finding 1): "**Module:** `engine/agents/auditor.py`", "2. **Candidate selection:** Papers at EXTRACTED with pending evidence spans", "**DB transitions:** EXTRACTED → AI_AUDIT_COMPLETE". Recorded here, the file not edited. **2026-10-22** (R691(c)): `docs/architecture/workflow.md:20` ("`run_pipeline.py` auto-completes after audit stage") is incomplete since `2c3822b`: the stage completes only when no paper is still `extracted`. `pipeline.md` §10's staleness is already recorded here (R682(c)(ii)). Neither file is edited before P7; CLAUDE.md is not edited (CLAUDE.md:99 reads true). *Note 2026-10-28 (12y-U18B item 0, R721(e)):* three architecture lines describe the retired digest route (`12y_U18A.md` finding 8): `docs/architecture/models.md:89` ("`ollama.show()` captures exact model hash"), `modules.md:376` ("`get_model_digest(model_name)` — Exact model hash via `ollama.show()`") and `pipeline.md:227`. The files are not edited before P7. *Note 2026-10-30 (12z-U19B item 0, R734(f)):* `docs/architecture/modules.md:381` lists two checked environment variables where `_CORRECTNESS_ENV` checks three and `_PERFORMANCE_ENV` warns on a fourth (`12z_U19A.md` F9); not edited before P7. *Note 2026-11-09 (12ae-U26B item 0, R790(f)):* `docs/architecture/pipeline.md:407` says `parse_pdf()` "raises `ValueError` if all three parser tiers return empty text"; at HEAD it raises `ParseFailed(parse_cascade_empty)` (`12ae_U26A.md` F5). INT-ae12-2 is not opened; the file is not edited before P7. |

**HK-WITHMODEL** (plan line 491, a reading):

| HK-WITHMODEL | `with_model`'s docstring (12e_C54-A F6) | 3 | P7 | the 12e closure's "Next" |

**INT-g12-3** (plan line 500, a reading):

| INT-g12-3 | Every one of the 177 `asserted` events carries `state_at_write` "asserted without locatable evidence" in its payload, including claims located a moment later. Not read further | 1 (conservative, until the 12h read RD-3 shows no reader of `state_at_write`) | P1 (pending RD-3) | R563 (RD-3) | `12g_RA-B.md` *Note 2026-10-09 (12h rulings, R566):* RD-3 read (`12h_RD-3.md`): no engine, export, methods or judge reader of `state_at_write`. Class 3, P7, option (a): two docstring sentences (`write_field_event` and `effective.py`'s module docstring); no payload change. |

**INT-g12-5** (plan line 502, a reading):

| INT-g12-5 | **The two abstract passes send byte-identical requests.** All 42 pass-1 / pass-2 pairs have the same `run_calls.request_hash`, at temperature 0 with no seed. The decisions agreed on 42 of 42; the response text was identical on 16 of 42 pairs. | 1 (conservative, until the 12h read RD-6) | — (pending RD-6) | R565 (RD-6) | `12g_RB-B.md` *Note 2026-10-09 (12h rulings, R570):* RD-6 read (`12h_RD-6.md`): long-standing design, from git; session 7 collapsed nothing. Class 3, P7, the mechanism recorded as a design fact. The methods-section "dual-pass" wording folds into B-F07 / E-METHODS / C36 (P3). Keeping, changing or dropping pass 2 is decided at S4. *Note 2026-10-19 (12r-CLOSE, R670(f)):* 12r-U13-PROBE resent one fixed Pass-1 request three times per paper at temperature 0 with no seed: calls 2 and 3 returned byte-identical text and call 1 differed, in both papers (`12r_U13_PROBE.md` §2, F2); the probe's first call followed a model swap, a server state unlike the run's, recorded as a limit in its §4. *Note 2026-10-23 (12v-U38A item 0, R698(e)):* at temperature 0 with no seed the response is fixed by the request and the server's preceding calls; the first send after a load differs from the settled response and the settled response does not move. `12v_U37R2.md` F5: "At temperature 0 the server returns the same response for the same request and call history: each request's first send reproduced Part A byte for byte (10 of 10), and sends 2–5 settled on one second response, so k = 5 yields at most two distinct outcomes per case and arm." This is the complete statement of what 12r's probe saw in part (R670(f)'s note). |

**INT-i12-40** (plan line 569, a reading):

| INT-i12-40 | The priming message is nested inside the legacy wrapper rather than replacing the trace message. | 3 | P7 — "Row 59 is wording-only (docstring)" (R589) | R587; R589 | `12i_review_w1.md` row 59 (L02-C11; prompts.build_pass2_priming_message docstring; evidence level: code order); `12i_review_w1/readers/L02.md` *Note 2026-10-11 (12l-R612, R612(q)):* handoff obligation, with no change of class or package — R612(q): "U01's and U04's handoffs first read A-5, INT-i12-39 and INT-i12-40. Any part of them that changes text inside the pin rides in that unit (R543 form)." |

**INT-i12-78** (plan line 614, a reading):

| INT-i12-78 | `extraction_events.py` module docstring — "Until then nothing in the run path calls this module." `extractor.extract_paper`, `record_failure`, `record_selection_refusals` and `pipeline.extract_paper_elicited` all call it. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 2 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

**INT-i12-79** (plan line 615, a reading):

| INT-i12-79 | `selection.py` module docstring — "This is the only caller of `reuse_key` in the engine." `extraction_events._identity` calls it too. `reuse_key.py` — "Consumer: session 9. Nothing calls this in session 8". | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 3 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

**INT-i12-80** (plan line 616, a reading):

| INT-i12-80 | `paper_state.py` comment above `REASON_PARSE_FILE_UNREADABLE` — the run faults "`outcome_for_exception` propagates rather than maps … and now `FileExistsError`". The tuple in `outcome_for_exception` is `(CodebookContractError, ExhaustedWithoutRecord, EventRefused, RunAborted, UndeclaredCall)`; a `FileExistsError` reaching it returns `fail(PS.REASON_UNCLASSIFIED_ERROR)`. (The R99 guard is raised on the parse path, which does not go through this function, so no behaviour is wrong today.) | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 4 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

**INT-i12-81** (plan line 617, a reading):

| INT-i12-81 | `events.py :: _refuse_claim_on_arm` — `return  # the FK refuses an unknown arm, naming it`. SQLite's message is `FOREIGN KEY constraint failed` and names nothing; the error is `sqlite3.IntegrityError`, not an `EventRefused`, and only on a connection with the pragma on (12f A2). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 5 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

**INT-i12-82** (plan line 618, a reading):

| INT-i12-82 | `extraction_telemetry.py :: record_call` docstring — "`outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted', 'contract_retry', 'contract_exhausted', 'error'". Emitted and not listed: `unparseable_retry` / `unparseable_exhausted` (extractor) and `input_exceeds_context` (`TELEMETRY_OUTCOME_INPUT_EXCEEDS_CONTEXT`). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 6 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

**INT-i12-85** (plan line 621, a reading):

| INT-i12-85 | `extract_paper` docstring: "`parsed_text_ref` … is accepted now so the call shape does not change when the event writer that stamps it on every claim lands (slice 2(c)); nothing reads it yet." It is read: passed to `legacy_record(parsed_text=parsed_text_ref)` and `extract_paper_elicited`, and a claim without it is refused. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (b) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

**INT-i12-86** (plan line 622, a reading):

| INT-i12-86 | Section comment "`_ollama_chat_with_retry` is kept as a thin pass-through for internal callers." No such function exists (grep: this comment only). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (c) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

**INT-i12-88** (plan line 624, a reading):

| INT-i12-88 | `build_extraction_prompt` Args: "spec: ReviewSpec (used for field ordering and schema hash)" — `spec` supplies only `review_id`, and only when no path is given. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (f) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

**INT-i12-89** (plan line 625, a reading):

| INT-i12-89 | `_extract_selected`: "a run under a data_root override must compare against its own review" above `schema_hash = load_codebook_beside(db.db_path).semantic_hash` — the hash is logged, compared with nothing. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (g) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

**B12** (plan line 208, a reading):

| B12 | *Three test copies of the status→eligibility map disagree.* `test_cloud_extraction.py::_seed_corpus_events` omits `EXTRACT_FAILED`; `tests/_corpus_fixture._ELIGIBLE_FROM_STATUS` and `tests/_event_store_fixture.mirror_legacy_into_events` include it (census N12) | slice-3 census N12 | LATENT — the mirror's copy retired at `17c4b06` (9e-C-P2). **Open on the local lane:** `_corpus_fixture._ELIGIBLE_FROM_STATUS` differs from `CORPUS_STATUSES` by `EXTRACT_FAILED` on purpose (A9; R192 as reversed by 9e-R1a) — owner session 12 with A16. The cloud copy stays F15's *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). |

**C38** (plan line 269, a reading):

| C38 | *Five 022 postconditions no test pins:* the single transaction; `run_stage_configs`' CREATE text; `paper_events`' other CHECKs and trigger text; `audit_verdicts`' columns against `audit_telemetry.FIELDS`; the 36-table count. Pinned only by the 10b-P3i B10 / 10b-C1 R4 / 10b-P3ii W5–W6 read-backs | 10b-P3i A4; 10b-P3i ruling 1 | LATENT — owner session 12 *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). |

**I20** (plan line 396, a reading):

| I20 | *Gate wall time, and one live-server read in the standard gate.* The gate (~640–655 s) is neither disk- nor CPU-bound: nvme `%util` averaged 60 (peak 86) with sub-6 ms awaits, CPU idle 87.6%; ~105 s is deliberate waiting in nine watchdog/restart tests (`test_ollama_client.py`, `test_restart_recovery_guard.py`) and ~27 s is `test_parse_quality.py::test_metrics_reproduce_the_phase1_sweep_row[415]`. One I14 instance: `tests/test_ollama_preflight.py::TestRequirePreflight::test_raises_on_failure` leaves `ollama.ps` unpatched, so `preflight_check` makes one `GET /api/ps` to the live server per gate run (37 µs); the fix is named — patch `engine.utils.ollama_preflight.ollama.ps` as its sibling `test_passes_silently_on_success` does | 10b-S0 §1 (iostat/vmstat at 30 s; the Ollama journal; per-test isolation) | LATENT — owner session 12 (R239) *Note 2026-10-01 (12a):* the ~640–655 s above is stale — the gate measured 760.29 s at `b05ef062f34af07f9eaf3d75efb1bedfbc13fb0b` and 760.00 s at this closeout's tree (band re-cut to 722–798 s in the session-12c expectations); the waits and the unpatched `ollama.ps` read are unchanged. *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). *Note 2026-10-15 (12o-U12-C8, R643(c), R644(c)):* the 12o standard gates, wall seconds: 865.41 (12o-OPEN), 942.13 (U12 commit 6), 961.11 (commit 7), 890.81 (commit 8's stopped run, one failure), 866.76 (commit 8). Three files grew at each of the first three gates with no change to them or their subjects, and returned at the fourth: `tests/test_database.py` 15.34 / 16.26 / 23.84 / 15.88 / 16.15 s, `tests/test_readers_on_the_reader.py` 13.05 / 13.37 / 20.07 / 13.28 / 13.30 s, `tests/test_parse_gate.py` 12.77 / 13.48 / 18.62 / 12.62 / 12.30 s. The trend declared under R636(c) by R643(c) reversed (R644(c)). Host fact: pytest's temp root (`/tmp/pytest-of-ankitsarin`) grows by about 1.2–1.3 GB during a gate (147 MB → 1.4 GB on the stopped run, 1.4 → 2.7 GB on commit 8's) and is not emptied between gates. Snapshots: `12o_U12_C8/host_snapshot_*.txt` and `stop_run/`. *Note 2026-10-15 (12o-CLOSE, R645(c), (d)):* the band for session 12p is ±10% of the mean of 12o's four standard gates (865.41, 942.13, 961.11, 866.76; mean 908.85): **818–1000 s**. The pytest temp root was emptied at the 12o closeout (2,762,793,839 bytes removed; no pytest process running); the 12p startup verify records its size before and after the gate, and whether the growth is pytest's retention or the suite's is a read for 12p's open (no row). *Note 2026-11-09 (12ae-U24B item 0, R785(f)):* `test_raises_on_failure` now patches `engine.utils.ollama_client._client.ps` (`tests/test_ollama_preflight.py:226–227`); the instance this row names no longer reads as described; when it changed is not established; the row's other content stands (`12ae_U24A.md` §8 F3). |

**INT-l12-5** (plan line 707, a reading):

| INT-l12-5 | engine/elicitation/pipeline.py::extract_paper_elicited — the comment '`run_pass1` attached it to the exception (:145)' cites a stale line number (wording, class 3). | 3 | P7 | R612(p) | `12l_P1A.md` §5 N12 (seen at INT-i12-5; the finding cell quoted whole) |

**INT-l12-21** (plan line 769, a reading):

| INT-l12-21 | `UncitedValueError` now also carries offenders that are not uncited values. Its message lists the codes, so nothing is hidden; the class name and its first line ("a value with no evidence behind it") are narrower than what it carries. | 3 | P7 | R620(d) | `12l_U07.md` "R509 findings", F4 (`engine/core/citation_guard.py::UncitedValueError`, `BLANK_VALUE`, `NON_VALUE_TOKEN_AS_VALUE`). R620(d): "F4 (UncitedValueError's name and first line are narrower than the offenders it carries): new row, Class 3, P7." |

**INT-m12-3** (plan line 811, a reading):

| INT-m12-3 | `test_paper_366…`'s fixture copies live `review.db` with `shutil.copy2` (`tests/analysis/paper1/test_judge_pass2.py:478`), every night at 09:00 UTC. It checks for an empty WAL and a holder first. CLAUDE.md: backups go "through the online backup API, never `shutil.copy2`". The plan has no line naming this test (MEASURED, grep) | 3 | P7 | R625(c) | `12m_U12A.md` §11, F-4 (READ). R625(c): "new row INT-m12-3, Class 3, P7." |

**INT-m12-5** (plan line 827, a reading):

| INT-m12-5 | docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. | 3 | P7 | R627(a) | `12m_U12_RET.md` §6, RET-F2 (READ; `docs/architecture/modules.md`, nine rows marked retired by hand at `954796e`). R627(a): "RET-F2 (12m_U12_RET.md): docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. New row INT-m12-5, Class 3, P7." |

**INT-p12-1** (plan line 851, a reading):

| INT-p12-1 | six test directories per run each hold a full copy of the live review.db, about 806 MB of the 1.37 GB per run, made by shutil.copy2(LIVE_DB, …) in test_codebook_staleness.py. INFERRED: test_codebook_provenance.py does the same. | 3 | P7 | R648(c) | 12p-OPEN report (resumed), section (7) item 1; `~/scratch/12p-open/` host_after and the temp-root read; `tests/test_codebook_staleness.py:95` |

**INT-ad12-3** (plan line 978, a reading):

| INT-ad12-3 | The suite writes into the real `data/` tree: `tests/test_background.py:100` (`test_log_path_in_tmux_command`) takes `tmp_path`, does not use it, and `log_dir.mkdir` runs for real (`data/my_review`, `data/myreview` and `data/review/logs` exist on disk). Not a database, so the live guard does not see it. Independent of U23. | 3 | P7 | R781(i) | `12ad_U23B.md` §3 and §7 F4 |

# 12av-C1READ — the package read (Phase A) of five Class 1 rows

*Read-only read-out, session 12av, 2026-12-23 UTC, at HEAD `d5137101ce5cde82360736da114bde0d6ebb50f8` (item 0: R905 as Block 303; R902(d) on the id list; the brief file). No row is fixed, marked, closed, moved or noted. No gate, no pytest run, no reproducer run, no model call, no live write. Every count is printed by `c1read_12av.py` (beside this file) or by the command named. Which places and fix files belong to a row, whether its finding stands, the FL3 shape, FL2's facts and what is unclear are CC's judgement, held as data in that program (`PLACES`, `FIX`, `STANDS`, `SHAPE`, `FL2`, `UNCLEAR`). This read-out recommends nothing as decided.*

Beside it: `rows_12av_c1read.tsv`, one line per place and per fix file; `c1read_12av.py`, which makes the table and every figure below.

## (1) The blocking answers

From `c1read_12av.py rows`:

```
rows 5; places 34 (7 added by this read); fix files 21, distinct 12 (2 new)
by verdict (a row may have more than one): FITS 5, UNCLEAR 1
by finding: STANDS 5
by FL3 shape: FAILS-FIRST 5
by fix file kind: DOCUMENT 9, ENGINE 6, TEST 6
by fix file named: NAMED 6, listed apart 15
fix files with a REACHED def: 0
```

| row | finding | verdict | FL3 shape | engine fix files, all NAMED | listed apart, not classed |
|---|---|---|---|---|---|
| INT-j12-7 | STANDS | FITS | FAILS-FIRST | `verify_downloads.py` | `tests/test_verify_downloads.py`; the two inventory files |
| INT-j12-8 | STANDS | FITS, and **UNCLEAR** for its second half | FAILS-FIRST | `verify_downloads.py` | `tests/test_verify_downloads.py`; the two inventory files |
| INT-j12-9 | STANDS | FITS | FAILS-FIRST | `pdf_quality_check.py` | `tests/test_pdf_quality_check.py` (new); `entry_points.json` |
| INT-j12-10 | STANDS | FITS (the minimum fix) | FAILS-FIRST | `pdf_quality_html.py` | `tests/test_pdf_quality_html.py` (new); the two inventory files |
| INT-i12-17 | STANDS | FITS | FAILS-FIRST | `parse_quality.py`, `pdf_parser.py` | `tests/test_parse_quality.py`, `tests/test_parse_failures.py`; the two inventory files |

Four things these verdicts rest on, or do not show:

- **INT-j12-8's second half has no fix stated, and another row may own it.** R596(d) rules the fix for key-alone joins ("a key alone is never trusted") under INT-i12-77, package P5. If this row is worked for its first half only, the reviewer's answer on it could be "partly", which R902(d)'s second control sends to the slow lane.
- **FITS holds only while each fix stays inside the defs named.** The module level of four of the five engine files is REACHED by all three seeds (`pdf_quality_html.py`'s is not). A new pattern, constant or import at the top of `parse_quality.py`, `pdf_parser.py`, `verify_downloads.py` or `pdf_quality_check.py` would touch a REACHED module level. INT-i12-17 is the one at risk: the file keeps its other patterns there (`RE_IMAGE`, `RE_FORMULA`).
- **INT-j12-7 and INT-j12-8 share one line.** `actual_path = pdf_dir / canon` makes both findings. Fixing INT-j12-8's first half there would also stop INT-j12-7's wrong file being recorded, so INT-j12-7's test must come first, or must assert on the names and not on the stored path.
- **Every row also changes tests, and may change `docs/inventory/`, outside the files it names.** T5 lists these apart; whether R902(d)'s third control counts them is not settled here.

## (2) The rows

From `c1read_12av.py rows`, for all five: class 1, P4, OPEN, FAST; no other row has the same unit key; no plan line whose first cell is the row's id holds `**CLOSED**`.

FL2's four facts (T8) are "live read or copy", "writes under data/", "loads a model" and "migration on a database not its own", for the fix and its test. **All four are no for all five rows**: every database is one the test makes under `tmp_path`, and every model call is stubbed.

### INT-j12-7

Plan line 641 (a reading):

> | INT-j12-7 | `verify_downloads` points two papers at one PDF when `ee_identifier` is NULL (canonical name is not unique per paper) | 1 | P4 | R599 | `12j_review_w2.md` row 10 (L10-C1; `engine/acquisition/verify_downloads.py` — `canonical_filename`, `verify_downloads`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

Plan line 1476 (a reading):

> | INT-j12-7 | P4 — R599 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `engine/acquisition/verify_downloads.py` | 81 | `` ee_part = ee_identifier or "EE-000" `` | canonical_filename: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 84 | `` return f"{ee_part}_{author_part}_{year_part}.pdf" `` | canonical_filename: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 250 | `` if new_path.exists() and new_path != old_path: `` | verify_downloads: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 262 | `` actual_path = pdf_dir / canon `` | verify_downloads: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 111 | `` ee_match = re.match(r"^(EE-\d+)", stem) `` | _match_file_to_paper: not REACHED | added by this read |
| `tests/test_verify_downloads.py` | 142 | `` assert result == "EE-000_Smith_2023.pdf"  # "Smith J" → last word "J" is 1 char → use "Smith" `` | n/a | from the reader or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/acquisition/verify_downloads.py` | ENGINE | NAMED | canonical_filename: not REACHED; _match_file_to_paper: not REACHED; verify_downloads: not REACHED | at HEAD: a name that holds the paper's own id when it has no ee_identifier, and a match rule that reads that name back |
| `tests/test_verify_downloads.py` | TEST | listed apart | n/a | at HEAD: new test; test_no_ee_id edited only if the EE-000 fallback goes |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |
| `docs/inventory/entry_points.md` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **It stands.** With no `ee_identifier` the name is `EE-000_{author}_{year}.pdf`, the same for two papers of one author and year. The second file's rename is skipped (`if new_path.exists() and new_path != old_path:`), and the record is written all the same from `actual_path = pdf_dir / canon`, the first paper's file.
- **Added by this read:** `_match_file_to_paper` reads a rich name only when it begins `EE-` and digits that are in `ee_index`. So a file renamed `EE-000_…` matches no paper at the next run, and a fix that changes the name has to change this rule with it.
- **The test:** two papers without `ee_identifier`, one author, one year, two different files; after the run each paper's stored path holds its own file's bytes, and a second run matches both. It fails at HEAD on `ee_part = ee_identifier or "EE-000"`.
- **A pin in the way:** `test_no_ee_id` asserts `EE-000_Smith_2023.pdf` from a call that passes no paper id. It can stay if the fallback stays for that call.

### INT-j12-8

Plan line 642 (a reading):

> | INT-j12-8 | `verify_downloads` records success against a file it has just judged invalid; and matches file to paper on the key alone | 1 | P4 | R599; R602 | `12j_review_w2.md` row 11 (L10-C2; `engine/acquisition/verify_downloads.py` — `verify_downloads`, `_match_file_to_paper`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` *Note 2026-10-11 (12k item 0c, R602):* Wave 2 adjacent item 13 (seen by L10) is noted on this row — Class 1, P4 (R602 states the class; the package is this row's) — R602: "13 → note on INT-j12-8 (row 11), Class 1: verify_downloads repoints pdf_path on every full_text_assets row of a paper, including earlier versions whose pdf_hash describes the previous file." The read-out (`12j_review_w2.md`, "New adjacent items", quoted): item 13: where — "`engine/core/database.py` (`full_text_assets`)"; what — "`paper_id` is not unique, and `verify_downloads` repoints `pdf_path` on every row of a paper, including earlier parse versions whose `pdf_hash` describes the previous file". |

Plan line 1477 (a reading):

> | INT-j12-8 | P4 — R599, R602 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `engine/acquisition/verify_downloads.py` | 225 | `` is_valid, reason = _validate_pdf(pdf_path) `` | verify_downloads: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 262 | `` actual_path = pdf_dir / canon `` | verify_downloads: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 242 | `` renamed.append((pdf_path, canonical_path, pid)) `` | verify_downloads: not REACHED | added by this read |
| `engine/acquisition/verify_downloads.py` | 106 | `` if pid in paper_index: `` | _match_file_to_paper: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 114 | `` if ee_id in ee_index: `` | _match_file_to_paper: not REACHED | from the reader or the targets |
| `engine/acquisition/verify_downloads.py` | 279 | `` "UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?", `` | verify_downloads: not REACHED | from the reader or the targets |
| `engine/core/database.py` | 192 | `` paper_id            INTEGER NOT NULL REFERENCES papers(id), `` | <module>: REACHED PATH+RESCREEN+MEASURE | from the reader or the targets |
| `engine/parsers/pdf_parser.py` | 1050 | `` "SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1", `` | parse_all_pdfs: not REACHED | added by this read |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/acquisition/verify_downloads.py` | ENGINE | NAMED | verify_downloads: not REACHED; _match_file_to_paper: not REACHED | at HEAD: record the path of the file that was validated; repoint only the asset row that describes it; the second half as ruled |
| `tests/test_verify_downloads.py` | TEST | listed apart | n/a | at HEAD: new tests |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |
| `docs/inventory/entry_points.md` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **The first half stands.** `_validate_pdf` reads the file found; the record names `pdf_dir / canon`, which on a skipped rename is another file, possibly one listed INVALID in the same run.
- **The second half stands.** A bare integer is matched on `papers.id` and an `EE-` name on `ee_identifier`; nothing compares the file with the paper.
- **The test, first half:** an HTML error page under the canonical name and a good `{id}.pdf`; after the run the stored path is a file that passes `_validate_pdf`. It fails at HEAD on `actual_path = pdf_dir / canon`.
- **The test, second half:** none written in words, because the row does not say what a mismatch should do (refuse, or report).
- **A trap for the fix.** One paper can have two valid files (`1.pdf` and `EE-001.pdf`), so two entries in `valid`. Today both write the same path. If each writes its own, the last one wins.
- **Added by this read:** `renamed` is filled before the collision check, so a skipped rename is still counted and printed as "Papers renamed".

### INT-j12-9

Plan line 643 (a reading):

> | INT-j12-9 | A human PROCEED is erased by the next quality-check run | 1 | P4 | R599 | `12j_review_w2.md` row 12 (L10-C3; `engine/acquisition/pdf_quality_check.py` — `_get_papers_to_check`, `run_quality_check`; `pdf_quality_import.import_dispositions`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

Plan line 1478 (a reading):

> | INT-j12-9 | P4 — R599 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `engine/acquisition/pdf_quality_check.py` | 162 | `` OR p.pdf_quality_check_status != 'AI_CHECKED') `` | _get_papers_to_check: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_check.py` | 255 | `` pdf_quality_check_status = 'AI_CHECKED' `` | run_quality_check: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_import.py` | 228 | `` "UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?", `` | import_dispositions: not REACHED | from the reader or the targets |
| `scripts/parse_expanded_corpus.py` | 63 | `` AND p.pdf_quality_check_status = 'HUMAN_CONFIRMED' `` | _main_locked: not REACHED | from the reader or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/acquisition/pdf_quality_check.py` | ENGINE | NAMED | _get_papers_to_check: not REACHED; run_quality_check: not REACHED | at HEAD: leave HUMAN_CONFIRMED out of the selection, and out of the UPDATE |
| `tests/test_pdf_quality_check.py` | TEST | listed apart | n/a | new: new tests, the model call stubbed |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **It stands.** The selection leaves out `AI_CHECKED` only, so `HUMAN_CONFIRMED` is selected, and the UPDATE sets `AI_CHECKED` with no condition but the id.
- **Two lines, not one.** Fixing the selection alone leaves a gap: a PROCEED imported while a check is running is still overwritten, because the papers are read once at the start.
- **The test:** a paper at `HUMAN_CONFIRMED` with a PDF on disk; `run_quality_check` with the model call stubbed leaves the status as it was and makes no call for it. It fails at HEAD on `OR p.pdf_quality_check_status != 'AI_CHECKED')`. `tests/test_u41_restart_opt_in.py` (`_quality_review`, `_quality_main`) already has a scratch review and a stubbed call of this shape.
- **What the fix would end.** Today a confirmed paper whose PDF is later replaced is re-checked, by accident. After the fix it would not be: `verify_downloads` does not clear the status.

### INT-j12-10

Plan line 644 (a reading):

> | INT-j12-10 | A paper whose AI check failed (or never ran) is on no section of the quality review page; "Export Final" still enables | 1 | P4 (the read-out's cell: "1 / P4 (2 if the gate is ruled advisory)") R600: "every other "may weigh" alternative (rows 7, 9, 13, 16, 17(a), 23, 30, 31, 49) stands as the lead entered it; the owning package's Phase A may move the class." Pre-tag: closes on its minimum loud-failure fix (R601); full fix: requirement note on J1. | R599; R600; R601 | `12j_review_w2.md` row 13 (L10-C4; `engine/acquisition/pdf_quality_check.py::run_quality_check`; `engine/acquisition/pdf_quality_html.py::_query_section1/2/3`, `generate_quality_html`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

Plan line 1479 (a reading):

> | INT-j12-10 | P4 — R599, R600, R601 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `engine/acquisition/pdf_quality_html.py` | 48 | `` AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL `` | _query_section1: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_html.py` | 63 | `` WHERE p.pdf_quality_check_status = 'AI_CHECKED' `` | _query_section2: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_html.py` | 64 | `` AND (p.pdf_ai_language != 'English' OR p.pdf_ai_content_type != 'full_manuscript') `` | _query_section2: not REACHED | added by this read |
| `engine/acquisition/pdf_quality_html.py` | 76 | `` WHERE p.pdf_quality_check_status IN ('AI_CHECKED', 'HUMAN_CONFIRMED') `` | _query_section3: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_html.py` | 91 | `` AND (pdf_ai_language != 'English' OR pdf_ai_content_type != 'full_manuscript')""" `` | _query_finalized: not REACHED | added by this read |
| `engine/acquisition/pdf_quality_html.py` | 494 | `` total_all = total_visible + finalized["confirmed"] + finalized["excluded"] `` | generate_quality_html: not REACHED | from the reader or the targets |
| `engine/acquisition/pdf_quality_html.py` | 673 | `` document.getElementById('finalBtn').disabled = (needs > 0); `` | generate_quality_html: not REACHED | added by this read |
| `engine/acquisition/pdf_quality_check.py` | 266 | `` stats["failed"] += 1 `` | run_quality_check: not REACHED | from the reader or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/acquisition/pdf_quality_html.py` | ENGINE | NAMED | generate_quality_html: not REACHED; main: not REACHED | at HEAD: the minimum fix: name and count the unclassified papers, keep Export Final off (one new query function beside) |
| `tests/test_pdf_quality_html.py` | TEST | listed apart | n/a | new: new tests of the generated text |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |
| `docs/inventory/entry_points.md` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **It stands.** A paper with a PDF and no classification matches none of the three sections, is not in the page's Total, and does not hold Export Final back.
- **Part of the reader's account has changed.** "CLI exits 0" is now true only in part: since `339370d` (U41, R819(g)) the check stops and exits non-zero on three read timeouts in a row or on a run fault. Single failures still exit 0 and write nothing.
- **Added by this read, two more papers the page cannot show:** one stored `AI_CHECKED` with a NULL language and the type `full_manuscript`, which a model reply of `"language": null` would produce, since `NULL != 'English'` is not true in SQL; and one at `HUMAN_CONFIRMED` with no classification, which `_query_finalized` does not count for the same reason.
- **The test:** section (3).
- **A trap for the test:** without an output path the page is written under the module's `DATA_ROOT`, so the test has to patch that name to `tmp_path`.

### INT-i12-17

Plan line 546 (a reading):

> | INT-i12-17 | Vision and PyMuPDF always emit `<!-- Page N -->` per page, so blank output is never 'empty'. A 1-page marker-only text PASSES the gate and the paper goes PARSED; at 2+ pages it is stored and excluded as SHATTERED instead of raising cascade-empty. The tests fake "  ", which the real functions cannot return. | 1 | P4 | R587 | `12i_review_w1.md` row 23 (L07-C1; pdf_parser.parse_with_vision, parse_with_pymupdf, parse_pdf judge loop; parse_quality.assess; evidence level: reproduced (gate half); code order (cascade half); trigger conditional on blank per-page output); `12i_review_w1/readers/L07.md` |

Plan line 1397 (a reading):

> | INT-i12-17 | P4 — R587 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `engine/parsers/pdf_parser.py` | 232 | `` pages.append(f"<!-- Page {i + 1} -->\n{text}") `` | parse_with_pymupdf: not REACHED | from the reader or the targets |
| `engine/parsers/pdf_parser.py` | 309 | `` pages_md.append(f"<!-- Page {page_num + 1} -->\n{page_text}") `` | parse_with_vision: not REACHED | from the reader or the targets |
| `engine/parsers/pdf_parser.py` | 850 | `` if not stripped or (is_reroute and len(stripped) < scanned_threshold): `` | parse_pdf: not REACHED | from the reader or the targets |
| `engine/parsers/pdf_parser.py` | 451 | `` if not markdown or not markdown.strip(): `` | _audit_for_attempt: not REACHED | added by this read |
| `engine/parsers/parse_quality.py` | 299 | `` "is_empty": not raw.strip(), `` | compute_metrics: not REACHED | from the reader or the targets |
| `engine/parsers/parse_quality.py` | 333 | `` if m["is_empty"]: `` | assess: not REACHED | from the reader or the targets |
| `tests/test_parse_failures.py` | 128 | `` def test_T1_branch_17_cascade_empty(digital_pdf, db): `` | n/a | from the reader or the targets |
| `tests/test_parse_ocr_tier.py` | 292 | `` def test_total_failure_still_writes_the_attempt_rows(digital_pdf, db): `` | n/a | from the reader or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/parsers/parse_quality.py` | ENGINE | NAMED | compute_metrics: not REACHED | at HEAD: is_empty true for a text that is only page markers and separators |
| `engine/parsers/pdf_parser.py` | ENGINE | NAMED | parse_pdf: not REACHED | at HEAD: the same text is unusable, so never selected |
| `tests/test_parse_quality.py` | TEST | listed apart | n/a | at HEAD: new test of the gate |
| `tests/test_parse_failures.py` | TEST | listed apart | n/a | at HEAD: new test of the cascade, through the real page framing |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |
| `docs/inventory/entry_points.md` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **It stands.** Neither `is_empty` nor `parse_pdf`'s `stripped` removes the page markers, and both page-framing parsers always write one per page.
- **Both files are needed.** `parse_quality.py` alone turns the verdict into `EMPTY_TEXT`, but `parse_pdf` would still select the text, store it and leave the paper `PDF_EXCLUDED`. The cascade-empty failure needs the `unusable` line too.
- **It can be done inside the two defs.** `EMPTY_TEXT` is already imported in `pdf_parser.py`, so `parse_pdf` can take "unusable" from the verdict it computes two statements later.
- **The tests:** `assess` on one marker with no text fails as `EMPTY_TEXT`; it fails at HEAD on `"is_empty": not raw.strip(),`. And `parse_pdf` on a blank PDF, the real `parse_with_vision` with its model call stubbed to return an empty string, and the OCR tier stubbed, raises `ParseFailed` with the cascade-empty code; it fails at HEAD on `if not stripped or (is_reroute and len(stripped) < scanned_threshold):`.
- **The suite's fakes are wider than the row says.** `c1read_12av.py tests` finds 19 lines in six test files that fake PyMuPDF or vision with a blank string. They would still pass; they do not have to change.
- **Added by this read:** `_audit_for_attempt` has the same `strip()` test, so a marker-only text is font-audited as if it had text. It is not needed for the row's finding.

## (3) The two rows with more to answer

### INT-j12-10: the minimum fix, apart from the full one

**In words (CC's judgement).** The page states, above its sections, how many papers have a PDF and no AI classification, and lists them by id and title; the Total includes them; and Export Final stays disabled while the number is above zero. The command's printed summary gives the same number. Nothing about how a person decides on such a paper changes: that, and any re-run from the page, is the full fix left to J1.

**Can a test of the generated text fail first?** Yes, for the statement, the list and the Total: the test reads the HTML that `generate_quality_html` writes and looks for the paper. It fails at HEAD on `total_all = total_visible + finalized["confirmed"] + finalized["excluded"]` and on the three section queries. For the button the test can only read the script's text, since the page sets it in JavaScript and this machine has no `node` (`which node` prints nothing).

**A consequence the package brief would have to settle.** A PDF that can never be classified, such as one that will not render, would keep Export Final off for good unless the page gives it a disposition. If "minimum" means only saying so loudly and not blocking, the row's words "Export Final still enables" are not met.

### INT-j12-8: the note's second finding

- **It stands.** `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` has no other condition, and `full_text_assets` allows many rows per paper (`paper_id            INTEGER NOT NULL REFERENCES papers(id),`, no UNIQUE), each with its own `pdf_hash`.
- **Files a fix would change:** `verify_downloads.py` alone, inside `verify_downloads`. The schema in `engine/core/database.py` need not change, and its line sits at a REACHED module level.
- **Which row matters:** the parse stage reads the newest (`"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1",`), so a fix has to leave the newest row naming the new file.
- **Can the row be fixed without it?** By the lines, yes: the two halves of the row's title are decided at `actual_path = pdf_dir / canon` and in `_match_file_to_paper`, and this one at the UPDATE. But the UPDATE stores that same `actual_path`, in the same block, and R602 put the finding on this row, so closing the row without it would leave its note unmet.
- **A side effect to watch.** If the fix inserts a new asset row, `_get_papers_to_check` joins `full_text_assets` without limiting it to one row, so such a paper would be selected twice.

## (4) What the package's suite run will stand on

From `c1read_12av.py tests`, over `12au_close/collected_ids_12au_close.txt` (3,828 ids). The last column is CC's judgement.

| TEST fix file | ids at HEAD | ids the fix would change |
|---|---|---|
| `tests/test_verify_downloads.py` | 42 | added |
| `tests/test_pdf_quality_check.py` | 0 (new) | added |
| `tests/test_pdf_quality_html.py` | 0 (new) | added |
| `tests/test_parse_quality.py` | 50 | added |
| `tests/test_parse_failures.py` | 11 | added |

No fix needs an id renamed or removed. The program's whole output:

```
ids 3828
tests/test_verify_downloads.py: ids 42; at HEAD True
tests/test_pdf_quality_check.py: ids 0; at HEAD False
tests/test_pdf_quality_html.py: ids 0; at HEAD False
tests/test_parse_quality.py: ids 50; at HEAD True
tests/test_parse_failures.py: ids 11; at HEAD True
engine/acquisition/verify_downloads.py::canonical_filename: patched by name on 0 lines
engine/acquisition/verify_downloads.py::_match_file_to_paper: patched by name on 0 lines
engine/acquisition/verify_downloads.py::verify_downloads: patched by name on 0 lines
verify_downloads.py: named as a file in tests/ on 0 lines
verify_downloads: on a line with getsource, sha256 or read_text: 0
engine/acquisition/pdf_quality_check.py::_get_papers_to_check: patched by name on 0 lines
engine/acquisition/pdf_quality_check.py::run_quality_check: patched by name on 0 lines
pdf_quality_check.py: named as a file in tests/ on 2 lines
    tests/test_effective_config.py:160:    "engine/parsers/pdf_parser.py", "engine/acquisition/pdf_quality_check.py",
    tests/test_review_paths.py:186:    "engine/acquisition/pdf_quality_check.py",
pdf_quality_check: on a line with getsource, sha256 or read_text: 0
engine/acquisition/pdf_quality_html.py::generate_quality_html: patched by name on 0 lines
engine/acquisition/pdf_quality_html.py::main: patched by name on 0 lines
pdf_quality_html.py: named as a file in tests/ on 2 lines
    tests/test_corpus_authority.py:321:    predicate, "has an extraction to validate") and pdf_quality_html.py (adds
    tests/test_corpus_authority.py:328:    # pdf_quality_html.py, whose list omits AI_AUDIT_COMPLETE because it answers
pdf_quality_html: on a line with getsource, sha256 or read_text: 0
engine/parsers/parse_quality.py::compute_metrics: patched by name on 0 lines
parse_quality.py: named as a file in tests/ on 0 lines
parse_quality: on a line with getsource, sha256 or read_text: 0
engine/parsers/pdf_parser.py::parse_pdf: patched by name on 0 lines
pdf_parser.py: named as a file in tests/ on 5 lines
    tests/test_effective_config.py:160:    "engine/parsers/pdf_parser.py", "engine/acquisition/pdf_quality_check.py",
    tests/test_parse_failures.py:32:    """Same guard as test_pdf_parser.py: keep real docling+rapidocr out of
    tests/test_parse_failures.py:3:T1-T7 of the 10a-C6-B brief. Fixture PDFs follow tests/test_pdf_parser.py's
    tests/test_u18_one_host.py:112:          "engine/agents/auditor.py", "engine/utils/ollama_preflight.py", "engine/parsers/pdf_parser.py")
    tests/test_u26_parse_run_faults.py:4:  4  parse_pdf, vision on the scanned route            (pdf_parser.py:717)
pdf_parser: on a line with getsource, sha256 or read_text: 0
INT-i12-17: tests that fake pymupdf or vision with a blank string: 19 lines
    tests/test_font_audit_ledger.py:338:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_font_audit_ledger.py:340:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_failures.py:133:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_failures.py:134:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_failures.py:167:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_failures.py:168:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_failures.py:220:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_failures.py:221:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_failures.py:242:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_failures.py:243:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_ocr_tier.py:295:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_ocr_tier.py:296:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_ocr_tier.py:346:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value="  "), \
    tests/test_parse_ocr_tier.py:347:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value="  "):
    tests/test_parse_writer_refs.py:107:         patch("engine.parsers.pdf_parser.parse_with_pymupdf", return_value=""), \
    tests/test_parse_writer_refs.py:109:         patch("engine.parsers.pdf_parser.parse_with_vision", return_value=""):
    tests/test_pdf_parser.py:247:    with patch("engine.parsers.pdf_parser.parse_with_vision", return_value=""):
    tests/test_u26_parse_run_faults.py:125:            patch.object(pp, "parse_with_pymupdf", return_value="  "),
    tests/test_u26_parse_run_faults.py:126:            patch.object(pp, "parse_with_vision", return_value="  ")]
```

- **None of the nine changed defs is patched by name in `tests/`.**
- **Tests that read a fix file as text or as a syntax tree:** `tests/test_effective_config.py` (no options dict or model literal in `pdf_parser.py` or `pdf_quality_check.py`); `tests/test_review_paths.py` (`pdf_quality_check.py` must import and call the spec resolver); `tests/test_u18_one_host.py` (the import closure from `pdf_parser.py`). None is pinned by hash. `tests/test_u26_parse_run_faults.py` names a line number of `pdf_parser.py` in its docstring only.
- **The grep is by name, so sweeping tests do not show in it.** Two matter: `tests/test_inventory.py::test_committed_inventory_is_in_sync_with_the_tree`, since `docs/inventory/` records line numbers in four of the five engine files (not `parse_quality.py`); and `tests/test_corpus_authority.py::test_no_inline_four_status_literal_outside_the_authority`, which a new status list in `pdf_quality_html.py` could trip.

## (5) What the package's program check will stand on

- **Pin tuples.** `12l_U04/pin_tuples.py review_specs/surgical_autonomy.yaml data/surgical_autonomy/extraction_codebook.yaml` exited 0; `cmp` finds its output byte-equal to `12au_close/pin_tuples_close.json`.
- **Engine tree.** `git diff --stat 3f0000719580352613d2cdc934d288fd441e4306 HEAD -- engine tests scripts analysis review_specs` prints nothing.

## (6) Method

- **Places** start from the lane list's targets and the readers' sections (`c1read_12av.py readers` prints them: L10-C1 to L10-C4, L07-C1), each found again at HEAD by content that must occur exactly once. Those this read added are marked in the tables.
- **Named files** (T5): every repository path in the row's six-cell plan line and in its lane-list targets, by program.
- **Reach** (T6): `12ap_RELANE/reach_12ap_relane.py`, run at HEAD into scratch; seeds PATH `scripts/run_pipeline.py`, RESCREEN `engine/agents/ft_screener.py`, MEASURE `engine/analysis/concordance.py`. `c1read_12av.py reachdiff` against the table of record:

```
lines 2143 and 2136; keys in one only 7; lines that differ 187; verdict columns that differ 0
defs this read's fixes name 9; whose verdict differs: none
  in one only: analysis/eval/run_local_ab.py <module> module
  in one only: analysis/eval/run_local_ab.py _parse_unconstrained function
  in one only: analysis/eval/run_local_ab.py _pass2_messages function
  in one only: analysis/eval/run_local_ab.py main function
  in one only: analysis/eval/run_local_ab.py run_paper function
  in one only: analysis/eval/smoke_regression01.py <module> module
  in one only: analysis/eval/smoke_regression01.py main function
```

- **History:** `git log` on `engine/acquisition` since the L10 reader's HEAD `0e3b823` gives `339370d`, `9ae1fde` and `f6a13a6`; on `engine/parsers` since the L07 reader's HEAD `b711683`, `69e9db8`. None changes a line that makes a finding.
- **Read as text and syntax trees only**, but for `pin_tuples.py`'s own imports.

## (7) Findings, not acted on

1. **INT-j12-8 holds three findings, not one**, and its second half overlaps INT-i12-77 (sections 1 and 3).
2. **INT-j12-7's fix reaches a def its targets do not list**, `_match_file_to_paper`; it is in the same file and not REACHED.
3. **INT-j12-9's fix is two lines** (section 2).
4. **INT-j12-10 misses two more kinds of paper** than its text says (section 2).
5. **`_get_papers_to_check` can return one paper twice at HEAD**, when it has more than one asset row, so it would be classified twice in one run. No row's text says this.
6. **`verify_downloads` over-reports renames** (section 2, INT-j12-8).
7. **The reader's `verify_downloads` selection point** ("every status except two", so excluded and unscreened papers are registered) is in neither INT-j12-8's title nor its note. The reader calls it an extension of INT-i12-36.

## (8) What could not be established without running a test

- That each FAILS-FIRST test fails at HEAD. All are read from the code; the readers' reproducers showed the four INT-j12 findings in session 12j and the gate half of INT-i12-17 in session 12i.
- Whether the vision model ever returns an empty string for a blank page, which is INT-i12-17's trigger. The test stubs it.
- That Export Final behaves as its script reads: no JavaScript can be run here.
- Whether any live paper is affected by any of the five. The live database was not opened by this read.

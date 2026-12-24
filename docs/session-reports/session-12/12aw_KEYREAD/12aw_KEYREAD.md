# 12aw-KEYREAD — the read of three Class 1 rows on paper keys

*Read-only read-out, session 12aw, 2026-12-24 UTC, at HEAD `0876922ab7ed29a81fa55fe8493a09f21ee507c3`: INT-i12-77 (R596(c)), with INT-j12-7 and INT-j12-8 (R906(b)). No row is fixed, marked, closed, moved or noted. No pytest run, no reproducer run, no model call, no live write. Every count is printed by a program beside this file. What a path is, its answers, the choices and the units are CC's judgement from quoted lines. Nothing here is recommended as decided.*

Beside it: `paths_12aw_keyread.tsv` (one line per path, place and fix file); `keyread_data_12aw.py` (the judgements, as data); `keyread_12aw.py` (finds every line at HEAD, searches, counts, writes the table); `counts_12aw.py` (section 3's counts). Rulings, rows and program output were copied into this file by a program, not typed.

## (1) The blocking answers

- One path of today can join a file to the wrong paper through another identifier (R596(c)'s trigger): **R08**, `verify_downloads` reading an `EE-` file name. The extractors' PDFs are named EE-{papers.id} (R596(a)); this path looks the number up in `papers.ee_identifier`. On the live database no paper's `ee_identifier` is its own EE-{id}, and every one of the 648 is the EE-{id} of another paper. So a PDF named by the extractors' numbering, put in the review's PDF folder, would be registered to another paper whenever that number is an `ee_identifier` of a paper `verify_downloads` selects.
- For one path the trigger is not established (R27).
- Two paths of the 29 that read compare the row with something beside its key (R22, R28). No importer that writes to the review database does.
- All five findings of the two `verify_downloads` rows stand at HEAD.

```
READS: 29; on the start list 12, added by the search 17
  by identifier: ID 19, EE-ID 2, EE-COLUMN 1, OTHER 7
  R596(c)'s trigger: YES 1, NO 27, NOT-ESTABLISHED 1
  R596(d)'s cross-check: PRESENT 2, ABSENT 27
  both answers: NO/ABSENT 25, NO/PRESENT 2, NOT-ESTABLISHED/ABSENT 1, YES/ABSENT 1
WRITES: 27; on the start list 15, added by the search 12
  by identifier: ID 19, EE-ID 1, EE-COLUMN 2, OTHER 5
  carrying the key and nothing of the paper to check it by: 13
all paths: 56, in 35 files
reached defs that hold a path's line: W15 ProgressReporter.report REACHED (PATH, MEASURE); W20 _write_disagreements_csv REACHED (MEASURE)
```

The paths, one line each (R reads, W writes):

- **R01** READS, start: `analysis/paper1/human_import.py` `parse_workbook` line 102, the human extraction workbook (.xlsx), filled by an extractor; EE-ID; trigger NO, cross-check ABSENT.
- **R02** READS, start: `engine/adjudication/screening_adjudicator.py` `_import_abstract_json` line 598, the abstract page's decisions file (.json); ID; trigger NO, cross-check ABSENT.
- **R03** READS, start: `engine/adjudication/screening_adjudicator.py` `_import_abstract_xlsx` line 829, the abstract queue workbook (.xlsx); OTHER: the PMID, and where it finds no paper the DOI; trigger NO, cross-check ABSENT.
- **R04** READS, start: `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_json` line 440, the full-text page's decisions file (.json); ID; trigger NO, cross-check ABSENT.
- **R05** READS, start: `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_xlsx` line 676, the full-text queue workbook (.xlsx); ID; trigger NO, cross-check ABSENT.
- **R06** READS, start: `engine/acquisition/pdf_quality_import.py` `validate_disposition_json` line 99, the PDF quality or acquisition page's dispositions file (.json); ID; trigger NO, cross-check ABSENT.
- **R07** READS, start: `engine/acquisition/verify_downloads.py` `_match_file_to_paper` line 105, the name of a PDF file a person or the downloader saved, a bare number; ID; trigger NO, cross-check ABSENT.
- **R08** READS, start: `engine/acquisition/verify_downloads.py` `_match_file_to_paper` line 113, the name of a PDF file, EE- and digits, any text after; EE-COLUMN; trigger YES, cross-check ABSENT.
- **R09** READS, start: `analysis/paper1/adjudication.py` `_get_snippet` line 88, the human_extractions table, whose key is the workbook's own text; EE-ID; trigger NO, cross-check ABSENT.
- **R10** READS, added: `analysis/paper1/adjudication.py` `import_adjudication_decisions` line 542, the concordance page's decisions file (.json); ID; trigger NO, cross-check ABSENT.
- **R11** READS, added: `engine/acquisition/download.py` `download_papers` line 373, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R12** READS, start: `engine/acquisition/manual_list.py` `generate_manual_list` line 163, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R13** READS, added: `engine/parsers/pdf_parser.py` `parse_all_pdfs` line 1082, the name of a PDF file, a bare number alone or before an underscore; ID; trigger NO, cross-check ABSENT.
- **R14** READS, added: `scripts/advance_to_pdf_acquired.py` `main` line 63, the name of a PDF file, a bare number; ID; trigger NO, cross-check ABSENT.
- **R15** READS, added: `scripts/pdf_acquisition/step3_download_oa_pdfs.py` `main` line 85, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R16** READS, added: `scripts/pdf_acquisition/step3b_retry_failed.py` `main` line 260, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R17** READS, added: `scripts/pdf_acquisition/step4_manual_download_list.py` `load_missing_all` line 39, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R18** READS, start: `scripts/prepare_concordance_pdfs.py` `main` line 60, the name of a PDF file already in the folder, a bare number; ID; trigger NO, cross-check ABSENT.
- **R19** READS, added: `engine/adjudication/import_extraction_entry.py` `import_extraction_entry` line 295, a corpus screened elsewhere (.json) and one text file a paper; OTHER: PMID or DOI, and the path of the text file; trigger NO, cross-check ABSENT.
- **R20** READS, added: `engine/adjudication/import_screening_entry.py` `import_screening_entry` line 169, an identified citation set (.json); OTHER: PMID, DOI or title; trigger NO, cross-check ABSENT.
- **R21** READS, added: `scripts/screen_expanded.py` `paper_key` line 124, net_new_papers.csv, a citation list no file of the tree writes; OTHER: DOI, else PMID, else title; trigger NO, cross-check ABSENT.
- **R22** READS, added: `analysis/paper1/pi_audit_unblind.py` `run_integrity_gate` line 282, the completed PI audit workbook (.xlsx); OTHER: row_id, which the key workbook ties to a papers.id; trigger NO, cross-check PRESENT.
- **R23** READS, added: `analysis/paper1/judge_codebook_smoke.py` `load_audit_rows` line 211, the completed PI audit workbook (.xlsx); OTHER: row_id, which the key workbook ties to a papers.id; trigger NO, cross-check ABSENT.
- **R24** READS, added: `analysis/paper1/pi_audit_sampler_v2.py` `load_original_audit_joined` line 329, the unblinding results workbook (.xlsx), which holds the PI's adjudications; ID; trigger NO, cross-check ABSENT.
- **R25** READS, added: `analysis/eval/score_screen2f.py` `load_labels` line 59, the PI's labelled screening workbook (.xlsx); ID; trigger NO, cross-check ABSENT.
- **R26** READS, added: `analysis/eval/score_screen2f.py` `load_corrections` line 390, the PI's label corrections (.csv); ID; trigger NO, cross-check ABSENT.
- **R27** READS, added: `analysis/eval/score_screen2f.py` `rule_section` line 448, the PI verdicts file (.csv); ID; trigger NOT-ESTABLISHED, cross-check ABSENT.
- **R28** READS, start: `analysis/eval/screen2f_export.py` `main` line 92, the PI's labelled screening workbook (.xlsx); ID; trigger NO, cross-check PRESENT.
- **R29** READS, added: `analysis/eval/adjud01_pairs.py` `score` line 130, a hand-assigned label file (.json); OTHER: pair_id, papers.id and the field name in one string; trigger NO, cross-check ABSENT.
- **W01** WRITES, start: `engine/adjudication/abstract_adjudication_html.py` `generate_abstract_adjudication_html` line 625, the abstract review page (.html) and the decisions file it makes; ID.
- **W02** WRITES, start: `engine/adjudication/ft_adjudication_html.py` `generate_ft_adjudication_html` line 475, the full-text review page (.html) and the decisions file it makes; ID.
- **W03** WRITES, start: `engine/acquisition/pdf_quality_html.py` `<module>` line 293, the dispositions file (.json) the acquisition and quality pages make; ID.
- **W04** WRITES, start: `engine/acquisition/pdf_quality_html.py` `_save_as_name` line 168, the file name the acquisition and quality pages tell a person to save a PDF under; ID.
- **W05** WRITES, start: `engine/acquisition/pdf_quality_html.py` `generate_acquisition_html` line 355, the acquisition and quality pages (.html), a row a paper; EE-COLUMN.
- **W06** WRITES, added: `engine/adjudication/screening_adjudicator.py` `_write_xlsx` line 410, the abstract queue workbook (.xlsx); OTHER: title, DOI and PMID; no id column.
- **W07** WRITES, start: `engine/adjudication/ft_screening_adjudicator.py` `_write_ft_xlsx` line 246, the full-text queue workbook (.xlsx); ID.
- **W08** WRITES, start: `engine/exporters/review_workbook.py` `create_review_workbook` line 129, the review workbook (.xlsx) both queues are built with; OTHER: whatever columns the caller gives; it knows no key.
- **W09** WRITES, start: `engine/acquisition/verify_downloads.py` `canonical_filename` line 84, the canonical name of a PDF file; EE-COLUMN.
- **W10** WRITES, start: `engine/acquisition/manual_list.py` `generate_manual_list` line 218, the manual download list (.csv and .html); ID.
- **W11** WRITES, added: `engine/acquisition/download.py` `download_papers` line 406, the name a downloaded PDF is saved under; ID.
- **W12** WRITES, start: `scripts/prepare_concordance_pdfs.py` `main` line 58, the concordance PDFs' file names and paper_manifest.csv; OTHER: EE- and the paper's rank in the script's own query; in the manifest on disk 12i found it equal to ee_identifier in 95 of 96 rows.
- **W13** WRITES, added: `scripts/pdf_acquisition/step1_export_citations.py` `main` line 48, citations_for_download.csv, a list to download from; ID.
- **W14** WRITES, added: `scripts/pdf_acquisition/step4_manual_download_list.py` `save_html` line 118, the older manual download list (.csv and .html); ID.
- **W15** WRITES, start: `engine/utils/progress.py` `ProgressReporter.report` line 83, the extraction progress line, on the console and in the log; EE-ID.
- **W16** WRITES, added: `engine/exporters/evidence_table.py` `_build_evidence_rows` line 69, the evidence table (.csv and .xlsx); ID.
- **W17** WRITES, added: `engine/exporters/docx_export.py` `export_evidence_docx` line 160, the evidence table (.docx); OTHER: a study label of author and year; no id.
- **W18** WRITES, added: `analysis/paper1/export_disagreement_pairs.py` `build_disagreement_rows` line 223, the disagreement pairs (.csv, .xlsx, .html); ID.
- **W19** WRITES, added: `analysis/paper1/adjudication.py` `generate_adjudication_html` line 466, the concordance page (.html) and the decisions file it makes; ID.
- **W20** WRITES, added: `engine/analysis/report.py` `_write_disagreements_csv` line 206, the concordance report (.csv and .html); ID.
- **W21** WRITES, start: `analysis/paper1/pi_audit_sampler.py` `_write_key_sheet` line 938, the PI audit key workbook, first audit (.xlsx); ID.
- **W22** WRITES, start: `analysis/paper1/pi_audit_sampler_v2.py` `<module>` line 859, the PI audit key workbook, second audit (.xlsx); ID.
- **W23** WRITES, start: `analysis/eval/score_screen2f.py` `disagreement_rows` line 287, the screening evaluation's per-paper lists (.csv, .md); ID.
- **W24** WRITES, start: `analysis/eval/screen2f_export.py` `main` line 127, the screening export's manifest (.json); ID.
- **W25** WRITES, added: `analysis/eval/adjud01_pairs.py` `disagreement_pairs` line 81, the pairs given to a person to label (.json); OTHER: pair_id, papers.id and the field name in one string.
- **W26** WRITES, added: `analysis/paper1/pass2_full.py` `build_preliminary_report` line 608, the judge's reports (.md), written by seven programs; ID.
- **W27** WRITES, added: `analysis/paper1/pi_audit_unblind.py` `_write_joined_sheet` line 888, the unblinding results workbook (.xlsx); ID.

The findings of the two `verify_downloads` rows:

- INT-j12-7 F1: two papers without ee_identifier, of one surname and year, share one canonical name and one stored path: STANDS; unit U1
- INT-j12-8 F2: success is recorded against a file just judged invalid: STANDS; unit U1
- INT-j12-8 F3: a file is matched to a paper on the key alone: STANDS; unit U7
- INT-j12-8 F4: every full_text_assets row of a paper is repointed, old versions included (R602): STANDS; unit U2
- INT-j12-8 F5: a replaced PDF leaves HUMAN_CONFIRMED standing (R908(b)): STANDS; unit U2
F5's statement: `engine/acquisition/verify_downloads.py` verify_downloads:265 `SET download_status = 'success',`

The proposed units, CC's division:

- **U1** verify_downloads: a name of the paper's own, and the path of the file that was checked. Closes: INT-j12-7 (F1) closed; F2 of INT-j12-8 closed; W09. Waits on D1 D2 D10; after -.
- **U2** verify_downloads: what a replaced PDF does to the paper's other records. Closes: F4 and F5 of INT-j12-8 closed; the row closed only with U7. Waits on D3 D4; after U1: it settles the path these statements write.
- **U3** the two queue workbooks: a returned row is compared with the paper its key names. Closes: R03, R05, W06, W07, W08 of INT-i12-77. Waits on D5 D6; after -.
- **U4** the abstract and full-text pages: the decisions file carries what the importer compares. Closes: R02, R04, W01, W02 of INT-i12-77. Waits on D5 D6 D7; after U3: it settles the comparison both use.
- **U5** the PDF quality and acquisition pages: the same for the dispositions file. Closes: R06, W03 of INT-i12-77; touches INT-g6-2. Waits on D5 D6 D7; after U3: the comparison; U4: the file's form.
- **U6** the human extraction workbook: the row's title is compared with the paper its EE-NNN names. Closes: R01, R09 of INT-i12-77. Waits on D5 D6 D8; after U3: the comparison; B18 and B19 change the same file.
- **U7** a PDF is compared with the paper its name points at. Closes: F3 of INT-j12-8; R07, R08, R11, R13 of INT-i12-77. Waits on D1 D6 D9; after U1: the name and its match rule.
- **U8** the concordance page: its decisions file, the same. Closes: R10, W19 of INT-i12-77. Waits on D5 D6 D7 D11; after U4: the file's form.

## (2) Each row in turn

The rulings the read stands on, whole from the plan. R596, which holds (c) and (d):

> | 2026-10-10 | R596 — Amends R595 (R595 stands as written; this is its amendment). (a) Recorded: the artifacts given to human extractors (PDF file names, workbooks) carry EE-{papers.id}. The second numbering (papers.ee_identifier) is on engine-side artifacts only (the DGX PDF file names, the concordance manifest). (b) R595's Phase A drops the check of filled workbook rows against two candidate papers. (c) The row stays Class 1, conditional, P5 with B18. Trigger: any engine path, in any review, that joins a key from an external or human-produced file to a paper through an identifier other than the one the file was keyed with. Its Phase A lists every engine path that reads a paper key from such a file or writes one into an artifact for people, and which identifier each uses. It may lower the class if no path can mis-join. (d) Engine-wide, not review-specific: the importer fix applies to every importer of a paper-keyed external file in any review (human extraction workbooks, adjudication files, and any later declared human arm, R14). Each row's content is cross-checked against the paper its key names, and a mismatch is refused; a key alone is never trusted. (e) Its justification is the engine's reuse across reviews, not Paper 1 or this review's concordance. | PI, 2026-10-10, between sessions 12i and 12j |

R906(b):

> R906(b) — The two verify_downloads rows: the PI's ruling, in his words quoted in STATUS,
>   on decision 1 as put, each on one line:
>   ----- BEGIN decision 1 as put -----
>   - **A. Both go to the slow lane, worked with INT-i12-77 (recommended).** The name form and the mismatch behaviour get decided once, on that row's own read. The package drops to three rows.
>   - **B. INT-j12-7 stays, INT-j12-8 goes slow.** One more row is fixed now. An unattended session picks the file-name form, and the INT-i12-77 work may undo it.
>   - **C. Both stay.** You would rule the name form and the mismatch behaviour now, without the INT-i12-77 read. The reviewer would likely answer "partly" on INT-j12-8, which sends it slow anyway.
>   *Confidence: moderately high.* These are design choices, and the fast lane is for fixes with one obvious answer.
>   ----- END decision 1 as put -----
>   In it "you" is the PI. What is ruled: option A. INT-j12-7 and INT-j12-8 need slow
>   handling and move to the slow lane (FL1); they are worked with INT-i12-77, whose
>   Phase A in P5 reads the key joins (R596(c), R596(d)). Their packages are not changed
>   by this ruling. The lane list of record is not edited; the move is recorded by this
>   clause and by dated notes at the package's attended step. The fast rows are then 68
>   and the slow 135 as the lane list has them, or 67 and 136 with C38 counted slow
>   (R901(d)), readings.

### INT-i12-77

The plan's row, whole:

> | INT-i12-77 | "EE-NNN" means two different things on this box, and the two numberings never coincide. One is `EE-{papers.id}`; the other is the stored column `papers.ee_identifier`. | 1 (conditional — R596(c): "The row stays Class 1, conditional, P5 with B18. Trigger: any engine path, in any review, that joins a key from an external or human-produced file to a paper through an identifier other than the one the file was keyed with.") | P5 with B18. Phase A, as R596(c) states it: "Its Phase A lists every engine path that reads a paper key from such a file or writes one into an artifact for people, and which identifier each uses. It may lower the class if no path can mis-join." R595's Phase A and fix stand as amended by R596(b) and R596(d); R596(e) gives the justification | R595, as amended by R596 | `12i_ee_locate.md` (script and output `12i_ee/ee_locate.py`, `12i_ee/ee_locate.json`) *Note 2026-10-11 (12k item 0c, R599; R601):* Wave 2 row 19 (L09a-C3 + L09b-C2 + L13-C1) extends this row — Class 1, P5; conditional — the read-out marks it "conditional / latent / weak"; entered at Class 1 with its condition stated, the owning package's Phase A may move the class (R599); evidence level, as the read-out states it: "reproduced (both xlsx imports, the workbook builder); code order (both JSON imports, the pages' export); conditional (file rows not matching this database's flagged papers)" (the read-out's cell: "1 (conditional / latent / weak) / P5, with INT-i12-77"). The read-out's existing-row cell: "extends INT-i12-77 (its Phase A list: six import paths, the two pages' export, the workbook builder)". Its statement (`12j_review_w2.md`, quoted): "every import path joins the file to a paper on a key alone; which key, per path // the decisions file the pages emit carries a bare `papers.id` and nothing else: no title, DOI, review, generation time or queue identity for an importer to check // A returned review workbook carries nothing that binds a row's decision to the paper it was exported for". R601: "Set: rows 6, 7, 8, 9, 13, 18, 20, 36, 37, 38 and 39, and the page/workbook halves of row 19. Files: abstract_adjudication_html.py, ft_adjudication_html.py, pdf_quality_html.py, review_workbook.py, and the xlsx/JSON file-format handling of the screening importers." Pre-tag: the page/workbook halves close on their minimum loud-failure fix (R601); full fix: requirement note on J1. The other half stays pre-tag with its full fix (R601). Reader file(s): `12j_review_w2/readers/L09a.md`; `12j_review_w2/readers/L09b.md`; `12j_review_w2/readers/L13.md`. *Note 2026-10-11 (12k item 0c, R600):* Wave 2 row 14 (L10-C5) names this row — the read-out's existing-row cell: "extends INT-g6-2; a Phase A site for INT-i12-77 (R596(d))". R600: "row 14: a note on INT-g6-2, package P2; its key-alone join is on INT-i12-77's Phase A list." The classed note for row 14 is on INT-g6-2; this note states no class or package. *Note 2026-10-11 (12k item 0c, R602):* Wave 2 adjacent item 12 (seen by L10) is noted on this row — no class or package stated — R602: "12 → note on INT-i12-77 (no writer of papers.ee_identifier), an input to its Phase A." The read-out (`12j_review_w2.md`, "New adjacent items", quoted): item 12: where — "`engine/core/database.py`"; what — "no writer of `papers.ee_identifier` anywhere in `engine/` or `scripts/`, though `verify_downloads` and the review pages assume one". *Note 2026-10-11 (R609):* row 19's page/workbook loud-failure fix (R601) rides in P4 with the FT importer rows of R601's set; the rest of this row stays in P5. *Note 2026-12-23 (12av-FL7 item 0, R906(b)):* INT-j12-7 and INT-j12-8 are worked with this row, by R906(b): `verify_downloads` matches a file to a paper by its name alone, a bare number on `papers.id` and an `EE-` name on `ee_identifier` (`12av_C1READ/12av_C1READ.md`), and it is among the paths this row's Phase A lists. The row stays OPEN. Class and package unchanged. |

Its reader sections, by heading: `12j_review_w2/readers/L09a.md`, "L09a-C3 — every import path joins the file to a paper on a key alone; which key, per path"; `L09b.md`, "L09b-C2 — the decisions file the pages emit carries a bare `papers.id` and nothing else: no title, DOI, review, generation time or queue identity for an importer to check"; `L13.md`, "L13-C1 — A returned review workbook carries nothing that binds a row's decision to the paper it was exported for". Its note of 2026-10-11 names row 14: `L10.md`, "L10-C5 — The disposition importer trusts `paper_id` alone: `review`, `mode` and `complete` are never checked, and a second file cannot revise".

What stands: the row's statement holds. The two numberings coincide for no paper on the live database (section 3). Each path, with the line quoted at HEAD and both of T3's answers:

- **R01** `paper_id = str(paper_id_raw).strip()` The key meets the paper at `validate_workbook:174 "SELECT printf('EE-%03d', id) FROM papers"`. Also there: 20 field values, two source quotes, the notes; the Title in column 4 (12i_ee_locate.md) is not read. Trigger NO: keyed with EE-{papers.id} (R596(a)) and joined as that. Cross-check ABSENT: the key's form and that such a paper exists are checked, nothing of the row's content.
- **R02** `paper_id = rec.get("paper_id")` The key meets the paper at `_apply_abstract_decisions:702 "SELECT id, status FROM papers WHERE id = ?", (paper_id,)`. Also there: decision, note; the title, DOI and PMID it stores are looked up from the database by the key. Trigger NO: keyed with papers.id by the page and joined on it. Cross-check ABSENT: only that the key is not empty; a paper not in the database is still recorded and counted.
- **R03** `pmid = (row[pmid_col].value or "") if pmid_col is not None else ""` The key meets the paper at `_apply_abstract_decisions:706 "SELECT id, status FROM papers WHERE pmid = ?", (str(pmid),)`. Also there: Title (stored, not compared), category, decision, notes. Trigger NO: the workbook has no id column and is joined on two of its own columns; papers.doi is not UNIQUE, so a DOI can name two papers and the first row found is taken. Cross-check ABSENT: the row's Title is stored beside the paper the PMID or DOI finds, not compared.
- **R04** `paper_id = rec.get("paper_id")` The key meets the paper at `_apply_ft_decisions:553 review_db.update_status(paper_id, decision)`. Also there: decision, note; the title it stores is looked up from the database by the key. Trigger NO: keyed with papers.id by the page and joined on it. Cross-check ABSENT: the key's type is checked, and a paper not at FT_FLAGGED is refused; the file carries nothing else to compare.
- **R05** `paper_id = row[paper_id_col].value if paper_id_col is not None else None` The key meets the paper at `_apply_ft_decisions:553 review_db.update_status(paper_id, decision)`. Also there: Title and Reason Code (stored, not compared), decision, notes; the EE-ID, DOI and PMID columns are there and not read. Trigger NO: keyed with papers.id by the exporter and joined on it. Cross-check ABSENT: the key's type is checked, and a paper not at FT_FLAGGED is refused; the row's Title is stored, not compared.
- **R06** `pid = entry.get("paper_id")` The key meets the paper at `validate_disposition_json:113 row = conn.execute("SELECT id FROM papers WHERE id = ?", (pid,)).fetchone()`. Also there: disposition, reason, detail; the file's review, mode and exported_at are there and not read. Trigger NO: keyed with papers.id by the page and joined on it. Cross-check ABSENT: that such a paper exists is checked, nothing else, the file's own review name included.
- **R07** `pid = int(stem)` The key meets the paper at `_match_file_to_paper:107 return pid, "bare_integer"`. Also there: the first 4 bytes and the size of the file (_validate_pdf); no title, DOI or text. Trigger NO: the pages tell the person to save as {papers.id}.pdf, and it is joined as that. Cross-check ABSENT: nothing of the file is compared with the paper.
- **R08** `ee_id = ee_match.group(1)` The key meets the paper at `_match_file_to_paper:115 return ee_index[ee_id], "ee_prefixed"`. Also there: the first 4 bytes and the size of the file (_validate_pdf); author and year in the name are not read. Trigger YES: a file named EE-{papers.id}, as the extractors' PDFs are (R596(a)), is joined through papers.ee_identifier; a file this module itself named is not affected. Cross-check ABSENT: nothing of the file or of the rest of its name is compared with the paper.
- **R09** `paper_id_str = f"EE-{paper_id:03d}"` Also there: the source quote. Trigger NO: the key was stored as the workbook gave it and is asked for as EE-{papers.id}. Cross-check ABSENT: the key alone picks the quote shown beside a paper.
- **R10** `str(entry["paper_id"]),` Also there: field, the two arms, decision; the two values the person judged are not in the file. Trigger NO: keyed with papers.id by the page and stored as that. Cross-check ABSENT: not even that such a paper exists is checked.
- **R11** `dest = pdf_dir / f"{p['id']}.pdf"` Also there: whether the file is a valid PDF. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: a file of that name that is a PDF is recorded as the paper's.
- **R12** `bare_path = pdf_dir / f"{p['id']}.pdf"` Also there: the first 4 bytes of the file. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: a file of that name takes the paper off the list; nothing is recorded.
- **R13** `pdf_candidates = list(pdf_dir.glob(f"{pid}_*.pdf")) + list(` Also there: nothing; used only when no stored path is found on disk. Trigger NO: the leading number is taken as papers.id. Cross-check ABSENT: the file is parsed as the paper's text.
- **R14** `pdf_path = pdf_dir / f"{paper_id}.pdf"` Also there: the file's sha256 (stored). Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: the paper is advanced on the file's being there.
- **R15** `dest = PDF_DIR / f"{paper_id}.pdf"` Also there: whether the file is a valid PDF. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: a file of that name skips the download.
- **R16** `dest = PDF_DIR / f"{r['paper_id']}.pdf"` Also there: whether the file is a valid PDF. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: a file of that name is logged as already there.
- **R17** `if (PDF_DIR / f"{pid}.pdf").exists():` Also there: nothing. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: a file of that name takes the paper off the list.
- **R18** `src = pdf_dir / f"{paper_id}.pdf"` Also there: nothing. Trigger NO: the name is papers.id and is looked for as that. Cross-check ABSENT: the file is copied under the paper's author and year.
- **R19** `pid = insert_paper_at_status(` Also there: title, abstract, authors, journal, year, the text's bytes. Trigger NO: it joins to no paper; each entry makes a new one in an empty review. Cross-check ABSENT: the text is bound to its entry by its path alone; its title is not looked for in it.
- **R20** `conn, status=ENTRY_STATUS, title=e.title, source=source,` Also there: abstract, authors, journal, year. Trigger NO: it joins to no paper; each entry makes a new one. Cross-check ABSENT: nothing to compare; the entry is the paper's record.
- **R21** `return row.get("doi") or row.get("pmid") or row["title"]` Also there: year, journal, source. Trigger NO: it joins to no paper of the database; the results are written to CSV files. Cross-check ABSENT: the key alone ties an abstract to its row.
- **R22** `comp_by_id = {int(r["row_id"]): r for r in completed_rows}` Also there: field, arm value and window strategy, compared with the key workbook's. Trigger NO: keyed with row_id by the sampler and joined on it. Cross-check PRESENT: field_name, arm_value and source_window_strategy are compared with the key workbook's row; a mismatch aborts, nothing written.
- **R23** `pi=pi_by_id[rid],` Also there: the adjudication only. Trigger NO: keyed with row_id by the sampler and joined on it. Cross-check ABSENT: the two workbooks are joined on row_id alone.
- **R24** `"paper_id": str(r[idx["paper_id"]]),` Also there: field, arm, the two verdicts, the PI's notes. Trigger NO: keyed with papers.id and joined on it with field and arm. Cross-check ABSENT: a row neither run holds is skipped, nothing is compared.
- **R25** `out[int(d["paper_id"])] = {` Also there: ee_identifier, title, decision, notes, the models' columns. Trigger NO: keyed with papers.id and joined on it. Cross-check ABSENT: the title is carried into the report, not compared.
- **R26** `return [{"paper_id": int(r["paper_id"]), "label_after_full": r["label_after_full"].strip().lower(),` Also there: the label, a source, a date. Trigger NO: keyed with papers.id and joined on it. Cross-check ABSENT: a paper not in the labels is skipped.
- **R27** `o2_hits = [r for r in silent if final[subject].get(int(r["paper_id"])) in (lib.IN, lib.FLAGGED)]` Also there: the verdict. Trigger NOT-ESTABLISHED: no file of the tree writes it, so what keyed it is not in the code. Cross-check ABSENT: the key alone picks the run's outcome.
- **R28** `ids = [int(r["paper_id"]) for r in wb_rows]` Also there: ee_identifier, the abstract's first characters. Trigger NO: keyed with papers.id and joined on it. Cross-check PRESENT: the row's abstract is compared with the start of the paper's; a mismatch is listed in the export's manifest, and nothing is refused.
- **R29** `counts = Counter(labels[p["pair_id"]] for p in sample)` Also there: the label. Trigger NO: keyed with pair_id by the same program and joined on it. Cross-check ABSENT: a pair without a label stops the run; nothing is compared.
- **W01** `paper_id: pid,` Also there: the page shows title, DOI and abstract; the file holds decision and note, and the review only in its name. An importer could check the key against: nothing: the file carries the key, the decision and the note.
- **W02** `paper_id: pid,` Also there: the page shows title and rationale; the file holds decision and note, and the review only in its name. An importer could check the key against: nothing: the file carries the key, the decision and the note.
- **W03** `papers.push({{ paper_id: pid, disposition: 'UNSET', exclude_reason: null, exclude_detail: null }});` Also there: review, exported_at, mode, complete; per paper the disposition and its detail. An importer could check the key against: the review name and the mode; nothing of the paper.
- **W04** `return f"{paper['id']}.pdf"` Also there: nothing. An importer could check the key against: nothing: the name is the key.
- **W05** `<td class="ee">{_esc(p['ee_identifier'])}</td>` Also there: the papers.id beside it, author, year, title, links. An importer could check the key against: nothing comes back from the shown row; the file made from it is W03.
- **W06** `ColumnDef(key="pmid", header="PMID", width=12),` Also there: abstract, year, journal, the models' decisions. An importer could check the key against: the title, year and journal against the paper the PMID or DOI finds.
- **W07** `ColumnDef(key="paper_id", header="Paper ID", width=10),` Also there: the stored ee_identifier under the heading EE-ID, title, DOI, PMID, abstract, year, journal. An importer could check the key against: the title, DOI, PMID and EE-ID against the paper the id names.
- **W08** `ws_queue = wb.create_sheet("Review Queue")` Also there: the count of rows, the database's path and the export date on the Instructions sheet. An importer could check the key against: the caller's columns; no mark ties a row to what was exported.
- **W09** `return f"{ee_part}_{author_part}_{year_part}.pdf"` Also there: first author's surname and the year; EE-000 where the paper has no ee_identifier. An importer could check the key against: the surname and year in the name against the paper's.
- **W10** `"paper_id": p["id"],` Also there: ee_identifier, author, year, title, DOI, PMID, and the name to save under. An importer could check the key against: nothing comes back but a PDF named {papers.id}.pdf.
- **W11** `dest = pdf_dir / f"{pid}.pdf"` Also there: nothing. An importer could check the key against: nothing: the name is the key.
- **W12** `new_name = f"{ee_id}_{last_name}_{year}.pdf"` Also there: author and year in the name; the manifest also holds papers.id and the title. An importer could check the key against: the author and year in the name; in the manifest, papers.id and the title.
- **W13** `"paper_id": r["id"],` Also there: title, DOI, PMID, source, status. An importer could check the key against: the title, DOI and PMID.
- **W14** `<td class="save-as">{p['paper_id']}.pdf</td>` Also there: title, DOI, source, and the name to save under. An importer could check the key against: nothing comes back but a PDF named {papers.id}.pdf.
- **W15** `f"Paper EE-{paper_id:03d} {status} | "` Also there: status and times. An importer could check the key against: nothing comes back.
- **W16** `headers = ["paper_id", "pmid", "doi", "title", "authors", "year", "journal",` Also there: PMID, DOI, title, authors, year, journal. An importer could check the key against: the PMID, DOI and title; no importer of it exists.
- **W17** `base_values = [study_label, str(paper["year"] or ""), paper["journal"] or ""]` Also there: journal. An importer could check the key against: nothing that names one paper; no importer of it exists.
- **W18** `"paper_id": pid,` Also there: a label and the title. An importer could check the key against: the title; the judge's loaders read the .csv back on the id alone.
- **W19** `paper_id: parseInt(card.dataset.pid),` Also there: field, the two arms, decision. An importer could check the key against: nothing of the paper; the two arms' names and the field.
- **W20** `"arm_a", "arm_b", "paper_id", "field_name", "tier",` Also there: field, the two values, the score. An importer could check the key against: nothing of the paper; no importer of it exists.
- **W21** `"row_id", "verification_id", "paper_id", "ee_identifier",` Also there: ee_identifier, row_id, arm, field, verdict; the blinded workbook carries row_id only. An importer could check the key against: field, arm value and window strategy, as R22 checks.
- **W22** `"judge_rubric_family", "paper_id", "ee_identifier", "field_name",` Also there: ee_identifier, row_id, arm, field, verdicts; the blinded workbook carries row_id only. An importer could check the key against: field and arm value; no reader of the second audit's workbooks exists.
- **W23** `row = {"paper_id": p, "ee_identifier": lab["ee"], "title": lab["title"], "PI_decision": lab["pi"],` Also there: ee_identifier, title, the PI's decision. An importer could check the key against: the title; no importer of it exists.
- **W24** `prefix_mismatch.append({"paper_id": pid, "ee": r["ee_identifier"], "first_diff_index": k,` Also there: ee_identifier, the mismatch. An importer could check the key against: nothing comes back.
- **W25** `"pair_id": f"{pid}::{f}",` Also there: papers.id, field, the two values and snippets. An importer could check the key against: the two values; R29 compares nothing.
- **W26** `L.append(f"| {r['paper_id']} | {r['n']} |")` Also there: field, arm, verdict. An importer could check the key against: nothing comes back.
- **W27** `headers = list(key_header) + pi_cols` Also there: all the key workbook's columns, ee_identifier, field and arm among them, and the PI's answers. An importer could check the key against: field, arm and verification id, as nothing now does (R24).

The start list (T4), item by item:

- lane list, target: `analysis/paper1/human_import.py` `store_human_extractions`: R01
- lane list, target: `analysis/paper1/human_import.py` `validate_workbook`: R01
- lane list, target: `engine/adjudication/screening_adjudicator.py` `_import_abstract_json`: R02
- lane list, target: `engine/adjudication/screening_adjudicator.py` `_import_abstract_xlsx`: R03
- lane list, target: `engine/adjudication/screening_adjudicator.py` `_apply_abstract_decisions`: R02, R03; the join of both
- lane list, target: `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_json`: R04
- lane list, target: `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_xlsx`: R05
- lane list, target: `engine/adjudication/ft_screening_adjudicator.py` `_apply_ft_decisions`: R04, R05; the join of both
- lane list, target, listed twice: `engine/acquisition/pdf_quality_import.py` `import_dispositions`: R06; the same def in both target columns
- plan row, the pages' export: `engine/adjudication/abstract_adjudication_html.py` `generate_abstract_adjudication_html`: W01
- plan row, the pages' export: `engine/adjudication/ft_adjudication_html.py` `generate_ft_adjudication_html`: W02
- plan row, the workbook builder: `engine/exporters/review_workbook.py` `create_review_workbook`: W08
- plan row, INT-g6-2's site: `engine/acquisition/pdf_quality_import.py` `validate_disposition_json`: R06
- plan row, verify_downloads: `engine/acquisition/verify_downloads.py` `_match_file_to_paper`: R07, R08
- plan row, verify_downloads: `engine/acquisition/verify_downloads.py` `canonical_filename`: W09
- 12i_ee_locate.md: `analysis/paper1/human_import.py` `validate_workbook`: R01
- 12i_ee_locate.md: `analysis/paper1/adjudication.py` `_get_snippet`: R09
- 12i_ee_locate.md: `engine/utils/progress.py` `ProgressReporter.report`: W15
- 12i_ee_locate.md: `engine/core/database.py`: not a path: the column's definition, no file read or written
- 12i_ee_locate.md: `engine/acquisition/manual_list.py` `generate_manual_list`: R12, W10
- 12i_ee_locate.md: `engine/acquisition/pdf_quality_check.py` `run_quality_check`: not a path: a console and log line only
  note: W03 is held by another def than generate_acquisition_html of engine/acquisition/pdf_quality_html.py
  note: W04 is held by another def than generate_acquisition_html of engine/acquisition/pdf_quality_html.py
- 12i_ee_locate.md: `engine/acquisition/pdf_quality_html.py` `generate_acquisition_html`: W03, W04, W05
- 12i_ee_locate.md: `engine/adjudication/ft_screening_adjudicator.py` `_write_ft_xlsx`: W07
- 12i_ee_locate.md: `engine/migrations/007_add_judge_tables.py`: not a path: a comment
- 12i_ee_locate.md: `analysis/paper1/pi_audit_sampler.py` `_write_key_sheet`: W21
- 12i_ee_locate.md: `analysis/paper1/pi_audit_sampler_v2.py` `_write_key_sheet`: W22
- 12i_ee_locate.md: `analysis/eval/score_screen2f.py` `disagreement_rows`: W23
- 12i_ee_locate.md: `analysis/eval/screen2f_export.py` `main`: R28, W24
- 12i_ee_locate.md: `scripts/backfill_authors.py` `main`: not a path: a console line only
- 12i_ee_locate.md: `scripts/parse_expanded_corpus.py` `_main_locked`: not a path: a log line only
- 12i_ee_locate.md: `scripts/rescreen_with_specialty.py`: gone from HEAD
- 12i_ee_locate.md, the concordance manifest: `scripts/prepare_concordance_pdfs.py` `main`: R18, W12

### INT-j12-7

The plan's row, whole:

> | INT-j12-7 | `verify_downloads` points two papers at one PDF when `ee_identifier` is NULL (canonical name is not unique per paper) | 1 | P4 | R599 | `12j_review_w2.md` row 10 (L10-C1; `engine/acquisition/verify_downloads.py` — `canonical_filename`, `verify_downloads`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` *Note 2026-12-23 (12av-FL7 item 0, R906(b)):* read by 12av-C1READ (`12av_C1READ/12av_C1READ.md`): the finding stands at HEAD; its fix needs a file name that holds the paper's own id and a change to `_match_file_to_paper`, which reads that name back and which this row's targets did not list. The form of that name is a design choice that meets INT-i12-77. The row moves to the slow lane (FL1) and is worked with INT-i12-77, by R906(b); the lane list of record is not edited. It shares the line `actual_path = pdf_dir / canon` with INT-j12-8, so the order of the two fixes matters. The row stays OPEN. Class and package unchanged. |

Its reader section: `12j_review_w2/readers/L10.md`, "L10-C1 — `verify_downloads` points two papers at one PDF when `ee_identifier` is NULL (canonical name is not unique per paper)".

STANDS. `canonical_filename` still gives a paper without an `ee_identifier` the prefix `EE-000`, and the stored path is still built from that name. A file so named is not matched on the next run: `_match_file_to_paper` looks `EE-000` up among the stored `ee_identifier`s. On the live database none of the names shared by two papers is among the papers `verify_downloads` selects today, one of which has no `ee_identifier` (section 3).

### INT-j12-8

The plan's row, whole:

> | INT-j12-8 | `verify_downloads` records success against a file it has just judged invalid; and matches file to paper on the key alone | 1 | P4 | R599; R602 | `12j_review_w2.md` row 11 (L10-C2; `engine/acquisition/verify_downloads.py` — `verify_downloads`, `_match_file_to_paper`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` *Note 2026-10-11 (12k item 0c, R602):* Wave 2 adjacent item 13 (seen by L10) is noted on this row — Class 1, P4 (R602 states the class; the package is this row's) — R602: "13 → note on INT-j12-8 (row 11), Class 1: verify_downloads repoints pdf_path on every full_text_assets row of a paper, including earlier versions whose pdf_hash describes the previous file." The read-out (`12j_review_w2.md`, "New adjacent items", quoted): item 13: where — "`engine/core/database.py` (`full_text_assets`)"; what — "`paper_id` is not unique, and `verify_downloads` repoints `pdf_path` on every row of a paper, including earlier parse versions whose `pdf_hash` describes the previous file". *Note 2026-12-23 (12av-FL7 item 0, R906(b), R908(b)):* read by 12av-C1READ (`12av_C1READ/12av_C1READ.md`): this row holds three findings, and all three stand at HEAD: success recorded against a file just judged invalid; a file matched to a paper on the key alone, for which no fix is stated and which R596(d) rules under INT-i12-77; and R602's, the repointing of every `full_text_assets` row of a paper. The row moves to the slow lane (FL1) and is worked with INT-i12-77, by R906(b); the lane list of record is not edited. Added by R908(b), Class 1: since INT-j12-9's fix a paper at `HUMAN_CONFIRMED` is not checked again, and nothing clears that status when the paper's PDF is replaced, so a confirmation can outlive the file it was made on; the fix of this row clears it, or says why not. Readings of that read that open no row (R908(d)): a skipped rename is counted and printed as "Papers renamed"; `verify_downloads` also registers excluded and unscreened papers, which the reader calls an extension of INT-i12-36; `_get_papers_to_check` can select one paper twice when it has more than one asset row. The row stays OPEN. Class and package unchanged. |

Its reader section: `L10.md`, "L10-C2 — `verify_downloads` records success against a file it has just judged invalid; and matches file to paper on the key alone".

STANDS, all four of its findings (F2 to F5 in section 1). F2: where the canonical name is already taken, the rename is skipped, and `actual_path = pdf_dir / canon` still records the taken name, whether or not that file passed `_validate_pdf`. F3: paths R07 and R08. F4: the UPDATE has no condition but the paper. F5: the UPDATE of `papers` names three columns, `pdf_quality_check_status` not among them, and nothing else in the module names that column.

The places of `12av_C1READ`, found again by their quoted lines:

lines of the two rows there: 14
- INT-j12-7 `engine/acquisition/verify_downloads.py` `ee_part = ee_identifier or "EE-000"`: line 81 then, 81 now
- INT-j12-7 `engine/acquisition/verify_downloads.py` `return f"{ee_part}_{author_part}_{year_part}.pdf"`: line 84 then, 84 now
- INT-j12-7 `engine/acquisition/verify_downloads.py` `if new_path.exists() and new_path != old_path:`: line 250 then, 250 now
- INT-j12-7 `engine/acquisition/verify_downloads.py` `actual_path = pdf_dir / canon`: line 262 then, 262 now
- INT-j12-7 `engine/acquisition/verify_downloads.py` `ee_match = re.match(r"^(EE-\d+)", stem)`: line 111 then, 111 now
- INT-j12-7 `tests/test_verify_downloads.py` `assert result == "EE-000_Smith_2023.pdf"  # "Smith J" → last word "J" is 1 char → use "Smith"`: line 142 then, 142 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `is_valid, reason = _validate_pdf(pdf_path)`: line 225 then, 225 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `actual_path = pdf_dir / canon`: line 262 then, 262 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `renamed.append((pdf_path, canonical_path, pid))`: line 242 then, 242 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `if pid in paper_index:`: line 106 then, 106 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `if ee_id in ee_index:`: line 114 then, 114 now
- INT-j12-8 `engine/acquisition/verify_downloads.py` `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",`: line 279 then, 279 now
- INT-j12-8 `engine/core/database.py` `paper_id            INTEGER NOT NULL REFERENCES papers(id),`: line 192 then, 192, 203 now
- INT-j12-8 `engine/parsers/pdf_parser.py` `"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1",`: line 1050 then, 1054 now <- NOT THE SAME
places not at their 12av line: 1

The one that moved is in `pdf_parser.py`; INT-i12-17's fix (`cd659f9`, restored at `488eff2`) came after that read. Its text is unchanged. A line found at two numbers (`database.py`) is the same text in two tables; the first is `full_text_assets`.

## (3) The design choices

What they stand on, from `counts_12aw.py data/surgical_autonomy`. The live database was opened read-only and no row's content printed; the folders were listed and no file opened.

```
papers: 10039
papers with ee_identifier NULL: 9391
distinct ee_identifier that are not NULL: 648
ee_identifier is "EE-" and the paper's own id, zero-padded to three: 0
not NULL and not that: 648
not NULL, not its own, and equal to EE-{id} of another paper: 648
largest id has more than three digits: True
papers whose id is 1000 or more: 9040
full_text_assets rows: 794
papers with a row: 455
papers with more than one row: 336
rows whose pdf_path is empty: 0
rows whose pdf_path is not on disk: 74
distinct pdf_path held by rows of two or more papers: 0
papers by pdf_quality_check_status: AI_CHECKED 17, HUMAN_CONFIRMED 364, None 9658
papers at HUMAN_CONFIRMED: 364
human_extractions rows: the table does not exist
all papers: papers: 10039
all papers: with ee_identifier NULL: 9391
all papers: canonical names two or more papers would share: 18
all papers: papers under such a name: 9237
all papers: of those names, beginning EE-000: 18
the papers verify_downloads selects: papers: 392
the papers verify_downloads selects: with ee_identifier NULL: 1
the papers verify_downloads selects: canonical names two or more papers would share: 0
the papers verify_downloads selects: papers under such a name: 0
the papers verify_downloads selects: of those names, beginning EE-000: 0
pdfs/: entries: 382
pdfs/: names ending .pdf: 381
pdfs/: form 1 a bare number: 0
pdfs/: form 2 EE- and digits alone: 0
pdfs/: form 3 canonical, EE-000: 0
pdfs/: form 4 canonical, another EE-: 381
pdfs/: form 5 EE- and digits, any other text after: 0
pdfs/: form 6 any other name: 0
pdfs/: bare numbers that are an id verify_downloads selects: 0
pdfs/: bare numbers that are the id of any paper: 0
pdfs/: EE- names that verify_downloads would match: 379
pdfs/: EE- names whose number is also papers.id of ANOTHER paper than the match: 379
concordance_pdfs/: entries: 100
concordance_pdfs/: names ending .pdf: 99
concordance_pdfs/: form 1 a bare number: 0
concordance_pdfs/: form 2 EE- and digits alone: 0
concordance_pdfs/: form 3 canonical, EE-000: 0
concordance_pdfs/: form 4 canonical, another EE-: 92
concordance_pdfs/: form 5 EE- and digits, any other text after: 7
concordance_pdfs/: form 6 any other name: 0
```

No count asked for in 2e had to be left out. `canonical_filename` does no padding of its own: it writes the stored `ee_identifier` as it is. The padding used for "its own id" is three digits, the form of `human_import.py`'s `printf('EE-%03d', id)`. The options are those CC sees; none is chosen.

**D1. What form of PDF file name holds the paper's own id, and how is it read back?** Rows: INT-j12-7, INT-j12-8, INT-i12-77. Raised by W09, R07, R08, R13. All 381 PDFs in the folder carry an `EE-` number, and for 379 of them that number is also the `papers.id` of another paper.
- (a) `EE-{papers.id}_Author_Year.pdf`, read back on `papers.id`. One numbering for people and engine. Every file now in the folder would be read as another paper's unless all are renamed, with their stored paths, first.
- (b) `{papers.id}_Author_Year.pdf`, read back on the leading number. `parse_all_pdfs` already looks for `{pid}_*.pdf`. The matcher gains a form; `EE-` names stay on the stored column or are refused.
- (c) The stored `ee_identifier` where there is one, and a form with `papers.id` only where there is none. No file on disk is renamed. Two forms stay, and R08's trigger stays open for a file named by the other numbering.
- (d) Both numbers in the name. A name that disagrees with itself can be refused. Longer names; a file saved by a person still has only one.

**D2. What does `verify_downloads` record when the canonical name is already taken?** Row: INT-j12-8 (F2), with INT-j12-7. Raised by `if new_path.exists() and new_path != old_path:` and `actual_path = pdf_dir / canon`.
- (a) The file that was checked, under the name it still has. The paper keeps a good path; the name is not canonical, and the invalid file stays.
- (b) Nothing; the paper is reported as a conflict and stays as it was. A person clears it.
- (c) An invalid file is moved aside and the good one takes its name. The program then moves files it judged bad.
- For two good files of one paper, a second question: the same three options, or the newer file by time.

**D3. What happens to a paper's `full_text_assets` rows when its PDF is replaced?** Row: INT-j12-8 (F4, R602). Raised by the UPDATE of every row. 336 papers have more than one row; 74 rows name a file that is not on disk.
- (a) Only the newest row's path is changed. Older rows keep a path that may be gone; the newest row's hash may describe the old file until the next parse.
- (b) Only rows whose `pdf_hash` is the file's own are changed; for a file with no such row a new row is added. The program must hash each file. Readers that join without taking one row (`pdf_quality_check`, `pdf_quality_html`, `parse_expanded_corpus`) see one more row.
- (c) A rename changes every row, since the bytes are the same; a replacement adds a row. The two must be told apart, which again needs the hash.
- (d) No asset row is touched; only `papers.pdf_local_path` is set, and the parser writes the rows. The parser looks at the asset row first.
- `verify_hashes` bears on each: it joins every asset row, orders by paper only and keeps the first it meets.

**D4. Does a replaced PDF clear HUMAN_CONFIRMED?** Row: INT-j12-8 (F5, R908(b)). 364 papers are at it.
- (a) Yes, when the file's hash differs from the recorded one. A paper with no recorded hash needs a rule of its own. A file replaced under its canonical name is seen too.
- (b) Yes, whenever the recorded path changes. A plain rename then clears a good confirmation, and a file replaced in place is not seen.
- (c) No; the paper is listed in the report for a person. The confirmation still outlives its file.
- (d) The confirmation is bound to the hash of the file it was made on, and a reader compares the two. This needs a column, so a migration.
- Under (a) and (b), whether AI_CHECKED is cleared too.

**D5. What does an importer compare, for each kind of file?** Rows: INT-i12-77; R596(d). What each file carries today:

| file | carries beside its key | paths |
|---|---|---|
| full-text queue workbook | title, DOI, PMID, `ee_identifier` | R05, W07 |
| abstract queue workbook | title, year, journal; its key is the PMID or DOI | R03, W06 |
| human extraction workbook | title in column 4 (12i) | R01 |
| dispositions file (PDF pages) | review and mode; nothing of the paper | R06, W03 |
| abstract and full-text decisions files | **only the key** (the review in the file's name) | R02, R04, W01, W02 |
| concordance decisions file | **only the key**, with the field and arms | R10, W19 |
| PDF named by a bare number | **only the key** in its name; the paper itself inside | R07, R11, R13, W04, W11 |
| PDF with a canonical name | author and year in its name; the paper itself inside | R08, W09 |

- (a) The title alone, put into every file that lacks it. One rule for all; titles repeat rarely, but that is not measured here.
- (b) Every identity column the file carries, and all must agree. Stricter; a DOI added to the database after the export refuses a good file.
- (c) A mark written at export for each row or file, and compared at import. It catches edits a title cannot, such as an older queue; it needs a store of marks or a hash rule, and the human extraction workbook was made outside this code.

**D6. What counts as a mismatch, and what is refused?** Rows: INT-i12-77, INT-j12-8 (F3).
- Refused: (a) the whole file, nothing written, as `_import_abstract_json` and the full-text importers now do for a malformed record; (b) the row alone, the rest imported and the refused ones listed.
- Compared: (a) exact text; (b) text with case, spaces and punctuation folded; (c) the start of the text, as R28 does for abstracts. Exact text refuses a title that a spreadsheet or a person changed in form only.

**D7. What happens to a decisions file saved before the change, which carries only the key?** Rows: INT-i12-77. Paths R02, R04, R06, R10.
- (a) Refused; the page is made again and the decisions entered again.
- (b) Accepted only when the caller asks for it by name, and recorded as unchecked.
- (c) Accepted with a warning. R596(d) says a key alone is never trusted.

**D8. What key does the human workbook use for a paper whose id has four digits?** Row: INT-i12-77. Raised by `_PAPER_ID_RE = re.compile(r"^EE-\d{3}$")`. 9,040 papers have an id of 1000 or more, and each would be refused as badly formed.
- (a) Three digits or more. (b) A fixed wider form; workbooks already given out keep three. (c) Left as it is, with the limit stated.

**D9. What is a PDF compared with?** Rows: INT-j12-8 (F3), INT-i12-77. Raised by R07, R08, R11, R13.
- (a) The title or DOI is looked for in the text of the first pages. No model. A scanned PDF has no text and needs a rule of its own.
- (b) A person confirms a list of file and paper before anything is recorded. One more human step.
- (c) A model reads the first page, as the quality check already does for language and type. The quality check would be the place, not `verify_downloads`.
- (d) A file the engine downloaded is trusted by a recorded hash; only files a person saved are compared.

**D10. Does `papers.ee_identifier` get a writer?** Rows: INT-i12-77 (R602, item 12), INT-j12-7. No line of `engine/`, `scripts/` or `analysis/` writes it; 648 live papers have one and 9,391 do not. A new review has none, so there every canonical name begins `EE-000`.
- (a) A writer, at a stated point such as the paper's insertion or its inclusion, with a stated rule. The two numberings go on.
- (b) No writer; the column is a stored label of this review, and nothing joins on it.
- (c) The column is retired from file names, pages and workbooks, and EE-{papers.id} takes its place. The headings "EE-ID" that now show the stored value would show another number for the same paper.

**D11. Which of the paths found belong to INT-i12-77's fix?** Row: INT-i12-77. R596(d) says "every importer of a paper-keyed external file in any review".
- (a) Every path that reads, the analysis and evaluation tools among them.
- (b) Those whose reading changes the review database: R01 to R08, R10, R11, R13 and R14, and the entry importers R19 and R20, which make papers and join to none.
- (c) The six import paths and `verify_downloads`, as the row names them.
- The units below take R01 to R11 and R13. They leave out, for this choice: R12 and R17 (they only shorten a list), R14 (selects the retired status `SCREENED_IN`), R15, R16 and R18 (older scripts), R19 to R21 (no join to a paper of the database), and R22 to R29 (analysis and evaluation tools, two of which already compare).

## (4) The proposed units

CC's proposal, in a proposed order; the ruling makes the units. Paths by R596(c)'s and R596(d)'s answers, for its last sentence: trigger YES 1, NO 27, NOT-ESTABLISHED 1; cross-check PRESENT 2, ABSENT 27. Whether the class may be lowered is the ruling's.

R601's minimum fix for the page and workbook halves rides in P4 (R609); U3, U4 and U5 touch the same files. U1, U2 and U7 change the same def, so they cannot run side by side. U3 to U6 and U8 share one comparison; U3 is put first because its workbook already carries every column.

No unit changes a def that `scripts/run_pipeline.py`, `engine/agents/ft_screener.py` or `engine/analysis/concordance.py`, the reach table's three seeds, reaches. So, as that table reads it, none changes what Run 7's command computes or measures. The table leaves one thing out by its own rule: the PATH seed does not follow `_stage_parse`, and `scripts/run_pipeline.py` calls `parse_all_pdfs` there. U7's change to `parse_all_pdfs` is therefore on that command's parse stage, and would bear on any paper that stage still has to parse; whether Run 7 has any is not established here. U1, U2 and U7 change what `verify_downloads` stores, if it is run on live before Run 7.

"no" to each of the four facts is read from the quoted test fixtures (a database under `tmp_path`) and from the count of lines naming ollama. The two of `pdf_parser.py` belong to its vision parser, which U7 does not change.

### U1. verify_downloads: a name of the paper's own, and the path of the file that was checked

- closes: INT-j12-7 (F1) closed; F2 of INT-j12-8 closed; W09
- fix file `engine/acquisition/verify_downloads.py` `canonical_filename`: ENGINE; not reached
- fix file `engine/acquisition/verify_downloads.py` `_match_file_to_paper`: ENGINE; not reached
- fix file `engine/acquisition/verify_downloads.py` `verify_downloads`: ENGINE; not reached
- fix file `tests/test_verify_downloads.py`: TEST; 42 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: two papers with no ee_identifier, one surname and year, two files: each stored path holds its own file's bytes, and a second run matches both; and with an HTML page under the canonical name and a good {id}.pdf, the stored path passes _validate_pdf
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` canonical_filename:81 `ee_part = ee_identifier or "EE-000"`
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` verify_downloads:262 `actual_path = pdf_dir / canon`
  lines of `engine/acquisition/verify_downloads.py` that name ollama: 0
  where the test's files are: `tests/test_verify_downloads.py`:40 `db = ReviewDatabase(review_name, data_root=tmp_path)`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D1 D2 D10; after -
- changed defs a seed reaches: 0 of 3; from PATH: 0

### U2. verify_downloads: what a replaced PDF does to the paper's other records

- closes: F4 and F5 of INT-j12-8 closed; the row closed only with U7
- fix file `engine/acquisition/verify_downloads.py` `verify_downloads`: ENGINE; not reached
- fix file `tests/test_verify_downloads.py`: TEST; 42 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a paper with an older parsed asset row and a new file: the older row keeps its path and hash; and a paper at HUMAN_CONFIRMED whose file changed is no longer at it
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` verify_downloads:279 `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",`
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` verify_downloads:265 `SET download_status = 'success',`
  lines of `engine/acquisition/verify_downloads.py` that name ollama: 0
  where the test's files are: `tests/test_verify_downloads.py`:40 `db = ReviewDatabase(review_name, data_root=tmp_path)`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, only-if-D4-adds-a-column
- waits on D3 D4; after U1: it settles the path these statements write
- changed defs a seed reaches: 0 of 1; from PATH: 0

### U3. the two queue workbooks: a returned row is compared with the paper its key names

- closes: R03, R05, W06, W07, W08 of INT-i12-77
- fix file `engine/adjudication/screening_adjudicator.py` `_import_abstract_xlsx`: ENGINE; not reached
- fix file `engine/adjudication/screening_adjudicator.py` `_apply_abstract_decisions`: ENGINE; not reached
- fix file `engine/adjudication/screening_adjudicator.py` `_write_xlsx`: ENGINE; not reached
- fix file `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_xlsx`: ENGINE; not reached
- fix file `tests/test_adjudication.py`: TEST; 39 ids collected at 12av's close
- fix file `tests/test_ft_adjudication_import.py`: TEST; 26 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a workbook whose row holds paper 1's title and paper 2's id (or DOI): the file is refused and nothing is written
  HEAD line it fails on: `engine/adjudication/screening_adjudicator.py` _apply_abstract_decisions:713 `if paper_row and paper_row["status"] == "ABSTRACT_SCREEN_FLAGGED":`
  HEAD line it fails on: `engine/adjudication/ft_screening_adjudicator.py` _import_ft_xlsx:696 `if not _is_paper_id(paper_id):`
  lines of `engine/adjudication/screening_adjudicator.py` that name ollama: 0
  lines of `engine/adjudication/ft_screening_adjudicator.py` that name ollama: 0
  where the test's files are: `tests/test_adjudication.py`:43 `db = ReviewDatabase("test_review", data_root=tmp_path)`
  where the test's files are: `tests/test_ft_adjudication_import.py`:50 `d = ReviewDatabase("adj_import", data_root=tmp_path)`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D5 D6; after -
- changed defs a seed reaches: 0 of 4; from PATH: 0

### U4. the abstract and full-text pages: the decisions file carries what the importer compares

- closes: R02, R04, W01, W02 of INT-i12-77
- fix file `engine/adjudication/abstract_adjudication_html.py` `generate_abstract_adjudication_html`: ENGINE; not reached
- fix file `engine/adjudication/ft_adjudication_html.py` `generate_ft_adjudication_html`: ENGINE; not reached
- fix file `engine/adjudication/screening_adjudicator.py` `_import_abstract_json`: ENGINE; not reached
- fix file `engine/adjudication/ft_screening_adjudicator.py` `_import_ft_json`: ENGINE; not reached
- fix file `tests/test_adjudication.py`: TEST; 39 ids collected at 12av's close
- fix file `tests/test_ft_adjudication_import.py`: TEST; 26 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a decisions file whose title or review is not this database's: refused, nothing written; the page's script text names the fields. The script itself cannot be run here, so its output is NO-TEST-SEEN
  HEAD line it fails on: `engine/adjudication/screening_adjudicator.py` _import_abstract_json:602 `if not paper_id:`
  HEAD line it fails on: `engine/adjudication/ft_screening_adjudicator.py` _import_ft_json:444 `if not _is_paper_id(paper_id):`
  lines of `engine/adjudication/abstract_adjudication_html.py` that name ollama: 0
  lines of `engine/adjudication/ft_adjudication_html.py` that name ollama: 0
  lines of `engine/adjudication/screening_adjudicator.py` that name ollama: 0
  lines of `engine/adjudication/ft_screening_adjudicator.py` that name ollama: 0
  where the test's files are: `tests/test_adjudication.py`:43 `db = ReviewDatabase("test_review", data_root=tmp_path)`
  where the test's files are: `tests/test_ft_adjudication_import.py`:50 `d = ReviewDatabase("adj_import", data_root=tmp_path)`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D5 D6 D7; after U3: it settles the comparison both use
- changed defs a seed reaches: 0 of 4; from PATH: 0

### U5. the PDF quality and acquisition pages: the same for the dispositions file

- closes: R06, W03 of INT-i12-77; touches INT-g6-2
- fix file `engine/acquisition/pdf_quality_html.py` `<module>`: ENGINE; not reached
- fix file `engine/acquisition/pdf_quality_html.py` `generate_acquisition_html`: ENGINE; not reached
- fix file `engine/acquisition/pdf_quality_html.py` `generate_quality_html`: ENGINE; not reached
- fix file `engine/acquisition/pdf_quality_import.py` `validate_disposition_json`: ENGINE; not reached
- fix file `engine/acquisition/pdf_quality_import.py` `import_dispositions`: ENGINE; not reached
- fix file `tests/test_pdf_quality_import.py`: TEST; 25 ids collected at 12av's close
- fix file `tests/test_pdf_quality_html.py`: TEST; a new file
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a dispositions file whose review is another's, or whose title is not the paper's: refused, nothing written
  HEAD line it fails on: `engine/acquisition/pdf_quality_import.py` validate_disposition_json:113 `row = conn.execute("SELECT id FROM papers WHERE id = ?", (pid,)).fetchone()`
  lines of `engine/acquisition/pdf_quality_html.py` that name ollama: 0
  lines of `engine/acquisition/pdf_quality_import.py` that name ollama: 0
  where the test's files are: `tests/test_pdf_quality_import.py`:36 `db = ReviewDatabase("test_import", data_root=tmp_path)`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D5 D6 D7; after U3: the comparison; U4: the file's form
- changed defs a seed reaches: 0 of 5; from PATH: 0

### U6. the human extraction workbook: the row's title is compared with the paper its EE-NNN names

- closes: R01, R09 of INT-i12-77
- fix file `analysis/paper1/human_import.py` `parse_workbook`: ANALYSIS; not reached
- fix file `analysis/paper1/human_import.py` `validate_workbook`: ANALYSIS; not reached
- fix file `tests/test_human_import.py`: TEST; 33 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a workbook row with paper 1's title and paper 2's key: validate_workbook returns an error
  HEAD line it fails on: `analysis/paper1/human_import.py` validate_workbook:188 `if db_paper_ids is not None and row["paper_id"] not in db_paper_ids:`
  lines of `analysis/paper1/human_import.py` that name ollama: 0
  where the test's files are: `tests/test_human_import.py`:48 `db_path = tmp_path / "test.db"`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D5 D6 D8; after U3: the comparison; B18 and B19 change the same file
- changed defs a seed reaches: 0 of 2; from PATH: 0

### U7. a PDF is compared with the paper its name points at

- closes: F3 of INT-j12-8; R07, R08, R11, R13 of INT-i12-77
- fix file `engine/acquisition/verify_downloads.py` `_match_file_to_paper`: ENGINE; not reached
- fix file `engine/acquisition/verify_downloads.py` `verify_downloads`: ENGINE; not reached
- fix file `engine/acquisition/download.py` `download_papers`: ENGINE; not reached
- fix file `engine/parsers/pdf_parser.py` `parse_all_pdfs`: ENGINE; not reached
- fix file `tests/test_verify_downloads.py`: TEST; 42 ids collected at 12av's close
- fix file `tests/test_pdf_parser.py`: TEST; 21 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a PDF whose first page carries paper 1's title, saved under paper 2's name: not registered to paper 2 without a word
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` _match_file_to_paper:107 `return pid, "bare_integer"`
  HEAD line it fails on: `engine/acquisition/verify_downloads.py` _match_file_to_paper:115 `return ee_index[ee_id], "ee_prefixed"`
  lines of `engine/acquisition/verify_downloads.py` that name ollama: 0
  lines of `engine/acquisition/download.py` that name ollama: 0
  lines of `engine/parsers/pdf_parser.py` that name ollama: 2
  where the test's files are: `tests/test_verify_downloads.py`:40 `db = ReviewDatabase(review_name, data_root=tmp_path)`
  where the test's files are: `tests/test_pdf_parser.py`:55 `path = tmp_path / "digital.pdf"`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, only-if-D9-uses-one, no
- waits on D1 D6 D9; after U1: the name and its match rule
- changed defs a seed reaches: 0 of 4; from PATH: 0

### U8. the concordance page: its decisions file, the same

- closes: R10, W19 of INT-i12-77
- fix file `analysis/paper1/adjudication.py` `generate_adjudication_html`: ANALYSIS; not reached
- fix file `analysis/paper1/adjudication.py` `import_adjudication_decisions`: ANALYSIS; not reached
- fix file `tests/test_adjudication_pairs.py`: TEST; 28 ids collected at 12av's close
- fix file `docs/inventory/entry_points.json`: OTHER; regenerated, it holds the changed files' line numbers
- fix file `docs/inventory/entry_points.md`: DOCUMENT; regenerated, it holds the changed files' line numbers
- test: FAILS-FIRST: a decisions file naming a paper the database does not hold, or another title: refused, nothing written
  HEAD line it fails on: `analysis/paper1/adjudication.py` import_adjudication_decisions:542 `str(entry["paper_id"]),`
  lines of `analysis/paper1/adjudication.py` that name ollama: 0
  where the test's files are: `tests/test_adjudication_pairs.py`:34 `db_path = tmp_path / "review.db"`
- opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no
- waits on D5 D6 D7 D11; after U4: the file's form
- changed defs a seed reaches: 0 of 2; from PATH: 0

## (5) What a unit's gate will stand on

- Pin tuples (`12l_U04/pin_tuples.py`, both arguments): byte-equal to `12av_close/pin_tuples_close.json`, by `cmp`.
- The five engine paths: paths under engine, tests, scripts, analysis, review_specs that differ from e5433d2 at HEAD: 0.
- Ids in `12av_close/collected_ids_12av_close.txt`, by test fix file:

- `tests/test_adjudication.py`: TEST; 39 ids collected at 12av's close
- `tests/test_adjudication_pairs.py`: TEST; 28 ids collected at 12av's close
- `tests/test_ft_adjudication_import.py`: TEST; 26 ids collected at 12av's close
- `tests/test_human_import.py`: TEST; 33 ids collected at 12av's close
- `tests/test_pdf_parser.py`: TEST; 21 ids collected at 12av's close
- `tests/test_pdf_quality_html.py`: TEST; a new file
- `tests/test_pdf_quality_import.py`: TEST; 25 ids collected at 12av's close
- `tests/test_verify_downloads.py`: TEST; 42 ids collected at 12av's close

- A changed def patched by name in `tests/`:

- `analysis.paper1.adjudication.generate_adjudication_html`: none
- `analysis.paper1.adjudication.import_adjudication_decisions`: none
- `analysis.paper1.human_import.parse_workbook`: none
- `analysis.paper1.human_import.validate_workbook`: none
- `engine.acquisition.download.download_papers`: none
- `engine.acquisition.pdf_quality_html.generate_acquisition_html`: none
- `engine.acquisition.pdf_quality_html.generate_quality_html`: none
- `engine.acquisition.pdf_quality_import.import_dispositions`: none
- `engine.acquisition.pdf_quality_import.validate_disposition_json`: none
- `engine.acquisition.verify_downloads._match_file_to_paper`: none
- `engine.acquisition.verify_downloads.canonical_filename`: none
- `engine.acquisition.verify_downloads.verify_downloads`: none
- `engine.adjudication.abstract_adjudication_html.generate_abstract_adjudication_html`: none
- `engine.adjudication.ft_adjudication_html.generate_ft_adjudication_html`: none
- `engine.adjudication.ft_screening_adjudicator._import_ft_json`: none
- `engine.adjudication.ft_screening_adjudicator._import_ft_xlsx`: none
- `engine.adjudication.screening_adjudicator._apply_abstract_decisions`: none
- `engine.adjudication.screening_adjudicator._import_abstract_json`: none
- `engine.adjudication.screening_adjudicator._import_abstract_xlsx`: none
- `engine.adjudication.screening_adjudicator._write_xlsx`: none
- `engine.parsers.pdf_parser.parse_all_pdfs`: `tests/test_parse_spec_threading.py`:82 `with patch.object(rp, "parse_all_pdfs",`
hits 1

In the one hit `rp` is `scripts.run_pipeline`, which imports the def by name; it breaks only if U7 renames the def or drops an argument.

- The reach table made at HEAD against the table of record:

lines of HEAD's table not in the table of record 200, of the record not in HEAD's 207
defs in both whose verdict changed 0; of defs this read names: none
defs this read names that the record does not hold: none

## (6) Lanes and unit keys

From `12ap_RELANE/lanes_12ap_relane.tsv`, the first line its columns:

```
id | class | package | state | read | targets_first | targets_second | lane | slow_because | wording_on_path | lane_first_alone | lane_second_alone | slow_only_by_L6 | lane_12ap_trace | slow_because_12ap_trace | sort_lane_narrow | sort_lane_wide | estimate_lane | estimate_because | unit_key | noticed
INT-i12-77: INT-i12-77 | 1 | P5 | OPEN | both | analysis/paper1/human_import.py::store_human_extractions BEHAVIOUR [not REACHED]; engine/adjudication/screening_adjudicator.py::_import_abstract_json BEHAVIOUR [not REACHED]; engine/adjudication/screening_adjudicator.py::_import_abstract_xlsx BEHAVIOUR [not REACHED]; engine/adjudication/ft_screening_adjudicator.py::_import_ft_json BEHAVIOUR [not REACHED]; engine/adjudication/ft_screening_adjudicator.py::_import_ft_xlsx BEHAVIOUR [not REACHED]; engine/acquisition/pdf_quality_import.py::import_dispositions BEHAVIOUR [not REACHED] | analysis/paper1/human_import.py::validate_workbook BEHAVIOUR [not REACHED]; engine/adjudication/screening_adjudicator.py::_apply_abstract_decisions BEHAVIOUR [not REACHED]; engine/adjudication/ft_screening_adjudicator.py::_apply_ft_decisions BEHAVIOUR [not REACHED]; engine/acquisition/pdf_quality_import.py::import_dispositions BEHAVIOUR [not REACHED] | FAST | - | - | FAST | FAST | no | SLOW | L3 | FAST | FAST | FAST | - | importers-paper-key-cross-check | -
  other rows of the unit key importers-paper-key-cross-check: none
INT-j12-7: INT-j12-7 | 1 | P4 | OPEN | both | engine/acquisition/verify_downloads.py::canonical_filename BEHAVIOUR [not REACHED]; engine/acquisition/verify_downloads.py::verify_downloads BEHAVIOUR [not REACHED] | engine/acquisition/verify_downloads.py::canonical_filename BEHAVIOUR [not REACHED]; engine/acquisition/verify_downloads.py::verify_downloads BEHAVIOUR [not REACHED] | FAST | - | - | FAST | FAST | no | SLOW | L3 | FAST | FAST | FAST | - | verify-downloads-canonical-name | -
  other rows of the unit key verify-downloads-canonical-name: none
INT-j12-8: INT-j12-8 | 1 | P4 | OPEN | both | engine/acquisition/verify_downloads.py::verify_downloads BEHAVIOUR [not REACHED]; engine/acquisition/verify_downloads.py::_match_file_to_paper BEHAVIOUR [not REACHED] | engine/acquisition/verify_downloads.py::verify_downloads BEHAVIOUR [not REACHED]; engine/acquisition/verify_downloads.py::_match_file_to_paper BEHAVIOUR [not REACHED] | FAST | - | - | FAST | FAST | no | SLOW | L3 | FAST | FAST | FAST | - | verify-downloads-recorded-file | -
  other rows of the unit key verify-downloads-recorded-file: none
```

What has moved them since: R906(b), of 2026-12-23, moves INT-j12-7 and INT-j12-8 to the slow lane (FL1), to be worked with INT-i12-77; the lane list is not edited, and each row's note of that date says so. No ruling or note moves INT-i12-77: its own note of 2026-12-23 says only that the two are worked with it. FL9 reads "When a unit has rows in both lanes, the whole unit goes slow." Whether that or R906(b) puts INT-i12-77 in the slow lane is not ruled, and this read does not decide it.

## (7) Method

A path is one place that reads a paper key from a file a person made, changed or can return, or that came from outside the engine, or that writes a key into something made for people to read or fill. A PDF's name counts where a paper is found from it. One path is one line that reads or writes the key; the line where the key meets a paper is quoted with it. The same key written by one program into several files (`.csv`, `.xlsx`, `.html`) is one path, and so are the judge's seven report writers (W26). A file the engine wrote and only a program reads back is not a path (N2, N5).

The start list came first. Then `keyread_12aw.py` searched every `.py` and `.sh` file under `engine/`, `scripts/` and `analysis/` at HEAD. Each hit is classed by its file and def in a table; a hit with no class stops the program. A def on a path takes all of its hits with it, whatever each line does.

# search: 202 .py and .sh files under engine/, scripts/, analysis/ at HEAD
- S1 the EE names: `ee_identifier|EE-|\bee_id\b`: 88 hits
- S2 a file is read: `json\.loads?\(|load_workbook\(|csv\.DictReader\(|csv\.reader\(`: 119 hits
- S3 a PDF or text file name: `\.pdf[\"'}]|\.glob\(|\.stem\b`: 72 hits
- S4 a file is written: `csv\.(Dict)?[Ww]riter\(|\bWorkbook\(|\.save\(|\.write_text\(|json\.dump\(|\bDocument\(|new Blob\(|\.to_csv\(|manifest\.append\(`: 99 hits
- S5 paper_id by name: `[\"']paper_id[\"']|\bpaper_id: `: 388 hits
- S6 a paper made or found by PMID, DOI or title: `insert_paper_at_status\(|WHERE (pmid|doi|title) = |row\.get\(\"doi\"\) or`: 10 hits
all hits 776 in 407 defs: on a path 326; no path: N1 holds or reads no paper key: a setting, a model's reply, a count, a stored value 37; N2 a file the engine wrote, read back by a program; no person's entry in it 54; N3 a paper id handed between functions or read from the database; no file 119; N4 a comment, a docstring or a column's definition 8; N5 the engine's own working file or summary, not made for a person to work from 193; N6 an applied migration, its text frozen by its receipt 24; N7 a console or log line 15

W27 was found from its reader, R24, and not by a pattern: its columns are the key workbook's, passed as a list. A path that names no key, no file call and no `.pdf` would be missed the same way.

The reach table was made at HEAD by `12ap_RELANE/reach_12ap_relane.py`; its seeds are PATH `scripts/run_pipeline.py`, RESCREEN `engine/agents/ft_screener.py`, MEASURE `engine/analysis/concordance.py`. File kinds are decided from the path by the program.

## (8) Findings, listed and not acted on

1. INT-i12-77's ten targets and its notes name fewer paths than there are: 17 that read and 12 that write were added by the search. R10 is the plainest: it stores a person's decision under any paper number the file gives, without looking whether such a paper exists.
2. The abstract page's importer (R02) records and counts a decision for a paper the database does not hold, and prints "IMPORT SUCCESSFUL". The full-text importer refuses a paper that is not at FT_FLAGGED.
3. The abstract workbook's importer (R03) finds a paper by its DOI when the PMID finds none. `papers.doi` is not UNIQUE, and the first row found is taken. This is a mis-join without a second numbering, which R596(c)'s trigger does not describe.
4. The human workbook's key form refuses every paper with an id of 1000 or more (D8).
5. `scripts/prepare_concordance_pdfs.py` numbers papers by their rank in its own query. 12i found the manifest on disk equal to `ee_identifier` in 95 of 96 rows. Run again on a changed database, it could give the same `EE-` number to another paper.
6. INT-i12-77's text holds on the live database for all 648 papers with an `ee_identifier`.
7. 74 asset rows name a file that is not on disk. Why was not looked into.
8. `verify_hashes` compares a paper's stored hash with the file of whichever asset row comes first (D3).
9. None of the three rows is already met. None is mis-described, but for the lists in 1.
10. Other rows of the plan that a path here belongs to: INT-g6-2 (R06; `import_dispositions` sets PDF_EXCLUDED by direct UPDATE), INT-j12-21 (R19, R20), INT-j12-13, INT-j12-22, INT-j12-23 (R03, R05), INT-j12-14, INT-j12-24, INT-j12-25 (W01, W02), INT-j12-10, INT-j12-26 (R06, W03, W05), INT-j12-37 (R04, R05), INT-j12-34 (W17), INT-i12-36 (W10, W11), INT-i12-76 (R14), INT-ad12-1 (R14 to R18), INT-ad12-2 (W09, W11: the stored PDF paths), B18 and B19 (R01).

## (9) What could not be established

- Whether any file now waiting to be imported holds a mismatched row: no data file was opened.
- What keyed the PI verdicts file (R27): no program of the tree writes it.
- Whether the PDFs in the folder are the papers their names say: no PDF was opened.
- Whether the pages' script behaves as read: it cannot be run here. W01 to W03 and W19 are read from its text.
- Whether each proposed test fails at HEAD as described: no test was written or run. The lines quoted are why it should.
- Whether two papers of the live database share a title: not asked for, and not counted (D5).

## Every hit of the search, by def

```
analysis/eval/adjud01_pairs.py | disagreement_pairs.by_field | N3 | S5:67
analysis/eval/adjud01_pairs.py | disagreement_pairs | PATH W25 | S5:82
analysis/eval/adjud01_pairs.py | compared_counts.by_field | N3 | S5:99
analysis/eval/adjud01_pairs.py | main | PATH R29 W25 | S4:189 S4:190 S4:191 S2:195 S4:196
analysis/eval/analyze_capture01.py | main | N5 | S5:73 S5:80 S5:87 S5:88 S5:95 S2:118 S5:144 S5:146 S2:172 S4:211
analysis/eval/analyze_prime01.py | survey_sources | N5 | S5:82 S5:86
analysis/eval/analyze_prime01.py | main | N5 | S5:191 S5:197 S5:198 S3:207 S5:236 S4:296
analysis/eval/analyze_qualgap01.py | Papers.__getitem__ | N5 | S3:67 S3:68
analysis/eval/analyze_qualgap01.py | cell_spans | N5 | S5:106
analysis/eval/analyze_qualgap01.py | telemetry | N5 | S5:177
analysis/eval/analyze_qualgap01.py | main | N5 | S5:270 S5:289 S5:290 S4:333
analysis/eval/analyze_schema_eval.py | value_agreement | N5 | S5:70 S5:71
analysis/eval/analyze_schema_eval.py | agreement_vs_run6 | N5 | S5:116 S5:120 S5:130
analysis/eval/analyze_schema_eval.py | provenance_measures | N5 | S5:155 S3:157 S3:158
analysis/eval/analyze_schema_eval.py | main | N5 | S4:298
analysis/eval/analyze_schema_eval2.py | provenance | N5 | S5:44 S3:46 S3:47
analysis/eval/analyze_schema_eval2.py | provenance_by_paper | N5 | S5:65 S3:67 S3:68
analysis/eval/analyze_schema_eval2.py | agreement | N5 | S5:102 S5:103
analysis/eval/analyze_schema_eval2.py | vs_run6 | N5 | S5:138
analysis/eval/analyze_schema_eval2.py | restoration | N5 | S5:206 S5:234
analysis/eval/analyze_schema_eval2.py | restoration.anch | N5 | S3:224 S3:225
analysis/eval/analyze_schema_eval2.py | main | N5 | S4:347
analysis/eval/capture01.py | CaptureResult | N5 | S5:62
analysis/eval/capture01.py | read_results | N5 | S2:117
analysis/eval/elicit01/analyze.py | load_rows | N5 | S2:40
analysis/eval/elicit01/analyze.py | main | N5 | S2:63 S2:64 S5:65 S5:94 S5:141 S5:155 S5:171 S5:178 S5:199 S4:305
analysis/eval/elicit01/analyze.py | main.index_for | N5 | S3:72 S3:73
analysis/eval/elicit01/manifest.py | ManifestEntry | N5 | S5:40
analysis/eval/elicit01/manifest.py | newest_parsed | N5 | S3:57
analysis/eval/elicit01/manifest.py | main | N5 | S4:109 S4:111
analysis/eval/elicit01/prompts.py | parse_fields | N5 | S2:141 S2:148
analysis/eval/elicit01/runner.py | Row | N5 | S5:54
analysis/eval/elicit01/runner.py | call | N5 | S5:107
analysis/eval/elicit01/runner.py | main | N5 | S5:167 S2:168
analysis/eval/elicit01/units.py | UnitMap | N5 | S5:50
analysis/eval/elicit01/units.py | UnitMap.to_json | N5 | S5:76
analysis/eval/elicit01/units.py | build_unit_map | N5 | S5:105
analysis/eval/parse01/flag.py | main | N5 | S2:64 S5:91
analysis/eval/parse01/sweep.py | newest_parsed | N5 | S3:42 S3:43
analysis/eval/parse01/sweep.py | measure_paper | N5 | S5:55
analysis/eval/parse01/sweep.py | local_ratio_and_scaffold | N5 | S2:83 S5:92
analysis/eval/parse01/sweep.py | main | N5 | S5:112 S5:116
analysis/eval/prime01.py | DocStats | N5 | S5:86
analysis/eval/prime01.py | DocStats.to_json | N5 | S5:100
analysis/eval/prime01.py | measure | N5 | S5:106
analysis/eval/prime01.py | load_papers | N5 | S3:157 S3:158
analysis/eval/prime01.py | load_qualgap | N5 | S2:165
analysis/eval/prime01.py | load_schema_eval1_draft_lengths | N5 | S2:211 S5:213
analysis/eval/qualgap01.py | read_results | N5 | S3:127 S2:130
analysis/eval/run_capture01.py | main | N5 | S5:195 S3:218 S3:219
analysis/eval/run_local_abc.py | parse_unconstrained | N5 | S2:99
analysis/eval/run_local_abc.py | run_one | N5 | S2:158
analysis/eval/run_local_abc.py | main | N5 | S5:210 S3:227 S3:228
analysis/eval/run_qualgap01.py | probe | N5 | S2:240
analysis/eval/run_qualgap01.py | main | N5 | S4:285 S5:297 S3:315 S3:316
analysis/eval/schema_eval.py | SamplePaper | N5 | S5:105
analysis/eval/schema_eval.py | select_sample | N5 | S3:115 S3:116
analysis/eval/schema_eval.py | CallResult | N5 | S5:147
analysis/eval/schema_eval.py | read_results | N5 | S3:187 S2:190
analysis/eval/schema_eval2.py | Paper | N5 | S5:92
analysis/eval/schema_eval2.py | select_sample | N5 | S3:117 S3:118
analysis/eval/schema_eval2.py | Result | N5 | S5:237
analysis/eval/schema_eval2.py | read_results | N5 | S3:279 S2:282
analysis/eval/score_screen2f.py | load_labels | PATH R25 | S2:50 S5:59 S1:60
analysis/eval/score_screen2f.py | disagreement_rows | PATH W23 | S1:287 S5:287
analysis/eval/score_screen2f.py | write_csv | PATH W23 | S4:304
analysis/eval/score_screen2f.py | per_arm_rows | PATH W23 | S1:327 S5:327
analysis/eval/score_screen2f.py | load_corrections | PATH R26 | S2:389 S5:390
analysis/eval/score_screen2f.py | apply_corrections | PATH R26 | S5:399
analysis/eval/score_screen2f.py | stability | N2 | S2:421 S5:421 S5:429
analysis/eval/score_screen2f.py | rule_section | PATH R27 | S2:443 S5:448 S5:451 S5:453 S5:454 S5:455 S5:459
analysis/eval/score_screen2f.py | timing | N2 | S2:494
analysis/eval/score_screen2f.py | score | PATH W23 | S1:571 S5:571 S4:593
analysis/eval/score_screen2f.py | score.write_lists | PATH W23 | S4:581
analysis/eval/screen2f.py | Checkpoint.load | N5 | S2:430 S5:432 S5:434 S5:435 S5:436
analysis/eval/screen2f.py | Checkpoint.claim | N5 | S5:446 S5:447
analysis/eval/screen2f.py | run_primary | N5 | S5:492
analysis/eval/screen2f.py | run_verifier | N5 | S5:521
analysis/eval/screen2f.py | load_papers | N5 | S2:536
analysis/eval/screen2f_export.py | read_workbook | PATH R28 | S2:58
analysis/eval/screen2f_export.py | main | PATH R28 W24 | S5:92 S5:123 S1:127 S5:127 S2:135 S5:139 S1:142 S5:142 S1:149 S5:149 S4:172
analysis/paper1/adjudication.py | _get_local_snippet | N3 | S5:44
analysis/paper1/adjudication.py | _get_cloud_snippet | N3 | S5:57
analysis/paper1/adjudication.py | _get_snippet | PATH R09 | S5:81 S1:88
analysis/paper1/adjudication.py | export_ambiguous_pairs | PATH W19 | S5:165
analysis/paper1/adjudication.py | generate_adjudication_html | PATH W19 | S5:199 S5:466 S4:475 S4:488
analysis/paper1/adjudication.py | import_adjudication_decisions | PATH R10 | S2:514 S5:533 S5:542
analysis/paper1/consensus.py | derive_consensus | N3 | S5:230
analysis/paper1/consensus.py | store_consensus | N3 | S5:279
analysis/paper1/consensus.py | export_no_consensus_for_adjudication | PATH R09 | S5:334 S2:337
analysis/paper1/consensus.py | main | N7 | S5:461
analysis/paper1/export_disagreement_pairs.py | _load_paper_info | N1 | S2:119
analysis/paper1/export_disagreement_pairs.py | build_disagreement_rows | PATH W18 | S5:223
analysis/paper1/export_disagreement_pairs.py | write_csv | PATH W18 | S5:261 S4:267
analysis/paper1/export_disagreement_pairs.py | write_xlsx | PATH W18 | S4:290 S5:299 S4:390
analysis/paper1/export_disagreement_pairs.py | write_html | PATH W18 | S5:606 S4:676
analysis/paper1/export_disagreement_pairs.py | main | N7 | S5:741
analysis/paper1/human_import.py | <module> | N4 | S1:39
analysis/paper1/human_import.py | _extract_extractor_id | N1 | S3:47
analysis/paper1/human_import.py | parse_workbook | PATH R01 | S2:73 S5:104
analysis/paper1/human_import.py | validate_workbook | PATH R01 | S1:174 S5:181 S5:184 S1:185 S5:185 S5:188 S5:189
analysis/paper1/human_import.py | store_human_extractions | PATH R01 | S5:265
analysis/paper1/judge_codebook_smoke.py | AuditRow | N3 | S5:160
analysis/paper1/judge_codebook_smoke.py | _read_xlsx | PATH R23 | S2:178
analysis/paper1/judge_codebook_smoke.py | load_audit_rows | PATH R23 | S5:206
analysis/paper1/judge_codebook_smoke.py | TripleRun | N3 | S5:460
analysis/paper1/judge_codebook_smoke.py | _paper_text | N2 | S5:471 S3:473
analysis/paper1/judge_codebook_smoke.py | _write_checkpoint | N5 | S4:555
analysis/paper1/judge_codebook_smoke.py | compute_gates | PATH W26 | S5:602 S5:671
analysis/paper1/judge_codebook_smoke.py | build_report | PATH W26 | S5:880 S5:900 S5:956
analysis/paper1/judge_codebook_smoke.py | _discover_audit | N2 | S3:1058 S3:1059
analysis/paper1/judge_codebook_smoke.py | assert_reproduces_v2 | N2 | S2:1117 S5:1124
analysis/paper1/judge_codebook_smoke.py | _run_locked | PATH W26 | S4:1263 S4:1265
analysis/paper1/judge_loader.py | _paper_text | N2 | S5:173 S3:180
analysis/paper1/judge_loader.py | _fetch_spans_for_paper | N3 | S5:189
analysis/paper1/judge_loader.py | load_ai_triples_csv | N2 | S2:341 S5:343 S5:358 S5:363
analysis/paper1/judge_prompts.py | compute_seed | N3 | S5:55
analysis/paper1/judge_prompts.py | compute_seed_pass2 | N3 | S5:243
analysis/paper1/judge_prompts.py | <module> | N3 | S5:492
analysis/paper1/judge_provenance.py | load_verdicts | N5 | S5:91
analysis/paper1/judge_provenance.py | load_spans | N5 | S5:122
analysis/paper1/judge_provenance.py | load_legacy | N5 | S2:131 S5:134
analysis/paper1/judge_provenance.py | join | N5 | S5:151
analysis/paper1/judge_provenance.py | legacy_restatement | N5 | S5:273 S5:275
analysis/paper1/judge_provenance.py | unjoined_summary.spans_for | N5 | S5:315 S5:316
analysis/paper1/judge_provenance.py | unjoined_summary | N5 | S5:322
analysis/paper1/judge_provenance.py | main | N5 | S3:396 S4:409
analysis/paper1/judge_schema.py | JudgeInput | N3 | S5:53
analysis/paper1/judge_schema.py | JudgeResult | N3 | S5:123
analysis/paper1/judge_schema.py | Pass2Output | N3 | S5:209
analysis/paper1/judge_schema.py | Pass2Result | N3 | S5:219
analysis/paper1/pass1_inspection.py | q6_bfilter_simulation | N3 | S5:227 S5:248
analysis/paper1/pass1_inspection.py | q7_field_1_root_cause | N2 | S2:324 S5:347
analysis/paper1/pass1_inspection.py | _render_report | PATH W26 | S5:401
analysis/paper1/pass1_inspection.py | run | PATH W26 | S4:615 S4:616 S4:617 S4:618 S4:619 S4:628
analysis/paper1/pass2_branchB_report.py | _load_csv_values | N2 | S2:87 S5:88
analysis/paper1/pass2_branchB_report.py | _section_4_absence | PATH W26 | S5:253
analysis/paper1/pass2_branchB_report.py | _section_7_windowed | PATH W26 | S5:363 S5:364 S5:365 S5:366
analysis/paper1/pass2_branchB_report.py | _section_8_hypotheses | PATH W26 | S5:423 S5:428
analysis/paper1/pass2_branchB_report.py | main | PATH W26 | S2:546 S4:580
analysis/paper1/pass2_full.py | Candidate | N3 | S5:76
analysis/paper1/pass2_full.py | fetch_triples | N3 | S5:99
analysis/paper1/pass2_full.py | _paper_text | N2 | S5:121 S3:123
analysis/paper1/pass2_full.py | _done_triples | N3 | S5:405
analysis/paper1/pass2_full.py | build_preliminary_report | PATH W26 | S5:608
analysis/paper1/pass2_full.py | _run_locked | PATH W26 | S4:794
analysis/paper1/pass2_retry_single.py | _load_judge_input | N3 | S5:66
analysis/paper1/pass2_retry_single.py | _paper_text | N2 | S5:79 S3:81
analysis/paper1/pass2_retry_single.py | _confirm_risk | N3 | S5:89
analysis/paper1/pass2_retry_single.py | _already_present | N3 | S5:109
analysis/paper1/pass2_retry_single.py | _main_locked | N5 | S2:162 S4:225 S4:247
analysis/paper1/pass2_smoke.py | Candidate | N3 | S5:81
analysis/paper1/pass2_smoke.py | _fetch_candidates | N3 | S5:110
analysis/paper1/pass2_smoke.py | _paper_text | N2 | S5:254 S3:256
analysis/paper1/pass2_smoke.py | _run_locked | PATH W26 | S4:910
analysis/paper1/pi_audit_sampler.py | EnrichedRow | PATH W21 | S5:188 S1:189
analysis/paper1/pi_audit_sampler.py | _fetch_ee_identifier | PATH W21 | S1:231 S5:231 S1:237 S1:239
analysis/paper1/pi_audit_sampler.py | _fetch_arm_value_and_snippet | N3 | S5:243
analysis/paper1/pi_audit_sampler.py | _fetch_all_arm_snippets_for_field | N3 | S5:287
analysis/paper1/pi_audit_sampler.py | _read_paper_text | N2 | S5:301 S3:303
analysis/paper1/pi_audit_sampler.py | enrich_rows | PATH W21 | S5:555 S1:601
analysis/paper1/pi_audit_sampler.py | _write_key_sheet | PATH W21 | S1:938 S5:938 S1:959
analysis/paper1/pi_audit_sampler.py | validate_pre_write | N3 | S5:1068
analysis/paper1/pi_audit_sampler.py | _forbidden_strings_in_adjudication | N2 | S2:1141
analysis/paper1/pi_audit_sampler.py | validate_post_write | N2 | S2:1171 S2:1191 S2:1207 S2:1208
analysis/paper1/pi_audit_sampler.py | generate | PATH W21 | S4:1282 S4:1288 S4:1291 S4:1296
analysis/paper1/pi_audit_sampler_v2.py | <module> | PATH W22 | S1:80 S1:859 S5:859
analysis/paper1/pi_audit_sampler_v2.py | build_transitions | N3 | S5:293
analysis/paper1/pi_audit_sampler_v2.py | load_original_audit_joined | PATH R24 | S2:309 S5:321 S5:329
analysis/paper1/pi_audit_sampler_v2.py | select_records | PATH R24 | S5:398 S5:402 S5:416 S5:435 S5:439
analysis/paper1/pi_audit_sampler_v2.py | EnrichedRowV2 | PATH W22 | S5:602 S1:603
analysis/paper1/pi_audit_sampler_v2.py | load_pairs_values | N2 | S2:643 S5:644
analysis/paper1/pi_audit_sampler_v2.py | enrich_rows | PATH W22 | S5:663 S1:694
analysis/paper1/pi_audit_sampler_v2.py | _write_key_sheet | PATH W22 | S1:877
analysis/paper1/pi_audit_sampler_v2.py | validate_pre_write | N3 | S5:960
analysis/paper1/pi_audit_sampler_v2.py | _forbidden_hits | N2 | S2:1002
analysis/paper1/pi_audit_sampler_v2.py | validate_post_write | N2 | S2:1025 S5:1036 S2:1042 S2:1052 S2:1053
analysis/paper1/pi_audit_sampler_v2.py | generate | PATH W22 | S4:1123 S4:1127 S4:1129 S4:1132
analysis/paper1/pi_audit_unblind.py | _read_sheet | PATH R22 | S2:160
analysis/paper1/pi_audit_unblind.py | write_results_workbook | PATH W27 | S4:901 S4:909
analysis/paper1/pi_audit_unblind.py | _parse_timestamp_token | N1 | S3:985
analysis/paper1/pi_audit_unblind.py | _discover | N1 | S3:989 S3:990
analysis/paper1/pi_audit_unblind.py | run | PATH W27 | S4:1070
analysis/paper1/spanloss_autopsy.py | <module> | N5 | S2:10
analysis/paper1/spanloss_autopsy.py | response_shape | N5 | S2:63
analysis/paper1/spanloss_autopsy.py | load_extractions | N5 | S5:111 S5:128
analysis/paper1/spanloss_autopsy.py | affected | N5 | S5:159
analysis/paper1/spanloss_autopsy.py | surviving_fields | N5 | S5:174 S5:178
analysis/paper1/spanloss_autopsy.py | clustering | N5 | S5:189 S5:190 S5:197 S5:202 S5:203
analysis/paper1/spanloss_autopsy.py | pairs_csv_exposure | N5 | S2:223 S5:224
analysis/paper1/spanloss_autopsy.py | build_report.chars | N5 | S3:250
analysis/paper1/spanloss_autopsy.py | build_report | N5 | S5:253 S5:254 S5:261 S5:280
analysis/paper1/spanloss_autopsy.py | main | N5 | S4:306
analysis/provenance/census.py | load_spans | N5 | S5:71 S5:80
analysis/provenance/census.py | load_parser_tiers | N5 | S5:101
analysis/provenance/census.py | parsed_text_path | N5 | S5:104 S3:106 S3:107
analysis/provenance/census.py | _classify_paper | N5 | S5:148
analysis/provenance/census.py | persist | N5 | S5:200
analysis/provenance/census.py | _reclassify | N5 | S2:314
analysis/provenance/census.py | main | N5 | S5:369 S4:406 S5:409 S4:414
analysis/provenance/classifier.py | PaperIndex | N5 | S5:70
analysis/provenance/classifier.py | PaperIndex.build | N5 | S5:76
analysis/provenance/recount.py | main | N5 | S4:231
engine/acquisition/download.py | _download_via_pmc | N1 | S3:197
engine/acquisition/download.py | download_papers | PATH R11 W11 | S3:373 S3:406
engine/acquisition/manual_list.py | <module> | N4 | S1:14
engine/acquisition/manual_list.py | _first_author_last_name | N1 | S2:108
engine/acquisition/manual_list.py | generate_manual_list | PATH R12 W10 | S1:138 S1:143 S3:163 S1:188 S1:192 S1:198 S5:198 S4:210 S1:217 S5:218 S1:261 S1:372 S4:407
engine/acquisition/pdf_quality_check.py | _classify_page | N1 | S2:122
engine/acquisition/pdf_quality_check.py | _get_papers_to_check | N3 | S1:160
engine/acquisition/pdf_quality_check.py | run_quality_check | N7 | S1:217 S5:244 S1:245
engine/acquisition/pdf_quality_check.py | main | N7 | S1:333 S1:337
engine/acquisition/pdf_quality_html.py | _query_section1 | PATH W05 | S1:41 S1:49
engine/acquisition/pdf_quality_html.py | _query_section2 | PATH W05 | S1:60 S1:66
engine/acquisition/pdf_quality_html.py | _query_section3 | PATH W05 | S1:74 S1:80
engine/acquisition/pdf_quality_html.py | _query_acquisition_papers | PATH W05 | S1:152 S1:161
engine/acquisition/pdf_quality_html.py | _save_as_name | PATH W04 | S3:168
engine/acquisition/pdf_quality_html.py | <module> | PATH W03 | S5:293 S5:296 S5:298 S4:319
engine/acquisition/pdf_quality_html.py | generate_acquisition_html | PATH W05 | S1:355 S1:410 S4:464
engine/acquisition/pdf_quality_html.py | generate_quality_html | PATH W05 | S1:502 S1:529 S1:555 S1:603 S1:619 S1:634 S4:698
engine/acquisition/pdf_quality_import.py | validate_disposition_json | PATH R06 | S5:99
engine/acquisition/pdf_quality_import.py | import_dispositions | PATH R06 | S2:164 S5:208
engine/acquisition/verify_downloads.py | <module> | N4 | S1:4
engine/acquisition/verify_downloads.py | _first_author_last_name | N1 | S2:70
engine/acquisition/verify_downloads.py | canonical_filename | PATH W09 | S1:78 S1:80 S3:80 S1:81 S3:84
engine/acquisition/verify_downloads.py | _match_file_to_paper | PATH R07 R08 | S1:98 S1:99 S1:101 S3:101 S1:110 S1:111 S1:113 S1:114 S1:115
engine/acquisition/verify_downloads.py | verify_downloads | PATH R07 R08 | S1:186 S1:193 S1:196 S1:197 S3:204 S1:233
engine/adjudication/abstract_adjudication_html.py | _query_abstract_flagged | PATH W01 | S5:120
engine/adjudication/abstract_adjudication_html.py | generate_abstract_adjudication_html | PATH W01 | S5:163 S5:207 S5:625 S4:632 S4:680
engine/adjudication/ft_adjudication_html.py | _query_ft_flagged | PATH W02 | S5:96
engine/adjudication/ft_adjudication_html.py | generate_ft_adjudication_html | PATH W02 | S5:143 S5:475 S4:482 S4:507
engine/adjudication/ft_screening_adjudicator.py | _collect_ft_flagged | PATH W07 | S5:76 S1:77
engine/adjudication/ft_screening_adjudicator.py | _write_ft_xlsx | PATH W07 | S5:228 S1:229 S5:246 S1:247 S1:306
engine/adjudication/ft_screening_adjudicator.py | import_ft_adjudication_decisions | N4 | S5:345
engine/adjudication/ft_screening_adjudicator.py | _import_ft_json | PATH R04 | S5:412 S2:416 S5:440 S5:470
engine/adjudication/ft_screening_adjudicator.py | _apply_ft_decisions | PATH R04 R05 | S5:543
engine/adjudication/ft_screening_adjudicator.py | _import_ft_xlsx | PATH R05 | S2:612 S5:704
engine/adjudication/import_extraction_entry.py | _load_document | PATH R19 | S2:108
engine/adjudication/import_extraction_entry.py | import_extraction_entry | PATH R19 | S6:295
engine/adjudication/import_screening_entry.py | import_screening_entry | PATH R20 | S6:168
engine/adjudication/screening_adjudicator.py | _collect_db_flagged | PATH W06 | S5:69
engine/adjudication/screening_adjudicator.py | _collect_expanded_flagged | PATH W06 | S2:107 S2:131 S6:136 S5:145 S2:165 S6:170 S5:179
engine/adjudication/screening_adjudicator.py | _write_xlsx | PATH W06 | S4:502
engine/adjudication/screening_adjudicator.py | import_adjudication_decisions | N4 | S5:521
engine/adjudication/screening_adjudicator.py | _import_abstract_json | PATH R02 | S5:562 S2:566 S5:598 S5:623
engine/adjudication/screening_adjudicator.py | _apply_abstract_decisions | PATH R02 R03 | S5:675 S6:706 S6:710
engine/adjudication/screening_adjudicator.py | _import_abstract_xlsx | PATH R03 | S2:776
engine/agents/audit_events.py | low_yield | N3 | S5:110
engine/agents/auditor.py | semantic_verify | N3 | S5:54
engine/agents/extractor.py | extract_pass1_reasoning | N3 | S5:220
engine/agents/extractor.py | extract_pass2_structured | N3 | S5:319
engine/agents/extractor.py | _retry_snippet | N1 | S5:412 S2:444
engine/agents/extractor.py | _validate_and_retry_snippets | N3 | S5:458
engine/agents/extractor.py | extract_paper | N3 | S5:567
engine/agents/extractor.py | extract_paper_with_completeness | N3 | S5:816
engine/agents/ft_screener.py | _write_eligibility_event | N3 | S5:249
engine/agents/ft_screener.py | _load_checkpoint | N5 | S2:280
engine/agents/ft_screener.py | _save_checkpoint | N5 | S4:287
engine/agents/ft_screener.py | _load_parsed_text | N3 | S5:293
engine/agents/models.py | ExtractionResult | N3 | S5:32
engine/agents/screener.py | _load_checkpoint | N5 | S2:145
engine/agents/screener.py | _save_checkpoint | N5 | S4:153
engine/analysis/concordance.py | Disagreement | N3 | S5:31
engine/analysis/concordance.py | load_arm | N3 | S5:76
engine/analysis/concordance.py | _save_report | N5 | S4:351
engine/analysis/report.py | _write_summary_csv | N1 | S4:183
engine/analysis/report.py | _write_disagreements_csv | PATH W20 | S4:204 S5:206
engine/analysis/report.py | _write_html | PATH W20 | S4:353
engine/cloud/anthropic_extractor.py | AnthropicExtractor.extract_paper | N3 | S5:79 S2:107 S5:136
engine/cloud/anthropic_extractor.py | AnthropicExtractor.run | N3 | S5:176
engine/cloud/base.py | CostCeilingReached.__init__ | N3 | S5:123
engine/cloud/base.py | CloudExtractorBase.send | N3 | S5:325
engine/cloud/base.py | CloudExtractorBase.load_parsed_text | N3 | S5:402
engine/cloud/base.py | CloudExtractorBase.parse_response_to_spans | N1 | S2:456 S2:476
engine/cloud/base.py | CloudExtractorBase.store_result | N3 | S5:609
engine/cloud/base.py | CloudExtractorBase.extract_with_completeness | N3 | S5:733
engine/cloud/openai_extractor.py | OpenAIExtractor.extract_paper | N3 | S5:81 S2:108 S5:131
engine/cloud/openai_extractor.py | OpenAIExtractor.run | N3 | S5:171
engine/core/audit_telemetry.py | <module> | N3 | S5:20
engine/core/audit_telemetry.py | record_verdict | N3 | S5:29
engine/core/citation_guard.py | UncitedValueError.__init__ | N3 | S5:103
engine/core/citation_guard.py | enforce_citations | N3 | S5:226
engine/core/completeness.py | IncompleteExtractionError.__init__ | N3 | S5:55
engine/core/completeness.py | enforce_completeness | N3 | S5:185
engine/core/completeness.py | DuplicateFieldError.__init__ | N3 | S5:239
engine/core/completeness.py | enforce_terminal_states | N3 | S5:273
engine/core/database.py | insert_paper_at_status | N3 | S6:92
engine/core/database.py | <module> | N4 | S1:307
engine/core/database.py | ReviewDatabase.add_papers | N3 | S6:465
engine/core/database.py | ReviewDatabase.update_status | N3 | S5:498
engine/core/database.py | ReviewDatabase.add_screening_decision | N3 | S5:572
engine/core/database.py | ReviewDatabase.add_verification_decision | N3 | S5:590
engine/core/database.py | ReviewDatabase.add_ft_screening_decision | N3 | S5:607
engine/core/database.py | ReviewDatabase.add_ft_verification_decision | N3 | S5:647
engine/core/effective.py | is_assigned | N3 | S5:162
engine/core/effective.py | _Ev.__init__ | N1 | S2:196
engine/core/effective.py | effective_state | N1 | S2:475
engine/core/effective.py | corpus_id_sql | N3 | S5:545
engine/core/effective_config.py | EffectiveConfig.with_options | N1 | S2:173
engine/core/events.py | write_field_event | N3 | S5:455
engine/core/extraction_events.py | ExtractionRecord | N3 | S5:197
engine/core/extraction_events.py | PaperFailure | N3 | S5:232
engine/core/extraction_events.py | legacy_record | N3 | S5:289
engine/core/extraction_events.py | elicited_record | N3 | S5:324
engine/core/extraction_events.py | outcome_for_exception | N3 | S5:487
engine/core/extraction_events.py | _identity | N3 | S5:544
engine/core/extraction_events.py | claimed_text_unreadable_entries | N3 | S5:756
engine/core/extraction_events.py | run_extraction_summary | N1 | S2:787
engine/core/extraction_events.py | _latest_extracted | N3 | S2:808
engine/core/extraction_telemetry.py | record_call | N3 | S5:48 S5:94
engine/core/extraction_telemetry.py | read_calls | N5 | S2:157
engine/core/parsed_text.py | NoParsedText.__init__ | N3 | S5:68
engine/core/parsed_text.py | ParsedTextRef | N3 | S5:106
engine/core/parsed_text.py | resolve_parsed_text | N3 | S5:132
engine/core/parsed_text.py | load_parsed_text | N3 | S5:181
engine/core/parsed_text.py | next_version | N3 | S5:185
engine/core/parsed_text.py | record_parsed_text | N3 | S5:193
engine/core/reuse_key.py | <module> | N3 | S5:20
engine/core/reuse_key.py | reuse_key | N3 | S5:43 S5:54
engine/core/run_manifest.py | _lineage_check | N1 | S2:419
engine/core/run_manifest.py | open_run | N1 | S2:661
engine/core/run_manifest.py | bind_extraction_arm | N1 | S2:813
engine/core/run_manifest.py | extraction_digest | N1 | S2:899
engine/core/run_manifest.py | check_cloud_send | N1 | S2:997
engine/core/run_manifest.py | record_call | N3 | S5:1110
engine/core/run_manifest.py | restart_on_read_timeout_enabled | N1 | S2:1188
engine/core/run_manifest.py | record_active_ollama_call | N3 | S5:1264
engine/core/run_telemetry.py | read_run_events | N5 | S2:66
engine/core/selection.py | _live_reuse_keys | N3 | S5:70
engine/elicitation/contracts.py | parse_container | N1 | S2:243 S2:251 S2:258
engine/elicitation/pipeline.py | persist_unit_map | N5 | S4:116
engine/elicitation/pipeline.py | run_pass1 | N3 | S5:280
engine/elicitation/pipeline.py | elicit | N3 | S5:334
engine/elicitation/pipeline.py | extract_paper_elicited | N3 | S5:406
engine/elicitation/units.py | UnitMap | N3 | S5:89
engine/elicitation/units.py | UnitMap.to_json | N3 | S5:131
engine/elicitation/units.py | build_unit_map | N3 | S5:175
engine/exporters/docx_export.py | export_evidence_docx | PATH W17 | S4:79 S2:152 S4:186
engine/exporters/evidence_table.py | _build_evidence_rows | PATH W16 | S5:69
engine/exporters/evidence_table.py | export_evidence_csv | PATH W16 | S4:158
engine/exporters/evidence_table.py | export_evidence_excel | PATH W16 | S4:184 S5:198 S5:223 S4:239
engine/exporters/prisma.py | export_prisma_csv | N1 | S4:423
engine/exporters/review_workbook.py | <module> | N4 | S5:21 S5:23
engine/exporters/review_workbook.py | create_review_workbook | PATH W08 | S4:121 S4:142
engine/migrations/002_screening_rename.py | run_migration | N6 | S5:113 S5:115 S5:117
engine/migrations/003_backfill_expanded_screening.py | _load_abstracts_by_key | N6 | S2:38
engine/migrations/003_backfill_expanded_screening.py | _load_screening_rows | N6 | S2:52
engine/migrations/003_backfill_expanded_screening.py | _load_verification_by_key | N6 | S2:61
engine/migrations/003_backfill_expanded_screening.py | _load_rescreen | N6 | S2:75
engine/migrations/003_backfill_expanded_screening.py | run_migration | N6 | S2:316
engine/migrations/007_add_judge_tables.py | <module> | N6 | S1:14 S1:15
engine/migrations/018_cloud_shape_and_audit_adjudication.py | <module> | N6 | S5:60
engine/migrations/018_cloud_shape_and_audit_adjudication.py | _has_unique_paper_arm | N6 | S5:131
engine/migrations/019_paper_state_axes.py | <module> | N6 | S5:97
engine/migrations/020_run_manifest.py | <module> | N6 | S5:121 S5:125
engine/migrations/021_parsed_text_sha256.py | <module> | N6 | S5:88
engine/migrations/021_parsed_text_sha256.py | _load_baseline | N6 | S2:168
engine/migrations/021_parsed_text_sha256.py | _compute_rows | N6 | S5:194 S5:197
engine/migrations/022_run_kinds_and_audit_tables.py | <module> | N6 | S5:132 S5:166 S5:178
engine/migrations/runner.py | discover | N6 | S3:151 S3:162
engine/parsers/models.py | ParsedDocument | N3 | S5:37
engine/parsers/pdf_parser.py | parse_with_vision | N3 | S5:249
engine/parsers/pdf_parser.py | strip_links_to_temp | N5 | S3:350 S4:359
engine/parsers/pdf_parser.py | parse_pdf | N3 | S5:567 S5:596 S4:963
engine/parsers/pdf_parser.py | parse_all_pdfs | PATH R13 | S3:1082 S3:1083
engine/parsers/pdf_parser.py | reparse_papers | N3 | S5:1183
engine/parsers/pdf_parser.py | verify_hashes | N3 | S5:1258 S5:1268
engine/parsers/pdf_parser.py | main | N7 | S5:1299
engine/tools/db_fingerprint.py | main | N1 | S4:427 S2:437
engine/tools/inventory.py | review_ids | N1 | S3:79 S3:80
engine/tools/inventory.py | write_inventory | N1 | S4:675 S4:676
engine/tools/inventory.py | committed_inventory | N1 | S2:689
engine/utils/ollama_client.py | server_context_length | N1 | S3:343
engine/utils/ollama_client.py | ollama_chat | N3 | S5:637
engine/utils/progress.py | ProgressReporter.report | PATH W15 | S5:63 S1:67 S5:67 S1:83
engine/validators/extraction_validator.py | validate_extraction | N3 | S5:151 S5:205 S5:214
engine/validators/extraction_validator.py | arm_cells | N3 | S5:222
engine/validators/extraction_validator.py | validate_all | N3 | S5:253
engine/validators/extraction_validator.py | main | N7 | S5:333 S5:339
scripts/_pass2_delta.py | load_pairs | N2 | S2:42 S5:43
scripts/_pass2_delta.py | main | PATH W26 | S4:277
scripts/_pass2_eyeball.py | load_pairs_lookup | N2 | S2:30 S5:31
scripts/_pass2_eyeball.py | load_arm_value | N3 | S5:45 S2:61
scripts/_pass2_eyeball.py | main | PATH W26 | S4:137
scripts/advance_to_pdf_acquired.py | main | PATH R14 | S3:63
scripts/backfill_authors.py | main | N7 | S1:200 S1:203
scripts/parse_expanded_corpus.py | _main_locked | N7 | S1:57 S1:84
scripts/pdf_acquisition/step1_export_citations.py | <module> | PATH W13 | S5:18
scripts/pdf_acquisition/step1_export_citations.py | main | PATH W13 | S4:44 S5:48
scripts/pdf_acquisition/step2_unpaywall_check.py | load_citations | N2 | S2:30
scripts/pdf_acquisition/step2_unpaywall_check.py | save_priority_list | N2 | S5:56 S4:58
scripts/pdf_acquisition/step2_unpaywall_check.py | check_all_dois | N2 | S5:97 S5:113
scripts/pdf_acquisition/step2_unpaywall_check.py | _sort_key | N2 | S5:133
scripts/pdf_acquisition/step2_unpaywall_check.py | save_results | N2 | S5:139 S4:141
scripts/pdf_acquisition/step3_download_oa_pdfs.py | load_download_targets | N2 | S2:29
scripts/pdf_acquisition/step3_download_oa_pdfs.py | main | PATH R15 | S5:84 S3:85 S5:93 S5:107 S5:125 S4:127
scripts/pdf_acquisition/step3b_retry_failed.py | download_via_pmc | N1 | S3:112
scripts/pdf_acquisition/step3b_retry_failed.py | main | PATH R16 | S2:246 S5:248 S3:260 S5:260 S5:262 S5:263 S5:264 S5:281 S5:303 S3:305 S5:342 S4:344 S2:353
scripts/pdf_acquisition/step4_manual_download_list.py | load_missing_all | PATH R17 | S2:28 S5:28 S2:32 S5:32 S3:39 S5:46 S5:56
scripts/pdf_acquisition/step4_manual_download_list.py | save_csv | PATH W14 | S5:77 S4:79 S5:85
scripts/pdf_acquisition/step4_manual_download_list.py | save_html | PATH W14 | S5:111 S5:113 S5:118 S4:214
scripts/prepare_concordance_pdfs.py | main | PATH R18 W12 | S1:16 S2:49 S1:57 S1:58 S3:58 S3:60 S1:71 S4:71 S1:76
scripts/run_cloud_extraction.py | dry_run | N7 | S5:160
scripts/screen_expanded.py | paper_key | PATH R21 | S6:124
scripts/screen_expanded.py | run_fetch_phase | PATH R21 | S2:132 S2:145 S6:167
scripts/screen_expanded.py | run_screen_phase | PATH R21 | S2:226 S2:236 S4:242 S4:298 S4:316
scripts/screen_expanded.py | run_verify_phase | PATH R21 | S2:342 S2:360 S2:369 S4:375 S4:436 S4:452
paths no hit of the search falls on: none
```

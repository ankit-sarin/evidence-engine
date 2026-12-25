# 12ax-U2READ — the read for unit U2: what design choices D3 and D4 turn on

*Read-only read-out, session 12ax, 2026-12-25 UTC, at HEAD `75b2b9ed31b01c787eb121d964def3ef68b341a0`: findings F4 and F5 of INT-j12-8. No row is fixed, marked, closed, moved or noted. No pytest run, no engine command, no model call, no live write. Every count is printed by a program beside this file. Which row a reader takes, what a statement does, the options' accounts and the tests are CC's judgement from quoted lines. Nothing here is recommended or decided.*

Beside it: `counts_12ax.py` and its output `counts_12ax.txt` (section 4); `sites_12ax.py` with its data file `sites_12ax_data.py` (section 3, and the counts of sections 2, 7 and 8). The figures in the prose, the tables and the quoted texts were put into this file by a program. RD1 to RD25 are the readers of section 3 and WR1 to WR8 its writers.

## (1) The blocking answers

**The stored hashes: three, not two.**
- `full_text_assets.pdf_hash`: held by 444 of 794 rows. The parser writes it, after an accepted parse.
- `papers.pdf_content_hash`: held by 4 of 10039 papers. The parser writes it in the same transaction; `verify_hashes` is its one reader.
- `parse_attempts.pdf_hash`, added by this read: held by 8 of 8 rows, of 4 papers. Nothing reads it.
- All three are SHA-256 of the file's bytes, and all three are written by the parser alone, but for one script that is dead today. `verify_downloads` neither reads nor writes any of them.

**2c(iv), the stored hash against the file:**

```
rows with a file on disk: 720
rows with a file on disk and a hash: 370
rows with a file on disk outside the review's directory, not opened: 0
hash equal to the file's: 370
hash not equal to the file's: 0
rows with a file on disk and no hash: 350
papers with more than one row and a file on disk (the file: the newest row's that is on disk): 336
their newest row's hash is the file's: 336
only an older row's hash is the file's: 0
no row's hash is the file's: 0
their rows' files on disk are of more than one content: 0
papers with one row and a file on disk: 45
their row's hash is the file's: 30
their row's hash is NULL: 15
their row's hash is another: 0
```

**2c(vi), the papers by confirmation:**

```
HUMAN_CONFIRMED: papers: 364
HUMAN_CONFIRMED: with a pdf_content_hash: 4
HUMAN_CONFIRMED: with a hash on at least one asset row: 363
HUMAN_CONFIRMED: with no stored hash of either kind: 1
HUMAN_CONFIRMED: with the file at pdf_local_path on disk: 364
HUMAN_CONFIRMED: with that file and a stored hash: 363
HUMAN_CONFIRMED: of those, every stored hash equal to the file's: 363
HUMAN_CONFIRMED: of those, some: 0
HUMAN_CONFIRMED: of those, none: 0
HUMAN_CONFIRMED: with that file and no stored hash: 1
HUMAN_CONFIRMED: with no asset row: 0
HUMAN_CONFIRMED: with more than one asset row: 336
HUMAN_CONFIRMED: with more than one distinct hash among their rows: 0
HUMAN_CONFIRMED: selected by verify_downloads: 362
AI_CHECKED: papers: 17
AI_CHECKED: with a pdf_content_hash: 0
AI_CHECKED: with a hash on at least one asset row: 3
AI_CHECKED: with no stored hash of either kind: 14
AI_CHECKED: with the file at pdf_local_path on disk: 17
AI_CHECKED: with that file and a stored hash: 3
AI_CHECKED: of those, every stored hash equal to the file's: 3
AI_CHECKED: of those, some: 0
AI_CHECKED: of those, none: 0
AI_CHECKED: with that file and no stored hash: 14
AI_CHECKED: with no asset row: 0
AI_CHECKED: with more than one asset row: 0
AI_CHECKED: with more than one distinct hash among their rows: 0
AI_CHECKED: selected by verify_downloads: 17
papers with any other value or NULL: 9658
```

**The options, one line each** (the accounts are in section 5):

| option | needs | would leave untrue |
|---|---|---|
| D3 (a) newest row only | no column, no hash | the older rows' path after a rename or replacement; the newest row's hash and parsed text beside a file they do not describe, until the next parse |
| D3 (b) rows with the file's own hash, else a new row | a hash of each file; a rule for the 350 rows with a NULL hash; a rule for what hash the new row holds | the older rows' path, where the old file was overwritten or removed; if the new row holds the file's hash, `parse_pdf` counts the new file as already parsed |
| D3 (c) a rename changes every row, a replacement adds one | the same hash, to tell the two apart; a rule for the 15 papers with no stored hash; the same rule for the new row | the same as (b) after a replacement; nothing after a rename |
| D3 (d) no asset row touched | no column, no hash; an existing test changes | every asset row's path after any rename or replacement; a renamed file has the same hash, so no later parse adds a row that is right |
| D4 (a) clear when the hash differs | a hash of each file; which stored hash is compared; a rule for a paper with none | a confirmation whose file was replaced and then parsed before `verify_downloads` ran, if the newest hash is the one compared |
| D4 (b) clear when the recorded path changes | no column, no hash; whether the path is compared as text or as the file it names | a confirmation whose file was overwritten under its own name; and, by text, 362 good confirmations cleared by the next run, with nothing replaced |
| D4 (c) not cleared, listed | (a)'s or (b)'s test, to know whom to list | the confirmation itself; and the importer skips a paper already confirmed, so a person's new decision on it is not taken |
| D4 (d) bound to a hash | a column, so a migration; a change in each reader of the status | the 364 confirmations there are: none records its file |

**Four facts the choices turn on.**
1. Nothing on live is out of step today. All 370 rows that have a hash and a file on disk match that file, no paper's rows hold two different paths or two different hashes, and no confirmed paper has a stored hash that differs from its file. The choices are about the next replacement, not about repairing data.
2. A hash on an asset row means "parsed" to `parse_pdf` (RD1). A new row that carries the new file's hash, as D3 (b) and (c) could add, stops that file from being parsed: `parse_all_pdfs` then moves the paper to PARSED with the old text. The plan's row INT-i12-76 records the same trap for another writer.
3. Live stores every one of these paths relative; `verify_downloads` now writes an absolute one. So the next run changes the text of `pdf_local_path` for all 379 selected papers that have a file, though it would rename none of them.
4. "Until the next parse" may be never. `parse_all_pdfs` takes only papers at PDF_ACQUIRED (`papers = db.get_papers_by_status("PDF_ACQUIRED")`), and 0 papers are there or one step before it today. `reparse_papers` takes any paper, and nothing in `engine/`, `scripts/` or `analysis/` calls it.

## (2) The unit

From `12aw_KEYREAD/12aw_KEYREAD.md`, whole.

~~~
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
~~~

~~~
**D3. What happens to a paper's `full_text_assets` rows when its PDF is replaced?** Row: INT-j12-8 (F4, R602). Raised by the UPDATE of every row. 336 papers have more than one row; 74 rows name a file that is not on disk.
- (a) Only the newest row's path is changed. Older rows keep a path that may be gone; the newest row's hash may describe the old file until the next parse.
- (b) Only rows whose `pdf_hash` is the file's own are changed; for a file with no such row a new row is added. The program must hash each file. Readers that join without taking one row (`pdf_quality_check`, `pdf_quality_html`, `parse_expanded_corpus`) see one more row.
- (c) A rename changes every row, since the bytes are the same; a replacement adds a row. The two must be told apart, which again needs the hash.
- (d) No asset row is touched; only `papers.pdf_local_path` is set, and the parser writes the rows. The parser looks at the asset row first.
- `verify_hashes` bears on each: it joins every asset row, orders by paper only and keeps the first it meets.
~~~

~~~
**D4. Does a replaced PDF clear HUMAN_CONFIRMED?** Row: INT-j12-8 (F5, R908(b)). 364 papers are at it.
- (a) Yes, when the file's hash differs from the recorded one. A paper with no recorded hash needs a rule of its own. A file replaced under its canonical name is seen too.
- (b) Yes, whenever the recorded path changes. A plain rename then clears a good confirmation, and a file replaced in place is not seen.
- (c) No; the paper is listed in the report for a person. The confirmation still outlives its file.
- (d) The confirmation is bound to the hash of the file it was made on, and a reader compares the two. This needs a column, so a migration.
- Under (a) and (b), whether AI_CHECKED is cleared too.
~~~

The two lines of `engine/acquisition/verify_downloads.py` it quotes, found again by their text. Both stand unchanged; the entry gave them at 279 and 265, before U1 and U1B.

- `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",`: at HEAD line 342
- `SET download_status = 'success',`: at HEAD line 328

The def is still `verify_downloads`. U1 changed what reaches these statements: `for pid, actual_path in recorded.items():`, one validated file for each paper.

**How a replaced file reaches those statements at HEAD** (CC's reading of `verify_downloads` and `_choose_recorded`):
- *Overwritten under its own name.* It is recorded again at the same path. No stored value shows that the bytes changed.
- *The old file gone, the new one under another name.* The new file is recorded, renamed to the canonical name unless it already has that or the legacy one. The path changes.
- *The old file still there and valid.* The paper has two valid files (`if len(paths) > 1:`). The one already stored is kept (`if os.path.abspath(path) == os.path.abspath(stored):`), none is renamed, and both are listed as a conflict. The replacement is not recorded, so neither D3 nor D4 applies.
- *The old file there and invalid.* Only the valid one counts. The path changes, unless the invalid file holds the canonical name; then the new file is recorded where it is.

## (3) The stored hashes, the readers and the writers

Reach is from a table made at HEAD by `12ap_RELANE/reach_12ap_relane.py`. Its seeds: PATH (`scripts/run_pipeline.py`), RESCREEN (`engine/agents/ft_screener.py`), MEASURE (`engine/analysis/concordance.py`). By its own rule PATH does not follow `_stage_parse`, which calls `parse_all_pdfs`; so RD1, RD2, RD3 and WR1 read "not reached" and still run in that command's parse stage. The table is line for line the one 12aw-U1B made.

**Stored hashes**

| hash | | file, def, line | the line | what | reach |
|---|---|---|---|---|---|
| full_text_assets.pdf_hash | WRITES | `engine/parsers/pdf_parser.py` `parse_pdf` 969 | `(paper_id, pdf_path, pdf_hash, parsed_text_path, parsed_text_version,` | a new row, once a parse is accepted: the bytes of the file at pdf_path, by compute_pdf_hash (SHA-256), read at the start of the call | not reached |
| full_text_assets.pdf_hash | WRITES | `scripts/advance_to_pdf_acquired.py` `main` 78 | `"""INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash)` | a new row, when a paper is advanced to PDF_ACQUIRED: the bytes of the file {id}.pdf, by the script's own sha256_file (SHA-256). It selects status 'SCREENED_IN', which migration 002 renamed away | not reached |
| full_text_assets.pdf_hash | READS | `engine/parsers/pdf_parser.py` `parse_pdf` 605 | `"WHERE paper_id = ? AND pdf_hash = ? ORDER BY parsed_text_version DESC LIMIT 1",` | the short-circuit: any row of the paper that holds the file's hash ends the call as already parsed, whether or not that row has a parsed text | not reached |
| papers.pdf_content_hash | WRITES | `engine/parsers/pdf_parser.py` `parse_pdf` 980 | `"UPDATE papers SET pdf_content_hash = ? WHERE id = ?",` | the same value as the new asset row's pdf_hash, in the same transaction | not reached |
| papers.pdf_content_hash | READS | `engine/parsers/pdf_parser.py` `verify_hashes` 1234 | `"""SELECT p.id, p.pdf_content_hash, p.pdf_local_path,` | compared with a hash made now of one file of the paper; a difference is returned, nothing is written | not reached |
| parse_attempts.pdf_hash | WRITES | `engine/parsers/pdf_parser.py` `_insert_attempts` 497 | `(paper_id, pdf_hash, parsed_text_version, attempt_index,` | one row for each parser tried, with the hash parse_pdf made at its start; written for a failed parse too (_commit_attempts) | not reached |

The function: `compute_pdf_hash` in `engine/parsers/pdf_parser.py`, `h = hashlib.sha256()` over the whole file. `parse_pdf` calls it once, at `pdf_hash = compute_pdf_hash(pdf_path)`, before any parser runs, and writes that value at the end.

**Readers**

| | reads | file, def, line | the line | which row | what it does | reach |
|---|---|---|---|---|---|---|
| RD1 | asset rows | `engine/parsers/pdf_parser.py` `parse_pdf` 605 | `"WHERE paper_id = ? AND pdf_hash = ? ORDER BY parsed_text_version DESC LIMIT 1",` | NEWEST by parsed_text_version, among the rows that hold the file's hash | skips the parse and returns that row's version and parser | not reached |
| RD2 | asset rows | `engine/parsers/pdf_parser.py` `parse_all_pdfs` 1054 | `"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id DESC LIMIT 1",` | NEWEST by id | takes its path as the file to parse, if that file is there | not reached |
| RD3 | pdf_local_path | `engine/parsers/pdf_parser.py` `parse_all_pdfs` 1069 | `"SELECT pdf_local_path FROM papers WHERE id = ?", (pid,),` | the paper's one value | used only when the newest asset row gives no file; after it, a search of the folder by id | not reached |
| RD4 | asset rows | `engine/parsers/pdf_parser.py` `reparse_papers` 1191 | `"SELECT pdf_path FROM full_text_assets WHERE paper_id = ? "` | NEWEST by id | takes its path, or that name in pdfs/, as the file to parse again; pdf_local_path is not looked at | not reached |
| RD5 | asset rows, pdf_local_path | `engine/parsers/pdf_parser.py` `verify_hashes` 1237 | `LEFT JOIN full_text_assets fta ON fta.paper_id = p.id` | FIRST-MET | takes that row's path, else pdf_local_path, and compares that file's hash with papers.pdf_content_hash | not reached |
| RD6 | pdf_local_path | `engine/acquisition/verify_downloads.py` `verify_downloads` 236 | `download_status, pdf_local_path` | the paper's one value | handed to _choose_recorded when a paper has two or more valid files: the stored one is kept | not reached |
| RD7 | asset rows | `engine/acquisition/verify_downloads.py` `verify_downloads` 337 | `"SELECT id FROM full_text_assets WHERE paper_id = ?",` | FIRST-MET | only whether the paper has a row; then every row is updated, or one is added | not reached |
| RD8 | asset rows, pdf_local_path, status | `engine/acquisition/pdf_quality_check.py` `_get_papers_to_check` 161 | `COALESCE(ft.pdf_path, p.pdf_local_path) AS pdf_path` | EVERY | one result for each row, so a paper with several is checked once for each; a paper at AI_CHECKED or HUMAN_CONFIRMED is left out | not reached |
| RD9 | status | `engine/acquisition/pdf_quality_check.py` `run_quality_check` 263 | `AND pdf_quality_check_status IS NOT 'HUMAN_CONFIRMED'""",` | the paper's one value | does not overwrite a confirmation made during the run | not reached |
| RD10 | asset rows, pdf_local_path | `engine/acquisition/pdf_quality_html.py` `_query_section1` 48 | `AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL` | EVERY | lists a paper for each row with no path, where pdf_local_path is NULL too | not reached |
| RD11 | asset rows, pdf_local_path | `engine/acquisition/pdf_quality_html.py` `_query_acquisition_papers` 160 | `AND COALESCE(ft.pdf_path, p.pdf_local_path) IS NULL` | EVERY | the same, for the acquisition page | not reached |
| RD12 | status | `engine/acquisition/pdf_quality_html.py` `_query_section2` 63 | `WHERE p.pdf_quality_check_status = 'AI_CHECKED'` | the paper's one value | lists the flagged papers a person has still to decide | not reached |
| RD13 | status | `engine/acquisition/pdf_quality_html.py` `_query_section3` 76 | `WHERE p.pdf_quality_check_status IN ('AI_CHECKED', 'HUMAN_CONFIRMED')` | the paper's one value | lists the papers that need no action | not reached |
| RD14 | status | `engine/acquisition/pdf_quality_html.py` `_query_finalized` 89 | `WHERE pdf_quality_check_status = 'HUMAN_CONFIRMED'` | the paper's one value | counts the flagged papers a person confirmed | not reached |
| RD15 | status | `engine/acquisition/pdf_quality_import.py` `import_dispositions` 199 | `"SELECT id FROM papers WHERE pdf_quality_check_status = 'HUMAN_CONFIRMED'"` | the paper's one value | a paper already confirmed is skipped, whatever the file of decisions says of it | not reached |
| RD16 | pdf_local_path | `engine/acquisition/manual_list.py` `generate_manual_list` 150 | `if p["pdf_local_path"]:` | the paper's one value | a paper with a PDF there is left off the list to fetch by hand | not reached |
| RD17 | pdf_local_path | `engine/acquisition/download.py` `download_papers` 353, 362 | `f"""SELECT id, doi, title, pdf_url, download_status, pdf_local_path` | the paper's one value | selected twice and not used after | not reached |
| RD18 | asset rows, pdf_local_path, status | `scripts/parse_expanded_corpus.py` `_main_locked` 58 | `COALESCE(ft.pdf_path, p.pdf_local_path) AS pdf_path,` | EVERY | one result for each row with no parsed text, of a paper at ABSTRACT_SCREENED_IN and HUMAN_CONFIRMED; moves it to PDF_ACQUIRED | not reached |
| RD19 | asset rows | `engine/adjudication/ft_screening_adjudicator.py` `_collect_ft_flagged` 59 | `"SELECT parsed_text_path FROM full_text_assets WHERE paper_id = ? "` | NEWEST by id | shows the first 500 characters of its parsed text; a row with none gives an empty excerpt | not reached |
| RD20 | asset rows | `analysis/provenance/census.py` `load_parser_tiers` 97 | `ON m.paper_id = f.paper_id AND m.mv = f.parsed_text_version"""` | NEWEST by parsed_text_version | takes its parser_used; of rows that tie, the last met | not reached |
| RD21 | asset rows | `analysis/eval/parse01/sweep.py` `main` 117 | `"SELECT paper_id, pdf_path FROM full_text_assets WHERE pdf_path IS NOT NULL")}` | FIRST-MET (no order; the dictionary keeps the last met) | takes its path as the paper's PDF | not reached |
| RD22 | asset rows | `engine/migrations/017_seed_event_store.py` `parsed_text_rows` 95 | `"FROM full_text_assets f JOIN papers p ON p.id = f.paper_id "` | EVERY | one parsed_text_refs row for each row with a parsed text; an applied migration | REACHED: PATH, RESCREEN, MEASURE |
| RD23 | whole papers rows | `engine/core/database.py` `ReviewDatabase.get_papers_by_status` 564 | `"SELECT * FROM papers WHERE status = ?", (status,)` | the paper's one value | hands out whole rows; no caller names the two columns on one | REACHED: PATH, RESCREEN, MEASURE |
| RD24 | whole papers rows | `engine/exporters/evidence_table.py` `_build_evidence_rows` 94 | `f"SELECT * FROM papers WHERE id IN ({marks}) ORDER BY id", paper_ids` | the paper's one value | whole rows; neither column is named | not reached |
| RD25 | whole papers rows | `engine/exporters/docx_export.py` `export_evidence_docx` 122 | `f"SELECT * FROM papers WHERE id IN ({marks}) ORDER BY id", paper_ids` | the paper's one value | whole rows; neither column is named | not reached |

**`verify_hashes`.** Its query joins every asset row and orders by `ORDER BY p.id"""` alone. It keeps the first row met for a paper (`if pid in seen:`), under a comment that says "take the first/most recent fta path". Nothing makes that the most recent. It takes that row's path, else `pdf_local_path` (`pdf_path = row["fta_pdf_path"] or row["pdf_local_path"]`), hashes that file and compares it with `papers.pdf_content_hash`, never with the row's own `pdf_hash`. In this read's one run of the same query, it read 4 papers, all with several rows, and the first row met was the oldest for 4 of them. A file that is gone hashes to None, so it is reported as a mismatch.

**Writers**

| | writes | file, def, line | the line | what makes it run | which rows | recorded beside it | reach |
|---|---|---|---|---|---|---|---|
| WR1 | full_text_assets.pdf_path | `engine/parsers/pdf_parser.py` `parse_pdf` 968 | `"""INSERT INTO full_text_assets` | an accepted parse | one new row | the hash, the parsed text's path and version, the parser, a time (parsed_at) | not reached |
| WR2 | full_text_assets.pdf_path | `engine/acquisition/verify_downloads.py` `verify_downloads` 342 | `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` | a run without --dry-run that records a file for a paper with a row | EVERY row of the paper | nothing: the row's hash, parsed text and time stay | not reached |
| WR3 | full_text_assets.pdf_path | `engine/acquisition/verify_downloads.py` `verify_downloads` 347 | `"""INSERT INTO full_text_assets (paper_id, pdf_path)` | the same, for a paper with no row | one new row | nothing: the hash is left NULL | not reached |
| WR4 | full_text_assets.pdf_path | `scripts/advance_to_pdf_acquired.py` `main` 78 | `"""INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash)` | a paper at 'SCREENED_IN' whose {id}.pdf is there | one new row | the hash | not reached |
| WR5 | papers.pdf_local_path | `engine/acquisition/verify_downloads.py` `verify_downloads` 329 | `pdf_local_path = ?,` | a run without --dry-run that records a file for the paper | the paper's row | download_status 'success' and a time (acquisition_date), both written on every run, changed or not | not reached |
| WR6 | papers.pdf_local_path | `engine/acquisition/download.py` `download_papers` 379, 419 | `pdf_local_path = ?, acquisition_date = ?` | a download that succeeds, or a valid {id}.pdf already there, for a paper not at download_status 'success' (two statements) | the paper's row; no asset row | download_status 'success' and a time (acquisition_date) | not reached |
| WR7 | papers.pdf_quality_check_status | `engine/acquisition/pdf_quality_check.py` `run_quality_check` 261 | `pdf_quality_check_status = 'AI_CHECKED'` | the model has classed the first page, and the run is not a dry run | the paper's row, unless a person has confirmed it | the language, the content type and the confidence; no time, no hash, no path | not reached |
| WR8 | papers.pdf_quality_check_status | `engine/acquisition/pdf_quality_import.py` `import_dispositions` 228 | `"UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?",` | a person's PROCEED in an imported file of decisions | the paper's row | nothing | not reached |

No writer of the confirmation records a time, a hash or a path beside it. WR6 sets `pdf_local_path` and leaves the asset rows as they are; `parse_all_pdfs` looks at the asset row first (RD2).

**The search behind the tables**

files read: 200; string constants that name one: 61, in 38 places (a def, or a file's module level)
places covered by an entry of the tables: 25; named as neither reading nor writing: 13; not covered: 0
- `analysis/eval/screen2f_export.py` `<module>`: the module's docstring, which names the engine's whole-row query
- `engine/acquisition/pdf_quality_check.py` `<module>`: the module's docstring
- `engine/acquisition/pdf_quality_import.py` `<module>`: the module's docstring
- `engine/adjudication/import_extraction_entry.py` `<module>`: the docstring names parsed_text_refs.source_full_text_assets_id
- `engine/core/database.py` `<module>`: the CREATE and ALTER statements: columns made, no value written
- `engine/core/parsed_text.py` `record_parsed_text`: writes parsed_text_refs.source_full_text_assets_id
- `engine/migrations/004_pdf_quality_check.py` `<module>`: the migration that added the status column; no value written
- `engine/migrations/016_event_store.py` `schema_sql`: creates parsed_text_refs, whose column source_full_text_assets_id holds an asset row's id
- `engine/migrations/017_seed_event_store.py` `build_seed`: writes parsed_text_refs.source_full_text_assets_id
- `engine/migrations/021_parsed_text_sha256.py` `<module>`: column names of parsed_text_refs
- `engine/migrations/021_parsed_text_sha256.py` `_compute_rows`: reads parsed_text_refs
- `engine/migrations/021_parsed_text_sha256.py` `table_sql`: rebuilds parsed_text_refs
- `scripts/advance_to_pdf_acquired.py` `<module>`: the module's docstring
files tracked there, not .py, that name one: none

## (4) The counts

The whole output of `counts_12ax.py`, as in `counts_12ax.txt`.

```
## (i) asset rows
full_text_assets rows: 794
rows with pdf_hash NULL: 350
rows with pdf_hash not NULL: 444
rows with pdf_hash an empty string: 0
rows with pdf_path NULL or empty: 0
rows with parsed_text_path NULL: 350
rows with parsed_text_path not NULL: 444
papers with a row: 455
papers with one row: 119
papers with two rows: 333
papers with three or more rows: 3
papers whose newest row by id is not their newest by parsed_text_version: 0

## (ii) papers with more than one row
papers with more than one row: 336
their rows hold one distinct pdf_path: 336
their rows hold more than one distinct pdf_path: 0
their non-NULL hashes are of one value: 336
their non-NULL hashes are of more than one value: 0
their hashes are all NULL: 0
one hash value, held by every row: 1
one hash value, and at least one row with a NULL hash: 335
more than one distinct pdf_path and one hash value: 0

## (iii) rows whose pdf_path names a file that is not on disk
rows: 74
papers they belong to: 74
their paper's newest row by id: 74
their paper has another row whose file is on disk: 0
their paper's pdf_local_path is on disk: 0
with a hash: 74
with a parsed_text_path: 74
under the review's own directory by their path's text: 74
elsewhere by their path's text: 0
of the newest rows, the paper is one verify_downloads selects: 0

## (iv) stored hash against the file, by row and by paper
rows with a file on disk: 720
rows with a file on disk and a hash: 370
rows with a file on disk outside the review's directory, not opened: 0
hash equal to the file's: 370
hash not equal to the file's: 0
rows with a file on disk and no hash: 350
papers with more than one row and a file on disk (the file: the newest row's that is on disk): 336
their newest row's hash is the file's: 336
only an older row's hash is the file's: 0
no row's hash is the file's: 0
their rows' files on disk are of more than one content: 0
papers with one row and a file on disk: 45
their row's hash is the file's: 30
their row's hash is NULL: 15
their row's hash is another: 0

## (v) papers
papers: 10039
with pdf_content_hash: 4
with pdf_local_path: 504
with pdf_local_path on disk: 381
pdf_local_path equal to their newest row's pdf_path: 451
pdf_local_path differing from their newest row's pdf_path: 0
of those that differ, both paths resolve to one file on disk: 0
pdf_local_path and no asset row: 53
an asset row and no pdf_local_path: 4
pdf_content_hash equal to the hash of the file at pdf_local_path: 4
pdf_content_hash not equal to it: 0
pdf_content_hash, and pdf_local_path names a file that is missing: 0
pdf_content_hash, and no pdf_local_path: 0
no pdf_content_hash, and pdf_local_path on disk: 377
papers with an asset row, for the next three: 455
pdf_content_hash equal to their newest row's pdf_hash: 4
pdf_content_hash not equal to it: 0
one of the two NULL, or both: 451
  only pdf_content_hash NULL: 436
  only the newest row's pdf_hash NULL: 0
  both NULL: 15
pdf_content_hash and no asset row: 0

## (vi) papers by confirmation
HUMAN_CONFIRMED: papers: 364
HUMAN_CONFIRMED: with a pdf_content_hash: 4
HUMAN_CONFIRMED: with a hash on at least one asset row: 363
HUMAN_CONFIRMED: with no stored hash of either kind: 1
HUMAN_CONFIRMED: with the file at pdf_local_path on disk: 364
HUMAN_CONFIRMED: with that file and a stored hash: 363
HUMAN_CONFIRMED: of those, every stored hash equal to the file's: 363
HUMAN_CONFIRMED: of those, some: 0
HUMAN_CONFIRMED: of those, none: 0
HUMAN_CONFIRMED: with that file and no stored hash: 1
HUMAN_CONFIRMED: with no asset row: 0
HUMAN_CONFIRMED: with more than one asset row: 336
HUMAN_CONFIRMED: with more than one distinct hash among their rows: 0
HUMAN_CONFIRMED: selected by verify_downloads: 362
AI_CHECKED: papers: 17
AI_CHECKED: with a pdf_content_hash: 0
AI_CHECKED: with a hash on at least one asset row: 3
AI_CHECKED: with no stored hash of either kind: 14
AI_CHECKED: with the file at pdf_local_path on disk: 17
AI_CHECKED: with that file and a stored hash: 3
AI_CHECKED: of those, every stored hash equal to the file's: 3
AI_CHECKED: of those, some: 0
AI_CHECKED: of those, none: 0
AI_CHECKED: with that file and no stored hash: 14
AI_CHECKED: with no asset row: 0
AI_CHECKED: with more than one asset row: 0
AI_CHECKED: with more than one distinct hash among their rows: 0
AI_CHECKED: selected by verify_downloads: 17
papers with any other value or NULL: 9658

## (vii) the papers verify_downloads selects
papers: 392
with an asset row: 379
with more than one asset row: 336
with every row's pdf_path equal to pdf_local_path: 379
with at least one row whose pdf_path differs from pdf_local_path: 0
  of those, pdf_local_path NULL: 0
at HUMAN_CONFIRMED: 362
at AI_CHECKED: 17

## added by the read: parse_attempts, and what verify_hashes takes
parse_attempts rows: 8
parse_attempts rows with pdf_hash not NULL: 8
papers with a parse_attempts row: 4
papers with a parse_attempts hash that no asset row of theirs holds: 0
verify_hashes, restated: papers it reads: 4
of them with more than one asset row: 4
of those, the row met first in this one run is the newest by id: 0
of those, it is the oldest by id: 4
the path it takes is on disk and the hash is equal: 4
on disk and not equal: 0
no path, or no file there: it would report a mismatch: 0
of those last, the paper's newest row or pdf_local_path is on disk: 0
files opened and hashed: 381
files named, on disk and outside the review's directory, not opened: 0

## added by the read, for the options: the papers verify_downloads selects, their rows and names
their asset rows: 718
  that are not their paper's newest: 339
  with a NULL hash: 350
  with a hash: 368
  with a hash that is the hash of the file at the row's pdf_path: 368
  not the newest and with a hash: 4
selected papers with no asset row: 13
papers whose newest row has a NULL hash: 15
papers with an asset row and no hash on any: 15
papers with a stored hash of either kind: 364
papers with a pdf_content_hash: 4
papers with a row whose hash is the hash of the file at pdf_local_path: parse_pdf would skip that file: 364
papers with pdf_local_path on disk: 379
  their file lies in the review's pdfs/ folder: 379
  stored as an absolute path: 0
  stored as a relative path: 379
  the file's name is the canonical one: 0
  the file's name is the legacy one: 379
  the file's name is neither: 0
  HUMAN_CONFIRMED, and the path text a run would record for that same file differs from the stored text: 362
    of those, because the file would be renamed: 0
  AI_CHECKED, and the path text a run would record for that same file differs from the stored text: 17
    of those, because the file would be renamed: 0
note, no count: the pdfs/ folder is not listed; a second file of a paper there, which would make a conflict and stop a rename, is not seen
papers by status, of those at HUMAN_CONFIRMED: ABSTRACT_SCREENED_OUT 2, AI_AUDIT_COMPLETE 190, FT_SCREENED_OUT 171, PDF_EXCLUDED 1
papers at PDF_ACQUIRED or ABSTRACT_SCREENED_IN, which the parse stage or parse_expanded_corpus could still take: 0

## (viii) from the schema, names only
columns of papers: id, pmid, doi, title, abstract, authors, journal, year, source, status, created_at, updated_at, rejected_reason, ee_identifier, oa_status, pdf_url, download_status, pdf_local_path, acquisition_date, pdf_exclusion_reason, pdf_exclusion_detail, pdf_quality_check_status, pdf_ai_language, pdf_ai_content_type, pdf_ai_confidence, pdf_content_hash
columns of full_text_assets: id, paper_id, pdf_path, pdf_hash, parsed_text_path, parsed_text_version, parser_used, parsed_at
columns of any table whose name holds pdf, confirm, quality or disposition: full_text_assets.pdf_path; full_text_assets.pdf_hash; papers.pdf_url; papers.pdf_local_path; papers.pdf_exclusion_reason; papers.pdf_exclusion_detail; papers.pdf_quality_check_status; papers.pdf_ai_language; papers.pdf_ai_content_type; papers.pdf_ai_confidence; papers.pdf_content_hash; parse_attempts.pdf_hash
tables whose name holds pdf, quality, confirm, disposition or acquisition: none
tables: abstract_screening_adjudication, abstract_screening_decisions, abstract_verification_decisions, arms, audit_verdicts, claim_inputs, cloud_evidence_spans, cloud_extractions, evidence_spans, extractions, fabrication_verifications, field_event_against, field_event_against_decisions, field_events, ft_screening_adjudication, ft_screening_decisions, ft_verification_decisions, full_text_assets, judge_pair_ratings, judge_ratings, judge_run_audit, judge_runs, paper_events, papers, parse_attempts, parsed_text_refs, provenance_census_runs, provenance_classifications, review_identities, review_runs, run_calls, run_manifests, run_stage_configs, schema_migrations, sqlite_sequence, workflow_state
```

The KEYREAD's counts are found again, each the same: 794 rows, 455 papers with a row, 336 with more than one, 74 rows not on disk, 392 papers selected, AI_CHECKED 17, HUMAN_CONFIRMED 364, neither 9658.

The 74 rows with no file belong to 74 papers that `verify_downloads` does not select; each is its paper's one row and has a hash and a parsed text. No option of D3 or D4 touches them.

## (5) The options

No option changes a def that a seed reaches. D4 (d) would add one: its migration, reached as the other migrations' `run_migration` is. HEAD's own effect, to compare with: a run that records a file for each selected paper writes the path of all 718 asset rows of 379 papers, and adds a row for a paper that has none (13 selected papers have none today). It clears no confirmation.

### D3

**(a) Only the newest row's path is changed.**
- Changes: `verify_downloads` (not reached). Column: none.
- Counts otherwise than HEAD: 339 rows keep the path they have.
- Depends on: RD2 and RD4, which take the newest by id. RD5 may take an older row: after a rename it would name a file that is gone, and a good file would be reported as a mismatch.
- Leaves untrue: the older rows' path after a rename, and the newest row's hash, parsed text and time beside a file they do not describe, until the next parse. That second one is F4's defect, left on the newest row.

**(b) Only rows whose hash is the file's own are changed; a file with no such row gets a new one.**
- Changes: `verify_downloads` (not reached), which must hash each file. Column: none.
- Counts otherwise than HEAD: 368 of the 718 rows hold their file's hash and would be changed as now. The 350 rows with a NULL hash match no file, so they would keep their path. 15 papers have no hash on any row: read to the letter, each gets a new row on the first run, with nothing replaced.
- Depends on: RD1. If the new row holds the file's hash, `parse_pdf` finds it and skips the parse. If its hash is left NULL, the file is parsed, but until then each later run finds no row with the file's hash and adds another.
- Also: RD8 and RD18 act on every row and meet one more; RD19 takes the newest, which has no parsed text yet, and shows an empty excerpt; RD20 goes by version, and a new row's version is 1 by default.
- Leaves untrue: the older rows' path where the old file was overwritten or removed. It then names the new file, or none.

**(c) A rename changes every row; a replacement adds one.**
- Changes: `verify_downloads` (not reached), which must hash each file to tell the two apart. Column: none.
- Counts otherwise than HEAD: none for a rename. For 364 selected papers a stored hash can tell a replacement; for 15 with a row it cannot, and a rule is needed.
- Depends on: RD1, RD8, RD18, RD19 and RD20, as (b).
- Leaves untrue: as (b), after a replacement. A rename leaves nothing untrue, NULL-hash rows included.

**(d) No asset row is touched; only `papers.pdf_local_path` is set.**
- Changes: `verify_downloads` (not reached). Column: none.
- Counts otherwise than HEAD: all 718 rows keep their path, and the 13 papers with none would get none.
- Depends on: RD2, which looks at the newest asset row first and at `pdf_local_path` (RD3) only when that file is gone; RD4, which looks at the asset row alone and answers "no PDF on disk" after a rename; RD5 and RD8, which prefer the asset row's path.
- Leaves untrue: every asset row's path after a rename or replacement. After a replacement the next parse adds a row that is right; after a rename it does not, since the hash is the same and RD1 skips the file. Today no paper's `pdf_local_path` differs from its newest row's path; this option would make them differ.
- `test_full_text_assets_updated` and the U1 test file's `_stored` require the row to be written, so they would change.

**A sub-choice this read adds, under (b) and (c):** what the new row's `pdf_hash` holds, the file's hash or NULL. The parser's short-circuit makes it matter. This read adds no option to D3.

### D4

What clearing does depends on the value left. NULL: RD8 selects the paper again, unless its status is ABSTRACT_SCREENED_OUT, REJECTED or PDF_EXCLUDED, and a model classes the new file. AI_CHECKED: no new check is made, and RD12 shows the paper to a person only if the old file was flagged. In both, `pdf_ai_language`, `pdf_ai_content_type` and `pdf_ai_confidence` describe the old file until a new check.

**(a) Cleared when the file's hash differs from the recorded one.**
- Changes: `verify_downloads` (not reached). Column: none.
- Counts otherwise than HEAD: today none is cleared, since 363 of the 364 have every stored hash equal to their file's. 1 has no stored hash and needs a rule. 362 of the 364 are papers `verify_downloads` selects.
- Which stored hash: `papers.pdf_content_hash` is there for 4 of them, an asset row's for 363.
- Depends on: no reader of section 3 to see the change; RD8 for what follows.
- Leaves untrue: if the new file is parsed before `verify_downloads` runs, the parser has already stored the new hash, and the newest row then agrees with the file. Only an older row still shows the change.

**(b) Cleared whenever the recorded path changes.**
- Changes: `verify_downloads` (not reached). Column: none.
- Counts otherwise than HEAD, compared as text: the next run would clear 362 confirmations with nothing replaced or renamed, the stored paths being relative and the written ones absolute. Compared as the file named: none today, all 379 files being under their legacy name, which is kept.
- Depends on: no reader to see the change; RD8 for what follows.
- Leaves untrue: a confirmation whose file was overwritten under its own name.

**(c) Not cleared; the paper is listed for a person.**
- Changes: `verify_downloads` (not reached), its report. Column: none.
- Counts otherwise than HEAD: none; 364 stay confirmed.
- Depends on: RD15. The importer skips a paper already confirmed (`if pid in already_excluded or pid in already_confirmed:`), so a person who then decides to exclude it, or confirms it again, changes nothing.
- Leaves untrue: the confirmation outlives its file, which is F5. RD8 does not check the new file.

**(d) The confirmation is bound to a hash.**
- Changes: `import_dispositions` (WR8), to record the hash; and each reader that is to compare it, from RD8, RD9, RD12 to RD15 and RD18. None is reached. `verify_downloads` need not change.
- Column: yes, so a migration.
- Counts otherwise than HEAD: all 364 start with no bound hash. 363 have a stored hash equal to their file's; that says the file is the one parsed, not that it is the one the person saw.
- Leaves untrue: the confirmations there are, until a rule for them. And a hash made at import is that of the file at the import, which may not be the one the person looked at.

**The sub-choice under (a) and (b), whether AI_CHECKED is cleared too.** 17 papers are at it, all selected by `verify_downloads`; 3 have a stored hash, each equal to the file's, and 14 have none. If it is not cleared, RD8 does not select the paper and the class of the old file stands. By (b) as text, all 17 would be cleared by the next run.

This read adds no option to D4; it adds two sub-choices, which stored hash (a) compares and whether (b) compares text or the file named.

## (6) The dry-run flag

Read from `verify_downloads`; not run.
- **Reads**, as a real run: `db = ReviewDatabase(review_name, data_root=effective_root)`, the selected papers, `pdf_files = sorted(pdf_dir.glob("*.pdf"))`, and each matched file through `_validate_pdf`.
- **Prints** the same report under `mode_label = "DRY RUN — " if dry_run else ""`, with "WOULD RENAME" in place of "RENAMED" and the line "This was a dry run. No files were renamed and no database changes were made." It lists at most 20 renames and prints no path or status that would be stored.
- **Renames nothing**: `path.rename(new_path)` is under `if not dry_run:`.
- **Skips four statements**, all under one `if not dry_run:`: the UPDATE of `papers`, the SELECT of the asset row, and its UPDATE or INSERT; and the `conn.commit()`.
- **What the flag does not cover.** `ReviewDatabase(...)` runs before any test of it. It makes the review's folders if they are absent (`root.mkdir(parents=True, exist_ok=True)`), sets `PRAGMA journal_mode=WAL`, runs the schema script and the `ALTER TABLE` list, and calls the migration runner. On a new database that applies every schema migration; on one with receipts and something pending it refuses. On one that is up to date CC reads it as changing no table. So a dry run is not a read-only open.
- A dry run shows nothing of F4 or F5: it does not say which asset rows would change, nor that a confirmed paper's file did.

## (7) U2's test

CC's proposal, for each option. Those of D3 and of D4 (a) to (c) would join `tests/test_u1_verify_downloads_name_and_path.py`, whose helpers make files with bytes of their own and read the stored rows back; D4 (d)'s would join `tests/test_pdf_quality_import.py` instead, its subject being the importer. U2's entry in the KEYREAD names `tests/test_verify_downloads.py` instead. The ids each file held at 12aw's close:

- `tests/test_verify_downloads.py`: 42 ids
- `tests/test_u1_verify_downloads_name_and_path.py`: 12 ids
- `tests/test_u1b_verify_downloads_exact_name.py`: 9 ids

| option | what the test asserts | the HEAD line that makes it fail |
|---|---|---|
| D3 (a) | a paper with an older and a newer asset row, its file replaced under another name: the older row's path is unchanged | line 342, `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` |
| D3 (b) | a row whose hash is the old file's keeps its path, and a second row names the new file; `parse_pdf` still parses it | line 342, `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` |
| D3 (c) | the same for a replacement; and, passing at HEAD already, a rename changes every row and adds none | line 342, `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` |
| D3 (d) | no asset row changes and none is added | line 342, `"UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",` and line 347, `"""INSERT INTO full_text_assets (paper_id, pdf_path)` |
| D4 (a) | a confirmed paper with a stored hash, its file overwritten under its own name: no longer HUMAN_CONFIRMED; the same file again: still so | line 328, `SET download_status = 'success',`: the UPDATE of `papers` does not name the status |
| D4 (b) | a confirmed paper whose file is replaced under another name: no longer HUMAN_CONFIRMED; a relative path stored for the same file: by the ruling | the same |
| D4 (c) | the returned summary and the report name the paper; its status stays | `"conflict_files": [(p.name, pid, reason) for p, pid, reason in conflicts],`: the summary has no entry for it |
| D4 (d) | after a PROCEED the paper holds its file's hash; after a replacement a reader no longer takes it as confirmed | `engine/acquisition/pdf_quality_import.py` line 228, `"UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?",` |

The four facts, for the fix and its test:
- **Opens the live database: no.** The test's helper opens one under `tmp_path`: `db = ReviewDatabase(REVIEW, data_root=tmp_path)`.
- **Writes under data/: no.** Its folder is `folder = tmp_path / REVIEW / "pdfs"`.
- **Loads a model: no.** `verify_downloads` calls none. A D3 (b) or (c) test that runs `parse_pdf` would replace the parser, as `tests/test_pdf_parser.py` does: `with patch("engine.parsers.pdf_parser.parse_with_docling", return_value="# Title\n\nLong enough content " * 10):`.
- **Needs a migration: only D4 (d).**

## (8) What U2's gate will stand on

- **Pin tuples.** `12l_U04/pin_tuples.py` with both arguments: byte-equal to `12aw_close/pin_tuples_close.json`. (A first run was given a spec file name that does not exist and computed nothing; the second had the right one.)
- **Engine tree.** `engine`, `tests`, `scripts`, `analysis` and `review_specs` equal those of `77677a051638188ae3d5f94d684cd3233782d818`, each by `git diff --quiet`.
- **Names patched in tests/.**

calls of patch or setattr in tests/ whose target names either: 0
files that import from the module, or import either name:
- `tests/test_pdf_parser.py`:11 imports ParseFailed, compute_pdf_hash, is_scanned_pdf, parse_with_docling, parse_with_pymupdf, parse_pdf, verify_hashes
- `tests/test_u1_verify_downloads_name_and_path.py`:9 imports _match_file_to_paper, _validate_pdf, verify_downloads
- `tests/test_u1b_verify_downloads_exact_name.py`:11 imports _match_file_to_paper, verify_downloads
- `tests/test_verify_downloads.py`:8 imports _clean_author_name, _first_author_last_name, _match_file_to_paper, _validate_pdf, canonical_filename, verify_downloads

- `engine.tools.inventory --check` at step 0: "inventory in sync", exit 0.

## (9) Method

- The live database was opened by URI with `mode=ro`, by `counts_12ax.py`, which was run again each time a count was added, not once; the last output is the file here. Before that, an inline command read the table and column names the same way, and is not committed. No title, path or hash value was printed.
- Files hashed: 381, all under the review's own directory, SHA-256. No file named by a row lies outside it. The PDF folder was not listed.
- "Newest" is the largest id. For 2c(iv), a paper's file is its newest row's file that is on disk.
- Engine rules are restated in the program beside the engine's line: the selection, the hash, the two names, and `verify_hashes`' query. The two names were restated for section 5's path counts.
- Every quoted line of section 3 was found at HEAD by `sites_12ax.py` inside the def named. It then searched every string constant of the three directories for the tables and columns and required each place to be classed. SQL whose table name is put in at run time was looked for by grep: those statements are in migrations, over other tables.
- The quoted lines of sections 2, 5, 6 and 7 were found at HEAD by the program that assembled this file. Line numbers are readings.

## (10) Findings, listed and not acted on

1. A third stored hash, `parse_attempts.pdf_hash`, which nothing reads (section 1).
2. The next real run of `verify_downloads` on live would rewrite 379 relative paths as absolute ones, in `papers` and in the asset rows. INT-ad12-2 is the row on the paths' form.
3. A new asset row that carries a hash and no parse stops the parse (RD1). INT-i12-76 records it for `scripts/advance_to_pdf_acquired.py`; D3 (b) and (c) would make a second such writer.
4. `verify_hashes` takes the first row met, its comment saying otherwise; it reads only the 4 papers that have `pdf_content_hash`. INT-i12-58 is its row.
5. `download_papers` changes `pdf_local_path` with no change to the asset rows or the confirmation (WR6): F5's shape in a second writer. It takes no paper at download_status 'success'. CC found no row of the plan that names it.
6. `import_dispositions` skips a paper already confirmed, an exclusion included (RD15), and `_get_papers_to_check` leaves it out (RD8). So at HEAD nothing in the engine takes a paper off HUMAN_CONFIRMED.
7. `_get_papers_to_check` yields a paper once for each asset row (RD8). INT-j12-8's note of 2026-12-23 already lists it.
8. A dry run of `verify_downloads` opens the database through the constructor that can write (section 6).
9. `acquisition_date` is written anew on every run, whether or not the file changed (WR5), so it does not date the file.
10. 364 papers are confirmed; 362 are ones `verify_downloads` selects, so the fix of U2 cannot reach the others.

## (11) What could not be established

- On which file a person's confirmation was made, or when: no column or table records it (2c(viii): none). The hashes show only that the file is the one parsed.
- Whether any PDF was replaced in the past. A file overwritten and then parsed leaves two hashes among a paper's rows, and no paper has two; one overwritten before its first parse leaves nothing.
- How the 350 rows with a NULL hash came to be. `verify_downloads`' INSERT makes such rows; no column says which program made a row.
- Whether the PDF folder holds a second file for a paper: it was not listed, so conflicts a run would report today are not counted.
- Which row `verify_hashes` meets first is SQLite's choice; the answer above is that of one run.

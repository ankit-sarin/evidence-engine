# 12au-TAREAD — the package read (Phase A) of the seven test and analysis rows

*Read-only read-out, session 12au, 2026-12-22 UTC, at HEAD `4798d456f608c4317fc9ec6c7c134e8df4ec4ada` (item 0: R900 as Block 298; the brief file). No row is fixed, marked, closed, moved or noted. No gate, no pytest run, no model call, no live write. Every count is printed by `taread_12au.py` (beside this file) or by the command named. Which places and fix files belong to a row, the FL3 shape and FL2's facts are CC's judgement, held as data in that program (`PLACES`, `FIX`, `SHAPE`, `FL2`). This read-out recommends nothing as decided.*

Beside it: `rows_12au_taread.tsv`, one line per place and per fix file; `taread_12au.py`, which makes the table and every figure below.

## (1) The blocking answers

From `taread_12au.py rows`:

```
rows 7; places 20 (10 added by this read); fix files 13 (2 new)
by verdict: FITS 7
by FL3 shape: FAILS-FIRST 6, PIN 1
by fix file kind: ANALYSIS 2, DOCUMENT 3, TEST 8
fix files with a REACHED def: 0
```

| row | verdict | FL3 shape | fix files |
|---|---|---|---|
| HK-12C | FITS | FAILS-FIRST | the two `analysis/eval/` scripts; one new test file; the two `docs/inventory/` files only if a recorded line moves |
| B12 | FITS | FAILS-FIRST | `tests/test_cloud_extraction.py` |
| C38 | FITS | **PIN** | `tests/migrations/test_022_run_kinds_and_audit_tables.py` |
| INT-m12-3 | FITS | FAILS-FIRST | `tests/analysis/paper1/test_judge_pass2.py` |
| INT-m12-5 | FITS | FAILS-FIRST | one new test file; `docs/architecture/modules.md` |
| INT-p12-1 | FITS | FAILS-FIRST | `tests/test_codebook_staleness.py`, `tests/test_codebook_provenance.py` |
| INT-ad12-3 | FITS | FAILS-FIRST | `tests/test_background.py` alone |

Four of these verdicts rest on a judgement that could be read otherwise:

- **INT-ad12-3** is FITS because the test file alone can stop the write (section 3). A fix in `engine/utils/background.py` would change `maybe_background`, REACHED by PATH and RESCREEN, and the verdict would be REACHED-LINE.
- **INT-p12-1**: its tests at HEAD run migrations 012 and 013 on a copy of the live database in `tmp_path`. I entered "migration on a database not its own" as no, because the copy is the test's own file. If a copy of live does not count as the test's own, the verdict is FL2.
- **INT-m12-3**: the only test that takes the fixture is live-tier and loads gemma3:27b. The fix and its new test load no model, so I entered no. The changed fixture itself would not be exercised by the standard gate.
- **B12**: the row says "The cloud copy stays F15's", and the cloud copy is the only one a fix would change (section 2). T7's verdict does not look at ownership.

## (2) The rows

From `taread_12au.py rows`, for all seven: class 3, P7, OPEN, FAST; no other row has the same unit key; no plan line whose first cell is the row's id holds `**CLOSED**`.

"Live read or copy", "writes under data/", "loads a model" and "migration on a database not its own" are FL2's four facts (T6), for the fix and its test.

### HK-12C

Plan line 489 (a reading):

> | HK-12C | The 12c notes | 3 | P7 | the 12e closure's "Next" |

The row's text places nothing. The notes it names are the 12c closure's housekeeping list (found by "Housekeeping notes for the retention review (12c, recorded, not acted on)"), whose line on this is: "`analysis/eval/run_local_ab.py` and `analysis/eval/smoke_regression01.py` cannot be imported: both import `MODEL` from `engine.agents.extractor`, removed at `1cd80a4` (MANIFEST-01)." Of its other lines, the scripts it lists are gone from `scripts/`, the `audit_events.py` docstring words are gone from `engine/`, and the last is marked accepted. The two scripts are what is left.

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `analysis/eval/run_local_ab.py` | 34 | `` MODEL, `` | <module>: not REACHED | in 12as_WBREAD's table |
| `analysis/eval/run_local_ab.py` | 119 | `` resp = ollama_chat(model=MODEL, messages=_pass2_messages(prompt, trace), **kwargs) `` | run_paper: not REACHED | added by this read |
| `analysis/eval/smoke_regression01.py` | 28 | `` MODEL, `` | <module>: not REACHED | in 12as_WBREAD's table |
| `analysis/eval/smoke_regression01.py` | 82 | `` arm=MODEL, condition="POSTFIX", paper_id=pid, stratum="smoke", `` | main: not REACHED | added by this read |

| fix file | kind | reach | what |
|---|---|---|---|
| `analysis/eval/run_local_ab.py` | ANALYSIS | <module>: not REACHED; run_paper: not REACHED | at HEAD: drop MODEL from the import; take the model from the resolver |
| `analysis/eval/smoke_regression01.py` | ANALYSIS | <module>: not REACHED; main: not REACHED | at HEAD: the same |
| `tests/test_eval_scripts_import.py` | TEST | n/a | new: each script imports |
| `docs/inventory/entry_points.json` | DOCUMENT | n/a | at HEAD: regenerated, only if a recorded line moves |
| `docs/inventory/entry_points.md` | DOCUMENT | n/a | at HEAD: regenerated, only if a recorded line moves |

`taread_12au.py imports`:

```
analysis/eval/run_local_ab.py: names imported from the tree 15, not defined there ['engine.agents.extractor.MODEL']; uses of MODEL [(119, 'run_paper'), (135, 'run_paper'), (146, 'run_paper')]
analysis/eval/smoke_regression01.py: names imported from the tree 14, not defined there ['engine.agents.extractor.MODEL']; uses of MODEL [(82, 'main'), (93, 'main')]
```

- **The test:** each script imports without error. It fails at HEAD on the import of `MODEL` (lines 34 and 28), which `engine/agents/extractor.py` does not define.
- **Another way to fix it:** retire both scripts. That removes six ids of `tests/test_review_paths.py`, edits its list, and regenerates `docs/inventory/`.
- **FL2's facts:** no, no, no, no.

### B12

Plan line 208 (a reading):

> | B12 | *Three test copies of the status→eligibility map disagree.* `test_cloud_extraction.py::_seed_corpus_events` omits `EXTRACT_FAILED`; `tests/_corpus_fixture._ELIGIBLE_FROM_STATUS` and `tests/_event_store_fixture.mirror_legacy_into_events` include it (census N12) | slice-3 census N12 | LATENT — the mirror's copy retired at `17c4b06` (9e-C-P2). **Open on the local lane:** `_corpus_fixture._ELIGIBLE_FROM_STATUS` differs from `CORPUS_STATUSES` by `EXTRACT_FAILED` on purpose (A9; R192 as reversed by 9e-R1a) — owner session 12 with A16. The cloud copy stays F15's *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). |

Plan line 1250 (a reading):

> | B12 | F15 (cloud) · session 12 with A16 (local) |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/test_cloud_extraction.py` | 88 | `` corpus = ("FT_ELIGIBLE", "EXTRACTED", "AI_AUDIT_COMPLETE", `` | n/a | in 12as_WBREAD's table |
| `tests/_corpus_fixture.py` | 148 | `` _ELIGIBLE_FROM_STATUS = ( `` | n/a | added by this read |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/test_cloud_extraction.py` | TEST | n/a | at HEAD: EXTRACT_FAILED added to the tuple; one new test |

- **What is left of the finding.** Two maps remain: the third retired at `17c4b06`, by the row's own words. `_corpus_fixture`'s includes `EXTRACT_FAILED` on purpose. The cloud fixture's omits it.
- **The test:** a paper seeded at `EXTRACT_FAILED` gets an `eligible` event from `_seed_corpus_events`. It fails at HEAD on line 88's tuple (closed on line 89 by `"HUMAN_AUDIT_COMPLETE")`).
- **No present test is affected by the omission.** A read of a scratch copy of `review_backup_v1_schema.db`, the database this fixture copies, gives papers at `AUDITED` 96 and `SCREENED_OUT` 155, and none at `EXTRACT_FAILED`.
- **A trap for the fix.** `tests/test_corpus_authority.py` greps every `.py` file for the four status names in order on one line, and allows three files. `tests/test_cloud_extraction.py` is not one of them; it passes today because its tuple is split over two lines.
- **FL2's facts:** no, no, no, no.

### C38

Plan line 269 (a reading):

> | C38 | *Five 022 postconditions no test pins:* the single transaction; `run_stage_configs`' CREATE text; `paper_events`' other CHECKs and trigger text; `audit_verdicts`' columns against `audit_telemetry.FIELDS`; the 36-table count. Pinned only by the 10b-P3i B10 / 10b-C1 R4 / 10b-P3ii W5–W6 read-backs | 10b-P3i A4; 10b-P3i ruling 1 | LATENT — owner session 12 *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). |

Plan line 1282 (a reading):

> | C38 | session 12 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/migrations/test_022_run_kinds_and_audit_tables.py` | - | `` (new code; no line at HEAD) `` | n/a | in 12as_WBREAD's table |
| `engine/migrations/022_run_kinds_and_audit_tables.py` | 552 | `` conn.execute("BEGIN") `` | run_migration: REACHED PATH+RESCREEN+MEASURE | added by this read |
| `tests/migrations/test_022_run_kinds_and_audit_tables.py` | 151 | `` with pytest.raises(sqlite3.OperationalError): `` | n/a | added by this read |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/migrations/test_022_run_kinds_and_audit_tables.py` | TEST | n/a | at HEAD: new tests, one or more per postcondition |

Each postcondition holds at HEAD by reading, so a new test would pass as written. What the suite already covers of the five:

| postcondition | covered at HEAD |
|---|---|
| the single transaction | nothing found: no test makes 022 fail part-way |
| `run_stage_configs`' CREATE text | columns, indices and foreign keys only, by `test_T9…` through `structure()`; not the text |
| `paper_events`' other CHECKs and trigger text | in part: `test_run_manifest_migration.py` pins the run-link CHECK's text, and `test_event_writer_refusals.py::test_every_event_table_is_append_only_by_trigger` fires both triggers on a database brought to 022. Not seen: a pin of the actor, axis and reason CHECKs' text after 022 |
| `audit_verdicts`' columns against `audit_telemetry.FIELDS` | nothing found |
| the 36-table count | nothing found. The record of reference gives `table_count` 36 for live |

- **The tests:** for the first, a pre-022 database the test makes, one statement of 022 made to fail, and the schema unchanged afterwards. The other four compare a fresh database with 022's own text, with `FIELDS`, and with 36.
- **FL2's facts:** no, no, no, no. Every database is one the test makes.

### INT-m12-3

Plan line 811 (a reading):

> | INT-m12-3 | `test_paper_366…`'s fixture copies live `review.db` with `shutil.copy2` (`tests/analysis/paper1/test_judge_pass2.py:478`), every night at 09:00 UTC. It checks for an empty WAL and a holder first. CLAUDE.md: backups go "through the online backup API, never `shutil.copy2`". The plan has no line naming this test (MEASURED, grep) | 3 | P7 | R625(c) | `12m_U12A.md` §11, F-4 (READ). R625(c): "new row INT-m12-3, Class 3, P7." |

Plan line 1556 (a reading):

> | INT-m12-3 | P7 — R625(c) |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/analysis/paper1/test_judge_pass2.py` | 478 | `` shutil.copy2(src_db, dest / "review.db") `` | n/a | in 12as_WBREAD's table |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/analysis/paper1/test_judge_pass2.py` | TEST | n/a | at HEAD: the copy through sqlite3's backup call into tmp_path; one new test |

- **The row's "every night at 09:00 UTC" does not hold at HEAD.** `taread_12au.py copies` finds one test that takes the fixture, `test_paper_366_grammar_prevents_four_element_emission [pytest.mark.ollama, pytest.mark.integration]`. `scripts/nightly_tests.sh` runs `-m "not network and not ollama and not integration"`, so the nightly deselects it.
- **The test:** no file-level copy of the live `review.db` in this file, read from its syntax tree. It fails at HEAD on line 478.
- **A trap for the fix.** `auto_backup`, the engine's online-backup function, writes its copy beside its source (`backup_path = db_path.parent / f"{db_path.name}.bak-{reason}-{timestamp}"`), so calling it on live would write under `data/`. `sqlite3`'s own backup call, from a `mode=ro` connection into `tmp_path`, would not leave a copy there.
- **FL2's facts:** live read or copy yes; the other three no.

### INT-m12-5

Plan line 827 (a reading):

> | INT-m12-5 | docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. | 3 | P7 | R627(a) | `12m_U12_RET.md` §6, RET-F2 (READ; `docs/architecture/modules.md`, nine rows marked retired by hand at `954796e`). R627(a): "RET-F2 (12m_U12_RET.md): docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. New row INT-m12-5, Class 3, P7." |

Plan line 1558 (a reading):

> | INT-m12-5 | P7 — R627(a) |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/test_architecture_modules_doc.py` | - | `` (new code; no line at HEAD) `` | n/a | in 12as_WBREAD's table |
| `docs/architecture/modules.md` | 495 | `` \| `test_audit_adjudication.py` \| Audit review export; the import path's refusal, and the dropped table's absence (R32) \| `` | n/a | added by this read |
| `docs/architecture/modules.md` | 522 | `` \| `test_retry_failed.py` \| Download retry strategies \| `` | n/a | added by this read |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/test_architecture_modules_doc.py` | TEST | n/a | new: the document against the tree |
| `docs/architecture/modules.md` | DOCUMENT | n/a | at HEAD: rows added or marked retired until the test holds |

`taread_12au.py modules`:

```
table rows naming a file 57, marked retired 14; headings naming a file 76, marked retired 1
rows marked retired whose file is at HEAD: []
scripts/: files 16, without a row or heading 8: scripts/_pass2_delta.py, scripts/_pass2_eyeball.py, scripts/nightly_tests.sh, scripts/pdf_acquisition/step1_export_citations.py, scripts/pdf_acquisition/step2_unpaywall_check.py, scripts/pdf_acquisition/step3_download_oa_pdfs.py, scripts/pdf_acquisition/step3b_retry_failed.py, scripts/pdf_acquisition/step4_manual_download_list.py
engine/: files 110, without a row or heading 38
analysis/: files 57, without a row or heading 54
tests/: files 203, without a row or heading 170
```

- **The test**, in the 12ap sort's words: "every script on disk has a row in modules.md and every row not marked retired names a file that exists". It fails at HEAD twice over: on the eight scripts above, and on lines 495 and 522, which name test files that do not exist.
- **The five `pdf_acquisition` scripts** have one line of prose and no rows: "5 scripts (step1–step4) for single-strategy PDF acquisition."
- **How far the test reaches decides the size of the document edit.** The document calls itself a "Complete inventory of every Python file under `engine/`, `scripts/`, `analysis/`, and `tests/`". Held to that, 270 files lack an entry. The row speaks of "its script tables", which is 8.
- **FL2's facts:** no, no, no, no.

### INT-p12-1

Plan line 851 (a reading):

> | INT-p12-1 | six test directories per run each hold a full copy of the live review.db, about 806 MB of the 1.37 GB per run, made by shutil.copy2(LIVE_DB, …) in test_codebook_staleness.py. INFERRED: test_codebook_provenance.py does the same. | 3 | P7 | R648(c) | 12p-OPEN report (resumed), section (7) item 1; `~/scratch/12p-open/` host_after and the temp-root read; `tests/test_codebook_staleness.py:95` |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/test_codebook_staleness.py` | 95 | `` shutil.copy2(LIVE_DB, dest) `` | n/a | in 12as_WBREAD's table |
| `tests/test_codebook_provenance.py` | 30 | `` shutil.copy2(LIVE_DB, dest) `` | n/a | in 12as_WBREAD's table |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/test_codebook_staleness.py` | TEST | n/a | at HEAD: db_copy no longer makes a full copy per test |
| `tests/test_codebook_provenance.py` | TEST | n/a | at HEAD: the same |

`taread_12au.py copies`:

```
tests/test_codebook_provenance.py:30 shutil.copy2(LIVE_DB, dest) in db_copy ['pytest.fixture']; tests that take it 3: test_migration_adds_both_columns_to_all_three_tables, test_existing_rows_are_null_not_backfilled, test_migration_is_idempotent
tests/test_codebook_staleness.py:95 shutil.copy2(LIVE_DB, dest) in db_copy ['pytest.fixture']; tests that take it 3: test_013_lifts_not_null_preserving_every_row, test_013_leaves_the_columns_in_place, test_013_is_idempotent
calls 3; live review.db 134361088 B
```

- **The row's six directories are three from each file.** Six copies of 134,361,088 B are 806,166,528 B, the row's "about 806 MB". Its INFERRED clause about `test_codebook_provenance.py` is right.
- **The test:** no more than one test per run receives its own full copy of live, counted from the two files' syntax trees. It fails at HEAD on lines 95 and 30, both in fixtures of the default, per-test scope.
- **What a smaller database would break:** `test_013_lifts_not_null_preserving_every_row` asserts `before["extractions"][0] == 190`, which is live's own count.
- **FL2's facts:** live read or copy yes; writes under `data/` no; loads a model no; migration on a database not its own no, on the reading in section (1).

### INT-ad12-3

Plan line 978 (a reading):

> | INT-ad12-3 | The suite writes into the real `data/` tree: `tests/test_background.py:100` (`test_log_path_in_tmux_command`) takes `tmp_path`, does not use it, and `log_dir.mkdir` runs for real (`data/my_review`, `data/myreview` and `data/review/logs` exist on disk). Not a database, so the live guard does not see it. Independent of U23. | 3 | P7 | R781(i) | `12ad_U23B.md` §3 and §7 F4 |

| place | line | quoted | reach | from |
|---|---|---|---|---|
| `tests/test_background.py` | 63 | `` maybe_background("screening", review_name="myreview") `` | n/a | added by this read |
| `tests/test_background.py` | 92 | `` maybe_background("extraction", review_name="test_review") `` | n/a | added by this read |
| `tests/test_background.py` | 111 | `` maybe_background("pipeline", review_name="my_review") `` | n/a | in 12as_WBREAD's table |
| `tests/test_background.py` | 131 | `` maybe_background("test") `` | n/a | added by this read |
| `engine/utils/background.py` | 50 | `` log_dir.mkdir(parents=True, exist_ok=True) `` | maybe_background: REACHED PATH+RESCREEN | in 12as_WBREAD's table |

| fix file | kind | reach | what |
|---|---|---|---|
| `tests/test_background.py` | TEST | n/a | at HEAD: the data root patched to tmp_path in the four launching tests, and asserted |

- **Four tests reach the write, not one** (section 3).
- **The test:** the log path in the tmux command lies under `tmp_path`. It fails at HEAD, where the path comes from the repository's own data root (`log_dir = DATA_ROOT / review_name / "logs"`).
- **A trap for the test.** "No new directory appears under `data/`" would pass at HEAD on this machine: all the directories already exist and the call carries `exist_ok=True`.
- **FL2's facts:** no, no, no, no. The tests write under `data/` today; after the fix they would not.

## (3) INT-ad12-3: would a change to the test file alone stop the write?

**Yes, by reading; no test was run.** The lines that decide it:

- `engine/utils/background.py`: `from engine.core.database import DATA_ROOT`, a name of the module itself; `log_dir = DATA_ROOT / review_name / "logs"`, read when the function is called; `log_dir.mkdir(parents=True, exist_ok=True)`, the write.
- `tests/test_background.py`: each launching test patches `"shutil.which"` and `"subprocess.run"` and nothing else, so the call runs on to the `mkdir`.

A test that also patches `engine.utils.background.DATA_ROOT` to a path under `tmp_path` moves the write there. The assertion `"data/my_review/logs/ee_pipeline_" in tmux_cmd` still holds if that path ends in `data`.

`taread_12au.py background`, the four that reach the `mkdir`:

```
test_launches_tmux_and_exits: maybe_background('screening', review_name='myreview'); patches ['shutil.which', 'subprocess.run']; takes tmp_path True, uses it False; reaches the mkdir (subprocess.run patched): True
test_session_name_format: maybe_background('extraction', review_name='test_review'); patches ['shutil.which', 'subprocess.run']; takes tmp_path True, uses it False; reaches the mkdir (subprocess.run patched): True
test_log_path_in_tmux_command: maybe_background('pipeline', review_name='my_review'); patches ['shutil.which', 'subprocess.run']; takes tmp_path True, uses it False; reaches the mkdir (subprocess.run patched): True
test_background_flag_not_in_relaunched_command: maybe_background('test'); patches ['shutil.which', 'subprocess.run']; takes tmp_path True, uses it False; reaches the mkdir (subprocess.run patched): True
```

The directories, from `taread_12au.py dirs`. The fourth, `data/test_review`, is not in the row or the brief; the second test above makes it.

```
data/my_review: exists; entries 1 ['data/my_review/logs']; bytes in files 0; newest mtime 2026-03-08 16:05:12 UTC; tracked files 0; check-ignore prints '.gitignore:2:data/\tdata/my_review'
data/myreview: exists; entries 1 ['data/myreview/logs']; bytes in files 0; newest mtime 2026-03-08 16:05:12 UTC; tracked files 0; check-ignore prints '.gitignore:2:data/\tdata/myreview'
data/review: exists; entries 1 ['data/review/logs']; bytes in files 0; newest mtime 2026-03-08 16:05:12 UTC; tracked files 0; check-ignore prints '.gitignore:2:data/\tdata/review'
data/test_review: exists; entries 1 ['data/test_review/logs']; bytes in files 0; newest mtime 2026-03-08 16:05:12 UTC; tracked files 0; check-ignore prints '.gitignore:2:data/\tdata/test_review'
```

`git check-ignore` was run with `-v`, which prints the rule beside the path.

## (4) What the package's suite run will stand on

From `taread_12au.py tests`, over `12au_open/gate_12au_open/collected_ids.txt` (3,829 ids). The last column is CC's judgement.

| TEST fix file | ids at HEAD | ids the fix would change |
|---|---|---|
| `tests/test_eval_scripts_import.py` | 0 (new) | added |
| `tests/test_cloud_extraction.py` | 36 | added |
| `tests/migrations/test_022_run_kinds_and_audit_tables.py` | 33 | added |
| `tests/analysis/paper1/test_judge_pass2.py` | 21 | added |
| `tests/test_architecture_modules_doc.py` | 0 (new) | added |
| `tests/test_codebook_staleness.py` | 7 | added |
| `tests/test_codebook_provenance.py` | 11 | none, if the one new test sits in the staleness file |
| `tests/test_background.py` | 8 | none, if the four tests gain an assertion each |

No fix needs an id renamed or removed, except HK-12C's by retirement (six ids).

Fix files named in `tests/`, every hit:

```
tests/test_review_paths.py:177:    "analysis/eval/run_local_ab.py",
tests/test_review_paths.py:180:    "analysis/eval/smoke_regression01.py",
tests/test_cloud_package_init.py:11:`sys.modules` (`test_cloud_extraction.py` imports both), so blocking them here would
tests/conftest.py:236:#     `tmp_path` first — see `test_judge_pass2.py::live_review_copy`.
tests/analysis/paper1/test_pass2_full.py:3:Skips the run_pass2 Ollama-dependent path (covered by test_judge_pass2).
tests/_live_db_guard.py:61:        f"tests/analysis/paper1/test_judge_pass2.py does."
tests/test_review_spec.py:189:# pinned in test_codebook_staleness.py.
```

- `tests/test_review_paths.py` reads the two scripts as text: each must hold `review_paths import` and `load_spec_for(`, and build no spec path of its own.
- No fix file is named beside a hash. The grep is by name, so tests that sweep a whole tree do not show in it. Two matter here: `tests/test_inventory.py::test_committed_inventory_is_in_sync_with_the_tree`, since `docs/inventory/entry_points.json` records line numbers in both scripts; and `tests/test_corpus_authority.py` (B12's trap).

## (5) What the package's program check will stand on

- **Pin tuples.** `12l_U04/pin_tuples.py review_specs/surgical_autonomy.yaml data/surgical_autonomy/extraction_codebook.yaml` exited 0; `cmp` finds its output byte-equal to `12at_close/pin_tuples_close.json`.
- **Engine tree.** `git diff --stat ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 HEAD -- engine tests scripts analysis review_specs` prints nothing.

## (6) Method

- **Places** start from `12as_WBREAD/rows_12as_wbread.tsv`. All were found again at the same file and line, by content that must occur exactly once. The ten added are marked in the tables above.
- **Reach** comes from `12ap_RELANE/reach_12ap_relane.py`, run at HEAD into scratch; seeds PATH `scripts/run_pipeline.py`, RESCREEN `engine/agents/ft_screener.py`, MEASURE `engine/analysis/concordance.py`. Against the table of record, `taread_12au.py reachdiff` prints: "lines 2144 and 2144; keys in one only 0; lines that differ 187; verdict columns that differ 0".
- **The copy census** looks for `shutil` copy calls whose source is named `LIVE_DB` or `src_db`. It was cross-checked by eye against a grep of every `shutil` copy call in `tests/`; no other copies the live database.
- **Read as text and syntax trees only**, but for `pin_tuples.py`'s own imports. Two small reads ran outside the committed program: the status counts of B12, on a scratch copy of the backup database, and a demonstration on a scratch SQLite file for finding 2.

## (7) Findings, not acted on

1. **INT-m12-3 is mis-described**: the nightly does not run the test (section 2). The comment above the fixture in `test_judge_pass2.py` says the same thing the row does ("the unmarked nightly run executes every night").
2. **A test beside C38 does not show what it says.** `test_T2_022_preserves_paper_events_rows_and_triggers` says the append-only "triggers fire after the rebuild", but its UPDATE and DELETE go through a `mode=ro` connection and expect `sqlite3.OperationalError`. On a scratch database with no trigger, a `mode=ro` UPDATE gives "OperationalError attempt to write a readonly database"; a trigger's RAISE(ABORT) on a writable one gives `IntegrityError`. So the test would pass with the triggers gone. They are covered elsewhere (section 2, C38's table).
3. **C38 is met in part** for its third postcondition.
4. **INT-ad12-3 is larger than its text**: four tests and four directories, against one test and three directories.
5. **INT-p12-1's INFERRED clause is confirmed.**
6. **HK-12C holds more than its import lines**: `MODEL` is used at five further lines, so removing the import alone would leave both scripts failing later, when run.
7. **Nothing in the suite would have caught HK-12C.** `tests/test_api_parity.py` checks that imported engine names exist, for `scripts/*.py` only.
8. **The 12ap sort said no test could fail first for B12** ("the maps are test fixtures; no engine behaviour is wrong"). This read gives FAILS-FIRST: a test of the fixture itself can fail.

## (8) What could not be established without running a test

- That each FAILS-FIRST test fails at HEAD, and that each of C38's pins passes. Both are read from the code.
- That a fresh database holds 36 tables at HEAD. The 36 is live's.
- That the two eval scripts work once they import. No other missing name was found; nothing was run.
- That `test_paper_366…` still passes with a changed fixture. Only a live-tier run, which loads gemma3:27b, would show it.
- That INT-ad12-3's four tests pass with the data root patched.

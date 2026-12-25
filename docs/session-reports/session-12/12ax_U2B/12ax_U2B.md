# 12ax-U2B: a replaced PDF is reported, and its paper's quality check is left as it is (R921(c))

U2B is a slow-lane unit under SL3. It takes out the clearing that U2 built (`12ax_U2/12ax_U2.md`, C4 and finding 1) and makes the hash without the parser module (its finding 3). No row is marked or noted here, and finding F5 of INT-j12-8 stays open (R921(c)). `verify_downloads` was not run on the live review.

**Commits.**
- **Item 0 of 12ax-U2B:** `2d9281d38e0c8609473d1a2cd567ac52f31f189b` (SL2's dated line; ledger `5c625f9`).
- **Engine commit:** `d585949b250448786b7dd88a8dd2f19659a9a6c2`, parent `2d9281d`, pushed as gated under R923 (ledger `e0504c3`).
- **Item 0 of 12ax-U2BFIN:** `077292c10953919863a6f750110ee2179fe12fe5` (R923 as Block 321; ledger `926d2eb`).
- **This evidence commit:** in its own commit (R731(c)).

**The stop.** 12ax-U2B stopped at its step 3: a model load and four generates fell in the gate's window (`ollama_window_12ax_u2b.txt`). 12ax-U2BFIN finished it. Three things were ruled after the build:
- The gate stands as a valid pass and enters this host state's series confounded, with no re-run (R923(b)).
- From here a load or a generate in a gate's window is a reading, not a stop, where every model it loads, and every model resident at the gate's two reads, is one this repository does not name, and the gate's log holds no blocked call (R923(c)).
- R921(c)'s words "listed on every run" are read as: listed on every run until the new file is parsed (R923(d)).

A name of the form `12xx_<name>/` is a directory of `docs/session-reports/session-12/`. Line numbers are those of `engine/acquisition/verify_downloads.py` at the engine commit.

## The contract, line by line

| line | what holds | where | tested by |
|---|---|---|---|
| D1 | no run writes a paper's four check fields; the UPDATE that set them to NULL and the set that fed it are gone | the only UPDATE of `papers` is at :398, which sets `download_status`, `pdf_local_path` and `acquisition_date`; `pdf_quality_check_status` is read at :244 and :299 and written nowhere | N1, N2, N3; K1, K2, K3, K11; a dry run, K9 |
| D2 | an entry of `replaced_files` is the file name, the paper id, the status or None; the other keys as built | :512, `[(p.name, pid, status) for p, pid, status in replaced]`; :256, `replaced.append((path, pid, status))` | N4; K7, K8, K9 |
| D3 | the printed line says the status was made of the file it replaced and is left as it is, or that the paper has no quality check; the same in a dry run | :468, `its status {status} was made of the file it replaced and is left as it is`; :470, `"the paper has no quality check"`; neither reads `dry_run` | N5, a run and a dry run; K7 |
| D4 | SHA-256 over the whole file in chunks, by a def of this file; nothing imported from `engine.parsers`; a file that is gone raises | :214, `_file_sha256`; :250, `file_hash = _file_sha256(on_disk.get(pid, path))` | N6; K10, against the parser's own value; the added case of U2's file |
| D5 | the docstrings and comments say what D1 and D3 do, and name R921(c) | :8 and :9, the module's; :274 to :277, `verify_downloads`'s; the sentences on `pdf_path` and `pdf_hash` as they were | read, not tested |
| D6 | the rest of `3d0bbda` stands | not in the diff: the stored hashes (:237), the three kinds, the unchecked (:254), the comparison before the first write (:387), the asset rows (:414, :419), `if not dry_run:` (:395) | K3 to K6, K9 to K11; the 42, 12 and 9 ids of the three older files |

## 2a, the read before the edit (B2 held)

Read whole at the parent: the module and `tests/test_u2_verify_downloads_replaced_pdf.py`. R3's reading holds, each line found as quoted:
- **The clearing:** `to_clear = {pid for _, pid, _, cleared in replaced if cleared}`, then `if pid in to_clear:` and the UPDATE under it. Nothing else reads `to_clear`.
- **The entry:** `replaced.append((path, pid, status, status in CHECKED_STATUSES))`, four elements.
- **The import:** `from engine.parsers.pdf_parser import compute_pdf_hash`, inside `_compare_with_stored_hashes`.
- **The report:** "cleared", "would be cleared" and "no confirmation to clear".

All of D1 to D6 can be met in this file and its tests. No line contradicts another, or R921(c).

## 2b, the failing tests on the parent (B3 held)

`tests/test_u2b_verify_downloads_reports_a_replacement.py` has seven ids. `b0_parent_acceptance.txt`: 7 failed, each as predicted.

| case | predicted | parent | why it is red |
|---|---|---|---|
| N1 | red | red | `None != 'HUMAN_CONFIRMED'`: the four fields are NULL |
| N2 | red | red | `None != 'AI_CHECKED'`: the same |
| N3 | red | red | `None != 'HUMAN_CONFIRMED'`, after the first run |
| N4 | red | red | an entry of four elements, its last `True` |
| N5, a run | red | red | `HUMAN_CONFIRMED cleared` |
| N5, a dry run | red | red | `HUMAN_CONFIRMED would be cleared` |
| N6 | red | red | `engine.parsers.pdf_parser` is among the loaded modules |

## 2c, the census of pins

`census_u2b.txt`, taken before the edit; what was done with each pin is added at its end. Every pin is in `tests/test_u2_verify_downloads_replaced_pdf.py`, as E3 expected. No documentation line states a clearing.

| ids | |
|---|---|
| removed by renaming | `test_k1_a_replaced_pdf_does_not_keep_a_persons_confirmation`, `test_k2_a_replaced_pdf_does_not_keep_the_models_check` |
| added by renaming | `test_k1_a_replaced_pdf_is_reported_and_leaves_a_persons_confirmation`, `test_k2_a_replaced_pdf_is_reported_and_leaves_the_models_check` |
| rewritten, id kept | K3, K7, K8, K9 (two ids), K11, `test_a_file_that_cannot_be_hashed_clears_nothing`; K4, one assertion added |
| added, in the new file | `test_n1_a_replaced_pdf_leaves_a_persons_confirmation`, `test_n2_a_replaced_pdf_leaves_the_models_check`, `test_n3_every_run_reports_the_replacement_and_leaves_the_check`, `test_n4_an_entry_is_the_file_the_paper_and_its_status`, `test_n5_the_report_says_the_status_is_left_as_it_is` (a run, a dry run), `test_n6_a_run_does_not_load_the_parser_module` |

## 2d, the fix

| file | added | removed |
|---|---|---|
| `engine/acquisition/verify_downloads.py` | 29 | 31 |
| `tests/test_u2_verify_downloads_replaced_pdf.py` | 37 | 30 |
| `tests/test_u2b_verify_downloads_reports_a_replacement.py` | 97 | 0 |
| `docs/inventory/entry_points.json` | 5 | 5 |
| `docs/inventory/entry_points.md` | 2 | 2 |

- **Defs added:** `_file_sha256`. **Defs changed:** `_compare_with_stored_hashes`, `verify_downloads`. **Defs removed:** none.
- **`docs/inventory/`** had drifted by the line numbers of three flags and was regenerated; `--check` prints "inventory in sync".
- **In one chain with the commit:** 7, 13, 42, 12 and 9 passed, the two tests of `tests/test_architecture_modules_doc.py` and the eight of `tests/test_lock_census.py`.
- **E4:** `reach_12ax_u2b.txt` and `reach_12ax_u2b.tsv` read "no" for every def of the file under all three seeds. The file's module level reads "yes", as at the parent: it runs on import.

## 2e, the pin

`pin_statement_u2b.txt`: no element of R539's list changes, and the pin tuples are byte-identical to `12av_close/pin_tuples_close.json` (R608).

## 3, the gate

**The hold.** Not needed: `hold_snapshot.txt`, taken at 19:58:35 UTC on 2026-12-25, shows no full test suite of another lane and no encode.

**The gate.** It ran as the transient user unit `gate-12ax_u2b`, launched by `launch_gate.sh` at 19:58:42 (`gate_launcher_stdout.txt`; Linger=yes), and ended at 20:20:22. Its nineteen files are in `gate_12ax_u2b/`.
- `collected 3893 items / 17 deselected / 3876 selected`.
- `3875 passed, 17 deselected, 1 xfailed, 2 warnings`; exit 0.
- **Counts, +9 and −2:** 3886 + 7 = 3893 collected, 3869 + 7 = 3876 selected, 3868 + 7 = 3875 passed.
- **Ids against `12ax_U2/gate_12ax_u2/collected_ids.txt`:** only-gate 9, the seven of the new file and the two renamed; only-ref 2, the two old names.
- **Durations against `12ax_open/gate_12ax_open/durations_12ax_open.txt`:** no phase slower by more than 10 s; 3,108 phases against 2,973.
- **Wall time:** 1,299.66 s, outside 1041–1271 s by 28.7 s; not run again (R864(a)).
- **The unit's start line** is in the user journal.
- **Beside it (`beside_12ax_u2b.txt`):** nine test runs of other lanes, 1,155 s together, covering 851 s of the wall time, one of them of 547 s that names no file; 155 units of other lanes, 1,179.4 s together; no encode. J was not present.

**What stopped it.** A runner started at 20:00:36 UTC, and four `POST /api/chat` requests were logged at 20:00:48, 20:00:58, 20:01:09 and 20:01:17. A load or a generate in a gate's window was the stop (R696(b)). No model was resident before the launch. After the exit one was, which this repository does not name. The journal names no caller, and the gate's log holds no `OllamaCallBlocked`.

**Held out.** None.

## Findings

1. **This is the second gate in a row that generates in its window stopped.** The hold looks for a full test suite or an encode at the launch, not for a model call that begins later. R923(c) now has a reading for it.
2. **Once the new file is parsed, the paper is no longer reported, and the check made of the old file stands unseen.** The parse stores the new file's hash, so the paper is SAME from then on. `finding2_12ax_u2b.txt`, a run on a throwaway database in scratch, shows it: replaced and reported at HUMAN_CONFIRMED; the new hash stored; then not reported, still at HUMAN_CONFIRMED. "Listed on every run" in R921(c) therefore holds until that parse. The contract orders this (D1, D6), and the docstrings say "until the new file's hash is stored". Only a check bound to a file (the column for migration 023) closes it.
3. **A paper at a status that is neither HUMAN_CONFIRMED nor AI_CHECKED is printed as having no quality check,** as D3 words it, whatever the column holds. The summary's entry gives the column's own value. It stands as built (R923(a)).

## Departures

1. **N5 has two ids,** a run and a dry run, since D3 says the lines are the same in both.
2. **K4 now also asserts that nothing is reported as replaced.** It was not red, but unchanged fields prove nothing once no run changes them.
3. **`test_a_file_that_cannot_be_hashed_clears_nothing`** patched the parser's `compute_pdf_hash`, which is no longer called. The test now removes the file between its validation and its hash.
4. **The docstrings say a little more than D1 and D3,** because of finding 2: "until the new file's hash is stored".
5. **`tests/test_architecture_modules_doc.py` and `tests/test_lock_census.py`** were run in the engine commit's chain, beside the files the brief names.
6. **After the stop,** reads only were made, and `beside_12ax_u2b.txt` was finished in scratch.

The stop report's six departures are accepted (R923(a)).

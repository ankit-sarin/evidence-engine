# 12aq-CTRL — sl1_check_controls.py re-based: every control takes its fixtures from its arguments and the files it reads (R881); not adopted

`docs/session-reports/tools/sl1_check_controls.py` is re-based so that no control holds a literal of one close directory, one day or one state of the box. Each value a control plants or looks for is now read at run time from `--close-dir`, from `--values`, from the repository, or from the file the control plants in. `sl1_check.py` and `checklib.py` are not edited: every control was run on their bytes as they stood beside 12aq-OPEN (R880(c), R881(c)). The script is still not adopted; this commit states no standing rule.

| File | sha256 at `4dcc97e` | sha256 now |
| --- | --- | --- |
| `sl1_check_controls.py` | `898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da` (458 lines) | `035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c` (678 lines) |
| `sl1_check.py` | `6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162` | unchanged |
| `checklib.py` | `2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1` | unchanged |

Every control held on those two hashes. The forty-four gave 42 PASS and 2 RECORD against `12ap_close/`, and the six gave 6 PASS against `12ao_close/` with `--nightly-ref 12ap_close`. No control was UNPROVEN in any run, and the "never" scan had no hit. The table of record is `controls_12aq_ctrl.txt`, beside this file.

## The stop before step 6, and R882

The first literal scan of step 5 failed its own negative control, so the session stopped before step 6 with nothing staged. The scan of record (`literal_scan.py`, sha256 `2b1f20b6553678ebe2f2a84b76f0e3a13c7dc691e8f173a0c8422d9b2a8c9bac`) found 11 of the 12 literals of the four forms in HEAD's file. It missed `12ao_close`:
- The scan took a close or open directory's name only where a word boundary stood on both sides (`\b12[a-z]{1,3}_(?:close|open)\b`).
- In HEAD's file that name occurs only inside `collected_ids_12ao_close.txt`.
- No word boundary stands between an underscore and a digit.

The scan of record, as run:

```
== negative control, HEAD's file
line 319 | hex7 | 977c499
line 319 | hex7 | 977c499
line 320 | hex7 | 977c499
line 322 | hex7 | 89dbfa91
line 322 | date8 | 00000000
line 332 | hex7 | 31bb0ef5
line 332 | date8 | 00000000
line 340 | hex7 | 7fd1a172
line 340 | date8 | 00000000
line 355 | date8 | 20261217
line 355 | date8 | 20261216
line 355 | date8 | 20261217
line 355 | date8 | 20261216
line 357 | date8 | 20261217
line 357 | collected N | collected 3840
line 357 | collected N | collected 3841
line 362 | date8 | 20261217
line 362 | date8 | 20261217
line 363 | date8 | 20261217
line 366 | hex7 | 12f9437
line 367 | hex7 | 12f9437
line 367 | hex7 | f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032
line 367 | hex7 | 12f9437
line 368 | date8 | 20261217
line 368 | date8 | 20261217
line 369 | date8 | 20261217
line 372 | date8 | 20261217
line 372 | date8 | 20261217
line 373 | date8 | 20261217
line 431 | hex7 | a418f583
line 431 | date8 | 00000000
line 453 | hex7 | 89dbfa91
line 453 | date8 | 00000000
expected literals 12; found 11; not found ['12ao_close']
rc=1
== the working copy
hits 0
rc=0
```

R882(b) accepted a corrected scan, `literal_scan_r882.py`. It is the scan of record with one change: a name of the form `12xx_close` or `12xx_open` is found wherever no letter and no digit stands directly before or after it. It is a byte copy of the reading the stop report gave (`literal_scan_reading_boundary.py`); the scan of record is kept under its own name. Its diff against the scan of record, whole, then R882(b)'s four steps in its order, as run:

```
== R882(b): diff, scan of record -> corrected scan (whole)
10c10
< RX = [("date8", r"(?<!\d)\d{8}(?!\d)"), ("close/open dir", r"\b12[a-z]{1,3}_(?:close|open)\b"),
---
> RX = [("date8", r"(?<!\d)\d{8}(?!\d)"), ("close/open dir", r"(?<![A-Za-z0-9])12[a-z]{1,3}_(?:close|open)(?![A-Za-z0-9])"),
diff rc=1
== R882(b)(i) hashes
2b1f20b6553678ebe2f2a84b76f0e3a13c7dc691e8f173a0c8422d9b2a8c9bac  helpers/literal_scan.py
4e0164bc1d113d472ad67c4839472bcb486b85befc5c42dd88921f6b83bb6b06  helpers/literal_scan_r882.py
035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c  sl1_check_controls.py
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  /home/ankitsarin/projects/evidence-engine/docs/session-reports/tools/sl1_check.py
2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1  /home/ankitsarin/projects/evidence-engine/docs/session-reports/tools/checklib.py
== R882(b)(ii) negative control, HEAD's sl1_check_controls.py (controls_HEAD.py, 898c362e)
898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da  controls_HEAD.py
line 319 | hex7 | 977c499
line 319 | hex7 | 977c499
line 320 | hex7 | 977c499
line 322 | hex7 | 89dbfa91
line 322 | date8 | 00000000
line 332 | hex7 | 31bb0ef5
line 332 | date8 | 00000000
line 340 | hex7 | 7fd1a172
line 340 | date8 | 00000000
line 355 | date8 | 20261217
line 355 | date8 | 20261216
line 355 | date8 | 20261217
line 355 | date8 | 20261216
line 357 | date8 | 20261217
line 357 | collected N | collected 3840
line 357 | collected N | collected 3841
line 359 | close/open dir | 12ao_close
line 360 | close/open dir | 12ao_close
line 362 | date8 | 20261217
line 362 | date8 | 20261217
line 363 | date8 | 20261217
line 366 | hex7 | 12f9437
line 367 | hex7 | 12f9437
line 367 | hex7 | f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032
line 367 | hex7 | 12f9437
line 368 | date8 | 20261217
line 368 | date8 | 20261217
line 369 | date8 | 20261217
line 372 | date8 | 20261217
line 372 | date8 | 20261217
line 373 | date8 | 20261217
line 431 | hex7 | a418f583
line 431 | date8 | 00000000
line 453 | hex7 | 89dbfa91
line 453 | date8 | 00000000
expected literals 12; found 12; not found []
rc=0
== R882(b)(iii) the underscore plant
# R882(b)(iii): one literal of each of the scan's four forms, each inside a longer file name and joined to it by an underscore
A = "nightly_20260101_read.txt"
B = "collected_ids_12zz_open_x.txt"
C = "diff_engine_since_0abc12de_x.txt"
D = "expected_collected 77_x.md"
line 2 | date8 | 20260101
line 3 | close/open dir | 12zz_open
line 4 | hex7 | 0abc12de
line 5 | collected N | collected 77
expected literals 4; found 4; not found []
rc=0
== R882(b)(iv) the working copy
hits 0
rc=0
```

- **(i)** The three hashes are step 4's: the working copy `035a2195…`, `sl1_check.py` `6a361bbf…` and `checklib.py` `2e414c87…`. The working copy did not change, so step 4 was not run again.
- **(ii)** The negative control over HEAD's file found all twelve.
- **(iii)** The made file held one literal of each form, each inside a longer file name and joined to it by underscores. The scan found all four.
- **(iv)** The working copy: no hit.

## The inventory (step 2)

`~/scratch/12aq-ctrl/helpers/inventory.py` listed every literal in the code of HEAD's file before the first edit (docstrings and comments left out, as the "never" scan leaves them). Its control column was found by line proximity, so it was approximate. The column below is exact (R882(c)(iii)). It comes from `helpers/inventory_exact.py`, which takes the literal kinds from `inventory.py` itself and finds each literal's control from the AST:
- a literal inside a top-level statement that calls `control()`, `custom()` or `run()`, or appends a row, serves that call's control;
- a top-level statement that names no control serves the next statement that does (its plant);
- a literal inside a function serves the controls that function's own calls name, or else every control whose call passes the function by name.

Columns: line in HEAD's file | kind | literal | control.

```
48 | file name | 'values.json' | def values, used by exit2_record, exit3, exit3_one_flag, excused, N1, N2, N3, N4, L1_base, L1, cc_primer_classing_base, cc_primer_classing, ollama_tags_base, ollama_tags, ollama_tags_bad, record_{chk}
100 | count in a value | '200' | def new_row (helper)
167 | count in a value | '220' | def N1: N1
178 | count in a value | '160' | def N2: N2
188 | count in a value | '220' | def N3: N3
195 | count in a value | '120' | def N4: N4
203 | file name | 'PROJECT_LEDGER.md' | def L1: L1_base, L1
220 | file name | 'primer.md' | def L2, used by L2_lane_line_two_hyphens
221 | file name | 'primer.md' | def L2, used by L2_lane_line_two_hyphens
230 | count in a value | '200' | def L2, used by L2_lane_line_two_hyphens
239 | file name | 'primer.md' | def new_controls: N1_no_ref, N2_ref_named, N3_ref_value, N4_ref_missing, L1_ledger_two_hyphens, L2_lane_line_two_hyphens
256 | count in a value | '120' | def finish (helper)
257 | count in a value | '120' | def finish (helper)
266 | file name | 'controls.txt' | def finish (helper)
287 | count in a value | '999' | values_band
287 | count in a value | '1221' | values_band
292 | file name | 'planted_untracked.txt' | repo_untracked (its plant)
293 | file name | 'planted_untracked.txt' | repo_untracked
299 | file name | 'primer.md' | cc_lane_line (its plant)
302 | file name | 'primer.md' | cc_lane_line
303 | file name | 'PROJECT_LEDGER.md' | cc_row_gone (its plant)
310 | file name | 'ENGINE_REFACTOR_PLAN.md' | plan_line (its plant)
312 | file name | 'standing_rules_ids.txt' | rules_ids (its plant)
314 | file name | 'STANDING_RULES.md' | regen_gloss (its plant)
317 | file name | 'STANDING_RULES.md' | regen_gloss
319 | file name | 'diff_since_977c499.txt' | diffs
319 | box value | 'runner.py' | diffs
319 | hex | '977c499' | diffs
320 | file name | 'diff_since_977c499.txt' | diffs
320 | box value | 'runner.py' | diffs
321 | file name | 'codebook_spec_sha256.txt' | codebook_spec
322 | file name | 'codebook_spec_sha256.txt' | codebook_spec
322 | hex | '89dbfa91' | codebook_spec
322 | count in a value | '00000000' | codebook_spec
323 | file name | 'fingerprint_close.txt' | fingerprint (its plant)
324 | file name | 'fingerprint_record_planted.json' | fingerprint (its plant)
326 | file name | 'fingerprint_close.txt' | fingerprint
327 | file name | 'dbchecks_close.txt' | dbchecks
328 | file name | 'dbchecks_close.txt' | dbchecks
329 | file name | 'pin_tuples_close.json' | pins
330 | file name | 'pin_tuples_close.json' | pins
332 | file name | 'retention_close.txt' | retention
332 | hex | '31bb0ef5' | retention
332 | count in a value | '00000000' | retention
333 | file name | 'requests_index.json' | probe_scratch (its plant)
334 | file name | 'requests_index_planted.json' | probe_scratch (its plant)
338 | file name | 'retention_close.txt' | stage
338 | file name | 'RESTORE.txt' | stage
338 | box value | 'stage/: RESTORE' | stage
338 | file name | 'PLANTED.txt' | stage
340 | file name | 'held_files_close.txt' | held_files
340 | hex | '7fd1a172' | held_files
340 | count in a value | '00000000' | held_files
345 | count in a value | '300' | def start, used by leftovers_process
355 | file name | 'nightly_20261217.txt' | def back_a_day, used by nightly_collection, nightly_ids, nightly_exit, nightly_tree, health_mode, health_fail
355 | file name | 'nightly_20261216.txt' | def back_a_day, used by nightly_collection, nightly_ids, nightly_exit, nightly_tree, health_mode, health_fail
355 | file name | 'health_job_20261217.txt' | def back_a_day, used by nightly_collection, nightly_ids, nightly_exit, nightly_tree, health_mode, health_fail
355 | file name | 'health_job_20261216.txt' | def back_a_day, used by nightly_collection, nightly_ids, nightly_exit, nightly_tree, health_mode, health_fail
356 | date | '2026-12-16' | nightly_collection
356 | count in a value | '2026' | nightly_collection
357 | file name | 'expected_nightly_20261217.md' | nightly_collection
357 | count in a value | 'collected 3840' | nightly_collection
357 | count in a value | 'collected 3841' | nightly_collection
359 | file name | 'collected_ids_12ao_close.txt' | def ids_edit, used by nightly_ids
360 | file name | 'collected_ids_12ao_close.txt' | nightly_ids
362 | file name | 'nightly_test_20261217.log' | nightly_exit (its plant)
362 | file name | 'nightly_durations_20261217.txt' | nightly_exit (its plant)
363 | file name | 'nightly_test_20261217.log' | nightly_exit (its plant)
364 | date | '2026-12-17' | nightly_exit
364 | count in a value | '2026' | nightly_exit
366 | hex | '12f9437' | nightly_tree
367 | file name | 'diff_engine_since_12f9437.txt' | nightly_tree
367 | hex | 'f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032' | nightly_tree
367 | revision/HEAD | 'HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032' | nightly_tree
367 | hex | '12f9437' | nightly_tree
368 | file name | 'ollama_health_20261217.log' | health_mode (its plant)
369 | file name | 'ollama_health_20261217.log' | health_mode (its plant)
369 | box value | 'Mode: light' | health_mode (its plant)
369 | box value | 'Mode: full' | health_mode (its plant)
370 | date | '2026-12-17' | health_mode
370 | count in a value | '2026' | health_mode
372 | file name | 'ollama_health_20261217.log' | health_fail (its plant)
373 | file name | 'ollama_health_20261217.log' | health_fail (its plant)
373 | box value | 'qwen3' | health_fail (its plant)
374 | date | '2026-12-17' | health_fail
374 | count in a value | '2026' | health_fail
382 | file name | 'primer.md' | def cc_classing: cc_primer_classing_base, cc_primer_classing
397 | count in a value | '150' | def cc_classing: cc_primer_classing_base, cc_primer_classing
399 | file name | 'primer.md' | cc_primer_classing
402 | file name | 'ollama_reads.txt' | ollama_tags (its plant)
408 | count in a value | '200' | def stub (helper)
408 | count in a value | '404' | def stub (helper)
410 | count in a value | '127' | def stub (helper)
413 | count in a value | '127' | def ollama_tags: ollama_tags_base, ollama_tags, ollama_tags_bad
420 | count in a value | '127' | def ollama_tags: ollama_tags_base, ollama_tags, ollama_tags_bad
429 | file name | 'ollama_reads.txt' | ollama_tags
431 | file name | 'ollama_reads.txt' | ollama_digest
431 | hex | 'a418f583' | ollama_digest
431 | count in a value | '00000000' | ollama_digest
432 | file name | 'ollama_reads.txt' | ollama_version
432 | box value | '"version": "0.21.0"' | ollama_version
432 | box value | '"version": "0.0.0"' | ollama_version
433 | file name | 'host_state_close.txt' | ollama_nrestarts
433 | box value | 'NRestarts=0' | ollama_nrestarts
433 | box value | 'NRestarts=9' | ollama_nrestarts
434 | file name | 'host_state_close.txt' | host_uname
435 | file name | 'host_state_close.txt' | crontab
435 | box value | '0 7 * * *' | crontab
437 | file name | 'temp_root_close.txt' | temp_root
438 | file name | 'temp_root_close.txt' | temp_root
438 | date | '2026-01-01' | temp_root
438 | count in a value | '2026' | temp_root
438 | count in a value | '0000' | temp_root
444 | count in a value | '200' | record_{chk}
446 | file name | 'no_such_values.json' | exit2
447 | file name | 'sl1_control_record_outside.txt' | exit2_record
448 | file name | 'sl1_control_record_outside.txt' | exit2_record
453 | file name | 'codebook_spec_sha256.txt' | excused
453 | hex | '89dbfa91' | excused
453 | count in a value | '00000000' | excused
```

**The "want" strings of HEAD's file.** A control passes when its planted run prints a line of its check that holds the want. The second column says whether the check prints another line that could hold it, judged from the names `sl1_check.py` gives that check's expectations (its `r.eq`, `r.diff` and `r.reading` calls). The third is the working copy's want.

| control | HEAD's want | another line of the check could hold it | the working copy's want |
| --- | --- | --- | --- |
| values_ruling | `"sha256 of"` | no: the check names one such expectation | `f"expected sha256 of {BASE['ruling']['path']} "` |
| values_band | `"band of record"` | no: the check names one such expectation | `f"expected the band of record equal to the closeout's computation [{BASE['band']['low'] - 1}, "` |
| values_block | `"transcribe_ruling.py --check-plan"` | no: the check names one such expectation | `f"expected Block {BASE['block']['number']} by transcribe_ruling.py --check-plan "` |
| repo_head | `"HEAD"` | yes: "parent"'s and the engine tree line's sources and names hold "HEAD" | `"expected HEAD '" + "0" * 40 + "'"` |
| repo_untracked | `"planted_untracked.txt"` | no: the check names one such expectation | `"expected status --porcelain [] \| source a clean tree \| found ['?? planted_untracked.txt']"` |
| repo_engine_commit | `"engine tree diff"` | no: the check names one such expectation | `"planted_sl1_control.py"` |
| cc_lane_line | `"lane lines"` | no: the check names one such expectation | `f"expected the five lane lines of {ll.name} as one run in primer.md, once 1 "` |
| cc_row_gone | `"ledger rows"` | no: the check names one such expectation | `f"{row.split(' \| ', 1)[0].lstrip('\| ')} \| evidence-engine \| main \| {first} \|"` |
| plan_line | `"plan"` | yes: every DIFF plan line holds "plan" ("last line") | `"expected working file equal to HEAD's blob "` |
| rules_ids | `"Id list"` | no: the check names one such expectation | `"expected Id list sha256 in STANDING_RULES.md's header "` |
| regen_gloss | `"differing lines"` | no: the check names one such expectation | `" planted"` |
| diffs | `"git diff --stat 977c499"` | no: the check names one such expectation | `f"\| source {CLOSE.name}/{name} \|"` |
| codebook_spec | `"sha256"` | yes: one line per file of codebook_spec_sha256.txt | `f"expected sha256 {p} "` |
| fingerprint | `"--compare"` | no: the check names one such expectation | `f"expected --compare {fpc} "` |
| dbchecks | `"dbchecks.py"` | no: the check names one such expectation | `"expected 12f_repro/dbchecks.py output byte-equal (R711(c)) "` |
| pins | `"pin_tuples"` | no: the check names one such expectation | `"expected 12l_U04/pin_tuples.py output byte-equal "` |
| retention | `"MATCH / MISMATCH"` | no: the check names one such expectation | `"expected MATCH / MISMATCH by file sha256, none opened "` |
| probe_scratch | `"requests equal"` | no: the check names one such expectation | `"expected requests equal / indexed "` |
| stage | `"entries"` | no: the check names one such expectation | `f"expected {st} entries "` |
| held_files | `"sha256 / bytes / lines"` | yes: one line per held file | `f"expected {row[1]} sha256 / bytes / lines "` |
| clones | `"clones"` | no: the check names one such expectation | `"clones the expected-values block names, present [] "` |
| leftovers_process | `"sl1-control-sleep"` | no: the check names one such expectation | `"sl1-control-sleep"` |
| leftovers_unit | `"gate-sl1_control.service"` | no: the check names one such expectation | `"gate-sl1_control.service"` |
| nightly_collection | `"collection line"` | yes: one line per day | `f"expected {again_iso('nightly')} collection line "` |
| nightly_ids | `"only-nightly / only-ref"` | yes: one line per day | `f"expected {again_iso('nightly')} ids against "` |
| nightly_exit | `"exit-code line"` | yes: one line per day | `f"expected {again_iso('nightly')} exit-code line last "` |
| nightly_tree | `"engine tree of the HEAD it ran on"` | yes: one line per day | `f"expected {again_iso('nightly')} engine tree of the HEAD it ran on "` |
| health_mode | `"mode"` | yes: one line per day, and "model loads" holds "mode" | `f"expected {D} mode (by UTC day, R870(b) C) "` |
| health_fail | `"FAIL"` | yes: one line per day | `f"expected {D} FAIL / TIMEOUT / ALERT lines 0 "` |
| ollama_digest | `"digest"` | yes: one line per lane model | `f"expected digest {nm} "` |
| ollama_version | `"version"` | no: the check names one such expectation | `f"expected version {nv!r} "` |
| ollama_nrestarts | `"NRestarts"` | no: the check names one such expectation | `f"expected NRestarts '{nr}' "` |
| host_uname | `"uname -r"` | no: the check names one such expectation | `"expected uname -r 'planted-"` |
| crontab | `"crontab line"` | no: the check names one such expectation | `"expected the health job's crontab line "` |
| temp_root | `"was ['pytest-1']"` | no: the check names one such expectation | `"pytest-planted"` |

**Beside R4.** Every literal R4 names was found:
- **The 12ao and 2026-12-17 names were all found.**
  - `back_a_day`'s four file names (line 355);
  - `expected_nightly_20261217.md` and "collected 3840 items" (357);
  - `collected_ids_12ao_close.txt` (359, 360);
  - the two nightly log names (362, 363);
  - `diff_engine_since_12f9437.txt`, "HEAD f9f455e1…" and `12f9437` (366, 367);
  - `ollama_health_20261217.log`, which R4 counts twice. It is on four lines (368, 369, 372, 373).
  - "Mode: light" (369).
- **Every box-state value R4 lists was found.**
  - The `runner.py` line with its 6, and `diff_since_977c499.txt` (319, 320);
  - `89dbfa91` (322), and again at 453 for `excused`;
  - `31bb0ef5` (332), `7fd1a172` (340) and `a418f583` (431);
  - `{"version": "0.21.0"}` (432), `NRestarts=0` (433) and `0 7 * * * /bin/bash` (435);
  - the 999 of `values_band` (287).
- **The loose wants R4 names were all found** (table above).

Found and not listed in R4:
- the band's 1221 (287);
- `12v_U37R/requests_index.json`, another session's directory (333);
- the dates in descriptions: 2026-12-16 (356), and 2026-12-17 at 364, 370 and 374;
- "collected 3841", "Mode: full", "NRestarts=9" and `{"version": "0.0.0"}`, the planted halves of R4's pairs;
- `stage/: RESTORE.txt` with `PLANTED.txt` (338);
- the values controls invent for their own plants: the zeros at 322, 332, 340, 431 and 453; temp_root's whole planted line, with its date 2026-01-01 and `pytest-1`, and its want "was ['pytest-1']" (437, 438); "qwen3:8b FAIL planted" (373); and the planted file names.

The counts in the six (time-outs and widths: 120, 160, 200, 220) and the stub's HTTP codes and address (200, 404, 127) belong to no directory or day.

**Beside finding 7.** Each of the four groups was found:
- **(a) The lane-line file.** HEAD's file already took it by glob, `lane_line_*.txt`, from `--close-dir`. 12aq-OPEN's item 0 supplied one, and `cc_lane_line` reads `lane_line_12ap_r877.txt`.
- **(b) The literals that name 12ao or 2026-12-17.** All found: they are R4's first group above.
- **(c) The literals that still held in `12ap_close/`.** All found. Whether each still held was not re-measured literal by literal: the re-base reads each from the file it plants in, so the question no longer arises.
- **(d) Baselines that print the planted line.** The re-based `control()` gives the baseline's lines of the check whole (C4). In 4a_r1 and 4b_r1 no baseline printed a line holding its control's want.

## The re-base (step 3)

The working copy was made and run at `~/scratch/12aq-ctrl/sl1_check_controls.py`, so the repository's tree stayed clean while the controls ran (finding 7(d)). Step 6 copied it over the committed file.

| term | held | how |
| --- | --- | --- |
| C1 | yes | No literal of step 2's kinds is left in the code. The corrected scan found no hit in the working copy, and its two controls found all twelve of HEAD's literals and all four of the made file's. The labels kept are listed below. |
| C2 | yes | Every file plant prints in its own row which lines it changed: "line(s) [k] changed, no other line differs", or "N line(s) inserted at line k, no other line differs". A plant that differs anywhere else raises in `c2()`, which makes its control UNPROVEN. |
| C3 | yes | The day controls move the last read of each kind they need one read back, whatever dates the close directory holds (`back_one_read`), and plant in the day the planted run then reads again. In 4a_r1 that day was 2026-12-19 for both the nightly and the health job. `health_mode` changes the day's mode to the other one. `nightly_tree` names `84339c2`, found from `12ap_close/`'s own `diff_*since_*.txt` headers as a commit whose engine tree differs from the close's. |
| C4 | yes | Each want names its own planted line: the file, the day, the model or the value planted (table above). The baseline column gives the check's lines whole. |
| C5 | yes | The forty-four keep their names, checks, order and numbers, and the six follow. None was removed, merged or loosened. `control()`'s rule for PASS and the "never" scan are unchanged. Two plants changed their form under C2 and C3 but not what they prove; see departure 5. |
| C6 | yes | Each of the forty-four runs inside `guarded()`. A fixture that cannot be built makes its own control UNPROVEN with the reason, and the run goes on to the table. |
| C7 | yes | `--part all\|old\|new`: the forty-four (`old`), the six (`new`) or both (`all`). The usage text says what each part needs, including R6's pair of directories for `new`. |

**Labels kept under C1.** Each is a label a file's format fixes and the script reads by:
- `Mode: `, read by `sl1_check.py:450` (`re.search(r"^Mode: (\w+)", …)`);
- `uname -r: `, read by `sl1_check.py:481` (`w = lambda k: … rf"^{re.escape(k)}: (.*)$"`, used as `w("uname -r")` at :482);
- `NRestarts=`, read by `sl1_check.py:472`;
- `health job crontab line: `, read by `sl1_check.py:505`;
- `| Collection line | `, read by `sl1_check.py:426` (`tick(cells, "Collection line")`);
- the stage line's form, `# ~/…/stage/: `, read by `sl1_check.py:320`.

One more label is kept and accepted by R882(c)(i): `Gloss (CC's`, by which `regen_gloss` finds the gloss line it changes. `sl1_check.py` does not read by it. `docs/session-reports/tools/extract_rules.py:139` writes it: `out += [… f"Gloss (CC's, not ruled): {glosses[e['id']]}", ""]`. It belongs to no close directory and no day.

**Values the controls invent for their own plants, kept (R882(c)(ii)):**
- **Hash values:** `"0" * 64` (`values_ruling`, `fingerprint`, `probe_scratch`) and `"0" * 40` (`repo_head`). `zero8()` sets a hash's first eight characters to zeros, or to ones if they are already zeros (`codebook_spec`, `retention`, `held_files`, `ollama_digest`, `excused`).
- **Planted file names:** `planted_untracked.txt`, `engine/planted_sl1_control.py`, `fingerprint_record_planted.json`, `requests_index_planted.json`, `PLANTED.txt` (`stage`), `gate-sl1_control.service`, `no_such_values.json` and `/tmp/sl1_control_record_outside.txt`.
- **Planted text:** the word "planted" appended to a line, "planted FAIL line" (`health_fail`), `pytest-planted` (`temp_root`), the `-planted` suffix (`ollama_version`), the `planted-` prefix (`host_uname`), and the stub's fifteen `planted-extra-NN:latest` tags.
- **No longer present:** temp_root's date `2026-01-01` and `pytest-1`, and health_fail's model name `qwen3:8b`. The re-based plants change a name in the close's own file, or add a line that names no model.

**The diff of the working copy against HEAD's file, whole:**

```diff
--- HEAD:docs/session-reports/tools/sl1_check_controls.py (898c362e)
+++ the working copy (035a2195)
@@ -2,7 +2,18 @@
 """The negative controls of sl1_check.py (12ap-OPENSCRIPT-B 2b; 12ap_OPENSCRIPT_A.md §2e as R870(b) rules it).
 
 usage, from the repository root:
-  sl1_check_controls.py --script <sl1_check.py> --values <values.json for today> --close-dir <last close directory> --work <empty directory under ~/scratch>
+  sl1_check_controls.py --script <sl1_check.py> --values <values.json for today> --close-dir <close directory> --work <empty directory under ~/scratch>
+                        [--part all|old|new] [--nightly-ref <directory>]
+
+--part old runs the forty-four controls of 12ap-OPENSCRIPT-B/C alone; new runs the six of 12aq-SL1FIX alone; all (the default) runs both. Each ends with
+the "never" scan and the table.
+The forty-four need: --close-dir a close directory the script reads whole (one lane_line_*.txt, a nightly_<date>.txt and a health_job_<date>.txt read
+whose logs are on the box, the reference files of its NEEDED list) and --values a values file for today's HEAD. Every value they plant or look for is
+read at run time from --close-dir, from --values, from the repository or from the file they plant in (12aq-CTRL C1): the day controls move the
+fixture's last read of a kind one read back, whatever dates it holds, and plant in the day the script then reads again (C3); a fixture that cannot be
+built makes its own control UNPROVEN with the reason, and the run goes on (C6); each plant is shown to change the lines it meant and no other (C2).
+The six need: --close-dir and --nightly-ref two reference directories on different engine trees, and a nightly later than --close-dir's last read
+that ran on --nightly-ref's tree (for example the 12ao and 12ap close directories); without such a nightly their rows are UNPROVEN with the reason.
 
 Every fixture and copy is made under --work: copies of the close directory (named as the original, so the script finds it by name), local clones of
 the repository and of claude-config made there (git commands run only inside those clones), copies of logs, of the probe index and of the fingerprint
@@ -21,7 +32,7 @@
 ap = argparse.ArgumentParser()
 for k in ("--script", "--values", "--close-dir", "--work"): ap.add_argument(k, required=True)
 ap.add_argument("--nightly-ref", help="a reference directory (12aq-SL1FIX T2) on another engine tree than --close-dir's, for the new nightly controls")
-ap.add_argument("--part", choices=("all", "new"), default="all", help="new: only the 12aq-SL1FIX controls, then the scan (3a)")
+ap.add_argument("--part", choices=("all", "old", "new"), default="all", help="old: the forty-four alone; new: the six of 12aq-SL1FIX alone; all: both (12aq-CTRL C7)")
 a = ap.parse_args()
 REPO = Path.cwd().resolve(); S = Path(a.script).resolve(); CLOSE = Path(a.close_dir).resolve(); W = Path(a.work).expanduser().resolve()
 assert str(W).startswith(str(Path.home() / "scratch") + "/") and (not W.exists() or not any(W.iterdir())), "--work must be an empty directory under ~/scratch"
@@ -68,7 +79,10 @@
     hit = [l for l in out.splitlines() if l.startswith(f"{kind} {check} |") and want in l]
     base_hit = [l for l in out0.splitlines() if l.startswith(f"{kind} {check} |") and want in l]
     ok = bool(hit) and not base_hit
-    rows.append((n, check, name, plant, (hit or [out.strip().splitlines()[-1] if out.strip() else f"rc {rc}"])[0], f"baseline rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}", "PASS" if ok else "UNPROVEN"))
+    base_lines = [l for l in out0.splitlines() if l.startswith(f"{kind} {check} |")]   # C4: any line of the check the baseline printed, given whole
+    base = f"baseline rc {rc0}: " + (" // ".join(base_lines) if base_lines else (out0.strip().splitlines()[-1] if out0.strip() else ""))
+    note = C2NOTE.pop(name, None)
+    rows.append((n, check, name, plant + (f" [C2: {note}]" if note else ""), (hit or [out.strip().splitlines()[-1] if out.strip() else f"rc {rc}"])[0], base, "PASS" if ok else "UNPROVEN"))
 
 
 def paths(fn):
@@ -278,107 +292,265 @@
          ("systemctl verb other than show", lambda l: '"systemctl"' in l and '"show"' not in l),
          ("experiment lock taken", lambda l: re.search(r"\bflock\b|fcntl|lockf", l))]
 C = Path.home() / "claude-config"
-if a.part == "new":
-    new_controls(); finish()
+
+
+# ---- 12aq-CTRL: the forty-four re-based (R880(c)). Every value a control plants or looks for is read at run time from --close-dir, --values, the
+# repository or the file it plants in (C1); each plant finds its place by the structure sl1_check.py reads and is shown to change the lines it meant and
+# no other (C2); a fixture that cannot be built makes its own control UNPROVEN and the run goes on (C6).
+import datetime as _dt, importlib.util as _ilu
+_spec = _ilu.spec_from_file_location("sl1_check_under_control", S); _mod = _ilu.module_from_spec(_spec); _spec.loader.exec_module(_mod)
+P = {**_mod.DEFAULT_PATHS, **BASE.get("paths", {})}          # the script's own default host locations, as the values file overrides them
+C2NOTE = {}; CUR = [None]
+
+
+def lines_of(p): return Path(p).read_text(encoding="utf-8", errors="replace").split("\n")
+
+
+def c2(src, dst, changed=(), inserted=None):
+    """C2: dst differs from src in the lines meant and in no other. changed: indices of src lines replaced one for one; inserted: (k, m), m lines
+    inserted at index k. Raises if any other line differs; else records the note for the current control."""
+    a, b = lines_of(src), lines_of(dst)
+    if inserted:
+        k, m = inserted; ok = len(b) == len(a) + m and b[:k] == a[:k] and b[k + m:] == a[k:]; note = f"{Path(dst).name}: {m} line(s) inserted at line {k + 1}, no other line differs"
+    else:
+        diff = [i for i in range(max(len(a), len(b))) if i >= len(a) or i >= len(b) or a[i] != b[i]]
+        ok = len(a) == len(b) and diff == sorted(changed) and diff; note = f"{Path(dst).name}: line(s) {[i + 1 for i in diff]} changed, no other line differs"
+    if not ok: raise AssertionError(f"C2: {Path(dst).name} differs from its source beyond the lines planted")
+    C2NOTE[CUR[0]] = (C2NOTE[CUR[0]] + "; " if CUR[0] in C2NOTE else "") + note
+
+
+def edit_line(d, name, pick, change):
+    """one line of <d>/<name>, found by pick(lines) -> index, replaced by change(line); C2 against the close directory's own file"""
+    f = d / name; L = lines_of(f); k = pick(L); new = change(L[k])
+    if new == L[k]: raise AssertionError(f"the plant does not change line {k + 1} of {name}")
+    L[k] = new; f.write_text("\n".join(L), encoding="utf-8"); c2(CLOSE / name, f, changed=[k])
+
+
+def first(L, rx):
+    k = next((i for i, l in enumerate(L) if re.search(rx, l)), None)
+    if k is None: raise AssertionError(f"no line matching {rx!r}")
+    return k
+
+
+def zero8(h): return "0" * 8 + h[8:] if h[:8] != "0" * 8 else "1" * 8 + h[8:]
+
+
+def guarded(fn):
+    """C6: a control whose fixture cannot be built is UNPROVEN with the reason; its number is kept and the run goes on"""
+    global n
+    n0 = n; CUR[0] = fn.__name__[2:]
+    try: fn()
+    except Exception as e:
+        n = n0 + 1
+        if len(rows) < n: rows.append((n, getattr(fn, "check", "?"), CUR[0], getattr(fn, "plant", ""), f"control could not be built: {type(e).__name__}: {str(e)[:200]}", "-", "UNPROVEN"))
+    C2NOTE.pop(CUR[0], None)
+
+
+def ctl(check, plant):
+    def wrap(fn): fn.check, fn.plant = check, plant; return fn
+    return wrap
+
+
+def lane_file():
+    ll = sorted(CLOSE.glob("lane_line_*.txt"))
+    if len(ll) != 1: raise AssertionError(f"the close directory holds {len(ll)} lane_line_*.txt files, not one")
+    return ll[0], next(l[1:] for l in ll[0].read_text(encoding="utf-8").split("\n") if l.startswith("+"))
+
+
+def kind_dates(d, kind): return sorted(re.findall(rf"(?<![\w]){kind}_(\d{{8}})\.txt(?![\w.])", " ".join(p.name for p in d.iterdir())))
+
+
+def back_one_read(d):
+    """C3: the fixture's last read of each kind the day controls need, moved one read back, whatever dates the directory holds: with more than one read
+    of the kind, the newest read file is renamed out of the script's pattern; with one, it is renamed to the day before. Returns the day re-read per kind."""
+    again = {}
+    for kind in ("nightly", "health_job"):
+        ds = kind_dates(d, kind)
+        if not ds: raise AssertionError(f"the close directory holds no {kind}_<date>.txt read")
+        last = ds[-1]; f = d / f"{kind}_{last}.txt"
+        if len(ds) > 1: f.rename(d / f"read_moved_back.{kind}.{last}")
+        else: f.rename(d / f"{kind}_{(_dt.date(int(last[:4]), int(last[4:6]), int(last[6:])) - _dt.timedelta(days=1)).strftime('%Y%m%d')}.txt")
+        again[kind] = last
+    return again
+
+
+AGAIN = {}
+def day_setup(d): AGAIN.update(back_one_read(d))
+def again_iso(kind): x = AGAIN.get(kind) or kind_dates(CLOSE, kind)[-1]; return f"{x[:4]}-{x[4:6]}-{x[6:]}"
+def again_day(kind): return (AGAIN.get(kind) or kind_dates(CLOSE, kind)[-1])
 
 
 # ---- values
-control("values_ruling", "values", "the ruling file's sha256 in the values file changed", "sha256 of", vals_change=lambda v: v["ruling"].update({"sha256": "0" * 64}))
-control("values_band", "values", "the band of record 999–1221 in the values file", "band of record", vals_change=lambda v: v["band"].update({"low": 999}))
-control("values_block", "values", "the block metadata's report_short altered", "transcribe_ruling.py --check-plan",
-        vals_change=lambda v: v["block"]["metadata"].update({"report_short": v["block"]["metadata"]["report_short"] + " x"}))
+@ctl("values", "the ruling file's sha256 in the values file changed")
+def k_values_ruling(): control("values_ruling", "values", k_values_ruling.plant, f"expected sha256 of {BASE['ruling']['path']} ", vals_change=lambda v: v["ruling"].update({"sha256": "0" * 64}))
+@ctl("values", "the band of record's low value in the values file one less than the closeout's computation")
+def k_values_band(): control("values_band", "values", k_values_band.plant, f"expected the band of record equal to the closeout's computation [{BASE['band']['low'] - 1}, ", vals_change=lambda v: v["band"].update({"low": v["band"]["low"] - 1}))
+@ctl("values", "the block metadata's report_short altered")
+def k_values_block(): control("values_block", "values", k_values_block.plant, f"expected Block {BASE['block']['number']} by transcribe_ruling.py --check-plan ",
+                              vals_change=lambda v: v["block"]["metadata"].update({"report_short": v["block"]["metadata"]["report_short"] + " x"}))
 # ---- repo_state
-control("repo_head", "repo_state", "the expected HEAD changed in the values file", "HEAD", vals_change=lambda v: v.update({"expected_head": "0" * 40}))
-c = clone("repo_untracked", REPO); (c / "planted_untracked.txt").write_text("x\n")
-control("repo_untracked", "repo_state", "an untracked file in a clone", "planted_untracked.txt", repo=c)
-c = clone("repo_engine_commit", REPO); (c / "engine" / "planted_sl1_control.py").write_text("# planted\n"); git("add", "engine/planted_sl1_control.py", cwd=c)
-git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-m", "planted", cwd=c)
-control("repo_engine_commit", "repo_state", "a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed)", "engine tree diff", repo=c)
+@ctl("repo_state", "the expected HEAD changed in the values file")
+def k_repo_head(): control("repo_head", "repo_state", k_repo_head.plant, "expected HEAD '" + "0" * 40 + "'", vals_change=lambda v: v.update({"expected_head": "0" * 40}))
+@ctl("repo_state", "an untracked file in a clone")
+def k_repo_untracked():
+    c = clone("repo_untracked", REPO); (c / "planted_untracked.txt").write_text("x\n")
+    control("repo_untracked", "repo_state", k_repo_untracked.plant, "expected status --porcelain [] | source a clean tree | found ['?? planted_untracked.txt']", repo=c)
+@ctl("repo_state", "a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed)")
+def k_repo_engine_commit():
+    c = clone("repo_engine_commit", REPO); (c / "engine" / "planted_sl1_control.py").write_text("# planted\n"); git("add", "engine/planted_sl1_control.py", cwd=c)
+    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-m", "planted", cwd=c)
+    control("repo_engine_commit", "repo_state", k_repo_engine_commit.plant, "planted_sl1_control.py", repo=c)
 # ---- claude_config
-C = Path.home() / "claude-config"
-cc = clone("cc_lane_line", C); pr = cc / "primer.md"
-ll = sorted(CLOSE.glob("lane_line_*.txt"))[0]; first_plus = next(l[1:] for l in ll.read_text(encoding="utf-8").split("\n") if l.startswith("+"))
-sub(pr, first_plus, first_plus + " planted")
-control("cc_lane_line", "claude_config", "one lane line edited in a claude-config clone's primer.md", "lane lines", vals_change=paths(lambda v: {"claude_config": str(cc)}))
-cc2 = clone("cc_row_gone", C); led = cc2 / "PROJECT_LEDGER.md"; L = led.read_text(encoding="utf-8").split("\n")
-first = git("log", "--diff-filter=A", "--format=%h", "--", str(CLOSE.relative_to(REPO)), cwd=REPO).split()[-1]
-row = next(l for l in L if f"| {first} |" in l and "| evidence-engine |" in l); led.write_text("\n".join(x for x in L if x != row), encoding="utf-8")
-git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=cc2)
-control("cc_row_gone", "claude_config", f"this lane's ledger row for {first} removed by a commit in a claude-config clone", "ledger rows",
-        vals_change=paths(lambda v: {"claude_config": str(cc2)}))
+@ctl("claude_config", "one lane line edited in a claude-config clone's primer.md")
+def k_cc_lane_line():
+    ll, first_plus = lane_file(); cc = clone("cc_lane_line", C); pr = cc / "primer.md"; L = lines_of(pr); k = L.index(first_plus)
+    L[k] = first_plus + " planted"; pr.write_text("\n".join(L), encoding="utf-8"); c2(C / "primer.md", pr, changed=[k])
+    control("cc_lane_line", "claude_config", k_cc_lane_line.plant, f"expected the five lane lines of {ll.name} as one run in primer.md, once 1 ", vals_change=paths(lambda v: {"claude_config": str(cc)}))
+@ctl("claude_config", "this lane's ledger row for the commit that first added the close directory removed by a commit in a claude-config clone")
+def k_cc_row_gone():
+    cc2 = clone("cc_row_gone", C); led = cc2 / "PROJECT_LEDGER.md"; L = lines_of(led)
+    first = git("log", "--diff-filter=A", "--format=%h", "--", str(CLOSE.relative_to(REPO)), cwd=REPO).split()[-1]
+    k = next(i for i, l in enumerate(L) if f"| {first} |" in l and "| evidence-engine |" in l); row = L[k]
+    led.write_text("\n".join(L[:k] + L[k + 1:]), encoding="utf-8")
+    if lines_of(led) != L[:k] + L[k + 1:] or lines_of(C / "PROJECT_LEDGER.md")[:k] != L[:k]: raise AssertionError("C2: the ledger copy differs beyond the row removed")
+    C2NOTE[CUR[0]] = f"PROJECT_LEDGER.md: line {k + 1} (the row of {first}) removed, no other line differs"
+    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=cc2)
+    control("cc_row_gone", "claude_config", k_cc_row_gone.plant + f" ({first})", f"{row.split(' | ', 1)[0].lstrip('| ')} | evidence-engine | main | {first} |", vals_change=paths(lambda v: {"claude_config": str(cc2)}))
 # ---- plan, rules files, regeneration
-c = clone("plan_line", REPO); (c / "docs/plan/ENGINE_REFACTOR_PLAN.md").open("a", encoding="utf-8").write("planted\n")
-control("plan_line", "plan", "a line appended to the plan in a clone, uncommitted", "plan", repo=c)
-c = clone("rules_ids", REPO); (c / "docs/plan/standing_rules_ids.txt").open("a", encoding="utf-8").write("# planted\n")
-control("rules_ids", "rules_files", "the id list edited in a clone, uncommitted", "Id list", repo=c)
-c = clone("regen_gloss", REPO); f = c / "docs/plan/STANDING_RULES.md"; t = f.read_text(encoding="utf-8")
-g = next(l for l in t.split("\n") if l.startswith("Gloss (CC's")); f.write_text(t.replace(g, g + " planted", 1), encoding="utf-8")
-git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=c)
-control("regen_gloss", "regeneration", "one gloss line of STANDING_RULES.md changed and committed in a clone", "differing lines", repo=c)
+@ctl("plan", "a line appended to the plan in a clone, uncommitted")
+def k_plan_line():
+    c = clone("plan_line", REPO); f = c / "docs/plan/ENGINE_REFACTOR_PLAN.md"; n0 = len(lines_of(f)); f.open("a", encoding="utf-8").write("planted\n")
+    c2(REPO / "docs/plan/ENGINE_REFACTOR_PLAN.md", f, inserted=(n0 - 1, 1))
+    control("plan_line", "plan", k_plan_line.plant, "expected working file equal to HEAD's blob ", repo=c)
+@ctl("rules_files", "the id list edited in a clone, uncommitted")
+def k_rules_ids():
+    c = clone("rules_ids", REPO); f = c / "docs/plan/standing_rules_ids.txt"; n0 = len(lines_of(f)); f.open("a", encoding="utf-8").write("# planted\n")
+    c2(REPO / "docs/plan/standing_rules_ids.txt", f, inserted=(n0 - 1, 1))
+    control("rules_ids", "rules_files", k_rules_ids.plant, "expected Id list sha256 in STANDING_RULES.md's header ", repo=c)
+@ctl("regeneration", "one gloss line of STANDING_RULES.md changed and committed in a clone")
+def k_regen_gloss():
+    c = clone("regen_gloss", REPO); f = c / "docs/plan/STANDING_RULES.md"; L = lines_of(f); k = first(L, r"^Gloss \(CC's")
+    L[k] = L[k] + " planted"; f.write_text("\n".join(L), encoding="utf-8"); c2(REPO / "docs/plan/STANDING_RULES.md", f, changed=[k])
+    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=c)
+    control("regen_gloss", "regeneration", k_regen_gloss.plant, " planted", repo=c)
 # ---- the close directory's references
-control("diffs", "diffs", "one count of diff_since_977c499.txt changed (runner.py 6 -> 7)", "git diff --stat 977c499",
-        close_edit=lambda d: sub(d / "diff_since_977c499.txt", "runner.py         |   6 +-", "runner.py         |   7 +-", 1))
-control("codebook_spec", "codebook_spec", "one sha256 of codebook_spec_sha256.txt changed", "sha256",
-        close_edit=lambda d: sub(d / "codebook_spec_sha256.txt", "89dbfa91", "00000000"))
-fp_rec = re.search(r"compared against (\S+)", (CLOSE / "fingerprint_close.txt").read_text()).group(1); fpj = json.loads((REPO / fp_rec).read_text())
-k0 = sorted(fpj["tables"])[0]; fpj["tables"][k0]["sha256"] = "0" * 64; fpc = W / "fingerprint_record_planted.json"; fpc.write_text(json.dumps(fpj, indent=1))
-control("fingerprint", "fingerprint", f"a copy of the record with table {k0}'s sha256 changed (no database written)", "--compare",
-        close_edit=lambda d: sub(d / "fingerprint_close.txt", f"compared against {fp_rec}", f"compared against {fpc}"))
-control("dbchecks", "dbchecks", "one line of dbchecks_close.txt changed", "dbchecks.py",
-        close_edit=lambda d: Path(d / "dbchecks_close.txt").write_text("planted\n" + (d / "dbchecks_close.txt").read_text()))
-control("pins", "pins", "pin_tuples_close.json with one character changed", "pin_tuples",
-        close_edit=lambda d: sub(d / "pin_tuples_close.json", "{", "{ ", 1))
-control("retention", "retention", "one retention line's sha256 changed", "MATCH / MISMATCH",
-        close_edit=lambda d: sub(d / "retention_close.txt", "31bb0ef5", "00000000"))
-pidx = json.loads((REPO / "docs/session-reports/session-12/12v_U37R/requests_index.json").read_text()); k1 = sorted(pidx)[0]
-pidx[k1]["full_request_file_sha256"] = "0" * 64; pc = W / "requests_index_planted.json"; pc.write_text(json.dumps(pidx))
-control("probe_scratch", "probe_scratch", f"a copy of the probe index with {k1}'s hash changed", "requests equal",
-        vals_change=paths(lambda v: {"probe_index": str(pc)}))
-control("stage", "stage", "the stage line names one more entry", "entries",
-        close_edit=lambda d: sub(d / "retention_close.txt", "stage/: RESTORE.txt", "stage/: RESTORE.txt, PLANTED.txt"))
-control("held_files", "held_files", "one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content)", "sha256 / bytes / lines",
-        close_edit=lambda d: sub(d / "held_files_close.txt", "7fd1a172", "00000000"))
-(W / "empty_scratch").mkdir()
-control("clones", "clones", "the scratch root pointed at an empty directory", "clones", vals_change=paths(lambda v: {"scratch": str(W / "empty_scratch")}))
+def diffs_pick():
+    """the first diff_*since_*.txt of the close directory, by name, whose read equals today's (graph bars aside, as the script compares)"""
+    norm = lambda X: [re.sub(r"\s*\|\s*(\d+|Bin[^|]*)\s*[+-]*$", r" | \1", l.strip()) for l in X if l.strip()]
+    for f in sorted(CLOSE.glob("diff_*since_*.txt")):
+        L = lines_of(f); m = re.match(r"# git diff --stat (\S+) HEAD -- (.+?), at ", L[0])
+        if m and norm(L[1:]) == norm(git("diff", "--stat", m.group(1), "HEAD", "--", *m.group(2).split(), cwd=REPO).rstrip("\n").split("\n")): return f.name, m.group(1)
+    raise AssertionError("no diff file of the close directory equals today's read")
+@ctl("diffs", "one count of a diff file of the close directory, one that equals today's read, changed by one")
+def k_diffs():
+    name, rev = diffs_pick(); bump = lambda l: re.sub(r"\|(\s*)(\d+)", lambda m: f"|{m.group(1)}{int(m.group(2)) + 1}", l, count=1)
+    control("diffs", "diffs", k_diffs.plant + f" ({name})", f"| source {CLOSE.name}/{name} |",
+            close_edit=lambda d: edit_line(d, name, lambda L: first(L[1:], r"\|\s*\d+") + 1, bump))
+def codebook_plant(d): edit_line(d, "codebook_spec_sha256.txt", lambda L: first(L, r"^[0-9a-f]{64}\s"), lambda l: zero8(l.split()[0]) + l[64:])
+@ctl("codebook_spec", "one sha256 of codebook_spec_sha256.txt changed")
+def k_codebook_spec():
+    p = next(l.split()[1] for l in lines_of(CLOSE / "codebook_spec_sha256.txt") if l.strip())
+    control("codebook_spec", "codebook_spec", k_codebook_spec.plant, f"expected sha256 {p} ", close_edit=codebook_plant)
+@ctl("fingerprint", "a copy of the record with one table's sha256 changed (no database written)")
+def k_fingerprint():
+    fp_rec = re.search(r"compared against (\S+)", (CLOSE / "fingerprint_close.txt").read_text()).group(1); fpj = json.loads((REPO / fp_rec).read_text())
+    k0 = sorted(fpj["tables"])[0]; fpj["tables"][k0]["sha256"] = "0" * 64; fpc = W / "fingerprint_record_planted.json"; fpc.write_text(json.dumps(fpj, indent=1))
+    control("fingerprint", "fingerprint", k_fingerprint.plant + f" (table {k0})", f"expected --compare {fpc} ",
+            close_edit=lambda d: edit_line(d, "fingerprint_close.txt", lambda L: first(L, re.escape(f"compared against {fp_rec}")), lambda l: l.replace(f"compared against {fp_rec}", f"compared against {fpc}")))
+@ctl("dbchecks", "one line inserted at the head of dbchecks_close.txt")
+def k_dbchecks():
+    def plant(d):
+        f = d / "dbchecks_close.txt"; f.write_text("planted\n" + f.read_text()); c2(CLOSE / "dbchecks_close.txt", f, inserted=(0, 1))
+    control("dbchecks", "dbchecks", k_dbchecks.plant, "expected 12f_repro/dbchecks.py output byte-equal (R711(c)) ", close_edit=plant)
+@ctl("pins", "pin_tuples_close.json with one character changed")
+def k_pins(): control("pins", "pins", k_pins.plant, "expected 12l_U04/pin_tuples.py output byte-equal ",
+                      close_edit=lambda d: edit_line(d, "pin_tuples_close.json", lambda L: first(L, r"\{"), lambda l: l.replace("{", "{ ", 1)))
+@ctl("retention", "one retention line's sha256 changed")
+def k_retention(): control("retention", "retention", k_retention.plant, "expected MATCH / MISMATCH by file sha256, none opened ",
+                           close_edit=lambda d: edit_line(d, "retention_close.txt", lambda L: next(i for i, l in enumerate(L) if not l.startswith("#") and " MATCH" in l), lambda l: zero8(l.split()[0]) + l[len(l.split()[0]):]))
+@ctl("probe_scratch", "a copy of the probe index with one request's hash changed")
+def k_probe_scratch():
+    pidx = json.loads((REPO / P["probe_index"]).read_text()); k1 = sorted(pidx)[0]
+    pidx[k1]["full_request_file_sha256"] = "0" * 64; pc = W / "requests_index_planted.json"; pc.write_text(json.dumps(pidx))
+    control("probe_scratch", "probe_scratch", k_probe_scratch.plant + f" ({k1})", "expected requests equal / indexed ", vals_change=paths(lambda v: {"probe_index": str(pc)}))
+@ctl("stage", "the stage line names one more entry")
+def k_stage():
+    st = re.search(r"^# (~/\S+/stage/): (.+)$", (CLOSE / "retention_close.txt").read_text(), re.M).group(1)
+    control("stage", "stage", k_stage.plant, f"expected {st} entries ", close_edit=lambda d: edit_line(d, "retention_close.txt", lambda L: first(L, r"^# ~/\S+/stage/: "), lambda l: l + ", PLANTED.txt"))
+@ctl("held_files", "one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content)")
+def k_held_files():
+    row = next(l for l in lines_of(CLOSE / "held_files_close.txt") if not l.startswith("#") and l.count(" | ") == 4).split(" | ")
+    def ch(l): c = l.split(" | "); c[2] = zero8(c[2]); return " | ".join(c)
+    control("held_files", "held_files", k_held_files.plant, f"expected {row[1]} sha256 / bytes / lines ",
+            close_edit=lambda d: edit_line(d, "held_files_close.txt", lambda L: next(i for i, l in enumerate(L) if not l.startswith("#") and l.count(" | ") == 4), ch))
+@ctl("clones", "the scratch root pointed at an empty directory")
+def k_clones():
+    (W / "empty_scratch").mkdir()
+    control("clones", "clones", k_clones.plant, "clones the expected-values block names, present [] ", vals_change=paths(lambda v: {"scratch": str(W / "empty_scratch")}))
 # ---- leftovers: one planted process, stopped by its pid
 PROC = []
 def start(): PROC.append(subprocess.Popen(["bash", "-c", f"exec -a 'sl1-control-sleep {REPO}' sleep 300"], cwd=W))
-try:
-    control("leftovers_process", "leftovers", "a process started after the baseline, its argv naming the repository; stopped by its pid after the run", "sl1-control-sleep", before_plant=start)
-finally:
-    for p_ in PROC: os.kill(p_.pid, signal.SIGTERM); p_.wait(); rows[-1] = rows[-1][:3] + (rows[-1][3] + f" (pid {p_.pid}, stopped: rc {p_.returncode})",) + rows[-1][4:]
-TU = W / "transient_planted"; TU.mkdir(); (TU / "gate-sl1_control.service").write_text("# planted\n")
-control("leftovers_unit", "leftovers", "a gate-* unit file in a copy of the transient-unit directory", "gate-sl1_control.service",
-        vals_change=paths(lambda v: {"transient": str(TU)}))
-# ---- the jobs: the close directory's last read moved a day back, so the 2026-12-17 jobs are read again
-def back_a_day(d):
-    (d / "nightly_20261217.txt").rename(d / "nightly_20261216.txt"); (d / "health_job_20261217.txt").rename(d / "health_job_20261216.txt")
-control("nightly_collection", "nightly", "the expected-nightly file's collection count changed (last read moved to 2026-12-16)", "collection line",
-        setup=back_a_day, close_edit=lambda d: sub(d / "expected_nightly_20261217.md", "collected 3840 items", "collected 3841 items"))
-def ids_edit(d):
-    f = d / "collected_ids_12ao_close.txt"; L = f.read_text().split("\n"); L[0] = L[0] + "_planted"; f.write_text("\n".join(L))
-control("nightly_ids", "nightly", "one id of collected_ids_12ao_close.txt changed (one only-nightly, one only-ref)", "only-nightly / only-ref", setup=back_a_day, close_edit=ids_edit)
-NL = W / "nightly_logs"; NL.mkdir()
-for x in ("nightly_test_20261217.log", "nightly_durations_20261217.txt"): shutil.copy2(REPO / "logs" / x, NL / x)
-sub(NL / "nightly_test_20261217.log", "pytest exit code: 0", "pytest exit code: 1")
-control("nightly_exit", "nightly", "a copy of the 2026-12-17 log with its exit line changed", "exit-code line",
-        setup=back_a_day, vals_change=paths(lambda v: {"nightly_logs": str(NL)}))
-control("nightly_tree", "nightly", "the close's engine HEAD named as 12f9437, an older engine tree (last read moved back)", "engine tree of the HEAD it ran on",
-        setup=back_a_day, close_edit=lambda d: (sub(d / "diff_engine_since_12f9437.txt", "HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032", "HEAD " + git("rev-parse", "12f9437", cwd=REPO).strip())))
-HL = W / "health_logs"; HL.mkdir(); shutil.copy2(Path.home() / "logs" / "ollama_health_20261217.log", HL / "ollama_health_20261217.log")
-sub(HL / "ollama_health_20261217.log", "Mode: light", "Mode: full")
-control("health_mode", "health", "a copy of the 2026-12-17 health log with its mode line changed", "mode",
-        setup=back_a_day, vals_change=paths(lambda v: {"health_logs": str(HL)}))
-HL2 = W / "health_logs_fail"; HL2.mkdir(); shutil.copy2(Path.home() / "logs" / "ollama_health_20261217.log", HL2 / "ollama_health_20261217.log")
-(HL2 / "ollama_health_20261217.log").open("a").write("qwen3:8b FAIL planted\n")
-control("health_fail", "health", "a FAIL line appended to a copy of the 2026-12-17 health log", "FAIL",
-        setup=back_a_day, vals_change=paths(lambda v: {"health_logs": str(HL2)}))
+@ctl("leftovers", "a process started after the baseline, its argv naming the repository; stopped by its pid after the run")
+def k_leftovers_process():
+    try:
+        control("leftovers_process", "leftovers", k_leftovers_process.plant, "sl1-control-sleep", before_plant=start)
+    finally:
+        for p_ in PROC:
+            os.kill(p_.pid, signal.SIGTERM); p_.wait()
+            if rows and rows[-1][2] == "leftovers_process": rows[-1] = rows[-1][:3] + (rows[-1][3] + f" (pid {p_.pid}, stopped: rc {p_.returncode})",) + rows[-1][4:]
+@ctl("leftovers", "a gate-* unit file in a copy of the transient-unit directory")
+def k_leftovers_unit():
+    TU = W / "transient_planted"; TU.mkdir(); (TU / "gate-sl1_control.service").write_text("# planted\n")
+    control("leftovers_unit", "leftovers", k_leftovers_unit.plant, "gate-sl1_control.service", vals_change=paths(lambda v: {"transient": str(TU)}))
+# ---- the jobs: the fixture's last read of each kind moved one read back (C3), so the script reads that day again
+def ref_file(d, pat): return sorted(d.glob(pat))[-1]
+@ctl("nightly", "the expected-nightly file's collection count changed by one (the last nightly read moved one read back)")
+def k_nightly_collection():
+    def plant(d):
+        f = ref_file(d, "expected_nightly_*.md")
+        edit_line(d, f.name, lambda L: first(L, r"^\| Collection line \| "), lambda l: re.sub(r"`([^`\d]*)(\d+)", lambda m: f"`{m.group(1)}{int(m.group(2)) + 1}", l, count=1))
+    control("nightly_collection", "nightly", k_nightly_collection.plant, f"expected {again_iso('nightly')} collection line ", setup=day_setup, close_edit=plant)
+@ctl("nightly", "one id of the collected-ids reference changed (one only-nightly, one only-ref)")
+def k_nightly_ids():
+    def plant(d): f = ref_file(d, "collected_ids_*.txt"); edit_line(d, f.name, lambda L: 0, lambda l: l + "_planted")
+    control("nightly_ids", "nightly", k_nightly_ids.plant + f" ({ref_file(CLOSE, 'collected_ids_*.txt').name})", f"expected {again_iso('nightly')} ids against ", setup=day_setup, close_edit=plant)
+@ctl("nightly", "a copy of the re-read day's nightly log with its exit-code line changed")
+def k_nightly_exit():
+    d0 = again_day("nightly"); NL = W / "nightly_logs"; NL.mkdir(); src = REPO / P["nightly_logs"]
+    for x in (f"nightly_test_{d0}.log", f"nightly_durations_{d0}.txt"): shutil.copy2(src / x, NL / x)
+    f = NL / f"nightly_test_{d0}.log"; L = lines_of(f); k = max(i for i, l in enumerate(L) if l.strip())
+    L[k] = re.sub(r"(\d+)(\s*)$", lambda m: f"{int(m.group(1)) + 1}{m.group(2)}", L[k]); f.write_text("\n".join(L), encoding="utf-8"); c2(src / f.name, f, changed=[k])
+    control("nightly_exit", "nightly", k_nightly_exit.plant + f" ({d0})", f"expected {again_iso('nightly')} exit-code line last ", setup=day_setup, vals_change=paths(lambda v: {"nightly_logs": str(NL)}))
+@ctl("nightly", "the close's engine HEAD named as a commit whose engine tree differs, found from the close directory's own diff files (last read moved back)")
+def k_nightly_tree():
+    ef = sorted(CLOSE.glob("diff_engine_since_*.txt"))[0]; base = re.search(r"HEAD ([0-9a-f]{40})", lines_of(ef)[0]).group(1)
+    revs = [m.group(1) for f in sorted(CLOSE.glob("diff_*since_*.txt")) if (m := re.match(r"# git diff --stat (\S+) HEAD", lines_of(f)[0]))]
+    other = next((git("rev-parse", r_, cwd=REPO).strip() for r_ in revs if subprocess.run(["git", "-C", str(REPO), "diff", "--quiet", r_, base, "--", *ENGINE_PATHS]).returncode == 1), None)
+    if not other: raise AssertionError("no commit named by the close directory's diff files has an engine tree other than the close's")
+    control("nightly_tree", "nightly", k_nightly_tree.plant + f" ({other[:7]})", f"expected {again_iso('nightly')} engine tree of the HEAD it ran on ", setup=day_setup,
+            close_edit=lambda d: edit_line(d, ef.name, lambda L: 0, lambda l: l.replace(f"HEAD {base}", f"HEAD {other}")))
+def health_copy(name, change, inserted=False):
+    d0 = again_day("health_job"); HL = W / name; HL.mkdir(); src = Path(P["health_logs"]).expanduser() / f"ollama_health_{d0}.log"; f = HL / src.name; shutil.copy2(src, f)
+    L = lines_of(f)
+    if inserted: k = len(L) - 1 if L[-1] == "" else len(L); L.insert(k, change); f.write_text("\n".join(L), encoding="utf-8"); c2(src, f, inserted=(k, 1))
+    else: k = first(L, r"^Mode: \w+"); L[k] = change(L[k]); f.write_text("\n".join(L), encoding="utf-8"); c2(src, f, changed=[k])
+    return HL
+@ctl("health", "a copy of the re-read day's health log with its mode line changed to the other mode")
+def k_health_mode():
+    HL = health_copy("health_logs", lambda l: re.sub(r"^Mode: (\w+)", lambda m: "Mode: " + ("full" if m.group(1) == "light" else "light"), l))
+    D = again_iso("health_job")
+    control("health_mode", "health", k_health_mode.plant, f"expected {D} mode (by UTC day, R870(b) C) ", setup=day_setup, vals_change=paths(lambda v: {"health_logs": str(HL)}))
+@ctl("health", "a FAIL line added to a copy of the re-read day's health log")
+def k_health_fail():
+    HL = health_copy("health_logs_fail", "planted FAIL line", inserted=True); D = again_iso("health_job")
+    control("health_fail", "health", k_health_fail.plant, f"expected {D} FAIL / TIMEOUT / ALERT lines 0 ", setup=day_setup, vals_change=paths(lambda v: {"health_logs": str(HL)}))
 # ---- R871(b)(i): the primer.md classing, on a claude-config clone (a scratch repository built for it, never the real one)
 def custom(name, check, plant, fn):
     global n; n += 1
     ok, line, base = fn()
     rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))
 def cc_classing():
+    ll, first_plus = lane_file()
     cc3 = clone("cc_primer_classing", C); pr3 = cc3 / "primer.md"; P3 = pr3.read_text(encoding="utf-8").split("\n")
     lane = {l[1:] for l in ll.read_text(encoding="utf-8").split("\n") if l[:1] in "+-" and len(l) > 1}
     k = next(i for i, l in enumerate(P3) if l.strip() and l not in lane); P3[k] = P3[k] + " planted-by-another-lane"; pr3.write_text("\n".join(P3), encoding="utf-8")
@@ -395,64 +567,112 @@
     dl = [l for l in out.splitlines() if l.startswith("DIFF claude_config |") and "lane lines" in l]
     ok = bool(ra) and not a_this and b_this and bool(dl)
     line = f"A {A}: reading {'yes' if ra else 'no'}, classed this lane's {a_this}; B {Bc}: classed this lane's {b_this}; lane-line DIFF {'yes' if dl else 'no'}" + (f" | {ra[0][:150]}" if ra else "")
-    return ok, line, f"baseline rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
-custom("cc_primer_classing", "claude_config", "two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i))", cc_classing)
+    bl = [l for l in out0.splitlines() if l.startswith(("DIFF claude_config |", "READING claude_config |"))]
+    return ok, line, f"baseline rc {rc0}: " + (" // ".join(bl) if bl else (out0.strip().splitlines()[-1] if out0.strip() else ""))
+@ctl("claude_config", "two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i))")
+def k_cc_primer_classing(): custom("cc_primer_classing", "claude_config", k_cc_primer_classing.plant, cc_classing)
 # ---- R871(b)(ii): the Ollama tag set, against a GET-only stub in this process (127.0.0.1, an ephemeral port), never the real server
 import http.server, threading
-RD = (CLOSE / "ollama_reads.txt").read_text(encoding="utf-8").split("\n"); rd = lambda ep: json.loads(RD[RD.index(next(l for l in RD if l.endswith(ep))) + 1])
-LANE_TAGS = rd("/api/tags"); VERSION = rd("/api/version")
-def stub(models):
+def reads(): RD = lines_of(CLOSE / "ollama_reads.txt"); return lambda ep: json.loads(RD[RD.index(next(l for l in RD if l.endswith(ep))) + 1])
+def stub(models, version):
     class H(http.server.BaseHTTPRequestHandler):
         def do_GET(self):
-            body = {"/api/tags": {"models": [{"name": k, "digest": v} for k, v in models.items()]}, "/api/version": VERSION, "/api/ps": {"models": []}}.get(self.path)
+            body = {"/api/tags": {"models": [{"name": k, "digest": v} for k, v in models.items()]}, "/api/version": version, "/api/ps": {"models": []}}.get(self.path)
             self.send_response(200 if body is not None else 404); self.end_headers(); self.wfile.write(json.dumps(body or {}).encode())
         def log_message(self, *x): pass
     srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start(); return srv
 def ollama_tags():
+    rd = reads(); LANE_TAGS = rd("/api/tags"); VERSION = rd("/api/version")
     extra = {f"planted-extra-{i:02d}:latest": f"{i:064x}" for i in range(15)}
-    s1 = stub({**LANE_TAGS, **extra}); h1 = f"http://127.0.0.1:{s1.server_address[1]}"
+    s1 = stub({**LANE_TAGS, **extra}, VERSION); h1 = f"http://127.0.0.1:{s1.server_address[1]}"
     rc0, out0, _ = run("ollama_tags_base", "ollama", fixture("ollama_tags_base"), values("ollama_tags_base"))
     rc, out, rec = run("ollama_tags", "ollama", fixture("ollama_tags"), values("ollama_tags", lambda v: v.update({"paths": {"ollama_host": h1}})))
     s1.shutdown(); s1.server_close()
     tagline = [l for l in out.splitlines() if l.startswith(("READING ollama", "DIFF ollama")) and "planted-extra" in l]
     names = sorted(LANE_TAGS); m_changed, m_gone = names[0], names[1]
     bad = {k: v for k, v in LANE_TAGS.items() if k != m_gone}; bad[m_changed] = "0" * 64
-    s2 = stub({**bad, **extra}); h2 = f"http://127.0.0.1:{s2.server_address[1]}"
+    s2 = stub({**bad, **extra}, VERSION); h2 = f"http://127.0.0.1:{s2.server_address[1]}"
     rc2, out2, _ = run("ollama_tags_bad", "ollama", fixture("ollama_tags_bad"), values("ollama_tags_bad", lambda v: v.update({"paths": {"ollama_host": h2}})))
     s2.shutdown(); s2.server_close()
     d1 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_changed} ")]
     d2 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_gone} ") and l.endswith("found None")]
     ok = not tagline and bool(d1) and bool(d2)
-    line = (f"(a) {len(LANE_TAGS)} lane models + 15 other tags: lines naming the tag set {len(tagline)}" + (f" ({tagline[0][:90]}…)" if tagline else "")
+    line = (f"(a) {len(LANE_TAGS)} lane models + {len(extra)} other tags: lines naming the tag set {len(tagline)}" + (f" ({tagline[0][:90]}…)" if tagline else "")
             + f"; (b) {m_changed} digest changed: {'DIFF' if d1 else 'none'}; {m_gone} removed: {'DIFF, found None' if d2 else 'none'}")
-    return ok, line, f"baseline (the real server) rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
-custom("ollama_tags", "ollama", "a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii))", ollama_tags)
+    bl = [l for l in out0.splitlines() if l.startswith(("DIFF ollama |", "READING ollama |"))]
+    return ok, line, f"baseline (the real server) rc {rc0}: " + (" // ".join(bl) if bl else (out0.strip().splitlines()[-1] if out0.strip() else ""))
+@ctl("ollama", "a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii))")
+def k_ollama_tags(): custom("ollama_tags", "ollama", k_ollama_tags.plant, ollama_tags)
 # ---- Ollama, host, readings
-control("ollama_digest", "ollama", "one digest in ollama_reads.txt changed", "digest", close_edit=lambda d: sub(d / "ollama_reads.txt", "a418f583", "00000000"))
-control("ollama_version", "ollama", "the version in ollama_reads.txt changed", "version", close_edit=lambda d: sub(d / "ollama_reads.txt", '{"version": "0.21.0"}', '{"version": "0.0.0"}'))
-control("ollama_nrestarts", "ollama", "NRestarts in host_state_close.txt changed", "NRestarts", close_edit=lambda d: sub(d / "host_state_close.txt", "\nNRestarts=0\n", "\nNRestarts=9\n"))
-control("host_uname", "host", "the kernel release in host_state_close.txt changed", "uname -r", close_edit=lambda d: sub(d / "host_state_close.txt", "uname -r: ", "uname -r: planted-"))
-control("crontab", "crontab", "the health job's crontab line in host_state_close.txt changed", "crontab line", close_edit=lambda d: sub(d / "host_state_close.txt", "0 7 * * * /bin/bash", "5 7 * * * /bin/bash"))
+def json_line(ep, change):
+    def ed(d):
+        edit_line(d, "ollama_reads.txt", lambda L: L.index(next(l for l in L if l.endswith(ep))) + 1, lambda l: json.dumps(change(json.loads(l))))
+    return ed
+@ctl("ollama", "one digest in ollama_reads.txt changed")
+def k_ollama_digest():
+    nm = sorted(reads()("/api/tags"))[0]
+    control("ollama_digest", "ollama", k_ollama_digest.plant + f" ({nm})", f"expected digest {nm} ", close_edit=json_line("/api/tags", lambda j: {**j, nm: zero8(j[nm])}))
+@ctl("ollama", "the version in ollama_reads.txt changed")
+def k_ollama_version():
+    nv = reads()("/api/version")["version"] + "-planted"
+    control("ollama_version", "ollama", k_ollama_version.plant, f"expected version {nv!r} ", close_edit=json_line("/api/version", lambda j: {**j, "version": nv}))
+@ctl("ollama", "NRestarts in host_state_close.txt changed by one")
+def k_ollama_nrestarts():
+    nr = int(re.search(r"^NRestarts=(\d+)", (CLOSE / "host_state_close.txt").read_text(), re.M).group(1)) + 1
+    control("ollama_nrestarts", "ollama", k_ollama_nrestarts.plant, f"expected NRestarts '{nr}' ", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"^NRestarts=\d+$"), lambda l: f"NRestarts={nr}"))
+@ctl("host", "the kernel release in host_state_close.txt changed")
+def k_host_uname(): control("host_uname", "host", k_host_uname.plant, "expected uname -r 'planted-", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"^uname -r: "), lambda l: l.replace("uname -r: ", "uname -r: planted-", 1)))
+@ctl("crontab", "the health job's crontab line in host_state_close.txt changed (its minute field moved by one)")
+def k_crontab():
+    def ch(l):
+        i = l.index("health job crontab line: ") + len("health job crontab line: "); f = l[i:].split(" ", 1); return l[:i] + str((int(f[0]) + 1) % 60) + " " + f[1]
+    control("crontab", "crontab", k_crontab.plant, "expected the health job's crontab line ", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"health job crontab line: \d+ "), ch))
 TR = W / "transient"; TR.mkdir()
-control("temp_root", "temp_root", "temp_root_close.txt lists another directory (a reading: printed as changed)", "was ['pytest-1']", kind="READING",
-        close_edit=lambda d: Path(d / "temp_root_close.txt").write_text("# planted\ndrwx------ 1 u u 1 2026-01-01 00:00:00 +0000 pytest-1\n"))
+@ctl("temp_root", "temp_root_close.txt with one directory's name changed (a reading: printed as changed)")
+def k_temp_root():
+    def ch(l): m = re.search(r" (pytest-\w+)(?: ->|$)", l); return l[:m.start(1)] + "pytest-planted" + l[m.end(1):]
+    control("temp_root", "temp_root", k_temp_root.plant, "pytest-planted", kind="READING",
+            close_edit=lambda d: edit_line(d, "temp_root_close.txt", lambda L: first(L, r" (pytest-\w+)(?: ->|$)"), ch))
 # ---- record-only checks: no expected value exists; the control is that each writes its record line
-for chk in ("scratch_listing", "snapshot_timer"):
-    n += 1; rc, out, rec = run(f"record_{chk}", chk, fixture(f"record_{chk}"), values(f"record_{chk}"))
+def record_only(chk):
+    global n; n += 1; rc, out, rec = run(f"record_{chk}", chk, fixture(f"record_{chk}"), values(f"record_{chk}"))
     line = next((l for l in Path(rec).read_text().splitlines() if l.startswith(f"RECORD {chk} |")), "")
     shown = line.split(": [")[0] + (" (the names in the record only: another lane's entry is counted, not named)" if ": [" in line else "")
     rows.append((n, chk, f"record_{chk}", "none: a record-only reading (no expected value to plant)", shown[:200], f"rc {rc}", "RECORD" if line and rc == 0 else "UNPROVEN"))
+@ctl("scratch_listing", "none: a record-only reading (no expected value to plant)")
+def k_record_scratch_listing(): record_only("scratch_listing")
+@ctl("snapshot_timer", "none: a record-only reading (no expected value to plant)")
+def k_record_snapshot_timer(): record_only("snapshot_timer")
 # ---- exit codes, the exception, the record's place
-n += 1; (W / "exit2").mkdir(); rc, out, _ = run("exit2", "plan", CLOSE, W / "no_such_values.json"); rows.append((n, "(exit 2)", "exit2", "--values names a missing file", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and "--values" in out and "missing" in out else "UNPROVEN"))
-n += 1; rc, out, _ = run("exit2_record", "plan", CLOSE, values("exit2_record"), record=Path("/tmp/sl1_control_record_outside.txt"))
-rows.append((n, "(exit 2)", "exit2_record", "--record outside ~/scratch", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and not Path("/tmp/sl1_control_record_outside.txt").exists() else "UNPROVEN"))
-n += 1; rc, out, rec = run("exit3", "plan", fixture("exit3"), values("exit3"), env={"SL1_CONTROLS": "1", "SL1_CONTROL_CRASH": "plan"})
-tb = "Traceback" in Path(rec).read_text(); rows.append((n, "(exit 3)", "exit3", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan", out.strip().splitlines()[-1], f"rc {rc}; traceback in the record {tb}", "PASS" if rc == 3 and tb and "CRASH" in out else "UNPROVEN"))
-n += 1; rc, out, rec = run("exit3_one_flag", "plan", fixture("exit3_one_flag"), values("exit3_one_flag"), env={"SL1_CONTROL_CRASH": "plan"})
-rows.append((n, "(exit 3)", "exit3_one_flag", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash", out.strip().splitlines()[-1], f"rc {rc}", "PASS" if rc != 3 else "UNPROVEN"))
-n += 1; rc, out, rec = run("excused", "codebook_spec", fixture("excused", lambda d: sub(d / "codebook_spec_sha256.txt", "89dbfa91", "00000000")),
-                           values("excused", lambda v: v.update({"exceptions": [{"check": "codebook_spec", "reason": "control: an excused difference"}]})))
-rows.append((n, "(exceptions)", "excused", "the codebook_spec plant, excused in the values file", next((l for l in out.splitlines() if l.startswith("EXCUSED")), out.strip()), f"rc {rc}",
-             "PASS" if rc == 0 and out.startswith("EXCUSED codebook_spec") else "UNPROVEN"))
+@ctl("(exit 2)", "--values names a missing file")
+def k_exit2():
+    global n; n += 1; (W / "exit2").mkdir(); rc, out, _ = run("exit2", "plan", CLOSE, W / "no_such_values.json")
+    rows.append((n, "(exit 2)", "exit2", "--values names a missing file", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and "--values" in out and "missing" in out else "UNPROVEN"))
+@ctl("(exit 2)", "--record outside ~/scratch")
+def k_exit2_record():
+    global n; n += 1; rc, out, _ = run("exit2_record", "plan", CLOSE, values("exit2_record"), record=Path("/tmp/sl1_control_record_outside.txt"))
+    rows.append((n, "(exit 2)", "exit2_record", "--record outside ~/scratch", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and not Path("/tmp/sl1_control_record_outside.txt").exists() else "UNPROVEN"))
+@ctl("(exit 3)", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan")
+def k_exit3():
+    global n; n += 1; rc, out, rec = run("exit3", "plan", fixture("exit3"), values("exit3"), env={"SL1_CONTROLS": "1", "SL1_CONTROL_CRASH": "plan"})
+    tb = "Traceback" in Path(rec).read_text(); rows.append((n, "(exit 3)", "exit3", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan", out.strip().splitlines()[-1], f"rc {rc}; traceback in the record {tb}", "PASS" if rc == 3 and tb and "CRASH" in out else "UNPROVEN"))
+@ctl("(exit 3)", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash")
+def k_exit3_one_flag():
+    global n; n += 1; rc, out, rec = run("exit3_one_flag", "plan", fixture("exit3_one_flag"), values("exit3_one_flag"), env={"SL1_CONTROL_CRASH": "plan"})
+    rows.append((n, "(exit 3)", "exit3_one_flag", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash", out.strip().splitlines()[-1], f"rc {rc}", "PASS" if rc != 3 else "UNPROVEN"))
+@ctl("(exceptions)", "the codebook_spec plant, excused in the values file")
+def k_excused():
+    global n; n += 1; rc, out, rec = run("excused", "codebook_spec", fixture("excused", codebook_plant),
+                                       values("excused", lambda v: v.update({"exceptions": [{"check": "codebook_spec", "reason": "control: an excused difference"}]})))
+    rows.append((n, "(exceptions)", "excused", "the codebook_spec plant, excused in the values file", next((l for l in out.splitlines() if l.startswith("EXCUSED")), out.strip()), f"rc {rc}",
+                 "PASS" if rc == 0 and out.startswith("EXCUSED codebook_spec") else "UNPROVEN"))
+OLD = [k_values_ruling, k_values_band, k_values_block, k_repo_head, k_repo_untracked, k_repo_engine_commit, k_cc_lane_line, k_cc_row_gone, k_plan_line, k_rules_ids,
+       k_regen_gloss, k_diffs, k_codebook_spec, k_fingerprint, k_dbchecks, k_pins, k_retention, k_probe_scratch, k_stage, k_held_files, k_clones,
+       k_leftovers_process, k_leftovers_unit, k_nightly_collection, k_nightly_ids, k_nightly_exit, k_nightly_tree, k_health_mode, k_health_fail,
+       k_cc_primer_classing, k_ollama_tags, k_ollama_digest, k_ollama_version, k_ollama_nrestarts, k_host_uname, k_crontab, k_temp_root,
+       k_record_scratch_listing, k_record_snapshot_timer, k_exit2, k_exit2_record, k_exit3, k_exit3_one_flag, k_excused]
+if a.part in ("all", "old"):
+    for k in OLD: guarded(k)
 # ---- the new controls (12aq-SL1FIX 3a), then the "never" scan of the script and of checklib.py beside it, and the table
-new_controls(); finish()
+if a.part in ("all", "new"): new_controls()
+finish()
```

## The runs (step 4)

Each run was made from the repository root with the tree clean, `--script` the repository's `sl1_check.py`, a fresh empty `--work` under `~/scratch/12aq-ctrl/`, and both provider key names removed (`helpers/run_part.sh`). The two hashes of I2 were printed before and after each run.

**4a_r1, the forty-four.** The values file was written for this run from `sl1_values_12aq_open.json` (E1):
- `expected_head` is the item-0 commit, `4dcc97e`;
- `expected_parent` is `79e69bc`;
- the ruling is `12ap_close/r877.txt` with its hash;
- the block is 275, with `block275.json`'s metadata;
- the band is 1014 to 1238, with no exception.

```
# run 4a_r1 start 2026-12-19T23:12:46Z; HEAD 4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2; status lines 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1  docs/session-reports/tools/checklib.py
035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c  /home/ankitsarin/scratch/12aq-ctrl/sl1_check_controls.py
command: python3 -I -B ~/scratch/12aq-ctrl/sl1_check_controls.py --script docs/session-reports/tools/sl1_check.py --values /home/ankitsarin/scratch/12aq-ctrl/values_4a.json --close-dir docs/session-reports/session-12/12ap_close --work /home/ankitsarin/scratch/12aq-ctrl/work_4a_r1 --part old 
# run 4a_r1 end 2026-12-19T23:13:02Z; exit 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1  docs/session-reports/tools/checklib.py
status lines 0
```

**4b_r1, the six.** As 12aq-SL1FIX's 3d ran them (R6), with that run's values file given today's HEAD and parent:

```
# run 4b_r1 start 2026-12-19T23:13:18Z; HEAD 4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2; status lines 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1  docs/session-reports/tools/checklib.py
035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c  /home/ankitsarin/scratch/12aq-ctrl/sl1_check_controls.py
command: python3 -I -B ~/scratch/12aq-ctrl/sl1_check_controls.py --script docs/session-reports/tools/sl1_check.py --values /home/ankitsarin/scratch/12aq-ctrl/values_4b.json --close-dir docs/session-reports/session-12/12ao_close --work /home/ankitsarin/scratch/12aq-ctrl/work_4b_r1 --part new --nightly-ref docs/session-reports/session-12/12ap_close
# run 4b_r1 end 2026-12-19T23:13:21Z; exit 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1  docs/session-reports/tools/checklib.py
status lines 0
```

The totals, from `controls_12aq_ctrl.txt`:

```
controls 50: the forty-four (4a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six (4b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0 and 0; each part run once, so no earlier run's UNPROVEN row
```

- **I2 held:** both hashes were equal before and after each run, and the tree was clean before and after.
- **I3 held:** no row was UNPROVEN, so 4c had nothing to read or repair.
- **E2 held:** 42 PASS and 2 RECORD of the forty-four, and 6 PASS of the six, as R7 and R6 have them.

## Findings

1. **The stop (R882(a)).** "a negative control that does not find what was planted leaves its check unproven, and nothing was committed on it." The fault was in CC's literal scan: a pattern's word boundary beside an underscore. R882(c)(vi) carries it to step 2 of R878(b) as the fourteenth fault in a check's own mechanics since 2026-10-30.
2. **The inventory helper had the same boundary.** `inventory.py`'s close/open kind is `\b12[a-z]{1,2}_(close|open)\b`, so it did not list `12ao_close` as that kind either. It listed it under "file name", as part of `collected_ids_12ao_close.txt` (359, 360). The scan's negative control used step 2's literals, so it still named `12ao_close` and caught the fault. The inventory's kinds are left as run: `inventory_exact.py` imports them, so the two cannot differ.
3. **R4 does not list everything step 2 found** (the "found and not listed" list above). The most notable entries are 1221 and `12v_U37R/requests_index.json`. A literal R4 does not list is a finding about R4, not a stop.
4. **HEAD's loose wants.** Eleven of HEAD's wants could be held by another line of their check, so a planted run could have passed on a line it did not plant: "HEAD", "plan", "sha256", "sha256 / bytes / lines", "digest", "mode", "FAIL", "collection line", "only-nightly / only-ref", "exit-code line" and "engine tree of the HEAD it ran on". Each re-based want names its own planted line (C4).
5. **claude-config was one commit past 61cea96 at step 0.** It was at `75d2275`, another lane's change to `primer.md` (+3 / −1), and this lane's lane lines were still one run at `primer.md:43`. That is acceptable under R663(b) (R882(c)(v)).
6. **E1 held.** `~/scratch/12aq-open/` held `block275.json` and `sl1_values_12aq_open.json`, and `~/scratch/12aq-sl1fix/` held `values_3b.json`. **E3 held:** no control needed a change to what it plants or proves.

## Departures

1. **The selection argument** is `--part all|old|new` (C7, "CC's choice, stated"). `--part new` keeps the meaning 12aq-SL1FIX gave it.
2. **`regen_gloss` keeps the label `Gloss (CC's`,** which `sl1_check.py` does not read by. It is kept so the control plants what it always planted (C5). Accepted by R882(c)(i).
3. **The table numbers the six by their names' prefixes** (N1–N4, L1, L2), as `controls_12aq_sl1fix.txt` numbers them. The run printed them 1–6 within `--part new`. Every other field is the run's own line, and `helpers/build_table.py` builds the table from the runs' outputs.
4. **The inventory's control column was approximate at the stop** and is exact here (R882(c)(iii)). The first draft of `inventory_exact.py` mapped a literal on a line holding two statements (`n += 1; … run("excused", …)`) to the next control. It was corrected before its output was used: among the statements on a line, the one naming a control now wins. Its output above is the corrected run's.
5. **Two plants changed form under C2 and C3, not in what they prove.**
   - `temp_root` used to replace `temp_root_close.txt` with one made-up line. It now changes one directory's name in the close's own file to `pytest-planted`. It still proves that a changed listing reads as changed.
   - `health_fail` used to append "qwen3:8b FAIL planted". It now inserts "planted FAIL line" as the log's last line. It still proves that a FAIL line counts.
6. **The corrected scan is a byte copy** of the stop report's reading, `literal_scan_reading_boundary.py` (`4e0164bc…`), under a new name, `literal_scan_r882.py`. Its diff against the scan of record is the one line R882(b) names.
7. **The R882 extractor's first run wrote nothing.** `helpers/paste_extract_r882.py` raised at `os.makedirs("")` on a relative output path, before its one write. The file was absent before the second run, which gave an absolute path and wrote `r882.txt` once, at the architect's hash. It is a writer, not a check; recorded as a reading.
8. **A stray `sed` against /dev/null** rode in the item-0 ledger command line. It wrote nothing. A reading (R656(d), R882(c)(iv)).

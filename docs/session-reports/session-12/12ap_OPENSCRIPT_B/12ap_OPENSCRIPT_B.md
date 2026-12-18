# 12ap-OPENSCRIPT-B — SL1's script built and controlled (R870); not adopted

This read-out records what was built: one new script, its controls and a values-file template, all in `docs/session-reports/tools/`. Nothing existing in that directory changed. The script was built to the contract of `12ap_OPENSCRIPT_A/12ap_OPENSCRIPT_A.md` §2e as R870(b) rules it. Every check was proved by a negative control before one reading run on the box.

The script is **not adopted**. Until a ruling adopts it, opens and closeouts are made by their forms, and `session_open_check.py` stays in force, unchanged (R870(c)). The reading run validates nothing (R870(c)); validation is R870(b) J's, later.

## What was built

| File | sha256 | What it is |
| --- | --- | --- |
| `sl1_check.py` | `ad947279b62f158f39c16e5a0f82eeab926ee1aab43f00d056f9c0c8cc048a85` | the script |
| `sl1_check_controls.py` | `11ac7e01d55b64fdeaa1c40a67de65a8613d1e3cf60313c15dfe1b9054fc0965` | its negative controls and the "never" scan |
| `sl1_values_template.json` | `370975bf5269eadfb40778b36af0da753137e4060c7636b85d0dd00211464523` | the values file's keys |

**Usage:**

```
sl1_check.py --repo <checkout> --close-dir <last close directory> --values <values.json> --record <path under ~/scratch> [--only a,b,...]
```

**Inputs (R870(b) I, H).**
- `--close-dir` is named on the command line and never found by guessing. Before any check, the script refuses a close directory that lacks one of the sixteen files it reads. It also refuses one that holds other than one `lane_line_*.txt`.
- `--values` carries the five values only a brief can give: the expected HEAD and parent, the ruling file and its hash, the block's metadata, the band of record, and the exceptions.
- `--record` must lie under `~/scratch`. The full record goes there and nowhere else.
- Every other expected value is read from a committed file of the close directory or the repository (R742(b)).

**The 25 checks.** They cover each SCRIPT step of 12ap-OPENSCRIPT-A §2a's table, and the kept mechanical checks of R870(b) G.

| Check | What it reads or compares |
| --- | --- |
| `values` | the ruling file's hash; the band against `band_computation.txt`; the block by `transcribe_ruling.py --check-plan` once the plan holds it |
| `repo_state` | HEAD and parent; `cat-file -e`; clean; level with `origin/main` as fetched; one worktree; the engine tree unchanged since the close's HEAD |
| `claude_config` | level; clean but for added ledger rows; the close's ledger commit found by its row; this lane's rows all present; each later commit classed by lane, in the record; the lane lines by content |
| `plan` | the working file equal to HEAD's blob; the last line against the last block's ruling |
| `rules_files` | the Generator and Id-list hashes in STANDING_RULES.md's header; the three files equal to HEAD's blobs |
| `regeneration` | the command of record into scratch. Only the Plan blob line differs; the Selection line's clause count and "Named by" appends are readings; anything else is a difference |
| `diffs` | the close's three diff files against `git diff --stat` now (paths, counts and summary; the graph bars' width is the terminal's) |
| `codebook_spec` | the codebook and spec hashes |
| `fingerprint` | `db_fingerprint --compare` against the record `fingerprint_close.txt` names |
| `dbchecks` | `12f_repro/dbchecks.py`'s output byte-equal to the close's file |
| `pins` | `12l_U04/pin_tuples.py`'s output byte-equal to the close's file |
| `retention` | every never-opened copy by file sha256 |
| `probe_scratch` | the 12v requests and responses by hash |
| `stage` | the stage directory's entries |
| `held_files` | sha256, bytes and lines where each file lies, nothing of its content in output |
| `clones` | the clones the last expected-values block names, present, tested from outside |
| `leftovers` | this lane's processes by argv, other than this run's ancestors and descendants; `gate-*` transient units; tmux and `run-*` counts in the record |
| `nightly` | each nightly after the close's last read, against the governing expected file. Lines, durations, ids 0 / 0 (R655(b)), the Ollama journal window, the engine tree of the HEAD it ran on (reflog), and the lock's mtime |
| `health` | each health job after the last read: the mode by UTC day (light Monday to Saturday, full on Sunday), FAIL / TIMEOUT / ALERT lines, model loads in a light check's window; a missing lane model is printed whole |
| `ollama` | the version and digests, GET only; NRestarts; tags, residency, service start and MainPID as readings |
| `host` | the four band values; earlyoom kill lines; the boot id and the NV_ERR_NO_MEMORY count as readings |
| `temp_root` | a reading |
| `scratch_listing` | the record only |
| `crontab` | the health job's line |
| `snapshot_timer` | the record only, by `systemctl show` |

The gate is not run (G).

**Output.**
- One `DIFF` line per difference, giving the check, the expected value, its source and the value found.
- An `EXCUSED` line for a difference in a check the values file excuses; it is not counted.
- A `READING` line only when a reading changed from the close directory's, with both values.
- Then one `SUMMARY` line.

**Exit codes:** 0 nothing differs; 1 differences; 2 an input missing or refused; 3 a crash, the traceback in the record.

**Never.** The script makes no git write of any kind (every git command is a read under `GIT_OPTIONAL_LOCKS=0`; the brief fetches). It connects to the live database only through the fingerprint instrument and the database checks of record, both `mode=ro`. It sends no Ollama request but GET `/api/version`, `/api/tags` and `/api/ps`. It also never:
- writes outside the record and beside it under `~/scratch`;
- deletes anything;
- opens a file of another lane (the health job's script and the lane-model list are the dgx-infra lane's and are not read);
- opens a held file for content;
- takes a lock;
- runs sudo, or systemctl other than `show`.

## The controls (2b, 2c)

`sl1_check_controls.py` runs from the repository root. It makes every fixture under its `--work` directory in `~/scratch/12ap-openscript-b/`: copies of the close directory, local clones of the repository and of claude-config, copies of logs, the probe index and the fingerprint record. Git runs only inside those clones.

For each check it runs a baseline on an unplanted copy, then the planted run. The planted run must print the plant for that check by name, and the baseline must not. A run that fails either test is UNPROVEN.

It also proves:
- exit 2: a missing `--values`, and a `--record` outside `~/scratch`;
- exit 3: a crash planted by `SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan`. A second control shows that the second variable alone plants nothing;
- an excused difference;
- the "never" scan of the script's code, with docstrings and comments left out.

The fingerprint control compares the live database, read-only, against a copy of the record with one table hash changed, and writes no database. The process control starts one process whose argv names the repository and stops it by its pid (R697(b)).

The table below is `controls_12ap_openscript_b.txt`, whole. It is the run on the committed bytes: its first line names the script's sha256. Every check has a control, and every control failed as it must (I3). `scratch_listing` and `snapshot_timer` hold no expected value to plant, so they are RECORD rows: each control shows the record line is written. The scan found no hit.

```
# sl1_check.py negative controls (12ap-OPENSCRIPT-B 2b/2c); script sha256 ad947279b62f158f39c16e5a0f82eeab926ee1aab43f00d056f9c0c8cc048a85
n | check | control | planted difference | line the script printed | baseline | result
1 | values | values_ruling | the ruling file's sha256 in the values file changed | DIFF values | expected sha256 of docs/session-reports/session-12/12ap_open/r870.txt '0000000000000000000000000000000000000000000000000000000000000000' | source values file (ruling) | found '457b336b3ba70f4335cff109a57aff0aece8466b3988835a142fcecf4662bf91' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
2 | values | values_band | the band of record 999–1221 in the values file | DIFF values | expected the band of record equal to the closeout's computation [999, 1221] | source values file (band of record) | found [1000, 1221] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
3 | values | values_block | the block metadata's report_short altered | DIFF values | expected Block 268 by transcribe_ruling.py --check-plan True | source values file (block metadata) | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
4 | repo_state | repo_head | the expected HEAD changed in the values file | DIFF repo_state | expected HEAD '0000000000000000000000000000000000000000' | source values file | found 'e301d9b59bb615720a873c3fd67d9a7786140b03' | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS
5 | repo_state | repo_untracked | an untracked file in a clone | DIFF repo_state | expected status --porcelain [] | source a clean tree | found ['?? planted_untracked.txt'] | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS
6 | repo_state | repo_engine_commit | a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed) | DIFF repo_state | expected engine tree diff from the close's HEAD f9f455e '' | source 12ao_close/diff_engine_since_*.txt header | found 'engine/planted_sl1_control.py | 1 +\n 1 file changed, 1 insertion(+)' | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS
7 | claude_config | cc_lane_line | one lane line edited in a claude-config clone's primer.md | DIFF claude_config | expected the five lane lines of lane_line_12ao_r865.txt as one run in primer.md, once 1 | source R834(b) | found 0 | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
8 | claude_config | cc_row_gone | this lane's ledger row for 84339c2 removed by a commit in a claude-config clone | DIFF claude_config | expected this lane's ledger rows at a6c0dd0 all present at HEAD [] | source R654(d) | found ['| 2026-12-17T01:47:19Z | evidence-engine | main | 84339c2 | docs(plan): 12ao-CLOSE — session 12ao closed; the closure; the 12ap expected values; 12ao_close/ |'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
9 | plan | plan_line | a line appended to the plan in a clone, uncommitted | DIFF plan | expected working file equal to HEAD's blob '2423cab93260ed4b684f5e3162d43c18c80d89bb' | source git HEAD | found '46b74ccdc3d3fb1beeaec9ce18552fe5d3268930' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
10 | rules_files | rules_ids | the id list edited in a clone, uncommitted | DIFF rules_files | expected Id list sha256 in STANDING_RULES.md's header 'ba38af046970252308f403073046ac4cd8c7637d25dbda099c48679c6eda9f06' | source STANDING_RULES.md header | found '82d37e489060a87c183fd168cea81c75df16f8511ca5f9f936f0939b44faae7c' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
11 | regeneration | regen_gloss | one gloss line of STANDING_RULES.md changed and committed in a clone | DIFF regeneration | expected differing lines beyond the Plan blob line and 'Named by' appends [] | source R766(b) | found [("Gloss (CC's, not ruled): The window with no live write to review.db is 07:00–10:35 UTC. planted", "Gloss (CC's, not ruled): The window with no live write to review.db is 07:00–10:35 UTC.")] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 2; exit 0 | PASS
12 | diffs | diffs | one count of diff_since_977c499.txt changed (runner.py 6 -> 7) | DIFF diffs | expected git diff --stat 977c499 HEAD (paths, counts, summary; graph bars aside) ['analysis/eval/elicit01/runner.py | 7', 'analysis/eval/run_capture01.py | 6', 'engine/acquisition/pdf_quality_check.py | 27', 'engine/agents/extractor.py | 12', 'engine/cloud/anthropic_extractor.py | 259', 'engine/cloud/base.py | 336', 'engine/cloud/openai_extractor.py | 239', 'engine/core/extraction_telemetry.py | 5', 'engine/core/review_spec.py | 6', 'engine/core/run_manifest.py | 165', 'engine/utils/ollama_client.py | 50', 'scripts/backfill_cloud_spans.py | 120', 'scripts/reparse_cloud_spans.py | 119', 'scripts/run_cloud_extraction.py | 223', 'scripts/run_pipeline.py | 54', 'tests/test_cloud_extraction.py | 27', 'tests/test_codebook_review_at_open.py | 2', 'tests/test_failed_close_reason.py | 8', 'tests/test_ollama_client.py | 144', 'tests/test_request_capture.py | 31', 'tests/test_restart_ollama_guard.py | 4', 'tests/test_restart_recovery_guard.py | 27', 'tests/test_review_paths.py | 8', 'tests/test_run_fault_predicate.py | 1', 'tests/test_selection_bound.py | 3', 'tests/test_u21_no_overlap.py | 58', 'tests/test_u29_cloud_call_record.py | 16', 'tests/test_u30_cloud_interrupt.py | 381', 'tests/test_u31_cloud_response_repair.py | 423', 'tests/test_u32_cloud_transports_agree.py | 298', 'tests/test_u33_cloud_max_cost.py | 495', 'tests/test_u34_cloud_retry_after.py | 335', 'tests/test_u35_cloud_opt_in.py | 767', 'tests/test_u36_cloud_prompt_codebook.py | 568', 'tests/test_u41_restart_opt_in.py | 517', '35 files changed, 4992 insertions(+), 748 deletions(-)'] | source 12ao_close/diff_since_977c499.txt | found ['analysis/eval/elicit01/runner.py | 6', 'analysis/eval/run_capture01.py | 6', 'engine/acquisition/pdf_quality_check.py | 27', 'engine/agents/extractor.py | 12', 'engine/cloud/anthropic_extractor.py | 259', 'engine/cloud/base.py | 336', 'engine/cloud/openai_extractor.py | 239', 'engine/core/extraction_telemetry.py | 5', 'engine/core/review_spec.py | 6', 'engine/core/run_manifest.py | 165', 'engine/utils/ollama_client.py | 50', 'scripts/backfill_cloud_spans.py | 120', 'scripts/reparse_cloud_spans.py | 119', 'scripts/run_cloud_extraction.py | 223', 'scripts/run_pipeline.py | 54', 'tests/test_cloud_extraction.py | 27', 'tests/test_codebook_review_at_open.py | 2', 'tests/test_failed_close_reason.py | 8', 'tests/test_ollama_client.py | 144', 'tests/test_request_capture.py | 31', 'tests/test_restart_ollama_guard.py | 4', 'tests/test_restart_recovery_guard.py | 27', 'tests/test_review_paths.py | 8', 'tests/test_run_fault_predicate.py | 1', 'tests/test_selection_bound.py | 3', 'tests/test_u21_no_overlap.py | 58', 'tests/test_u29_cloud_call_record.py | 16', 'tests/test_u30_cloud_interrupt.py | 381', 'tests/test_u31_cloud_response_repair.py | 423', 'tests/test_u32_cloud_transports_agree.py | 298', 'tests/test_u33_cloud_max_cost.py | 495', 'tests/test_u34_cloud_retry_after.py | 335', 'tests/test_u35_cloud_opt_in.py | 767', 'tests/test_u36_cloud_prompt_codebook.py | 568', 'tests/test_u41_restart_opt_in.py | 517', '35 files changed, 4992 insertions(+), 748 deletions(-)'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
13 | codebook_spec | codebook_spec | one sha256 of codebook_spec_sha256.txt changed | DIFF codebook_spec | expected sha256 data/surgical_autonomy/extraction_codebook.yaml '00000000b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | source 12ao_close/codebook_spec_sha256.txt | found '89dbfa91b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
14 | fingerprint | fingerprint | a copy of the record with table abstract_screening_adjudication's sha256 changed (no database written) | DIFF fingerprint | expected --compare /home/ankitsarin/scratch/12ap-openscript-b/controls_r3/fingerprint_record_planted.json 'IDENTICAL' | source 12ao_close/fingerprint_close.txt | found 'rc 1' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
15 | dbchecks | dbchecks | one line of dbchecks_close.txt changed | DIFF dbchecks | expected 12f_repro/dbchecks.py output byte-equal (R711(c)) True | source 12ao_close/dbchecks_close.txt | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
16 | pins | pins | pin_tuples_close.json with one character changed | DIFF pins | expected 12l_U04/pin_tuples.py output byte-equal True | source 12ao_close/pin_tuples_close.json | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
17 | retention | retention | one retention line's sha256 changed | DIFF retention | expected MATCH / MISMATCH by file sha256, none opened [23, 0] | source 12ao_close/retention_close.txt | found [22, 1] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
18 | probe_scratch | probe_scratch | a copy of the probe index with 12g_p10/new's hash changed | DIFF probe_scratch | expected requests equal / indexed [10, 10] | source 12ao_close/retention_close.txt | found [9, 10] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
19 | stage | stage | the stage line names one more entry | DIFF stage | expected ~/scratch/12q-u13-build/stage/ entries ['PLANTED.txt', 'RESTORE.txt'] | source 12ao_close/retention_close.txt | found ['RESTORE.txt'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
20 | held_files | held_files | one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content) | DIFF held_files | expected ~/scratch/12aj-open/between_sessions_read.txt sha256 / bytes / lines ['000000004e3aa88b8cf341fba87a40f1f33de742849a1ffca44a0987d62d462b', 22029, 311] | source 12ao_close/held_files_close.txt (R832(f)) | found ['7fd1a1724e3aa88b8cf341fba87a40f1f33de742849a1ffca44a0987d62d462b', 22029, 311] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
21 | clones | clones | the scratch root pointed at an empty directory | DIFF clones | expected the 23 clones the expected-values block names, present [] | source the plan's last expected-values block, its Scratch bullet | found ['12ao-open/recount', '12ao-close/units_clone', '12ao-close/recount_clone', '12ai-open/recount', '12ai-u41b/clone', '12ai-u30b/clone', '12ai-clna/clone', '12ai-close/recount_clone', '12aj-open/recount', '12aj-u31r/clone', '12aj-close/recount_clone', '12ak-open/recount', '12ak-u32a/clone', '12ak-close/recount_clone', '12al-open/recount', '12al-close/units_clone', '12al-close/recount_clone', '12am-open/recount', '12am-close/units_clone', '12am-close/recount_clone', '12an-open/recount', '12an-close/units_clone', '12an-close/recount_clone'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
22 | leftovers | leftovers_process | a process started after the baseline, its argv naming the repository; stopped by its pid after the run (pid 3115081, stopped: rc -15) | DIFF leftovers | expected processes of this lane (argv naming the repository or run_gate.sh, or pytest run in it), outside this run [] | source R753(d)(iii) | found ['3115081 sl1-control-sleep /home/ankitsarin/projects/evidence-engine 300'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
23 | leftovers | leftovers_unit | a gate-* unit file in a copy of the transient-unit directory | DIFF leftovers | expected gate-* transient user units [] | source the gate's transient unit gone after its run | found ['gate-sl1_control.service'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
24 | nightly | nightly_collection | the expected-nightly file's collection count changed (last read moved to 2026-12-16) | DIFF nightly | expected 2026-12-17 collection line True | source 12ao_close/expected_nightly_20261217.md | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
25 | nightly | nightly_ids | one id of collected_ids_12ao_close.txt changed (one only-nightly, one only-ref) | DIFF nightly | expected 2026-12-17 ids against collected_ids_12ao_close.txt: only-nightly / only-ref [0, 0] | source R655(b) | found [1, 1] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
26 | nightly | nightly_exit | a copy of the 2026-12-17 log with its exit line changed | DIFF nightly | expected 2026-12-17 exit-code line last 'pytest exit code: 0' | source 12ao_close/expected_nightly_20261217.md | found 'pytest exit code: 1' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
27 | nightly | nightly_tree | the close's engine HEAD named as 12f9437, an older engine tree (last read moved back) | DIFF nightly | expected 2026-12-17 engine tree of the HEAD it ran on (84339c2, reflog) equal to the close's True | source R749(b) | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
28 | health | health_mode | a copy of the 2026-12-17 health log with its mode line changed | DIFF health | expected 2026-12-17 mode (by UTC day, R870(b) C) 'light' | source R812(a) / R813(b) | found 'full' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
29 | health | health_fail | a FAIL line appended to a copy of the 2026-12-17 health log | DIFF health | expected 2026-12-17 FAIL / TIMEOUT / ALERT lines 0 | source the health log | found 1 | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
30 | ollama | ollama_digest | one digest in ollama_reads.txt changed | DIFF ollama | expected digest gemma3:27b '000000008eaf7fe2cfe0a3046c8384b68ba43a4435542c942f9db00a5f342203' | source 12ao_close/ollama_reads.txt | found 'a418f5838eaf7fe2cfe0a3046c8384b68ba43a4435542c942f9db00a5f342203' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS
31 | ollama | ollama_version | the version in ollama_reads.txt changed | DIFF ollama | expected version '0.0.0' | source 12ao_close/ollama_reads.txt | found '0.21.0' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS
32 | ollama | ollama_nrestarts | NRestarts in host_state_close.txt changed | DIFF ollama | expected NRestarts '9' | source 12ao_close/host_state_close.txt | found '0' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS
33 | host | host_uname | the kernel release in host_state_close.txt changed | DIFF host | expected uname -r 'planted-6.17.0-1032-nvidia' | source 12ao_close/host_state_close.txt | found '6.17.0-1032-nvidia' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
34 | crontab | crontab | the health job's crontab line in host_state_close.txt changed | DIFF crontab | expected the health job's crontab line ['5 7 * * * /bin/bash /home/ankitsarin/scripts/ollama_health_check.sh >> /home/ankitsarin/logs/ollama_health_cron.log 2>&1'] | source 12ao_close/host_state_close.txt | found ['0 7 * * * /bin/bash /home/ankitsarin/scripts/ollama_health_check.sh >> /home/ankitsarin/logs/ollama_health_cron.log 2>&1'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS
35 | temp_root | temp_root | temp_root_close.txt lists another directory (a reading: printed as changed) | READING temp_root | was ['pytest-1'] (12ao_close/temp_root_close.txt (R647(c); a reading, never matched)) | now ['pytest-231', 'pytest-234', 'pytest-336', 'pytest-337', 'pytest-338', 'pytest-current'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS
36 | scratch_listing | record_scratch_listing | none: a record-only reading (no expected value to plant) | RECORD scratch_listing | 234 entries (the names in the record only: another lane's entry is counted, not named) | rc 0 | RECORD
37 | snapshot_timer | record_snapshot_timer | none: a record-only reading (no expected value to plant) | RECORD snapshot_timer | NextElapseUSecRealtime=Fri 2026-12-18 10:31:52 UTC LastTriggerUSec=Thu 2026-12-17 10:30:44 UTC ActiveState=active | rc 0 | RECORD
38 | (exit 2) | exit2 | --values names a missing file | REFUSED --values /home/ankitsarin/scratch/12ap-openscript-b/controls_r3/no_such_values.json missing | rc 2 | PASS
39 | (exit 2) | exit2_record | --record outside ~/scratch | REFUSED --record /tmp/sl1_control_record_outside.txt is not under /home/ankitsarin/scratch (R870(b) H) | rc 2 | PASS
40 | (exit 3) | exit3 | a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan | SUMMARY checks run 0; differences 0; excused 0; readings changed 0; CRASH in plan, traceback in the record; exit 3 | rc 3; traceback in the record True | PASS
41 | (exit 3) | exit3_one_flag | SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash | SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | rc 0 | PASS
42 | (exceptions) | excused | the codebook_spec plant, excused in the values file | EXCUSED codebook_spec | expected sha256 data/surgical_autonomy/extraction_codebook.yaml '00000000b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | source 12ao_close/codebook_spec_sha256.txt | found '89dbfa91b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | reason control: an excused difference | rc 0 | PASS

never scan of the script's code (496 code lines; docstrings and comments left out): 0 hit(s)
writes in the script's code, each to the --record path or beside it under ~/scratch (listed, not hits):
  line 58:          s . a = a ; s . repo = Path ( a . repo ) . resolve ( ) ; s . close = Path ( a . close_dir ) . resolve ( ) ; s .
  line 120:          meta = Path ( r . a . record ) . with_suffix ( f" .block { b [ 'number' ] } .json " ) ; meta . write_text ( jso

controls 42: PASS 40, RECORD 2, UNPROVEN 0; never-scan hits 0
```

## The reading run (step 3)

The run was made at 04:21 UTC on Friday 2026-12-18, outside the day's window. I fetched both repositories first (E). The values file was built for today: the expected HEAD was the box's own `e301d9b` with parent `3b150d2`, the ruling R870's file at the architect's hash, Block 268's metadata as committed, the band 1000–1221 s of R865(b), and no exceptions. The record stays in scratch (H).

Both repositories' `.git/index`, `HEAD`, `FETCH_HEAD` and refs were snapshotted before and after the run, and were equal: the run wrote nothing to git. Its printed lines and exit code, `sl1_reading_12ap_openscript_b.txt`:

```
DIFF repo_state | expected status --porcelain [] | source a clean tree | found ['?? docs/session-reports/tools/sl1_check.py', '?? docs/session-reports/tools/sl1_check_controls.py', '?? docs/session-reports/tools/sl1_values_template.json']
READING regeneration | was - Selection: the id list: Tier A 95, Tier B 8, 103 of 2112 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 95, Tier B 8, 103 of 2116 clauses in the log.
READING regeneration | was Named by: R748(e), R753(e), R765(h), R778(f), R783(g), R796(g), R803(g), R811(g), R816(g), R825(g), R833(g), R841(g). (STANDING_RULES.md (R766(b): a 'Named by' line that only appends)) | now Named by: R748(e), R753(e), R765(h), R778(f), R783(g), R796(g), R803(g), R811(g), R816(g), R825(g), R833(g), R841(g), R870(b), R870(c).
READING ollama | was ['deepseek-r1:32b', 'gemma3:27b', 'qwen2.5vl:7b', 'qwen3:32b', 'qwen3:8b'] (ollama_reads.txt) | now ['deepseek-r1:32b', 'gemma2:27b', 'gemma3:27b', 'gemma4:26b', 'gemma4:31b', 'gpt-oss:20b', 'llama3.2:3b', 'llama3.3:70b', 'minicpm-v:latest', 'mistral:7b', 'qwen2.5:32b', 'qwen2.5:7b-instruct', 'qwen2.5vl:7b', 'qwen3-vl:8b', 'qwen3.5:27b', 'qwen3.6:27b', 'qwen3.6:35b-a3b', 'qwen3:30b-instruct', 'qwen3:32b', 'qwen3:8b']
READING temp_root | was ['pytest-220', 'pytest-221', 'pytest-222', 'pytest-current'] (12ao_close/temp_root_close.txt (R647(c); a reading, never matched)) | now ['pytest-231', 'pytest-234', 'pytest-336', 'pytest-337', 'pytest-338', 'pytest-current']
SUMMARY checks run 25; differences 1; excused 0; readings changed 4; exit 1
exit 1
```

The record holds 67 MATCH lines.

**Each printed line, classed against E1.**
1. **`DIFF repo_state`, status: three untracked files.** They are `sl1_check.py`, `sl1_check_controls.py` and `sl1_values_template.json`, this brief's own step-2 files, uncommitted at the run and committed at step 4. They are this brief's work, not a fault.
2. **`READING regeneration`, the Selection line's clause count, 2112 → 2116.** The clauses of Blocks 267 and 268, committed since the regeneration at `791ccca`.
3. **`READING regeneration`, R747(b)'s "Named by" line**, which gains R870(b) and R870(c). Block 268 names R747(b) (R870(b) J and R870(c)). It is an append, R766(b)'s kind.
4. **`READING ollama`, the tags.** `12ao_close/ollama_reads.txt`'s `/api/tags` line records the five digests R767(c) names, not every tag; the box serves twenty. This is the reference's scope, not a change on the box. See finding 2.
5. **`READING temp_root`.** The pytest directories have rotated since the close, by the nightlies and gates since. A reading (R647(c)).

**E1 held in part.**
- **Held:** the run exited 1, and no line is a fault.
- **Not held:** E1 expected differences from the work committed since `12ao_close/` (HEAD, the plan, the rules files, the new directories). The script compares those with HEAD's own blobs and with the values file's HEAD, not with values the close directory holds, so they print no difference. The one difference is this brief's uncommitted files.

The record shows no nightly or health job since the last read (the 2026-12-17 pair, read at 12ap-OPEN). The 2026-12-18 jobs had not run at 04:21 UTC.

## Findings

1. **E1 held in part, as above.** The plan, rules-file and HEAD changes since the close are not differences by this script's design: it checks the tree's self-consistency and the values file's HEAD.
2. **The `ollama` check reads only the tags the reference recorded.** `ollama_reads.txt` holds the five lane digests, so its tag reading prints "changed" against a list that was never the whole. The digests themselves matched. A closeout that recorded every tag, or a reading limited to the five, would end it. That is a choice for the adopting ruling.
3. **`claude_config` classes commits too coarsely.** It classes a commit by the files it changed, so another lane's change to primer.md (`47ff20f`, a digest line) is recorded as "lane lines / primer" beside this lane's lane-line commit (`4a87cd2`). R663(b) records another lane's change by hash and lane; the record holds both commits by hash. Telling the two apart, by whether the five lane lines changed, is left for the adopting ruling. It was not repaired here.
4. **No control covers the `regeneration` command's output file or the block metadata file as writes.** The never scan lists writes in the script's own code (the record and the block-metadata copy beside it). The regeneration's `--out` is written by `extract_rules.py`, beside the record under `~/scratch`, and is named in the record.

## Departures (each the narrowest reading, reported)

1. **"On the script as committed" (I3).** I read this as the exact bytes committed at step 4. The controls ran on the files in `docs/session-reports/tools/` before the commit, and the step-4 check asserts that the committed sha256 values are those the controls table names.
2. **Development runs before the run of record.** Five development runs of the controls (`controls_dev1`, `controls_dev2`, `controls`, `controls_r` and `controls_r2`) found faults of my own, each fixed before the controls of record (`controls_r3`):
   - nightly ids parsed from the wrong lines;
   - the Selection line's clause count read as a difference;
   - the diff files' graph-bar width;
   - a file path caught as a clone;
   - a planted process started before its baseline;
   - the temp-root and untracked-file controls matching their baselines;
   - an exit-2 control refused for a missing record directory.

   I also added a control for the `gate-*` unit half of `leftovers`, and the controls table now gives the scratch listing's count only. The script's last change came before the controls of record and before the reading run.
3. **Host locations are overridable.** The logs, claude-config, retained copies, probe scratch, Ollama's host and the transient-unit directory are defaults in the script, each overridable by an optional `paths` object in the values file so the controls can point a check at a fixture. The probe directories are named only in the plan's prose. An open leaves `paths` out.
4. **The health job's script hash and the lane-model list are not checked.** Both are the dgx-infra lane's files, and the never list forbids opening another lane's file. The crontab line is checked; the record says the script is not opened.
5. **The ruling file's hash and the block are checked only once they exist.** The ruling file's hash is checked if the file exists, and the block by `--check-plan` once the plan holds it. Before an open's item 0 writes them, the record says so.
6. **A `--record` outside `~/scratch` is refused with exit 2**, and nothing is written.
7. **Pytest is not run, so collection and the inventory check are left out.** R870(b) G keeps the gate beside the script. The open's 3f collection and inventory check run beside the gate.

# 12aq-CENSUS — the checks of record and the faults in their own mechanics (R878(b), step 2, first part)

*Read-only census, session 12aq, 2026-12-20 UTC. Item 0 `ba8436b` (the SL2 dated line accepting the 12aq-ADOPT final report, and the brief file). No check of record was run, repaired or moved. Every count below is computed from the rows of `census_12aq.tsv`, `faults.tsv` or git, by `~/scratch/12aq-census/helpers/build_readout.py`. Every judgment in a table is CC's reading and is marked as such. Nothing here recommends between the library and a full checker: that is the architect's to put and the PI's to rule.*

## What was read and what was left out

- **The span:** from the session directory that holds R742's check (`~/scratch/12aa-u20p/build/`, 2026-10-30) to today. That covers this lane's scratch directories from `~/scratch/12aa-u20p/` to `~/scratch/12aq-census/` and the committed `docs/session-reports/session-12/` directories of 12aa to 12aq, plus `docs/session-reports/tools/checklib.py` as the shared reader. Directories of sessions before 12aa (12f to 12z) are outside the span.
- **How the list was made.** It was built by file name before any file was opened. A program counts as a check if its name holds check, scan, verify, guard, holdout, control, unchanged, assert, staged or commit. Clone, recount and fixture subtrees were not entered: the directories named `clone`, `recount`, `recount_clone`, `units_clone`, `repo`, `controls*`, `work_4*`, `2a_cases`, `2c_*` and `3?_*`. They hold copies of the repository and planted fixtures, not checks of record.
- **The counts:** 295 files (11 committed, 284 in scratch) in 105 directories, with 265 distinct contents.
- **Held files:** the 21 paths of `12ap_close/held_files_close.txt` (13 held, 8 beside them) were taken from that list first. 0 of them were on the check list, so none was removed, and none was opened.
- **30 files were left out with the doubt stated** (table below).
- **Who read what.** Five reader agents, each with written rules (read only, run nothing, no clone, no held file), read one copy of each distinct content. A sixth read the plan for step 2. CC joined their rows, checked the row and cell counts, and checked every quoted clause of step 2 against the plan's text (19 of 19 found).

### Files counted, by directory

| directory | files |
|---|---|
| 12aa-close | 2 |
| 12aa-open | 2 |
| 12aa-setup | 2 |
| 12aa-u20a | 2 |
| 12aa-u20b | 3 |
| 12aa-u20c | 3 |
| 12aa-u20p | 3 |
| 12ab-adopt | 2 |
| 12ab-close | 2 |
| 12ab-open | 2 |
| 12ab-rules | 2 |
| 12ab-tools | 2 |
| 12ab-u21a | 2 |
| 12ab-u21b | 5 |
| 12ab-u21p | 5 |
| 12ac-close | 4 |
| 12ac-open | 2 |
| 12ac-u22a | 2 |
| 12ac-u22b | 9 |
| 12ad-close | 2 |
| 12ad-open | 2 |
| 12ad-u23a | 2 |
| 12ad-u23b | 4 |
| 12ae-close | 2 |
| 12ae-open | 2 |
| 12ae-u24a | 2 |
| 12ae-u24b | 3 |
| 12ae-u25a | 2 |
| 12ae-u25b | 3 |
| 12ae-u26a | 2 |
| 12ae-u26b | 3 |
| 12ae-u27a | 2 |
| 12ae-u27b | 3 |
| 12ae-u28a | 2 |
| 12ae-u28b | 3 |
| 12af-close | 2 |
| 12af-open | 2 |
| 12af-u29a | 2 |
| 12af-u29b | 3 |
| 12af-u30a | 2 |
| 12af-u40a | 2 |
| 12af-u40b | 3 |
| 12ag-close | 2 |
| 12ag-gateunit-a | 2 |
| 12ag-gateunit-b | 5 |
| 12ag-n46a | 2 |
| 12ag-open | 2 |
| 12ah-close | 2 |
| 12ah-olra-rec | 2 |
| 12ah-open | 3 |
| 12ai-clna | 3 |
| 12ai-clnb | 2 |
| 12ai-close | 2 |
| 12ai-open | 6 |
| 12ai-scri-rec | 2 |
| 12ai-scri-reca | 2 |
| 12ai-u30b | 3 |
| 12ai-u41b | 3 |
| 12aj-close | 2 |
| 12aj-open | 2 |
| 12aj-u31a | 2 |
| 12aj-u31r | 4 |
| 12ak-close | 2 |
| 12ak-open | 3 |
| 12ak-u31b | 3 |
| 12ak-u32a | 3 |
| 12ak-u32b | 3 |
| 12al-close | 3 |
| 12al-open | 3 |
| 12al-u33a | 3 |
| 12al-u33b | 6 |
| 12am-close | 7 |
| 12am-open | 3 |
| 12am-u34a | 3 |
| 12am-u34b | 4 |
| 12an-close | 2 |
| 12an-open | 3 |
| 12an-u35a | 3 |
| 12an-u35b | 4 |
| 12ao-close | 3 |
| 12ao-open | 3 |
| 12ao-u36a | 2 |
| 12ao-u36b | 4 |
| 12ap-close | 3 |
| 12ap-open | 3 |
| 12ap-openscript-a | 3 |
| 12ap-openscript-b | 3 |
| 12ap-openscript-c | 3 |
| 12ap-p1read | 3 |
| 12ap-relane | 3 |
| 12ap-sort | 3 |
| 12ap-trace | 3 |
| 12ap-u42 | 6 |
| 12aq-adopt | 1 |
| 12aq-census | 1 |
| 12aq-ctrl | 6 |
| 12aq-open | 5 |
| 12aq-sl1fix | 4 |
| docs/session-reports/session-12/12ab_U21B | 2 |
| docs/session-reports/session-12/12ag_GATEUNIT_B | 2 |
| docs/session-reports/session-12/12ah_OLRA | 1 |
| docs/session-reports/session-12/12ai_CLNA | 2 |
| docs/session-reports/session-12/12ai_CLNB | 1 |
| docs/session-reports/session-12/12am_close | 2 |
| docs/session-reports/tools | 1 |


### Left out, with the doubt stated

| name | files | doubt |
|---|---|---|
| child | 1 | a probe child process |
| control_rerun | 1 | a re-run driver of the controls |
| controls_HEAD | 1 | a copy of the controls file |
| ledger_commit | 2 | the ledger commit wrapper; its message helper refuses on a wrong diff, so it may count |
| merge_controls | 1 | a helper that merged control results |
| proc_scan | 18 | a scan of leftover processes at an open; decides no commit |
| sl1_check | 2 | the open script; checks an open, not a commit |
| sl1_check_b1a1f2c | 1 | a copy of the open script |
| sl1_check_controls | 3 | controls of the open script |


## Step 2 — the faults in a check's own mechanics

19 rows. Of the fourteen E1 rulings, 14 are confirmed from their own text and 0 corrected. 5 rows were added by reading R742 to R883. 1 ruling (R838) records two faults, so on this reading there are 20 faults in 19 rulings.

The record keeps a running ordinal, not a list: R881(d)(6) is "the thirteenth" and R882 "the fourteenth". That ordinal matches E1's fourteen only if R838 counts once and the five added rows are left out.

Weighed and not added (CC's reading):
- R766, R806 and R786: expectation stops, where a brief's allowed diff was too narrow. If R771 counts, these arguably count too.
- R775, where the clock condition stood as written, and R826, a malformed input file and not the check's mechanics.
- R803(d)'s findings 3 to 5 and R865(e)'s findings 1 and 2: CC's own slips, caught by the checks.
- The open script's design faults, R871(b) and R877(c).
- R879(c)(iv): F1 also counts file headers.

| ruling | date | clause quoted | brief | check file (path today) | sha256 | whose | operation | mechanism | failing line | how caught | committed on it | status (CC's reading) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| R742 | 2026-10-30 | R742(a) — The stop is correct and the defect is CC's; the chain caught it, as R737(c) recorded of 12z's two. The revised check is approved as proposed: the one test reads "ends at R741." | 12aa-U20P-R1 | ~/scratch/12aa-u20p/build/check_item0_failed.py | c3668fb1b914… | CC's | (14) other: a per-commit value carried as a literal from the model check | check adapted by string replacement kept the old ruling number in the last-line test | chk("plan's last line is ends-at R741", plan.endswith("\nThe decision log in this file ends at R739.\n")) | the chain | no / resumed; item 0 da8d7f5 on the revised check | E1-confirmed |
| R763(c) | 2026-10-31 | Finding 51: the crash of check_notes.py on an empty diff line was a fault of the check, not a failed condition; the correction is accepted after the fact on the evidence committed (3h_check_crash.txt, the corrected script, no condition weakened). | 12ab-U21B | ~/scratch/12ab-u21b/check_notes.py (corrected; also docs/session-reports/session-12/12ab_U21B/check_notes.py, same bytes) | 2107491f16c9… | CC's | (8) a diff's lines read by a filter | filter passed the empty last line of the diff; l[0] then raised IndexError (crash) | minus = [l[1:] for l in d if l[0] == "-"]; plus = [l[1:] for l in d if l[0] == "+"]  (line 15 per 3h_check_crash.txt; the failing version is not kept) | a crash | yes: corrected and re-run without a ruling; notes 36c1017 committed on it, accepted after the fact | E1-confirmed |
| R769 | 2026-10-31 | R769(a) — The stop at 1e is correct and is the check's: three conditions of its own arithmetic failed while every condition that reads the record passed. | 12ac-U22B | ~/scratch/12ac-u22b/check_item0.py | 33b114149da6… | CC's (the brief's line arithmetic the architect's) | (5) line-count sum | appended block measured by byte offset plan[len(old):]; a row edit above it shifted the offset: 102 counted for 99 | N = plan[len(old):].count("\n"); chk("the appended text begins at HEAD's end ...", ...) | its own control (the chain's dry run) | no / resumed on check_item0_v2.py | E1-confirmed |
| R771 | 2026-10-31 | R771(a) — The stop at B2 is correct and is the architect's: the brief's grep expectation was a prediction of a comment's wording, written before the comment existed (R707(a)'s line). | 12ac-U22B-R2 | ~/scratch/12ac-u22b/check_build.py | 0ece0218aa1f… | the brief's own term (architect's) | (13) scan for paths or literals | grep for a stale literal required exactly one hit in a comment whose wording was predicted | chk("the only 'extraction-telemetry-3' mention in engine/ and tests/ is the comment's '-3 -> -4' line", len(g) == 1 and "-3 -> -4" in g[0] ...) | the chain | no / resumed on check_build_v2.py | E1-confirmed (CC's reading: an expectation written into a check, the kind of R766/R806, not of a check's computing) |
| R777 | 2026-11-01 | R777(a) — The stop is correct and is the architect's: R776's quotation of the check's own line carried the counted phrase in the other quote character. | 12ac-CLOSE-R2 | ~/scratch/12ac-close/check_item0_v2.py | 39a302413f2d… | architect's (the brief's own term) | (13) scan for paths or literals | marker-phrase count over ruling texts; the double-quote lookbehind missed a mention in the other quote character | k = len(re.findall(r'(?<!")Rule from here', flat)); rules += k | the chain | no / resumed on check_item0_v3.py (count retired, content condition) | E1-confirmed |
| R830 | 2026-11-23 | R830(a) — The stop is correct: a check that crashes is a failed check (R763(c)), and it was not corrected without a ruling. The cause is CC's, the fault R763(c) already records: a substring test that the empty string passes. | 12aj-U31R-R1 | ~/scratch/12aj-u31r/helpers/check_retire_u31r.py | 9c10159ff4fd… | CC's | (8) a diff's lines read by a filter | l[:1] in "+-" true for the empty string; l[0] then raised IndexError (crash) | d = [l for l in run("git", "diff", "--cached", "-U0", "--", P).split("\n") if l[:1] in "+-" and not l.startswith(("+++", "---"))] | a crash | no / resumed on check_retire_u31r_v2.py; retirement 30b7f16 | E1-confirmed |
| R838 | 2026-11-29 | The cause is CC's, two faults in its own item-0 check: it anchored the dated units line on the file's last line beginning "*Dated ", which is not a units line, and it looked for a row at its HEAD line number below an insertion. | 12ak-U32A | ~/scratch/12ak-u32a/helpers/check_item0_u32a_failed.py | 027168c71045… | CC's | (7) row found after lines inserted above it; (9) anchor by a line prefix | two faults in one ruling: anchor = last '*Dated ' line (not a units line); row sought at HEAD index after insertion | d = [i for i, l in enumerate(OL) if l.startswith("*Dated ")]; last = d[-1] | the chain (dry run FAIL (4)) | no / resumed on the corrected check; item 0 cdcec11 | E1-confirmed (holds two faults; counted once in the record's running count) |
| R844 | 2026-12-09 | R844(a) — The stop is correct and CC's: a fault in its own check, the tree as intended. | 12al-U33B | ~/scratch/12al-u33b/helpers/check_engine_u33b_failed.py | 8dece309216b… | CC's | (8) a diff's lines read by a filter | l[:1] in "+-" kept the diff's trailing empty line: 3 changed lines for 2 | dd = [l for l in run("git", "diff", "--cached", "-U0", "--", DOC).split("\n") if l[:1] in "+-" and not l.startswith(("+++", "---"))] | the chain (dry run FAIL (1)) | no / engine 43c1810 on the corrected check | E1-confirmed |
| R852 | 2026-12-11 | R852(a) — The stop is correct, the first of 12am, and its cause is CC's: a check derived from the 12al closeout's by named replacements kept one key of the old ruling, and crashed on it before any assertion about the plan ran. | 12am-CLOSE | ~/scratch/12am-close/helpers/check_item0_close_failed.py (same bytes in 12am-close/close/) | 1dfb6cdde218… | CC's | (14) other: a per-commit literal carried from the model check | label key R845 left by named replacements raised KeyError (crash) | ok(bool(m) and g == (...), f"{RF['R845']} = {g[0][:8]}…, {g[1]} B, {g[2]} lines, equal to Section 1's hash") | a crash | no / item 0 b2a477a on check_item0_close_r1.py | E1-confirmed |
| R874 | 2026-12-18 | R874(a) — The stop is correct (R705(d), R763(c)). The error is the architect's, the third of 12ap: the brief named as the check's model an item 0 that removed no plan line while its own I2 orders thirty-three removed, and set the two side by side nowhere. | 12ap-U42 | ~/scratch/12ap-u42/helpers/check_item0_u42_stopped.py | 9cbc08f2247a… | architect's (the brief's model) | (5) line-count sum; (6) count of '-' lines | model check's carried assertions: '-' is 0 and lines = prior + plus, where the item 0 removed 33 | ok(num[P][1] == 0, f"plan numstat '−' is 0 (read: +{num[P][0]} / −{num[P][1]}) (I4)") | the chain | no / item 0 142c3a0 on the corrected check | E1-confirmed |
| R875 | 2026-12-18 | R875(a) — The stop is correct (R705(d)). The fault is in CC's check ~/scratch/12ap-u42/helpers/check_engine_u42.py: its filter kept the empty last line of git's output. | 12ap-U42 | ~/scratch/12ap-u42/helpers/check_engine_u42_stopped.py | 7daa06a24b38… | CC's | (8) a diff's lines read by a filter | l[:1] in "+-" kept the empty last line: the list gained a trailing '' | code = [l for l in run("git", "diff", "--cached", "-U0", "--", "engine/core/locator.py").stdout.split("\n") if l[:1] in "+-" and l[:3] not in ("+++", "---")] | the chain | no / engine 300d3b6 on the corrected check | E1-confirmed |
| R879 | 2026-12-19 | The fault is CC's and lies in its own commit check: check_step5.py looked in the table's first line for a label that the table, which CC had also written, does not carry. | 12aq-SL1FIX | ~/scratch/12aq-sl1fix/check_step5_stopped.py | ed311f417cd7… | CC's (the brief's design the architect's) | (9) value read from another file's line by a pattern | sha256 sought under the label 'sl1_check.py sha256'; the line says 'script sha256' | m = re.search(rf"{re.escape(f)} sha256 ([0-9a-f]{{64}})", head); blob = ... | the chain | no / step-5 commit on check_step5.py (corrected) | E1-confirmed |
| R881(d)(6) | 2026-12-19 | (6) CC's first width search in 3f matched one line only and was replaced before its result was used: a fault in a check's own mechanics, CC's, caught by CC, no stop. It joins the census of R878(b), the thirteenth of its kind since 2026-10-30. | 12aq-OPEN | ~/scratch/12aq-open/helpers/post_3f.sh (the replacement; the first search not found on disk) | cb21c57e854e… | CC's | (11) tool run and printed line read | width search for git diff --stat matched on one line only |  | CC (a later step), no stop | no / result not used | E1-confirmed |
| R882 | 2026-12-20 | The fault is in the literal scan. CC's pattern took a directory's name only where a word boundary stands on both sides, and none stands between an underscore and a digit. | 12aq-CTRL | ~/scratch/12aq-ctrl/helpers/literal_scan.py | 2b1f20b65536… | CC's (on a loose term of the brief's, the architect's) | (13) scan for paths or literals | \b...\b around 12xx_close missed the name inside collected_ids_12ao_close.txt | ("close/open dir", r"\b12[a-z]{1,3}_(?:close\|open)\b"), | its own control (negative control UNPROVEN) | no / step 6 on literal_scan_r882.py | E1-confirmed |
| R772(c) | 2026-10-31 | check_cfix_v2.py is accepted as proposed (two lines: the numstat expectation read as +2 / −1; one "−" line, both "+" lines required) | 12ac-U22B-R3 | ~/scratch/12ac-u22b/check_cfix.py | ffa0ec37e855… | CC's (R772(d) finding 4: "this one CC's") | (14) other: numstat matched to a count predicted before the diff | fix check asserted numstat +3/-1; the fix was +2/-1 | chk("numstat +3 / -1: the two set lines replaced, one line added", ns[:2] == ["3", "1"]) | the chain | no / the (c) fix bfe3bd3 on check_cfix_v2.py | added |
| R776 | 2026-11-01 | R776(a) — The stop is correct and is the architect's: R775(d) quoted the phrase the check counts, inside a readings clause, and the brief's I4 was written as a literal count over six texts. | 12ac-CLOSE-R1 | ~/scratch/12ac-close/check_item0.py | c32a77bf95ac… | architect's (the brief's own term) | (13) scan for paths or literals | phrase count 'Rule from here' over rulings counted a quoted mention | flat = ...; k = len(re.findall(r"Rule from here", flat)); rules += k | the chain | no / resumed on check_item0_v2.py (then R777) | added (same mechanism as R777, its first instance) |
| R794(i) | 2026-11-09 | finding 7 (an item-0 check derived from U27A's by a script that crashed on a non-ASCII character left the earlier probe assertions in place, reported FAIL, and the chain committed nothing — the chain did its job; the instrument is written for its brief, not derived by transformation) | 12ae-U28A | ~/scratch/12ae-u28a/check_item0_u28a.py (as it stands; the derived failing version not found) | 96bddd794e15… | CC's | (14) other: check derived by scripted replacement kept the model's assertions | derivation script crashed part-way; the model's probe assertions stayed in the check |  | the chain | no / item 0 committed on the rewritten check | added |
| R822 | 2026-11-20 | The cause is the architect's: the brief gave GIT_OPTIONAL_LOCKS=0 as what keeps every git command of the check from writing, and ordered git diff HEAD inside the clones; what that setting does for git diff was not read. | 12ai-CLNA | ~/scratch/12ai-clna/helpers/clna_check.py | b7dd135643d9… | architect's (the brief's own term) | (3) files unchanged | the check's own git diff HEAD rewrote two clones' .git/index; its no-write test failed | return git(top, "diff", "HEAD", "--numstat").stdout | its own control (the I2 no-write test) | no / read-out committed with the failed test as a finding (R822(b)) | added |
| R878 (ASSUMPTIONS READ) | 2026-12-19 | in 12am_close/check_item0_close_r1.py, "MINUS = lambda l: l.startswith("-") and not l.startswith("---")"; in docs/session-reports/tools/sl1_check.py ... at :156 and at :182, "if l[:1] in "+-" and l[:3] not in ("+++", "---")" | 12am-CLOSE / 12aq (SL1 script) | ~/scratch/12am-close/close/check_item0_close_r1.py; ~/scratch/12aq-sl1fix/unfixed/sl1_check.py | 72cc16118894… | CC's (found by the architect) | (8) a diff's lines read by a filter | a removed line beginning '--' is taken for the '---' header and not counted (fail-open) | MINUS = lambda l: l.startswith("-") and not l.startswith("---")   # a removed line of a -U0 diff | the architect (reading), no stop | latent: no wrong commit named in the record | added (latent, no stop) |


## Step 3 — the checks

`census_12aq.tsv` holds one row a file: path, sha256, lines, date (commit date for a committed file, mtime for a scratch file), brief, guarded commit, committed or scratch, how it was made, one column for each of the fourteen operations, the negative control, the faults of step 2 it carried, and a note.

Negative controls:
- 223 files have none.
- 21 files have one inside the file.
- 51 files have one in another file.

19 rows carry a fault of step 2, matched by the path the faults table names.

### 3d — the distinct ways of each operation (CC's reading)

The ways are keyword rules over the reader's cell, the first matching rule winning; `helpers/build_census.py` states them.
- "First" and "last" are the dates of the first and last file doing it that way.
- The quoted cell is the reader's, as it wrote it: a code line where it quoted one, otherwise its description.
- "Fail-open" counts the files whose row carries a reader's reading of an input on which the check could pass wrongly. That is a reading, not a test.
- A way named "another" collects cells no rule matched. It is a residue, not one way.

| operation | way (CC's reading) | files | first | last | one cell, as the reader wrote it | faults of step 2 in files of this way | files with a fail-open reading |
|---|---|---|---|---|---|---|---|
| op1 staged set == list | names only from diff --cached --name-only | 116 | 2026-10-30 | 2026-11-20 | diff --cached --name-only sorted == | R742;R763(c);R769;R772(c);R776;R777;R794(i) | 113 |
| op1 staged set == list | another reading | 7 | 2026-10-30 | 2026-10-31 | staged names: each in an allowed set or under TOOLS/R prefix, and named items a subset (not ==) | R771 | 7 |
| op1 staged set == list | (status,path) from diff --cached --name-status | 129 | 2026-11-14 | 2026-12-20 | diff --cached --name-status lines split('\t') as set of tuples == {M plan, A r809, A r810, A brief} | R830;R838;R844;R852;R874;R875;R878 (ASSUMPTIONS READ);R879 | 128 |
| op2 nothing else modified/untracked | diff --name-only + ls-files --others --exclude-standard (ignored files unseen) | 180 | 2026-10-30 | 2026-12-19 | diff --name-only empty / ls-files --others --exclude-standard empty | R742;R763(c);R769;R771;R772(c);R776;R777;R794(i);R852;R874;R875;R878 (ASSUMPTIONS READ) | 177 |
| op2 nothing else modified/untracked | another | 3 | 2026-10-30 | 2026-10-30 | diff --name-only empty; untracked == exactly the two ruling files | - | 3 |
| op2 nothing else modified/untracked | status --porcelain -z, index column read | 16 | 2026-10-31 | 2026-12-20 | diff --name-only empty / ls-files --others --exclude-standard empty; status --porcelain of glosses and plan empty | R879 | 16 |
| op2 nothing else modified/untracked | diff --name-only + ls-files --others (no exclude flag) | 46 | 2026-11-11 | 2026-12-17 | diff --name-only == '' / ls-files --others == '' (run() without check=True) | R830;R838;R844 | 45 |
| op2 nothing else modified/untracked | shell -z test of command output | 5 | 2026-11-20 | 2026-11-20 | -z "$(git diff --name-only)$(ls-files --others --exclude-standard)" | - | 5 |
| op3 files unchanged | sha256 of bytes against a source or a typed value | 155 | 2026-10-30 | 2026-12-19 | lane_line copy sha256 == source == typed; diff --stat 973ecef over engine paths (worktree and cached) empty | R763(c);R769;R794(i);R844;R875 | 152 |
| op3 files unchanged | diff against HEAD empty | 11 | 2026-10-30 | 2026-11-11 | diff --stat BASE over engine paths empty | R742 | 11 |
| op3 files unchanged | another | 5 | 2026-11-01 | 2026-12-09 | glosses json: every HEAD entry equal in the worktree | R776;R777 | 5 |
| op3 files unchanged | blob ids (hash-object / rev-parse / ls-files -s) | 55 | 2026-11-19 | 2026-12-20 | rules: git rev-parse HEAD:f == git hash-object f (blob ids), not in numstat ; lane staged == scratch bytes | R822;R830;R838;R852;R874;R878 (ASSUMPTIONS READ);R879 | 54 |
| op4 old content kept | byte prefix (startswith / [:len]) | 60 | 2026-10-30 | 2026-12-20 | worktree plan startswith HEAD plan | R742 | 60 |
| op4 old content kept | another | 9 | 2026-10-31 | 2026-12-09 | each removed line's m[:-2] is the head of some added line ending ' \|' | R763(c);R844 | 9 |
| op4 old content kept | whole text or line-list equality with an expected build | 93 | 2026-10-31 | 2026-12-20 | plan[:i]==old[:i] and plan[i+rlen:]==old[i:] (one region inserted) | R769;R776;R777;R794(i);R830;R838;R852;R874;R878 (ASSUMPTIONS READ) | 92 |
| op4 old content kept | name-status 'A' | 5 | 2026-11-02 | 2026-11-10 | name-status every line 'A\t' | - | 5 |
| op4 old content kept | numstat removed count == 0 | 20 | 2026-11-14 | 2026-12-19 | numstat removed '0' for every file | - | 20 |
| op5 line-count sum | newline count / len(lines) against HEAD + numstat | 119 | 2026-10-30 | 2026-12-20 | plan lines == 12476 (typed) + N - 0; numstat + == N | R763(c);R769;R772(c);R794(i);R838;R852;R874;R878 (ASSUMPTIONS READ) | 118 |
| op5 line-count sum | against a typed base count | 2 | 2026-10-30 | 2026-11-02 | plan lines == 12700 (typed) + N - 0 | R742 | 2 |
| op5 line-count sum | another | 4 | 2026-10-31 | 2026-12-09 | rules file line count == item-0 file's | R844 | 4 |
| op6 count of a kind before/after | 'ends at' lines | 125 | 2026-10-30 | 2026-12-19 | '**Block n.**' heads in region == [143,144]; ends-at lines in order, each once | R742;R769;R776;R777;R794(i);R838;R852;R874;R878 (ASSUMPTIONS READ) | 124 |
| op6 count of a kind before/after | another kind | 23 | 2026-10-31 | 2026-11-23 | count of 'RUN_CALL_ENDING_DETAILS = (' and the detail literal == 1 in the worktree file | - | 23 |
| op6 count of a kind before/after | '**Block' heads | 1 | 2026-10-31 | 2026-10-31 | fixed phrases once ('Session 12ab closed.', the 12ac block) | - | 1 |
| op6 count of a kind before/after | six-cell '\| INT-' rows | 4 | 2026-11-23 | 2026-12-20 | '\| INT-' six-cell rows before and after | R830 | 4 |
| op6 count of a kind before/after | '*Dated' lines | 1 | 2026-12-20 | 2026-12-20 | lines beginning "*Dated line, no note (R869(c), SL2), " HEAD + 1 | - | 1 |
| op7 row found after insertion | by position (index, offset, hunk headers, line number) | 43 | 2026-10-30 | 2026-12-20 | blocks split by position of the second block head | R769;R830;R838;R852;R874;R878 (ASSUMPTIONS READ) | 42 |
| op7 row found after insertion | by content | 44 | 2026-10-30 | 2026-12-20 | region split at '\n**Block 137.**' | R742;R776;R777;R794(i) | 44 |
| op7 row found after insertion | another | 3 | 2026-12-10 | 2026-12-18 | clause located by AST (except <sdk>.RateLimitError in run), lines outside it compared | - | 3 |
| op8 diff lines read | F2 (startswith '-' and not '---') | 71 | 2026-10-30 | 2026-12-18 | F2 over splitlines (startswith('-') and not '---') | R742;R776;R777;R794(i);R830;R838;R844;R852;R874;R878 (ASSUMPTIONS READ) | 70 |
| op8 diff lines read | F3 or F3-like split by sign | 8 | 2026-10-31 | 2026-11-09 | another: l and l[0] in '+-' and l[:3] not in ('+++','---') over split('\n') (F3's test on split, not splitlines) | R763(c) | 8 |
| op8 diff lines read | own: l[:1] in '+-' (passes the empty string) | 2 | 2026-10-31 | 2026-12-18 | another: l and l[0] in '+-' and l[:3] not in ('+++','---') over split('\n') (plan and CLAUDE.md) | - | 2 |
| op8 diff lines read | another own filter | 8 | 2026-10-31 | 2026-12-18 | hunk headers only, regex ^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@ | R772(c) | 8 |
| op8 diff lines read | numstat only, no diff line read | 20 | 2026-11-14 | 2026-11-23 | numstat removed == 0 only | - | 20 |
| op8 diff lines read | F1 (startswith '+'/'-' with headers) | 1 | 2026-12-18 | 2026-12-18 | F1/F3 hybrid: l[:1] in "+-" and l[:3] not in ("+++","---") over split("\n") with no empty guard: "" passes ("" in "+-" is True) | R875 | 1 |
| op8 diff lines read | checklib.read_diff | 1 | 2026-12-19 | 2026-12-19 | is checklib read_diff (hunk-count reader; refuses binary/combined/miscounted) | - | 0 |
| op9 value from another file by pattern | another | 47 | 2026-10-30 | 2026-12-20 | meta json fields; fence between ```text and ``` | R776;R777;R874;R879 | 47 |
| op9 value from another file by pattern | split of a TSV/map/argv field | 28 | 2026-10-31 | 2026-12-18 | row id = removed line .split(' \|')[0] | R763(c);R822 | 28 |
| op9 value from another file by pattern | regex over the brief or a report | 95 | 2026-10-31 | 2026-12-20 | append log regex '\+(\d+)' summed; row ids = removed line .split(' \|')[0]; block json 'report' 40-hex | R769;R771;R794(i);R838;R852;R878 (ASSUMPTIONS READ) | 94 |
| op10 hash vs typed | against argv or a value typed in the check | 85 | 2026-10-30 | 2026-12-20 | r737.txt sha256/bytes/lines typed; lane_line sha typed; closeout hash typed | R742;R763(c);R769;R771;R776;R777;R794(i) | 84 |
| op10 hash vs typed | another | 22 | 2026-10-30 | 2026-12-19 | ruling files sha256/bytes/lines vs meta json | R874;R875;R879 | 22 |
| op10 hash vs typed | against values read from the brief | 49 | 2026-11-19 | 2026-12-20 | rulings and brief index blob sha256/bytes/lines == typed HASH ; rules sha == typed | R838;R852;R878 (ASSUMPTIONS READ) | 48 |
| op11 tool run, line read | another | 27 | 2026-10-30 | 2026-12-18 | render_cell imported; its output == the cell | R742;R772(c);R874 | 27 |
| op11 tool run, line read | printed line read ('byte-identical True' / 'in sync' / 'wrote') | 34 | 2026-10-30 | 2026-12-20 | engine.tools.inventory --check: exit 0 and 'in sync' in stdout | R771;R838;R852;R878 (ASSUMPTIONS READ) | 33 |
| op11 tool run, line read | exit code only | 100 | 2026-10-31 | 2026-12-18 | engine.tools.inventory --check exit code | R769;R776;R777;R794(i);R875 | 100 |
| op12 line pairs classed | diff hunks classed | 8 | 2026-10-31 | 2026-11-09 | rules-file hunks: HEADER / NAMED_BY / NEW_SECTION / OTHER; counts == args | R776;R777 | 8 |
| op12 line pairs classed | whole-file line pairs zipped and classed | 8 | 2026-11-09 | 2026-12-20 | '+' lines paired 'if is_run_fault(exc):' / 'raise' by indent; rest == typed list | - | 8 |
| op12 line pairs classed | another | 4 | 2026-11-14 | 2026-11-19 | R766(b) classification: preface/section split on '## '/'# Tier'; header lines ('- Plan blob:' etc), Named-by append, new section, other ; header==3, new_section | - | 4 |
| op13 scan for paths/literals | forbidden path prefixes not staged | 29 | 2026-10-30 | 2026-12-14 | all staged under 12aa_open/ | R830 | 27 |
| op13 scan for paths/literals | another | 44 | 2026-10-30 | 2026-12-12 | 40-char hashes in header rev-parsed | R769;R771;R776;R777 | 44 |
| op13 scan for paths/literals | literal scan over tokens | 10 | 2026-10-31 | 2026-12-20 | no 'recommend\|should choose\|we should' (regex \b...\b, case-insensitive) in the record | R844;R882 | 10 |
| op13 scan for paths/literals | home-path regex with own-lane prefix list (scan_d12 lineage) | 31 | 2026-11-20 | 2026-12-20 | scratch-path regex (?:~\|/home/ankitsarin)/scratch/[A-Za-z0-9_.\-/{},*]+ over INV, plan block, brief | R822 | 31 |


Ways that can pass wrongly on a stated input (readings, not tests):
- **F2** (`startswith("-") and not startswith("---")`) drops a removed content line whose text begins `--`. It is the latent fault R878 names.
- **`l[:1] in "+-"`** passes the empty string, which counts the diff's empty last line (R830, R844, R875).
- **`ls-files --others --exclude-standard`** never sees a git-ignored file.
- **`run()` without `check=True`**, and a shell `-z "$(…)"` test, read a failed git command as "nothing changed".
- **Staged names read with `--name-only`** do not tell an added file from a modified or deleted one.
- **An expected set built from the destination's own listing** makes a stray file expected and passes a missing one.
- **An expected plan built by re-running the edit's own inputs**, or from `transcribe_ruling`'s own output, proves agreement with those inputs, not that they are right.
- **A tool accepted on its exit code alone** ignores what it printed.
- **A scan's own-lane test by `startswith`, with no boundary**, counts `evidence-engine-x` or any `scratch/12…` path as this lane's. scan_d12 also always exits 0.
- **A negative control that is skipped when there is nothing to hold out**, or a filter self-test that is printed but not asserted, proves nothing on that run.

### 3e — what an item 0 has held

98 item-0 commits from 12aa to today, found by the subject "item 0" and a 12a?- task, in 42 distinct combinations of kinds. The kinds are CC's reading, computed by `helpers/item0_kinds.py`:
- from the plan's added and removed lines (`git show --unified=0`): a block, several blocks, an SL2 dated line, a dated units or fix line, INT- rows changed or added, plan lines removed;
- from the commit's other paths: a ruling file, a brief file, a lane-line copy, an id or gloss, the rules file regenerated, an addendum, another file (A or M).

| kind of element | item-0 commits holding it |
|---|---|
| other file A | 169 |
| ruling file | 96 |
| brief file | 74 |
| block | 66 |
| blocks | 30 |
| INT rows changed | 25 |
| dated units/fix line | 21 |
| lane-line copy | 17 |
| id/gloss | 17 |
| rules regenerated | 17 |
| plan lines removed | 12 |
| other file M | 7 |
| INT rows added | 5 |
| SL2 dated line | 2 |


| combination of kinds (CC's reading) | item-0 commits | last |
|---|---|---|
| block + brief file + ruling file | 15 | 2026-12-19 |
| INT rows changed + block + brief file + dated units/fix line + ruling file | 7 | 2026-12-11 |
| INT rows changed + block + brief file + ruling file | 7 | 2026-12-16 |
| block + brief file + lane-line copy + ruling file | 7 | 2026-12-16 |
| blocks + ruling file | 6 | 2026-10-31 |
| block + brief file + dated units/fix line + plan lines removed + ruling file | 4 | 2026-11-09 |
| block + ruling file | 4 | 2026-11-02 |
| blocks + brief file + ruling file | 4 | 2026-11-23 |
| INT rows changed + blocks + brief file + dated units/fix line + ruling file | 3 | 2026-12-18 |
| block + lane-line copy + ruling file | 3 | 2026-11-02 |
| INT rows added + block + brief file + plan lines removed + ruling file | 2 | 2026-11-09 |
| block + brief file + id/gloss + rules regenerated + ruling file | 2 | 2026-12-18 |
| block + brief file + plan lines removed + ruling file | 2 | 2026-11-11 |
| block + id/gloss + lane-line copy + rules regenerated + ruling file | 2 | 2026-11-09 |
| blocks + brief file + id/gloss + rules regenerated + ruling file | 2 | 2026-12-20 |
| blocks + id/gloss + rules regenerated + ruling file | 2 | 2026-10-31 |
| INT rows added + block + brief file + dated units/fix line + ruling file | 1 | 2026-11-20 |
| INT rows added + block + id/gloss + other file M + rules regenerated + ruling file | 1 | 2026-10-31 |
| INT rows added + block + id/gloss + plan lines removed + rules regenerated + ruling file | 1 | 2026-11-02 |
| INT rows changed + block + brief file + dated units/fix line + other file M + ruling file | 1 | 2026-11-20 |
| INT rows changed + block + brief file + other file A + ruling file | 1 | 2026-12-18 |
| INT rows changed + block + ruling file | 1 | 2026-10-31 |
| INT rows changed + blocks + brief file + dated units/fix line + id/gloss + rules regenerated + ruling file | 1 | 2026-12-17 |
| INT rows changed + blocks + brief file + id/gloss + other file M + rules regenerated + ruling file | 1 | 2026-11-29 |
| INT rows changed + blocks + brief file + ruling file | 1 | 2026-11-29 |
| INT rows changed + blocks + dated units/fix line + id/gloss + rules regenerated + ruling file | 1 | 2026-11-01 |
| INT rows changed + blocks + dated units/fix line + ruling file | 1 | 2026-11-02 |
| SL2 dated line + block + brief file + id/gloss + rules regenerated + ruling file | 1 | 2026-12-18 |
| SL2 dated line + brief file | 1 | 2026-12-20 |
| block + brief file + id/gloss + lane-line copy + rules regenerated + ruling file | 1 | 2026-12-17 |
| block + brief file + id/gloss + plan lines removed + rules regenerated + ruling file | 1 | 2026-11-09 |
| block + brief file + other file A + ruling file | 1 | 2026-11-19 |
| block + brief file + other file M + ruling file | 1 | 2026-12-18 |
| blocks + brief file + dated units/fix line + lane-line copy + ruling file | 1 | 2026-12-12 |
| blocks + brief file + dated units/fix line + other file A + plan lines removed + ruling file | 1 | 2026-11-09 |
| blocks + brief file + id/gloss + lane-line copy + rules regenerated + ruling file | 1 | 2026-11-19 |
| blocks + brief file + lane-line copy + other file M + ruling file | 1 | 2026-12-10 |
| blocks + brief file + lane-line copy + ruling file | 1 | 2026-12-19 |
| blocks + brief file + other file A + ruling file | 1 | 2026-11-19 |
| blocks + other file M + plan lines removed + ruling file | 1 | 2026-10-31 |
| blocks + other file M + ruling file | 1 | 2026-10-30 |
| brief file | 1 | 2026-12-19 |


<details><summary>Every item-0 commit with its kinds</summary>

| commit | date | task | kinds |
|---|---|---|---|
| 6cb3336 | 2026-10-30 | 12aa-OPEN item 0 | block, lane-line copy, ruling file |
| 697f0db | 2026-10-30 | 12aa-U20A item 0 | blocks(2), ruling file |
| da8d7f5 | 2026-10-30 | 12aa-U20P item 0 | blocks(2), ruling file |
| df92bf1 | 2026-10-30 | 12aa-U20B item 0 | blocks(2), ruling file |
| e3d303d | 2026-10-30 | 12aa-U20C item 0 | block, ruling file |
| 8cca7b0 | 2026-10-30 | 12aa-SETUP item 0 | blocks(2), other file M:12aa_U20C_C2.md, ruling file |
| afd179e | 2026-10-31 | 12aa-CLOSE item 0 | block, ruling file |
| e397be4 | 2026-10-31 | 12ab-OPEN item 0 | block, lane-line copy, ruling file |
| 565ea6f | 2026-10-31 | 12ab-TOOLS item 0 | blocks(3), ruling file |
| 5738cef | 2026-10-31 | 12ab-RULES item 0 | block, ruling file |
| fa44c9e | 2026-10-31 | 12ab-ADOPT item 0 | blocks(2), id/gloss, rules regenerated, ruling file |
| 42e21de | 2026-10-31 | 12ab-U21A item 0 | blocks(2), ruling file |
| 07bea9c | 2026-10-31 | 12ab-U21P item 0 | INT rows added(1), block, id/gloss, other file M:12ab_U21A.md, rules regenerated, ruling file |
| a34cc71 | 2026-10-31 | 12ab-U21B item 0 | blocks(4), ruling file |
| 52be363 | 2026-10-31 | 12ab-CLOSE item 0 | blocks(3), other file M:CLAUDE.md, plan lines removed(2), ruling file |
| bc1da26 | 2026-10-31 | 12ac-OPEN item 0 | block, id/gloss, lane-line copy, rules regenerated, ruling file |
| 718ef7f | 2026-10-31 | 12ac-U22A item 0 | blocks(2), id/gloss, rules regenerated, ruling file |
| bb224fd | 2026-10-31 | 12ac-U22B item 0 | INT rows changed(1), block, ruling file |
| 95873b5 | 2026-11-01 | 12ac-CLOSE item 0 | INT rows changed(1), blocks(9), dated units/fix line, id/gloss, rules regenerated, ruling file |
| 483ecbb | 2026-11-02 | 12ad-OPEN item 0 | block, lane-line copy, ruling file |
| c83b0d5 | 2026-11-02 | 12ad-U23A item 0 | block, ruling file |
| 10a64eb | 2026-11-02 | 12ad-U23B item 0 | INT rows added(2), block, id/gloss, plan lines removed(1), rules regenerated, ruling file |
| 2f73fd6 | 2026-11-02 | 12ad-CLOSE item 0 | INT rows changed(1), blocks(2), dated units/fix line, ruling file |
| ca9d348 | 2026-11-09 | 12ae-OPEN item 0 | block, id/gloss, lane-line copy, rules regenerated, ruling file |
| 2b0badd | 2026-11-09 | 12ae-U24A item 0 | block, brief file, id/gloss, plan lines removed(1), rules regenerated, ruling file |
| b8becaa | 2026-11-09 | 12ae-U24B item 0 | INT rows added(1), block, brief file, plan lines removed(2), ruling file |
| d488573 | 2026-11-09 | 12ae-U25A item 0 | blocks(2), brief file, dated units/fix line, other file A:collected_ids.txt, other file A:durations_12ae_u24b.txt, other file A:gate.log, other file A:gate_exit.txt, other file A:gate_launch.txt, other file A:gate_rc.txt, other file A:gate_wall.txt, other file A:host_snapshot.sh, other file A:host_snapshot_after_gate.txt, other file A:host_snapshot_before_gate.txt, other file A:id_and_durations_compare.txt, other file A:launch_line.txt, other file A:ollama_reads.sh, other file A:ollama_reads_after.txt, other file A:ollama_reads_before.txt, other file A:run_gate.sh, other file A:temp_root_after.txt, other file A:temp_root_before.txt, other file A:tree_at_launch.txt, plan lines removed(1), ruling file |
| 4a4c850 | 2026-11-09 | 12ae-U25B item 0 | INT rows changed(1), block, brief file, ruling file |
| 5e38485 | 2026-11-09 | 12ae-U26A item 0 | INT rows changed(1), block, brief file, dated units/fix line, ruling file |
| e89d602 | 2026-11-09 | 12ae-U26B item 0 | block, brief file, plan lines removed(2), ruling file |
| dd1b0b5 | 2026-11-09 | 12ae-U27A item 0 | block, brief file, dated units/fix line, plan lines removed(1), ruling file |
| 76cfd4e | 2026-11-09 | 12ae-U27B item 0 | INT rows added(1), block, brief file, plan lines removed(1), ruling file |
| c4e13f6 | 2026-11-09 | 12ae-U28A item 0 | block, brief file, dated units/fix line, plan lines removed(2), ruling file |
| 6bfbe36 | 2026-11-09 | 12ae-U28B item 0 | block, brief file, dated units/fix line, plan lines removed(2), ruling file |
| df3e721 | 2026-11-09 | 12ae-CLOSE item 0 | block, brief file, dated units/fix line, plan lines removed(2), ruling file |
| 91a619b | 2026-11-10 | 12af-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| 9b9f3d6 | 2026-11-11 | 12af-U40A item 0 | block, brief file, ruling file |
| 27fda1c | 2026-11-11 | 12af-U40B item 0 | block, brief file, plan lines removed(2), ruling file |
| ffc6c38 | 2026-11-11 | 12af-U29A item 0 | INT rows changed(1), block, brief file, dated units/fix line, ruling file |
| 95ce15f | 2026-11-11 | 12af-U29B item 0 | INT rows changed(1), block, brief file, ruling file |
| faa6729 | 2026-11-11 | 12af-U30A item 0 | INT rows changed(1), block, brief file, dated units/fix line, ruling file |
| 4884bc3 | 2026-11-11 | 12af-CLOSE item 0 | INT rows changed(1), block, brief file, ruling file |
| 16cb307 | 2026-11-14 | 12ag-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| dcf623e | 2026-11-14 | 12ag-N46A item 0 | blocks(2), brief file, id/gloss, rules regenerated, ruling file |
| 12c1108 | 2026-11-14 | 12ag-GATEUNIT-A item 0 | blocks(2), brief file, ruling file |
| b7e5fb1 | 2026-11-14 | 12ag-GATEUNIT-B item 0 | block, brief file, id/gloss, rules regenerated, ruling file |
| e329ced | 2026-11-14 | 12ag-CLOSE item 0 | blocks(2), brief file, ruling file |
| 34ff8a7 | 2026-11-19 | 12ah-OPEN item 0 | blocks(2), brief file, id/gloss, lane-line copy, rules regenerated, ruling file |
| 6dc36b3 | 2026-11-19 | 12ah-OLRA-REC item 0, resumed under R814 | blocks(2), brief file, other file A:12ah_OLRA.md, other file A:12ah_OLRA_add1.md, other file A:OLR-1_REPORT.md, other file A:SHA256SUMS, other file A:SHA256SUMS_add1, other file A:SHA256SUMS_close, other file A:g4_add1_ollama_journal.txt, other file A:g4_ollama_journal.txt, other file A:g4_window_end.txt, other file A:ledger_ee_at_HEAD.txt, other file A:ledger_ee_at_a2bbd81.txt, other file A:olr1_sha_before.txt, other file A:primer_41_45_at_HEAD.txt, other file A:primer_41_45_at_a2bbd81.txt, other file A:q10_7c74c2b_primer_diff.txt, other file A:q10_commits.txt, other file A:q11_callers.txt, other file A:q11_grep_raw.txt, other file A:q2_entry_census.json, other file A:q2_grep_raw.txt, other file A:q2_restart_reach.txt, other file A:q6_test_grep.txt, other file A:q7_text_grep.txt, other file A:rec_credential_scan.txt, other file A:rec_credential_scan_work.txt, other file A:rec_scan.py, other file A:rec_work_refs.txt, ruling file |
| 9fed148 | 2026-11-19 | 12ah-CLOSE item 0 | block, brief file, ruling file |
| 7ff68fe | 2026-11-19 | 12ai-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| bec3545 | 2026-11-19 | 12ai-SCRI-RECA item 0 | block, brief file, ruling file |
| 483969d | 2026-11-19 | 12ai-SCRI-REC item 0 | block, brief file, other file A:12aa-close__clone.txt, other file A:12aa-open__clone.txt, other file A:12aa-u20c__bt_sweep__test_t6_git_state_reads_the_st0__repo.txt, other file A:12ab-close__clone.patch, other file A:12ab-close__clone.txt, other file A:12ab-open__clone.txt, other file A:12ab-u21b__parent.txt, other file A:12ab-u21p__clone.patch, other file A:12ab-u21p__clone.txt, other file A:12ac-close__clone.patch, other file A:12ac-close__clone.txt, other file A:12ac-open__recount__clone.txt, other file A:12ad-close__recount__clone.txt, other file A:12ad-open__recount__clone.txt, other file A:12ae-close__pre_clone.patch, other file A:12ae-close__pre_clone.txt, other file A:12ae-close__recount.txt, other file A:12ae-open__recount__clone.txt, other file A:12ae-u24b__invclone.patch, other file A:12ae-u24b__invclone.txt, other file A:12af-close__clone.txt, other file A:12af-open__recount.txt, other file A:12af-u29a__clone.patch, other file A:12af-u29a__clone.txt, other file A:12af-u30a__clone.patch, other file A:12af-u30a__clone.txt, other file A:12ag-close__clone.txt, other file A:12ag-n46a__regen_clone.patch, other file A:12ag-n46a__regen_clone.txt, other file A:12ag-open__recount.txt, other file A:12ah-close__clone.txt, other file A:12ah-open__recount.txt, other file A:12ai_SCRI.md, other file A:12ai_SCRI_RECA.md, other file A:12r-open__pc_clone.patch, other file A:12r-open__pc_clone.txt, other file A:12s-close__clone.txt, other file A:12s-close__clone2.patch, other file A:12s-close__clone2.txt, other file A:12s-open__clone.patch, other file A:12s-open__clone.txt, other file A:12s-open__clone_head.txt, other file A:12s-u14b__clone.patch, other file A:12s-u14b__clone.txt, other file A:12s-u14b__oldclone.patch, other file A:12s-u14b__oldclone.txt, other file A:12s-u15a__clone.patch, other file A:12s-u15a__clone.txt, other file A:12t-close__clone.txt, other file A:12t-open__clone.txt, other file A:12t-u15b__prefix.txt, other file A:12u-close__clone.patch, other file A:12u-close__clone.txt, other file A:12u-open__clone.txt, other file A:12u-u16b__checkout.txt, other file A:12v-close__clone.txt, other file A:12v-open__clone.txt, other file A:12v-u37b__clone.txt, other file A:12v-u38a__clone.txt, other file A:12v-u38b__clone.txt, other file A:12w-close__clone.patch, other file A:12w-close__clone.txt, other file A:12w-open__clone.txt, other file A:12w-u17b__census__basetemp__test_t6_git_state_reads_the_st0__repo.txt, other file A:12w-u17b__clone.patch, other file A:12w-u17b__clone.txt, other file A:12x-close__clone.txt, other file A:12x-open__clone.txt, other file A:12x-u39b__clone.txt, other file A:12x-u39c__clone.txt, other file A:12y-close__clone.txt, other file A:12y-open__clone.txt, other file A:12z-close__clone.txt, other file A:12z-open__clone.txt, other file A:2a_listing.tsv, other file A:2a_open_listing.tsv, other file A:3a_names_by_file.tsv, other file A:3b_distinct_paths.tsv, other file A:3b_paths_by_group_file.tsv, other file A:3c_citations_by_source.tsv, other file A:3c_scri_md_refs.tsv, other file A:3d_s4_records_with_committed_copy_entries.tsv, other file A:3d_s4_records_with_committed_copy_kinds.tsv, other file A:3d_s4_records_without_committed_copy_entries.tsv, other file A:3d_s4_records_without_committed_copy_kinds.tsv, other file A:3e_mainstatus_ignored.tsv, other file A:3e_untracked_ignored_names.tsv, other file A:3f_patch_numstat.tsv, other file A:3g_groups.tsv, other file A:3h_evidence_listed.tsv, other file A:SHA256SUMS, other file A:assemble.py, other file A:census.py, other file A:control_rerun.txt, other file A:g1_after.tsv, other file A:g1_before.tsv, other file A:g1_diff.txt, other file A:g1_mainstatus_after.txt, other file A:g1_mainstatus_before.txt, other file A:g3_match_proof.txt, other file A:g3_random.bin, other file A:g4_numstat_check.tsv, other file A:kinds.py, other file A:rec_scan_reca_set.txt, other file A:reca_credential_scan.txt, other file A:recount_12ae_close.json, other file A:s1_toplevel.tsv, other file A:s2_citations.tsv, other file A:s3_clone_sizes.tsv, other file A:s3_clones.tsv, other file A:s3_dirty_sentences.tsv, other file A:s3_modified_files.tsv, other file A:s3_untracked_ignored.tsv, other file A:s4_entries.tsv, other file A:s4_records_with_committed_copy.tsv, other file A:s4_records_without_committed_copy.tsv, other file A:s4_unique_by_kind.tsv, other file A:s6_files.tsv, other file A:s7_class_totals.tsv, other file A:s7_classes.tsv, other file A:source_sha256.txt, ruling file |
| ee20dba | 2026-11-20 | 12ai-U41B item 0 | INT rows added(2), block, brief file, dated units/fix line, ruling file |
| b998dfb | 2026-11-20 | 12ai-U30B item 0 | INT rows changed(2), block, brief file, dated units/fix line, ruling file |
| f4427d5 | 2026-11-20 | 12ai-CLNA item 0 | INT rows changed(2), block, brief file, dated units/fix line, other file M:CLAUDE.md, ruling file |
| 3a65641 | 2026-11-20 | 12ai-CLNB item 0 | block, brief file, ruling file |
| 45980ce | 2026-11-20 | 12ai-CLOSE item 0 | block, brief file, ruling file |
| 46339be | 2026-11-23 | 12aj-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| fed257b | 2026-11-23 | 12aj-U31A item 0 | blocks(2), brief file, ruling file |
| 0c6a7b7 | 2026-11-23 | 12aj-U31R item 0 | block, brief file, ruling file |
| bc42a1f | 2026-11-23 | 12aj-CLOSE item 0 | blocks(4), brief file, ruling file |
| 9bd5f2c | 2026-11-29 | 12ak-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| 807fe9d | 2026-11-29 | 12ak-U31B item 0 | INT rows changed(1), blocks(3), brief file, id/gloss, other file M:CLAUDE.md, rules regenerated, ruling file |
| cdcec11 | 2026-11-29 | 12ak-U32A item 0 | INT rows changed(3), block, brief file, dated units/fix line, ruling file |
| 3e53da6 | 2026-11-29 | 12ak-U32B item 0 | INT rows changed(1), blocks(2), brief file, ruling file |
| 7265c08 | 2026-11-30 | 12ak-CLOSE item 0 | INT rows changed(1), block, brief file, dated units/fix line, ruling file |
| 44695ed | 2026-12-09 | 12al-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| 7cb7065 | 2026-12-09 | 12al-U33A item 0 | block, brief file, ruling file |
| 6729814 | 2026-12-09 | 12al-U33B item 0 | INT rows changed(1), block, brief file, ruling file |
| 0fa9748 | 2026-12-10 | 12al-CLOSE item 0 | INT rows changed(1), blocks(2), brief file, dated units/fix line, ruling file |
| 0b67dbd | 2026-12-10 | 12am-OPEN item 0 | blocks(3), brief file, lane-line copy, other file M:band_computation.txt, ruling file |
| 0727590 | 2026-12-10 | 12am-U34A item 0 | block, brief file, ruling file |
| 3d6c63e | 2026-12-10 | 12am-U34B item 0 | INT rows changed(1), block, brief file, ruling file |
| b2a477a | 2026-12-11 | 12am-CLOSE item 0 | INT rows changed(1), block, brief file, dated units/fix line, ruling file |
| 4e9e269 | 2026-12-12 | 12an-OPEN item 0 | blocks(2), brief file, dated units/fix line, lane-line copy, ruling file |
| 8d632cf | 2026-12-12 | 12an-U35A item 0 | block, brief file, ruling file |
| 7abb920 | 2026-12-13 | 12an-U35B item 0 | INT rows changed(1), block, brief file, ruling file |
| 2fa8c13 | 2026-12-15 | 12an-CLOSE item 0 | INT rows changed(1), blocks(4), brief file, dated units/fix line, ruling file |
| b50ec7c | 2026-12-16 | 12ao-OPEN item 0 | block, brief file, lane-line copy, ruling file |
| deb68e3 | 2026-12-16 | 12ao-U36A item 0 | block, brief file, ruling file |
| 7ef77d1 | 2026-12-16 | 12ao-U36B item 0 | INT rows changed(1), block, brief file, ruling file |
| f9f455e | 2026-12-17 | 12ao-CLOSE item 0 | INT rows changed(1), blocks(2), brief file, dated units/fix line, id/gloss, rules regenerated, ruling file |
| 0352e3e | 2026-12-17 | 12ap-OPEN item 0 | block, brief file, id/gloss, lane-line copy, rules regenerated, ruling file |
| 92aa889 | 2026-12-17 | 12ap-SORT item 0 | block, brief file, ruling file |
| b767af1 | 2026-12-18 | 12ap-TRACE item 0 | block, brief file, other file M:12ap_SORT.md, ruling file |
| 82c39f2 | 2026-12-18 | 12ap-RELANE item 0 | block, brief file, ruling file |
| 791ccca | 2026-12-18 | 12ap-OPENSCRIPT-A item 0 | block, brief file, id/gloss, rules regenerated, ruling file |
| e301d9b | 2026-12-18 | 12ap-OPENSCRIPT-B item 0 | block, brief file, ruling file |
| d214e6b | 2026-12-18 | 12ap-OPENSCRIPT-C item 0 | block, brief file, ruling file |
| 0192e88 | 2026-12-18 | 12ap-P1READ item 0 | SL2 dated line, block, brief file, id/gloss, rules regenerated, ruling file |
| 142c3a0 | 2026-12-18 | 12ap-U42 item 0 | INT rows changed(24), block, brief file, other file A:notes_12ap_u42.tsv, other file A:notes_u42.py, ruling file |
| 8282028 | 2026-12-18 | 12ap-CLOSE item 0 | INT rows changed(1), blocks(3), brief file, dated units/fix line, ruling file |
| 74df889 | 2026-12-19 | docs(session-reports): 12aq-SL1FIX item 0 | brief file |
| 9275dc7 | 2026-12-19 | 12aq-OPEN item 0 | blocks(4), brief file, lane-line copy, ruling file |
| 4dcc97e | 2026-12-19 | 12aq-CTRL item 0 | block, brief file, ruling file |
| 9713322 | 2026-12-20 | 12aq-ADOPT item 0 | blocks(2), brief file, id/gloss, rules regenerated, ruling file |
| ba8436b | 2026-12-20 | 12aq-CENSUS item 0 | SL2 dated line, brief file |

</details>

## CC's reading — what a library would have to hold, and what a declared item 0 would have to express

*CC's reading, marked so; not a recommendation between the library and a full checker.*

To replace every hand-written way that carried a fault of step 2, the library would have to hold:
1. **The staged set as (status, path) pairs from `--name-status -z`, equal to a declared list.** It carries its own negative control: a list with one more path reports false.
2. **Nothing else modified or untracked, from `status --porcelain -z`**, with ignored files a declared choice.
3. **Files unchanged by blob id**, index and working tree against HEAD.
4. **Append-only by bytes**, HEAD's file as the start of the staged file, and an insertion "one line before the last" from the two files' lines, not from a diff.
5. **The lines of a kind counted before and after** (`ends at`, `*Dated`, six-cell `| INT-`, `**Block`), the expected change declared, never a typed total.
6. **A row found by its content, never by HEAD's line number.**
7. **A diff's lines, where they must be read at all, through `checklib.read_diff` alone.** That retires F1, F2, F3 and `l[:1] in "+-"`.
8. **A value from another file by a declared label**, the label itself checked to occur once (R879).
9. **A tool run with both its exit code and its printed line read.**
10. **Line pairs of the rules file classed** (header, "Named by" append, new section).
11. **A path or literal scan with an explicit boundary rule** (no letter or digit beside; R882), carrying its negative control.
12. **Per-commit values from a values file, never carried as literals from a model check** (R742, R852, R794(i)).

What a declared item 0 would have to express, from 3e:
- **The plan's changes:** the blocks appended with their numbers and rulings; an SL2 dated line or a dated units or fix line inserted, and where; INT- rows changed, by id and by content.
- **The files:** the ruling files with their hashes; the brief file; a lane-line copy; ids and glosses with a regeneration whose changed lines are classed; any other copied file, with its source.
- **The unchanged set:** what must stay at HEAD's blob ids.

## Findings

1. **Faults (step 2):** 20 faults in 19 rulings on CC's reading, beside the record's "fourteenth". The five added are R772(c), R776, R794(i) finding 7, R822, and the latent F2 filter that R878's ASSUMPTIONS name. R838 holds two.
2. **Diff lines.** No check of the span uses `checklib.read_diff` except `checklib.py`'s own lineage and the open script. The F2 filter is the most common removed-line reader (3d).
3. **Negative controls:** 223 of 295 files have none. The D14-form checks of 12aq (OPEN, CTRL, ADOPT, CENSUS, SL1FIX) are the ones whose controls are asserted.
4. **Some checks of record opened held files to build their search strings.** On the readers' reading: 12ak-CLOSE's check_close.py, r2_scan.py, check_evidence_u31b.py and check_evidence_u32b.py. Some others wrote outside the evidence they describe:
   - 12ab-CLOSE's and 12ac-CLOSE's check_close.py wrote into a clone and ran git there;
   - check_item0_u35a.py and check_item0_u35b.py wrote copies of their output;
   - 12ao-CLOSE's item-0 check wrote two files and ran extract_rules.py over the working tree, not the index.
5. **Files with held-file names that are not on the list.** `~/scratch/12aq-open/` holds files whose basenames are held-file names (hold_snapshot.txt, lane_models_read.txt, between_sessions_read.txt, 3e_beside.txt), and the held list does not name them. They were not opened. Whether they join the list at the 12aq closeout is the closeout's.
6. **Typed literals recur across copies:** INT- row counts, "ends at" counts, gate file counts, recount figures and rules-file hashes. Each goes stale at the next change and is edited by hand at each close.

## Departures (CC's)

1. **3a's list is by name.** Checks named otherwise that a brief or report says ran were found only where the readers met them. That is the narrowest reading of "found by name and by what a brief or report says ran". The fixture and clone subtrees were pruned before listing.
2. **30 name matches were left out with the doubt stated:** pytest tests, proc_scan, the open script and its controls, and the ledger wrapper.
3. **The rows are the reader agents' reading.** CC checked their structure and the step-2 quotes, not every cell. Reader 1 wrote a helper and batch files in the session's /tmp scratchpad, outside `~/scratch/12aq-census/` (R658(c)).
4. **3d's ways are keyword rules over the readers' cells**, and its quoted line is the reader's cell.
5. **The date column** is the adding commit's date for a committed file and the mtime for a scratch file.
6. **The hold-out scan for step 4 was written new** from the 12aq-CTRL scan's rule, which was read and not copied out of its directory. It prints counts, not paths, as this brief orders.
7. **Before step 0 I said only briefly what was not read whole:** the 12aq-CTRL brief and read-out were this session's own, and 12ap-P1READ's 1a was read through its evidence file.
8. **The hold-out scan's first run over this read-out held it out on one hit:** my own glob for this lane's scratch directories, which the scan's pattern reads as another lane's scratch directory. The words were changed to name the directories plainly, the read-out was rebuilt, and the scan was run again (`~/scratch/12aq-census/4_holdout.txt` keeps both runs).

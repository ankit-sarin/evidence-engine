# 12ap-OPENSCRIPT-A — Phase A for SL1's script (R869(c))

A read-only read-out. It records what the ruling that adopts SL1's script needs:
- every step of an open and a closeout, and what SL1 does with each;
- the clauses of STANDING_RULES.md each step rests on;
- what `docs/session-reports/tools/session_open_check.py` does today;
- where each expected value comes from;
- a contract for the script, as text.

It recommends nothing as decided (R801(g)). No tool, engine file, row or gate was touched.

**Sources.**
- The two form briefs:
  - `12ap_open/brief_12ap_OPEN.md` (the last open; sha256 `3c0d371c…763a`, 1,102 lines);
  - `12ao_CLOSE/brief_12ao_CLOSE.md` (the last closeout; `c2d7f658…f0bc1`, 844 lines).
  Both were read whole, Section 2.
- `12ap_SORT/steps_12ap_sort.tsv` (`19bba729…5efc4`).
- STANDING_RULES.md at `791ccca`, the item-0 commit of this brief: 103 clauses.
- `session_open_check.py` (`49acf8aa…b5e4`, 181 lines), read whole.

In this file a name of the form `12xx_<name>/` is a directory of `docs/session-reports/session-12/`.

**Files in this directory.**
- `steps_12ap_openscript.tsv` is 2a's table. Its helper `steps_openscript.py` checks every quoted line against the clause's text and refuses on a miss. It also writes 2b's table, `clauses_12ap_openscript.tsv`, and prints `steps_openscript.txt`.
- `tool_read.py` reads the open check by its syntax tree and prints `tool_read.txt`.
- `build_md.py` re-runs every command block below on the committed paths. `--check` exits 1 if any block would change.

## The blocking answers

### 1. The steps by disposition

There are 74 lines:
- 38 for the open's steps;
- 29 for the closeout's steps;
- 7 for the wrap rows of the sort's table, which neither form brief holds.

Where one step of a form mixes two kinds of work, it is split into parts: 0h(i)–(viii), 2f(i)/(ii), the three parts of 3e, the closeout's 0(i)–(v) and 2a(i)–(vi). There are five dispositions:
- **KEEP:** one of SL1's five kept checks.
- **SCRIPT:** mechanical, so it moves into the script.
- **PACKAGE:** the recount and the row count, moved to package close.
- **DROP:** a re-read that SL1 ends.
- **UNSURE:** where the text does not settle it.

```cmd
$ cat docs/session-reports/session-12/12ap_OPENSCRIPT_A/steps_openscript.txt
STANDING_RULES.md at 791ccca: 103 sections; quotes checked: 268, all found
steps by process: {'open': 38, 'closeout': 29, 'wrap': 7} total 74
open {'KEEP': 9, 'SCRIPT': 15, 'PACKAGE': 2, 'DROP': 1, 'UNSURE': 11}
closeout {'KEEP': 1, 'SCRIPT': 10, 'PACKAGE': 1, 'UNSURE': 17}
wrap {'UNSURE': 7}
all: {'DROP': 1, 'KEEP': 10, 'SCRIPT': 25, 'UNSURE': 35, 'PACKAGE': 3}
clauses cited: 71 of 103 ; not cited: ['R86', 'R656(b)', 'R656(d)', 'R658(c)', 'R667(e)', 'R676(c)', 'R679(b)', 'R697(b)', 'R700(c)', 'R705(c)', 'R707(a)', 'R722(a)', 'R723(a)', 'R724(a)', 'R725(b)', 'R725(c)', 'R727(a)', 'R730(c)', 'R732(d)', 'R733(a)', 'R736(c)', 'R746(d)', 'R750(c)', 'R752(d)', 'R756(b)', 'R869(b)', 'R869(c)', 'R869(d)', 'R25', 'R26', 'R71', 'R601']
verdicts: {'shapes open FORM, which SL1 removes from the open, and orders none of it': 1, 'not settled': 38, 'left standing for its KEEP steps; moves into the script for its SCRIPT steps': 3, 'moves into the script': 11, 'shapes open 3c, which SL1 removes from the open, and orders none of it': 4, 'would need amending when the script is adopted': 1, 'amended by R869(d) already': 1, 'left standing': 12}
would need amending: ['R747(b)']
shape a removed step only: ['R784(g)', 'R753(d)', 'R672(f)', 'R678(f)', 'R714(c)']
```

The steps of each disposition, by process:

```cmd
$ cd docs/session-reports/session-12/12ap_OPENSCRIPT_A && for d in KEEP SCRIPT PACKAGE DROP UNSURE; do for p in open closeout wrap; do s=$(awk -F'\t' -v d=$d -v p=$p 'NR>1 && $5==d && $1==p {printf "%s, ", $2}' steps_12ap_openscript.tsv); [ -n "$s" ] && echo "$d $p: ${s%, }"; done; done
KEEP open: 0a, 0b, 0f, 0h(v), 1b, 2f(ii), 3e(hold), 3e(gate), 3e(band)
KEEP closeout: 0(v)
SCRIPT open: 0c, 0e, 0g, 0h(i), 0h(ii), 0h(iii), 0h(iv), 0h(vi), 0h(vii), 0h(viii), 0i, 3a, 3a2, 3b, 3f
SCRIPT closeout: 0(i), 0(iii), 0(iv), 2a(i), 2a(ii), 2a(iii), 2a(iv), 2a(v), 2a(vi), 2b
PACKAGE open: 3c, 3d
PACKAGE closeout: 2c
DROP open: FORM
UNSURE open: 0d, 1a, 2a, 2b, 2c, 2c2, 2c3, 2d, 2e, 2f(i), 4
UNSURE closeout: FORM, 0(ii), 1a, 1b, 1c, 1d, 1e, 1f-1g, 1h, 1i, 1j, 1k, 2d, 2e, 2f, 2g, 2h
UNSURE wrap: R865(g), /wrap steps 0 and 1, /wrap step 2, /wrap step 4, /wrap step 4b, /wrap step 4c, /wrap step 5
```

**What the counts say.**
- **DROP is one step:** the open's re-read of the form briefs, which SL1 ends in so many words.
- **PACKAGE is three steps:** the open's recount (3c) and R510 count (3d), and the closeout's 2c.
- **KEEP is ten steps:** the five kept checks as the form spreads them over its steps (0a, 0b, 0f, 0h(v), 1b, 2f(ii), the three parts of 3e), plus the closeout's fingerprint. The closeout's fingerprint is kept by SL4's words, not SL1's.
- **SCRIPT is 25 steps:** the readings and comparisons against committed files.
- **UNSURE is 35 steps, from four gaps in the text:**
  - **Item 0.** The steps that write and check item 0 (the ruling, the block, the rules files, the brief, the check, the commit). SL1 keeps the ruling in the brief and does not place these steps.
  - **"The repository's state" names one repository.** It is not said whether claude-config's commit classing (0d, closeout 0(ii)) is that repository's state, or whether the classing is mechanical.
  - **"The scheduled jobs read against the expected nightly."** The health job has no expected nightly (1a). Who writes the expected nightly is not said (closeout 2e).
  - **The closeout's record and prose steps, and the wrap.** SL1 names the closeout in its heading and says nothing of these steps. Its re-read sentence names "each open" only, so the closeout's FORM step is UNSURE.

### 2. The clauses that would need amending when the script is adopted

The quoted words: R869(d), "Where a clause of the rules file orders a step at every open that SL1 removes, it stands until the ruling that adopts SL1's script names it and amends it." SL1 removes three steps from the open: the FORM re-read (DROP), and the recount and the R510 count (PACKAGE). Of the clauses those three steps cite, the ones whose quoted words order the step (and not only shape how it is done) are set in the helper's `ORD`, a reading of each quoted line.

```cmd
$ cd docs/session-reports/session-12/12ap_OPENSCRIPT_A && awk -F'\t' 'NR>1 && (index($3,"would need")==1 || index($3,"amended by")==1 || index($3,"shapes")==1) {print $1 ": " $3}' clauses_12ap_openscript.tsv
R672(f): shapes open 3c, which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read); for its other steps: moves to package close: every step it governs is PACKAGE
R678(f): shapes open 3c, which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read); for its other steps: moves to package close: every step it governs is PACKAGE
R714(c): shapes open 3c, which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read); for its other steps: not settled: it governs a step whose disposition is UNSURE
R747(b): would need amending when the script is adopted (R869(d)): it orders open 3c, open 3d, which SL1 removes from the open
R753(d): shapes open 3c, which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read); for its other steps: not settled: it governs a step whose disposition is UNSURE
R784(g): shapes open FORM, which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read); for its other steps: not settled: it governs a step whose disposition is UNSURE
R510: amended by R869(d) already ("Each close" reads as each package close)
```

- **R747(b) is the one clause that would need amending at adoption.** Its words make "the recount, the R510 count, the nightly's ids against the expected set and the health job's journal read" explicit steps of an open "until the script covers them". For the recount and the R510 count, SL1 moves them to package close, so R747(b) orders a step SL1 removes from the open. For the nightly's ids and the health journal read, R747(b)'s own words end the explicit step once a script covers it.
- **R510 is already amended**, by R869(d) itself.
- **Five clauses shape a removed step and order none of it.** R784(g)'s (iv), R672(f), R678(f), R714(c) and R753(d)'s (ii) go with the recount to package close, or out with the re-read.
- **No clause of the file orders the re-read whole of the form briefs.** The briefs cite rulings outside the file for it: R835(d) in both form briefs, and R860(d) and R863(h) in the closeout's.

### 3. What the existing tool covers

`session_open_check.py` runs 14 sections from one expected file. It prints MATCH, MISMATCH or READING for every value, and prints SKIPPED for a section the file omits. It exits 0 only with no mismatch. Read by its syntax tree:

```cmd
$ head -2 docs/session-reports/session-12/12ap_OPENSCRIPT_A/tool_read.txt
session_open_check.py at 791ccca: sha256 49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4, 181 lines
SECTIONS: 14 repos, plan, fingerprint, hashes, pins, dbchecks, retention, probe_scratch, stage, nightly, health, ollama, temp_root, cc_sessions
```

| Section (lines) | Input keys | What it checks | 2a step(s) it covers | What it does not cover there |
| --- | --- | --- | --- | --- |
| repos (38–46) | path, head, parent, status, worktrees | runs `git fetch -q`; HEAD and HEAD^ equal to the expected strings; `status --porcelain` equal to a list; `HEAD...@{u}` "0 0"; the worktree count | open 0b (KEEP), closeout 0(i); claude-config's HEAD and status in 0d / 0(ii) | cat-file -e (R783(d)); the engine tree's diff; the commit classing; refs before the fetch (0h(v)); "clean but for other lanes' rows" (an exact list only) |
| plan (49–52) | path, sha256, bytes, lines, last_line | the four values | open 0c, in part | the "ends at", "*Dated " and six-cell INT- counts; listings |
| fingerprint (55–57) | db, record | `db_fingerprint --compare` IDENTICAL | the fingerprint (KEEP) | — |
| hashes (60–62) | path → sha256 | file sha256 | 0c (rules files, tools, references); 0h(i) (the health script); 0h(viii) and closeout 2a(vi) if listed | bytes and lines; the crontab line |
| pins (65–67) | script, spec, codebook, reference | the pin script's output byte-equal to the reference | 3b; closeout 2a(iii) | — |
| dbchecks (70–72) | script, reference | `dbchecks.py` output byte-equal | 3b; closeout 2a(iii) | — |
| retention (75–86) | reference, root, match | each reference line's file by sha256; the MATCH count | 3b; closeout 2a(v) | — |
| probe_scratch (89–100) | requests_index, requests_dir, requests, responses, response_files | request and response files by hash | 3b | — |
| stage (103–104) | path, entries | one directory's listing | 3b | — |
| nightly (107–124) | log, expected, durations, date, lock | collection, summary and exit-code lines from the expected file's cells; the durations file present; Ollama journal loads in the window; the lock file's mtime | 1b (KEEP) in part | the ids set (R655(b)); the HEAD each nightly ran on and its engine tree; more than one date |
| health (127–131) | log, date, models | log mtime date; the last N "Testing" lines OK | 1a in part | the mode (light or full); the journal (R747(b)); NV_ERR_NO_MEMORY lines; a light-check day, which tests no models (12ap-OPEN D8's SKIPPED line) |
| ollama (134–142) | host, version, digests, tags, nrestarts | the version; each digest; NRestarts; the tag count and ps as readings | 0h(iii) in part | start time, MainPID, keep-alive, boot id |
| temp_root (145–147) | path | the listing and `du -sb`, a reading | 0g in part | ~/scratch's listing; the primer's block |
| cc_sessions (150–171) | ids, window | processes started in the window whose argv names the ids, the repository, pytest or run_gate.sh | 0f (KEEP) in part | tmux; user units and timers; a later session of this lane |

**SCRIPT steps the tool does not cover at all:**
- open 0e, the lane line by content;
- open 0h(ii), the snapshot timer;
- open 0h(iv), the clones;
- open 0h(vii), the lane-model list;
- open 0i and closeout 0(iii), the regeneration at HEAD;
- open 3a, the expected file is built by hand;
- open 3a2, the references against their readers;
- open 3f, collection, one test file, inventory, the three diffs;
- closeout 0(iv), user units;
- closeout 2a(i), the diffs;
- closeout 2a(ii), the ids and durations copies and the ids set;
- closeout 2a(iv), the host state.

**SCRIPT steps it covers in part:** 0c, 0g, 0h(i), 0h(iii), 0h(viii), closeout 0(i), 2a(vi) and 2b.

**SCRIPT steps it covers whole:** 3b, closeout 2a(iii) and 2a(v).

**KEEP checks it covers:**
- the fingerprint, whole;
- 0b in part;
- 0f in part;
- 1b in part.

**KEEP checks it does not cover:** 0a, 0h(v) and the gate.

### 4. The expected values a script cannot compute

From the table in 2d, these values cannot be computed from committed files and the box without a person or a brief supplying them:
- **The ruling file's hash.** R684(e) makes it the architect's independent copy by design.
- **The commit the open expects as HEAD.** A closeout commit cannot carry its own hash. The box can show that HEAD is level with origin and that the ledger holds this lane's row for it. It cannot show that HEAD is the commit the report named.
- **The block's metadata for item 0.** This is the report named, the words beside the block, and the model.
- **Any exception the open brief carries** (SL1).
- **The band of record.** R864(a): "The wrap ruling records the band and does not choose it." A script can read the closeout's committed `band_computation.txt`, but that is the figure before the ruling records it.

Three more depend on a decision the record leaves open:
- **The earlier CC session's id and window.** They can be read from CC's own record directory on the box, if the script may read it.
- **Which expected-nightly file governs.** It can be computed from the last close directory while the engine tree is unchanged (R749(b)). The rule for a tree changed since that close is a reading.
- **Whether the latest health day is a sweep or a light check.** It can be computed from the calendar (R812(a)'s UTC days) and the log's own mode line.

## 2a. The steps

Each line of `steps_12ap_openscript.tsv` holds:
- the process (open, closeout, wrap) and the step;
- what the step does;
- the clauses of STANDING_RULES.md that order or shape it, each with a quoted line;
- the disposition, and the words of R869(c) or R869(d) it rests on, quoted;
- why, or what the text leaves open.

`steps_openscript.py` checked all 268 quoted lines against the clauses' text at `791ccca`, whitespace-normalised (R756(b)): every one was found. A step that no clause of the file orders says "none in the file". It still has a disposition and its basis.

Three readings run through the table:
- **The kept five apply to opens.** SL1 heads "Opens and closeouts", but its kept list reads "These stay at every open". At a closeout, a mechanical check that the open would KEEP is SCRIPT. The exception is the fingerprint, which SL4 keeps.
- **KEEP does not say who runs a check.** SL1 does not say whether the five kept checks run inside the script or beside it (finding 4).
- **The form's split steps are kept apart.** The open's 2f is split, because its fingerprint compare is KEEP and its commit is not placed by SL1.

## 2b. The clauses

`clauses_12ap_openscript.tsv` is computed from 2a's table. It has one line for each of the 71 clauses that 2a's lines cite, giving the steps each governs with their dispositions, and what SL1 does to it by its words. The verdicts are:
- **would need amending:** the clause orders an open step SL1 removes;
- **already amended:** R510, by R869(d);
- **shapes a removed step only:** the clause goes with the step;
- **left standing:** KEEP steps only;
- **moves into the script:** SCRIPT steps only;
- **both:** left standing for its KEEP steps and moves into the script for its SCRIPT steps;
- **not settled:** the clause governs an UNSURE step.

```cmd
$ cd docs/session-reports/session-12/12ap_OPENSCRIPT_A && awk -F'\t' 'NR>1 {v=$3; sub(/:.*/, "", v); sub(/ \(.*/, "", v); c[v]++} END {for (k in c) print c[k] "\t" k}' clauses_12ap_openscript.tsv | sort -rn
38	not settled
12	left standing
11	moves into the script
4	shapes open 3c, which SL1 removes from the open, and orders none of it
3	left standing for its KEEP steps; moves into the script for its SCRIPT steps
1	would need amending when the script is adopted
1	shapes open FORM, which SL1 removes from the open, and orders none of it
1	amended by R869(d) already
```

The 32 clauses no step cites:

```cmd
$ grep '^clauses cited' docs/session-reports/session-12/12ap_OPENSCRIPT_A/steps_openscript.txt
clauses cited: 71 of 103 ; not cited: ['R86', 'R656(b)', 'R656(d)', 'R658(c)', 'R667(e)', 'R676(c)', 'R679(b)', 'R697(b)', 'R700(c)', 'R705(c)', 'R707(a)', 'R722(a)', 'R723(a)', 'R724(a)', 'R725(b)', 'R725(c)', 'R727(a)', 'R730(c)', 'R732(d)', 'R733(a)', 'R736(c)', 'R746(d)', 'R750(c)', 'R752(d)', 'R756(b)', 'R869(b)', 'R869(c)', 'R869(d)', 'R25', 'R26', 'R71', 'R601']
```

None of the 32 orders a step of an open or a closeout by its words. They are:
- rules for engine and fix briefs (R700(c), R705(c), R722(a)–R725(c), R727(a), R736(c));
- the cell, interpreter and deletion rules (R656(b), R656(d), R658(c));
- dated readings and wording rules (R667(e), R676(c), R679(b), R697(b), R707(a), R730(c), R732(d), R733(a), R746(d), R750(c), R752(d), R756(b));
- R86, as amended in timing by R812(a), which is cited;
- R869(b)–(d), the lanes themselves;
- the Tier B engine rules (R25, R26, R71, R601).

These groupings are a reading. The helper's list above is the count.

## 2c. session_open_check.py

The section table in answer 3 is this part. It was read from the tool's text, lines as given, and from `tool_read.txt`, which lists each section's input keys, the commands it runs, the files it reads and the rows it prints:

```cmd
$ sed -n '3,$p' docs/session-reports/session-12/12ap_OPENSCRIPT_A/tool_read.txt | grep -E '^\[|commands:'
[repos] lines 38-46
  commands: ['git fetch -q', 'git rev-parse HEAD', 'git rev-parse HEAD^', 'git status --porcelain', 'git rev-list --left-right', 'git worktree list']
[plan] lines 49-52
  commands: []
[fingerprint] lines 55-57
  commands: ['PY -m engine.tools.db_fingerprint']
[hashes] lines 60-62
  commands: []
[pins] lines 65-67
  commands: ["PY v['script'] v['spec']"]
[dbchecks] lines 70-72
  commands: ["PY v['script']"]
[retention] lines 75-86
  commands: []
[probe_scratch] lines 89-100
  commands: []
[stage] lines 103-104
  commands: []
[nightly] lines 107-124
  commands: ['journalctl -u ollama']
[health] lines 127-131
  commands: []
[ollama] lines 134-142
  commands: ['curl -s --max-time', 'systemctl show ollama']
[temp_root] lines 145-147
  commands: ['du -sb p']
[cc_sessions] lines 150-171
  commands: ["ps -u os.environ['USER']"]
```

**Three properties bear on the contract (2e):**
- **It writes to git.** `repos()` runs `git fetch -q` in every repository it is given (line 41). A fetch writes refs. The open's 0h(v) reads the refs *before* its own fetch for that reason.
- **It connects to review.db.** `fingerprint` runs the fingerprint instrument, and `dbchecks` runs `12f_repro/dbchecks.py`. Each connects to `data/surgical_autonomy/review.db` with `mode=ro` (dbchecks.py line 4).
- **It prints every value.** It prints a row for every value, MATCH included. SL1's script "prints only what differs from expected".

## 2d. The expected values

Each value an open checks against, where it comes from today, and whether a script could compute it from committed files and the box. "Brief" means the open brief's READ items, which the architect takes from a clone. "Block" means the plan's "Expected values at session-N open" block.

| Value | Source today | Computable by a script from committed files and the box? |
| --- | --- | --- |
| evidence-engine HEAD, parent | the closeout report, quoted by the wrap ruling and the brief's MEASURED; the block says "its full hash is in the lane line and the closeout report" | in part: level with origin, clean, and this lane's ledger row for HEAD are computable; that HEAD is the commit the report named is not (a commit cannot name itself) |
| claude-config HEAD or an accepted descendant | the closeout report's ledger commit; the wrap's lane-line commit | in part: the ledger row for HEAD and the commit that added it, by search; the class of each later commit by lane needs the ledger's lane column and a reading of the commit's files |
| the five lane lines in primer.md | the last lane-line file, committed in the last close directory | yes: the file's "+" lines against primer.md by content (R834(b)) |
| plan sha256, bytes, lines, last line | the brief (R1) | yes, as self-consistency: the working file equal to HEAD's blob; the last line from the ruling being transcribed. The architect's independent value is not computable |
| "ends at", "*Dated ", six-cell INT- counts | the brief | yes: counted at HEAD; after item 0 the change is the ruling's |
| the rules files' hashes | the brief and the block | yes: STANDING_RULES.md's header names the plan's and the id list's sha256, and 0i's regeneration reproduces the file |
| the tools' hashes | the brief (R9 of the form) | in part: extract_rules.py's is in STANDING_RULES.md's header; the others are only in briefs |
| directory listings | the brief, as readings | readings; nothing to compute |
| the ruling file's sha256, bytes, lines | the architect's copy in Section 1 (R684(e)) | no, by design |
| Block N's metadata (report, beside, model) | the brief | no |
| leftover processes: the earlier session's id and window | the CC record (0f), the brief naming the session | in part: from CC's own record directory on the box, if the script may read it (2e) |
| the jobs owed a read since the last read | the brief's 0a and the logs | yes: the logs' dates against the last committed read files |
| the governing expected-nightly file | the block and the last closeout's file (R749(b)) | yes while the engine tree equals the last close's; after an engine commit, the rule names the closeout's new file |
| nightly collection, summary and exit lines, journal window, lock mtime | the expected-nightly file's table | yes: the open check's reader parses it today |
| nightly ids reference | the last close directory's `collected_ids_*.txt` (the block names it) | yes |
| the HEAD each nightly ran on, its engine tree | the reflog method (R779(c), as the briefs cite it) | yes, on the box |
| health: date, mode, models tested | the log; the calendar; the last sweep's count as a reading | yes for date and mode; the model count is a reading |
| NV_ERR_NO_MEMORY count this boot | the last host-state file and the kernel journal | yes |
| Ollama version, the five digests, NRestarts | the block; `ollama_reads.txt` in the last close directory | yes, if the script parses that file or the pins file; the block is prose |
| Ollama start, MainPID, boot id, keep-alive | the last `host_state_close.txt` | yes, as readings |
| the four band values of the host | the last `host_state_close.txt` | yes |
| the fingerprint record | CLAUDE.md names the record of reference | yes |
| pins and dbchecks references | the last close directory | yes |
| retention reference and its MATCH count | the last close directory's `retention_close.txt` | yes: the count is the file's own |
| probe scratch index, stage entries | committed index; the block's line for the stage | yes for the index; the stage listing from the block's prose |
| the held files and the files beside them | the last `held_files_close.txt` | yes |
| the temp root | none: a reading (R647(c)) | reading |
| gate: reference ids and durations | the last close directory | yes |
| gate: counts (passed, xfailed, deselected, collected, selected) | the block, from the last gate | yes: the last gate's committed log |
| gate: the band | the wrap ruling (R864(a)) | no as the value of record; the closeout's `band_computation.txt` holds the figure |
| the hold's other-lane jobs | runtime snapshots | readings |
| the window and launch bound | R812(a) and the clock | yes |
| the recount's expectation, R510's counts | the recount script's committed JSON | moved to package close (PACKAGE) |
| the exceptions an open carries | the open brief (SL1) | no |

## 2e. The contract proposed for the script

This contract is text, not code. Where the record leaves room, it lists options with their cost, and chooses none.

**Inputs.**
- The repository at HEAD.
- The last close directory, named on the command line or found as the latest `12xx_close/` by name. That is an option: naming it is explicit; finding it is one less value carried.
- The values only a brief can give (2d's "no" rows), in one small file the brief carries:
  - the expected HEAD and parent;
  - the earlier session's id and window;
  - the band of record;
  - the exceptions.
- Every other expected value is read from the committed files 2d names (R742(b)).

**Each check, and what "differs" means.** Each is one of 2a's SCRIPT steps, or a KEEP check if the ruling puts the kept five inside the script (see the options below):
- **Hashes, bytes and lines:** any inequality.
- **Counts:** inequality with the count the source file supplies (R772(c)). No count is predicted.
- **The lane line:** the five lines found other than once, as one run.
- **The nightly:** any line of the expected file not matched; the ids not 0 / 0 (R655(b)); a HEAD whose engine tree differs from the last close's.
- **The health job:** the mode not the day's (light Monday to Saturday, full on Sunday, by UTC day). A light check that reports a lane model missing is printed whole as a reading.
- **Ollama:**
  - a digest or the version that differs;
  - NRestarts not 0;
  - a load in a window that must be empty (R696(b)). A read-only request is a reading.
- **Readings (temp root, listings, start time):** never a difference. They are printed only when they change from the last close's file, with both values.

**What it prints.** One line per difference, with the check's name, the expected value, its source file and the value found. Then one summary line: checks run, differences, readings changed. Nothing for a match.

Options for the full record:
- the full record written to a file in the session's scratch and never committed. Cost: one file a session;
- no full record. Cost: a clean open leaves nothing to compare with the next.

**Exit codes.**
- 0: nothing differs.
- 1: one or more differences.
- 2: an input is missing or refused before any check runs, as the fingerprint instrument's 2.

A crash is a failure (R763(c)): it is reported, and the script is corrected only under a ruling. One option is a distinct code for a crash. Its cost is one more code a brief must name.

**Negative controls.** Each check is made to fail once, before adoption, on a fixture or a copy, and must report the difference:
- **repos:** a scratch clone with one extra commit, one untracked file, and one ref ahead.
- **plan, hashes and counts:** a copy with one byte changed, and one line added.
- **The lane line:** a primer copy with one line changed, and one with the run duplicated.
- **The fingerprint:** `--compare` against a copy of the record with one table hash changed. No database is written.
- **pins, dbchecks, retention:** each reference copied with one line or one hash changed.
- **nightly:**
  - an expected-file copy with one count changed;
  - an ids file with one id added and one removed;
  - a log copy with the exit line changed.
- **health:** a log copy with the mode line changed.
- **ollama:** an expected digest changed.
- **leftover processes:** a process started in scratch whose argv names the repository, stopped by its pid after the run (R697(b)).

Each control is run on the script as it will be adopted. A control that does not fail leaves its check UNPROVEN.

**What the script must never do.**
- Write under `data/`.
- Write anything outside the session's scratch.
- Load a model, or send any Ollama request but GET `/api/version`, `/api/tags` and `/api/ps`.
- Make a git write: no fetch, commit, add or checkout.
- Open a file of another lane, or open a held file. Held files are hashed where they lie, and nothing of their content is read into output.
- Delete anything (R658(c): no helper deletes a path outside the session's scratch without a named, PI-ruled step; the script deletes nothing at all).
- Run a git command inside a clone it did not make.
- Take the experiment lock. A lock's state is read through `/proc/locks` and fuser, never by an acquisition (R661(e)).
- Run sudo or systemctl other than `show`.

**Two of these conflict with what is kept today.** The options for each:
1. **The fetch.** Today's tool fetches (2c).
   - (a) The brief fetches before the script runs, and the script reads `origin/main` only. Cost: one step stays in the brief.
   - (b) The script may fetch, as the one git write it makes. Cost: an exception to "no git write"; the refs it reads before the fetch must be read first.
2. **The connection to live.** The fingerprint is a kept check, and today's fingerprint and dbchecks both connect to review.db `mode=ro`.
   - (a) The script runs the fingerprint instrument as its one connection, the brief's own "review.db by the fingerprint instrument only". dbchecks becomes a separate step. Cost: dbchecks leaves the script.
   - (b) Both run inside the script, `mode=ro`, as today. Cost: "no connection to live" reads "none but these two instruments, `mode=ro`".
   - (c) The fingerprint stays outside the script as the KEEP step it is. Cost: the open keeps one more explicit step.

**Where the kept five run.** SL1 does not say.
- (a) Inside the script, printed like any check. Cost: the kept checks' evidence is the script's.
- (b) Beside it, as explicit steps of the brief. Cost: the brief keeps five steps.
- (c) The mechanical ones (fingerprint, repository state, leftover processes, nightly lines) inside, and the gate beside. Cost: the split is a ruling's.

**Validation before adoption.** The proposal of record:
- The script runs beside the next open made by the 12ap-OPEN form.
- The two results are compared line by line: every difference the form's steps find, the script prints; and nothing the script prints is absent from the form's findings.
- Each negative control above fails as it must.

The options and their cost:
- **(a) One open beside, the proposal of record.** Cost: one open run twice.
- **(b) Two or more opens beside.** Cost: each further open run twice, and a later adoption.
- **(c) (a) plus a closeout beside.** SL1's heading names closeouts. Cost: a closeout run twice.
- **(d) (a) plus a replay against the 12ap-OPEN record.** Cost: reading that open's scratch evidence, which this brief did not open.

## Findings

1. **The architect's R2 readings held on the box:**
   - append +116, the plan 27,286 lines, last line "…ends at R869.";
   - "wrote docs/plan/STANDING_RULES.md: 103 clauses of 2112";
   - numstat 91 / 13 on STANDING_RULES.md, 3 / 0 on the id list, 4 / 1 on the glosses;
   - three header lines, ten "Named by" lines that only append ids, and three new sections (78 lines);
   - no section removed;
   - Selection "Tier A 95, Tier B 8, 103 of 2112 clauses in the log".
2. **Block 267's header names only "the brief file it orders"** beside the block, as R2 gives it. The item-0 commit also carries the three id lines, the three glosses and the regenerated file, which Block 261's form named as ""A R864(a)" on the standing-rules list, the file regenerated". The header was written as R2 gives it.
3. **R747(b) is the one clause of the file whose words order an open step SL1 removes** (the recount and the R510 count). R869(d) leaves it standing until the adopting ruling names and amends it. The re-read whole of form briefs, which SL1 ends, is ordered by no clause of the file, only by rulings the briefs cite outside it (R835(d), R860(d), R863(h)).
4. **SL1 does not say whether the five kept checks run inside the script or beside it.** The tool today runs two of them, the fingerprint and the repository state.
5. **SL1's kept list reads "at every open".** Its heading names closeouts too. The closeout's dispositions rest on reading the kept list as the open's, the fingerprint excepted by SL4.
6. **The existing tool writes to git and connects to live.** Its `git fetch` (line 41) is a git write, and its fingerprint and dbchecks connect to review.db `mode=ro`. Both conflict with the contract's "never" list as the brief words it (2e gives the options).
7. **The existing tool's `health` section cannot express a light-check day.** It counts the last N "Testing" lines. Its `nightly` section reads one date and no ids, and its `cc_sessions` section reads no tmux, units or timers (answer 3).
8. **The sort's seven wrap rows lie outside the two form briefs.** They are listed as UNSURE.
9. **Where a step of the form mixes two kinds of work, 2a splits it into parts.** One line per part, named as the form numbers them.

**What could not be established read-only.**
- **How the expected file was supplied at the last open.** The open check's expected file of record (`expected_12ap.json`) is in that open's scratch and was not opened: this brief names no step that reads it. 2c and 2d are read from the tool's text and the briefs.
- **The tool's behaviour was not run.** No section of it was run for this read.
- **The negative controls of 2e are proposals.** None was run.

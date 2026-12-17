CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R866, PI ruling 2026-12-17 UTC; not on disk)
================================================================================

R866 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 264).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r866.txt: sha256 4155fdca55cd1d60419f726925e3f2b6bc47b93dbe519368de5d1b280220defc,
            18321 bytes, 223 lines, one trailing newline.
Inside r866.txt, the two lines that read "----- BEGIN option B as put -----" and
"----- END option B as put -----", and the seven long lines between them, are part of
the ruling.

===== BEGIN r866.txt =====
RULING [evidence-engine 12ap-R866] — 12ap-OPEN accepted; session 12ap is open; the three
  values the plan carried from the 12ao wrap confirmed on the box; the gate green at
  1290.01 s, outside the band, a confounded member of the series under R864(a); R865(c)
  carried out, R677(f)'s section gone from the rules file; three files held out; the
  PI's word on the process recorded, "B", with the option as it was put; the PI's
  words: "after its report, the read-only sort (plan §6.2), which stops for my lanes
  ruling"; no standing rule
STATUS: PI ruling, 2026-12-17 UTC, session 12ap, on architect recommendation, on the PI's
  words "after its report, the read-only sort (plan §6.2), which stops for my lanes
  ruling" and "B" and the 12ap-OPEN final report (item 0
  0352e3e6d4578f55b58f788bcb63576cf7186a72; evidence
  79b26778dfb1ef3226e6c87a5d03b443e4eccc11). Transcribe at item 0 of the 12ap-SORT brief
  below, by transcribe_ruling.py, in the block after R865's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-OPEN final report, quoted; wrapped lines joined): "Session 12ap is
    open: nothing stopped it, and both commits are pushed and level with origin. The gate
    is green, but it took 1290.01 s, outside the 1000–1221 s band. Another lane's full
    test suite started about six minutes after launch and ran past the gate's exit.";
    "The database fingerprint was IDENTICAL before and after each push."; "Form files. All
    twelve hashes match."; "R1–R15: all match; 0 differ."; "a6c0dd0 names one commit,
    a6c0dd021b368ed28be8d29c3534378ccd4f5176, this lane's row for 84339c2."; "This lane's
    row count was 751."; the chain's two rows, "4a87cd2e461ce5b70ab114f5bd9efde54bedac0d",
    "this lane", "the lane-line commit, primer.md only", and
    "4a2d121c2a896624b9c410c5ef5dd43a1645077e", "surgical-cv-wd-b1", "six ledger rows
    only"; "E13: the lane-line commit, its parent and the lane-line file (1d66498a…2030,
    10,475 B, 10 lines) all equal the carried values. HEAD was 4a2d121, not V1's commit.";
    "(a) and (b) hold."; "(c) has one match, at primer.md line 43."; "(d) occurs once, in
    file line 7."; "0f (I2 holds): session 0073aa44 ran from 2026-12-16 06:09:27 to
    2026-12-17 02:37:47 UTC and is archived."; "No process or later session of this lane
    was found."; "There were 0 gate-* units and 0 such timers. The 11 run-* units are all
    system mounts."; "The ten held files and the six beside them are 16 of 16 EQUAL to
    R15's rows."; "0i (I9 holds): the tool printed "101 clauses of 2072". One line
    differs, the Plan blob line, which carries 5f7eb332…b2ca."; the 2026-12-17 jobs,
    "light check: 3 GETs, no load, no FAIL" and "line-for-line match on 84339c2, ids 0/0,
    1140.38 s (R10's gate: 1139.83 s)"; "Plan numstat: +161 / −0, beside R6's 161.";
    "Regeneration: it printed "100 clauses of 2081"."; "E14 holds: numstat is 1/1 and
    6/22, with sixteen section lines removed and six lines changed:"; "Check: PASS, with
    the dry run and the chain giving equal output."; "Negative control: the new D16
    assertions failed on all eight deliberately broken inputs."; "3a values: claude-config
    at 7c5d6ae, parent 4a2d121."; "Open check: exit 0, RESULT: PASS (0 mismatches), with
    one SKIPPED line, health, as D8 expects."; "Recount: exit 0; 292 rows (95 / 59 / 138,
    0 unclassed), 40 / 40, expected_holds true, JSON byte-equal to the committed one.";
    "R510: 218 and 218, in 0, out 0, no move."; "Launch: unit gate-12ap_open, started
    19:46:06 UTC, Linger=yes."; "Result: 3,822 passed / 1 xfailed / 17 deselected, 3,823
    of 3,840 selected, exit 0, ids 0/0. No phase was slower by more than 10 s, and there
    was no model load."; "Band values: all four equal R12's."; "Hold: taken from 19:32:45
    to 19:46:00 UTC by wait pid 2354097. It waited on eight full suites and two whole-file
    ffmpeg decodes, all surgical-cv's, which ended by themselves."; of R864(a)'s three
    tests, "Not met. surgical-cv's full suite (pid 2424913) ran from 19:52:00 to past the
    gate's exit; the after-gate snapshot names it.", "None seen." and "Met."; "D12's
    control found its path. 27 files were read, 24 committed and three held out:";
    "123,521,759 B before the gate and 2,240,924,065 B after. Nothing was emptied."; the
    two ledger commits in full, 7c5d6ae163a90c0c251ea910f1b29d4e58f0d977 and
    59d28cebe43d18992f69a08e35f55a6e0ec21e98, each joined from the two lines of its
    table cell.
  READ (CC's): the report's findings 1 to 9; its D14 lists; its table of the three
    held-out files.
  READ (the architect's clone at origin main 79b26778dfb1ef3226e6c87a5d03b443e4eccc11):
    the two hashes in STATUS in a straight chain on 84339c2; 12ap_open/brief_12ap_OPEN.md
    (3c0d371c3ce760ea36b3a494dd4116a674f46f0749da028fbe5f4ba6b7a3763a) and
    12ao_close/r865.txt equal to the architect's copies by cmp; the plan's sha256
    46e0d25d9add3ab21265ec992d0f100b0f1abf8c7f23b757b7f956a08ec31ca7, 4293637 bytes, 26585
    lines, last line "The decision log in this file ends at R865."; Block 263's header,
    one sentence, at :26426; git diff --numstat 84339c2 0352e3e listing six files, the
    plan "161 0", STANDING_RULES.md "6 22", the id list "1 1"; STANDING_RULES.md
    02120cd6e3e896130f5166a07e4b347ca90a394856c926ddc474f460da81aed5, equal to the file of
    the architect's dry run but for its Plan blob line, its Selection line "Tier A 92,
    Tier B 8, 100 of 2081 clauses in the log", one hundred section headings; the id list
    71413ed9beadc1d32d65b08201bdfaabea6f10a57456298ea8a83e1770c8c396; the glosses file
    unchanged; 12ao_close/lane_line_12ao_r865.txt
    1d66498a5daaf00ccf6d028ad35508f32ec5e91d4b239e7277fe4e6948e42030, 10475 bytes, 10
    lines; git diff --shortstat 0352e3e 79b2677, "24 files changed, 14107 insertions(+)";
    12ap_open/gate_12ap_open/ holding seventeen files, the two host snapshots not among
    them; its gate_wall.txt, "wall: 1290.011033958 s"; its gate.log, "3822 passed, 17
    deselected, 1 xfailed, 2 warnings in 1287.96s"; its temp_root_before.txt, read at
    19:46:00 UTC, listing pytest-231, pytest-234, pytest-328, pytest-329 and pytest-330;
    its temp_root_after.txt, read at 20:07:36 UTC, listing pytest-231, pytest-234,
    pytest-330, pytest-331 with 3825 entries and pytest-332 with 7396, the link
    pytest-current pointing to pytest-332 from 19:52:08 UTC; 12ao_close/nightly_20261217.txt,
    "so the 2026-12-17 09:00:01 UTC run read 84339c2's tree"; git diff --stat 7bfb5c8 HEAD
    on engine tests scripts analysis review_specs, empty.
  READ (unified plan v113, §8.1, the PI's document in project knowledge, and the PI's
    message to the architect stamped 2026-12-17 18:43 UTC): the PI's word "B", the
    question it answered, its stamp, and the option as the architect put it, quoted whole
    in (g); his words "I ruled the two-speed process (plan §8.1)" and the words in STATUS.
  INFERRED: none that a clause below rests on.

R866(a) — The 12ap-OPEN final report is accepted as printed. Item 0 0352e3e (Block 263 by
  the tool, its header one sentence in the order of Blocks 258 and 261; r865.txt and the
  brief file equal to the architect's copies; the 12ao lane-line copy; the plan +161 / −0,
  no dated line added; the id list and STANDING_RULES.md changed as (d) records; the
  glosses file untouched), ledger 7c5d6ae, which carried seventeen pending rows of
  another lane, each named in its message (R654(d)). The evidence commit 79b2677
  (seventeen of the gate's nineteen files and the launcher's stdout; the job reads of
  2026-12-17; the between-session read), ledger 59d28ce, no foreign rows. The blocking
  items held, I9 and I10 among them, and the twelve form files were read whole before
  step 0. Session 12ap is open on a verified base. The count so far in 12ap: no stop;
  no pause; one architect's error ((f), finding 3); one departure of CC's ((f),
  finding 2).
R866(b) — The three values unified plan v113 carried from the 12ao wrap, which the
  architect could not set beside that wrap's report, are confirmed on the box: the
  lane-line commit 4a87cd2e461ce5b70ab114f5bd9efde54bedac0d, primer.md only; its parent
  a6c0dd021b368ed28be8d29c3534378ccd4f5176, the closeout's ledger commit; and the applied
  lane-line file, 1d66498a5daaf00ccf6d028ad35508f32ec5e91d4b239e7277fe4e6948e42030,
  10,475 bytes, 10 lines, now 12ao_close/lane_line_12ao_r865.txt. claude-config stood
  one commit past the wrap's: 4a2d121c2a896624b9c410c5ef5dd43a1645077e, six ledger rows
  of another lane and nothing else. It is accepted (R654(d); R663(b) as R834(b) reads
  it), and this clause is its record. The wrap of session 0073aa44 had printed no clean
  verdict; the open found no process, no later session, no gate-* unit and no timer of
  this lane left by it.
R866(c) — The gate is accepted as green: the 12ap block's counts line for line, ids 0 / 0,
  no phase slower by more than 10 s, no model load in its window, launched as the unit
  gate-12ap_open at 19:46:06 UTC after a hold from 19:32:45 to 19:46:00 UTC that ended
  on the jobs' own exits and not at its bound. Its wall time, 1290.01 s, is outside
  1000–1221 s (R865(b)); it is reported, not adapted to and not re-run. Under R864(a)
  it enters the series as a standard gate that is confounded. Test (1) is not met:
  another lane's full test suite ran from 19:52:00 UTC to past the gate's exit, as the
  report reads the after-gate snapshot, and the committed temp_root_after.txt shows two
  basetemps new since the listing before the gate, pytest-331 with 3,825 entries and
  pytest-332 with 7,396, the link pytest-current moved to the second at 19:52:08 UTC.
  Test (2) found no other test run; test (3) is met. The gate stays in the series with
  its confounder recorded and does not enter the mean. The series on this host state
  is now twelve: 1134.03 and 1144.81, both confounded; 999.15, 1000.13, 1025.09 and
  1053.46; 1211.44, confounded; 1069.78, 1114.38, 1114.82 and 1142.38; and 1290.01,
  confounded. The last four gates that entered with nothing beside them are unchanged,
  so a band cut today is still 1000–1221 s, a reading; the 12ap closeout computes the
  band and its wrap ruling records it. The first nightly on 7bfb5c8's tree matched line
  for line at 1140.38 s by pytest's seconds, beside the 1139.83 s of the gate of
  record, a reading. The job of finding 1, a frame comparison by ffmpeg that is not an
  encode and ran from before the launch to about 19:51:56 UTC, is of a kind neither
  R805(f) nor R864(a) names. Test (1) settles this gate without it. Whether such a job
  belongs in the hold and in test (1) is carried to the PI with the lanes ruling ((h));
  no rule is changed here.
R866(d) — R865(c) is carried out, and this clause is its record. In the id list the line
  "A R677(f)" is gone and "D R677(f)  # amended by R864(a)" stands after the line for
  R720(e). STANDING_RULES.md was regenerated by the command of record, "100 clauses of
  2081": R677(f)'s section, sixteen lines, left it, and its six other changed lines are
  the header's Plan blob, Id list and Selection lines and three "Named by" lines that
  only append ids, R766(b)'s, R834(b)'s and R864(a)'s, each classed by the check. The
  check's new assertions failed on each of eight deliberately broken inputs before they
  were relied on. The file holds one hundred clauses, Tier A 92 and Tier B 8. This is
  the first section to leave the rules file; R865(c)'s one more kind of changed line
  was allowed at that item 0 and is allowed at no other. From that item 0 R864(a)
  alone governs the band.
R866(e) — The 2026-12-17 health job was a light check with no load, and the 2026-12-17
  nightly a line-for-line match on 84339c2, whose engine tree is 7bfb5c8's, ids 0 / 0.
  The 2026-12-18 pair and each later job is read by the first brief after it runs
  (R749(b)), the nightly against 12ao_close/expected_nightly_20261217.md while the
  engine tree is 7bfb5c8's.
R866(f) — Readings, no row. Finding 1 is CC's: its helper for the hold left out any ffmpeg
  process younger than sixty seconds, a rule no brief and no tool states, and so missed
  one job at the launch; what that job was is in (c). Finding 2 is a departure of
  CC's: before step 0 the first five lines of ~/scratch/12ao-open/lane_models_read.txt,
  a file the brief orders hashed and not opened, were printed to the session; its hash
  is unchanged and nothing of it reached a file or a commit. Finding 3 is the
  architect's, the first error of 12ap and of the kind R842(d) names: D12 did not say
  what a run directory of another lane under the shared pytest temp root is. CC's
  choice is accepted: the after-gate snapshot, which names two such paths, is held out,
  and the brief below says what such a path is for its own scan. Finding 4, another
  lane's scratch path shown in the session's output and written to no file, is a
  reading. Finding 5: the hold snapshot and the gate's two host snapshots are all held
  out, so the public record of what ran beside this gate is (c)'s quoted lines, the
  evidence commit's message and temp_root_after.txt; it joins the tools item on the
  launcher's snapshots (R837(e)), which now bears on every gate R864(a) reads. Finding
  6: the three diff files of 12ao_close/ were written at a graph width their first
  lines do not state; a closeout's diff file states its command as it was run, a
  reading for the next closeout's brief. Findings 7 and 9 are readings. Finding 8, a
  log of other lanes' processes kept during the gate, which the brief did not order,
  stays in scratch, is committed nowhere and is named beside the held files at the
  closeout. Three files were held out at this open and stay in ~/scratch/12ap-open/,
  unedited: hold_snapshot.txt
  (f6cf358a44494c80f0afbe7177fbd99b22c276f85bcfc6b7a10ce32135c4a16b, 5,559 bytes, 43
  lines), gate_12ap_open/host_snapshot_before_gate.txt
  (c15bc85e7f0fbefd899e81b144746927baf1506ccc72384e4efb974fd99a6d88, 2,583 bytes, 36
  lines) and gate_12ap_open/host_snapshot_after_gate.txt
  (dedf0e9eeb0ebaed20b90a5ddafe3044b3cc76bd13656c6abdd9e85aca86ee2f, 2,627 bytes, 37
  lines). They join the list of held files at the closeout (R847(e)), thirteen then,
  none published and none in a backup (R863(g)). The shared temp root, 123,521,759 B
  before the gate and 2,240,924,065 B after, joins the cross-lane readings for
  dgx-infra. The lane-model list is unchanged since b5af93d, which the PI carries to
  the workbench.
R866(g) — The PI's ruling on how the rest of the pre-tag list is worked, in his word: "B",
  given on 2026-12-17 UTC (his message stamp 03:30 UTC) to the architect's question "Do
  you want the two-speed process (B), starting with the read-only sort of the 228
  rows?", and said again in his words of 18:43 UTC that day, "I ruled the two-speed
  process (plan §8.1)". The option as the architect put it, whole, is the text between
  the markers, each of its paragraphs on one line:
  ----- BEGIN option B as put -----
  **B. Two speeds (recommended).** The slow lane stays as now for the live database, the two migrations, anything that changes what Run 7 computes or measures, the freeze, the tag and Run 7. Everything else, including the 126 wording and test rows, goes to a fast lane:
  - Claude Code works a whole package unattended on a branch, each row with a failing test first, then the fix, in its own commit.
  - A second agent that has not seen the work reviews the diff.
  - I read the branch from the repository, and you rule once per package.
  - The cost is a thinner trail for low-risk rows, and a wrong "done" is caught by review rather than by you.
  I recommend B. Its first step is one read-only session that sorts the 228 rows into the two lanes, with a reason for each. That session is also the re-estimate due at P1's close.
  B changes two standing rules: R607's one handoff per fix unit, and "one task per handoff" in the project instructions. Each task keeps its own test and commit; what goes is the relay through you between tasks.
  ----- END option B as put -----
  What is ruled: the two lanes by that test; the fast lane's shape, a package at a time,
  unattended, on a branch, one commit a row, an independent review, one ruling a
  package; and the first step, the read-only sort. What stands until the PI's lanes
  ruling: every standing rule as it reads, R607 included; the sort is a read-only Phase
  A under today's rules, and no fast-lane brief is written before that ruling. Not
  ruled, and put to the PI with the sort's read-out: which rows are in which lane; the
  fast lane's mechanics, namely the branch and its merge, what a row with no testable
  behaviour does in place of a failing test, the one suite run and its band, who the
  reviewing agent is and what it is given, the form of the one report, and what stops
  the lane; which steps of an open, a closeout and a wrap the fast lane keeps; the
  words of the rule changes, a standing rule changing only on the PI's approval of its
  text; and option C, by which rows on code Run 7 never executes would move after the
  tag, which reverses part of R540 and needs the sort's count first. The architect's
  reading, not a ruling: the condition the PI set on the lighter process of 2026-10-30,
  that every engine-protecting control is kept, holds for the fast lane until he says
  otherwise. This clause states no standing rule and changes none.
R866(h) — Carried, with the PI, and not ruled here: the held files' directories into the
  snapshot job's list, which now include ~/scratch/12ap-open/ and its gate directory,
  the dgx-infra lane's change or the PI's (R863(g)); whether a job like finding 1's
  belongs in R805(f)'s hold and in R864(a)'s first test ((c)); the tools change, the
  launcher's snapshots first (R837(e); (f), finding 5); CLAUDE.md's cloud bullets, the
  PI's (R859(d)); and what (g) lists as not ruled.
R866(i) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted
  by content. Next, on the PI's words: the sort (the brief below), read-only, which
  stops for his lanes ruling.
===== END r866.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-SORT] — the read-only sort of the pre-tag list for the PI's
  two-speed ruling (R866(g)). Item 0: R866 as the next block; this brief committed as
  pasted; no row moved; no standing rule. Then one read-out with its instruments and
  its tables, committed. Read-only on engine/, scripts/, analysis/ and tests/; no gate;
  STOP for the PI's lanes ruling.
PURPOSE: Put on disk, before any lane is ruled, what the lanes ruling needs and nothing
  it decides: what P1's close requires and what each of P1's rows holds (Q1); for every
  row outside P1 that is not closed, whether the PI's test puts it in the slow lane or
  the fast lane, and why (Q2); whether Run 7's path executes the code a row names or
  Run 7's measurement reads it (Q3); whether a failing test can exist for a row (Q4);
  the size of each lane by package and the units a package would make (Q5); and what
  each step of an open, a closeout and a wrap protects (Q6). Every answer says how it
  was reached: computed by a committed instrument, read from a quoted line, or not
  established. Mixed: one docs commit (item 0), one docs commit (the read-out). No
  engine, test, script, spec, codebook, rules-file or tools change. No row, class,
  package, unit or dated line moved. No live write. No model call. No gate.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-OPEN ran in. If this block as pasted does not end with the line
  STOP-12AP-SORT, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 264 appended by the tool, nothing
  else); 12ap_open/r866.txt; a new directory 12ap_SORT/ (brief_12ap_SORT.md at item 0;
  the read-out, its instruments with their outputs and its tables at step 3);
  12ao_close/ (the job-read files of step 0, only if a job has run);
  ~/scratch/12ap-sort/ (new); the claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), docs/architecture/, docs/inventory/, CLAUDE.md, the tools; the id
  list, the glosses file and STANDING_RULES.md (not one byte); every line the plan
  holds at HEAD (none is edited or removed, and no dated line, note or row is added);
  the codebook (R26); every path under data/ (nothing is created, written or removed
  there; review.db by the fingerprint instrument only; no query on live and no
  connection to it of any mode by an instrument or a reader of this brief); any .env
  or API key; the ten held files, the three files R866(f) holds out, the six files
  beside the held list and ~/scratch/12ap-open/3e_beside.txt (not opened for any
  purpose by this brief or by a reader it starts); every clone under ~/scratch but the
  one 2a makes (no git command inside one, R822(e));
  ~/claude-config/skills/.trash/ (R846(b)); any scratch directory other than
  ~/scratch/12ap-sort/, except where a step names a file to read. The two censuses
  import and execute no file under engine/, scripts/ or analysis/: they read text
  and syntax trees only. Nothing is installed, no server is started, no socket is
  opened and no model is loaded.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/. "The plan" is
  docs/plan/ENGINE_REFACTOR_PLAN.md.

FORM (R784(g)(iv)): 12ao_U36A/brief_12ao_U36A.md (sha256
  e4d04b93a4fdbeff50e23abd413e7b05c7e990da23d97385b32a25ce0c7c126b, 653 lines) is this
  brief's form for its step 0, its item 0 and its commit of a read-out, and
  12ao_U36A/12ao_U36A.md (sha256
  2bec7bf31f27676539b04516ae707b8f870ba43239ac857af7990141954cf975, 616 lines) is the
  read-out's form for its order: the blocking answers first, then §0 scope and terms,
  §1 inputs quoted, the questions, the instruments, the options for the ruling, the
  findings, and what could not be established read-only. Verify the two hashes and
  read the form's Section 2 whole before step 0; if it is not read whole, say so
  before step 0 and not after the work (R835(d)). This brief is written in full and
  does not rest on the form for any step's text. The sort itself has no form: the
  record holds no read-out that reads the whole list. Where the form and this brief
  disagree, this brief governs; where either disagrees with the code or the record,
  the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). The issue time is the PI's
  message stamp, Thursday 2026-12-17 12:13 America/Los_Angeles (UTC−08:00), which is
  20:13 UTC on Thursday 2026-12-17; it is that stamp and not a reading of the box's
  clock (R838(c)). The day's window is 09:00–10:35 UTC Monday to Saturday and
  07:00–10:35 UTC on Sunday; every opening is read from date -u, never from this
  paragraph. If the clock at step 0 is inside a day's window, STOP at once and say so.
  Inside a day's window nothing is written under the repository and no commit is
  made; the reading and the work under ~/scratch/12ap-sort/ go on. If the clock
  reaches 15 minutes before an opening with a commit pending, hold with the work in
  scratch, uncommitted, and resume in this brief after 10:35 UTC; say so. No gate is
  run. The block's transcribed date is the item-0 commit's UTC date (R775(a)); its
  made date is the ruling's own, 2026-12-17.

TERMS (task-only; the architect's reading of the PI's words, for the PI to rule on):
  T1. The slow-lane test. R866(g) keeps in the slow lane "the live database, the two
      migrations, anything that changes what Run 7 computes or measures, the freeze,
      the tag and Run 7". For this sort a row is SLOW when a fix for it would do any
      of four things, and FAST when it would do none:
      (s1) write to the live database, change its schema or its data, or be part of
           migration 023 or 024;
      (s2) change what Run 7 computes: change code, a prompt, a format schema, the
           spec or the codebook so that a value, a provenance field, a hash, a pin,
           an outcome or a refusal that Run 7 stores could differ, or so that Run 7
           processes other papers, fields or stages. A change to what the elicited
           run sends (R539's list) is always one;
      (s3) change what Run 7's measurement reads or how it scores;
      (s4) be part of the freeze, the freeze smoke, the tag or Run 7's own launch.
      Each part is answered yes, no or unknown. Unknown counts as yes. A row's class
      does not enter the test: a Class 1 row that the four parts leave FAST is FAST
      here, and 2g lists every such row.
  T2. Run 7's path and Run 7's measurement are taken from the record, not from this
      brief (2b). Where the record does not settle whether an entry point belongs to
      one of them, both readings are carried: every count that depends on it is given
      under the narrow reading and under the wide one.
  T3. A row is CLOSED when its own text in the plan carries the record's closing mark
      (R3); every other row of the list is OPEN for this sort. Whether an OPEN row's
      finding is still true at HEAD is not read here (OUT OF SCOPE).
  T4. A reader is whoever answers a row's questions by reading: this session, or an
      agent this session starts for the purpose. Two reads of one row are by two
      readers of whom neither has seen the other's answers for that row.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-OPEN final report, as R866 quotes it in Section 1): HEAD
    79b26778dfb1ef3226e6c87a5d03b443e4eccc11, parent
    0352e3e6d4578f55b58f788bcb63576cf7186a72, clean, level; claude-config at the ledger
    commit 59d28cebe43d18992f69a08e35f55a6e0ec21e98 (parent 7c5d6ae) or an accepted
    descendant (R663(b) as R834(b) reads it); the recount 292 rows (95 / 59 / 138, 0
    unclassed), 40 / 40; six-cell INT- rows 218; the open's own times: the hold
    19:32:45 to 19:46:00 UTC, the gate launched 19:46:06 UTC, 1290.01 s.
  READ (the architect's clone of origin at 79b26778dfb1ef3226e6c87a5d03b443e4eccc11,
    made after the PI's message stamp of TIMING; re-read on the box, not trusted):
    R1. The plan at HEAD: sha256
        46e0d25d9add3ab21265ec992d0f100b0f1abf8c7f23b757b7f956a08ec31ca7, 4293637 bytes,
        26585 lines; last line "The decision log in this file ends at R865."; last block
        263 (its header at :26426); no "**Block 264.**"; 220 lines begin "The decision
        log in this file ends at R"; 218 six-cell "| INT-" rows by
        12ao_close/r510_12ao.txt's method; 31 lines begin "*Dated ". The rules files:
        STANDING_RULES.md
        02120cd6e3e896130f5166a07e4b347ca90a394856c926ddc474f460da81aed5, the id list
        71413ed9beadc1d32d65b08201bdfaabea6f10a57456298ea8a83e1770c8c396, the glosses
        7c52d5e24d8de62031389121111f59fa4eea1404c2018b8009a11a81ced067c7.
    R2. Item 0's model is the 12ao-U36A item 0,
        deb68e377c3892ff9885f2cfa3f858e0c12e9ad6: one block and the brief file. Block
        259 (plan :25849) reads "in its own commit with the brief file it orders";
        Block 260 (plan :25984) names two sets of the PI's words before its report,
        joined by "and". 12ap_open/ holds brief_12ap_OPEN.md, between_sessions_read.txt,
        gate_launcher_stdout.txt and gate_12ap_open/ with seventeen files; no r866.txt.
        No 12ap_SORT/ exists. git ls-files lists 86 files named brief_*.md. The
        architect rendered Block 264 with transcribe_ruling.py in a scratch clone of
        79b2677, from Section 1's text and 1b's values: the render exits 0 and its
        header reads as one sentence in Block 259's element order; --append adds 234
        lines and removes none, the plan then 26,819 lines with 221 "ends at" lines
        and the last line "The decision log in this file ends at R866."; six-cell
        INT- rows 218; 31 lines begin "*Dated "; --check-plan prints "byte-identical
        True". The architect's readings; the box's own numstat governs (I2).
    R3. The list. In the plan, "## Step 2 — Problem inventory (consolidated after
        DISCOVERY-01)" is at :164 and "## Step 3 — Solutions" at :1020. Its sections A
        to J hold four-cell rows headed "ID | Problem | Evidence | On disk", K
        four-cell rows headed "# | On disk | Found by | Status", and L ("### L. 12f
        triage rows (R541)", :438, ending where "### Not engine defects" begins,
        :1016) six-cell rows whose third and fourth cells are "Class" and "Owning
        package". L's opening paragraphs (:440 to :444) say that 21 rows of the
        earlier sections are on the list, "each carrying a dated note of this date
        with its class and package", and that "A row is closed when its own
        acceptance test passes (R514)". The one instrument that yields the list is
        the recount chain: 12ao_close/recount_12ao_close.py, after its run, holds the
        names own (id to class) and pk (id to package), counts its rows as len(own),
        and its committed JSON gives 292. Its test for one closed row is the mark:
        ""**CLOSED**" in row10[0]". The architect's rough count, by a text search of
        Step 2's table lines and not by the chain: 25 lines carry "**CLOSED**", 18 of
        them six-cell rows whose package cell names P1 first, out of 57 such rows. If
        that is near the chain's figure, most of P1's 64 rows carry no closing mark
        although all forty units have landed. INFERRED until 2a and 2c compute it.
    R4. The record's own words for the terms. Classes, plan :1648 to :1651, under
        "Defect classes (R508": "Class 1 — integrity: can make any review's stored
        results, their provenance, or a human gate wrong or silent.", "Class 2 —
        function: a path fails loudly, refuses, or is unusable without corrupting
        anything.", "Class 3 — wording, telemetry, docs, test hygiene: one batched
        pass before the tag — one brief, no Phase A, no per-item rulings." R607, the
        row at plan :8112: "(a) one Phase A read-out per package covering every row
        in it", "(c) one handoff per fix unit", "(d) each package close records
        R510's counts". R608, the row after it: "each Phase A states every
        row's pin effect (affecting, not affecting, with its reason)". R540 (:7834),
        the order to the tag and "Each close records R510's counts". R753(d)(ii): "a
        closed pre-tag row is counted on the list until P1 closes". Plan :1612, under
        "### While Run 7 runs": "The engine's hot path is frozen. Sessions in this
        window touch only documents, specs, analysis code that does not run in Run 7,
        or operations". The freshman row of "### The four named states" (:1581):
        "Run 7 produces valid, reproducible, correctly measured extractions", with
        "readers migrated: concordance, exporter, judge loader, corpus predicate"
        among its closed units. Each is found by its words; the positions are
        readings.
    R5. docs/inventory/entry_points.json (generated at
        7ef77d1d7e18a0c95f29bc52ae6ece9421453064 by engine/tools/inventory.py, "AST
        only") lists entry points and configuration readers: its summary reads "files
        scanned | 202" and "entry points | 81". Its data keys are data_dirs_excluded,
        files, review_ids, summary and throwaway_copies. It holds no import graph and
        no call graph, so 2d's census is new.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. claude-config is at MEASURED's ledger commit or at a descendant acceptable
        under R663(b) as R834(b) reads it: level, clean but for other lanes' pending
        ledger rows (R862(a)), this lane's five lane lines one run present once, no
        row of this lane missing.
    I2. transcribe_ruling.py --append only appends: the plan's "−" count is read from
        the numstat and matched to zero, never assumed.
    I3. The recount chain, run by 2a in a clone made for it, exits 0 with a JSON
        byte-equal to the committed one, and its names own and pk hold the same 292
        ids. The sort's rows are those ids and no other. False = STOP before 2b.
  INFERRED — expectation (report a mismatch, continue with the measured value):
    E1. Every id of the list has one row in Step 2 of the plan whose first cell is
        that id. An id with no such row, or with more than one, is listed with what
        was found, and its text is taken from the line the chain itself read for it.
    E2. pk gives 64 ids to P1 and 228 to P2 through P7, as the 12ao closure counts
        them.
    E3. This session can start a second reader (T4). If it cannot, 2f is not made by
        the first reader in its place: every row is marked "second read not made",
        and §9 and the report say so first.

CONTRACT (steps, in order; evidence under ~/scratch/12ap-sort/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values and R2's
    sentences on what 12ap_open/ holds. claude-config as I1 states it, every commit
    past 59d28ce classed, a pending foreign row carried and named (R654(d)); git
    status --porcelain there printed whole; no git add of a directory there, and each
    ledger commit's staged names printed first. Fingerprint --compare IDENTICAL. Then
    the jobs (R866(e)): if a 07:00 health run or a 09:00 nightly of 2026-12-18 or
    later has run, each is read as the 12ap open's step 1 read one. A nightly is
    governed against 12ao_close/expected_nightly_20261217.md, with its ids 0 / 0
    against 12ao_close/collected_ids_12ao_close.txt and the HEAD it ran on, whose
    engine tree must equal 7bfb5c8's. A health run is a reading in the form of its
    day's kind, read on its own if its day's nightly is not yet due. The files are
    written under ~/scratch/12ap-sort/ in the names the 12ap open used for
    2026-12-17. A mismatch in anything but a health reading = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's deb68e3 (the block's metadata keys, the report
    clause, the check, the ledger message). If the check is made from that item 0's
    check by replacement, it is read whole before its dry run: its diff against the
    model printed whole and every literal that names a ruling, a block, a row, a
    commit, a hash, a path or a count listed beside its source in this brief
    (task-only, restated from R852(c)).
    1a. 12ap_open/r866.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12ap-sort/block264.json in the model's key set: tag R866; transcribed
        = the commit's UTC date; item "item 0 of the 12ap-SORT brief"; made_by PI;
        made_date 2026-12-17; session 12ap; report as R866's STATUS names it, whole:
        the PI's two sets of words, each in its own quotation marks and joined by
        "and" as Block 260 joins two, then the 12ap-OPEN final report with its two
        hashes in backticks; report_short the same with short hashes and no
        backticks; sentence model, followed "12ap-SORT brief"; prev_ends R865;
        "beside" in Block 259's words for a commit that carries the block and the
        brief file. Render to stdout, compare the element order with Block 259's,
        then --append. If the tool refuses, or the header does not read as one
        sentence, STOP before --append and report the render.
    1c. 12ap_SORT/brief_12ap_SORT.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AP-SORT line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    1d. The item-0 check (R772(c)): --check-plan byte-identical for Block 264; the
        plan's numstat read, its "−" count zero (I2), R2's 234 printed beside its "+"
        count as a reading; the plan equal to HEAD's with Block 264 appended and
        nothing else (computed); the "ends at" lines counted before (R1, 220) and
        after, every earlier one kept; the last line "The decision log in this file
        ends at R866." once; r866.txt equal to 1a's; the three rules files byte-equal
        to HEAD's and unstaged (R777(b)); six-cell INT- rows counted before and after
        by R1's method, 218 and 218; the lines that begin "*Dated " 31 before and
        after; the staged set exactly three paths: the plan, 12ap_open/r866.txt and
        12ap_SORT/brief_12ap_SORT.md. Evidence by a redirect inside the check; quote
        the check.
    1e. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)), its subject naming this lane's row (R845(e)); push; level. Record
        hashes and parents.

  STEP 2 — The sort (read-only). Every answer is written to a file under
    ~/scratch/12ap-sort/ as it is made, package by package, and is taken from those
    files afterwards, never from memory of them: a compaction of this session must
    lose no answer. A count arrived at by eye is INFERRED; a computed value is
    reported with its command.
    2a. The rows (I3). In a clone made by this step at ~/scratch/12ap-sort/recount and
        used for nothing else, the recount is run as the open's 3c ran it, on the
        plan at the 1e commit, and a helper beside it (census_rows_12ap_sort.py)
        reads the chain's own and pk after the run and writes one line per id: id,
        class, package. EXPECTED: 292 lines; the JSON byte-equal to the committed
        one; the counts by package and class equal to that JSON's.
    2b. The terms (T2), into §0, each quoted with its place. Every line of the plan's
        Step 4 ("The four named states", "Session sequence to freshman", "While Run 7
        runs"), of R9, R25, R71, R539, R540 and R561 as the decision log states them,
        and of docs/architecture/pipeline.md, that says what Run 7 runs, where it
        ends and what reads its results. From them, and from nothing else: the
        command the record gives for Run 7 and the entry point it names (the path);
        and each entry point the record names as reading Run 7's results before a
        table of Paper 1 exists (the measurement). An entry point the quoted lines
        leave in doubt is named with the line that leaves it so, and is in the wide
        reading and out of the narrow one. Then R4's lines, re-read on the box.
    2c. The row census (census_rows_12ap_sort.py, its output census_rows_12ap_sort.txt),
        text only. For each id: the plan line or lines whose first cell is that id
        inside Step 2 (E1), the row's cells, and whether its text carries the closing
        mark (T3), with the commit or ruling the closing note names. Then the code
        the row names: every token in backticks, and every word that ends ".py", in
        the row's own cells, tested against git ls-files and, for a dotted or "::"
        name, against the file's top-level and class-level definitions by its syntax
        tree; each token is FOUND, NOT FOUND or NOT CODE. Reported, computed: rows
        CLOSED and OPEN by package and class; OPEN rows that name no code; OPEN rows
        of which no named file is found at HEAD, each listed. Such a row is a finding
        for §8, not a closed row, and it is read no further at 2e.
    2d. The import census (census_run7_12ap_sort.py, its output
        census_run7_12ap_sort.txt), syntax trees only. From each entry point of 2b,
        the set of files under engine/, scripts/ and analysis/ reached by following
        import statements, relative ones and those inside a function body included,
        to the end. Beside it, each place it cannot follow: importlib and __import__
        calls, runpy, and subprocess or os.system calls that start a Python file,
        each with its path, line and the literal it names if it names one. Output:
        for every file under the three roots, IN or OUT of Run 7's path, narrow and
        wide, and IN or OUT of its measurement, narrow and wide. Negative controls,
        on fixture files under the scratch root: a file nothing imports is OUT; a
        file imported only inside a function body is IN; the entry point itself is
        IN. A control that fails = STOP before 2e. What this census can show is that
        a file cannot be executed by an entry point, when it is OUT and no place it
        cannot follow could reach it. It cannot show that a file that is IN is
        executed.
    2e. The first read. For every row OPEN at 2c whose package is not P1, one line in
        rows_first_12ap_sort.tsv, each answer with the line it rests on (the row's
        own words, or a code line with its path and line at HEAD) and a tag, READ
        where the quoted line states the answer and INFERRED where it is drawn from
        it. Read for a row: its text in the plan; the entry its Evidence cell names
        (12f_triage_rows.md's minimum fix, full fix and acceptance test, or the
        read-out's entry); and the code it names at HEAD, as far as the answers need.
        The answers:
        - fix_touches: which of engine/, scripts/, analysis/, tests/, docs, the
          tools, a migration, the live database, the spec, the codebook a fix would
          change, from the row's own fix where it states one;
        - s1, s2, s3, s4 (T1), each yes, no or unknown;
        - pin (R608; R539's list): affecting, not affecting or unknown, with its
          reason;
        - run7_executes and run7_reads (Q3): NO-BY-CENSUS where every code file the
          row names is OUT at 2d under the wide reading and no unfollowed place of
          2d names it; otherwise yes, no or unknown from the code as read; NO CODE
          where 2c found none;
        - test_possible (Q4): yes, with the behaviour a failing test would assert, in
          one clause; or no, with why no behaviour is there to test (wording, a
          docstring, a document);
        - unit_key: a short label shared by the rows that one change and one
          acceptance test would close together.
    2f. The second read (T4, E3). A second reader is given, for every row of 2e: its
        id, its text from the plan, §0's terms and T1 as this brief words them, and
        the repository to read. It is given none of the first read's answers and is
        told to open nothing under ~/scratch/12ap-sort/ but its own input and output
        files, and nothing under 12ap_SORT/. It answers s1 to s4 and pin, each with
        the line it rests on, into rows_second_12ap_sort.tsv. The words given to the
        second reader are saved whole as second_reader_prompt.txt. How the rows are
        divided among readers is this session's to choose and to report; T4 holds
        for every row.
    2g. The join (census_rows_12ap_sort.py again, a second mode; computed). One file,
        rows_12ap_sort.tsv, one line per id of 2a under one header line: 2a's and
        2c's columns for every row, and for the rows of 2e both reads' answers and
        the lane. The lane is SLOW when either read answers yes or unknown to any of
        s1 to s4, and FAST when both reads answer no to all four. A row on which the
        two reads differ in any of s1 to s4 or in pin is marked DIFFER, whatever its
        lane. A row 2c set aside has no read and no lane and is marked SET ASIDE.
        Reported from the file, computed: rows by package, class and lane; the FAST
        rows that are Class 1, counted and listed by id; the rows marked DIFFER,
        counted and listed with both reads' lines; SLOW rows by the part that made
        them slow; FAST rows by test_possible; pin-affecting rows by package (R608);
        and option C's count, the OPEN rows outside P1 for which run7_executes and
        run7_reads are both NO-BY-CENSUS or no, by package and class, split by which
        of the two ways each was reached, under the narrow reading and under the
        wide one. The helper refuses to write the file if an id is missing or
        repeated, a required cell is empty, or its counts by package and class
        differ from 2a's.
    2h. Q1, P1's close. (i) Every clause of the record that says what a package close
        or P1's close is or requires, each quoted with its place: R607 whole; R540's
        last sentence; R753(d)(ii); R612 and the package plan it rules
        (12l_P1A/12l_P1A.md) where they speak of acceptance or of the package's end;
        R853(c); R863(a) and (k); and every other line of the plan that a search for
        "P1 closes", "P1's close", "package close" and "closed as a package" finds,
        the search and its count reported. (ii) One line per row of P1 (2a's pk), in
        rows_p1_12ap_sort.tsv: its unit, from its package cell; CLOSED or OPEN by its
        mark (2c); for an OPEN row, what its cells say is still owed, quoted; the
        commit at which its unit landed, from the dated units lines and the closures;
        the acceptance test the record names for the row or its unit, quoted with its
        place; and whether test ids of that name are among
        12ao_close/collected_ids_12ao_close.txt (computed). (iii) Stated from (i) and
        (ii), as facts and not as a plan: how many of P1's rows are CLOSED by their
        mark; for how many OPEN rows the record names an acceptance test that the
        gate of record collected; for how many it names none or one the gate did not
        collect; and what else the quoted clauses require of a close. No row is
        marked, closed or noted by this brief.
    2i. Q5, the lanes by package. From rows_12ap_sort.tsv: for each of P2 to P7, its
        OPEN rows by lane and class; then the candidate units, the rows grouped by
        unit_key within a package and lane, counted, with the largest five groups of
        each package listed by their rows. A candidate unit is this read's proposal
        and INFERRED; R607(a)'s grouping is a package Phase A's to confirm.
    2j. Q6, the steps. One table, steps_12ap_sort.tsv, one line per step of: this
        session's open (12ap_open/brief_12ap_OPEN.md read through its forms, steps 0a
        to 4); the last closeout (12ao_CLOSE/brief_12ao_CLOSE.md and 12ao_close/); and
        the last wrap (R865(g) to (i) in 12ao_close/r865.txt, and what /wrap itself
        does, read from its own text where this session may read it). For each step:
        what it does, in one line; what it protects, one or more of the engine (code
        and its tests), the live database, the record (the plan, the evidence, the
        ledger, the primers), other lanes, or nothing found; what the record shows it
        has caught, as the id of a ruling that records a stop or a finding at that
        step with a quoted line, or "none found" with the search that looked; and
        its cost where the record measures one (the times between this open's
        commits, its hold and its gate; a brief's lines). READ throughout. Nothing
        here says which steps a lane keeps.
    2k. The read-out, 12ap_SORT.md, in the form's order. "The blocking answers" first,
        each a sentence or a small table, computed figures only: P1's close (2h(iii));
        rows by package, class and lane with the DIFFER count; the FAST rows that are
        Class 1; option C's count both ways; FAST rows with and without a possible
        failing test; candidate units by package. Then §0 (2b and T1 to T4 as this
        brief words them); §1 the inputs quoted (R866(g)'s option text; R3 and R4's
        lines); §2 Q1; §3 Q2 to Q4, the method and the counts, with twenty rows
        quoted whole from the table as examples, chosen by a rule stated there and
        not by eye; §4 Q5; §5 Q6; §6 the figures a re-estimate needs and no forecast:
        rows and candidate units by lane and package, and, from git log
        a579915..HEAD, for each P1 unit the first and the last commit whose subject
        names it, with their UTC times, a unit whose commits cannot be told from the
        subjects being listed as such; §7 the options for the lanes ruling, each with
        what it would cost, none recommended as decided;
        §8 findings, among them every row 2c or 2e found gone, fixed already or
        mis-described, listed and not acted on (R509); §9 what could not be
        established read-only, the limits of 2d's census and of a lane read from a
        row's text first among them.

  STEP 3 — Commit the read-out: 12ap_SORT/12ap_SORT.md; rows_12ap_sort.tsv,
    rows_first_12ap_sort.tsv, rows_second_12ap_sort.tsv, rows_p1_12ap_sort.tsv and
    steps_12ap_sort.tsv; census_rows_12ap_sort.py and census_run7_12ap_sort.py with
    their .txt outputs; second_reader_prompt.txt; and step 0's job-read files, if any,
    into 12ao_close/ under their names. The staged set is exactly those, nothing under
    engine/, tests/, scripts/, analysis/ or data/ (asserted). No file is staged that
    holds a path under a home folder or worktree of another lane which no file
    tracked at HEAD holds. For that read: such a place is another lane's project
    directory, a worktree of it, a scratch or data directory of its own, or a run
    directory of its own under the shared pytest temp root (R866(f), finding 3);
    ~/logs is the host's shared log directory and is not one (R842(d)); a path under
    site-packages of this project's own environment is not one. A file that holds
    one is held out and reported, the path not written into any committed file. A
    negative control comes first: over a file this step makes under
    ~/scratch/12ap-sort/, holding one made-up path of each kind named, the read must
    find each, or it is unproven and = STOP before the commit. Fingerprint IDENTICAL
    before and after the push; level; the ledger row as 1e states. Record hashes.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; any job that had run was read.
  G2. Item 0 one commit that passed 1d in one chain: r866.txt at the architect's hash;
      Block 264 by the tool; no row changed; the rules files untouched by content; the
      brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. I3 held: 292 ids from the chain, the JSON byte-equal. rows_12ap_sort.tsv holds
      each id once, written by the helper after its own refusals passed. Every figure
      in "The blocking answers" is computed from a committed file by a committed
      instrument, with its command.
  G4. 2d's three negative controls held, and its unfollowed places are listed.
  G5. Every row of 2e has two reads by two readers, or is marked "second read not
      made" with E3 reported; the second reader's words are committed; every answer
      of either read has its quoted line and its tag.
  G6. No row, class, package, unit, dated line or note changed in the plan beyond
      Block 264; no file under engine/, tests/, scripts/, analysis/, review_specs/ or
      data/ changed; no model loaded; no connection to live; pushed, level,
      fingerprint IDENTICAL; ledger.

OUT OF SCOPE: any ruling on lanes, on option C or on a rule; any fast-lane or slow-lane
  work; P1's close, and any closing mark, note or dated line on any row; whether a
  row's finding is still true at HEAD (R607(a)'s confirmation), beyond 2c's count of
  rows whose named code is not found; any move of a row's class or package; any edit
  under engine/, tests/, scripts/, analysis/, docs/architecture/, docs/inventory/ or
  CLAUDE.md; any change to the id list, the glosses file or STANDING_RULES.md, and any
  draft of a rule's text; a forecast of the date of the tag; the tools items; the
  held files and their backup; the gate's hold and R864(a)'s first test (R866(h));
  the stale text in docs/architecture/ (the HK-ARCH line's); any file of another lane
  and any message to another lane; any run of the pipeline, of a test or of a gate;
  the closeout, the band and the recount beyond 2a; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request but git's, no restart, no live write, no query on live, no connection to
  live. A lane written by this sort is a reading for the PI's ruling and puts no row
  in a lane. The read-out states options and what each costs; it recommends nothing
  as decided (R801(g)). A departure from a value this brief gives is reported before
  the check that uses it is run (R835(d)). ~/scratch/12ap-sort/ is the one place a
  helper may write to or delete from (R658(c)). T1 to T4 and step 3's reading of
  another lane's place are this brief's only and expire with it.

FINAL REPORT FORMAT: plain sentences first, tables after. (0) the pre-check table, with
  any job read; (1) item 0 — the block file with its model quoted, the render
  comparison, r866.txt's hash, the brief file's sha256, bytes and lines, the check
  verbatim, chain, hashes, numstat, the plan's new sha256, bytes and lines,
  fingerprint, the ledger message; (2) "The blocking answers" as the read-out has
  them, whole; then 2a's tie-out, 2b's entry points with the lines that name them and
  any left in doubt, 2c's counts, 2d's sizes, its controls and its unfollowed places,
  how the rows were divided among readers, the DIFFER rows listed, Q1's three
  statements, Q5's table, Q6's table whole, and §7 to §9 as committed; (3) the
  read-out commit, its staged names, hashes and any file held out; (4) contradictions
  and findings, numbered, each with its quoted line; (5) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool
  refuses or that does not read (1b), I2 false, or a check failure or crash at 1d
  (R763(c)) = STOP before the item-0 commit. I3 false = STOP before 2b; item 0
  stands. A negative control of 2d that fails = STOP before 2e. The helper's refusal
  at 2g = STOP before 2h, the refusal quoted; the table is not written by hand. Step
  3's negative control missing a path = STOP before the commit. An expectation
  mismatch (E1 to E3) is reported and the work continues. A record or code line not
  found as R1 to R5 quote it is a finding; the record and the code govern and the
  sort proceeds from them. A row whose questions cannot be answered from the record
  and the code is answered unknown, never guessed, and is named in §9. A spec premise
  that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. No lane is ruled by this brief. Do not start P1's close or
  any fix. Await the next brief or ruling in this session.
  STOP-12AP-SORT

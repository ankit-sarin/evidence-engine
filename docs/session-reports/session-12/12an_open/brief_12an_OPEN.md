CLAUDE CODE

================================================================================
SECTION 1 — RULINGS TO TRANSCRIBE (R852 and R853, PI rulings 2026-12-11 UTC; not in the
decision log)
================================================================================

The two are transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, in this order, as the next two blocks
of the decision log (Blocks 250 and 251).
R852 is not repeated here: r852.txt is written from the committed resume file, as step
2a of the brief states. The architect's hash of that content:
  r852.txt: sha256 b875321e01f8a5bf6eb564c3f21e8a2e329c0122dfabc5b33b918162a8e76fb6,
            4507 bytes, 57 lines, one trailing newline.
For R853, the lines between the two marker lines, exclusive of the markers, are the byte
content of the file the markers name. Write the file from those lines exactly: same
characters, same line breaks, one trailing newline. Never retype a ruling. The
architect's independent hash:
  r853.txt: sha256 5570c062942f590d1ea381e3d5b9b23a3734beafd47f0c758174287ba65aaba7,
            11389 bytes, 139 lines, one trailing newline.
Inside r853.txt, the four lines that read "----- BEGIN replacement 1 -----",
"----- END replacement 1 -----", "----- BEGIN replacement 2 -----" and
"----- END replacement 2 -----", and the long line between each pair, are part of the
ruling.

===== BEGIN r853.txt =====
RULING [evidence-engine 12am-R853] — wrap ruling: closeout accepted; the PI's words on the
  band: the four clean gates, 918–1121 s, for 12an only, R677(f) set aside once more; the
  PI's words on the units count: forty fix units, thirty-eight landed, U35 and U36 not; one
  stop, no pause, no architect's error; readings; no standing rule; lane line approved on
  two replacements and applied; close now
STATUS: PI ruling, 2026-12-11 UTC, session 12am, on architect recommendation, on the PI's
  words "1 A 2 A" and the 12am-CLOSE closeout report as resumed under R852 (item 0
  b2a477a1f68ecb8d49f4b062a3bf1b3436c91b3e; closeout
  90e4f9848cc32f19ba0e7a9df9178197b22a3c07). Transcribe at item 0 of 12an-OPEN by
  transcribe_ruling.py, after R852, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the closeout report, quoted; wrapped lines joined): "12am-CLOSE is complete after
    its one stop: item 0 and the closeout are committed and pushed, and the lane line is
    drafted and not applied."; "No correction under R852(c) was needed beyond line 29.";
    "Plan +107 / −1; "ends at" 205 → 206; INT- rows 217 / 217; Block 249 byte-identical to
    the tool's render."; "Ledger: 1f6db09, parent e419641; staged names PROJECT_LEDGER.md
    only; no foreign rows."; "Plan:
    0510360ab4c96a7b35d144f5c0c90f305099ffdd9c7fbd425fa6042af7169833, 3,982,491 B, 24,436
    lines; +176 / −0."; "Ledger: cb91eae, parent 1f6db09; staged names PROJECT_LEDGER.md
    only; no foreign rows."; "291 rows, 95 / 59 / 137, 0 unclassed; dated lines 39 / 39;
    expected_holds true (E1 held)"; "217 at 1004e81, 217 at b2a477a; in 0, out 0"; "mean
    1072.528 s; 966–1179 s (E2 held)"; "mean 1019.455 s; 918–1121 s"; "23 MATCH / 0
    MISMATCH; the reader's rule takes 23 lines of three tokens (E4 held)"; "none had run
    since the 2026-12-10 pair, read at 04:09 UTC (E6 held); no job-read file written"; "ten
    found: the nine at their listed values, plus the U34B after-gate snapshot f772636c…1c54
    (E8 held)"; the lane line "sha256
    6c9e4dcecdbd2abc03cce5489ef1a0499e3d5163cf12488cdda16f326518154c, 9,323 B, 10 lines; not
    applied"; "the record holds no entry between 2026-12-11 00:46:15 and 03:51:15 UTC".
  READ (CC's): the report's five choices and findings 1 to 5; the lane line's five "+" lines
    as the report prints them, numbered from the file as its lines 6 to 10.
  READ (the architect's clone at origin main 90e4f9848cc32f19ba0e7a9df9178197b22a3c07): the
    two hashes in STATUS in a straight chain on b05bf44; 12am_CLOSE/brief_12am_CLOSE.md,
    12am_CLOSE/brief_12am_CLOSE_R1.md and 12am_open/r851.txt equal to the architect's copies
    by cmp; the plan's sha256
    0510360ab4c96a7b35d144f5c0c90f305099ffdd9c7fbd425fa6042af7169833, last line "The
    decision log in this file ends at R851."; twenty-nine files in 12am_close/; git diff
    --stat c653598 HEAD on engine tests scripts analysis review_specs, empty;
    12am_close/band_computation.txt, "inputs under R677(f) as written (the last four
    standard gates on this host state, confounded readings included with their confounders
    recorded): 1000.13, 1025.09, 1053.46, 1211.44", "mean 1072.528 s; x0.9 965.275; x1.1
    1179.781" and "rounded inward: 966–1179 s"; 12am_close/units_total_read.txt, "P1's
    package plan — 35 fix units, U01–U12 and U14–U36, with the comparison rehearsal placed
    as U13", "U38 never raised it" and "U13 left out as R612(m) has it, forty fix units,
    thirty-eight landed, two not".
  INFERRED — BLOCKING (verified before R853(g) is carried out; false = STOP, nothing
    applied): the lane-line file's sha256 is the report's, and each of the two passages
    R853(g) replaces occurs once among the file's lines that begin "+".

R853(a) — The 12am-CLOSE closeout is accepted as committed: item 0 b2a477a (Block 249;
  r851.txt and the brief file equal to the architect's copies; INT-j12-32 CLOSED on
  c653598; the dated units line with its clause; the rules files untouched), the closeout
  90e4f98 (the closure and the 12an expected-values block; 12am_close/'s files; the new
  recount script at 291; the retention file and the expected-nightly file each read by its
  reader; the held files listed from disk, ten; the failed check with its outputs and the
  revised one; the resume file), ledgers 1f6db09 and cb91eae. E1 to E8 held as measured.
R853(b) — The PI's ruling on the band, in his word: "A", the first of two options the
  architect put. The band for session 12an is 918–1121 s: ±10% of the four standard gates
  on this host state with nothing beside them as the rulings read them, 999.15, 1000.13,
  1025.09 and 1053.46 s (mean 1019.455 s), rounded inward. This sets aside R677(f) once
  more, for 12an only, and on the PI's word; its own figure at this closeout is 966–1179
  s. R677(f) is not amended and stands for every later cut. A 12an gate outside the band
  is reported with its concurrent jobs, not adapted to. The 12an closeout computes its
  figure under R677(f) as written, from the last four standard gates this host state then
  has, with the clean gates' figure beside it as a reading, and its wrap ruling sets the
  band.
R853(c) — The PI's ruling on the units count, in his word: "A", the first of three options
  the architect put. P1's fix units are counted on one basis: every unit number but U13,
  the comparison rehearsal, which R612(m) set outside the count. On that basis P1 has forty
  fix units, U01 to U12 and U14 to U41; thirty-eight have landed; two have not, U35 and
  U36. The total the dated lines carried, 39, left out U38, which was never added when it
  landed, while their "done" figures counted U13 and U38. The earlier dated lines stand
  unedited. 12an-OPEN's item 0 writes one dated units line that says so, its text carried
  in that brief, with 12am_close/units_total_read.txt named as its evidence. No unit and
  no row moves by this clause.
R853(d) — The stops, counted from the rulings: one, R852(a), CC's, a fault in its own check.
  Pauses: none. The architect's errors this session: none. The session's measured point
  for the estimate: one CC session, from the open's step 0 at 20:02 UTC on 2026-12-10 to
  this wrap, with an interruption at its usage limit from 00:46 to 03:51 UTC on
  2026-12-11; one fix unit landed, U34; one Phase A read-out and one design ruling; two
  gates; no standing rule; one stop.
R853(e) — Readings, no row. The report's five choices are accepted as made. Finding 1, a
  first paste cut off with nothing written from it, is a reading. Finding 2, three helper
  faults, none in a committed file, is CC's. Finding 3 is as (d) records it. Finding 4,
  the shared temp root at 1.9 GB from other lanes' test runs, joins the cross-lane readings
  for dgx-infra. Finding 5, the block inserted with its blank line on the other side and
  the same resulting lines, is a reading.
R853(f) — Carried to 12an and the plan, from the closure's "Carried forward": U35's Phase A,
  then U36; INT-ae12-2 with a retry-after on other errors; the 60 s ceiling, to revisit
  when a cloud arm is enabled; the HK-ARCH lines; B14; the tools items; the cross-lane
  readings and what is owed between lanes; the untracked directory in claude-config, left
  as it lies (R849(d)); the 2026-12-11 and later nightlies against
  12am_close/expected_nightly_20261211.md while the engine tree is c653598's.
R853(g) — The lane line (sha256
  6c9e4dcecdbd2abc03cce5489ef1a0499e3d5163cf12488cdda16f326518154c, 9,323 bytes, 10 lines,
  ~/scratch/12am-close/lane_line_12am.txt) is approved with two replacements. First verify
  the file's sha256. Then write ~/scratch/12am-close/lane_line_12am_r853.txt, the file with
  these two changes and no other, each passage quoted from the file before it is replaced,
  with the number of the file line it was found in. Each passage is found by its first and
  last words among the file's lines that begin "+", never by a line's position: (1) the one
  passage that runs from "fix units 39, done 39 by the dated line" to "the wrap ruling's
  question)" becomes the text between the first pair of markers; (2) the one passage that
  runs from "the closeout's figure for the wrap ruling 966–1179 s" to "918–1121 s, a
  reading", with any emphasis marks that open or close it in the file, becomes the text
  between the second pair:
  ----- BEGIN replacement 1 -----
  fix units 40 by R853(c)'s count (U01–U41 without U13, the rehearsal), done 38, U35 and U36 not landed; the dated line's "39, done 39" stands unedited and is corrected by a dated line at 12an-OPEN's item 0 (`12am_close/units_total_read.txt`)
  ----- END replacement 1 -----
  ----- BEGIN replacement 2 -----
  **the band for 12an 918–1121 s (R853(b))**, ±10% of the four gates with nothing beside them (mean 1019.455 s), R677(f) set aside once more on the PI's word; R677(f)'s own figure, from the last four gates, is 966–1179 s
  ----- END replacement 2 -----
  Each replacement is the text between its markers without the two leading spaces. Print
  the new file's sha256, bytes and lines, its diff against the draft, and its last "+" line
  whole. If the sha256 differs, or either passage is not found once, STOP before anything
  is applied and report what stands. Otherwise apply the new file: in
  ~/claude-config/primer.md, find this lane's five lane lines by content as one run
  (R834(b)), which must equal the file's five "−" lines, and replace them with its five
  "+" lines, applied from the file, not from a paste; commit primer.md with any
  uncommitted hook row, the staged names printed first and nothing of skills/.trash/ among
  them (R846(b), R849(d)); push; level.
R853(h) — 12an-OPEN checks claude-config at the commit the wrap leaves (the lane-line commit,
  or a child carrying only hook rows, reported), level and clean as R849(d) reads "clean",
  the lane lines found by content. Its item 0 writes R852, from the marker lines of the
  committed 12am_CLOSE/brief_12am_CLOSE_R1.md, and this ruling, as the next two blocks
  (Blocks 250 and 251), copies lane_line_12am_r853.txt into 12am_close/ with r852.txt and
  r853.txt beside it, and writes (c)'s dated units line; no standing rule, the three rules
  files untouched by content. It runs session_open_check.py and the explicit steps against
  the "Expected values at session-12an open" block, its band line read with (b); the
  recount by 12am_close/recount_12am_close.py, whose own expectation of the dated lines
  will no longer hold once (c)'s line is written; reads the 2026-12-11 and every later job
  run before it against 12am_close/expected_nightly_20261211.md; the gate by the wrapper
  as a unit, against 918–1121 s (b). Its brief is committed at its item 0 as
  brief_12an_OPEN.md, in 12am_open/brief_12am_OPEN.md's form. Then U35's Phase A.
R853(i) — Session 12am closes now. After R853(g) has landed, run /wrap; this ruling authorizes
  /wrap's own commits and pushes and nothing else. The project primer and the global primer
  record the session as the lane line states it. Lane status: closed clean; next,
  12an-OPEN. Report the new lane-line file's sha256, bytes and lines, the two passages as
  quoted from the draft with their file lines, the lane-line commit's hash and parent, the
  wrap's verdict, and the archive command to be run after /exit.
===== END r853.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12an-OPEN] — session 12an open: pre-check (the 12am close and wrap
  claims against disk; the between-session readings), the scheduled-job reads from the
  2026-12-11 pair on, item 0 (R852 and R853 as the next two blocks by
  transcribe_ruling.py; the 12am lane-line copy; one dated units line in the plan; no
  standing rule; this brief committed as pasted), the reference files read against the
  open check's readers, session_open_check.py plus the explicit steps, the gate as a
  unit against 918–1121 s, the evidence in a commit of its own.
PURPOSE: Open refactor session 12an on origin main and leave a verified base for U35's
  Phase A. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, rules-file or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session. If this block as pasted does not end with the line
  STOP-12AN-OPEN, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12an_open, launched
  by docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 250 and 251 appended by the tool;
  the one dated units line of 2c2 with the one empty line before it; nothing else);
  docs/session-reports/session-12/12am_close/ (at item 0, three new files, r852.txt,
  r853.txt and lane_line_12am_r853.txt; the job-read files at step 4; no file already
  there is changed); a new directory docs/session-reports/session-12/12an_open/
  (brief_12an_OPEN.md at item 0; at step 4 gate_12an_open/, gate_launcher_stdout.txt,
  hold_snapshot.txt and between_sessions_read.txt, each file of these unless D12 holds
  it out); ~/scratch/12an-open/ (new); the claude-config ledger (one commit per
  evidence-engine commit); git push on both repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12am for 12al
  and 12an for 12am (so: every file already in 12am_close/, with no exception; every
  earlier close or open directory; ~/scratch/12am-*/ read and copied from, never
  edited); every line the plan holds at HEAD (none is edited or removed; the earlier
  dated units lines stand as they are, R853(c)); the three rules files; CLAUDE.md; the
  seventeen clones of V6 (named and tested from outside; not entered, and no git
  command run inside one, R822(e)) and every other entry of ~/scratch (nothing deleted,
  moved or cleaned; none entered except where a step names it); the ten held files of
  V7 and the three lane_models_read.txt files of R15 (hashed where they lie; not
  copied, not quoted, not committed); every home folder of another lane (not read, and
  not named in any file this open commits); ~/claude-config/skills/.trash/ (not opened,
  not listed further, not moved, removed, ignored or staged, R849(d)); the health job,
  its script, its schedule and every file of the lane that owns it (read, never
  edited); ollama.service (read by systemctl show; no restart, no stop, no pull, no
  model call).

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R853(h)): 12am_open/brief_12am_OPEN.md (sha256
  b1e74442449fb9e75f8773b563f4cb43111a2092094e11eac2d6cf959cc8c169, 911 lines) is this
  brief's form; it had no resume. Its own FORM paragraph names the nine files it is
  written on, each with its sha256 and line count: 12al_open/brief_12al_OPEN.md,
  12ak_open/brief_12ak_OPEN.md with its two resumes brief_12ak_OPEN_R1.md and
  brief_12ak_OPEN_R2.md, and the open briefs of 12aj, 12ai, 12ah, 12ag and 12af, the
  last holding the steps' full text. The architect re-computed the nine at HEAD and each
  equals the value that paragraph gives. Verify the ten hashes and read the eight
  briefs' Section 2s and the two resumes' Section 2s whole before step 0. If any of the
  ten is not read whole, say so before step 0 and not after the work (R835(d)). Each
  step below is the step of the same number, 12af's text read through the deltas of
  12ag, 12ah, 12ai, 12aj, 12ak, 12al and 12am in that order, with this brief's values in
  place of theirs; this brief states only what differs. Quote the step before running
  its counterpart. The record of the 12am open is the model for each file this open
  writes: item 0 0b67dbd7d3a92a2fcf324225abddae99191fb78f, evidence
  7a0b77ad5aad2b8eaa05fe225e6fe11900081c46, and ~/scratch/12am-open/. Where a form and
  this brief disagree, this brief governs; where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). The
  deltas from 12am's brief:
  D1. Two rulings, R852 and R853, and no standing rule. The three rules files are
      asserted untouched (2e). R852's file is written from a committed resume file
      (R17, 2a). Item 0 appends to no file of a close directory: 12am's step 2c2, the
      band addendum, has no counterpart. In its place 2c2 below writes one dated units
      line into the plan (R853(c)), and states that step whole.
  D2. One earlier CC session is read at 0f (V3). The architect knows of no CC session of
      this lane between the 12am wrap and this open.
  D3. Job reads: the 2026-12-11 pair, then every pair after it. Each date gets its own
      files, health and nightly both: 12am_close/ holds no health file and no nightly
      file for any date (R4). No nightly on c653598's tree is in the record yet, so the
      nightly read file's model is one read on the tree before it (R4), with this
      tree's values from R10. The weekday of each date is read from the log and from
      date, never from this brief; a Sunday by UTC is a sweep day and every other day
      a light-check day (R813(b)). No line of any log is predicted here.
  D4. 0h keeps 12am's (i), (ii), (iii), (v), (vi) and (vii), each with this brief's
      values. (iv) is the seventeen clones of V6, from outside. (vii) is written to
      ~/scratch/12an-open/lane_models_read.txt and to no other file, never committed,
      with the 12ak, 12al and 12am files of the same name hashed beside it (V8). (viii)
      is the ten held files, hashed where they lie against
      12am_close/held_files_close.txt.
  D5. The job-read files and the two ruling files go to 12am_close/, as 12am's went to
      12al_close/.
  D6. 12am's D6, taken up again, restated here as R849(d) orders: for claude-config,
      "clean" means clean but for other lanes' pending ledger rows and the one
      untracked directory skills/.trash/, while it is the only such entry. A second
      untracked entry, or a modified tracked file that is not the ledger carrying
      pending rows, is not clean (I1). In claude-config no git add of a directory is
      run; each ledger commit prints its staged names first, and nothing under
      skills/.trash/ is among them.
  D7. The engine tree changed once in 12am, at
      c653598e2f25f2a1bbdaff6522d5317c7361dad1. Every comparison 12am's brief made
      against 43c1810's tree is made here against c653598's (R8), and the nightly's
      expected file is 12am_close/expected_nightly_20261211.md (R10).
  D8. 12am's D8, taken up again as written, task-only for this open (3a, 3b): the
      health key by the latest date read in step 1, one SKIPPED line expected on a
      light-check latest date and none on a sweep-day latest date.
  D9. 12am's D9 and step 3a2, taken up again as written, task-only for this open.
  D10. The retention reference is 12am_close/retention_close.txt (R13(a)). No earlier
      close's retention file is a reference for anything.
  D11. 12am's D11, taken up again as written: a blocking item that reads false stops
      the run before the next step, whatever that step is.
  D12. 12am's D12, the step-4 hold-out rule, taken up again as written, task-only, with
      its term defined here (R842(d)). "A home folder or worktree of another lane" is
      a directory that belongs to a project lane other than this one: that lane's
      project directory, a worktree of it wherever it lies, or a scratch or data
      directory of its own. ~/logs and every path under it is the host's shared log
      directory and is not another lane's place; a dated health-log name under it is
      of a form the record already holds. ~/claude-config is shared by the lanes and
      is not another lane's place; of skills/.trash/ this open writes the directory's
      own path and nothing under it (R849(d)). A path this definition does not let
      you class is not guessed at: the file that holds it is held out, and the count
      of such paths, not their text, is reported. Negative control as 12am's: the
      same read over ~/scratch/12ak-open/hold_snapshot.txt, a held file, must find a
      path; if it finds none the read is unproven and = STOP before the evidence
      commit. A held-out file is added to no list by this open (R847(e)).
  D13. The recount (3c) runs after item 0 has written the units line, so its own
      expectation of the dated lines no longer holds: it exits 1 for that reason, by
      design, and that is an expectation to report and not a stop (R853(h), R7).
  D14. Task-only, restated from R852(c), which is not a standing rule: a check made
      from an earlier check by replacement is read whole before its dry run. Its diff
      against its model is printed whole, and every literal in it that names a ruling,
      a block, a row, a commit, a hash, a path or a count is listed beside its 12an
      source in this brief. A literal that still carries a 12am-open value where a
      12an value belongs is corrected only by the plain substitution of the value
      this brief gives, and listed in the report; anything that would change what an
      assertion tests = STOP.

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-12
  11:02 America/Los_Angeles (UTC−08:00), which is 19:02 UTC on Saturday 2026-12-12; it
  is that stamp and not a reading of the box's clock (R838(c)). Valid outside the
  day's window (R812(a)): 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on
  Sunday, by UTC day. If the clock at step 0 is inside a day's window, or within 30
  minutes before one opens, STOP at once, write nothing and say so. The gate must exit
  before the next opening of a day's window: if step 3e cannot launch by 30 minutes
  before that opening, the hold included, STOP before 3e and report; item 0 stands.
  (Run on 2026-12-12 after 10:35 UTC or on 2026-12-13 before 06:30 UTC, that opening
  is 07:00 UTC on Sunday 2026-12-13, a sweep day, and the launch bound 06:30 UTC that
  day. Run after 10:35 UTC on 2026-12-13, the opening is 09:00 UTC on Monday
  2026-12-14 and the bound 08:30 UTC that day.) If the clock reaches 15 minutes before
  an opening with a commit pending, hold with the work on disk uncommitted and resume
  after 10:35 UTC, as the form's TIMING. Every date, weekday and opening is read from
  date -u and the logs, never from this paragraph. The two blocks' transcribed date
  and the units line's date are the item-0 commit's UTC date, read at commit time
  beside the day boundary (R775(a), (d)); the blocks' made date is the rulings' own,
  2026-12-11.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12am-CLOSE closeout report and the wrap, as R853 quotes them in Section
    1): the closeout is 90e4f98, its parent item 0 b2a477a; the plan 0510360a…9833,
    3,982,491 B, 24,436 lines; 291 rows (95 / 59 / 137, 0 unclassed), dated lines 39
    with 39 done; six-cell INT- rows 217 → 217, in 0, out 0; the band 918–1121 s
    (R853(b)).
  READ (the architect's clone of origin at 90e4f9848cc32f19ba0e7a9df9178197b22a3c07,
    made after the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        0510360ab4c96a7b35d144f5c0c90f305099ffdd9c7fbd425fa6042af7169833, 3982491 bytes,
        24436 lines; last line "The decision log in this file ends at R851."; last block
        249 (its header at :24334); no "**Block 250.**"; 206 lines begin "The decision
        log in this file ends at R" (counted by grep on that prefix at line start).
    R2. "Expected values at session-12an open" starts at plan line 6776 and its list of
        first items ends at 6814. It is the expected-values source for this open; read
        it whole at 0c. Two of its bullets are read with R853 and are not
        contradictions: its wall-time bullet names 966–1179 s as R677(f)'s figure and
        918–1121 s as a reading, and the band is R853(b)'s, 918–1121 s; its pre-tag
        bullet's "39 with 39 done", "expected_holds true" and a JSON byte-equal to the
        committed one hold only until item 0's units line is written (D13). This brief
        repeats a value from the block only where the value gates a stop.
    R3. Rules files: docs/plan/STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        docs/plan/standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        docs/plan/standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e (48 entries).
    R4. 12am_close/ holds 29 files. None is named r852.txt, r853.txt or
        lane_line_12am_r853.txt. It holds no health_job_, health_journal_, nightly_ or
        nightly_ids_ file for any date; its dated names are the closeout's
        earlyoom_grep_20261211.txt, nvrm_this_boot_20261211.txt and
        expected_nightly_20261211.md. The names of record: for a light-check day,
        12al_close/health_job_20261210.txt and health_journal_20261210.txt; for a sweep
        day, 12ak_close/health_job_20261206.txt and health_journal_20261206.txt; for a
        nightly, 12al_close/nightly_20261210.txt and nightly_ids_20261210.txt, read on
        43c1810's tree; for the open's one NVRM read,
        12al_close/nvrm_this_boot_20261210_read.txt. 12am_open/gate_12am_open/ holds 19
        files, with gate_launcher_stdout.txt and hold_snapshot.txt beside it. No
        12an_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12am_close/r510_12am.txt reads "1004e81:
        217; b2a477a: 217; rows in 0 []; rows out 0 []", its method line "lines
        starting '| INT-' with six ' | '-separated cells, as 12al_close/r510_12al.txt's
        method line". The architect's count by that method at 90e4f98: 217.
    R6. Three block headers are the models for item 0's metadata. Block 244 (R846, a
        ruling on a stop, its file written from a committed resume, another ruling
        beside it; plan :23801) names its report "on the 12al-CLOSE stop report (stopped
        at step 0, nothing written to either repository)" and has the sentence "The
        12al-CLOSE-R1 resume that followed the ruling in the paste is not part of the
        block." Block 245 (R847, a wrap ruling with its lane-line copy; plan :23857)
        names its report "on the PI's words "…", and the 12al-CLOSE closeout report as
        resumed under R846 (item 0 <full hash>; closeout <full hash>)", each hash in
        backticks, with the sentence "The 12am-OPEN brief that followed the ruling in
        the paste is not part of the block." Each names the other blocks of its commit
        in "beside": Block 244 reads "in its own commit with Blocks 245 and 246, the
        lane-line copy, the dated addendum to 12al_close/band_computation.txt and the
        brief file it orders". Block 249 (plan :24334) is the model for naming a units
        line there: "with the INT-j12-32 closing note, the dated units line and the
        brief file it orders". transcribe_ruling.py is unchanged (R9), so what 12am's
        R6 states of it stands: it puts the report value into the header as given; on
        --append it refuses on three things only; each --append rewrites the plan with
        one block added.
    R7. 12am_close/recount_12am_close.py (sha256
        6915a565a691d16575a10177f9e414f1f9692ccccf1dab6e3fb0fb4f411e8a59) gives its usage
        in its docstring: thirteen arguments, twelve plans at the twelve commits it
        names (d7bafc4, 8b2c388, 1e15b50, 8659035, 52be363, 95873b5, 2f73fd6, df3e721,
        4884bc3, 45980ce, 7265c08, 0fa9748) and then docs/plan/ENGINE_REFACTOR_PLAN.md;
        "Writes recount_12am_close.json beside itself and prints it."; "run this script
        in a scratch clone before a commit (R673(b))". It runs
        12al_close/recount_12al_close.py inside itself and asserts that script's
        committed JSON. It reads the dated lines by one pattern, anchored at a line
        start, "\*Dated [^\n]*P1's fix units (\d+), done (\d+) ", takes the last match,
        compares it with (39, 39) inside "holds", and ends "sys.exit(0 if holds else
        1)". Its committed JSON is
        6f230d8077c1c7f506847a1aa754e7f689e61a81114073a46cffb05d9aa38c97, its "now" rows
        291, class_1 95, class_2 59, class_3 137, without_class 0, its
        fix_units_dated_lines units 39, done 39, expected_holds true. The architect ran
        it in a clone of 90e4f98 with 2c2's line inserted where 2c2 places it, its date
        2026-12-12: exit status 1; "now" unchanged; its JSON differs from the committed
        one in three lines and no other, "expected_holds": false, "done": 38 and
        "units": 40.
    R8. On engine tests scripts analysis review_specs: git diff --stat c653598 HEAD is
        empty; from 1004e81, "4 files changed, 380 insertions(+), 16 deletions(-)";
        from 977c499, "29 files changed, 3299 insertions(+), 621 deletions(-)"; from
        f4a5586, "108 files changed, 9876 insertions(+), 934 deletions(-)". 12am_close/
        holds diff_engine_since_1004e81.txt, diff_since_977c499.txt and
        diff_since_f4a5586.txt; the first line of each begins "#" and carries the time
        and HEAD of its read, so a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151;
        session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4. Each equals
        the value 12am's brief gave at its R9, so what the forms quote of the open
        check and of launch_gate.sh's usage line stands as quoted there.
    R10. 12am_close/expected_nightly_20261211.md is
        f8a2e15a5daf2ed613846ab324397bd9d90e22e2f0625ccaaa82d2ee5de54d68;
        12am_close/collected_ids_12am_close.txt holds 3,726 lines
        (b5fa56be7d052e94a6b9a9f875bbee4a0fdacbc3df2f929ae1fe6aecbbf7eb1d);
        12am_close/durations_12am_u34b.txt is
        860ad294a5b4246996f8d86e8452dc25f74297631d792af2d54aec74188bd712. The gate of
        record on this tree, 12am_U34B/gate_u34b/gate.log: "collected 3743 items / 17
        deselected / 3726 selected" and "3725 passed, 17 deselected, 1 xfailed, 2
        warnings in 1209.27s"; its gate_wall.txt "wall: 1211.436667010 s". That
        directory holds 18 files, one held out (R851(d)), so the model for the nineteen
        names is 12am_open/gate_12am_open/ (R4). git ls-files lists 74 files named
        brief_*.md.
    R12. 12am_close/host_state_close.txt (sha256
        e8d3980ce2ba63872fbc11a65eaa4831be83fad0b00cc3227837ef4c7a654779, 25 lines). Its
        four band values: "uname -r: 6.17.0-1032-nvidia"; "python: Python 3.12.3";
        "libsqlite3-0: ii libsqlite3-0:arm64 3.45.1-1ubuntu2.11 arm64 SQLite 3 shared
        library"; "nvidia driver: 580.173.02". Its readings lines give the boot id
        28c259b3-9066-4919-9662-d53ab21975ee, up since 2026-11-30 00:59:33 UTC;
        "ollama.service ExecMainStartTimestamp=Mon 2026-11-30 01:01:23 UTC;
        MainPID=2743; NRestarts=0; RestartUSec=10s; OLLAMA_KEEP_ALIVE=30m"; the health
        job's crontab line and its script's sha256,
        42c11f18ba8d3411b79196cc7c39c893ed67331669fc9cc7fa1ae058cd7de50b, both read
        from that file, not from this brief; and "kernel NV_ERR_NO_MEMORY lines this
        boot: 1", the one at 2026-12-06T07:03:15+00:00. Each is found in the file by
        its words, not by a line number.
    R13. The reference files a section of the tool parses, each read against its reader
        by the architect, the reader's rule run on the committed file:
        (a) retention: the reader's rule as 12am's R13(a) quotes it.
            12am_close/retention_close.txt (sha256
            fe9dc8c36a46bbacee9e289c1ac1278b3d98e67383ae3241e4b7263da25beec1, 29 lines):
            the rule takes lines 2–24 and no other, twenty-three lines, each of three
            tokens; eight paths are relative, ten begin "/", five begin "data/". Line 25
            is "# total: 23 MATCH / 0 MISMATCH"; lines 27–28 are "requests: 10 of 10
            equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
        (b) nightly: the reader's pattern and lookups as the forms quote them. Run on
            12am_close/expected_nightly_20261211.md they yield "collected 3743 items /
            17 deselected / 3726 selected"; "3725 passed, 17 deselected, 1 xfailed, 2
            warnings"; "pytest exit code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's
            output: 12am_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12am_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763), each the
            sha256 12am's R13(c) gave for 12al_close/'s. The stage section takes its
            values from the config and reads no close file.
        (d) probe_scratch: 12v_U37R/requests_index.json (sha256
            ab9f5c3e9471e58fe58658c79fbede4eb8f42d23de55ab83d0e452d382fde805) loads,
            holds ten keys, and every value holds "full_request_file_sha256".
    R15. 12am_close/held_files_close.txt (sha256
        0ed616d9bd9d53a36e9423bda3043f135edd750bff5763d7925e8d58ed1b25a4, 17 lines): ten
        rows, each "ruling | path | sha256 | bytes | lines"; then a line beginning "#
        count: 10 of 10 found where the rulings name them"; then a comment beginning "#
        beside the list, not held files"; then the three rows it introduces, for
        ~/scratch/12ak-open/lane_models_read.txt
        (cb9050b1fa12159c7ccdf6bcec31091b4074480ed83ead3448c5f566aab85609, 948 B, 14
        lines), ~/scratch/12al-open/lane_models_read.txt
        (de2c8b11b677f04f957c449d3e1a5a96bf9fd43cbe2f9c75ea0b7bed663ad4fe, 1034 B, 14
        lines) and ~/scratch/12am-open/lane_models_read.txt
        (7d7c4135a69be598d3a68b756550897ce32f9381f66a6d1eb97e10f3f4ef3f7a, 671 B, 12
        lines). The ten sha256 values equal the ten in the 12an block's Scratch bullet.
    R16. The plan holds one line that begins "*Dated 2026-12-11 (12am-CLOSE item 0,
        R851(b)):*" (at :948); it holds "P1's fix units 39, done 39 (U01–U34,
        U37–U41)" and is the last line R7's pattern matches. The line after it is
        empty, and the line after that begins "**L (12w additions, R707).**".
        12am_close/units_total_read.txt (sha256
        90d1d5bd470e3b1363b72a6789387ce8a853c2744f10260b25af4a28ec92dd0c, 19 lines)
        reads "U38 never raised it" and "U13 left out as R612(m) has it, forty fix
        units, thirty-eight landed, two not".
    R17. 12am_CLOSE/brief_12am_CLOSE_R1.md (sha256
        4e9dc104a683e24c704ce8fd3c01efb604ba8203dd69873c13f26bef989e2f60, 10048 bytes,
        135 lines) holds the marker lines "===== BEGIN r852.txt =====" and "===== END
        r852.txt =====", each once. The lines between them, exclusive of the markers,
        written to a file by the architect: sha256
        b875321e01f8a5bf6eb564c3f21e8a2e329c0122dfabc5b33b918162a8e76fb6, 4507 bytes, 57
        lines, one trailing newline; the first begins "RULING [evidence-engine
        12am-R852]" and the last reads "  This ruling states no standing rule."
  READINGS FROM OUTSIDE THE CLONE (unified plan v111 and R853; INFERRED by source; each
    is the value an item below is checked against):
    V1. claude-config after the 12am wrap: 22371d5a4d0af843840d585fe19628ef312a125a (the
        12am lane-line commit, primer.md only), parent
        cb91eae9c12d057b2fc8d37ef3a3c37107fe4fc0 (the closeout's ledger commit). Its
        working tree held one untracked directory, skills/.trash/, and nothing else.
    V2. ~/scratch/12am-close/lane_line_12am_r853.txt: sha256
        7289091331da8b3097badcf015634b7aa6b1bdf65257255f8051f9f894083fab, 9,396 B, 10
        lines. Since the wrap applied it, its five "+" lines are in
        ~/claude-config/primer.md as one run; they sat at 43–47 at the wrap, a reading.
    V3. CC session a4674c00-07d1-4a1e-9400-15af5dee8dd0 (12am; opened 2026-12-10 20:00
        UTC; no record entry between 2026-12-11 00:46:15 and 03:51:15 UTC, its usage
        limit; wrapped CLEAN-TO-EXIT 2026-12-11, exited, archived). The record may show
        two processes for it, the second a stopped copy with no terminal (pid 3777018)
        that the PI ended by signal on 2026-12-11 before the archive ran. Its first and
        last entry and its archive state are read from the record, never from this
        line.
    V4. The last jobs read before this open: 2026-12-10's pair, at 12am-OPEN. Neither
        job of 2026-12-11 had run at the 12am closeout's read (04:09 UTC).
    V5. ollama.service as R12 quotes it; Ollama 0.21.0; nothing resident at the
        closeout. Already in the record and not this lane's: three loads of qwen3:32b
        on 2026-12-09 and two of qwen3.6:35b-a3b on 2026-12-10, at 07:30:20 and
        17:28:06 UTC (R849(e)).
    V6. ~/scratch: the four 12am directories (12am-open/, 12am-u34a/, 12am-u34b/,
        12am-close/) beside those present at the 12am open and retained/; the seventeen
        clones 12ai-open/recount, 12ai-u41b/clone, 12ai-u30b/clone, 12ai-clna/clone,
        12ai-close/recount_clone, 12aj-open/recount, 12aj-u31r/clone,
        12aj-close/recount_clone, 12ak-open/recount, 12ak-u32a/clone,
        12ak-close/recount_clone, 12al-open/recount, 12al-close/units_clone,
        12al-close/recount_clone, 12am-open/recount, 12am-close/units_clone and
        12am-close/recount_clone.
    V7. The ten held files, not published (R847(e), R851(d)), at R15's ten rows.
    V8. At the 12am open the lane-model list did not hold deepseek-r1:32b in the
        Evidence Engine block and was unchanged since
        b5af93d854060402a33bdf767adfa0ff286d8dbe (R849(f)). Whether that has changed is
        not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before the next step, whatever it is; false = STOP, D11):
    I1. claude-config HEAD is V1's commit, or a descendant acceptable under R663(b) as
        R834(b) reads it and R853(h): level, clean as D6 reads "clean", no row of this
        lane missing, and the lane-line file's five "+" lines present in primer.md as
        one contiguous run, in order, byte-equal, the run present once.
    I2. The CC session of V3 is exited with no running process, nothing of this lane
        survives it, no gate-* user unit is loaded, and no CC session of this lane has
        a record entry between that session's last entry and this open's first. A
        session found in that interval is reported with its id, first and last entry,
        and = STOP.
    I3. Every nightly from 2026-12-11's on ran on a HEAD whose engine tree (R8's five
        paths) equals c653598's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends, and 2c2 only inserts: the plan's "−"
        count is read from the numstat and matched to zero, never assumed (R766(c)).
    I5. The health job still loads models on Sunday by UTC only, from 07:00 UTC, as
        R813(b) measured: read at 0h from its schedule and script. False if models are
        loaded on any other day, or a sweep can start outside 07:00–10:35 UTC. A changed
        script hash or crontab line with I5 still true is a finding, not a stop.
    I6. evidence-engine HEAD is the 12am closeout commit, clean and level, and no ref of
        the repository moved between the closeout's push and this open.
    I7. Read on the box by each reader's rule (3a2), the parsed reference files give
        what R13(a), R13(b) and R13(d) state.
    I8. The lines between R17's two marker lines, read on the box, hash to R17's
        value, and the plan at HEAD holds the three lines R16 names, as R16 names
        them, the first of them once.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12am-open/ still holds the config its passing open check ran on,
        block244.json, block245.json and block246.json, the item-0 and step-4 checks
        and the step-4 scan. If one is gone, the committed evidence, the block headers
        of R6 and the tools' docstrings govern, and what was missing is named in the
        report.
    E2. The recount exits 1, and its JSON differs from the committed one in the three
        lines R7 names and no other (D13).
    E3. Each health job on a day that is not a Sunday ran as a light check: three GET
        requests, no load, "Mode: light" in its log. Each Sunday's job ran the full
        sweep, held no FAIL and did not stand down on the lock. New NV_ERR_NO_MEMORY
        lines, if any, fall inside a sweep's window (1 this boot before them, at
        2026-12-06 07:03:15 UTC; a new boot id restarts the count and is reported). A
        light check that reports a lane model missing is quoted whole.
    E4. The gate lands inside 918–1121 s with no full suite and no encode beside it and
        no hold.
    E5. The host's four band values equal R12's. If one differs the band series
        restarts: report it before the gate and do not match the wall time.
    E6. The seventeen clones of V6 are present.
    E7. ollama.service reads as V5 states it, and the five digests equal the 12an
        block's. A new boot id, service start or MainPID is a reading, reported
        before the gate.
    E8. No file of this open's steps is read from a clone of evidence-engine under
        ~/scratch other than the one this open makes at 3c.
    E9. The ten held files read at R15's values, and the three lane_models_read.txt
        files at R15's three rows.
    E10. No model load by anything outside this lane since the 12am session's last
        entry, outside the health windows. A load found is a reading: its time and
        model reported, its sender only if the journal states it.

CONTRACT (steps, in order; evidence under ~/scratch/12an-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h, with:
    0a. Every 07:00 health run and every 09:00 nightly from 2026-12-11's on (V4).
        EXPECTED: a day's pair exists once the clock is past 10:35 UTC that day, and
        not before. (Run after 10:35 UTC on 2026-12-12 and before 2026-12-13's window:
        the two pairs of 2026-12-11 and 2026-12-12.) A nightly that should exist and
        cannot be found = STOP. A health run that is not where the earlier ones were is
        a finding.
    0b. HEAD 90e4f9848cc32f19ba0e7a9df9178197b22a3c07 and its parent
        b2a477a1f68ecb8d49f4b062a3bf1b3436c91b3e, each proved by cat-file -e; clean;
        fetch; 0 0; one worktree (I6). git diff --stat c653598 HEAD on R8's paths empty.
        Before this step's own fetch, 0h(v) is read. A commit on the closeout, or any
        other mismatch = STOP.
    0c. R1–R10, R12, R13 and R15–R17 (I8 among them). The directory listings are read
        and printed, not asserted. A name step 1, 2 or 4 will write that already
        exists = STOP (nothing is overwritten); the plan is the one existing file this
        open writes to, and only by 2b's two appends and 2c2.
    0d. claude-config (I1, V1): the form's reads, with the two hashes of V1 proved by
        cat-file -e and git log 22371d5..HEAD, every commit named by hash and lane and
        classed: this lane's or another's ledger rows only; another lane's committed
        change under R663(b); anything else, which = STOP. git status --porcelain
        printed whole and read as D6 reads "clean". This lane's ledger-row count is
        printed, as a reading. No dated note is written to the plan by this open; the
        classed list is reported for the ruling that follows.
    0e. The lane line (V2, I1): the file's sha256, bytes and lines; then 12ak-OPEN-R1's
        R1 method on its five "+" lines. EXPECTED: one match; the position printed, a
        reading. Then the run's fifth line printed whole with its code marks visible.
    0f. Leftovers (I2, V3): as 12am's 0f, with V3's session and its two readings (the
        gap in its record; a second process, if the record shows one).
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is
        a finding, and another lane's entry is counted, not named); ~/scratch/12am-open/'s
        and 12am-close/'s listings (E1); the temp root; the project primer's 12am block.
    0h. The between-session readings (read-only), written with each command and its
        timestamp to ~/scratch/12an-open/between_sessions_read.txt, in the form of
        12am_open/between_sessions_read.txt, (vii) and (viii) apart (D4):
        (i) The health job (I5): as 12am's 0h(i), against R12's crontab line and
            script hash.
        (ii) The snapshot timer, as the form's. A reading.
        (iii) ollama.service (E7), as the form's, against R12's ollama.service line.
        (iv) The clones (E6, V6), from outside only, as 12am's 0h(iv), for the
            seventeen.
        (v) The refs (I6), read before 0b's fetch, as 12am's 0h(v), with 90e4f98 for
            1004e81.
        (vi) How this open's config is supplied: as 12am's 0h(vi), the shape model the
            config E1 names, with its sha256. This open builds its own file at 3a.
        (vii) The lane-model list (V8), a reading, no stop, as 12am's 0h(vii), to
            ~/scratch/12an-open/lane_models_read.txt only; beside it the sha256, bytes
            and lines of the 12ak, 12al and 12am files of that name against R15's
            three rows.
        (viii) The ten held files (V7, E9): for each row of R15, sha256, bytes and
            lines by sha256sum and wc where the file lies, compared with the row.
            Nothing of their content is printed. A value that differs is reported with
            both values.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12an-open/ in R4's names with that date; one
    nvrm_this_boot_<read date>_read.txt for the whole open. Models: R4's, by the day's
    kind. Quote each model's header first.
    1a. Health (readings): as 12am's 1a, the NV_ERR_NO_MEMORY count against 1, and
        model loads outside the health windows counted from the 12am session's last
        entry as read at 0f (E10). For a sweep day also the log's own mode line,
        quoted, the number of models tested beside the twenty of 2026-12-06, and each
        new NV_ERR_NO_MEMORY line with the load beside it.
    1b. Nightly (governed): line for line against 12am_close/expected_nightly_20261211.md
        (R10), that date in the log and durations names; ids as a set against
        12am_close/collected_ids_12am_close.txt, 0 / 0 (R655(b)); the HEAD each ran on,
        named, and its engine tree compared with c653598's (I3).
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both
    values and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i), and read as D14 orders if it is made from an earlier one). The
    form's 2a–2f as 12am ran them, with 2c2 as stated here. The model, quoted before
    each counterpart is composed: the 12am open's item 0,
    0b67dbd7d3a92a2fcf324225abddae99191fb78f (Blocks 244–246: more than one block in one
    commit, one ruling file written from a committed resume, a wrap ruling with its
    lane-line copy, the brief file, the check, the ledger message).
    2a. Two files, each one write, each hashed straight after (R738(b), R739(b)) with
        its bytes and lines: 12am_close/r852.txt from the lines between R17's two
        marker lines, exclusive of the markers, against R17's hash; 12am_close/r853.txt
        from Section 1, against Section 1's hash. A mismatch on either = STOP, before
        2b.
    2b. ~/scratch/12an-open/block250.json and block251.json in the model's key set (E1,
        R6). Both: transcribed = the commit's UTC date; item "item 0 of the 12an-OPEN
        brief"; made_by PI; made_date 2026-12-11; session 12am; sentence form model;
        report as the ruling's own STATUS names it, whole, the full hashes in
        backticks, and report_short the same with short hashes. R852 (Block 250):
        report "the 12am-CLOSE stop report (stopped before the item-0 commit; three
        paths staged and uncommitted on <full hash>; nothing written to
        claude-config)"; followed "12am-CLOSE-R1 resume", as Block 244 has it for a
        ruling its resume carried; prev_ends R851. R853 (Block 251): report the PI's
        words "1 A 2 A" and the 12am-CLOSE closeout report as resumed under R852 (item
        0 <full hash>; closeout <full hash>), in Block 245's form; followed "12an-OPEN
        brief"; prev_ends R852. Each "beside" is composed by CC in the models' words
        for what this commit carries: the other block, the lane-line copy, the dated
        units line and the brief file. Quote the composed values. Render both to
        stdout and compare each header's element order with the models'. If the tool
        refuses, or a header does not read as one sentence, STOP before the first
        --append and report the render. Otherwise --append in order, 250, 251. A
        refusal at the second --append = STOP, nothing committed, the plan left as it
        then stands on disk and reported.
    2c. cp ~/scratch/12am-close/lane_line_12am_r853.txt into 12am_close/; sha256 equal
        to 0e's.
    2c2. The dated units line (R853(c)), after 2b's two appends. In the plan, find the
        one line that begins "*Dated 2026-12-11 (12am-CLOSE item 0, R851(b)):*" (R16),
        by those words among the lines that begin "*Dated ", never by a line number.
        Directly after it insert two lines: one empty line, then the single line
        between the two marker lines below, exclusive of the markers. In it the token
        <DATE> is replaced by the item-0 commit's UTC date as YYYY-MM-DD, the value 2b
        gives as "transcribed"; no other change is made to it. No existing line is
        edited, moved or removed.
----- BEGIN units line -----
*Dated <DATE> (12an-OPEN item 0, R853(c)):* a correction to the count the dated lines carry, with no landing: no unit and no row moves by this line. P1's fix units 40, done 38 (counted on one basis, every unit number but U13, the comparison rehearsal, which R612(m) set outside the count: the forty are U01–U12 and U14–U41; the thirty-eight landed are U01–U12, U14–U34 and U37–U41; U35 and U36 are not landed). The total the earlier dated lines carry, 39, left out U38, which was never added when it landed, while their "done" figures counted U13 and U38; the evidence is `12am_close/units_total_read.txt`. The earlier dated lines stand unedited. Rows 291 (95 / 59 / 137, 0 unclassed), as the 2026-12-11 line has them; rows in 0, rows out 0.
----- END units line -----
        EXPECTED after the write, read from the file: the R851(b) dated line, unchanged;
        an empty line; the new line, equal to the line above with the date in place,
        present once; an empty line; the line that begins "**L (12w additions,
        R707).**". The lines that begin "*Dated " number one more than at HEAD, and
        every one HEAD holds is present unchanged. R7's pattern, run over the plan,
        gives ('40', '38') as its last match. Anything else = STOP before the commit,
        the plan left as it then stands and the difference reported.
    2d. 12an_open/brief_12an_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AN-OPEN line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    2e. The item-0 check, as the form's, with: the last line "The decision log in this
        file ends at R853." once; the "ends at" lines counted before (R1's method, 206)
        and after (208), every earlier one kept; the plan's line count the prior count
        plus N, N read from the numstat, its "−" count zero (I4); r852.txt and r853.txt
        equal to 2a's; the three rules files of R3 byte-equal to HEAD's (R777(b),
        R853(h)); six-cell INT- rows counted by R5's method before and after, 217 and
        217; the units line as 2c2's EXPECTED states; the staged set exactly five
        paths: the plan, 12am_close/r852.txt, 12am_close/r853.txt,
        12am_close/lane_line_12am_r853.txt and 12an_open/brief_12an_OPEN.md.
    2f. As the form's. The ledger message is built from the diff (R801(f)), its subject
        naming this lane's row (R845(e)); other lanes' pending hook rows it carries are
        counted from the diff and named (R654(d)); the staged names are printed first
        (D6).

  STEP 3 — The session-open check, the explicit steps and the gate.
    3a. ~/scratch/12an-open/expected_12an.json in the shape of the config E1 names:
        evidence-engine at the 2f commit and its parent; claude-config at its HEAD and
        parent as measured when this file is written (D6), reported before 3b; the
        post-item-0 plan values and the three rules files at R3's hashes; every
        reference file 12am_close/'s, as the 12an block names them, the retention
        reference 12am_close/retention_close.txt with a match count of 23 (D10) and the
        root the model file gives; nightly at the latest date read in step 1; health by
        D8; the Ollama service start as read at 0h; cc_sessions with the id of V3 and
        its window as read at 0f. Every value from the 12an block, a 12am_close/ file
        or this run's own measurements. Quote the file, and print its diff of keys
        against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run, as
        12am's 3a2. EXPECTED: R13(a), R13(b) and R13(d) as stated. A line a reader
        would fail on, a retention line count other than twenty-three, or a lookup
        that finds nothing = STOP before 3b, the line quoted. A file the tool parses
        that R13 does not name is read the same way and reported; a line its reader
        would fail on = STOP before 3b.
    3b. As the form's, whole, on expected_12an.json, its output by redirect to a file.
        EXPECTED: exit 0, RESULT: PASS, and no SKIPPED line but D8's one on a
        light-check latest date. A crash in any section = STOP, the traceback and the
        line it failed on reported (R763(c)). A failed section other than health stops
        as the form's; health by D8.
    3c. Recount (R7, D13), in a clone made by this step at ~/scratch/12an-open/recount
        and used for nothing else, with the thirteen arguments its docstring names, the
        thirteenth the plan at the 2f commit. EXPECTED: rows 291, 95 / 59 / 137, 0;
        fix_units_dated_lines units 40, done 38; expected_holds false; exit status 1;
        E2. Rows or classes other than those = STOP before the gate. An assertion
        failure or any other crash = STOP before the gate, the traceback reported
        (R763(c)). Dated lines other than 40 / 38 are reported with the pattern's last
        match printed, and the run continues (R853(h)).
    3d. R510 at this open: the six-cell INT- rows at 90e4f98 and at the 2f commit by
        R5's method. EXPECTED 217 and 217, in 0, out 0, no class or package move;
        written to ~/scratch/12an-open/r510_12an_open.txt. Another value = STOP before
        the gate.
    3e. The gate, as the 12an block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12an-open/gate_12an_open/, session_name 12an_open (its home is the
        transient user unit gate-12an_open, no memory cap; never a CC background
        task), ref_ids 12am_close/collected_ids_12am_close.txt, ref_durations
        12am_close/durations_12am_u34b.txt, no selection. The model is the 12am open's
        step 3e and its record, 12am_open/gate_12am_open/ with gate_launcher_stdout.txt
        and hold_snapshot.txt beside it. One wait on gate_rc.txt, its pid reported.
        Report at launch what the launcher prints: the launch line, the unit's status
        and the Linger line. EXPECTED: the 12an block's counts line for line (3,725
        passed / 1 xfailed / 17 deselected, collected 3,743, selected 3,726; R10's two
        gate lines, the seconds apart); exit 0; ids 0 / 0; the unit's start line in
        the user journal; no model load in the gate's journal window; wall time inside
        918–1121 s — outside it, reported with the concurrent jobs named, not adapted
        to and not re-run (R853(b)); by E5, not matched at all if a band value
        changed; the nineteen files by name against gate_12am_open/'s, the durations
        file's name apart; durations against the reference, any phase slower by more
        than 10 s named. Every job of another lane beside the gate or inside its
        window is reported, from the snapshots and the temp root's listing after it. A
        red, a model load in the window, a unit that fails or is killed, or no
        gate_rc.txt at the wait's bound = STOP before 3f, the unit's status and journal
        reported.
    3f. As the form's, with the 12an block's collection figure (3,743), every other
        count of the form's 3f taken from the 12am open's record and not from an older
        brief, and R8's diffs against 12am_close/'s three diff files, their lines after
        the first compared by content.

  STEP 4 — The evidence commit (R731(c); model 7a0b77ad5aad2b8eaa05fe225e6fe11900081c46).
    First D12's read and its negative control, over every file named in this step.
    Then cp the gate's files into 12an_open/gate_12an_open/, gate_launcher_stdout.txt
    and hold_snapshot.txt beside it, step 1's files into 12am_close/ under their
    step-1 names, and between_sessions_read.txt into 12an_open/, each file unless D12
    holds it out; every sha256 equal after; scratch untouched. The step-4 check's
    staged set is exactly those files less the held-out ones, and no path named
    lane_models_read.txt, expected_12an.json, r510_12an_open.txt, block25*.json or
    recount_12am_close.json. The chain, the pushes, the fingerprint compares and the
    ledger row as the form's step 4, the ledger commit's staged names printed first
    (D6).

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5, I6 and I8
      verified; 0h's two files written; no git command run inside a clone of V6; the
      ten held files hashed and not copied; nothing under skills/.trash/ read.
  G2. Step 1: each nightly a line-for-line match on a tree equal to c653598's, ids 0 / 0,
      its window empty; each health job reported as readings with its form named; the
      files written per date.
  G3. Step 2: one item-0 commit that passed 2e in one chain, two blocks, the two ruling
      files at their hashes, the units line where 2c2 places it and no plan line
      removed, the rules files untouched; pushed, level, fingerprint IDENTICAL; the
      ledger row with trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's
      one SKIPPED line or none; the recount at 291 with 40 / 38 and exit status 1;
      R510 217 / 217; the gate at the 12an block's counts, inside the band or reported
      outside it, the hold reported as taken or not needed; 3f matched.
  G5. Step 4: D12's negative control found its path; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; its ledger row.

OUT OF SCOPE: U35's Phase A and every later unit. Any ruling on a finding of this open: it
  follows this open's report. Any edit to an earlier dated units line or to any other
  plan line; any unit or row moved. Any change to R677(f) or to the band: the band is
  R853(b)'s. Whether ~/scratch is backed up. The publication of any held file
  (R847(e)). The untracked directory in claude-config, the PI's and its owning lane's.
  Who sent the model loads of 2026-12-09 and 2026-12-10: not investigated here beyond
  E10's reading. A dated note to the plan on claude-config's commits. Any edit to a
  file already in 12am_close/, the recount script and its committed JSON among them.
  Deleting, moving or cleaning any clone, record, log or database under ~/scratch,
  the clones of V6, the test databases and the pytest temp root included. The tools
  items. The stale text in docs/architecture/ and analysis/ (the HK-ARCH line's). Any
  file of another lane, and any message to another lane. Any edit to the expected
  nightly file, either primer, the retention file, or a committed read-out or brief.
  Killing or cleaning any process, unit, tmux session or worktree. Any model call or
  Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12an-open/ as the one place a helper
  may write to or delete from (R658(c)). D6's reading of "clean", D8, D9, D11, D12, D13
  and D14 are this open's only and expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), as 12am's FINAL REPORT FORMAT words
  them, with: first, one line per form file of FORM saying it was read whole; in (0)
  the claude-config chain since 22371d5, each commit with its hash, lane and class,
  git status --porcelain there whole, 0e's match count and position, and 0h(viii)'s
  ten rows beside R15's; in (1) one row per date, and E10's reading; in (2) the two
  blocks' metadata as composed with the models quoted, the two rendered headers, the
  sha256, bytes and lines of r852.txt, r853.txt and the brief file, the units line
  quoted whole from the plan with the two lines before it and the two after it, the
  plan's numstat, and D14's list if a check was made by replacement; in (3) 3a2's
  printed lines, the claude-config values 3a used, the open check's output, then the
  recount's exit status and its JSON's diff against the committed one; in (4) what
  the launcher printed, the unit's journal start line, the hold, and the four band
  values beside R12's; in the step-4 section D12's negative control, the count of
  files read, and each held-out file by name with its sha256, bytes and lines and
  nothing of its content. Then the list of scratch paths read (E8). Then findings,
  numbered, each with its quoted line, including anything in R1–R17, V1–V8 or the
  FORM section the box contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values. A blocking item that
  reads false = STOP before the next step, whatever it is (D11): a step-0 mismatch, a
  hash cat-file -e does not prove, or I1, I2, I5, I6 or I8 false stops before step 1; a
  nightly mismatch or I3 false stops before step 2. A 2a mismatch, a render the tool
  refuses or that does not read (2b), a refused --append, I4 false, a units line that
  is not as 2c2 expects, a changed byte in a rules file, or a check that fails or
  crashes (R763(c)) = STOP before the item-0 commit. I7 false = STOP before 3b; item 0
  stands. A recount whose rows or classes differ, or that crashes, = STOP before the
  gate; its exit status 1 with 40 / 38 is expected and is not a stop (D13). The clock
  at the launch bound before 3e launches (a hold included) = STOP before the gate;
  item 0 stands. D12's negative control finding nothing = STOP before the evidence
  commit. An expectation mismatch (E1–E10), every health reading, 0h(vii)'s and
  0h(viii)'s readings, a file held out under D12, and every difference from V1–V8
  that no blocking item names are reported and the run continues. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U35's Phase A. Await the next brief or ruling in
  this session.
  STOP-12AN-OPEN

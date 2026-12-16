CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R860, PI ruling 2026-12-15 UTC; not in the decision
log)
================================================================================

R860 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 258).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r860.txt: sha256 27621bee36e9af85630d89f30c0c8b7b27bcf53bfe6d74b0ba50defc27c7f136,
            10184 bytes, 127 lines, one trailing newline.
Inside r860.txt, the two lines that read "----- BEGIN replacement -----" and
"----- END replacement -----", and the long line between them, are part of the ruling.
The block pasted at the 12an wrap carried a "CLAUDE CODE" header, marker lines and a
HANDBACK around the ruling; none of those is part of r860.txt.

===== BEGIN r860.txt =====
RULING [evidence-engine 12an-R860] — wrap ruling: closeout accepted; the PI's word on the
  band: the last four clean gates, 960–1172 s, for 12ao only, R677(f) set aside once more;
  no stop in the closeout; readings; no standing rule; the amendment of R677(f) carried to
  the PI as its own item in 12ao; lane line approved on one replacement and applied; close
  now
STATUS: PI ruling, 2026-12-15 UTC, session 12an, on architect recommendation, on the PI's
  word "A" and the 12an-CLOSE final report (item 0
  2fa8c13bc26a6c832ba5a99cd53145d720e0f646; closeout
  12f94372bbcda8f3700ff67397c455c28831961a). Transcribe at item 0 of 12ao-OPEN by
  transcribe_ruling.py, in the block after R859's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12an-CLOSE final report, quoted; wrapped lines joined): "Item 0 is 2fa8c13,
    the closeout is 12f9437, both pushed and level, with their ledger rows. No stop, no
    hold; every expectation E1–E8 held. The lane line is drafted in scratch and not
    applied."; "The plan after item 0: numstat +400 / −1"; ""ends at" 210 → 214; rows 217 /
    217."; "Ledger ec77af8b4c6609001f9e5de59228350a72e76929, staged name PROJECT_LEDGER.md
    only, no foreign row."; "23 files, +7,562: the plan (+183 / −0) and 12an_close/'s 22
    files."; "The plan, final: sha256
    22136ba9b11dcd9875bd47d3d1de5d27055a4933f7a936ffd4c6ea33e550b1fb, 4,136,116 B, 25,523
    lines"; "291 rows, 95 / 59 / 137, 0 unclassed; dated lines 40 / 39; expected_holds
    true."; "217 at 90e4f98, 217 at 2fa8c13; in 0, out 0"; "retention 23 MATCH / 0
    MISMATCH"; "ten held files found, ten of ten at 12am's values, none added."; "No health
    job or nightly had run after the 2026-12-14 pair when this closeout read"; "Ledger
    8807b7b59723fcebf582935280b7d7996bf09dd7, staged name PROJECT_LEDGER.md only, no
    foreign row."; the lane line "sha256
    b4c2ccb5f23c12d5ae26dc8c6b53b09f328b49498db900788cc232aa41097458, 9,615 B, 10 lines";
    "Its "+" lines are the file's lines 6–10".
  READ (CC's): the report's findings 1 to 6; the lane line's five "+" lines as the report
    prints them.
  READ (the architect's clone at origin main 12f94372bbcda8f3700ff67397c455c28831961a): the
    two hashes in STATUS in a straight chain on 5ba9e74; 12an_CLOSE/brief_12an_CLOSE.md and
    12an_open/r856.txt, r857.txt, r858.txt and r859.txt equal to the architect's copies by
    sha256; the plan's sha256
    22136ba9b11dcd9875bd47d3d1de5d27055a4933f7a936ffd4c6ea33e550b1fb, 4136116 bytes, 25523
    lines, last line "The decision log in this file ends at R859."; twenty-two files in
    12an_close/; git diff --stat 43c0fa3 HEAD on engine tests scripts analysis
    review_specs, empty; 12an_close/band_computation.txt, "mean 1112.265 s; x0.9 1001.039;
    x1.1 1223.492", "rounded inward: 1002–1223 s" and "the last four gates with nothing
    beside them as the rulings read them, 1025.09, 1053.46, 1069.78, 1114.38: mean 1065.678
    s; x0.9 959.110; x1.1 1172.245; inward 960–1172 s"; R853(b), "This sets aside R677(f)
    once more, for 12an only, and on the PI's word".
  INFERRED — BLOCKING (verified before R860(f) is carried out; false = STOP, nothing
    applied): the lane-line file's sha256 is the report's, and the passage R860(f) replaces
    occurs once among the file's lines that begin "+". The architect has not read that
    file; it lies in scratch.

R860(a) — The 12an-CLOSE closeout is accepted as committed: item 0 2fa8c13 (Blocks 254 to
  257; the four ruling files and the brief file equal to the architect's copies;
  INT-j12-33 CLOSED on 43c0fa3; the dated units line, 40 and 39; the rules files
  untouched), the closeout 12f9437 (the closure and the 12ao expected-values block;
  12an_close/'s files; the new recount script at 291; the retention file and the new
  expected-nightly file each read by its reader; the held files listed from disk, ten;
  the band computation), ledgers ec77af8 and 8807b7b. E1 to E8 held as measured.
R860(b) — The PI's ruling on the band, in his word: "A", the first of three options the
  architect put. The band for session 12ao is 960–1172 s: ±10% of the last four standard
  gates on this host state with nothing beside them as the rulings read them, 1025.09,
  1053.46, 1069.78 and 1114.38 s (mean 1065.678 s), rounded inward. This sets aside
  R677(f) once more, for 12ao only, and on the PI's word; its own figure at this closeout
  is 1002–1223 s. R677(f) is not amended and stands for every later cut. One gate has run
  on the tree that collects 3,806, at 1114.38 s. A 12ao gate outside the band is reported
  with its concurrent jobs, not adapted to. The 12ao closeout computes its figure under
  R677(f) as written, from the last four standard gates this host state then has, with
  the clean gates' figure beside it as a reading, and its wrap ruling sets the band.
R860(c) — The count for session 12an stands as R859(g) has it; the closeout added no stop,
  no pause and no architect's error. The session's measured point for the estimate is as
  the closure states it from the record: one CC session; one fix unit landed, U35; one
  Phase A read-out and one design ruling; two gates; three stops; no standing rule.
R860(d) — Readings, no row. Finding 1, the forms the form names in turn not read whole and
  said before step 0, the work done from the 12am closeout as the worked example, is
  accepted. Finding 2, the unpaired emphasis mark that ends the lane line's last line as
  it ends the primer's, is kept. Finding 3 is the record's own gap. Finding 4, the
  keep-alive line's "(among 5 OLLAMA_ values of its environment)" beside the 12am file's
  "(no other environment value)", is two wordings of a reading; 12ao-OPEN reads the
  service's environment names, no values, and says which holds. Finding 5 is CC's, caught
  before anything was written. Finding 6 is a reading.
R860(e) — Carried to 12ao and the plan, from the closure's "Carried forward": U36's Phase A;
  the two candidates under R509 for the PI to class (R858(e); R855(e)); row C10's text, a
  reading; CLAUDE.md's cloud bullets, the PI's; the HK-ARCH lines; whether ~/scratch is
  backed up, with the PI; the cross-lane readings; the untracked directory in
  claude-config, left as it lies (R849(d)); the 2026-12-15 and later nightlies against
  12an_close/expected_nightly_20261215.md while the engine tree is 43c0fa3's. And one
  item named here: the band has been cut from clean gates and R677(f) set aside at each
  of the last wraps on this host state, and the architect brings the PI an amendment of
  R677(f), as text with what "nothing beside it" means, as its own item in 12ao. Until
  the PI approves one in words, R677(f) stands unamended.
R860(f) — The lane line (sha256
  b4c2ccb5f23c12d5ae26dc8c6b53b09f328b49498db900788cc232aa41097458, 9,615 bytes, 10 lines,
  ~/scratch/12an-close/lane_line_12an.txt) is approved with one replacement. First verify
  the file's sha256. Then write ~/scratch/12an-close/lane_line_12an_r860.txt, the file with
  this change and no other, the passage quoted from the file before it is replaced, with
  the number of the file line it was found in. The passage is found by its first and last
  words among the file's lines that begin "+", never by a line's position: the one
  passage that runs from "the band for 12ao to be set by the wrap ruling" to "960–1172 s,
  a reading", with any emphasis marks that open or close it in the file, becomes the text
  between the markers; what follows the passage in the file, the parenthesis naming
  12an_close/band_computation.txt, stays:
  ----- BEGIN replacement -----
  **the band for 12ao 960–1172 s (R860(b))**, ±10% of the last four gates with nothing beside them (mean 1065.678 s), R677(f) set aside once more on the PI's word; R677(f)'s own figure, from the last four gates, is 1002–1223 s
  ----- END replacement -----
  The replacement is the text between its markers without the two leading spaces. Print
  the new file's sha256, bytes and lines, its diff against the draft, and its last "+" line
  whole. If the sha256 differs, or the passage is not found once, STOP before anything is
  applied and report what stands. Otherwise apply the new file: in
  ~/claude-config/primer.md, find this lane's five lane lines by content as one run
  (R834(b)), which must equal the file's five "−" lines, and replace them with its five
  "+" lines, applied from the file, not from a paste; commit primer.md with any
  uncommitted hook row, the staged names printed first and nothing of skills/.trash/ among
  them (R846(b), R849(d)); push; level. Task-only: the clock is read by date -u before
  that commit; at or after 08:45 UTC and before 10:35 UTC, hold and say so.
R860(g) — 12ao-OPEN checks claude-config at the commit the wrap leaves (the lane-line commit,
  or a child carrying only hook rows, reported), level and clean as R849(d) reads "clean",
  the lane lines found by content. Its item 0 writes this ruling as the next block (Block
  258), copies lane_line_12an_r860.txt into 12an_close/ with r860.txt beside it; no
  standing rule, the three rules files untouched by content. It runs
  session_open_check.py and the explicit steps against the "Expected values at
  session-12ao open" block, its band line read with (b); the recount by
  12an_close/recount_12an_close.py; reads the 2026-12-15 and every later job run before
  it against 12an_close/expected_nightly_20261215.md; the gate by the wrapper as a unit,
  against 960–1172 s (b). Its brief is committed at its item 0 as brief_12ao_OPEN.md, in
  12an_open/brief_12an_OPEN.md's form. Then U36's Phase A.
R860(h) — Session 12an closes now. After R860(f) has landed, run /wrap; this ruling authorizes
  /wrap's own commits and pushes and nothing else. The project primer and the global primer
  record the session as the lane line states it. Lane status: closed clean; next,
  12ao-OPEN. Report the new lane-line file's sha256, bytes and lines, the passage as
  quoted from the draft with its file line, the lane-line commit's hash and parent, the
  wrap's verdict, and the archive command to be run after /exit.
===== END r860.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ao-OPEN] — session 12ao open: pre-check (the 12an close and wrap
  claims against disk; the between-session readings, the names in the Ollama service's
  environment among them), the scheduled-job reads from the 2026-12-15 pair on, item 0
  (R860 as the next block by transcribe_ruling.py; the 12an lane-line copy; no plan line
  but the block; no standing rule; this brief committed as pasted), the reference files
  read against the open check's readers, session_open_check.py plus the explicit steps,
  the gate as a unit against 960–1172 s, the evidence in a commit of its own.
PURPOSE: Open refactor session 12ao on origin main and leave a verified base for U36's
  Phase A. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, rules-file or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session. If this block as pasted does not end with the line
  STOP-12AO-OPEN, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ao_open, launched
  by docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 258 appended by the tool; nothing
  else); docs/session-reports/session-12/12an_close/ (at item 0, two new files,
  r860.txt and lane_line_12an_r860.txt; the job-read files at step 4; no file already
  there is changed); a new directory docs/session-reports/session-12/12ao_open/
  (brief_12ao_OPEN.md at item 0; at step 4 gate_12ao_open/, gate_launcher_stdout.txt,
  hold_snapshot.txt and between_sessions_read.txt, each file of these unless D12 holds
  it out); ~/scratch/12ao-open/ (new); the claude-config ledger (one commit per
  evidence-engine commit); git push on both repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12an for 12am
  and 12ao for 12an (so: every file already in 12an_close/, with no exception; every
  earlier close or open directory; ~/scratch/12an-*/ read and copied from, never
  edited); every line the plan holds at HEAD (none is edited or removed, and no dated
  line is added); the three rules files; CLAUDE.md; the twenty clones of V6 (named and
  tested from outside; not entered, and no git command run inside one, R822(e)) and
  every other entry of ~/scratch (nothing deleted, moved or cleaned; none entered
  except where a step names it); the ten held files of V7 and the four
  lane_models_read.txt files of R15 (hashed where they lie; not copied, not quoted, not
  committed); every home folder of another lane (not read, and not named in any file
  this open commits); ~/claude-config/skills/.trash/ (not opened, not listed further,
  not moved, removed, ignored or staged, R849(d)); the health job, its script, its
  schedule and every file of the lane that owns it (read, never edited);
  ollama.service (read by systemctl show; no restart, no stop, no pull, no model call;
  of its environment the names are read and no value but OLLAMA_KEEP_ALIVE's, D15).

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R860(g)): 12an_open/brief_12an_OPEN.md (sha256
  09a7dae63614703bea9aa70945b440826c2510344cbcf91e56af61453a718c9e, 874 lines) is this
  brief's form; it had no resume. Its own FORM paragraph names
  12am_open/brief_12am_OPEN.md (sha256
  b1e74442449fb9e75f8773b563f4cb43111a2092094e11eac2d6cf959cc8c169, 911 lines), and that
  brief's FORM paragraph names the nine files it is written on, each with its sha256
  and line count: 12al_open/brief_12al_OPEN.md, 12ak_open/brief_12ak_OPEN.md with its
  two resumes brief_12ak_OPEN_R1.md and brief_12ak_OPEN_R2.md, and the open briefs of
  12aj, 12ai, 12ah, 12ag and 12af, the last holding the steps' full text. The architect
  re-computed the eleven at HEAD and each equals the value those two paragraphs give.
  Verify the eleven hashes and read the nine briefs' Section 2s and the two resumes'
  Section 2s whole before step 0. If any of the eleven is not read whole, say so before
  step 0 and not after the work (R835(d)). Each step below is the step of the same
  number, 12af's text read through the deltas of 12ag, 12ah, 12ai, 12aj, 12ak, 12al,
  12am and 12an in that order, with this brief's values in place of theirs; this brief
  states only what differs. Quote the step before running its counterpart. The record
  of the 12an open is the model for each file this open writes: item 0
  4e9e2697335a436ace01460d976b82e6d34c88ba, evidence
  ec0553fef9d8acd46d20b6c99b62568efcf5ef1f, and ~/scratch/12an-open/. Where a form and
  this brief disagree, this brief governs; where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). The
  deltas from 12an's brief:
  D1. One ruling, R860, and no standing rule. The three rules files are asserted
      untouched (2e). Its file is written from Section 1 (2a); no ruling file is
      written from a committed resume, so 12an's R17 has no counterpart. Item 0 writes
      no line into the plan but the block: 12an's step 2c2, the dated units line, has
      no counterpart, and so 12an's R16 and I8 have none. No dated units line is
      written: no unit moved after the 12an closeout's line. The model for an item 0
      that carries one block is the 12al open's (R6, step 2).
  D2. One earlier CC session is read at 0f (V3). The architect knows of no CC session of
      this lane between the 12an wrap and this open.
  D3. Job reads: the 2026-12-15 pair, then every job after it. Each date gets its own
      files: 12an_close/ holds no health file and no nightly file for any date (R4). No
      nightly on 43c0fa3's tree is in the record yet, so the nightly read file's model
      is one read on the tree before it (R4), with this tree's values from R10. A 07:00
      health job whose day's nightly is not yet due when this open reads it is read and
      written as that date's health files alone (0a). The weekday of each date is read
      from the log and from date, never from this brief; a Sunday by UTC is a sweep day
      and every other day a light-check day (R813(b)). No line of any log is predicted
      here.
  D4. 0h keeps 12an's (i), (ii), (iii), (v), (vi) and (vii), each with this brief's
      values; (iii) gains the read D15 states. (iv) is the twenty clones of V6, from
      outside. (vii) is written to ~/scratch/12ao-open/lane_models_read.txt and to no
      other file, never committed, with the 12ak, 12al, 12am and 12an files of the same
      name hashed beside it (V8). (viii) is the ten held files, hashed where they lie
      against 12an_close/held_files_close.txt.
  D5. The job-read files and the ruling file go to 12an_close/, as 12an's went to
      12am_close/.
  D6. 12an's D6, taken up again, restated here as R849(d) orders: for claude-config,
      "clean" means clean but for other lanes' pending ledger rows and the one
      untracked directory skills/.trash/, while it is the only such entry. A second
      untracked entry, or a modified tracked file that is not the ledger carrying
      pending rows, is not clean (I1). In claude-config no git add of a directory is
      run; each ledger commit prints its staged names first, and nothing under
      skills/.trash/ is among them.
  D7. The engine tree changed once in 12an, at
      43c0fa356f40d366baade26046c59b03f70b52ed. Every comparison 12an's brief made
      against c653598's tree is made here against 43c0fa3's (R8), and the nightly's
      expected file is 12an_close/expected_nightly_20261215.md (R10).
  D8. 12an's D8, taken up again as written, task-only for this open (3a, 3b): the
      health key by the latest health date read in step 1, one SKIPPED line expected on
      a light-check latest date and none on a sweep-day latest date.
  D9. 12an's D9 and step 3a2, taken up again as written, task-only for this open.
  D10. The retention reference is 12an_close/retention_close.txt (R13(a)). No earlier
      close's retention file is a reference for anything.
  D11. 12an's D11, taken up again as written: a blocking item that reads false stops
      the run before the next step, whatever that step is.
  D12. 12an's D12, the step-4 hold-out rule, taken up again as written, task-only, with
      its term defined here (R842(d)). "A home folder or worktree of another lane" is
      a directory that belongs to a project lane other than this one: that lane's
      project directory, a worktree of it wherever it lies, or a scratch or data
      directory of its own. ~/logs and every path under it is the host's shared log
      directory and is not another lane's place; a dated health-log name under it is
      of a form the record already holds. ~/claude-config is shared by the lanes and
      is not another lane's place; of skills/.trash/ this open writes the directory's
      own path and nothing under it (R849(d)). A path this definition does not let
      you class is not guessed at: the file that holds it is held out, and the count
      of such paths, not their text, is reported. Negative control as 12an's: the
      same read over ~/scratch/12ak-open/hold_snapshot.txt, a held file, must find a
      path; if it finds none the read is unproven and = STOP before the evidence
      commit. A held-out file is added to no list by this open (R847(e)).
  D13. 12an's D13 has no counterpart. Item 0 moves no dated line, so the recount's own
      expectation holds: it exits 0 with expected_holds true (R7, E2).
  D14. 12an's D14, task-only, restated from R852(c), which is not a standing rule: a
      check made from an earlier check by replacement is read whole before its dry
      run. Its diff against its model is printed whole, and every literal in it that
      names a ruling, a block, a row, a commit, a hash, a path or a count is listed
      beside its 12ao source in this brief. A literal that still carries an earlier
      open's value where a 12ao value belongs is corrected only by the plain
      substitution of the value this brief gives, and listed in the report. One thing
      is added for this open. The 12an open's item-0 check asserts two blocks, a
      ruling file written from a resume and a dated units line, and this item 0 has
      one block and neither of the others; the 12al open's item-0 check, if
      ~/scratch/12al-open/ still holds it, is the nearer model (E1). Taking out an
      assertion that D1 leaves without a counterpart is allowed: each line taken out
      is listed with the clause of D1 that removes it. Any other change to what an
      assertion tests = STOP.
  D15. New, from R860(d); a reading, no stop. At 0h(iii), after the form's reads, the
      names of the variables in ollama.service's environment are read, and no value.
      The record's own read of the keep-alive, in 12an_open/between_sessions_read.txt,
      took the unit's Environment property ("systemctl show ollama -p Environment
      --value") and kept the one assignment that begins "OLLAMA_KEEP_ALIVE=". This
      read takes the same property and prints, for each assignment in it, the text
      before its first "=" and nothing after it; a token that holds no "=" is counted
      and not printed. The property's unfiltered output is printed nowhere, written to
      no file and quoted in no report. Reported: the names in the order read; how many
      there are and how many begin "OLLAMA_"; whether the unit names environment
      files (the EnvironmentFiles property's paths; no such file is opened); and
      which of the two wordings holds, 12an_close/host_state_close.txt's "(among 5
      OLLAMA_ values of its environment)" or 12am_close/host_state_close.txt's "(no
      other environment value)". Neither file is edited. The answer goes into
      between_sessions_read.txt and the report.

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-15
  21:42 America/Los_Angeles (UTC−08:00), which is 05:42 UTC on Wednesday 2026-12-16; it
  is that stamp and not a reading of the box's clock (R838(c)). Valid outside the
  day's window (R812(a)): 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on
  Sunday, by UTC day. If the clock at step 0 is inside a day's window, or within 30
  minutes before one opens, STOP at once, write nothing and say so. The gate must exit
  before the next opening of a day's window: if step 3e cannot launch by 30 minutes
  before that opening, the hold included, STOP before 3e and report; item 0 stands.
  (Run on 2026-12-16 before 08:30 UTC, that opening is 09:00 UTC on Wednesday
  2026-12-16 and the launch bound 08:30 UTC that day. Run after 10:35 UTC on
  2026-12-16, the opening is 09:00 UTC on Thursday 2026-12-17 and the bound 08:30 UTC
  that day.) If the clock reaches 15 minutes before an opening with a commit pending,
  hold with the work on disk uncommitted and resume after 10:35 UTC, as the form's
  TIMING. Every date, weekday and opening is read from date -u and the logs, never
  from this paragraph. The block's transcribed date is the item-0 commit's UTC date,
  read at commit time beside the day boundary (R775(a), (d)); its made date is the
  ruling's own, 2026-12-15.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12an-CLOSE final report and the wrap, as R860 quotes them in Section 1):
    the closeout is 12f9437, its parent item 0 2fa8c13; the plan 22136ba9…b1fb,
    4,136,116 B, 25,523 lines; 291 rows (95 / 59 / 137, 0 unclassed), dated lines 40
    with 39 done; six-cell INT- rows 217 → 217, in 0, out 0; the band 960–1172 s
    (R860(b)).
  READ (the architect's clone of origin at 12f94372bbcda8f3700ff67397c455c28831961a,
    made after the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        22136ba9b11dcd9875bd47d3d1de5d27055a4933f7a936ffd4c6ea33e550b1fb, 4136116 bytes,
        25523 lines; last line "The decision log in this file ends at R859."; last block
        257 (its header at :25414); no "**Block 258.**"; 214 lines begin "The decision
        log in this file ends at R" (counted by grep on that prefix at line start); 30
        lines begin "*Dated ".
    R2. "Expected values at session-12ao open" starts at plan line 6963 and its list of
        first items ends at 7001. It is the expected-values source for this open; read
        it whole at 0c. Three of its bullets are read with R860 and are not
        contradictions: its wall-time bullet names 1002–1223 s as R677(f)'s figure and
        960–1172 s as a reading, and the band is R860(b)'s, 960–1172 s; its
        claude-config bullet names the closeout's ledger commit, and the wrap's
        lane-line commit is that commit's child (V1, R860(g)); its Scratch bullet names
        three clones beside "the seventeen kept", which together are V6's twenty. Its
        pre-tag bullet's "40 with 39 done", "expected_holds true" and a JSON byte-equal
        to the committed one hold at this open, since item 0 moves no row and no dated
        line (D13). This brief repeats a value from the block only where the value
        gates a stop.
    R3. Rules files: docs/plan/STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        docs/plan/standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        docs/plan/standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e (48 entries).
    R4. 12an_close/ holds 22 files. None is named r860.txt or
        lane_line_12an_r860.txt. It holds no health_job_, health_journal_, nightly_ or
        nightly_ids_ file for any date; its dated names are the closeout's
        earlyoom_grep_20261215.txt, nvrm_this_boot_20261215.txt and
        expected_nightly_20261215.md. The names of record, each in 12am_close/: for a
        light-check day, health_job_20261212.txt and health_journal_20261212.txt, read
        at 12an-OPEN, the first's header naming its form "light check"; for a sweep
        day, health_job_20261213.txt and health_journal_20261213.txt, the first's
        header naming its form "full sweep" and reading "models tested: 20"; for a
        nightly, nightly_20261212.txt and nightly_ids_20261212.txt, read at 12an-OPEN
        on c653598's tree; for the open's one NVRM read,
        nvrm_this_boot_20261212_read.txt, with nvrm_this_boot_20261214_read.txt as the
        record of the three NV_ERR_NO_MEMORY lines this boot.
        12an_open/gate_12an_open/ holds 19 files, with gate_launcher_stdout.txt and
        hold_snapshot.txt beside it. No 12ao_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12an_close/r510_12an.txt reads "90e4f98:
        217; 2fa8c13: 217; rows in 0 []; rows out 0 []", its method line "lines
        starting '| INT-' with six ' | '-separated cells, as 12am_close/r510_12am.txt's
        method line". The architect's count by that method at 12f9437: 217.
    R6. Three block headers are the models for item 0's metadata. Block 239 (R841, one
        wrap ruling with its lane-line copy, the one block of its commit; plan :23430)
        reads "in its own commit with the lane-line copy and the brief file it
        orders", names its report "on the PI's words "…" and the 12ak-CLOSE closeout
        report (item 0 <full hash>; closeout <full hash>)", each hash in backticks,
        and has the sentence "The 12al-OPEN brief that followed the ruling in the
        paste is not part of the block."; the last cell of its table row carries the
        same report with short hashes and no backticks, "(item 0 7265c08; closeout
        820b451)". Block 251 (R853, the last wrap ruling transcribed; plan :24693) is
        in the same form, with another block and a units line beside it. Block 257
        (R859; plan :25414) names a "final report", as R860's STATUS does: "the
        12an-U35B final report (item 0 <full hash>; engine <full hash>; evidence <full
        hash>)". transcribe_ruling.py is unchanged (R9), so what 12am's R6 states of
        it stands: it puts the report value into the header as given; on --append it
        refuses on three things only; each --append rewrites the plan with one block
        added. The architect rendered Block 258 with that tool in a scratch clone of
        12f9437, from Section 1's text and 2b's values, the transcribed date a
        stand-in: the render exits 0 and its header reads as one sentence in Block
        239's element order; --append adds 138 lines and removes none, the plan then
        25,661 lines with 215 "ends at" lines and the last line "The decision log in
        this file ends at R860."; six-cell INT- rows 217; --check-plan prints
        "byte-identical True". These are the architect's readings; the box's own
        numstat governs (I4).
    R7. 12an_close/recount_12an_close.py (sha256
        5c70a312ec7109cdab56947298be37c067b693296c1b8e00a51b4eff6c67d15b) gives its usage
        in its docstring: fourteen arguments, thirteen plans at the thirteen commits it
        names (d7bafc4, 8b2c388, 1e15b50, 8659035, 52be363, 95873b5, 2f73fd6, df3e721,
        4884bc3, 45980ce, 7265c08, 0fa9748, 90e4f98) and then
        docs/plan/ENGINE_REFACTOR_PLAN.md; "Writes recount_12an_close.json beside
        itself and prints it."; "run this script in a scratch clone before a commit
        (R673(b))". It runs 12am_close/recount_12am_close.py inside itself on the
        thirteen plans and asserts that script's committed JSON. It reads the dated
        lines by one pattern, anchored at a line start, "\*Dated [^\n]*P1's fix units
        (\d+), done (\d+) ", takes the last match, compares it with (40, 39) inside
        "holds", and ends "sys.exit(0 if holds else 1)". The last line the pattern
        matches at HEAD begins "*Dated 2026-12-15 (12an-CLOSE item 0, R859(b)):*" and
        holds "P1's fix units 40, done 39 ". Its committed JSON is
        1eb9f15fb57544ac57c8c30178bcdfae0b33f2d827264e2d035166e89ed3428d, its "now" rows
        291, class_1 95, class_2 59, class_3 137, without_class 0, its
        fix_units_dated_lines units 40, done 39, expected_holds true. The architect ran
        it in a clone of 12f9437 twice, on the plan as committed and on the plan with
        Block 258 appended as R6 describes: exit status 0 both times, and both times
        its printed JSON and the JSON it wrote were byte-equal to the committed one.
    R8. On engine tests scripts analysis review_specs: git diff --stat 43c0fa3 HEAD is
        empty; from 90e4f98, "11 files changed, 1100 insertions(+), 136 deletions(-)";
        from 977c499, "34 files changed, 4387 insertions(+), 745 deletions(-)"; from
        f4a5586, "110 files changed, 10950 insertions(+), 1044 deletions(-)".
        12an_close/ holds diff_engine_since_90e4f98.txt, diff_since_977c499.txt and
        diff_since_f4a5586.txt; the first line of each begins "#" and carries the time
        and HEAD of its read, so a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151;
        session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4. Each equals
        the value 12an's brief gave at its R9, so what the forms quote of the open
        check and of launch_gate.sh's usage line stands as quoted there.
    R10. 12an_close/expected_nightly_20261215.md is
        c75ab19687d6fcbc2ad0d2edad2de0dfa497391565767518c4b3cd837f2e687e;
        12an_close/collected_ids_12an_close.txt holds 3,789 lines
        (e2f488d3e13471962d2a30e418f921a54220eeeb01f41ceb6b435761b1cb656e);
        12an_close/durations_12an_u35b.txt is
        705b45d481047cbf3ebc158dfd8d166f2d9b416983edb559e19e46e978e60d61. The gate of
        record on this tree, 12an_U35B/gate_u35b/gate.log: "collected 3806 items / 17
        deselected / 3789 selected" and "3788 passed, 17 deselected, 1 xfailed, 2
        warnings in 1111.71s"; its gate_wall.txt "wall: 1114.383273863 s". That
        directory holds 19 files, none held out. git ls-files lists 81 files named
        brief_*.md.
    R12. 12an_close/host_state_close.txt (sha256
        e1094a54ce5fede1bb943b79736782ea21dba298b3efecbce044a992fe18c9e2, 27 lines). Its
        four band values: "uname -r: 6.17.0-1032-nvidia"; "python: Python 3.12.3";
        "libsqlite3-0: ii libsqlite3-0:arm64 3.45.1-1ubuntu2.11 arm64 SQLite 3 shared
        library"; "nvidia driver: 580.173.02". Its readings lines give the boot id
        28c259b3-9066-4919-9662-d53ab21975ee, up since 2026-11-30 00:59:33 UTC;
        "ollama.service ExecMainStartTimestamp=Mon 2026-11-30 01:01:23 UTC;
        MainPID=2743; NRestarts=0; RestartUSec=10s; OLLAMA_KEEP_ALIVE=30m (among 5
        OLLAMA_ values of its environment)"; the health job's crontab line and its
        script's sha256,
        42c11f18ba8d3411b79196cc7c39c893ed67331669fc9cc7fa1ae058cd7de50b, both read
        from that file, not from this brief; and "kernel NV_ERR_NO_MEMORY lines this
        boot: 3", one at 2026-12-06T07:03:15+00:00 and two at
        2026-12-13T07:03:15+00:00. Each is found in the file by its words, not by a
        line number. 12am_close/host_state_close.txt words the same service line
        "OLLAMA_KEEP_ALIVE=30m (no other environment value)" (D15).
    R13. The reference files a section of the tool parses, each read against its reader
        by the architect, the reader's rule run on the committed file:
        (a) retention: the reader's rule as 12am's R13(a) quotes it.
            12an_close/retention_close.txt (sha256
            86b1dc32d997a087b11182a806ddbed0796c35885fbef9342252ce7afbd60944, 29 lines):
            the rule takes lines 2–24 and no other, twenty-three lines, each of three
            tokens; eight paths are relative, ten begin "/", five begin "data/". Line 25
            is "# total: 23 MATCH / 0 MISMATCH"; lines 27–28 are "requests: 10 of 10
            equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
        (b) nightly: the reader's pattern and lookups as the forms quote them. Run on
            12an_close/expected_nightly_20261215.md they yield "collected 3806 items /
            17 deselected / 3789 selected"; "3788 passed, 17 deselected, 1 xfailed, 2
            warnings"; "pytest exit code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's
            output: 12an_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12an_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763), each the
            sha256 12an's R13(c) gave for 12am_close/'s. The stage section takes its
            values from the config and reads no close file.
        (d) probe_scratch: 12v_U37R/requests_index.json (sha256
            ab9f5c3e9471e58fe58658c79fbede4eb8f42d23de55ab83d0e452d382fde805) loads,
            holds ten keys, and every value holds "full_request_file_sha256".
    R15. 12an_close/held_files_close.txt (sha256
        978066e810deaf805555363251018c969e849d64ad42e8b3c6cbca0ba4294bb5, 18 lines): ten
        rows, each "ruling | path | sha256 | bytes | lines"; then a line beginning "#
        count: 10 of 10 found where the rulings name them"; then a comment beginning "#
        beside the list, not held files"; then the four rows it introduces, for
        ~/scratch/12ak-open/lane_models_read.txt
        (cb9050b1fa12159c7ccdf6bcec31091b4074480ed83ead3448c5f566aab85609, 948 B, 14
        lines), ~/scratch/12al-open/lane_models_read.txt
        (de2c8b11b677f04f957c449d3e1a5a96bf9fd43cbe2f9c75ea0b7bed663ad4fe, 1034 B, 14
        lines), ~/scratch/12am-open/lane_models_read.txt
        (7d7c4135a69be598d3a68b756550897ce32f9381f66a6d1eb97e10f3f4ef3f7a, 671 B, 12
        lines) and ~/scratch/12an-open/lane_models_read.txt
        (1105667c4dae2b4aaaa7ff40a312cc49bb7ecbd47a50db95584762dd0ac27840, 677 B, 12
        lines). The ten sha256 values equal the ten in the 12ao block's Scratch bullet.
    R16 and R17 of the form have no counterpart (D1).
  READINGS FROM OUTSIDE THE CLONE (unified plan v112 and R860; INFERRED by source; each
    is the value an item below is checked against):
    V1. claude-config after the 12an wrap: 3f0c711177da2e63dbe98c7f25e7e5894bbe0cf8 (the
        12an lane-line commit, primer.md only), parent
        8807b7b59723fcebf582935280b7d7996bf09dd7 (the closeout's ledger commit). Its
        working tree held one untracked directory, skills/.trash/, and nothing else.
    V2. ~/scratch/12an-close/lane_line_12an_r860.txt: sha256
        f9be28eddc45b3ed3ce7bbdd9bf8d8301a575d46208512c090874b35224bd79d, 9,649 B, 10
        lines. Since the wrap applied it, its five "+" lines are in
        ~/claude-config/primer.md as one run; they sat at 43–47 at the wrap, a reading.
        Beside it lies ~/scratch/12an-close/r860.txt, which the wrap reported at
        Section 1's hash; 2a compares it as a reading, and r860.txt is not written
        from it.
    V3. CC session 0e9ea388-e78a-42b1-9b64-f16d28ede355 (12an; opened 2026-12-12 19:15
        UTC; no record entry from 2026-12-13 03:48:55 to 2026-12-14 17:17:06 UTC,
        between its first stop and the first resume; wrapped CLEAN-TO-EXIT 2026-12-15,
        exited, archived). Its first and last entry and its archive state are read
        from the record, never from this line.
    V4. The last jobs read before this open: 2026-12-14's pair, at the first resume of
        12an-U35B. Neither job of 2026-12-15 had run at the 12an closeout's read (04:55
        UTC).
    V5. ollama.service as R12 quotes it; Ollama 0.21.0; nothing resident at the
        closeout. The plan records no model load by another sender in 12an outside the
        2026-12-13 sweep.
    V6. ~/scratch: the four 12an directories (12an-open/, 12an-u35a/, 12an-u35b/,
        12an-close/) beside those present at the 12an open and retained/; the twenty
        clones 12ai-open/recount, 12ai-u41b/clone, 12ai-u30b/clone, 12ai-clna/clone,
        12ai-close/recount_clone, 12aj-open/recount, 12aj-u31r/clone,
        12aj-close/recount_clone, 12ak-open/recount, 12ak-u32a/clone,
        12ak-close/recount_clone, 12al-open/recount, 12al-close/units_clone,
        12al-close/recount_clone, 12am-open/recount, 12am-close/units_clone,
        12am-close/recount_clone, 12an-open/recount, 12an-close/units_clone and
        12an-close/recount_clone.
    V7. The ten held files, not published (R847(e), R851(d)), at R15's ten rows.
    V8. At the 12an open the lane-model list did not hold deepseek-r1:32b in the
        Evidence Engine block and was unchanged since
        b5af93d854060402a33bdf767adfa0ff286d8dbe (R854(d)). Whether that has changed is
        not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before the next step, whatever it is; false = STOP, D11):
    I1. claude-config HEAD is V1's commit, or a descendant acceptable under R663(b) as
        R834(b) reads it and R860(g): level, clean as D6 reads "clean", no row of this
        lane missing, and the lane-line file's five "+" lines present in primer.md as
        one contiguous run, in order, byte-equal, the run present once.
    I2. The CC session of V3 is exited with no running process, nothing of this lane
        survives it, no gate-* user unit is loaded, and no CC session of this lane has
        a record entry between that session's last entry and this open's first. A
        session found in that interval is reported with its id, first and last entry,
        and = STOP.
    I3. Every nightly from 2026-12-15's on ran on a HEAD whose engine tree (R8's five
        paths) equals 43c0fa3's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends: the plan's "−" count is read from the
        numstat and matched to zero, never assumed (R766(c)).
    I5. The health job still loads models on Sunday by UTC only, from 07:00 UTC, as
        R813(b) measured: read at 0h from its schedule and script. False if models are
        loaded on any other day, or a sweep can start outside 07:00–10:35 UTC. A changed
        script hash or crontab line with I5 still true is a finding, not a stop.
    I6. evidence-engine HEAD is the 12an closeout commit, clean and level, and no ref of
        the repository moved between the closeout's push and this open.
    I7. Read on the box by each reader's rule (3a2), the parsed reference files give
        what R13(a), R13(b) and R13(d) state.
    I8 of the form has no counterpart (D1).
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12an-open/ still holds the config its passing open check ran on,
        block250.json and block251.json, the item-0 and step-4 checks and the step-4
        scan, and ~/scratch/12al-open/ still holds block239.json and that open's
        item-0 check. If one is gone, the committed evidence, the block headers of R6
        and the tools' docstrings govern, and what was missing is named in the report.
    E2. The recount exits 0, and its JSON is byte-equal to the committed one (R7, D13).
    E3. Each health job on a day that is not a Sunday ran as a light check: three GET
        requests, no load, "Mode: light" in its log. Each Sunday's job ran the full
        sweep, held no FAIL and did not stand down on the lock. New NV_ERR_NO_MEMORY
        lines, if any, fall inside a sweep's window (3 this boot before them, one at
        2026-12-06 07:03:15 UTC and two at 2026-12-13 07:03:15 UTC; a new boot id
        restarts the count and is reported). A light check that reports a lane model
        missing is quoted whole.
    E4. The gate lands inside 960–1172 s with no full suite and no encode beside it and
        no hold.
    E5. The host's four band values equal R12's. If one differs the band series
        restarts: report it before the gate and do not match the wall time.
    E6. The twenty clones of V6 are present.
    E7. ollama.service reads as V5 states it, and the five digests equal the 12ao
        block's. A new boot id, service start or MainPID is a reading, reported
        before the gate.
    E8. No file of this open's steps is read from a clone of evidence-engine under
        ~/scratch other than the one this open makes at 3c.
    E9. The ten held files read at R15's values, and the four lane_models_read.txt
        files at R15's four rows.
    E10. No model load by anything outside this lane since the 12an session's last
        entry, outside the health windows. A load found is a reading: its time and
        model reported, its sender only if the journal states it.
    E11. D15's read finds more than one name that begins "OLLAMA_", so the 12an file's
        wording is the one that holds. The architect's only ground is the 12an
        closeout's own count of five, not a read of the unit. Either answer is a
        reading.
    E12. If the gate's journal window holds 07:00 UTC on a day that is not a Sunday,
        the light check's three GET requests are in it: read-only requests, quoted as
        readings, no stop (R696(b)), and named in the report beside the gate.

CONTRACT (steps, in order; evidence under ~/scratch/12ao-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h, with:
    0a. Every 07:00 health run and every 09:00 nightly from 2026-12-15's on (V4).
        EXPECTED: a day's pair exists once the clock is past 10:35 UTC that day, and
        not before; a day's health run alone exists from 07:00 UTC that day (D3). (Run
        on 2026-12-16 before 07:00 UTC: the one pair of 2026-12-15. Run on 2026-12-16
        from 07:00 UTC and before that day's window: that pair and the 2026-12-16
        health run alone. Run after 10:35 UTC on 2026-12-16 and before 07:00 UTC on
        2026-12-17: the two pairs of 2026-12-15 and 2026-12-16.) A nightly that should
        exist and cannot be found = STOP. A health run that is not where the earlier
        ones were is a finding.
    0b. HEAD 12f94372bbcda8f3700ff67397c455c28831961a and its parent
        2fa8c13bc26a6c832ba5a99cd53145d720e0f646, each proved by cat-file -e; clean;
        fetch; 0 0; one worktree (I6). git diff --stat 43c0fa3 HEAD on R8's paths empty.
        Before this step's own fetch, 0h(v) is read. A commit on the closeout, or any
        other mismatch = STOP.
    0c. R1–R10, R12, R13 and R15. The directory listings are read and printed, not
        asserted. A name step 1, 2 or 4 will write that already exists = STOP (nothing
        is overwritten); the plan is the one existing file this open writes to, and
        only by 2b's one append.
    0d. claude-config (I1, V1): the form's reads, with the two hashes of V1 proved by
        cat-file -e and git log 3f0c711..HEAD, every commit named by hash and lane and
        classed: this lane's or another's ledger rows only; another lane's committed
        change under R663(b); anything else, which = STOP. git status --porcelain
        printed whole and read as D6 reads "clean". This lane's ledger-row count is
        printed, as a reading. No dated note is written to the plan by this open; the
        classed list is reported for the ruling that follows.
    0e. The lane line (V2, I1): the file's sha256, bytes and lines; then 12ak-OPEN-R1's
        R1 method on its five "+" lines. EXPECTED: one match; the position printed, a
        reading. Then the run's fifth line printed whole with its code marks visible.
    0f. Leftovers (I2, V3): as 12an's 0f, with V3's session and its one reading (the
        gap in its record).
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is
        a finding, and another lane's entry is counted, not named); ~/scratch/12an-open/'s
        and 12an-close/'s listings (E1); the temp root; the project primer's 12an block.
    0h. The between-session readings (read-only), written with each command and its
        timestamp to ~/scratch/12ao-open/between_sessions_read.txt, in the form of
        12an_open/between_sessions_read.txt, (vii) and (viii) apart (D4):
        (i) The health job (I5): as 12an's 0h(i), against R12's crontab line and
            script hash.
        (ii) The snapshot timer, as the form's. A reading.
        (iii) ollama.service (E7), as the form's, against R12's ollama.service line;
            then D15's read of the names in its environment (E11).
        (iv) The clones (E6, V6), from outside only, as 12an's 0h(iv), for the
            twenty.
        (v) The refs (I6), read before 0b's fetch, as 12an's 0h(v), with 12f9437 for
            90e4f98.
        (vi) How this open's config is supplied: as 12an's 0h(vi), the shape model the
            config E1 names, with its sha256. This open builds its own file at 3a.
        (vii) The lane-model list (V8), a reading, no stop, as 12an's 0h(vii), to
            ~/scratch/12ao-open/lane_models_read.txt only; beside it the sha256, bytes
            and lines of the 12ak, 12al, 12am and 12an files of that name against R15's
            four rows.
        (viii) The ten held files (V7, E9): for each row of R15, sha256, bytes and
            lines by sha256sum and wc where the file lies, compared with the row.
            Nothing of their content is printed, to the session or to a file. A value
            that differs is reported with both values.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12ao-open/ in R4's names with that date; one
    nvrm_this_boot_<read date>_read.txt for the whole open. Models: R4's, by the day's
    kind. Quote each model's header first.
    1a. Health (readings): as 12an's 1a, the NV_ERR_NO_MEMORY count against 3, and
        model loads outside the health windows counted from the 12an session's last
        entry as read at 0f (E10). For a sweep day also the log's own mode line,
        quoted, the number of models tested beside the twenty of 2026-12-13, and each
        new NV_ERR_NO_MEMORY line with the load beside it.
    1b. Nightly (governed): line for line against 12an_close/expected_nightly_20261215.md
        (R10), that date in the log and durations names; ids as a set against
        12an_close/collected_ids_12an_close.txt, 0 / 0 (R655(b)); the HEAD each ran on,
        named, and its engine tree compared with 43c0fa3's (I3). The 2026-12-15 nightly
        is the first on this tree: its pytest seconds are reported beside the 1111.71 s
        of R10's gate, a reading.
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both
    values and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i), and read as D14 orders if it is made from an earlier one). The
    form's 2a–2f as 12an ran them, without 2c2. Two models, quoted before each
    counterpart is composed: the 12al open's item 0,
    44695ed9df242cae40dcb7241b589ab579216f19 (Block 239: one wrap ruling as the one
    block of its commit, its lane-line copy, the brief file, the check, the ledger
    message), for what an item 0 of one block carries; and the 12an open's item 0,
    4e9e2697335a436ace01460d976b82e6d34c88ba, for the check and the messages as they
    were last made.
    2a. One file, one write, hashed straight after (R738(b), R739(b)) with its bytes
        and lines: 12an_close/r860.txt from Section 1, against Section 1's hash. A
        mismatch = STOP, before 2b; the file is not edited to match. Then, as a
        reading, cmp it against ~/scratch/12an-close/r860.txt (V2): a difference is
        reported with both hashes and is not a stop, and the file from Section 1
        stands.
    2b. ~/scratch/12ao-open/block258.json in the models' key set (E1, R6): tag R860;
        transcribed = the commit's UTC date; item "item 0 of the 12ao-OPEN brief";
        beside "the lane-line copy and the brief file it orders", Block 239's words
        for the same content; made_by PI; made_date 2026-12-15; session 12an; sentence
        form model, followed "12ao-OPEN brief"; report as R860's own STATUS names it,
        whole, in Block 239's form: the PI's word "A" and the 12an-CLOSE final report
        (item 0 <full hash>; closeout <full hash>), the two full hashes in backticks;
        report_short the same with short hashes and no backticks; prev_ends R859.
        Quote the composed values. Render to stdout and compare the header's element
        order with Block 239's. If the tool refuses, or the header does not read as
        one sentence, STOP before --append and report the render. Otherwise --append.
        A refusal at --append = STOP, nothing committed, the plan left as it then
        stands on disk and reported.
    2c. cp ~/scratch/12an-close/lane_line_12an_r860.txt into 12an_close/; sha256 equal
        to 0e's.
    2c2. No counterpart (D1). No line is written into the plan but the block.
    2d. 12ao_open/brief_12ao_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AO-OPEN line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    2e. The item-0 check, as the form's, with: the last line "The decision log in this
        file ends at R860." once; the "ends at" lines counted before (R1's method, 214)
        and after (215), every earlier one kept; the plan's line count the prior count
        plus N, N read from the numstat, its "−" count zero (I4), the 138 of R6
        printed beside N as a reading; r860.txt equal to 2a's; the three rules files
        of R3 byte-equal to HEAD's (R777(b), R860(g)); six-cell INT- rows counted by
        R5's method before and after, 217 and 217; the lines that begin "*Dated "
        counted before and after, 30 and 30, each one HEAD holds present unchanged;
        the staged set exactly four paths: the plan, 12an_close/r860.txt,
        12an_close/lane_line_12an_r860.txt and 12ao_open/brief_12ao_OPEN.md.
    2f. As the form's. The ledger message is built from the diff (R801(f)), its subject
        naming this lane's row (R845(e)); other lanes' pending hook rows it carries are
        counted from the diff and named (R654(d)); the staged names are printed first
        (D6).

  STEP 3 — The session-open check, the explicit steps and the gate.
    3a. ~/scratch/12ao-open/expected_12ao.json in the shape of the config E1 names:
        evidence-engine at the 2f commit and its parent; claude-config at its HEAD and
        parent as measured when this file is written (D6), reported before 3b; the
        post-item-0 plan values and the three rules files at R3's hashes; every
        reference file 12an_close/'s, as the 12ao block names them, the retention
        reference 12an_close/retention_close.txt with a match count of 23 (D10) and the
        root the model file gives; nightly at the latest nightly date read in step 1;
        health by D8; the Ollama service start as read at 0h; cc_sessions with the id
        of V3 and its window as read at 0f. Every value from the 12ao block, a
        12an_close/ file or this run's own measurements. Quote the file, and print its
        diff of keys against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run, as
        12an's 3a2. EXPECTED: R13(a), R13(b) and R13(d) as stated. A line a reader
        would fail on, a retention line count other than twenty-three, or a lookup
        that finds nothing = STOP before 3b, the line quoted. A file the tool parses
        that R13 does not name is read the same way and reported; a line its reader
        would fail on = STOP before 3b.
    3b. As the form's, whole, on expected_12ao.json, its output by redirect to a file
        that stays in scratch (R854(d)). EXPECTED: exit 0, RESULT: PASS, and no SKIPPED
        line but D8's one on a light-check latest date. A crash in any section = STOP,
        the traceback and the line it failed on reported (R763(c)). A failed section
        other than health stops as the form's; health by D8.
    3c. Recount (R7, D13), in a clone made by this step at ~/scratch/12ao-open/recount
        and used for nothing else, with the fourteen arguments its docstring names, the
        fourteenth the plan at the 2f commit. EXPECTED: rows 291, 95 / 59 / 137, 0;
        fix_units_dated_lines units 40, done 39; expected_holds true; exit status 0;
        E2. Rows, classes or dated lines other than those, or expected_holds false, =
        STOP before the gate. An assertion failure or any other crash = STOP before
        the gate, the traceback reported (R763(c)).
    3d. R510 at this open: the six-cell INT- rows at 12f9437 and at the 2f commit by
        R5's method. EXPECTED 217 and 217, in 0, out 0, no class or package move;
        written to ~/scratch/12ao-open/r510_12ao_open.txt. Another value = STOP before
        the gate.
    3e. The gate, as the 12ao block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12ao-open/gate_12ao_open/, session_name 12ao_open (its home is the
        transient user unit gate-12ao_open, no memory cap; never a CC background
        task), ref_ids 12an_close/collected_ids_12an_close.txt, ref_durations
        12an_close/durations_12an_u35b.txt, no selection. The model is the 12an open's
        step 3e and its record, 12an_open/gate_12an_open/ with gate_launcher_stdout.txt
        and hold_snapshot.txt beside it. One wait on gate_rc.txt, its pid reported.
        Report at launch what the launcher prints: the launch line, the unit's status
        and the Linger line. EXPECTED: the 12ao block's counts line for line (3,788
        passed / 1 xfailed / 17 deselected, collected 3,806, selected 3,789; R10's two
        gate lines, the seconds apart); exit 0; ids 0 / 0; the unit's start line in
        the user journal; no model load in the gate's journal window (E12); wall time
        inside 960–1172 s — outside it, reported with the concurrent jobs named, not
        adapted to and not re-run (R860(b)); by E5, not matched at all if a band value
        changed; the nineteen files by name against gate_12an_open/'s, the durations
        file's name apart; durations against the reference, any phase slower by more
        than 10 s named. Every job of another lane beside the gate or inside its
        window is reported, from the snapshots and the temp root's listing after it. A
        red, a model load in the window, a unit that fails or is killed, or no
        gate_rc.txt at the wait's bound = STOP before 3f, the unit's status and journal
        reported.
    3f. As the form's, with the 12ao block's collection figure (3,806), every other
        count of the form's 3f taken from the 12an open's record and not from an older
        brief, and R8's diffs against 12an_close/'s three diff files, their lines after
        the first compared by content.

  STEP 4 — The evidence commit (R731(c); model ec0553fef9d8acd46d20b6c99b62568efcf5ef1f).
    First D12's read and its negative control, over every file named in this step.
    Then cp the gate's files into 12ao_open/gate_12ao_open/, gate_launcher_stdout.txt
    and hold_snapshot.txt beside it, step 1's files into 12an_close/ under their
    step-1 names, and between_sessions_read.txt into 12ao_open/, each file unless D12
    holds it out; every sha256 equal after; scratch untouched. The step-4 check's
    staged set is exactly those files less the held-out ones, and no path named
    lane_models_read.txt, expected_12ao.json, r510_12ao_open.txt, block258.json or
    recount_12an_close.json, and not the open check's output. The chain, the pushes,
    the fingerprint compares and the ledger row as the form's step 4, the ledger
    commit's staged names printed first (D6).

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5 and I6 verified;
      0h's two files written; D15's names read and no value of them printed; no git
      command run inside a clone of V6; the ten held files hashed and not copied;
      nothing under skills/.trash/ read.
  G2. Step 1: each nightly a line-for-line match on a tree equal to 43c0fa3's, ids 0 / 0,
      its window empty; each health job reported as readings with its form named; the
      files written per date.
  G3. Step 2: one item-0 commit that passed 2e in one chain, one block, the ruling file
      at its hash, no plan line removed and none added but the block's, the rules
      files untouched; pushed, level, fingerprint IDENTICAL; the ledger row with
      trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's
      one SKIPPED line or none; the recount at 291 with 40 / 39 and exit status 0;
      R510 217 / 217; the gate at the 12ao block's counts, inside the band or reported
      outside it, the hold reported as taken or not needed; 3f matched.
  G5. Step 4: D12's negative control found its path; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; its ledger row.

OUT OF SCOPE: U36's Phase A and every later unit. Any ruling on a finding of this open: it
  follows this open's report. Any edit to a dated units line or to any other plan
  line; any unit or row moved. Any change to R677(f) or to the band: the band is
  R860(b)'s, and the amendment R860(e) names is the architect's to bring and the PI's
  to rule, outside this brief. The two candidates under R509 (R858(e), R855(e)), the
  PI's to class: no row and no note is written. Whether ~/scratch is backed up. The
  publication of any held file (R847(e)). The untracked directory in claude-config,
  the PI's and its owning lane's. Any edit to either host_state_close.txt on D15's
  answer. A dated note to the plan on claude-config's commits. Any edit to a file
  already in 12an_close/, the recount script and its committed JSON among them.
  Deleting, moving or cleaning any clone, record, log or database under ~/scratch,
  the clones of V6, the test databases and the pytest temp root included. The tools
  items. The stale text in docs/architecture/ and analysis/ (the HK-ARCH line's).
  CLAUDE.md's cloud bullets, the PI's (R859(d)). Any file of another lane, and any
  message to another lane. Any edit to the expected nightly file, either primer, the
  retention file, or a committed read-out or brief. Killing or cleaning any process,
  unit, tmux session or worktree. Any model call or Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12ao-open/ as the one place a helper
  may write to or delete from (R658(c)). D6's reading of "clean", D8, D9, D11, D12, D14
  and D15 are this open's only and expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), as 12an's FINAL REPORT FORMAT words
  them, with: first, one line per form file of FORM saying it was read whole; in (0)
  the claude-config chain since 3f0c711, each commit with its hash, lane and class,
  git status --porcelain there whole, 0e's match count and position, 0h(viii)'s ten
  rows beside R15's, and D15's answer (the names, their count, the count that begin
  "OLLAMA_", the environment files named, and the wording that holds); in (1) one row
  per date, the 2026-12-15 nightly's pytest seconds, and E10's reading; in (2) the
  block's metadata as composed with the models quoted, the rendered header, the
  sha256, bytes and lines of r860.txt and the brief file, 2a's cmp against the
  scratch copy, the plan's numstat beside R6's 138, and D14's two lists if a check
  was made by replacement; in (3) 3a2's printed lines, the claude-config values 3a
  used, the open check's output, then the recount's exit status and its JSON's cmp
  against the committed one; in (4) what the launcher printed, the unit's journal
  start line, the hold, the four band values beside R12's, and E12's lines if the
  window held 07:00 UTC; in the step-4 section D12's negative control, the count of
  files read, and each held-out file by name with its sha256, bytes and lines and
  nothing of its content. Then the list of scratch paths read (E8). Then findings,
  numbered, each with its quoted line, including anything in R1–R15, V1–V8 or the
  FORM section the box contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values. A blocking item that
  reads false = STOP before the next step, whatever it is (D11): a step-0 mismatch, a
  hash cat-file -e does not prove, or I1, I2, I5 or I6 false stops before step 1; a
  nightly mismatch or I3 false stops before step 2. A 2a mismatch, a render the tool
  refuses or that does not read (2b), a refused --append, I4 false, a "*Dated " line
  changed, added or removed, a changed byte in a rules file, or a check that fails or
  crashes (R763(c)) = STOP before the item-0 commit. I7 false = STOP before 3b; item 0
  stands. A recount whose rows, classes or dated lines differ, whose expected_holds is
  false, or that crashes, = STOP before the gate. The clock at the launch bound before
  3e launches (a hold included) = STOP before the gate; item 0 stands. D12's negative
  control finding nothing = STOP before the evidence commit. An expectation mismatch
  (E1–E12), every health reading, 0h(vii)'s and 0h(viii)'s readings, D15's answer,
  2a's cmp against the scratch copy, a file held out under D12, and every difference
  from V1–V8 that no blocking item names are reported and the run continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U36's Phase A. Await the next brief or ruling in
  this session.
  STOP-12AO-OPEN

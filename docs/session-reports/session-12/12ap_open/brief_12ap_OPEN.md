CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R865, PI ruling 2026-12-17 UTC; not in the decision
log)
================================================================================

R865 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 263).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r865.txt: sha256 8deb630f841f168cbf312341ea9417b78a0b30fbf89552bf3fdb4b88b6e41339,
            12186 bytes, 150 lines, one trailing newline.
Inside r865.txt, the two lines that read "----- BEGIN replacement -----" and
"----- END replacement -----", and the long line between them, are part of the ruling.
The block pasted at the 12ao wrap carried a "CLAUDE CODE" header, marker lines and a
HANDBACK around the ruling; none of those is part of r865.txt.

===== BEGIN r865.txt =====
RULING [evidence-engine 12ao-R865] — wrap ruling: closeout accepted; the band for 12ap
  recorded, 1000–1221 s, as the closeout computed it under R864(a); the PI's words on
  R677(f)'s section: "dropping the old section at the next session's open."; no stop in
  the closeout; readings; no standing rule; lane line approved on one replacement and
  applied; close now
STATUS: PI ruling, 2026-12-17 UTC, session 12ao, on architect recommendation, on the PI's
  words "dropping the old section at the next session's open." and the 12ao-CLOSE final
  report (item 0 f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032; closeout
  84339c285561471fd3a3b9ab12fd350644955c59). Transcribe at item 0 of 12ap-OPEN by
  transcribe_ruling.py, in the block after R864's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ao-CLOSE final report, quoted; wrapped lines joined): "Session 12ao's
    record is closed and pushed. Item 0 (f9f455e) and the closeout (84339c2) each passed
    their check in one chain. Each has its ledger row in claude-config (42f3b67 and
    a6c0dd0). Both repositories are clean and level, and the database fingerprint was
    IDENTICAL before and after every push."; "The band for 12ap, computed under R864(a), is
    1000–1221 s; the wrap ruling records it. The recount reads 292 rows. Every expectation
    E1–E9 held. The lane line is drafted and not applied."; "NEW 1: R864(a), 31 lines,
    after R834(b);"; "NAMED-BY 20, each only appending ids;"; "OTHER 0."; "The brief file:
    c2d7f658a67dd20cc0a9a43b8df44032c41cacb98d4402f665d6f283cb3f0bc1, 67,942 B, 844 lines.";
    "The dry run and the chain both gave RESULT: PASS (46 PASS lines)."; "E4, retention: 23
    MATCH / 0 MISMATCH. The reader's rule takes 23 lines of three tokens each."; "E8, held
    files: the ten held files are found at 12an's values, 10 of 10."; "None has run since
    the 2026-12-16 nightly: the health cron log was last written 2026-12-16 07:00 and the
    nightly at 09:18, read at 01:40 UTC."; "On f9f455e's plan: 292 rows (95 / 59 / 138, 0
    unclassed); INT-ao12-1 entered at (3, P7); P7 is 123 rows, one more than 12an's; 40 /
    40; expected_holds true; exit 0."; "R510: 217 → 218, in 1 ['INT-ao12-1'], out 0, no
    move."; "Mean 1110.341 s; ×0.9 = 999.307; ×1.1 = 1221.375; rounded inward, 1000–1221
    s."; "(2) The closeout: 84339c285561471fd3a3b9ab12fd350644955c59, parent f9f455e,
    ledger a6c0dd0"; "The plan is now
    5f7eb3320ca79ef94ab652647c2db84d923e86d209e73afa94ae81ac4b11b2ca, 4,273,384 B, 26,424
    lines."; the lane line, "f2d50279c0f177e0f6f7d4c2dce023a82abc97562adda23cb67f83b375d6fd17,
    10,435 B, 10 lines. It is not applied.", its "+" lines the file's lines 6 to 10.
  READ (CC's): the report's findings 1 to 13; the lane line's five "+" lines as the report
    prints them.
  READ (the architect's clone at origin main 84339c285561471fd3a3b9ab12fd350644955c59):
    the two hashes in STATUS in a straight chain on 0a51266; 12ao_CLOSE/brief_12ao_CLOSE.md
    and 12ao_open/r863.txt and r864.txt equal to the architect's copies by cmp; the plan's
    sha256 5f7eb3320ca79ef94ab652647c2db84d923e86d209e73afa94ae81ac4b11b2ca, 4273384 bytes,
    26424 lines, last line "The decision log in this file ends at R864."; the rules files:
    STANDING_RULES.md 0007d5d115c098574e188be79a322611f19e251730c9efac63c1e0dbd78ee86c, its
    Selection line "Tier A 93, Tier B 8, 101 of 2072 clauses in the log"; the id list
    e673c8acecdb450f96658c584bd89c25059fcd13cd75b58e6d55b4efe473a780, its lines 20 and 99
    "A R677(f)" and "A R864(a)", and among its "D " lines "D R674(b)  # amended by
    R675(b)"; the glosses 7c52d5e24d8de62031389121111f59fa4eea1404c2018b8009a11a81ced067c7;
    twenty-two files in 12ao_close/; git diff --stat 7bfb5c8 HEAD on engine tests scripts
    analysis review_specs, empty; 12ao_close/band_computation.txt, "mean 1110.341 s; x0.9
    999.307; x1.1 1221.375" and "rounded inward: 1000–1221 s"; 12ao_close/r510_12ao.txt,
    "12f9437: 217; f9f455e: 218; rows in 1 ['INT-ao12-1']; rows out 0 []"; the plan's block
    "Expected values at session-12ap open" (:7149), whose line on the standing rules reads
    "R677(f)'s line and section stay in the rules file until the PI says otherwise
    (R863(f))". On a clone at 84339c2, with this ruling appended as Block 263, the
    architect made (c)'s change to the id list and ran the regeneration command of
    record: one section was lost, R677(f)'s, sixteen lines with its heading; three header
    lines changed, and three "Named by" lines by ids appended; no other line changed; the
    Selection line read "Tier A 92, Tier B 8, 100 of 2081 clauses in the log".
  INFERRED — BLOCKING (verified before R865(g) is carried out; false = STOP, nothing
    applied): the lane-line file's sha256 is the report's, and the passage R865(g) replaces
    occurs once among the file's lines that begin "+". The architect has not read that
    file; it lies in scratch.

R865(a) — The 12ao-CLOSE closeout is accepted as committed: item 0 f9f455e (Blocks 261 and
  262; the two ruling files and the brief file equal to the architect's copies;
  INT-i12-10 CLOSED on 7bfb5c8; the dated units line, 40 and 40; row INT-ao12-1 in a
  table of its own; the dated notes on rows C10 and A-1; "A R864(a)" on the id list, one
  gloss, the rules file regenerated within R766(b)'s kinds), the closeout 84339c2 (the
  closure and the 12ap expected-values block; 12ao_close/'s files; the new recount
  script at 292; the retention file and the new expected-nightly file each read by its
  reader; the held files listed from disk, ten; the band computation), ledgers 42f3b67
  and a6c0dd0. E1 to E9 held as measured.
R865(b) — The band for session 12ap is recorded: 1000–1221 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1110.341 s, of the last four standard gates on this
  host state that entered the series with nothing beside them, 1069.78 (R854(b)),
  1114.38 (R859(c)), 1114.82 (R861(b)) and 1142.38 s (R863(c)), rounded inward. The
  figure from the last four standard gates of every kind is cut from the same four and
  is the same, a reading. One gate has run on the tree that collects 3,840, at 1142.38
  s. This ruling records the band and does not choose it.
R865(c) — The PI's ruling on R677(f)'s section, in his words: "dropping the old section at
  the next session's open." At 12ap-OPEN's item 0 the id list records R677(f) as
  dropped: its line "A R677(f)" is removed and the line "D R677(f)  # amended by
  R864(a)" is added after the list's last "D " line, in the form of its line for
  R674(b); STANDING_RULES.md is regenerated, and R677(f)'s section leaves it. At that
  item 0 and at no other, the check R766(b) orders allows one more kind of changed line
  beside its three: a line of R677(f)'s section removed, every line of that section and
  no line of another. R766(b) is not amended. No gloss is added or removed: the "D "
  line makes R677(f)'s gloss, where it lies, no refusal. R677(f)'s clause stands in the
  decision log as the record of what it was. Until that item 0 both sections stand and
  R864(a) governs (R863(f)).
R865(d) — The count for session 12ao stands as R863(j) has it; the closeout added no stop,
  no pause and no architect's error. The session's measured point for the estimate is as
  the closure states it from the record: one CC session; one fix unit landed, U36; one
  Phase A read-out and one design ruling; two gates; one stop; one standing rule stated;
  one row opened and one closed.
R865(e) — Readings, no row. Findings 1 and 2 are CC's, each caught before the check it
  bears on was run. Finding 3: the brief's R2 named the two glosses files in the order
  the architect ran them, the record's order is the other, the two files share no key,
  and either order reproduces the file; the record's order stands. Findings 4, 5 and 6
  are accepted as done. Findings 7, 8 and 9 are readings of the host. Finding 10: the
  negative control's listing, shown in the session's output, named two paths that
  tracked files hold; the path the record does not hold stayed in its file, and nothing
  of it is committed. Findings 11 and 12 are readings. Finding 13, the two checks' text
  shown in the session and named by hash in the report, is accepted.
R865(f) — Carried to 12ap and the plan, from the closure's "Carried forward": what 12ap
  takes up after its open, the PI's to say, the architect recommending a read-only
  read-out of what P1's close requires (R863(k)); (c)'s change at 12ap-OPEN's item 0;
  the held files' six directories into the snapshot job's list, the dgx-infra lane's
  change or the PI's (R863(g)); CLAUDE.md's cloud bullets, the PI's; the HK-ARCH lines;
  the cross-lane readings; the 2026-12-17 and later nightlies against
  12ao_close/expected_nightly_20261217.md while the engine tree is 7bfb5c8's.
R865(g) — The lane line (sha256
  f2d50279c0f177e0f6f7d4c2dce023a82abc97562adda23cb67f83b375d6fd17, 10,435 bytes, 10
  lines, ~/scratch/12ao-close/lane_line_12ao.txt) is approved with one replacement. First
  verify the file's sha256. Then write ~/scratch/12ao-close/lane_line_12ao_r865.txt, the
  file with this change and no other, the passage quoted from the file before it is
  replaced, with the number of the file line it was found in. The passage is found by its
  first and last words among the file's lines that begin "+", never by a line's
  position: the one passage that runs from "(R677(f)'s line and section left as they
  are" to "with the PI, R863(f))", both parentheses included, becomes the text between
  the markers; what stands before and after the passage in the file stays:
  ----- BEGIN replacement -----
  (R677(f)'s line and section left as they are at the closeout; on the PI's word they leave the list and the file at 12ap-OPEN's item 0, R865(c))
  ----- END replacement -----
  The replacement is the text between its markers without the two leading spaces. Print
  the new file's sha256, bytes and lines, its diff against the draft, and its last "+" line
  whole. If the sha256 differs, or the passage is not found once, STOP before anything is
  applied and report what stands. Otherwise apply the new file: in
  ~/claude-config/primer.md, find this lane's five lane lines by content as one run
  (R834(b)), which must equal the file's five "−" lines, and replace them with its five
  "+" lines, applied from the file, not from a paste; commit primer.md with any
  uncommitted hook row, the staged names printed first (R846(b)); push; level. Task-only:
  the clock is read by date -u before that commit; at or after 08:45 UTC and before 10:35
  UTC, hold and say so.
R865(h) — 12ap-OPEN checks claude-config at the commit the wrap leaves (the lane-line commit,
  or a child carrying only hook rows, reported), level and clean as R862(a) reads "clean",
  the lane lines found by content. Its item 0 writes this ruling as the next block (Block
  263), copies lane_line_12ao_r865.txt into 12ao_close/ with r865.txt beside it, and
  carries out (c). This ruling states no standing rule. It runs session_open_check.py
  and the explicit steps against the "Expected values at session-12ap open" block, its
  lines on the standing rules read with (c) and its band line with (b); the recount by
  12ao_close/recount_12ao_close.py; reads the 2026-12-17 and every later job run before
  it against 12ao_close/expected_nightly_20261217.md; the gate by the wrapper as a unit,
  against 1000–1221 s (b). Its brief is committed at its item 0 as brief_12ap_OPEN.md, in
  12ao_open/brief_12ao_OPEN.md's form. Then what the PI says (R863(k)).
R865(i) — Session 12ao closes now. After R865(g) has landed, run /wrap; this ruling authorizes
  /wrap's own commits and pushes and nothing else. The project primer and the global primer
  record the session as the lane line states it. Lane status: closed clean; next,
  12ap-OPEN. Report the new lane-line file's sha256, bytes and lines, the passage as
  quoted from the draft with its file line, the lane-line commit's hash and parent, the
  wrap's verdict, and the archive command to be run after /exit.
===== END r865.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-OPEN] — session 12ap open: pre-check (the 12ao close and wrap
  claims against disk; the between-session readings), the scheduled-job reads from the
  2026-12-17 pair on, item 0 (R865 as the next block by transcribe_ruling.py; the 12ao
  lane-line copy; R865(c)'s change to the standing-rules id list and the rules file
  regenerated, R677(f)'s section leaving it; no plan line but the block; this brief
  committed as pasted), the reference files read against the open check's readers,
  session_open_check.py plus the explicit steps, the gate as a unit against 1000–1221 s,
  the evidence in a commit of its own.
PURPOSE: Open refactor session 12ap on origin main and leave a verified base for the
  read-only sort the PI has named as the brief after this one. Mixed: two docs commits,
  git, one standard pytest gate. No engine, test, script, spec, codebook, glosses or
  tools edit. Of the rules files, the id list and STANDING_RULES.md change at item 0 as
  R865(c) orders and in no other way. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session. If this block as pasted does not end with the line
  STOP-12AP-OPEN, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ap_open, launched
  by docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 263 appended by the tool; nothing
  else); docs/plan/standing_rules_ids.txt (one line taken out and one put in, 2c3);
  docs/plan/STANDING_RULES.md (regenerated by the tool, 2c3);
  docs/session-reports/session-12/12ao_close/ (at item 0, two new files, r865.txt and
  lane_line_12ao_r865.txt; the job-read files at step 4; no file already there is
  changed); a new directory docs/session-reports/session-12/12ap_open/
  (brief_12ap_OPEN.md at item 0; at step 4 gate_12ap_open/, gate_launcher_stdout.txt,
  hold_snapshot.txt and between_sessions_read.txt, each file of these unless D12 holds
  it out); ~/scratch/12ap-open/ (new); the claude-config ledger (one commit per
  evidence-engine commit); git push on both repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12ao for 12an
  and 12ap for 12ao (so: every file already in 12ao_close/, with no exception; every
  earlier close or open directory; ~/scratch/12ao-*/ read and copied from, never
  edited); every line the plan holds at HEAD (none is edited or removed, and no dated
  line is added); every line of the id list but the two 2c3 names;
  docs/plan/standing_rules_glosses.json and 12aa_SETUP/rules_glosses.json (read by the
  regeneration, never edited); CLAUDE.md; the twenty-three clones of V6 (named and
  tested from outside; not entered, and no git command run inside one, R822(e)) and
  every other entry of ~/scratch (nothing deleted, moved or cleaned; none entered
  except where a step names it); the ten held files of V7 and the six files R15 lists
  beside them, five named lane_models_read.txt and the backup read (hashed where they
  lie; not opened, not copied, not quoted, not committed); every home folder of
  another lane (not read, and not named in any file this open commits);
  ~/claude-config/skills/.trash/ (not this lane's: not opened, not listed, not moved,
  removed or staged, R846(b)); the health job, its script, its schedule and every file
  of the lane that owns it (read, never edited); ollama.service (read by systemctl
  show; no restart, no stop, no pull, no model call; of its environment nothing is
  printed but the one assignment that begins "OLLAMA_KEEP_ALIVE=", D15).

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R865(h)): 12ao_open/brief_12ao_OPEN.md (sha256
  f6caeaed6cd04bcac7641101b2279155a4f74b1fe5d3ba7fb326d56de9ec6a07, 884 lines) is this
  brief's form; it had no resume. Its own FORM paragraph names
  12an_open/brief_12an_OPEN.md (sha256
  09a7dae63614703bea9aa70945b440826c2510344cbcf91e56af61453a718c9e, 874 lines) and
  12am_open/brief_12am_OPEN.md (sha256
  b1e74442449fb9e75f8773b563f4cb43111a2092094e11eac2d6cf959cc8c169, 911 lines), and the
  last of these names the nine files it is written on, each with its sha256 and line
  count: 12al_open/brief_12al_OPEN.md, 12ak_open/brief_12ak_OPEN.md with its two resumes
  brief_12ak_OPEN_R1.md and brief_12ak_OPEN_R2.md, and the open briefs of 12aj, 12ai,
  12ah, 12ag and 12af, the last holding the steps' full text. The architect re-computed
  the twelve at HEAD and each equals the value those paragraphs give. Verify the twelve
  hashes and read the ten briefs' Section 2s and the two resumes' Section 2s whole
  before step 0. If any of the twelve is not read whole, say so before step 0 and not
  after the work (R835(d)). Each step below is the step of the same number, 12af's text
  read through the deltas of 12ag, 12ah, 12ai, 12aj, 12ak, 12al, 12am, 12an and 12ao in
  that order, with this brief's values in place of theirs; this brief states only what
  differs. Quote the step before running its counterpart. The record of the 12ao open
  is the model for each file this open writes: item 0
  b50ec7c401501d74b360206832499fcb81e50c44, evidence
  b6c76ba81d6d073421c06db8bce418c13262503e, and ~/scratch/12ao-open/. Where a form and
  this brief disagree, this brief governs; where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). The
  deltas from 12ao's brief:
  D1. One ruling, R865. It states no standing rule, and its clause (c) changes two of
      the three rules files at this item 0 (D16); the glosses file is asserted
      untouched (2e). Its file is written from Section 1 (2a); no ruling file is
      written from a committed resume. Item 0 writes no line into the plan but the
      block: 12an's step 2c2, the dated units line, has no counterpart, as in the
      form, and no dated units line is written: no unit moved after the 12ao
      closeout's line. The model for an item 0 that carries one block with a
      lane-line copy is the 12ao open's (R6, step 2).
  D2. One earlier CC session is read at 0f (V3). The architect knows of no CC session of
      this lane between the 12ao wrap and this open. That session's wrap did not print
      a clean verdict (V3), so 0f makes one read more than the form's.
  D3. Job reads: the 2026-12-17 pair, then every job after it. Each date gets its own
      files: 12ao_close/ holds no health file and no nightly file for any date (R4). No
      nightly on 7bfb5c8's tree is in the record yet, so the nightly read file's model
      is one read on the tree before it (R4), with this tree's values from R10. A 07:00
      health job whose day's nightly is not yet due when this open reads it is read and
      written as that date's health files alone (0a). The weekday of each date is read
      from the log and from date, never from this brief; a Sunday by UTC is a sweep day
      and every other day a light-check day (R813(b)). No line of any log is predicted
      here.
  D4. 0h keeps the form's (i), (ii), (iii), (v), (vi) and (vii), each with this brief's
      values; (iii) is the form's read without 12ao's D15 (D15). (iv) is the
      twenty-three clones of V6, from outside. (vii) is written to
      ~/scratch/12ap-open/lane_models_read.txt and to no other file, never committed,
      with the 12ak, 12al, 12am, 12an and 12ao files of the same name hashed beside it
      (V8). (viii) is the ten held files, hashed where they lie against
      12ao_close/held_files_close.txt, and with them the backup read of R15's last
      row, hashed the same way and not opened.
  D5. The job-read files and the ruling file go to 12ao_close/, as 12ao's went to
      12an_close/.
  D6. The form's D6, changed as R862(a) records: claude-config ignores skills/.trash/
      since 6e3f10e, so for claude-config "clean" means clean but for other lanes'
      pending ledger rows. An untracked entry of any name, or a modified tracked file
      that is not the ledger carrying pending rows, is not clean (I1). In claude-config
      no git add of a directory is run; each ledger commit prints its staged names
      first. This is a reading for this open's brief and not a standing rule.
  D7. The engine tree changed once in 12ao, at
      7bfb5c8a48b2a54613bc1315ffb096550e9e4895. Every comparison 12ao's brief made
      against 43c0fa3's tree is made here against 7bfb5c8's (R8), and the nightly's
      expected file is 12ao_close/expected_nightly_20261217.md (R10).
  D8. The form's D8, taken up again as written, task-only for this open (3a, 3b): the
      health key by the latest health date read in step 1, one SKIPPED line expected on
      a light-check latest date and none on a sweep-day latest date.
  D9. The form's D9 and step 3a2, taken up again as written, task-only for this open.
  D10. The retention reference is 12ao_close/retention_close.txt (R13(a)). No earlier
      close's retention file is a reference for anything.
  D11. The form's D11, taken up again as written: a blocking item that reads false stops
      the run before the next step, whatever that step is.
  D12. The form's D12, the step-4 hold-out rule, taken up again as written, task-only,
      with its term defined here (R842(d)). "A home folder or worktree of another
      lane" is a directory that belongs to a project lane other than this one: that
      lane's project directory, a worktree of it wherever it lies, or a scratch or data
      directory of its own. ~/logs and every path under it is the host's shared log
      directory and is not another lane's place; a dated health-log name under it is
      of a form the record already holds. ~/claude-config is shared by the lanes and
      is not another lane's place; of skills/.trash/ this open writes the directory's
      own path and nothing under it (R846(b)). A path this definition does not let
      you class is not guessed at: the file that holds it is held out, and the count
      of such paths, not their text, is reported. Negative control as the form's: the
      same read over ~/scratch/12ak-open/hold_snapshot.txt, a held file, must find a
      path; if it finds none the read is unproven and = STOP before the evidence
      commit. A held-out file is added to no list by this open (R847(e)).
  D13. The form's D13 stands: item 0 moves no row and no dated line, so the recount's
      own expectation holds: it exits 0 with expected_holds true (R7, E2).
  D14. The form's D14, task-only, restated from R852(c), which is not a standing rule: a
      check made from an earlier check by replacement is read whole before its dry
      run. Its diff against its model is printed whole, and every literal in it that
      names a ruling, a block, a row, a commit, a hash, a path or a count is listed
      beside its 12ap source in this brief. A literal that still carries an earlier
      open's value where a 12ap value belongs is corrected only by the plain
      substitution of the value this brief gives, and listed in the report. For this
      item 0 the nearer model is the 12ao open's item-0 check, if ~/scratch/12ao-open/
      still holds it (E1): one block, one ruling file, the lane-line copy, the brief
      file. One assertion of it has no counterpart here and is taken out, listed with
      D16 as the clause that removes it: that STANDING_RULES.md and the id list are
      byte-equal to HEAD's. Its assertion on the glosses file stays. D16's assertions
      take the place of the one taken out and are written new for this brief
      (R794(i)), not made by replacement. Any other change to what an assertion tests
      = STOP.
  D15. 12ao's D15, the read of the names in ollama.service's environment, has no
      counterpart: R861(c) settled it. 0h(iii) is the read the record made before it,
      the unit's Environment property with the one assignment kept that begins
      "OLLAMA_KEEP_ALIVE="; the property's unfiltered output is printed nowhere and
      written to no file. E11 of the form has no counterpart.
  D16. New, from R865(c); the one change to the rules files, at this item 0 and at no
      other. (1) At 0i, before any edit: R3's regeneration command is run at HEAD into
      a file under ~/scratch/12ap-open/ (I9). (2) At 2c3, after 2b: in
      docs/plan/standing_rules_ids.txt the line "A R677(f)" is taken out, and the line
      between the markers is put in directly after the list's last line that begins
      "D ", in the form of the list's line for R674(b):
      ----- BEGIN id-list line -----
      D R677(f)  # amended by R864(a)
      ----- END id-list line -----
      The line is the text between its markers without the six leading spaces; two
      spaces stand before its "#". Each line is found by its content, never by its
      position. Then STANDING_RULES.md is regenerated by R3's command. No gloss is
      added, removed or edited: the "D " line makes R677(f)'s gloss, where it lies, no
      refusal. (3) At 2e the check asserts what (2) did, by content, with R865(c)'s
      one more kind of changed line beside R766(b)'s three: a line of R677(f)'s
      section removed, every line of that section and no line of another. R766(b) is
      not amended, and the kind is allowed at this item 0 and at no other. R677(f)'s
      clause stays in the decision log as the record of what it was; no line of the
      plan is touched for it.
  D17. New; why I1, 0d and 0e differ from the form's. Unified plan v113 carries three
      values from the 12ao wrap's report: the claude-config commit the wrap left, that
      commit's parent in full, and the applied lane-line file's sha256 (V1, V2). The
      report was not available to this brief's author, and neither claude-config nor
      ~/scratch is in the public clone, so none of the three was set beside a line the
      author read. They are expectations here (E13) and gate nothing. The stops rest
      on what the box proves: the closeout's ledger commit, which the 12ao-CLOSE
      report names and R865 quotes ("ledger a6c0dd0"); the chain from it to HEAD,
      classed commit by commit (0d); this lane's lane lines in primer.md by content
      (R834(b)); and the lane-line file by its content against the public record
      (0e). Where the box's value differs from V1's or V2's and those hold, the box's
      value is the record's and the plan's carried value is the finding.

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-17
  10:49 America/Los_Angeles (UTC−08:00), which is 18:49 UTC on Thursday 2026-12-17; it
  is that stamp and not a reading of the box's clock (R838(c)). Valid outside the
  day's window (R812(a)): 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on
  Sunday, by UTC day. If the clock at step 0 is inside a day's window, or within 30
  minutes before one opens, STOP at once, write nothing and say so. The gate must exit
  before the next opening of a day's window: if step 3e cannot launch by 30 minutes
  before that opening, the hold included, STOP before 3e and report; item 0 stands.
  (Run on 2026-12-17 after 10:35 UTC, or on 2026-12-18 before 08:30 UTC, that opening
  is 09:00 UTC on Friday 2026-12-18 and the launch bound 08:30 UTC that day. Run after
  10:35 UTC on 2026-12-18, the opening is 09:00 UTC on Saturday 2026-12-19 and the
  bound 08:30 UTC that day.) If the clock reaches 15 minutes before an opening with a
  commit pending, hold with the work on disk uncommitted and resume after 10:35 UTC,
  as the form's TIMING. Every date, weekday and opening is read from date -u and the
  logs, never from this paragraph. The block's transcribed date is the item-0 commit's
  UTC date, read at commit time beside the day boundary (R775(a), (d)); its made date
  is the ruling's own, 2026-12-17.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ao-CLOSE final report, as R865 quotes it in Section 1): the closeout is
    84339c2, its parent item 0 f9f455e; their ledger commits in claude-config, 42f3b67
    and a6c0dd0; the plan 5f7eb332…b2ca, 4,273,384 B, 26,424 lines; 292 rows (95 / 59 /
    138, 0 unclassed), dated lines 40 with 40 done; six-cell INT- rows 217 → 218, in 1
    (INT-ao12-1), out 0; the band 1000–1221 s (R865(b)); the lane-line draft
    f2d50279…fd17, 10,435 B, 10 lines, not applied when that report was printed.
  READ (the architect's clone of origin at 84339c285561471fd3a3b9ab12fd350644955c59,
    made after the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        5f7eb3320ca79ef94ab652647c2db84d923e86d209e73afa94ae81ac4b11b2ca, 4273384 bytes,
        26424 lines; last line "The decision log in this file ends at R864."; last block
        262 (its header at :26377); no "**Block 263.**"; 219 lines begin "The decision
        log in this file ends at R" (counted by grep on that prefix at line start); 31
        lines begin "*Dated ".
    R2. "Expected values at session-12ap open" starts at plan line 7149 and its list of
        first items ends at 7187. It is the expected-values source for this open; read
        it whole at 0c. Six of its bullets are read with R865 and are not
        contradictions: its standing-rules bullet gives the three rules files as the
        closeout's item 0 left them, which is how step 0 finds them (R3) and not how
        item 0 leaves two of them (D16); its bullet on the rules stated in 12ao says
        R677(f)'s line and section stay "until the PI says otherwise", and the PI has
        said (R865(c)); its wall-time bullet names 1000–1221 s as the closeout's
        figure, and the band is R865(b)'s record of that figure; its claude-config
        bullet names the closeout's ledger commit, and the wrap's lane-line commit
        comes after it (V1, R865(h)); its Scratch bullet names three clones beside
        "the twenty kept", which together are V6's twenty-three; its last line, "Then
        what the PI says", is the sort, outside this brief. Its pre-tag bullet's "40
        with 40 done", "expected_holds true" and a JSON byte-equal to the committed
        one hold at this open, since item 0 moves no row and no dated line (D13). This
        brief repeats a value from the block only where the value gates a stop.
    R3. Rules files at HEAD: docs/plan/STANDING_RULES.md
        0007d5d115c098574e188be79a322611f19e251730c9efac63c1e0dbd78ee86c (its Selection
        line "- Selection: the id list: Tier A 93, Tier B 8, 101 of 2072 clauses in the
        log."; its Plan blob line names sha256
        2bfb3f1b940a07e9358edcbe485a5f06e4aa57b3e476910b732acc40a0726773, the plan as
        item 0 f9f455e left it, not the plan at HEAD); docs/plan/standing_rules_ids.txt
        e673c8acecdb450f96658c584bd89c25059fcd13cd75b58e6d55b4efe473a780 (124 lines;
        "A R677(f)" once, at :20; its last line that begins "D " is "D R720(e)  # one
        day's readings", at :116, and the line before that is "D R674(b)  # amended by
        R675(b)"; the positions are readings); docs/plan/standing_rules_glosses.json
        7c52d5e24d8de62031389121111f59fa4eea1404c2018b8009a11a81ced067c7 (49 entries,
        none keyed "R677(f)"); 12aa_SETUP/rules_glosses.json
        2a4e785c7edb0eb9552a9a1c753dae396592ace990171f1a2c4e5f07153e9dfe (57 entries,
        one keyed "R677(f)"; the two files share no key);
        docs/session-reports/tools/extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2. The
        regeneration command is the one the 12ao closeout's item 0 ran
        (12ao_CLOSE/brief_12ao_CLOSE.md, its R2 and 1h; its record in
        ~/scratch/12ao-close/, E1): extract_rules.py from the repository root with
        --plan docs/plan/ENGINE_REFACTOR_PLAN.md, --ids
        docs/plan/standing_rules_ids.txt, --glosses 12aa_SETUP/rules_glosses.json by
        its path from the root, --glosses docs/plan/standing_rules_glosses.json,
        --adopted R754 and --out. The tool writes its --plan and --ids arguments into
        the header's Plan blob and Id list lines as they are given (read in its text),
        so both are given as HEAD's header prints them. On a clone at HEAD the
        architect ran that command with --out a scratch file: it printed "101 clauses
        of 2072", and its output differed from HEAD's STANDING_RULES.md in one line,
        the Plan blob line, which then named R1's sha256.
    R4. 12ao_close/ holds 22 files. None is named r865.txt or
        lane_line_12ao_r865.txt. It holds no health_job_, health_journal_, nightly_ or
        nightly_ids_ file for any date; its dated names are the closeout's
        earlyoom_grep_20261217.txt, nvrm_this_boot_20261217.txt and
        expected_nightly_20261217.md. The names of record: for a light-check day,
        12an_close/health_job_20261215.txt and health_journal_20261215.txt, read at
        12ao-OPEN, the first's header naming its form "light check"; for a sweep day,
        12am_close/health_job_20261213.txt and health_journal_20261213.txt, the
        first's header naming its form "full sweep" and reading "models tested: 20";
        for a nightly, 12an_close/nightly_20261215.txt and nightly_ids_20261215.txt,
        read at 12ao-OPEN on 43c0fa3's tree; for the open's one NVRM read,
        12an_close/nvrm_this_boot_20261216_read.txt, read at 12ao-OPEN, which records
        the three NV_ERR_NO_MEMORY lines this boot. 12ao_open/gate_12ao_open/ holds 19
        files, with gate_launcher_stdout.txt and hold_snapshot.txt beside it. No
        12ap_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12ao_close/r510_12ao.txt reads "12f9437:
        217; f9f455e: 218; rows in 1 ['INT-ao12-1']; rows out 0 []", its method line
        "lines starting '| INT-' with six ' | '-separated cells, as
        12an_close/r510_12an.txt's method line". The architect's count by that method
        at 84339c2: 218.
    R6. Two block headers are the models for item 0's metadata. Block 258 (R860, one
        wrap ruling with its lane-line copy, the one block of its commit; plan :25711)
        reads "in its own commit with the lane-line copy and the brief file it
        orders", names its report "on the PI's word "A" and the 12an-CLOSE final
        report (item 0 <full hash>; closeout <full hash>)", each hash in backticks,
        and has the sentence "The 12ao-OPEN brief that followed the ruling in the
        paste is not part of the block."; the last cell of its table row carries the
        same report with short hashes and no backticks. Block 261 (R863; plan :26208)
        names a change to the rules files beside its block in the words ""A R864(a)"
        on the standing-rules list, the file regenerated, and the brief file it
        orders". transcribe_ruling.py is unchanged (R9), so what the forms state of it
        stands, with the refusal the 12ao closure records, of a ruling that has no
        clause "(a)", which R865 has. The architect rendered Block 263 with that tool
        in a scratch clone of 84339c2, from Section 1's text and 2b's values, the
        transcribed date a stand-in: the render exits 0 and its header reads as one
        sentence in Block 258's element order, with Block 261's words for the rules
        files; --append adds 161 lines and removes none, the plan then
        26,585 lines with 220 "ends at" lines and the last line "The decision log in
        this file ends at R865."; six-cell INT- rows 218; 31 lines begin "*Dated ";
        --check-plan prints "byte-identical True". On that clone the architect then
        made 2c3's two changes to the id list and ran R3's command: the tool printed
        "100 clauses of 2081"; git diff --numstat read 1 and 1 on the id list and 6
        and 22 on STANDING_RULES.md; the Selection line read "- Selection: the id
        list: Tier A 92, Tier B 8, 100 of 2081 clauses in the log."; HEAD's file less
        R677(f)'s section, sixteen lines from its heading to the line before "##
        R678(f)", lined up with the new file line for line, and six lines differed:
        the Plan blob, Id list and Selection lines of the header, and the "Named by"
        lines of R766(b), R834(b) and R864(a), each by ids appended, R864(a)'s from
        "Named by: none."; 101 section headings became 100, the one gone "##
        R677(f)". A line that read "Named by: none." and then lists ids is in each of
        the last eight commits that regenerated the file, two of them in f9f455e's,
        and each of those commits passed its check under R766(b): the record treats
        such a line as one that only appends. These are the architect's readings; the
        box's own figures govern (I4, E14).
    R7. 12ao_close/recount_12ao_close.py (sha256
        98fbdb67066cf0cb9d78690c00e51c363f4d3f0d973803859e13c90a4cdda56a) gives its usage
        in its docstring: fifteen arguments, fourteen plans at the fourteen commits it
        names (d7bafc4, 8b2c388, 1e15b50, 8659035, 52be363, 95873b5, 2f73fd6, df3e721,
        4884bc3, 45980ce, 7265c08, 0fa9748, 90e4f98, 12f9437) and then
        docs/plan/ENGINE_REFACTOR_PLAN.md; "Writes recount_12ao_close.json beside
        itself and prints it."; "run this script in a scratch clone before a commit
        (R673(b))". It runs 12an_close/recount_12an_close.py inside itself on the
        fourteen plans and asserts that script's committed JSON. It reads the dated
        lines by one pattern, anchored at a line start, "\*Dated [^\n]*P1's fix units
        (\d+), done (\d+) ", takes the last match, compares it with (40, 40) inside
        "holds", and ends "sys.exit(0 if holds else 1)". Its committed JSON is
        073c1fa5ddcce605347ac00d0403daabb98e22d92b8a762040f3884518fc182a, its "now" rows
        292, class_1 95, class_2 59, class_3 138, without_class 0, its
        fix_units_dated_lines units 40, done 40, expected_holds true. The architect
        ran it once, in a clone of 84339c2 on the plan as committed: what it printed
        was byte-equal to the committed JSON. The architect did not run it on the plan
        with Block 263 appended. By the script's text the block cannot move its
        result: it reads section L's tables, the six-cell row of INT-i12-10 and the
        last line its dated-lines pattern matches, and no line of the block begins "|
        INT-" or "*Dated ". That is a reading of the script, to be measured at 3c.
    R8. On engine tests scripts analysis review_specs: git diff --stat 7bfb5c8 HEAD is
        empty; from 12f9437, "4 files changed, 615 insertions(+), 13 deletions(-)";
        from 977c499, "35 files changed, 4992 insertions(+), 748 deletions(-)"; from
        f4a5586, "111 files changed, 11555 insertions(+), 1047 deletions(-)".
        12ao_close/ holds diff_engine_since_12f9437.txt, diff_since_977c499.txt and
        diff_since_f4a5586.txt; the first line of each begins "#" and carries the time
        and HEAD of its read, so a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151;
        session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4. Each equals
        the value 12ao's brief gave at its R9, so what the forms quote of the open
        check and of launch_gate.sh's usage line stands as quoted there.
        extract_rules.py is at R3's hash, the hash HEAD's STANDING_RULES.md names in
        its Generator line.
    R10. 12ao_close/expected_nightly_20261217.md is
        d3388bde8b2d1b5cf0d3fe3c4a10fb8814e57ec772c532aff4a6344beb39c46f;
        12ao_close/collected_ids_12ao_close.txt holds 3,823 lines
        (384eaf8f14fb83c475310cc7f9ef3842bfeb7dd921d7b487fe01569c2383bb8d);
        12ao_close/durations_12ao_u36b.txt is
        8ec1455795f579775df34292cf54719359d38a7c2e5bcc9639432636bd918a6d. The gate of
        record on this tree, 12ao_U36B/gate_u36b/gate.log: "collected 3840 items / 17
        deselected / 3823 selected" and "3822 passed, 17 deselected, 1 xfailed, 2
        warnings in 1139.83s"; its gate_wall.txt "wall: 1142.378439752 s". That
        directory holds 19 files, none held out. git ls-files lists 85 files named
        brief_*.md.
    R12. 12ao_close/host_state_close.txt (sha256
        ec24d5922b39d6be56a4f3df0b18ff81945eaef811cc7cb5abe9c60c416065b9, 27 lines). Its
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
        line number.
    R13. The reference files a section of the tool parses, each read against its reader
        by the architect, the reader's rule run on the committed file:
        (a) retention: the reader's rule as 12am's R13(a) quotes it.
            12ao_close/retention_close.txt (sha256
            d2a21f6473c7d5fa7a8b27439cef660a5ad280f3e83088e7e09bcaf63393b449, 29 lines):
            the rule takes lines 2–24 and no other, twenty-three lines, each of three
            tokens; eight paths are relative, ten begin "/", five begin "data/". Line 25
            is "# total: 23 MATCH / 0 MISMATCH"; lines 27–28 are "requests: 10 of 10
            equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
        (b) nightly: the reader's pattern and lookups as the forms quote them. Run on
            12ao_close/expected_nightly_20261217.md they yield "collected 3840 items /
            17 deselected / 3823 selected"; "3822 passed, 17 deselected, 1 xfailed, 2
            warnings"; "pytest exit code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's
            output: 12ao_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12ao_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763), each the
            sha256 12ao's R13(c) gave for 12an_close/'s. The stage section takes its
            values from the config and reads no close file. The hashes section takes
            each path and its sha256 from the config (3a).
        (d) probe_scratch: 12v_U37R/requests_index.json (sha256
            ab9f5c3e9471e58fe58658c79fbede4eb8f42d23de55ab83d0e452d382fde805) loads,
            holds ten keys, and every value holds "full_request_file_sha256".
    R15. 12ao_close/held_files_close.txt (sha256
        131667966757071f8950d60e73b341c68e387551d67a55f94a3c73f56e47c3ba, 21 lines): ten
        rows, each "ruling | path | sha256 | bytes | lines"; then a line beginning "#
        count: 10 of 10 found where the rulings name them"; then a comment beginning "#
        beside the list, not held files"; then the six rows it introduces, each in the
        same five cells: the lane_models_read.txt files of ~/scratch/12ak-open/,
        12al-open/, 12am-open/, 12an-open/ and 12ao-open/, and last
        ~/scratch/12ao-u36b/scratch_backup_read.txt; then a comment beginning "# backup
        (R863(g))". The sixteen rows' values are read from that file, not from this
        brief. The ten sha256 values of the held files equal the ten in the 12ap
        block's Scratch bullet.
    R16 and R17 of 12an's brief have no counterpart, as in the form.
  READINGS FROM OUTSIDE THE CLONE (unified plan v113 and R865; INFERRED by source; each
    is the value an item below is checked against):
    V1. claude-config after the 12ao wrap, as unified plan v113 carries it from the
        wrap's report: 4a87cd2e461ce5b70ab114f5bd9efde54bedac0d (the 12ao lane-line
        commit, primer.md only), parent a6c0dd021b368ed28be8d29c3534378ccd4f5176 (the
        closeout's ledger commit). Neither full hash was set beside the report (D17).
        The parent's first seven characters are the "a6c0dd0" the 12ao-CLOSE report
        gives; nothing in the public record gives the lane-line commit.
    V2. ~/scratch/12ao-close/lane_line_12ao_r865.txt, as unified plan v113 carries it
        from the wrap's report: sha256
        1d66498a5daaf00ccf6d028ad35508f32ec5e91d4b239e7277fe4e6948e42030, 10,475 B, 10
        lines. Not set beside the report (D17). Since the wrap applied it, its five
        "+" lines are in ~/claude-config/primer.md as one run; they sat at 43–47 at
        the wrap, a reading. By the architect's record of the wrap's block, it ordered
        that no file of the ruling be written, so no r865.txt is expected in
        ~/scratch/12ao-close/.
    V3. CC session 0073aa44-4339-446f-938f-aca685b4c58d (12ao; opened 2026-12-16 06:09
        UTC; no record entry from 2026-12-16 08:47:04 to 23:43:13 UTC, between its one
        stop and the PI's word; wrapped, exited and archived, as the plan carries it).
        The committed closure gives its first eight characters, 0073aa44; the full id
        is the plan's.
        Its wrap's verdict, as the plan carries it, read "BLOCKED: tasks UNCERTAIN
        (compacted context)": Claude Code could not confirm from memory that no
        background task was armed, and the PI then ran /exit and the archive. Its
        first and last entry and its archive state are read from the record, never
        from this line.
    V4. The last jobs read before this open: 2026-12-16's pair, the health job at
        12ao-U36A and the nightly at 12ao-U36B. Neither job of 2026-12-17 had run at
        the 12ao closeout's read (01:40 UTC).
    V5. ollama.service as R12 quotes it; Ollama 0.21.0; nothing resident at the
        closeout. The closure records no model load by another sender in either gate's
        window of 12ao or in the 2026-12-15 or 2026-12-16 nightly's.
    V6. ~/scratch: the four 12ao directories (12ao-open/, 12ao-u36a/, 12ao-u36b/,
        12ao-close/) beside those present at the 12ao open and retained/; the
        twenty-three clones the 12ap block's Scratch bullet names, which are
        12ao-open/recount, 12ao-close/units_clone and 12ao-close/recount_clone beside
        the twenty of the form's V6.
    V7. The ten held files, not published (R847(e), R851(d)) and in no backup
        (R863(g)), at R15's ten rows.
    V8. At the 12ao open the lane-model list did not hold deepseek-r1:32b in the
        Evidence Engine block and was unchanged since
        b5af93d854060402a33bdf767adfa0ff286d8dbe (R861(d)). Whether that has changed is
        not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before the next step, whatever it is; false = STOP, D11):
    I1. claude-config is at the commit the wrap left or at a descendant acceptable
        under R663(b) as R834(b) reads it and R865(h): the short hash a6c0dd0 names
        one commit there, the closeout's ledger commit; every commit after it up to
        HEAD is classed at 0d with none of the last class; one of them, and one only,
        is the lane-line commit; the repository is level with origin and clean as D6
        reads "clean"; no row of this lane is missing; and the lane-line file's five
        "+" lines are present in primer.md as one contiguous run, in order,
        byte-equal, the run present once.
    I2. The CC session of V3 is exited with no running process, nothing of this lane
        survives it, no gate-* user unit is loaded, and no CC session of this lane has
        a record entry between that session's last entry and this open's first. A
        session found in that interval is reported with its id, first and last entry,
        and = STOP.
    I3. Every nightly from 2026-12-17's on ran on a HEAD whose engine tree (R8's five
        paths) equals 7bfb5c8's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends: the plan's "−" count is read from the
        numstat and matched to zero, never assumed (R766(c)).
    I5. The health job still loads models on Sunday by UTC only, from 07:00 UTC, as
        R813(b) measured: read at 0h from its schedule and script. False if models are
        loaded on any other day, or a sweep can start outside 07:00–10:35 UTC. A changed
        script hash or crontab line with I5 still true is a finding, not a stop.
    I6. evidence-engine HEAD is the 12ao closeout commit, clean and level, and no ref of
        the repository moved between the closeout's push and this open.
    I7. Read on the box by each reader's rule (3a2), the parsed reference files give
        what R13(a), R13(b) and R13(d) state.
    I8 of 12an's brief has no counterpart, as in the form.
    I9. New (D16). R3's regeneration command, run at HEAD before any edit into a file
        under ~/scratch/12ap-open/, exits 0 and writes a file equal to HEAD's
        STANDING_RULES.md but for the header's Plan blob line. A refusal by the tool,
        or any other differing line, = STOP before item 0's first edit, the differing
        lines quoted.
    I10. New (D17). The file at V2's path is the lane line the wrap applied: either
        its sha256 is V2's, or 0e's (a) and (b) both hold. 0e's (c) is I1's and is
        blocking in either case.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12ao-open/ still holds the config its passing open check ran on,
        block258.json, the item-0 and step-4 checks and the step-4 scan, and
        ~/scratch/12ao-close/ still holds block261.json, block262.json, the closeout's
        item-0 check and the regeneration command as it was run. If one is gone, the
        committed evidence, the block headers of R6, the 12ao-CLOSE brief and the
        tools' docstrings govern, and what was missing is named in the report.
    E2. The recount exits 0, and its JSON is byte-equal to the committed one (R7, D13).
    E3. Each health job on a day that is not a Sunday ran as a light check: three GET
        requests, no load, "Mode: light" in its log. Each Sunday's job ran the full
        sweep, held no FAIL and did not stand down on the lock. New NV_ERR_NO_MEMORY
        lines, if any, fall inside a sweep's window (3 this boot before them, one at
        2026-12-06 07:03:15 UTC and two at 2026-12-13 07:03:15 UTC; a new boot id
        restarts the count and is reported). A light check that reports a lane model
        missing is quoted whole.
    E4. The gate lands inside 1000–1221 s with no full suite and no encode beside it
        and no hold.
    E5. The host's four band values equal R12's. If one differs the band series
        restarts: report it before the gate and do not match the wall time.
    E6. The twenty-three clones of V6 are present.
    E7. ollama.service reads as V5 states it, and the five digests equal the 12ap
        block's. A new boot id, service start or MainPID is a reading, reported
        before the gate.
    E8. No file of this open's steps is read from a clone of evidence-engine under
        ~/scratch other than the one this open makes at 3c.
    E9. The ten held files read at R15's values, and the six files beside them at
        R15's six rows.
    E10. No model load by anything outside this lane since the 12ao session's last
        entry, outside the health windows. A load found is a reading: its time and
        model reported, its sender only if the journal states it.
    E11 of the form has no counterpart (D15).
    E12. If the gate's journal window holds 07:00 UTC on a day that is not a Sunday,
        the light check's three GET requests are in it: read-only requests, quoted as
        readings, no stop (R696(b)), and named in the report beside the gate.
    E13. New (D17). The lane-line commit found at 0d is V1's commit, it changes
        primer.md and no other file, its parent is V1's parent, and claude-config's
        HEAD is that commit; the file of 0e has V2's sha256, bytes and lines. Each of
        the three carried values is printed beside the box's, and a difference is
        reported with both.
    E14. New (D16). 2c3's figures are R6's: the tool's line "100 clauses of 2081";
        numstat 1 and 1 on the id list, 6 and 22 on STANDING_RULES.md; sixteen lines
        of R677(f)'s section; six differing lines, three of the header and three
        "Named by". They are printed beside the box's as readings; 2e asserts by
        content and matches none of them (R772(c)).

CONTRACT (steps, in order; evidence under ~/scratch/12ap-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h, with 0i added:
    0a. Every 07:00 health run and every 09:00 nightly from 2026-12-17's on (V4).
        EXPECTED: a day's pair exists once the clock is past 10:35 UTC that day, and
        not before; a day's health run alone exists from 07:00 UTC that day (D3). (Run
        on 2026-12-17 after 10:35 UTC, or on 2026-12-18 before 07:00 UTC: the one pair
        of 2026-12-17. Run on 2026-12-18 from 07:00 UTC and before that day's window:
        that pair and the 2026-12-18 health run alone. Run after 10:35 UTC on
        2026-12-18 and before 07:00 UTC on 2026-12-19: the two pairs of 2026-12-17
        and 2026-12-18.) A nightly that should exist and cannot be found = STOP. A
        health run that is not where the earlier ones were is a finding.
    0b. HEAD 84339c285561471fd3a3b9ab12fd350644955c59 and its parent
        f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032, each proved by cat-file -e; clean;
        fetch; 0 0; one worktree (I6). git diff --stat 7bfb5c8 HEAD on R8's paths empty.
        Before this step's own fetch, 0h(v) is read. A commit on the closeout, or any
        other mismatch = STOP.
    0c. R1–R10, R12, R13 and R15. The directory listings are read and printed, not
        asserted. A name step 1, 2 or 4 will write that already exists = STOP (nothing
        is overwritten); the plan, the id list and STANDING_RULES.md are the three
        existing files this open writes to, the plan only by 2b's one append and the
        other two only by 2c3.
    0d. claude-config (I1, V1, D17). First the closeout's ledger commit: the commit
        the short hash a6c0dd0 names. It must name one commit; the full hash it
        resolves to is printed and proved by cat-file -e, and the row that commit
        added to the ledger is shown to be this lane's row for 84339c2. Then git log
        from that commit to HEAD, every commit named by hash and lane and classed:
        the lane-line commit, which puts the lane-line file's five "+" lines in the
        place of this lane's five lane lines in primer.md and may carry ledger rows
        the hook wrote (R865(g)); this lane's or another's ledger rows only; another
        lane's committed change under R663(b); anything else, which = STOP. No
        lane-line commit in that chain, or more than one, = STOP. git status
        --porcelain printed whole and read as D6 reads "clean"; fetch; 0 0. This
        lane's ledger-row count is printed, as a reading. Then E13's first half: the
        lane-line commit's full hash, its parent's full hash and the names of the
        files it changed, each beside V1's. No dated note is written to the plan by
        this open; the classed list is reported for the ruling that follows.
    0e. The lane line (V2, I1, I10, D17): the file's sha256, bytes and lines, beside
        V2's (E13). Then, by content:
        (a) it has ten lines, the first five beginning "-" and the last five "+";
        (b) its five "-" lines, each less its first character, are byte-equal, in
            order, to the five "+" lines, each less its first character, of the
            committed 12an_close/lane_line_12an_r860.txt, the lane line the 12an wrap
            applied and the 12ao wrap replaced;
        (c) 12ak-OPEN-R1's R1 method on its five "+" lines. EXPECTED: one match; the
            position printed, a reading;
        (d) R865(g)'s replacement, the long line between Section 1's two replacement
            markers less its two leading spaces, occurs once among its "+" lines.
        Then the run's fifth line printed whole with its code marks visible. (c)
        false = STOP (I1). With the sha256 V2's, (a), (b) and (d) are readings. With
        the sha256 not V2's and (a), (b) and (c) holding, the file is the applied
        lane line, line for line from the record and primer.md: the difference is a
        finding, and 2c copies the file at the hash measured here. With the sha256
        not V2's and (a) or (b) false, = STOP (I10): the file cannot be vouched for.
        (d) is a reading in every case.
    0f. Leftovers (I2, V3): as the form's 0f, with V3's session, found in the record
        by its first eight characters, and its one reading (the gap in its record).
        One read more, for the wrap's verdict (D2): the transient user units and
        timers whose names begin "run-" or "gate-", loaded or failed, are counted
        from systemctl --user list-units --all and list-timers --all. One that this
        lane's session started, by a start time inside that session's record window
        and a command that names this repository, = STOP (I2), its status printed.
        Another lane's is counted and not named.
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is
        a finding, and another lane's entry is counted, not named); ~/scratch/12ao-open/'s
        and 12ao-close/'s listings (E1); the temp root; the project primer's 12ao block.
    0h. The between-session readings (read-only), written with each command and its
        timestamp to ~/scratch/12ap-open/between_sessions_read.txt, in the form of
        12ao_open/between_sessions_read.txt, (vii) and (viii) apart (D4):
        (i) The health job (I5): as the form's 0h(i), against R12's crontab line and
            script hash.
        (ii) The snapshot timer, as the form's. A reading.
        (iii) ollama.service (E7), as the form's, against R12's ollama.service line,
            without 12ao's read of the names (D15).
        (iv) The clones (E6, V6), from outside only, as the form's 0h(iv), for the
            twenty-three.
        (v) The refs (I6), read before 0b's fetch, as the form's 0h(v), with 84339c2
            for 12f9437.
        (vi) How this open's config is supplied: as the form's 0h(vi), the shape model
            the config E1 names, with its sha256. This open builds its own file at 3a.
        (vii) The lane-model list (V8), a reading, no stop, as the form's 0h(vii), to
            ~/scratch/12ap-open/lane_models_read.txt only; beside it the sha256, bytes
            and lines of the 12ak, 12al, 12am, 12an and 12ao files of that name against
            R15's five rows for them.
        (viii) The ten held files (V7, E9): for each row of R15, sha256, bytes and
            lines by sha256sum and wc where the file lies, compared with the row; the
            backup read of R15's last row the same way. Nothing of their content is
            printed, to the session or to a file. A value that differs is reported
            with both values.
    0i. New (I9, D16): R3's command at HEAD, --out a file under ~/scratch/12ap-open/.
        Its printed line is quoted, and its output is compared with HEAD's
        STANDING_RULES.md line for line, every differing line printed. EXPECTED: one,
        the Plan blob line, carrying R1's sha256. The file stays in scratch.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12ap-open/ in R4's names with that date; one
    nvrm_this_boot_<read date>_read.txt for the whole open. Models: R4's, by the day's
    kind. Quote each model's header first.
    1a. Health (readings): as the form's 1a, the NV_ERR_NO_MEMORY count against 3, and
        model loads outside the health windows counted from the 12ao session's last
        entry as read at 0f (E10). For a sweep day also the log's own mode line,
        quoted, the number of models tested beside the twenty of 2026-12-13, and each
        new NV_ERR_NO_MEMORY line with the load beside it.
    1b. Nightly (governed): line for line against 12ao_close/expected_nightly_20261217.md
        (R10), that date in the log and durations names; ids as a set against
        12ao_close/collected_ids_12ao_close.txt, 0 / 0 (R655(b)); the HEAD each ran on,
        named, and its engine tree compared with 7bfb5c8's (I3). The 2026-12-17 nightly
        is the first on this tree: its pytest seconds are reported beside the 1139.83 s
        of R10's gate, a reading.
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both
    values and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i), and read as D14 orders where a part of it is made from an
    earlier one). The form's 2a–2f as 12ao ran them, with 2c3 added. Two models, quoted
    before each counterpart is composed: the 12ao open's item 0,
    b50ec7c401501d74b360206832499fcb81e50c44 (Block 258: one wrap ruling as the one
    block of its commit, its lane-line copy, the brief file, the check, the ledger
    message), for everything but the rules files; and the 12ao closeout's item 0,
    f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032, for a regeneration, its command and its
    classified diff as they were last made. Neither is a model for a removed section:
    the record holds none.
    2a. One file, one write, hashed straight after (R738(b), R739(b)) with its bytes
        and lines: 12ao_close/r865.txt from Section 1, against Section 1's hash. A
        mismatch = STOP, before 2b; the file is not edited to match. If
        ~/scratch/12ao-close/ holds an r865.txt after all (V2), cmp against it is a
        reading and not a stop, and the file from Section 1 stands.
    2b. ~/scratch/12ap-open/block263.json in the models' key set (E1, R6): tag R865;
        transcribed = the commit's UTC date; item "item 0 of the 12ap-OPEN brief";
        beside, the text between the markers, composed from Block 258's words and
        Block 261's:
        ----- BEGIN beside -----
        the lane-line copy, "D R677(f)" on the standing-rules list in place of "A R677(f)", the file regenerated, and the brief file it orders
        ----- END beside -----
        The value is the text between its markers without the eight leading spaces.
        made_by PI; made_date 2026-12-17; session 12ao; sentence form model, followed
        "12ap-OPEN brief"; report as R865's own STATUS names it, whole, in Block 258's
        form: the PI's words "dropping the old section at the next session's open."
        and the 12ao-CLOSE final report (item 0 <full hash>; closeout <full hash>),
        the two full hashes in backticks; report_short the same with short hashes and
        no backticks; prev_ends R864. Quote the composed values. Render to stdout and
        compare the header's element order with Block 258's. If the tool refuses, or
        the header does not read as one sentence, STOP before --append and report the
        render. Otherwise --append. A refusal at --append = STOP, nothing committed,
        the plan left as it then stands on disk and reported.
    2c. cp ~/scratch/12ao-close/lane_line_12ao_r865.txt into 12ao_close/; sha256 equal
        to 0e's.
    2c2. No counterpart, as in the form. No line is written into the plan but the block.
    2c3. New (D16), after 2b's append. The id list: the two changes D16 names, and no
        other; its diff printed whole. Then R3's command, --out
        docs/plan/STANDING_RULES.md; the tool's printed line quoted; the header's
        Selection line before and after; git diff --numstat on the two files (E14). The
        tool writes the sha256 of the plan it reads into the header, so 2c3 runs when
        the plan has the bytes this commit will carry, and is run again if they
        change. A refusal by the tool or a nonzero exit = STOP before 2d, nothing
        committed, the three files left as they then stand on disk and reported.
    2d. 12ap_open/brief_12ap_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AP-OPEN line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    2e. The item-0 check, as the form's, with: the last line "The decision log in this
        file ends at R865." once; the "ends at" lines counted before (R1's method, 219)
        and after (220), every earlier one kept; the plan's line count the prior count
        plus N, N read from the numstat, its "−" count zero (I4), the 161 of R6
        printed beside N as a reading; r865.txt equal to 2a's; six-cell INT- rows
        counted by R5's method before and after, 218 and 218; the lines that begin
        "*Dated " counted before and after, 31 and 31, each one HEAD holds present
        unchanged; docs/plan/standing_rules_glosses.json byte-equal to HEAD's; and
        D16's assertions on the other two rules files:
        (i) the id list: HEAD's lines, with the one line "A R677(f)" taken out and
            D16's line put in directly after HEAD's last line that begins "D ", are
            the file's lines, all of them and in order (computed);
        (ii) STANDING_RULES.md: HEAD's file less R677(f)'s section, which is the
            lines from the heading line "## R677(f)" to the line before the next line
            that begins "## ", has as many lines as the regenerated file, and every
            pair of lines that differ, taken in order, is of one of two kinds: a
            header line (the Plan blob, Id list or Selection line; R766(b)'s first
            kind), or a "Named by" line of which the new one only appends ids to the
            old, a line that read "Named by: none." and now lists ids counting as
            that (R766(b)'s third kind; R6). The check writes each differing pair
            with its kind, and each line of the section taken out with R865(c)'s
            kind, into its own evidence file under ~/scratch/12ap-open/;
        (iii) the regenerated file holds no heading "## R677(f)", holds every other
            "## " heading of HEAD's in HEAD's order and no new one, its Plan blob
            line carries the sha256 of the plan as 2b left it, and its Id list line
            the sha256 of the id list as 2c3 left it (each computed from the file).
        A new section (R766(b)'s second kind) has no place here: the list gains no
        "A " or "B " line. Any other differing line, a line of R677(f)'s section still
        present, or a missing line that is not of that section = STOP. The staged set
        is exactly six paths: the plan, docs/plan/standing_rules_ids.txt,
        docs/plan/STANDING_RULES.md, 12ao_close/r865.txt,
        12ao_close/lane_line_12ao_r865.txt and 12ap_open/brief_12ap_OPEN.md. Both the
        dry run's and the chain's output are kept, and the check's text is quoted in
        the report.
    2f. As the form's. The ledger message is built from the diff (R801(f)), its subject
        naming this lane's row (R845(e)); other lanes' pending hook rows it carries are
        counted from the diff and named (R654(d)); the staged names are printed first
        (D6).

  STEP 3 — The session-open check, the explicit steps and the gate.
    3a. ~/scratch/12ap-open/expected_12ap.json in the shape of the config E1 names:
        evidence-engine at the 2f commit and its parent; claude-config at its HEAD and
        parent as measured when this file is written (D6), reported before 3b; the
        post-item-0 plan values; of the three rules files, STANDING_RULES.md and the
        id list at the sha256 each has in the 2f commit, and the glosses file at R3's;
        every reference file 12ao_close/'s, as the 12ap block names them, the
        retention reference 12ao_close/retention_close.txt with a match count of 23
        (D10) and the root the model file gives; nightly at the latest nightly date
        read in step 1; health by D8; the Ollama service start as read at 0h;
        cc_sessions with the id of V3 as the record gives it and its window as read
        at 0f. Every value from the 12ap block, a 12ao_close/ file or this run's own
        measurements. Quote the file, and print its diff of keys against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run, as
        the form's 3a2. EXPECTED: R13(a), R13(b) and R13(d) as stated. A line a reader
        would fail on, a retention line count other than twenty-three, or a lookup
        that finds nothing = STOP before 3b, the line quoted. A file the tool parses
        that R13 does not name is read the same way and reported; a line its reader
        would fail on = STOP before 3b.
    3b. As the form's, whole, on expected_12ap.json, its output by redirect to a file
        that stays in scratch (R854(d)). EXPECTED: exit 0, RESULT: PASS, and no SKIPPED
        line but D8's one on a light-check latest date. A crash in any section = STOP,
        the traceback and the line it failed on reported (R763(c)). A failed section
        other than health stops as the form's; health by D8.
    3c. Recount (R7, D13), in a clone made by this step at ~/scratch/12ap-open/recount
        and used for nothing else, with the fifteen arguments its docstring names, the
        fifteenth the plan at the 2f commit. EXPECTED: rows 292, 95 / 59 / 138, 0;
        fix_units_dated_lines units 40, done 40; expected_holds true; exit status 0;
        E2. Rows, classes or dated lines other than those, or expected_holds false, =
        STOP before the gate. An assertion failure or any other crash = STOP before
        the gate, the traceback reported (R763(c)).
    3d. R510 at this open: the six-cell INT- rows at 84339c2 and at the 2f commit by
        R5's method. EXPECTED 218 and 218, in 0, out 0, no class or package move;
        written to ~/scratch/12ap-open/r510_12ap_open.txt. Another value = STOP before
        the gate.
    3e. The gate, as the 12ap block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12ap-open/gate_12ap_open/, session_name 12ap_open (its home is the
        transient user unit gate-12ap_open, no memory cap; never a CC background
        task), ref_ids 12ao_close/collected_ids_12ao_close.txt, ref_durations
        12ao_close/durations_12ao_u36b.txt, no selection. The model is the 12ao open's
        step 3e and its record, 12ao_open/gate_12ao_open/ with gate_launcher_stdout.txt
        and hold_snapshot.txt beside it. One wait on gate_rc.txt, its pid reported.
        Report at launch what the launcher prints: the launch line, the unit's status
        and the Linger line. EXPECTED: the 12ap block's counts line for line (3,822
        passed / 1 xfailed / 17 deselected, collected 3,840, selected 3,823; R10's two
        gate lines, the seconds apart); exit 0; ids 0 / 0; the unit's start line in
        the user journal; no model load in the gate's journal window (E12); wall time
        inside 1000–1221 s — outside it, reported with the concurrent jobs named and
        with the number of tests it selected beside the numbers the gates of the mean
        selected, not adapted to and not re-run (R865(b), R864(a)); by E5, not matched
        at all if a band value changed; the nineteen files by name against
        gate_12ao_open/'s, the durations file's name apart; durations against the
        reference, any phase slower by more than 10 s named. Every job of another lane
        beside the gate or inside its window is reported, from the hold snapshot, the
        two host snapshots and the temp root's listing after it, with what R864(a)'s
        three tests need: any full suite of another lane or encode between launch and
        exit; other lanes' test runs that were not full suites, with how long each
        ran where the snapshots show it; and whether the launch was made at the bound
        of its hold. How the gate enters the series is the next ruling's to state,
        not this report's. A red, a model load in the window, a unit that fails or is
        killed, or no gate_rc.txt at the wait's bound = STOP before 3f, the unit's
        status and journal reported.
    3f. As the form's, with the 12ap block's collection figure (3,840), every other
        count of the form's 3f taken from the 12ao open's record and not from an older
        brief, and R8's diffs against 12ao_close/'s three diff files, their lines after
        the first compared by content.

  STEP 4 — The evidence commit (R731(c); model b6c76ba81d6d073421c06db8bce418c13262503e).
    First D12's read and its negative control, over every file named in this step.
    Then cp the gate's files into 12ap_open/gate_12ap_open/, gate_launcher_stdout.txt
    and hold_snapshot.txt beside it, step 1's files into 12ao_close/ under their
    step-1 names, and between_sessions_read.txt into 12ap_open/, each file unless D12
    holds it out; every sha256 equal after; scratch untouched. The step-4 check's
    staged set is exactly those files less the held-out ones, and no path named
    lane_models_read.txt, expected_12ap.json, r510_12ap_open.txt, block263.json or
    recount_12ao_close.json, and not the open check's output, 0i's file or the item-0
    check's evidence file. The chain, the pushes, the fingerprint compares and the
    ledger row as the form's step 4, the ledger commit's staged names printed first
    (D6).

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5, I6, I9 and I10
      verified; the closeout's ledger commit resolved from its short hash and the
      chain from it classed; E13's three values each printed beside the box's; 0h's
      two files written; no git command run inside a clone of V6; the ten held files
      and the six beside them hashed and not opened; nothing under skills/.trash/
      read.
  G2. Step 1: each nightly a line-for-line match on a tree equal to 7bfb5c8's, ids 0 / 0,
      its window empty; each health job reported as readings with its form named; the
      files written per date.
  G3. Step 2: one item-0 commit that passed 2e in one chain, one block, the ruling file
      at its hash, no plan line removed and none added but the block's; the id list
      changed by D16's two lines and no other; STANDING_RULES.md without R677(f)'s
      section and with no other change outside R766(b)'s first and third kinds, the
      classification written by the check; the glosses file untouched; pushed, level,
      fingerprint IDENTICAL; the ledger row with trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's
      one SKIPPED line or none; the recount at 292 with 40 / 40 and exit status 0;
      R510 218 / 218; the gate at the 12ap block's counts, inside the band or reported
      outside it, the hold reported as taken or not needed, R864(a)'s three tests
      answered from the snapshots; 3f matched.
  G5. Step 4: D12's negative control found its path; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; its ledger row.

OUT OF SCOPE: the sort (12ap-SORT), P1's close and every later brief. Any ruling on a
  finding of this open: it follows this open's report. The two-speed process the PI
  ruled after the wrap: no line of it is written by this open, and no rule is read
  with it; every standing rule stands as it reads. Any edit to a dated units line or
  to any other plan line; any unit or row moved. Any change to R864(a) or to the
  band: the band is R865(b)'s. Any change to the id list or to STANDING_RULES.md
  beyond 2c3; any gloss added, removed or edited; any edit to R677(f)'s clause or to
  a block that holds it. The held files' backup, the dgx-infra lane's change or the
  PI's (R863(g)). The publication of any held file (R847(e)). skills/.trash/ in
  claude-config, the PI's and its owning lane's. A dated note to the plan on
  claude-config's commits, or on a difference from V1 or V2. Any edit to a file
  already in 12ao_close/, the recount script and its committed JSON among them.
  Deleting, moving or cleaning any clone, record, log or database under ~/scratch,
  the clones of V6, the test databases and the pytest temp root included. The tools
  items. The stale text in docs/architecture/ and analysis/ (the HK-ARCH line's).
  CLAUDE.md's cloud bullets, the PI's (R859(d)). Any file of another lane, and any
  message to another lane. Any edit to the expected nightly file, either primer, the
  retention file, or a committed read-out or brief. Killing or cleaning any process,
  unit, tmux session or worktree. Any model call or Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12ap-open/ as the one place a helper
  may write to or delete from (R658(c)). D6's reading of "clean", D8, D9, D11, D12, D14,
  D16's one more kind of changed line and D17's reading of V1 and V2 are this open's
  only and expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), as the form's FINAL REPORT FORMAT words
  them, with: first, one line per form file of FORM saying it was read whole; in (0)
  the closeout's ledger commit as resolved, the claude-config chain from it, each
  commit with its hash, lane and class, git status --porcelain there whole, the
  three carried values of E13 each beside the box's, 0e's (a) to (d) each as held or
  not with its match count and position, 0f's count of transient units and timers,
  0h(viii)'s rows beside R15's, and 0i's printed line with every differing line; in
  (1) one row per date, the 2026-12-17 nightly's pytest seconds, and E10's reading;
  in (2) the block's metadata as composed with the models quoted, the rendered
  header, the sha256, bytes and lines of r865.txt and the brief file, the plan's
  numstat beside R6's 161, the id list's diff whole, the regeneration's printed line
  and the Selection line before and after, the numstat of the two rules files
  beside E14's figures, the check's evidence file whole, the new sha256, bytes and
  lines of the plan, the id list and STANDING_RULES.md, and D14's two lists if a
  part of the check was made by replacement; in (3) 3a2's printed lines, the
  claude-config values 3a used, the open check's output, then the recount's exit
  status and its JSON's cmp against the committed one; in (4) what the launcher
  printed, the unit's journal start line, the hold, the four band values beside
  R12's, what the snapshots show for each of R864(a)'s three tests, and E12's lines
  if the window held 07:00 UTC; in the step-4 section D12's negative control, the
  count of files read, and each held-out file by name with its sha256, bytes and
  lines and nothing of its content. Then the list of scratch paths read (E8). Then
  findings, numbered, each with its quoted line, including anything in R1–R15,
  V1–V8 or the FORM section the box contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values. A blocking item that
  reads false = STOP before the next step, whatever it is (D11): a step-0 mismatch, a
  hash cat-file -e does not prove, a short hash that names no commit or more than
  one, or I1, I2, I5, I6, I9 or I10 false stops before step 1; a nightly mismatch or
  I3 false stops before step 2. A 2a mismatch, a render the tool refuses or that does
  not read (2b), a refused --append, I4 false, a refused regeneration (2c3), a
  "*Dated " line changed, added or removed, a changed byte in the glosses file, a
  changed line of the id list or of STANDING_RULES.md outside what 2e allows, or a
  check that fails or crashes (R763(c)) = STOP before the item-0 commit. I7 false =
  STOP before 3b; item 0 stands. A recount whose rows, classes or dated lines differ,
  whose expected_holds is false, or that crashes, = STOP before the gate. The clock
  at the launch bound before 3e launches (a hold included) = STOP before the gate;
  item 0 stands. D12's negative control finding nothing = STOP before the evidence
  commit. An expectation mismatch (E1–E14), every health reading, 0h(vii)'s and
  0h(viii)'s readings, a difference from V1 or V2 with I1 and I10 holding, a file
  held out under D12, and every difference from V1–V8 that no blocking item names
  are reported and the run continues. A spec premise that does not survive contact
  with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the sort or P1's close. Await the next brief or
  ruling in this session.
  STOP-12AP-OPEN

CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R908; R907 is on the branch as a file)
================================================================================

Item 0 of the brief below transcribes two rulings by transcribe_ruling.py: R907 as Block
305, from 12av_C1P1/r907.txt, which the fast-forward brings to main and which is not
written again; and R908 as Block 306, from the text here. Below are two marker lines,
each a whole line: the first begins "===== BEGIN" and the second begins "===== END", and
each names r908.txt. The lines between them, exclusive of those two, are the byte content
of r908.txt. Write the file by program from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype it. The architect's independent hashes
(R684(e)): r908.txt: sha256
41d0b4205f19309d0d09df2f523dc35164796bf744cb0d021e9f246ea3c0f09f, 7258 bytes with its
line ends, 90 lines, one trailing newline; r907.txt, as committed: sha256
e2361002f58f4645e86e2001c1bc75b574b0fdedafe24fb15561a466ddfb2175, 8133 bytes, 95 lines.
R908 holds marker lines of its own inside R908(b) and R908(c), each beginning with two
spaces and five hyphens; they are lines of the file, and neither of this section's two
marker lines is the start of one of them.

===== BEGIN r908.txt =====
RULING [evidence-engine 12av-R908] — the 12av-C1P1-R1 report accepted; the PI's two
  rulings: the third fast package is merged with two rows, INT-j12-9 and INT-i12-17,
  the gap its first fix leaves noted on INT-j12-8; the host snapshot that names another
  lane's path is accepted this once; six row notes; FL7's gate on main
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "1 A 2A" and the 12av-C1P1-R1 final report (item 0
  da43c54e9760088e648ba0f6d0b288afd7c74831; branch fast/12av-c1p1 at
  e5433d2ced2960353798668c12fd60347e4f3f15). Transcribe at item 0 of 12av-FL7 by
  transcribe_ruling.py, in the block after R907's, which that item 0 also writes.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-C1P1-R1 final report, quoted; wrapped lines joined):
    "Item 0: commit da43c54e9760088e648ba0f6d0b288afd7c74831.";
    "Restore commit: 266025b0f2573a2f28f9667b6b5ca5a43f83fa33";
    "Restore commit: 488eff2a1c8cd2741b3a8bf4a19be10b22d70843";
    "Step 3: program check, PASS";
    "Controls: all four (4a, 4c(1), 4c(4), 4d) failed as planted.";
    "Collection: collected 3852 items / 17 deselected / 3835 selected";
    "New failures: none. No id is gone and seven are added:";
    "Ledger commit: 8655b827b2ebfbf031a5b5d07737d4527bb1eaac, pushed and level.";
    "Main: checked out at 84a8cd9e73381c14283151184ad9144ac72d2d27, level and clean."
  READ (the architect's clone, origin main at 84a8cd9e73381c14283151184ad9144ac72d2d27
    and origin fast/12av-c1p1 at e5433d2ced2960353798668c12fd60347e4f3f15): the branch
    seventeen commits on main's HEAD, so a merge is a fast-forward; the two differing
    on engine and tests in six files and no other, the six of the two rows;
    12av_C1P1/brief_12av_C1P1_R1.md byte-identical to the architect's copy;
    12av_C1P1/r907.txt at sha256
    e2361002f58f4645e86e2001c1bc75b574b0fdedafe24fb15561a466ddfb2175;
    12av_C1P1/review_12av_c1p1_r1.md, in which each of the two rows has a line that
    begins "Fix: yes", a line that begins "Test: yes" and the line "Doubts: none";
    12av_C1P1/suite_12av_c1p1_r1/host_snapshot_after_gate.txt, which holds four lines
    of another lane's test commands under one worktree path that no file tracked on
    main holds; the two fixes and their tests, read whole by the architect.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry.

R908(a) — The 12av-C1P1-R1 final report is accepted as committed: item 0 da43c54
  (r907.txt; the resume's brief file); the restores 266025b (INT-j12-9) and 488eff2
  (INT-i12-17), each row's engine and test files at its fix commit's blob ids; the
  program check, passed; the second review, made on a copy of the tree with no docs/;
  the suite, green, 3,834 passed and 1 xfailed of 3,835 selected, seven ids added and
  none gone; the evidence e5433d2; ledger 8655b82. Its departures 1 to 3 are accepted.
  Its finding 2 is a reading (R696(b)): read-only requests to Ollama in the suite's
  window, no load and no generate; the suite is FL5's and no member of the gate
  series.
R908(b) — The merge: the PI's ruling, in his words quoted in STATUS, on decision 1 as put,
  each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Merge both, and record the gap as a dated Class 1 note on INT-j12-8 (recommended).** That row is the slow-lane `verify_downloads` work, which is where a PDF gets replaced. Until that row lands, a replaced PDF keeps its old confirmation unless someone resets it.
  - **B. Merge INT-i12-17 only; hold INT-j12-9 until the `verify_downloads` work.** No stale confirmation is possible, but every quality-check run keeps erasing human decisions in the meantime, which is the worse failure.
  - **C. Merge neither.** Nothing changes.
  *Confidence: high* on A. The reviewer's other observations (eleven across the two rows) are older behaviour or untouched code. I will give each a disposition at the merge step.
  ----- END decision 1 as put -----
  In it "I" is the architect. What is ruled: option A. fast/12av-c1p1 is merged into
  main by fast-forward (FL7), the PI having read both rows' diffs (R902(d), control
  1). INT-j12-9 and INT-i12-17 are CLOSED by the notes of the brief below. The gap the
  first fix leaves is noted on INT-j12-8 as Class 1: a paper at HUMAN_CONFIRMED is no
  longer checked again, and nothing clears that status when its PDF is replaced, so a
  confirmation can outlive the file it was made on; that row's fix clears it, or says
  why not. The branch stays, here and on origin, not deleted.
R908(c) — The host snapshot: the PI's ruling, in the same words, on decision 2 as put,
  each on one line:
  ----- BEGIN decision 2 as put -----
  - **A. Accept it this once and merge as is (recommended).** Nothing secret is exposed, and the launcher fix stays first on the tools list. The cost is that the rule is breached once more.
  - **B. Clean it first.** One more brief rebuilds the evidence commit without that file on a new branch and deletes the old remote branch. The old commit can still be fetched by hash from GitHub for a time, so the cleanup is partial.
  *Confidence: high* that nothing sensitive is exposed; the choice turns on how strictly you want the rule held.
  ----- END decision 2 as put -----
  What is ruled: option A. 12av_C1P1/suite_12av_c1p1_r1/host_snapshot_after_gate.txt
  is accepted as committed, this once, against R835(b); it is not edited and the
  branch is not rewritten. The needle list did not catch the path: that joins the
  tools item on the launcher's snapshots, which stays first. Until the launcher is
  changed, a brief that commits a gate's or a suite's snapshots reads them also for
  any path under a home folder that the tracked files do not hold whole, and holds
  such a file out; that is each such brief's own term and states no rule.
R908(d) — The notes, written at item 0 of the brief below, six: the closing notes of
  INT-j12-9 and INT-i12-17; dated notes on INT-j12-10 (to the slow lane, R907(c)), on
  INT-j12-7 and INT-j12-8 (to the slow lane with INT-i12-77, R906(b); (b)'s gap on the
  second) and on INT-i12-77. The lane list of record is not edited. The observations of
  the two reviews and the read-out's findings 5 to 7 are readings and open no row by
  this ruling; each is carried in the note of the row it belongs to. Two of them the
  architect puts to the PI before the closeout's recount, for a row or none: a model
  reply of None written as the text "None" under a page marker, and one paper
  selected twice by _get_papers_to_check.
R908(e) — FL7's gate follows on main, by the brief below, a standard gate against the band
  1029–1256 s (R904(b)); the ruling that accepts it says how it enters the series.
  Then the closeout by the script, with the recount, the third fast package having
  closed. As the lane list has them the rows are then 201, 65 fast and 136 slow, or 64
  and 137 with C38 counted slow (R901(d)), readings until the recount. The count for
  session 12av so far: no stop; two errors of the architect's (R907(a)); one gate,
  entered with nothing beside it (R905(b)); three rulings of the PI's on a package.
===== END r908.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-FL7] — FL7's attended step for the third fast package, on R908
  above in this block: fast-forward main to the branch; item 0 (R907 as Block 305 and
  R908 as Block 306; six row notes; this brief committed as pasted); one gate on main;
  the evidence. STOP for the architect.
PURPOSE: Merge the third fast package, mark its two rows, note the four rows its rulings
  touch, and prove main green with its changes in it. Mixed: one fast-forward, two docs
  commits, one standard gate. No engine, test or tool edit by this brief. No live
  write, no model call, no recount.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-C1P1-R1, continuing. If this block as pasted does not
  end with the line STOP-12AV-FL7, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes git merge --ff-only of fast/12av-c1p1 into main and its push,
  and one transient systemd-run --user unit, gate-12av_fl7, launched by launch_gate.sh.
  Touched: main's HEAD (the fast-forward); docs/plan/ENGINE_REFACTOR_PLAN.md (six
  notes, each appended at the end of its row's last cell; Blocks 305 and 306 appended;
  nothing else); a new directory 12av_FL7/; ~/scratch/12av-fl7/ (new); the
  claude-config ledger; git push on both.
  STOP / DO NOT TOUCH (beyond the global list): any file under engine/, tests/, scripts/,
  analysis/, review_specs/ or docs/inventory/ (the fast-forward brings the branch's
  changes; this brief edits none); the three rules files and every tool; the lane
  list; every earlier evidence directory's files, 12av_C1P1/ among them, its
  r907.txt and its host snapshots included (R908(c)); the branch fast/12av-c1p1, here
  and on origin (not deleted, not moved); data/; the held files (not opened); every
  process and home folder of another lane; ollama.service. Both provider key names are
  removed from the environment of every check and of the gate's unit (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). Read from the rules file before step 0, whole: R869(b), R864(a), R805(f),
  R664(b), R716(b), R656(b), R732(a), R890(c) and R812(a). The form of each step is
  12au_FL7/brief_12au_FL7.md's, with the deltas this brief states. Readings the rules
  file does not hold: a gate that J, or a job of J's kind, runs through is confounded
  (R887(b)), and so is one beside which a series of batch units of another lane ran
  from before its launch to after its exit (R893(b)); a series inside a gate's window
  is not settled by a rule (R903(b)); a brief that launches a gate carries its own read
  of what runs beside it (R887(e)); a snapshot that names another lane's path the
  record does not hold is held out (R835(b)); a file whose hit's whole token the record
  already holds is kept (R898(a)).
  The order is this brief's own: the fast-forward comes before item 0, because it is a
  fast-forward only while main stands at the branch's base, and the record keeps one
  straight chain. Nothing else precedes item 0.

TIMING: valid from issue. The issue time is the PI's message stamp, Wednesday 2026-12-23
  14:27 America/Los_Angeles (UTC-08:00), which is 22:27 UTC on Wednesday 2026-12-23; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, inside a day's window or within 90 minutes before one opens: STOP,
  write nothing. The gate must exit before the next opening: if step 3 cannot launch by
  30 minutes before it, its hold included, STOP before step 3; the fast-forward and item
  0 stand. Within 15 minutes of an opening no commit is made. Every date and opening is
  read from date -u. The blocks' transcribed date and the notes' date are the item-0
  commit's UTC date, read by date -u straight before the notes are composed; each
  block's made date is its ruling's own, 2026-12-23.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone: origin main at 84a8cd9e73381c14283151184ad9144ac72d2d27,
    origin fast/12av-c1p1 at e5433d2ced2960353798668c12fd60347e4f3f15):
    R1. The branch is seventeen commits on main's HEAD, so the merge is a fast-forward.
        The plan is the same file at both: sha256
        9391ee8bf026e166eee412e2ce737eaf67af9a08e497ff89584f06c411adcb0f, 5012803 bytes,
        31447 lines, last line "The decision log in this file ends at R906.", last block
        304. In it 84 lines hold "**CLOSED**".
    R2. The row commits, from the branch's log, test, fix and restore: INT-j12-9
        247ee7c4f113258486b2b33ff22aebcb43a9efd6,
        1ee468cb2e5f06a4a135e00a3e6e082df499f9dc and
        266025b0f2573a2f28f9667b6b5ca5a43f83fa33; INT-i12-17
        9abe1b78bcbc11ff715670ac35050ea3fe291c77,
        cd659f9b248113b964899c8c3cdaf137fb5095e2 and
        488eff2a1c8cd2741b3a8bf4a19be10b22d70843; INT-j12-10's, both reverted,
        308eb9e786d642b2ca2522e0d22e6ecfbf85e055 and
        331a3f706a62fb969ea4f89f08b99a0a362c8f20. The notes of 2b carry them.
    R3. The architect ran B4's rule on the plan at R1's hash for the six ids of 2b: it
        found one row line for each, of six cells, each ending " |" and none holding
        "**CLOSED**". The architect checked each clause of a note that says what a file
        does against that file at the branch's tip (R903(c)).
    R4. The architect's dry run of item 0 on a copy of the branch's tip, the date
        2026-12-23 and the brief file and the notes program stand-ins, the notes
        applied by the architect's own program from 2b's text: six lines of the plan
        changed, each the old line less its closing " |", a space, its note and " |";
        lines holding "**CLOSED**" rose by two; the appends then printed
        "appended Block 305 (R907): +106" and "appended Block 306 (R908): +101", and
        --check-plan
        "Block 305 (R907): byte-identical True; generated 14616 B, plan 14616 B" and
        "Block 306 (R908): byte-identical True; generated 12861 B, plan 12861 B"; the plan
        then had 31654 lines and 5045741 bytes, the whole file with its line ends, and
        ended "The decision log in this file ends at R908."; git diff --numstat read 213
        and 6 for the plan. Its sha256 is not carried: it holds the date. Every term of
        2f was run on it through checklib.py at the pinned bytes and held, (v) aside:
        O1 on the five paths; O2; (ii) by hand; O4's append, 27477 B and 207 newlines;
        O5, 304 to 306, 261 to 263, 37 to 37, 218 to 218 and 1 to 1; O3 over 506 files.
        O1's and O4's controls did not hold, as planted. NOT RUN: (v) and its control,
        the other controls of (vi), and the notes program the box will write; the
        architect does not have the needle list. Readings; the box's figures govern.
    R5. On the branch's tip: 12av_C1P1/suite_12av_c1p1_r1/collected_ids.txt is
        a541df37a4519cf127883f04b2136851ea4b83b135944b342b2c0efecd8431f5, 3835 lines.
        The band for 12av is 1029–1256 s (R904(b)); the durations reference is
        12av_open/gate_12av_open/durations_12av_open.txt (R905(b)). 12av_C1P1/r907.txt
        has Section 1's hash for it.
  MEASURED (the 12av-C1P1-R1 final report, quoted; wrapped lines joined):
    "Ledger commit: 8655b827b2ebfbf031a5b5d07737d4527bb1eaac, pushed and level.";
    "Collection: collected 3852 items / 17 deselected / 3835 selected";
    "Summary: 3834 passed, 17 deselected, 1 xfailed, 2 warnings in 1255.67s (0:20:55), exit 0, run once on 488eff2.";
    J is pid 1483450, started 2026-12-19T21:08:07Z, by 12av_open/beside_12av_open.txt,
    a file of the record, which reads "read 1: not present; read 2: not present".
  INFERRED — BLOCKING (verify at step 0; false = STOP, nothing done):
    B1. main is checked out at 84a8cd9e73381c14283151184ad9144ac72d2d27, clean and level
        with origin after a fetch; fast/12av-c1p1 is at
        e5433d2ced2960353798668c12fd60347e4f3f15 here and on origin; main's HEAD is an
        ancestor of it; each hash proved by git cat-file -e (R783(d)).
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 8655b827b2ebfbf031a5b5d07737d4527bb1eaac is
        HEAD or an ancestor of it.
    B3. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
    B4. For each of the six rows of 2b, among the plan's lines that begin with its id's
        cell exactly one has more than two cells; that line is the row's, ends with
        " |" and does not hold "**CLOSED**". A row that fails this is reported with its
        lines = STOP before item 0; the fast-forward stands.
  INFERRED — expectation (report a mismatch, continue):
    X1. R4's figures, beside the box's; with the commit on another UTC date the byte
        and line figures hold.
    X2. The gate collects 3852 and selects 3835, with 3834 passed, 1 xfailed and 17
        deselected, ids 0 / 0 against R5's reference, its wall time inside 1029–1256 s.
    X3. The hook writes no ledger row for a fast-forward whose commits it has already
        recorded. What it does is to be measured.

CONTRACT (steps, in order; evidence under ~/scratch/12av-fl7/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B3; ~/scratch/12av-fl7/ and 12av_FL7/ absent, the first then made.

  STEP 1 — The fast-forward (R908(b)). git merge --ff-only fast/12av-c1p1, on main. By
    hand, each printed: HEAD is e5433d2ced2960353798668c12fd60347e4f3f15; no merge commit
    was made (the HEAD has one parent); the tree is clean; git diff --stat between
    84a8cd9 and HEAD on engine, tests, scripts, analysis, review_specs and
    docs/inventory is printed. A refusal by git = STOP, nothing forced. Then git push
    of main; level. Then B4. The fingerprint compared, IDENTICAL, by the command
    12au_close/fingerprint_close.txt records. X3.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit).
    2a. 12av_FL7/r908.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
        12av_C1P1/r907.txt is hashed against Section 1's hash for it and is not
        written; a mismatch = STOP.
    2b. The six notes, composed by a program committed with its output as
        12av_FL7/notes_12av_fl7.py and 12av_FL7/notes_12av_fl7.tsv, made from
        12au_FL7/notes_12au_fl7.py where that serves, its diff against it printed. The
        note texts are read from the brief file, never retyped. Each note is appended
        at the end of the last cell of the row B4 found, a single space before it, the
        row's closing " |" after it; it holds no "|" (R656(b)). Before the plan is
        written, each note is printed beside its row id, and the most recent closed row
        of the same table is quoted with its note, so that the place and the form are
        the record's (R732(a)); where the record's form differs from this step's, the
        record governs and the difference is a finding. <date> is the commit's UTC
        date. Each note is between its markers, without the eight leading spaces, on
        one line:
        ----- BEGIN the closing note of INT-j12-9 -----
        *Note <date> (12av-FL7 item 0, R908(b)):* **CLOSED** on its two commits of the third fast package, the test `247ee7c4f113258486b2b33ff22aebcb43a9efd6` and the fix `1ee468cb2e5f06a4a135e00a3e6e082df499f9dc`, put back on the branch unchanged by `266025b0f2573a2f28f9667b6b5ca5a43f83fa33` (R907(c)) and merged to main by fast-forward at `e5433d2ced2960353798668c12fd60347e4f3f15`, by R908(b): the tests failed before the fix and pass after (FL3; FL4's program check), FL6's second review stated no doubt (R907(b); `12av_C1P1/review_12av_c1p1_r1.md`), and the PI read its diff (R902(d)). The quality check no longer selects a paper at `HUMAN_CONFIRMED`, and its update does not overwrite a confirmation made during a run. What the fix ends: a confirmed paper whose PDF is later replaced is no longer checked again; that is noted on INT-j12-8 (R908(b)). A reading of the review that opens no row: a paper confirmed during a run still counts as "Checked" in the run's figures, the log line alone saying that nothing was stored. Class and package unchanged.
        ----- END the closing note of INT-j12-9 -----
        ----- BEGIN the closing note of INT-i12-17 -----
        *Note <date> (12av-FL7 item 0, R908(b)):* **CLOSED** on its two commits of the third fast package, the test `9abe1b78bcbc11ff715670ac35050ea3fe291c77` and the fix `cd659f9b248113b964899c8c3cdaf137fb5095e2`, put back on the branch unchanged by `488eff2a1c8cd2741b3a8bf4a19be10b22d70843` (R907(c)) and merged to main by fast-forward at `e5433d2ced2960353798668c12fd60347e4f3f15`, by R908(b): the tests failed before the fix and pass after (FL3; FL4's program check), FL6's second review stated no doubt (R907(b); `12av_C1P1/review_12av_c1p1_r1.md`), and the PI read its diff (R902(d)). A text that holds only the engine's page markers and separators is now empty for the gate (`compute_metrics`) and is never selected by `parse_pdf`, which ends in the cascade-empty failure with nothing stored. Readings of the review that open no row here (R908(d)): `_audit_for_attempt` still tests such a text with `strip()`; `parse_with_vision` writes a model reply of None as the text "None" under its marker; the comment above `unusable` in `parse_pdf` still calls the markers "non-empty and worthless". Whether the vision model ever returns an empty page was not established: the tests stub it. Class and package unchanged.
        ----- END the closing note of INT-i12-17 -----
        ----- BEGIN the dated note of INT-j12-10 -----
        *Note <date> (12av-FL7 item 0, R907(c)):* read by 12av-C1READ (`12av_C1READ/12av_C1READ.md`) and worked once in the third fast package, on the test `308eb9e786d642b2ca2522e0d22e6ecfbf85e055` and the fix `331a3f706a62fb969ea4f89f08b99a0a362c8f20`, both reverted on the branch, so main's tree does not hold them. The row moves to the slow lane (FL1), by R907(c); the lane list of record is not edited. R906(c)'s statement of its minimum fix is not carried forward: built as worded, the page would list 127 live papers, all `ABSTRACT_SCREENED_OUT`, which the quality check never selects, and Export Final could not be switched on (R907(d)). Which papers the page's new group holds is put to the PI on this row's own read. Further readings for that read: a paper stored `AI_CHECKED` with a NULL language or content type is on no section and is not selected again by the check; a paper with more than one `full_text_assets` row could be counted twice (`12av_C1P1/review_12av_c1p1.md`). The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-j12-10 -----
        ----- BEGIN the dated note of INT-j12-7 -----
        *Note <date> (12av-FL7 item 0, R906(b)):* read by 12av-C1READ (`12av_C1READ/12av_C1READ.md`): the finding stands at HEAD; its fix needs a file name that holds the paper's own id and a change to `_match_file_to_paper`, which reads that name back and which this row's targets did not list. The form of that name is a design choice that meets INT-i12-77. The row moves to the slow lane (FL1) and is worked with INT-i12-77, by R906(b); the lane list of record is not edited. It shares the line `actual_path = pdf_dir / canon` with INT-j12-8, so the order of the two fixes matters. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-j12-7 -----
        ----- BEGIN the dated note of INT-j12-8 -----
        *Note <date> (12av-FL7 item 0, R906(b), R908(b)):* read by 12av-C1READ (`12av_C1READ/12av_C1READ.md`): this row holds three findings, and all three stand at HEAD: success recorded against a file just judged invalid; a file matched to a paper on the key alone, for which no fix is stated and which R596(d) rules under INT-i12-77; and R602's, the repointing of every `full_text_assets` row of a paper. The row moves to the slow lane (FL1) and is worked with INT-i12-77, by R906(b); the lane list of record is not edited. Added by R908(b), Class 1: since INT-j12-9's fix a paper at `HUMAN_CONFIRMED` is not checked again, and nothing clears that status when the paper's PDF is replaced, so a confirmation can outlive the file it was made on; the fix of this row clears it, or says why not. Readings of that read that open no row (R908(d)): a skipped rename is counted and printed as "Papers renamed"; `verify_downloads` also registers excluded and unscreened papers, which the reader calls an extension of INT-i12-36; `_get_papers_to_check` can select one paper twice when it has more than one asset row. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-j12-8 -----
        ----- BEGIN the dated note of INT-i12-77 -----
        *Note <date> (12av-FL7 item 0, R906(b)):* INT-j12-7 and INT-j12-8 are worked with this row, by R906(b): `verify_downloads` matches a file to a paper by its name alone, a bare number on `papers.id` and an `EE-` name on `ee_identifier` (`12av_C1READ/12av_C1READ.md`), and it is among the paths this row's Phase A lists. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-i12-77 -----
        The plan as it stands after the notes is copied to
        ~/scratch/12av-fl7/plan_after_notes.md and hashed.
    2d. (This brief has no 2c.) The two blocks, in order, 305 then 306 (R732(a): the
        pattern is the record's most recent commit that transcribed more than one
        block, found in the log, its
        element order and clause form quoted before use; where it differs from this
        step's, the record governs and the difference is a finding).
        ~/scratch/12av-fl7/block305.json and block306.json. In both: transcribed = the
        commit's UTC date; item "item 0 of the 12av-FL7 brief"; made_by PI; made_date
        2026-12-23; session 12av; sentence form model. For 305: tag R907; followed
        "12av-C1P1-R1 brief"; prev_ends R906; its ruling file 12av_C1P1/r907.txt. For
        306: tag R908; followed "12av-FL7 brief"; prev_ends R907; its ruling file
        12av_FL7/r908.txt. And the six values between the markers, each without the
        eight leading spaces, on one line:
        ----- BEGIN 305 beside -----
        Block 306, the six notes, r908.txt, the notes program and its output and the brief file it orders
        ----- END 305 beside -----
        ----- BEGIN 305 report -----
        the PI's words "1b 2b" and the 12av-C1P1 final report (item 0 `84a8cd9e73381c14283151184ad9144ac72d2d27`; branch `fast/12av-c1p1` at `cc39cc9b13aa821fdf6801ca3f30b391113737bf`)
        ----- END 305 report -----
        ----- BEGIN 305 report_short -----
        the PI's words "1b 2b" and the 12av-C1P1 final report (item 0 84a8cd9; branch fast/12av-c1p1 at cc39cc9)
        ----- END 305 report_short -----
        ----- BEGIN 306 beside -----
        Block 305, the six notes, r908.txt, the notes program and its output and the brief file it orders
        ----- END 306 beside -----
        ----- BEGIN 306 report -----
        the PI's words "1 A 2A" and the 12av-C1P1-R1 final report (item 0 `da43c54e9760088e648ba0f6d0b288afd7c74831`; branch `fast/12av-c1p1` at `e5433d2ced2960353798668c12fd60347e4f3f15`)
        ----- END 306 report -----
        ----- BEGIN 306 report_short -----
        the PI's words "1 A 2A" and the 12av-C1P1-R1 final report (item 0 da43c54; branch fast/12av-c1p1 at e5433d2)
        ----- END 306 report_short -----
        Each block is rendered to stdout and its header read as one sentence; then
        --append for 305, then for 306; then --check-plan for each. A refusal = STOP,
        nothing committed.
    2e. 12av_FL7/brief_12av_FL7.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AV-FL7 line, one trailing newline, written once by program; sha256, bytes
        and lines straight after, reported (R784(g)(v)). It is written before 2b's
        program runs, which reads it.
    2f. The item-0 check, from the library where an operation applies (R890(c)). Item 0
        changes six lines of the plan in place, appends two blocks and adds four
        files; it removes nothing.
        (i) O1: the staged set is exactly five: M the plan; A 12av_FL7/r908.txt; A
            12av_FL7/brief_12av_FL7.md; A 12av_FL7/notes_12av_fl7.py; A
            12av_FL7/notes_12av_fl7.tsv. O2: nothing else, ignored files not examined.
        (ii) The notes, by hand where no operation applies: HEAD's plan and
            plan_after_notes.md have as many lines; exactly six lines differ in place,
            and for each the old line less its closing " |" is the start of the new
            line, what follows being a space, that row's note of 2b and " |" (R664(b));
            no line is added or removed. The lines that hold "**CLOSED**" rise by
            exactly two.
        (iii) O4's append: plan_after_notes.md is the start of the staged plan. O5,
            between HEAD's plan and the staged plan: lines beginning "**Block " change by
            two; lines beginning "The decision log in this file ends at R" by two; lines
            beginning "*Dated " by none; six-cell rows whose first cell begins "INT-" by
            none; the line "## Decision log" by none. By hand: the two new block lines
            are for 305 and R907 and for 306 and R908, in that order; the last line is
            "The decision log in this file ends at R908."; each --check-plan prints
            "byte-identical True" and exits 0; r908.txt and r907.txt have Section 1's
            hashes and the brief file 2e's; the numstat is read into the evidence
            (R772(c)).
        (iv) O3, by files: the three rules files, every tool, and every file under
            engine/, tests/, scripts/, analysis/, review_specs/, docs/inventory/ and
            12av_C1P1/ at HEAD have HEAD's blob ids, the list taken from git ls-tree at
            HEAD.
        (v) O8, the whole-components rule, with the needle list
            ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle, over what
            item 0 adds: the six notes, the appended bytes, r908.txt, the brief file,
            the notes program and its output, and the five paths. EXPECTED, to be
            measured: no hit. A hit whose whole token the record does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a sixth path does not hold;
            O4's append given plan_after_notes.md with one byte changed does not hold; a
            copy of plan_after_notes.md with one note moved to the middle of its line
            fails (ii); a declared rise of three in the "**CLOSED**" lines fails (ii);
            (v)'s read with one needle's own text planted reports a hit. One that does
            not fail = UNPROVEN = STOP.
    2g. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on fe63c5530c7696bf6bb0068cbb47e16f95fd89e6's, the 12au-FL7
        item 0. Push; level. The ledger row in ~/claude-config: staged names printed
        first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)), other
        lanes' rows it carries counted and named (R654(d)); push; level. A failing or
        crashing check = STOP, nothing committed (R705(d), R763(c)); the plan is put
        back to HEAD's bytes by git and proved equal, the work kept in scratch.

  STEP 3 — FL7's gate, a standard gate on main at the 2g commit.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12av_open/beside_12av_open.txt, its
        unit-run-time section included, and by the terms of the 12av-OPEN brief's 3a,
        read from 12av_open/brief_12av_OPEN.md: two reads of every process of every
        user, the first straight before 3c's launch and the second after gate_rc.txt is
        written; no threshold of age; 5 CPU seconds; the journal's count of units
        between launch and exit, with the run time of the other lanes' units; J by its
        pid and start time as present or not; the proof by the gate unit's own CPU
        time. Written to ~/scratch/12av-fl7/beside_12av_fl7.txt. No command line, path,
        working directory or unit name of another lane is written.
    3b. The hold (R805(f)): the snapshot to ~/scratch/12av-fl7/hold_snapshot.txt in the
        form of 12av_open/hold_snapshot.txt. The clock against TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12av-fl7/gate_12av_fl7/, session_name 12av_fl7 (its home is the
        transient user unit gate-12av_fl7, no memory cap; never a CC background task),
        ref_ids
        docs/session-reports/session-12/12av_C1P1/suite_12av_c1p1_r1/collected_ids.txt,
        ref_durations
        docs/session-reports/session-12/12av_open/gate_12av_open/durations_12av_open.txt,
        no selection; what the launcher prints by redirect to
        ~/scratch/12av-fl7/gate_launcher_stdout.txt. One wait on gate_rc.txt, one
        waiting process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required); the Ollama
        journal between launch and exit, a load or a generate there = STOP and a
        read-only request a reading, counted by kind (R696(b)); the temp root's listing
        as run_gate.sh wrote it (R660(c)); the nineteen files by name; then 3a's second
        read. Required: the collection line
        "collected 3852 items / 17 deselected / 3835 selected", the counts 3834 passed, 1
        xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured: the wall time against 1029–1256 s, and outside it
        reported with what ran beside it named by kind, not adapted to and not re-run
        (R864(a)); durations against the reference, the seven new tests and any phase
        slower by more than 10 s named. For the ruling that accepts the gate, the
        report states the facts the 12av-OPEN brief's 3d lists. How the gate enters the
        series is the next ruling's to state.
        STOP before step 4 on: any red; a count or an id that differs from the required
        ones; a model load in the window; a unit that fails or is killed; no gate_rc.txt
        at the wait's bound; a launcher fault, reported as the launcher's.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    Before any copy, every file this step would stage is read twice. First by O8, the
    whole-components rule, with the needle list and no other needle: a file with a hit
    whose whole token the record does not hold is held out. Second, this brief's own
    term (R908(c)), by a program: every token of the file, from one white space to the
    next, that holds "/home/" is sought as a fixed string in the files tracked at HEAD;
    a file with such a token that the record does not hold is held out. A file held
    out is left unedited and reported by name, sha256, bytes and lines, never by the
    token. Negative controls: the first read over a scratch copy of hold_snapshot.txt
    with one needle's own text planted must report a hit; the second over a scratch
    copy with the token /home/zz-planted/x planted must report it; else UNPROVEN =
    STOP. Then cp, each file unless held out: the gate's nineteen files into
    12av_FL7/gate_12av_fl7/; gate_launcher_stdout.txt, hold_snapshot.txt and
    beside_12av_fl7.txt into 12av_FL7/; every sha256 equal after. The check, from the
    library: O1, the staged set is exactly those files less the held-out ones, every
    one as A; O2; one negative control, O1 given one path more does not hold.
    <check> && <commit>, one line; docs(session-reports) scope (R751(e)); the message
    modelled on the 12au-FL7 evidence commit's,
    301d11830dd0b51626b887743260bb83b8f1623f. Push; level. The fingerprint compared once
    after the push, IDENTICAL. The ledger row as at 2g.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B3 held.
  G2. Step 1: main fast-forwarded to e5433d2, one parent, pushed, level; B4 held;
      fingerprint IDENTICAL.
  G3. Step 2: one commit that passed 2f in one chain, its five controls having failed as
      planted; r908.txt and r907.txt at the architect's hashes; six notes and two
      blocks in the plan; pushed, level; the ledger row.
  G4. Step 3: the read made and proved or said to be unproven; the gate green at the
      required counts, ids 0 / 0, no load in its window, inside the band or reported
      outside it; the facts for the accepting ruling stated.
  G5. Step 4: both controls reported their hits; every copy sha256-equal; the staged set
      as named less any held-out file; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any edit under engine/, tests/, scripts/, analysis/ or review_specs/; any
  note or mark on a row 2b does not name; a new row; any edit to the lane list; a
  recount; any rules-file change; deleting or moving the branch; a second gate; the
  closeout; deleting or moving anything under ~/scratch; either primer; any model call;
  /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-fl7/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A count
  arrived at by eye is said to be so. J and every other process of another lane are
  named by pid, start time and kind only, in every file and in the report. What may be
  committed is settled by 2f(v) and step 4's two reads, and by nothing else in this
  brief.

FINAL REPORT FORMAT: plain sentences first: whether main holds the package, whether the
  rows are marked, whether the gate is green, and whether anything stopped. Then step
  0's items; step 1's lines (HEAD, its parent count, the --stat, B4 for each of the six
  rows, the fingerprint, what the hook did); item 0: the ruling files' and the brief
  file's sha256, bytes and lines, each note beside its row id and line, the record's
  forms as quoted and any difference, the two rendered headers, what the appends and
  the checks printed, R4's figures beside the box's, the check's result lines, its hand
  assertions named and its five controls, the plan's new sha256, bytes and lines, the
  commit, its staged names and its ledger commit; the gate: 3a's file whole and whether
  the read proved itself, the hold, what the launcher printed, the journal start line,
  the collection and summary lines, the wall time beside the band, ids, durations, the
  journal window, the facts for the accepting ruling; the evidence commit: both reads'
  hits and controls, each held-out file, the staged set, the commit and its ledger
  commit, the last fingerprint line. Then this session's own process id and start time,
  and every other claude process whose working directory is the repository, each with
  its pid, start time and state, or "none". Then findings and CC's own departures,
  numbered, anything in R1 to R5 or X1 to X3 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false, or the clock inside TIMING's bounds = STOP,
  nothing done. A refused fast-forward = STOP, nothing forced. B4 false = STOP before
  item 0, the fast-forward standing. A 2a mismatch, a refused render or append, or a
  failing, crashing or unproven check at 2f = STOP before the item-0 commit, the plan
  put back. The clock at the launch bound = STOP before step 3. A stop condition of 3d,
  or a control of step 4 reporting no hit = STOP before the evidence commit. An
  expectation mismatch (X1 to X3), a file held out at step 4 and a read that is unproven
  are reported and the run continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the closeout or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AV-FL7

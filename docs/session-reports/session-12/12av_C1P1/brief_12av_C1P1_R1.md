CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R907; not in the decision log, and not transcribed by this brief)
================================================================================

R907 is not transcribed here: this brief works on the branch, where the plan is not
changed. Below are two marker lines, each a whole line: the first begins "===== BEGIN" and
the second begins "===== END", and each names r907.txt. The lines between them, exclusive
of those two, are the byte content of r907.txt. Write the file by program from those
lines exactly: same characters, same line breaks, one trailing newline. Never retype it.
The architect's independent hash (R684(e)): r907.txt: sha256
e2361002f58f4645e86e2001c1bc75b574b0fdedafe24fb15561a466ddfb2175, 8133 bytes with its
line ends, 95 lines, one trailing newline. The ruling holds marker lines of its own
inside R907(b) and R907(c), each beginning with two spaces and five hyphens; they are
lines of the file, and neither of this section's two marker lines is the start of one of
them.

===== BEGIN r907.txt =====
RULING [evidence-engine 12av-R907] — the 12av-C1P1 report accepted; nothing merged; the
  PI's two rulings: R902(d)'s second control counts only a doubt about the fix or the
  test; INT-j12-9 and INT-i12-17 go back on the branch for a fresh review and the
  suite, INT-j12-10 to the slow lane; two errors of the architect's
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "1b 2b" and the 12av-C1P1 final report (item 0
  84a8cd9e73381c14283151184ad9144ac72d2d27; branch tip
  cc39cc9b13aa821fdf6801ca3f30b391113737bf). Not transcribed now: the brief below works
  on the branch, where the plan is not changed. Transcribe at the next item 0 on main
  by transcribe_ruling.py, in the block after R906's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-C1P1 final report, quoted; wrapped lines joined):
    "Item 0: 84a8cd9e73381c14283151184ad9144ac72d2d27, three files, pushed, level.";
    "With the three rows on: PACKAGE-CHECK PASS.";
    "After the six reverts: PASS again, and the branch's code is identical to main's.";
    "Evidence commit and branch tip: cc39cc9b13aa821fdf6801ca3f30b391113737bf, 13 files, STEP7-CHECK PASS.";
    "Main: checked out at 84a8cd9, level and clean.";
    "Fingerprint: "IDENTICAL — schema, every table, and the overall hash all match."";
    "All 127 are ABSTRACT_SCREENED_OUT, which the quality check never selects."
  READ (the architect's clone, origin main at 84a8cd9e73381c14283151184ad9144ac72d2d27
    and origin fast/12av-c1p1 at cc39cc9b13aa821fdf6801ca3f30b391113737bf): the branch
    thirteen commits on main's HEAD, six for the rows, six reverts and the evidence; no
    difference between the two on engine, tests, scripts, analysis and docs/inventory;
    12av_C1P1/brief_12av_C1P1.md on main byte-identical to the architect's copy; the
    plan's sha256 9391ee8bf026e166eee412e2ce737eaf67af9a08e497ff89584f06c411adcb0f;
    12av_C1P1/review_12av_c1p1.md on the branch, in which each of the three rows has a
    line that begins "Fix: yes", a line that begins
    "Test: yes, by reading, not by running." and a line that begins "Reservations: (1)";
    engine/acquisition/pdf_quality_check.py on main, whose selection reads
    "AND p.status NOT IN ('ABSTRACT_SCREENED_OUT', 'REJECTED', 'PDF_EXCLUDED')".
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry.

R907(a) — The 12av-C1P1 final report is accepted as committed: item 0 84a8cd9 (Block 304;
  r906.txt; the brief file), ledger 1f3b514; the branch fast/12av-c1p1 to cc39cc9,
  ledger acd7968. Nothing is merged and no row is marked. Three rows were fixed, each
  with tests that failed first; the program check passed; the review answered yes on
  every fix and every test and stated reservations on all three, and the brief's step
  5 took all three off; no suite was run. Its departures 1 to 6 are accepted. Two
  errors of the architect's, the first and second of session 12av: the brief's step 5
  gave the reviewer an open line for reservations and took a row off for anything
  written on it, which is wider than R902(d)'s words; and the wording the architect
  recommended for INT-j12-10, ruled in R906(c), named every paper with a PDF and no
  classification without the quality check's own selection having been read.
R907(b) — R902(d)'s second control: the PI's ruling, in his words quoted in STATUS, on
  decision 1 as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. As it ran: any remark sends the row slow.** Safest on paper, but on this evidence almost no Class 1 row will pass, so the admission has little effect.
  - **B. Only a reservation about the fix being right, or the test checking it, sends the row slow (recommended).** The reviewer answers two separate lines: doubts about this fix or test, and other observations. The first is applied mechanically. The second goes to you with the diff and becomes findings. The cost is that you read more remarks per package.
  - **C. Drop the mechanical filter; you decide on your reading alone.** Simplest, but it removes the one control that does not depend on your time.
  *Confidence: moderately high* on B. This loosens the control after it bit. I think that is justified because the filter that ran was wider than the words you approved, and no reservation said a fix was wrong.
  ----- END decision 1 as put -----
  In it "you" is the PI and "I" the architect. What is ruled: option B. In R902(d)'s
  second control, "with no reservation" is read as: the reviewer states no doubt that
  the fix addresses the row's problem and is right, and no doubt that the test checks
  it and failed before the fix. The reviewer gives such doubts on a line of their
  own, and that line is applied by program. Whatever else the reviewer notices (older
  behaviour, what the commits did not touch, cases not tested) is given on another
  line, sends no row to the slow lane, and goes to the PI with the row's diff as
  findings. This is the PI's reading of that control and changes no word of R902(d);
  it joins no list, and a brief that needs it cites this clause.
R907(c) — The three rows: the PI's ruling, in the same words, on decision 2 as put, each
  on one line:
  ----- BEGIN decision 2 as put -----
  - **A. All three go slow as they stand.** Nothing further tonight. Three working fixes are redone brief by brief.
  - **B. Restore two, send one slow (recommended).**
    - INT-j12-9 (a human PROCEED erased) and INT-i12-17 (marker-only text) go back on the branch. A fresh review runs in the form of 1B, with the reviewer kept out of the session-report folders this time. Then the suite runs and you get the diffs to read.
    - INT-j12-10 (the quality page) goes to the slow lane, because its design has to change.
  - **C. Restore all three.** The page fix would need rewriting inside an unattended session before the scope question below is settled.
  *Confidence: moderately high* on B. For INT-j12-9 the reviewer's one substantive remark is minor: the printed "Checked" count can exceed the rows stored when the new guard blocks a write. You would see that in the diff.
  ----- END decision 2 as put -----
  What is ruled: option B. INT-j12-9 and INT-i12-17 stay fast rows (FL1): their tests
  and fixes are put back on the branch as their fix commits have them, reviewed afresh
  in (b)'s form and run through the suite, by the brief below. INT-j12-10 needs slow
  handling and moves to the slow lane (FL1); its commits stay reverted. R906(c)'s
  statement of its minimum fix is not carried forward: which papers the page's new
  group holds is put to the PI on that row's own read, and the architect's present
  view, the papers the quality check itself selects, is not a ruling. The lane list of
  record is not edited; the move is recorded by this clause and by a dated note at the
  attended step. The fast rows are then 67 and the slow 136 as the lane list has them,
  or 66 and 137 with C38 counted slow (R901(d)), readings.
R907(d) — The report's findings 1 and 2 are readings and are carried to INT-j12-10's
  note: built as R906(c) worded it, the page would list 127 live papers, all
  ABSTRACT_SCREENED_OUT, and Export Final could not be switched on; and an AI_CHECKED
  paper with a NULL language or type has no route off the page. The live database was
  read once, read-only, for the first; that is accepted. The reviewer's own note that
  its search returned lines from 12av_C1READ/ is a reading: the next review is made on
  a copy of the tree that holds no session report.
R907(e) — Next, by the brief below, a resume of the package on its branch: this ruling
  written to r907.txt there, the two rows restored, the program check, the review, the
  suite, the evidence. Nothing is merged; the PI reads the diff of every row left on
  the branch and rules once (FL7, R902(d) control 1). The count for session 12av so
  far: no stop; two errors of the architect's ((a)); one gate, entered with nothing
  beside it (R905(b)); two rulings of the PI's on a package.
===== END r907.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-C1P1-R1] — a resume of the third fast package on its branch
  fast/12av-c1p1 (R907(c)): item 0 on the branch (r907.txt; this brief committed as
  pasted); INT-j12-9 and INT-i12-17 put back as their fix commits have them; the
  program check (FL4); a fresh review (FL6) with R902(d)'s second control as R907(b)
  reads it; one suite run (FL5); the evidence. INT-j12-10 stays off. Nothing is merged.
  STOP for the architect; the PI reads each row's diff and rules once (FL7).
PURPOSE: The first run fixed three rows and took all three off on a review form wider
  than the control it applied. This resume puts two of them back unchanged and
  measures them under the control as the PI reads it. Mixed: docs and restore commits
  on the branch; no new engine or test line is written; one pytest suite run and short
  pytest runs of the rows' own tests. No commit on main. No live write, no model call.
  No row is marked CLOSED or noted, and the lane list is not edited.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-C1P1, continuing. If this block as pasted does not end
  with the line STOP-12AV-C1P1-R1, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes commits on the existing branch fast/12av-c1p1 and its push to
  origin, with no force; and one transient systemd-run --user unit, gate-12av_c1p1_r1,
  launched by launch_gate.sh at step 5. main is not committed to, merged into, rebased
  or reset; the branch is not rebased or reset and no commit of it is rewritten.
  Touched, on the branch and no other: 12av_C1P1/ (new files only: r907.txt,
  brief_12av_C1P1_R1.md and step 6's evidence; no file already there is changed);
  engine/acquisition/pdf_quality_check.py and tests/test_pdf_quality_check.py
  (INT-j12-9); engine/parsers/parse_quality.py, engine/parsers/pdf_parser.py,
  tests/test_parse_quality.py and tests/test_parse_failures.py (INT-i12-17);
  docs/inventory/, where a restore puts it out of step. Also ~/scratch/12av-c1p1-r1/
  (new); the claude-config ledger; git push.
  STOP / DO NOT TOUCH (beyond the global list): engine/acquisition/pdf_quality_html.py
  and tests/test_pdf_quality_html.py (INT-j12-10 stays off: the first as main has it,
  the second absent); every other file under engine/, tests/, scripts/, analysis/ and
  review_specs/; the plan (not one line, on any branch); CLAUDE.md; the three rules
  files and every tool (run, never edited); the lane list and 12ap_RELANE/;
  12av_C1P1/'s fourteen committed files and every other evidence directory's files;
  data/ and review.db (no write, and no read of live); ~/scratch/12av-c1p1/ (read,
  never edited); the held files and the files listed beside them (not opened); every
  home folder and process of another lane; ollama.service (no model call). Both
  provider key names are set in the session's shell: no value is read, and every
  check, every pytest run, the reach program, the pin program, the inventory tool and
  the suite's unit are run with both removed from their environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). The steps this brief does not restate are 12av_C1P1/brief_12av_C1P1.md's
  (the first brief), named by their numbers there, with the deltas stated here; where
  the two disagree this brief governs. Read again from the rules file before step 0:
  R869(b), R902(d), R890(c) and R812(a). Readings the rules file does not hold, each
  from its ruling: R902(d)'s second control counts only a doubt about the fix or the
  test (R907(b)); its third control does not count a row's test files or the
  regenerated inventory (R906(d)); a scan before a commit reads what the commit adds
  (R891(a)); a file whose hit's whole token the record already holds is kept
  (R898(a)).

TIMING: issued at the PI's message stamp, Tuesday 2026-12-22 22:28 America/Los_Angeles
  (UTC-08:00), which is 06:28 UTC on Wednesday 2026-12-23; it is that stamp and not a
  reading of the box's clock. Valid outside the day's window (R812(a)). At step 0, inside
  a day's window or within 100 minutes before one opens: STOP, write nothing. The
  suite's unit must exit before the next opening: if step 5 cannot launch by 35 minutes
  before it, or if at any step the clock is within 20 minutes of an opening, check main
  out, leave the branch as it stands, and STOP with a report; main must be the tree
  checked out whenever a window is open. Every date and opening is read from date -u.

ROWS (task-only): two, in this order, each put back and nothing in it rewritten.
  INT-j12-9 — its test commit 247ee7c4f113258486b2b33ff22aebcb43a9efd6 and its fix commit
    1ee468cb2e5f06a4a135e00a3e6e082df499f9dc. Files:
    engine/acquisition/pdf_quality_check.py; tests/test_pdf_quality_check.py;
    docs/inventory/.
  INT-i12-17 — its test commit 9abe1b78bcbc11ff715670ac35050ea3fe291c77 and its fix
    commit cd659f9b248113b964899c8c3cdaf137fb5095e2. Files:
    engine/parsers/parse_quality.py; engine/parsers/pdf_parser.py;
    tests/test_parse_quality.py; tests/test_parse_failures.py; docs/inventory/.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12av-C1P1 final report, quoted; wrapped lines joined):
    "Evidence commit and branch tip: cc39cc9b13aa821fdf6801ca3f30b391113737bf, 13 files, STEP7-CHECK PASS.";
    "Ledger: acd7968f958cc997dc5ee9625f1f0bfc3e44b904. The hook wrote a row for each of the 13 branch commits, all committed together.";
    "Main: checked out at 84a8cd9, level and clean.";
    "4b: 2, 4 and 5 new ids all failed at the test commits and all passed at the fix commits."
  READ (the architect's clone, origin main at 84a8cd9e73381c14283151184ad9144ac72d2d27
    and origin fast/12av-c1p1 at cc39cc9b13aa821fdf6801ca3f30b391113737bf):
    R1. The branch is thirteen commits on main's HEAD. Its tip and main do not differ on
        engine, tests, scripts, analysis, review_specs or docs/inventory. 12av_C1P1/
        holds fourteen files on the branch and one, the first brief, on main; it holds
        no r907.txt and no brief_12av_C1P1_R1.md.
    R2. The blob ids the rows' files have at their fix commits: at 1ee468c,
        engine/acquisition/pdf_quality_check.py 0f32aa246110fb2ebe8ed13277144e31f0b46fa2
        and tests/test_pdf_quality_check.py 8a8d55c89c9ecea32ae5103da8f521b9bc711af5; at
        cd659f9, engine/parsers/parse_quality.py
        97234e4189b0a3267fd1fb6a31f14b8bfe2e019d, engine/parsers/pdf_parser.py
        1714101c112f2fbada9ecb8ea72b8e53a19a29d3, tests/test_parse_quality.py
        717fe1730f889f3a0c38862a44302b9d5e3f5d32 and tests/test_parse_failures.py
        65e4c2018aa9d7dab796dc8670a3542f9d0d3c0a. The two rows share no file but the two
        of docs/inventory/, and neither fix commit changes a file INT-j12-10's commits
        changed but those two.
    R3. The architect's dry run of item 0 on a copy of the branch's tip, the brief file a
        stand-in: r907.txt written from Section 1's text hashed to Section 1's value; O1
        on the two paths as A and O2 held through checklib.py at the pinned bytes, and
        O1 given a third path did not hold. NOT RUN: 1c(iii) and its control (the
        architect does not have the needle list or the brief file as pasted); the
        inventory tool; any test; steps 2 to 6.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. main is checked out at 84a8cd9e73381c14283151184ad9144ac72d2d27, clean and level
        with origin after a fetch, one worktree; fast/12av-c1p1 is at
        cc39cc9b13aa821fdf6801ca3f30b391113737bf here and on origin; each proved by git
        cat-file -e (R783(d)).
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); acd7968f958cc997dc5ee9625f1f0bfc3e44b904 is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its class.
    B3. The six files of R2 have R2's blob ids at the two fix commits.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
    B5. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
  INFERRED — expectation (report a mismatch, continue):
    X1. After each restore the inventory is out of step and the tool writes it again
        without a fault.
    X2. The program check passes with the two rows on, as it did with three.
    X3. The suite: every selected test passes but the one xfailed; against the
        12av-OPEN gate's ids none is gone, and the added ids are the seven of the two
        rows (two and five), all in the three test files ROWS names.

CONTRACT (steps, in order; evidence under ~/scratch/12av-c1p1-r1/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B5; ~/scratch/12av-c1p1-r1/ absent, then made. Then git switch fast/12av-c1p1.

  STEP 1 — Item 0, on the branch (one commit; no plan line; nothing on main).
    1a. 12av_C1P1/r907.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. 12av_C1P1/brief_12av_C1P1_R1.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AV-C1P1-R1 line, one trailing newline, written once by
        program; sha256, bytes and lines straight after, reported (R784(g)(v)).
    1c. The item-0 check, from the library (R890(c)): (i) O1, the staged set is exactly
        two, both as A: 12av_C1P1/r907.txt and 12av_C1P1/brief_12av_C1P1_R1.md; O2 over
        those two, ignored files not examined; (ii) by hand, r907.txt has Section 1's
        sha256 and the brief file 1b's; (iii) O8, the whole-components rule, with B4's
        needle list and no other needle, over the two files and the two paths as a path
        list; EXPECTED, to be measured: no hit; a hit whose whole token the files
        tracked at HEAD do not hold = STOP; (iv) negative controls on scratch copies: O1
        given a third path does not hold; (iii)'s read with one needle's own text
        planted reports a hit. One that does not fail = UNPROVEN = STOP.
    1d. <check> && <commit>, one line (R720(c)), after one dry run;
        docs(session-reports) scope (R751(e)); the message names the resume, R907 and
        the two files. A failing or crashing check = STOP, nothing committed (R705(d),
        R763(c)).

  STEP 2 — The restore, one commit a row, in ROWS' order. For each row: its engine and
    test files are taken from its fix commit by git checkout of those paths and no
    other; then engine.tools.inventory's check is run, and if it reports the tree out
    of step the inventory is written again by that tool (X1); then one commit whose
    message names the row, says it restores the test and the fix as the two commits
    have them, unchanged, and cites R907(c). Before each commit, by a check from the
    library: O1, the staged set is exactly the row's engine and test files and any
    file of docs/inventory/ the tool changed; O2; by hand, each staged engine and test
    file has R2's blob id. Then the row's new test ids, and every id of the test files
    it names, run once by pytest with --basetemp under ~/scratch/12av-c1p1-r1/
    (R703(j)): they pass. A blob that differs, a tool fault, or a test that does not
    pass = STOP before that commit, the working tree restored to the commit before and
    main checked out. No line of any engine or test file is written or edited by hand
    in this brief.

  STEP 3 — The program check (FL4): the first brief's step 4, whole, over the branch from
    its base 84a8cd9e73381c14283151184ad9144ac72d2d27 to its tip, with these deltas.
    The rows are ROWS' two. 4a: the paths that differ between base and tip are the
    rows' files, files under docs/inventory/ and files under 12av_C1P1/, and no other;
    engine/acquisition/pdf_quality_html.py has the base's blob id and
    tests/test_pdf_quality_html.py is absent. 4b: run at each row's test commit and
    fix commit as ROWS names them, checked out detached, and once more at the tip.
    4c(3): no def is in the tip's table alone. 4c(4): over the three engine files of
    the two rows. 4d and 4e as written. 4f: its four controls as written. The check's
    program may be 12av_C1P1/check_package_12av_c1p1.py copied to scratch and changed
    for these deltas, never edited in place; its diff against the committed one is
    printed whole and kept as evidence. A row that fails 4a, 4b, 4c(4), 4c(5) or 4d is
    taken off by git revert of its restore commit, the revert naming the row, and
    listed as to be listed slow; the check is then run once more, whole. A pin that
    moved, an unproven control, 4c failing whole, a revert that does not apply or a
    second failure = STOP before step 4, main checked out first.

  STEP 4 — The review (FL6) and R902(d)'s second control as R907(b) reads it.
    4a. The tree the reviewer reads: git archive of the branch's tip, the paths engine,
        tests, scripts, analysis and review_specs only, unpacked into
        ~/scratch/12av-c1p1-r1/review_tree/. It holds no docs/ and so no session report,
        no plan and no brief.
    4b. A second agent, started fresh by this session with no part of this session's
        reasoning and not the agent of the first review, is given one file and nothing
        else: ~/scratch/12av-c1p1-r1/review_input_r1.md, which holds: that it works in
        review_tree/ only and reads or searches nothing outside it; for each row on the
        branch in order, the row's id, its text from the plan with its dated notes, and
        the diffs of its test commit and its fix commit; then the form of the answer,
        between the markers below, as written. It does not hold the read-out, either
        brief, either ruling, the first review or any report.
        ----- BEGIN the form of the answer -----
        For each row, by its id, give five lines, each beginning with its label.
        Fix: yes, no or partly. Does the fix address the problem the row states? Give the line that shows it.
        Test: yes, no or partly. Does the test check that problem, and would it have failed before the fix? Give the line.
        Else: what else changed in those commits, or nothing.
        Doubts: none, or each doubt numbered. A doubt is a reason to think this fix does not address the row's problem, is wrong, or breaks something that worked before it; or a reason to think this test would not have failed before the fix or does not check the problem. Put nothing else on this line.
        Observations: none, or each numbered. Everything else you noticed: older behaviour the commits did not change, code they did not touch, cases the tests do not cover, things a later change should look at.
        ----- END the form of the answer -----
    4c. Its answer is saved whole, unedited, as review_12av_c1p1_r1.md. The control is
        applied to the agent's own words by a program and not by the session's
        judgement: a row stays on the branch only if its "Fix:" line begins yes, its
        "Test:" line begins yes and its "Doubts:" line is none. The "Else:" and
        "Observations:" lines take no row off. Any other row, and a row the answer
        lacks or gives without a label, is taken off by git revert of its restore
        commit, the revert naming the row and the control, and is listed as to be
        listed slow; step 3's check is then run once more, whole, a failure there =
        STOP, main checked out first. The session changes nothing else on the review's
        account; where it disagrees with the review it says so in the report.

  STEP 5 — The suite (FL5): the first brief's step 6, on the branch's tip as steps 3 and
    4 left it, with these deltas: evidence_dir ~/scratch/12av-c1p1-r1/suite_12av_c1p1_r1/;
    session_name 12av_c1p1_r1 (its home is the transient user unit gate-12av_c1p1_r1,
    no memory cap; never a CC background task); the launcher's stdout to
    ~/scratch/12av-c1p1-r1/suite_launcher_stdout_r1.txt; the same two reference files;
    X3 in place of X6. If no row is left on the branch, no suite is run and the report
    says so. A new failure blocks the merge, is reported with its id and the first
    lines of its failure, and is not fixed and not run again; the run continues to
    step 6 either way.

  STEP 6 — The evidence, one commit on the branch, then main checked out. Into 12av_C1P1/,
    new files only: package_12av_c1p1_r1.tsv (one line a row: id, test commit, fix
    commit, restore commit, files, the tests' ids, 4a to 4d each, the review's five
    lines; a row taken off with its reason and step); the check's program as run, its
    diff against the committed one and its output; the reach and pin outputs, under
    names that end _r1; diffs_12av_c1p1_r1.md, which holds for each row left on the
    branch its fix commit's diff and its test commit's diff, whole; the suite's
    nineteen files under suite_12av_c1p1_r1/ and the launcher's stdout;
    review_input_r1.md and review_12av_c1p1_r1.md; the program that applied the
    control. Before the commit every file to be staged is read by O8 as the first
    brief's step 7 says, with its negative control. The check: O1, the staged set is
    exactly the files this step names less any left out, every one as A; O2; O3 by
    files, the fourteen files 12av_C1P1/ held at cc39cc9 have that commit's blob ids;
    one negative control, O1 given one path more does not hold. <check> && <commit>,
    one line; docs(session-reports) scope. Then git push origin fast/12av-c1p1, no
    force; then git switch main; main is at B1's commit, level with origin and clean;
    the fingerprint compared, IDENTICAL, by the command
    12au_close/fingerprint_close.txt records. The ledger: the rows the hook wrote for
    this resume's commits are committed together in one ledger commit, staged names
    printed first, PROJECT_LEDGER.md alone staged, other lanes' rows it carries counted
    and named (R654(d)); push; level.

ACCEPTANCE GATES:
  G1. Steps 0 and 1: B1 to B5 held; item 0 committed on the branch through 1c in one
      chain, its two controls failed as planted; r907.txt at the architect's hash.
  G2. Step 2: each of the two rows restored in one commit, its engine and test files
      at R2's blob ids, its ids passing.
  G3. Step 3: the check held, or its failing row was taken off; the four controls
      failed as planted.
  G4. Step 4: the reviewer worked on a tree with no docs/; its answer saved whole;
      every row left on the branch has yes, yes and none on the "Doubts:" line, in
      the agent's own words.
  G5. Step 5: the suite ran once to an exit code on the branch as steps 3 and 4 left
      it, with X3 held or each new failure reported; or no row was left.
  G6. Step 6: the evidence committed on the branch, the branch pushed without force,
      main checked out at B1's commit, level and clean, fingerprint IDENTICAL.

OUT OF SCOPE: any commit on main; any plan line; transcribing R907; any merge, rebase or
  cherry-pick into main; marking any row CLOSED; any note on a row; any edit to the
  lane list; INT-j12-10 and every other row; any new or edited line in an engine or
  test file, the "Checked" count the first review remarked on included; a second suite
  run; a gate on main; a recount; any rules-file change; deleting or moving anything
  under ~/scratch; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-c1p1-r1/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails for a row is
  FL4's case and is handled as step 3 says; a check that crashes is a stop, and a
  corrected check runs only under a ruling (R705(d), R763(c)). A count arrived at by eye
  is said to be so. What may be committed at step 6 is settled by step 6's read and by
  nothing else in this brief.

FINAL REPORT FORMAT: plain sentences first: how many of the two rows are left on the
  branch, any taken off, at which step and why, whether the program check, the review
  and the suite each came out clean, and what the PI needs to rule. Then steps 0 to 2
  in short (the blocking items; item 0's commit, hashes, check lines and controls; each
  restore commit and its blob ids). Then step 3's result lines and controls, and the
  check program's diff in short. Then step 4: for each row its five lines quoted
  whole, the "Doubts:" and "Observations:" lines never summarised; and where the
  session disagrees with the review. Then step 5's collection and summary lines, its
  wall time as a reading, the ids added, each new failure. Then, for the PI's reading
  (R902(d), control 1), for each row left on the branch: its fix commit's diff whole,
  then its test commit's diff whole, each in a block of its own, the inventory files'
  hunks left out and said to be left out. Then the branch's tip, its commit count, the
  evidence commit, the ledger commit, main's HEAD and the fingerprint line. Then the
  time from step 0 to STOP, read from date -u. Then findings and CC's own departures,
  numbered, anything in R1 to R3 or X1 to X3 the box contradicts among them. Then
  STOP.

CONTRADICTION HANDLING: B1 to B5 false, or the clock inside TIMING's bounds = STOP as
  TIMING says. A 1a mismatch or a failing, crashing or unproven check at 1c = STOP
  before the item-0 commit. A blob that differs, a tool fault or a failing test at step
  2; a pin that moved, an unproven control, 4c failing whole, a revert that does not
  apply or a second failure of the program check = STOP before the next step, main
  checked out first. A row taken off at step 3 or step 4, a new failure in the suite
  and an expectation mismatch (X1 to X3) are reported and the run continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not merge, and do not mark any row. Await the PI's ruling
  in this session.
  STOP-12AV-C1P1-R1

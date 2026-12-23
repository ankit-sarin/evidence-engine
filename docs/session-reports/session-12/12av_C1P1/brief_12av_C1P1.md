CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R906; not in the decision log)
================================================================================

R906 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 304.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r906.txt. The lines between them, exclusive of
those two, are the byte content of r906.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r906.txt: sha256
89034665e83da06022e8aa4f00fb73bb180bf2919fc1bf7fed1c45ab0d2d8d36, 8464 bytes with its
line ends, 105 lines, one trailing newline. The ruling holds marker lines of its own
inside R906(b), R906(c) and R906(d), each beginning with two spaces and five hyphens;
they are lines of the file, and neither of this section's two marker lines is the start
of one of them.

===== BEGIN r906.txt =====
RULING [evidence-engine 12av-R906] — the 12av-C1READ report accepted; the PI's three
  rulings on the package: INT-j12-7 and INT-j12-8 to the slow lane with INT-i12-77; the
  quality review page lists unclassified papers and keeps Export Final off; R902(d)'s
  third control does not count tests or the inventory; next, the package of three
  Class 1 rows
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "as recommended" and the 12av-C1READ final report (item 0
  d5137101ce5cde82360736da114bde0d6ebb50f8; read-out
  b8feecda8049ed0a87d80ba8a279b4ba2acc3f90). Transcribe at item 0 of 12av-C1P1 by
  transcribe_ruling.py, in the block after R905's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-C1READ final report, quoted; wrapped lines joined):
    "Commit: d5137101ce5cde82360736da114bde0d6ebb50f8, pushed, level.";
    "Check: ITEM0-CHECK PASS.";
    "All five controls failed as planted.";
    "R3 beside the box: every figure is equal, the plan's sha256 bbcb6b87…cde8 included.";
    "Commit: b8feecda8049ed0a87d80ba8a279b4ba2acc3f90, pushed, level.";
    "Check: STEP3-CHECK PASS, and its control failed as planted.";
    "Fingerprint: "IDENTICAL — schema, every table, and the overall hash all match.""
  READ (the architect's clone at origin main b8feecda8049ed0a87d80ba8a279b4ba2acc3f90): its
    parent d5137101ce5cde82360736da114bde0d6ebb50f8, whose parent is
    b3bec7e316301d29483e74a904d3171512252e6b, a straight chain; the plan's sha256
    bbcb6b87efc65f0171ca63a8b846f4051dfb9062563b6e4c5763bbf730fbcde8, 4997787 bytes, 31331
    lines, last line "The decision log in this file ends at R905.";
    12av_C1READ/brief_12av_C1READ.md byte-identical to the architect's copy; the rules
    file holding "## R902(d)"; 12av_C1READ/12av_C1READ.md, sha256
    1c0b27a130a27386180377d49a66cb2061b43d8d7b8997cddfa33780c4872924, reading
    "by verdict (a row may have more than one): FITS 5, UNCLEAR 1", "by finding: STANDS 5",
    "by FL3 shape: FAILS-FIRST 5", "fix files with a REACHED def: 0",
    "**INT-j12-8's second half has no fix stated, and another row may own it.**",
    "**All four are no for all five rows**: every database is one the test makes under `tmp_path`, and every model call is stubbed."
    and "**It can be done inside the two defs.**".
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the three decisions (b), (c) and (d) carry.
  INFERRED — expectation: that each row's test fails at HEAD is the read-out's reading
    of the code; no test was run. The package measures it (FL3).

R906(a) — The 12av-C1READ final report is accepted as committed: item 0 d513710 (Block
  303; r905.txt; "A R902(d)" with its gloss and the regenerated rules file; the brief
  file), ledger 1883c9b; the read-out b8feecd (12av_C1READ.md, its table and its
  program), ledger 786bfaa. The commit of another lane's ledger rows in claude-config,
  0dbd739, is accepted as found (R663(b)). Its departures 1 and 2 are accepted; on 2,
  the saved outputs of the readers' reproducers were read and none was run. Its
  findings 1 to 4 and 8 are answered by (b) to (e). Its findings 5 to 7 are readings
  whose dispositions are written at the package's attended step, where row notes are
  made: one paper selected twice by _get_papers_to_check, renames over-counted by
  verify_downloads, and the reader's point on which papers verify_downloads registers.
R906(b) — The two verify_downloads rows: the PI's ruling, in his words quoted in STATUS,
  on decision 1 as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Both go to the slow lane, worked with INT-i12-77 (recommended).** The name form and the mismatch behaviour get decided once, on that row's own read. The package drops to three rows.
  - **B. INT-j12-7 stays, INT-j12-8 goes slow.** One more row is fixed now. An unattended session picks the file-name form, and the INT-i12-77 work may undo it.
  - **C. Both stay.** You would rule the name form and the mismatch behaviour now, without the INT-i12-77 read. The reviewer would likely answer "partly" on INT-j12-8, which sends it slow anyway.
  *Confidence: moderately high.* These are design choices, and the fast lane is for fixes with one obvious answer.
  ----- END decision 1 as put -----
  In it "you" is the PI. What is ruled: option A. INT-j12-7 and INT-j12-8 need slow
  handling and move to the slow lane (FL1); they are worked with INT-i12-77, whose
  Phase A in P5 reads the key joins (R596(c), R596(d)). Their packages are not changed
  by this ruling. The lane list of record is not edited; the move is recorded by this
  clause and by dated notes at the package's attended step. The fast rows are then 68
  and the slow 135 as the lane list has them, or 67 and 136 with C38 counted slow
  (R901(d)), readings.
R906(c) — The quality review page, INT-j12-10: the PI's ruling, in the same words, on
  decision 2 as put, each on one line:
  ----- BEGIN decision 2 as put -----
  - **A. List such papers and keep Export Final off while any exist (recommended).** This meets the row's wording and the loud-failure rule for human-gate pages (R601). A PDF that can never be classified then blocks export until someone replaces or removes it; a way to disposition it from the page waits for the operator app.
  - **B. List them, but do not block.** No dead end, but the row's "Export Final still enables" is not met, so the row stays open.
  - **C. List, block, and add a disposition control.** No dead end, but it is the full fix, in page script this machine cannot execute in a test.
  *Confidence: moderate.* Under A the fix would also cover the two further kinds of missing paper the read found, since the test asserts every paper with a PDF appears on the page.
  ----- END decision 2 as put -----
  What is ruled: option A. The row's minimum loud-failure fix (R601) is: the page
  states how many papers have a PDF and no AI classification that a person has not
  confirmed, lists them, counts every paper with a PDF in its Total, and keeps Export
  Final off while that number is above zero. No disposition is offered for such a
  paper from the page; that, with the full fix, stays a requirement note on J1. The
  architect's reading under it, not put to the PI: a paper whose stored language or
  content type is NULL has no classification, and a paper a person has confirmed is
  counted as confirmed whatever its classification.
R906(d) — R902(d)'s third control: the PI's ruling, in the same words, on decision 3 as
  put, each on one line:
  ----- BEGIN decision 3 as put -----
  - **A. No: the control applies to engine, script and analysis code (recommended).** The fast lane itself requires the test, and the inventory is regenerated mechanically.
  - **B. Yes.** Every Class 1 row then goes slow and the admission has no effect.
  *Confidence: high.*
  ----- END decision 3 as put -----
  What is ruled: option A. In R902(d)'s third control, "the files the row names" is
  read against the fix's files under engine/, scripts/ and analysis/ and any other
  file that is neither a test nor a document: a row's test files under tests/ and the
  regenerated files of docs/inventory/ are not counted. This is the PI's reading of
  that control and changes no word of R902(d); it joins no list, and a brief that
  needs it cites this clause.
R906(e) — The package, the first that holds Class 1 rows: three rows, INT-j12-9,
  INT-j12-10 and INT-i12-17, by the brief below (FL1 to FL9, R902(d)). The architect's
  calls in it, made without a ruling: INT-j12-9's fix guards the selection and the
  update, both in the file it names; a confirmed paper whose PDF is later replaced is
  then no longer checked again, which is carried as a note to the verify_downloads
  work; INT-i12-17's fix stays inside compute_metrics and parse_pdf; in the four
  engine files whose module level the reach program marks REACHED, a working line at
  module level takes its row off the branch; the review is made before the suite, so
  that a row R902(d)'s second control sends to the slow lane is off the branch the
  suite runs on. The PI reads the diff of every row left on the branch before his
  package ruling (R902(d), control 1). The count for session 12av so far: no stop; no
  error of the architect's; one gate, entered with nothing beside it (R905(b)); one
  ruling of the PI's on a package.
===== END r906.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-C1P1] — the third fast package and the first that holds Class 1
  rows (R869(b), FL1 to FL9; R902(d)), the three rows of R906(e): INT-j12-9, INT-j12-10
  and INT-i12-17. On main: item 0 (R906 as Block 304; r906.txt; this brief committed as
  pasted). Then on a branch, unattended: for each row a test that fails, committed, then
  its fix (FL3); the program check (FL4); an independent review (FL6) and R902(d)'s
  second control; one suite run (FL5); the evidence. Nothing is merged. STOP for the
  architect; the PI reads each row's diff and rules once (FL7).
PURPOSE: Fix three Class 1 rows in engine code Run 7 cannot reach: a human PROCEED erased
  by the next quality-check run; papers missing from the quality review page; a
  marker-only parsed text that passes the parse gate. Code: one docs commit on main;
  test, fix and docs commits on a branch; one pytest suite run and short pytest runs of
  the rows' own tests. No live write, no migration of live, no model call. No row is
  marked CLOSED or noted, and the lane list is not edited.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-OPEN and 12av-C1READ, continuing. If this block as
  pasted does not end with the line STOP-12AV-C1P1, it arrived cut off: write nothing
  and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one branch, fast/12av-c1p1, made from the item-0 commit and
  pushed to origin under that name; and one transient systemd-run --user unit,
  gate-12av_c1p1, launched by launch_gate.sh at step 6. main is not merged into, rebased
  or reset.
  Touched, on main: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 304 appended by the tool;
  nothing else); 12av_C1READ/ (one new file, r906.txt); a new directory 12av_C1P1/
  (brief_12av_C1P1.md). On the branch, each row's files as ROWS lists them and no other:
  engine/acquisition/pdf_quality_check.py; engine/acquisition/pdf_quality_html.py;
  engine/parsers/parse_quality.py; engine/parsers/pdf_parser.py;
  tests/test_pdf_quality_check.py and tests/test_pdf_quality_html.py (both new);
  tests/test_parse_quality.py; tests/test_parse_failures.py; docs/inventory/, where a
  fix puts it out of step; 12av_C1P1/ (the evidence of step 7). Also
  ~/scratch/12av-c1p1/ (new); the claude-config ledger; git push.
  STOP / DO NOT TOUCH (beyond the global list): every file under engine/ but the four
  named, and every file under scripts/, analysis/ and review_specs/;
  engine/acquisition/verify_downloads.py and engine/acquisition/pdf_quality_import.py
  among them; every test file ROWS does not name; tests/conftest.py; the plan but for
  item 0's block; CLAUDE.md; the three rules files and every tool (run, never edited);
  the lane list, 12ap_RELANE/ and 12av_C1READ/'s committed files (read and run, never
  edited); every earlier evidence directory's files; data/ and review.db (no write, and
  no read of live by a test of this package); the held files and the files listed
  beside them (not opened); every home folder and process of another lane;
  ollama.service (no model call: every model call a test reaches is stubbed). Both
  provider key names are set in the session's shell: no value is read, and every
  check, every pytest run, the reach program, the pin program, the inventory tool and
  the suite's unit are run with both removed from their environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). This brief is written in full for its own steps; its form is
  12au_TA1/brief_12au_TA1.md's, with the deltas it states. Read from the rules file
  before step 0, whole: R869(b), R869(d), R902(d), R890(c), R812(a), R725(b) and
  R601. Read 12av_C1READ/12av_C1READ.md whole before step 3. Where this brief disagrees
  with a tool or the record, the tool and the record govern and the difference is a
  finding. Readings the rules file does not hold, each from its ruling: R902(d)'s third
  control does not count a row's test files or the regenerated inventory (R906(d)); a
  package's inventory regeneration rides in the commit that causes the drift (R902(a));
  a scan before a commit reads what the commit adds (R891(a)); a file whose hit's whole
  token the record already holds is kept (R898(a)). The session runs no gate on main:
  the 12av-OPEN gate was green on this engine tree, and FL5's suite and FL7's gate
  follow. That is this brief's own term and states no rule.

TIMING: issued at the PI's message stamp, Tuesday 2026-12-22 21:56 America/Los_Angeles
  (UTC-08:00), which is 05:56 UTC on Wednesday 2026-12-23; it is that stamp and not a
  reading of the box's clock. Valid outside the day's window (R812(a)). At step 0, inside
  a day's window or within 150 minutes before one opens: STOP, write nothing. No commit
  is made on main within 15 minutes of an opening. The suite's unit must exit before the
  next opening: if step 6 cannot launch by 35 minutes before it, or if at any step the
  clock is within 20 minutes of an opening, check main out, leave the branch as it
  stands, and STOP with a report; main must be the tree checked out whenever a window is
  open. Every date and opening is read from date -u. The block's transcribed date is the
  item-0 commit's UTC date; its made date is the ruling's own, 2026-12-23.

ROWS (task-only; the package, in this order; each row's files are the only ones its
  commits may change; what each test asserts and what each fix must hold is the
  contract, and how it is written is CC's). For all three: the fix changes working
  lines only inside the defs named; in pdf_quality_check.py, parse_quality.py and
  pdf_parser.py no working line is added, changed or removed at module level (no new
  import, constant, pattern or def there), because the reach program marks their
  module level REACHED; every database a test opens is one it makes under tmp_path;
  every model call is stubbed; no existing assert statement is removed or weakened.
  INT-j12-9 — a human PROCEED is erased by the next quality-check run. Tests first, in
    a new file tests/test_pdf_quality_check.py: (1) a paper at HUMAN_CONFIRMED with a
    PDF on disk: after run_quality_check, the model call stubbed, its status is
    HUMAN_CONFIRMED and no call was made for it; (2) a paper selected for checking
    whose status becomes HUMAN_CONFIRMED while the run is under way (the stub sets
    it): after the run its status is HUMAN_CONFIRMED. X2. Fix, one commit, in
    engine/acquisition/pdf_quality_check.py alone, inside _get_papers_to_check and
    run_quality_check: HUMAN_CONFIRMED is left out of the selection, and the update
    that writes AI_CHECKED does not overwrite it. No new status list is written out
    where the file's status authority supplies one. Files:
    engine/acquisition/pdf_quality_check.py; tests/test_pdf_quality_check.py;
    docs/inventory/.
  INT-j12-10 — papers on no section of the quality review page; the minimum
    loud-failure fix as R906(c) rules it. Tests first, in a new file
    tests/test_pdf_quality_html.py, reading the HTML generate_quality_html writes to
    a path under tmp_path (the module's data root patched, or an output path passed):
    (1) a paper with a PDF and no AI classification, not confirmed by a person, is
    named on the page by id and title, in a stated group of its own with its count;
    (2) the same for a paper stored AI_CHECKED whose language is NULL; (3) the
    page's Total equals the number of papers with a PDF in the test's database,
    those two and a paper at HUMAN_CONFIRMED with no classification included, the
    last counted as confirmed; (4) the page's script text keeps the Export Final
    button disabled while the count of (1)'s group is above zero, read as text, no
    JavaScript being run here. X3. Fix, one commit, in
    engine/acquisition/pdf_quality_html.py alone: as R906(c) states it; the
    command's printed summary gives the same count. No control that gives such a
    paper a disposition is added, and no other behaviour of the page changes. A new
    function at this file's module level is allowed, its module level not being
    REACHED; the four-status literal tests/test_corpus_authority.py forbids is not
    written. Files: engine/acquisition/pdf_quality_html.py;
    tests/test_pdf_quality_html.py; docs/inventory/.
  INT-i12-17 — a marker-only parsed text passes the parse gate. Tests first, added to
    the two existing files: in tests/test_parse_quality.py, assess on a text that is
    only a page marker gives the empty-text verdict; in tests/test_parse_failures.py,
    parse_pdf on a blank PDF, through the real parse_with_vision with its model call
    stubbed to return an empty string and the OCR tier stubbed, raises ParseFailed
    with the cascade-empty code and stores no text. X4. Fix, one commit, in
    engine/parsers/parse_quality.py inside compute_metrics and
    engine/parsers/pdf_parser.py inside parse_pdf, and nowhere else in either: a text
    that holds only page markers and separators is empty for the gate and unusable
    for the cascade. _audit_for_attempt is not changed. The tests that fake a parser
    with a blank string are not changed. Files: engine/parsers/parse_quality.py;
    engine/parsers/pdf_parser.py; tests/test_parse_quality.py;
    tests/test_parse_failures.py; docs/inventory/.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12av-C1READ final report, quoted; wrapped lines joined):
    "Commit: b8feecda8049ed0a87d80ba8a279b4ba2acc3f90, pushed, level.";
    "Fingerprint: "IDENTICAL — schema, every table, and the overall hash all match.""
  READ (the architect's clone of origin main at b8feecda8049ed0a87d80ba8a279b4ba2acc3f90):
    R1. The plan: sha256 bbcb6b87efc65f0171ca63a8b846f4051dfb9062563b6e4c5763bbf730fbcde8,
        4997787 bytes, 31331 lines, last line "The decision log in this file ends at R905.",
        last block 303. In it 303 lines begin "**Block ", 260 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 218 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once.
    R2. 12av_C1READ/ holds four files and no r906.txt; there is no 12av_C1P1/; origin
        has the branches fast/12at-wb1 and fast/12au-ta1 and no fast/12av-c1p1.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-23 and
        the brief file a stand-in: r906.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 304 (R906): +116" and
        --check-plan
        "Block 304 (R906): byte-identical True; generated 15016 B, plan 15016 B"; the plan
        then had 31447 lines and 5012803 bytes, the whole file with its line ends, sha256
        9391ee8bf026e166eee412e2ce737eaf67af9a08e497ff89584f06c411adcb0f (it holds the
        date), and ended "The decision log in this file ends at R906."; git diff --numstat
        read 116 and 0 for the plan. Every term of 1d was run on it through checklib.py
        at the pinned bytes and held: O1 on the three paths; O2; O4's append, 15016 B and
        116 newlines; O5, 303 to 304, 260 to 261, 37 to 37, 5 to 5, 218 to 218 and 1 to
        1; O3 over fifty-five files. Three of 1d(vi)'s four controls did not hold, as
        planted. NOT RUN: (v) and its control; the architect does not have the needle
        list or the brief file as pasted. Readings; the box's figures govern.
    R4. 12av_C1READ/rows_12av_c1read.tsv is
        0dc8af2007570ef0d044a80285a796314f648610f92c7f61dce09c27a29abe50;
        12av_C1READ/12av_C1READ.md
        1c0b27a130a27386180377d49a66cb2061b43d8d7b8997cddfa33780c4872924;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12au_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f;
        12av_open/gate_12av_open/collected_ids.txt
        ceb024ffbe2488d0a2d7d41398a76b35d8d4208e4f4bb2abe22e676c72b13c66, 3828 lines;
        12av_open/gate_12av_open/durations_12av_open.txt
        f70a1d48acde68f52d636440d5b2d48e163311fad7f9eb3c53d738247b65bcd7.
    R5. The read-out, read by the architect in its sections (1) to (8): for each of
        the three rows "STANDS", "FITS" and "FAILS-FIRST";
        "fix files with a REACHED def: 0";
        "The module level of four of the five engine files is REACHED by all three seeds (`pdf_quality_html.py`'s is not)."
        ; for INT-j12-9
        "Fixing the selection alone leaves a gap: a PROCEED imported while a check is running is still overwritten, because the papers are read once at the start."
        ; for INT-i12-17 "**It can be done inside the two defs.**"; and, of the suite,
        "**None of the nine changed defs is patched by name in `tests/`.**" The
        architect read no engine file for this brief: the defs and lines are the
        read-out's, which are CC's readings; no test was run for them.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. main is checked out at b8feecda8049ed0a87d80ba8a279b4ba2acc3f90, proved by git
        cat-file -e (R783(d)), clean and level with origin after a fetch, one worktree;
        the plan at R1's values; no branch fast/12av-c1p1 here or on origin.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 786bfaa4957c7c73ef6cc26ec5be5a34aafc0141 is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its class.
    B3. The six files of R4 have R4's hashes.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
    B5. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's.
    X2. INT-j12-9's two tests fail at the base, each on the line the read-out quotes
        for it or on the update that follows.
    X3. INT-j12-10's four tests fail at the base.
    X4. INT-i12-17's two tests fail at the base.
    X5. The inventory goes out of step at a fix that moves a line it records, and the
        tool writes it again without a fault.
    X6. The suite: every selected test passes but the one xfailed; against the
        12av-OPEN gate's ids none is gone, and every added id is in a test file ROWS
        names.

CONTRACT (steps, in order; evidence under ~/scratch/12av-c1p1/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B5; 12av_C1P1/ and ~/scratch/12av-c1p1/ absent, the second then made.

  STEP 1 — Item 0, on main (one evidence-engine commit, one ledger commit).
    1a. 12av_C1READ/r906.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12av-c1p1/block304.json: tag R906; transcribed = the commit's UTC date;
        item "item 0 of the 12av-C1P1 brief"; made_by PI; made_date 2026-12-23; session
        12av; sentence form model, followed "12av-C1P1 brief"; prev_ends R905; and the
        three values between the markers, each without the eight leading spaces, on one
        line:
        ----- BEGIN 304 beside -----
        r906.txt and the brief file it orders
        ----- END 304 beside -----
        ----- BEGIN 304 report -----
        the PI's words "as recommended" and the 12av-C1READ final report (item 0 `d5137101ce5cde82360736da114bde0d6ebb50f8`; read-out `b8feecda8049ed0a87d80ba8a279b4ba2acc3f90`)
        ----- END 304 report -----
        ----- BEGIN 304 report_short -----
        the PI's words "as recommended" and the 12av-C1READ final report (item 0 d513710; read-out b8feecd)
        ----- END 304 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed.
    1c. 12av_C1P1/brief_12av_C1P1.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AV-C1P1 line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1d. The item-0 check, from the library (R890(c)), its per-commit values from its
        arguments or the files it checks (R742(b)). Item 0 appends one block to the plan
        and adds two files; it removes nothing.
        (i) O1: the staged set is exactly three: M the plan; A 12av_C1READ/r906.txt; A
            12av_C1P1/brief_12av_C1P1.md. O2 over those three: nothing else, ignored
            files not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 304 and R906; the last line is
            "The decision log in this file ends at R906."; --check-plan prints
            "byte-identical True" and exits 0; the numstat is read into the evidence
            (R772(c)).
        (iii) By hand: r906.txt has Section 1's sha256 and the brief file 1c's.
        (iv) O3, by files and never by a directory that gains a file (12av_C1READ/ gains
            one): the three rules files, 12aa_SETUP/rules_glosses.json, and every file
            docs/session-reports/tools/, 12av_C1READ/, 12av_open/ and 12ap_RELANE/ hold
            at HEAD, the list taken from git ls-tree at HEAD, have HEAD's blob ids;
            ignored files not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds: the appended bytes, r906.txt, the brief file, and the
            three paths as a path list. EXPECTED, to be measured: no hit. By hand, for a
            hit: its whole token is sought as a fixed string in the files tracked at
            HEAD; a token the record holds is a reading; one it does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (v)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
        The report lists the hand assertions of (ii), (iii) and (v) as hand-written.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 2f848a82d2974a661238dd251e4d6a258ce0efbe's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)).

  STEP 3 — The rows, on the branch. git switch -c fast/12av-c1p1 from the 1e commit. The
    rows in ROWS' order. (This brief has no step 2.)
    3a. For each row: read its text in the plan and its section of the read-out, and
        the lines of the engine files it names; then a test commit, whose message names
        the row and says what the tests assert; the row's test ids run once at that
        commit, by pytest with --basetemp under ~/scratch/12av-c1p1/ (R703(j)), and they
        fail on the row's finding, the first lines of each failure kept; then one fix
        commit, whose message names the row and says what changed (FL3); the same ids
        run once at that commit, and they pass, with every id the row's existing test
        files held before.
    3b. The inventory (R902(a), X5): after a row's fix is written and before its fix
        commit, engine.tools.inventory's check is run; if it reports the tree out of
        step, the inventory is written again by that tool and its files ride in that
        fix commit. If the tool faults, the fault is reported, nothing of
        docs/inventory/ is committed for that row, and the run continues.
    3c. A row whose tests cannot be made to fail on its finding is left alone: its test
        commit, if made, is taken off by git revert, and the row is reported with what
        was tried (FL3). A row whose fix cannot be made inside its files and defs, or
        within ROWS' terms, is left untouched the same way and reported with the line
        that shows why; it is not fixed another way.
    3d. A test of another file that a fix turns red because it pinned what the fix
        changes is not edited: the row is left untouched as 3c says, and the test is
        reported with its id (the files are ROWS' only). Nothing but a row's test ids
        and the ids of the test files it names is run by pytest before step 6, and no
        run is made without --basetemp under scratch.
    3e. A departure from the read-out's fix files, defs or reading of a test is listed
        with the row and the reason.

  STEP 4 — The program check (FL4), written from the library where an operation applies;
    its text and its output are evidence. Over the branch from the 1e commit, the base,
    to its tip:
    4a. Files (R902(d) control 3, as R906(d) reads it): every path the branch changes is
        a file ROWS names for a row or a file under docs/inventory/; each row's commits
        change only that row's files; nothing under scripts/, analysis/, review_specs/
        or data/ changes, and under engine/ only the four files named. Another path =
        the check fails for the row whose commit changed it.
    4b. Fails first, passes after: for each row, its test ids at its test commit and at
        its fix commit, each commit checked out detached in this checkout and its ids
        run once more with --basetemp under scratch: at the test commit every new id
        fails, at the fix commit every one passes. The branch's tip is checked out
        again after. Otherwise the check fails for that row.
    4c. Reach: 12ap_RELANE/reach_12ap_relane.py run at the base and at the tip, as its
        own usage says, into scratch. (1) Every def in both tables has the same verdict
        columns, the line-number columns a reading. (2) No def is in the base's table
        alone. (3) A def in the tip's table alone lies in
        engine/acquisition/pdf_quality_html.py and is not REACHED. (4) For each of the
        four engine files, its diff from base to tip read through checklib.py's
        read_diff: every added line and every removed line that is a working line
        (not blank, not a comment, not inside a docstring, by the syntax tree of its
        side) lies inside a def its side's table gives as not REACHED on every seed,
        or, in pdf_quality_html.py alone, at a module level that table gives as not
        REACHED. (5) No line of (4) lies inside a class statement. A line that fails
        (4) or (5) = the check fails for the row whose commit changed it, the line
        printed; (1), (2) or (3) false = the check fails whole, the lines printed.
    4d. Assertions kept: for tests/test_parse_quality.py and
        tests/test_parse_failures.py, every assert statement at the base, read from the
        syntax tree with line numbers left out and counted with its repeats, is at the
        tip. One missing = the check fails for INT-i12-17, the statement printed.
    4e. The pin: 12l_U04/pin_tuples.py with both arguments at the tip, byte-equal to
        12au_close/pin_tuples_close.json. Not equal = STOP, the branch left as it
        stands; nothing is taken off to reach a match.
    4f. Negative controls on scratch copies, never on the branch: a changed-path list
        with engine/acquisition/verify_downloads.py added makes 4a fail; a reach table
        with one verdict changed makes 4c(1) fail; a scratch copy of
        engine/parsers/parse_quality.py at the tip with one assignment added at module
        level makes 4c(4) fail; a copy of tests/test_parse_failures.py at the tip with
        one assert statement taken out makes 4d fail. One that does not fail =
        UNPROVEN = STOP before step 5.
    A row that fails 4a, 4b, 4c(4), 4c(5) or 4d is taken off the branch by git revert
    of its commits, the newest first, each revert naming the row, and is listed in the
    report as to be listed slow (FL4, R902(d)); the check is then run once more,
    whole. A revert that does not apply cleanly, 4c failing whole, or a second failure
    = STOP before step 5, main checked out first. The lane list is not edited.

  STEP 5 — The review (FL6) and R902(d)'s second control. A second agent, started fresh
    by this session with no part of this session's reasoning, is given one file and
    nothing else: ~/scratch/12av-c1p1/review_input.md, which holds, for each row on the
    branch in order, the row's id, its text from the plan with its dated notes, and the
    diffs of its test commit and its fix commit; for INT-j12-10 one passage more, the
    lines of R906(c) from "What is ruled" to its end, as r906.txt has them; then the
    form of the answer. It does not hold the read-out, this brief or any report. The
    agent may read the repository at the branch's tip. For each row by name it gives
    four lines, each beginning with its label: "Fix:" yes, no or partly, does the fix
    address the problem the row states, with the line that shows it; "Test:" yes, no
    or partly, does the test check it and would it have failed before the fix, with
    the line; "Else:" what else changed in those commits, or nothing; "Reservations:"
    none, or each one stated. Its answer is saved whole, unedited, as
    review_12av_c1p1.md. The second control is applied to the agent's own words by a
    program and not by the session's judgement: a row stays on the branch only if its
    "Fix:" line begins yes, its "Test:" line begins yes and its "Reservations:" line
    is none. Any other row is taken off by git revert of its commits, the newest
    first, each revert naming the row and the control, and is listed as to be listed
    slow; step 4's check is then run once more, whole, a failure there = STOP, main
    checked out first. An answer that lacks a row or a label = that row is taken off
    the same way. The session changes nothing else on the review's account; where it
    disagrees with the review it says so in the report. The diffs of a row taken off
    stay in review_input.md.

  STEP 6 — The suite (FL5): one full run on the branch's tip, the tip checked out and the
    tree clean. If no row is left on the branch, no suite is run and the report says
    so. launch_gate.sh from the repository root: evidence_dir
    ~/scratch/12av-c1p1/suite_12av_c1p1/, session_name 12av_c1p1 (its home is the
    transient user unit gate-12av_c1p1, no memory cap; never a CC background task),
    ref_ids docs/session-reports/session-12/12av_open/gate_12av_open/collected_ids.txt,
    ref_durations
    docs/session-reports/session-12/12av_open/gate_12av_open/durations_12av_open.txt, no
    selection; what the launcher prints by redirect to
    ~/scratch/12av-c1p1/suite_launcher_stdout.txt. One wait on gate_rc.txt, one waiting
    process, its pid reported (R702(b), R704(e)). This run is FL5's and is not a member
    of the gate series: its wall time is a reading, set against no band, and R805(f)'s
    hold is not taken. After the exit: the unit's start line in the user journal; the
    Ollama journal between launch and exit, a load or a generate there reported as a
    finding; the nineteen files by name. Compared test by test with main's last green
    gate, 12av_open/gate_12av_open/: X6. Any test that failed or errored, an id gone,
    an added id outside the test files ROWS names for a row on the branch, or an exit
    code other than 0 is a new failure: it blocks the merge (FL5), is reported with its
    id and the first lines of its failure, and is not fixed and not run again. The run
    continues to step 7 either way.

  STEP 7 — The evidence, one commit on the branch, then main checked out. Into 12av_C1P1/:
    package_12av_c1p1.tsv (one line a row: id, test commit, fix commit, files, the
    tests' ids, 4a, 4b, 4c and 4d each, the review's four lines; a row left untouched
    or taken off with its reason and the step that took it off); the check's program
    and its output; the reach and pin outputs; the first lines of each row's failures
    at its test commit; diffs_12av_c1p1.md, which holds for each row left on the
    branch its test commit's diff and its fix commit's diff, whole; the suite's
    nineteen files under suite_12av_c1p1/ and the launcher's stdout; review_input.md
    and review_12av_c1p1.md. Before the commit every file to be staged is read by O8,
    the whole-components rule, with B4's needle list and no other needle; a file with
    a hit whose whole token the record does not hold is left out, unedited, and
    reported by name and hash; negative control, the same read over a scratch copy of
    one of them with one needle's own text planted must report a hit, else UNPROVEN =
    STOP. The check: O1, the staged set is exactly the files this step names less any
    left out, every one as A; O2; one negative control, O1 given one path more does
    not hold. <check> && <commit>, one line; docs(session-reports) scope (R751(e)).
    Then git push -u origin fast/12av-c1p1; then git switch main; main is level with
    origin and clean; the fingerprint compared, IDENTICAL, by the command
    12au_close/fingerprint_close.txt records. The ledger: the rows the hook wrote for
    this session's commits after item 0's, if it wrote any, are committed together in
    one ledger commit, staged names printed first, PROJECT_LEDGER.md alone staged;
    push; level; what the hook did for branch commits is said plainly.

ACCEPTANCE GATES:
  G1. Steps 0 and 1: B1 to B5 held; item 0 committed through 1d in one chain, its four
      controls failed as planted.
  G2. Step 3: each of the three rows has a test commit whose new ids failed on its
      finding and a fix commit at which they pass, or is reported as left untouched
      with its reason.
  G3. Step 4: 4a to 4e each held or its failing row was taken off; the four controls of
      4f failed as planted.
  G4. Step 5: the review's answer saved whole; every row left on the branch has yes,
      yes and none in the agent's own words.
  G5. Step 6: the suite ran once to an exit code on the branch as steps 4 and 5 left
      it, with X6 held or each new failure reported; or no row was left.
  G6. Step 7: the evidence committed on the branch, the branch pushed, main checked out,
      level and clean, fingerprint IDENTICAL.

OUT OF SCOPE: any merge, rebase or cherry-pick into main; marking any row CLOSED; any
  note on a row; any edit to the lane list; INT-j12-7, INT-j12-8, INT-i12-77 and every
  other row; the read-out's findings 5 to 7 (a paper selected twice, renames
  over-counted, which papers verify_downloads registers) and _audit_for_attempt, each
  left as it stands even where a fix passes beside it; any disposition control on the
  quality review page; any change under scripts/, analysis/ or review_specs/; a second
  suite run; a gate on main; a recount; any rules-file change; deleting or moving
  anything under ~/scratch; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-c1p1/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails for a row is
  FL4's case and is handled as step 4 says; a check that crashes is a stop, and a
  corrected check runs only under a ruling (R705(d), R763(c)). A count arrived at by eye
  is said to be so. What may be committed at step 7 is settled by step 7's read and by
  nothing else in this brief. ROWS, and steps 3 to 6, are this package's only.

FINAL REPORT FORMAT: plain sentences first: how many of the three rows are fixed on the
  branch, how many were left or taken off, at which step and why, whether the program
  check, the review and the suite each came out clean, and what the PI needs to rule.
  Then steps 0 and 1 in short (the blocking items; item 0's commit, hashes, check lines
  and controls). Then the package table, one line a row, with each test's assertion in
  words and the first line of its failure before the fix. Then step 4's result lines
  and its controls; step 5's four lines for each row, quoted, and where the session
  disagrees with the review; step 6's collection and summary lines, its wall time as a
  reading, the ids added, each new failure. Then, for the PI's reading (R902(d),
  control 1), for each row left on the branch: its fix commit's diff whole, then its
  test commit's diff whole, each in a block of its own. Then the branch's tip, its
  commit count, the evidence commit, the ledger commit, main's HEAD and the fingerprint
  line. Then the time the session took from step 0 to STOP, read from date -u. Then
  findings and CC's own departures, numbered, anything in R1 to R5 or X1 to X6 the box
  contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or the clock inside TIMING's bounds = STOP as
  TIMING says. A 1a mismatch, a refused render or append, or a failing, crashing or
  unproven check at 1d = STOP before the item-0 commit. A pin that moved (4e), an
  unproven control (4f), 4c failing whole, a revert that does not apply or a second
  failure of the program check = STOP before the next step, main checked out first. A
  row left untouched, a row taken off at step 4 or step 5, a new failure in the suite
  and an expectation mismatch (X1 to X6) are reported and the run continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not merge, and do not mark any row. Await the PI's ruling
  in this session.
  STOP-12AV-C1P1

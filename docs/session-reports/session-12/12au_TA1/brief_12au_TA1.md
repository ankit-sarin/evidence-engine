CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R901; not in the decision log)
================================================================================

R901 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 299.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r901.txt. The lines between them, exclusive of
those two, are the byte content of r901.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r901.txt: sha256
b7e42d2e25b868ae9cbf66b56da83c153d97cb7ce2c72a789463c1146ef4c73f, 7524 bytes with its
line ends, 87 lines, one trailing newline. The ruling holds marker lines of its own
inside R901(b), each beginning with two spaces and five hyphens; they are lines of the
file, and neither of this section's two marker lines is the start of one of them.

===== BEGIN r901.txt =====
RULING [evidence-engine 12au-R901] — the 12au-TAREAD report accepted; the second fast
  package fixed at four rows, HK-12C by retirement, INT-m12-5, INT-p12-1 and INT-ad12-3;
  C38 to the slow lane; B12 and INT-m12-3 left out; the package by the brief below
STATUS: PI ruling, 2026-12-22 UTC, session 12au, on architect recommendation, on the PI's
  words "1 A 2 A 3 A 4 A" and the 12au-TAREAD final report (item 0
  4798d456f608c4317fc9ec6c7c134e8df4ec4ada; read-out
  e42138542c9fe46e1cb1425466e684ee23c859e6). Transcribe at item 0 of 12au-TA1 by
  transcribe_ruling.py, in the block after R900's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12au-TAREAD final report, quoted; wrapped lines joined):
    "Nothing stopped, and G1 to G4 are met.";
    "Commit: 4798d456f608c4317fc9ec6c7c134e8df4ec4ada, staging the plan, 12au_open/r900.txt and 12au_TAREAD/brief_12au_TAREAD.md.";
    "Ledger: b7caf99d92487aefc7a06f01f17abad2cc7001a2, no other lane's rows.";
    "Commit: e42138542c9fe46e1cb1425466e684ee23c859e6, staging 12au_TAREAD.md, rows_12au_taread.tsv and taread_12au.py. Pushed, level.";
    "Ledger: 4c85a178bb7a003d799b4da57745fb4489056aa1, no other lane's rows."
  READ (the architect's clone at origin main e42138542c9fe46e1cb1425466e684ee23c859e6): its
    parent 4798d456f608c4317fc9ec6c7c134e8df4ec4ada, whose parent is
    118f3c9847a610352916a9736a9bfa915fd99788, a straight chain;
    12au_TAREAD/brief_12au_TAREAD.md and 12au_open/r900.txt byte-identical to the
    architect's copies; 12au_TAREAD/12au_TAREAD.md, whole, reading
    "by verdict: FITS 7", "by FL3 shape: FAILS-FIRST 6, PIN 1" and
    "fix files with a REACHED def: 0".
  INFERRED (the read-out's own words): which places and fix files belong to a row, the
    FL3 shape and FL2's facts are CC's judgement from reading; no test was run. The
    package's program check measures each (FL4).
  READ (the PI's messages of this architect session): his words quoted in STATUS.

R901(a) — The 12au-TAREAD final report is accepted as committed: item 0 4798d45 (Block
  298; r900.txt; the brief file), ledger b7caf99; the read-out e421385 (12au_TAREAD.md,
  its table and its program), ledger 4c85a17. Its findings are readings, taken up in (c)
  and (d). Its departures 1 to 4 are accepted; on 1, a program that prints figures is not
  a check of R705(d)'s kind, and its one crash while being written is a reading.
R901(b) — The PI's rulings, in his words quoted in STATUS: A on each of the four. As put,
  each on one line:
  ----- BEGIN the four decisions as put -----
  **1. C38 (five untested facts about migration 022).** Its fix is new tests that would pass at once, and the fast-lane rule says such a row is left alone.
  - **A. Move it to the slow lane, with the migration session.** It gets done where migrations 023 and 024 are worked on anyway. It costs nothing now.
  - **B. Admit it as a "pin" with a different proof,** where each new test must fail on a deliberately broken scratch copy. This changes how the fast-lane rule reads, so it needs your approval of new rule wording.
  I recommend A. *Confidence: moderately high.*
  **2. B12 (a test fixture's status list omits one status).** The row's own text says this copy belongs to another item, "F15", which I could not place in the plan's row tables. No current test is affected, and the cloud arms are off.
  - **A. Leave it out,** with a dated note, until its owner is read.
  - **B. Fix it in this package.** It is a small change, but it acts on a row that says it is someone else's.
  I recommend A. *Confidence: moderately high.*
  **3. INT-m12-3 (a test fixture copies the live database by file copy).** The only test that uses the fixture needs a model loaded, which a fast package may not do, so the package could change the fixture but never exercise it. The row is also wrong that this happens nightly; the nightly skips that test.
  - **A. Leave it out,** for a slow-lane session that runs the model-loading tests. The row gets a correcting note.
  - **B. Fix it now, unexercised.** This is quicker, but the row would be marked closed on a change nothing ran.
  I recommend A. *Confidence: high.*
  **4. HK-12C (two old evaluation scripts that cannot be imported).** They have been broken since the run-manifest work, and removing the bad import alone is not enough: the missing name is used on five more lines.
  - **A. Retire both scripts.** Nothing has been able to run them for months. It removes six test ids, and git keeps the files' history.
  - **B. Repair them.** This keeps them available, but the read could not establish that they work once they import, so the row might close on scripts that still fail when run.
  I recommend A. *Confidence: moderate.* It depends on whether you expect to rerun those two experiments.
  ----- END the four decisions as put -----
  In it "I" is the architect and "you" is the PI.
R901(c) — The second fast package (R869(b)) is four rows, all Class 3 in P7: HK-12C,
  INT-m12-5, INT-p12-1 and INT-ad12-3. HK-12C is fixed by retiring
  analysis/eval/run_local_ab.py and analysis/eval/smoke_regression01.py (decision 4), in
  the form of the record's last retirement, 30b7f16ed676cbd204ac3a3dc11b1551e89484cf
  (R31; R47, a retired file's generated test cases retire with it, named in the
  report); its two retention-ledger rows are written at the item 0 of FL7's attended
  step, the plan not being changed on a branch.
  The architect's calls, made without a ruling and stated to the PI beside the
  decisions: INT-ad12-3 stays fast, its fix made in tests/test_background.py alone, and
  engine/utils/background.py is not changed; INT-p12-1 stays fast, a temporary copy of
  the live database that a test migrates being that test's own and no migration in
  FL2's sense; INT-m12-5's test covers what the row names, the files under scripts/ and
  every row not marked retired, and the document's claim to list every file is
  corrected in words; the four empty directories under data/ that the read-out lists are
  not removed by the package, their removal a step of its own with the PI's ruling
  (R658(c)), with HK-ROOTDB's. No Class 1 row is in the package (FL8, R900(d)).
R901(d) — The three rows left out stay OPEN, and the lane list of record is not edited.
  C38 moves to the slow lane (FL1; FL3: its tests cannot be made to fail) and rides with
  P6's migration session (R543); decision 1. B12 is left as it is until its owner is
  read; decision 2. INT-m12-3 waits for a slow-lane session that runs the live tier;
  decision 3. Their dated notes are written at the item 0 of FL7's attended step, with
  the package's: for C38 its move and the read-out's finding that
  test_T2_022_preserves_paper_events_rows_and_triggers would pass with the triggers
  gone, which opens no row; for B12 that it was read and left; for INT-m12-3 that the
  nightly deselects its test, so no copy is made every night; for INT-ad12-3 that four
  tests and four directories are its extent. No row is moved, marked, closed or noted
  by this ruling.
R901(e) — The package runs in session 12au by the brief below, on a branch, unattended,
  after the day's window; nothing is merged, and the PI rules once on its report (FL7).
  FL8's question is put to him with that report (R900(d)). The 2026-12-22 nightly is
  read by the script at the session's closeout (R885(c)). The count for session 12au so
  far: no stop; one error of the architect's (R900(d)); no row moved. This ruling states
  no standing rule and changes none.
===== END r901.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12au-TA1] — the second fast package (R869(b), FL1 to FL9), the four
  rows of R901(c): HK-12C, INT-m12-5, INT-p12-1 and INT-ad12-3. On main: item 0 (R901 as
  Block 299; r901.txt; this brief committed as pasted). Then on a branch, unattended: for
  each row a test that fails, committed, then its fix (FL3); the program check (FL4); one
  suite run (FL5); an independent review (FL6); the evidence. Nothing is merged. STOP for
  the architect; the PI rules once (FL7).
PURPOSE: Fix four Class 3 rows in test code, two retired analysis scripts and one
  document, and give the fast lane's first measure of FL3's test-before-fix. Mixed: one
  docs commit on main; test, fix and docs commits on a branch; one pytest suite run and
  short pytest runs of the rows' own tests. No working line of engine/, scripts/ or
  review_specs/ changes. No live write, no migration of live, no model call. No row is
  marked CLOSED or noted, and the lane list is not edited.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12au-OPEN and 12au-TAREAD, continuing. If this block as
  pasted does not end with the line STOP-12AU-TA1, it arrived cut off: write nothing and
  say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one branch, fast/12au-ta1, made from the item-0 commit and pushed
  to origin under that name; one transient systemd-run --user unit, gate-12au_ta1,
  launched by launch_gate.sh at step 5; and git rm of two tracked files on that branch,
  analysis/eval/run_local_ab.py and analysis/eval/smoke_regression01.py (R901(c)). main
  is not merged into, rebased or reset.
  Touched, on main: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 299 appended by the tool;
  nothing else); 12au_TAREAD/ (one new file, r901.txt); a new directory 12au_TA1/
  (brief_12au_TA1.md). On the branch, each row's files as ROWS lists them and no other:
  the two retired scripts; tests/test_review_paths.py; tests/test_codebook_staleness.py;
  tests/test_codebook_provenance.py; tests/test_background.py; the rows' new test files
  under tests/; docs/architecture/modules.md; docs/inventory/, if step 3e regenerates
  it; 12au_TA1/ (the evidence of step 7). Also ~/scratch/12au-ta1/ (new); the
  claude-config ledger; git push.
  STOP / DO NOT TOUCH (beyond the global list): every file under engine/, scripts/ and
  review_specs/, and every file under analysis/ but the two retired; every test file
  ROWS does not name; tests/conftest.py; the plan but for item 0's block; CLAUDE.md; the
  three rules files and every tool (run, never edited); the lane list, 12ap_RELANE/ and
  12au_TAREAD/'s committed files (read and run, never edited); every earlier evidence
  directory's files; data/ and review.db (no write; the four empty directories the
  read-out lists are not removed); the held files and the files listed beside them (not
  opened); every home folder and process of another lane; ollama.service (no model
  call). Both provider key names are set in the session's shell: no value is read, and
  every check, every pytest run, the reach program, the pin program and the suite's unit
  are run with both removed from their environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). This brief is written in full for its own steps. Read from the rules file
  before step 0, whole: R869(b), R869(d), R890(c) and R812(a). Read
  12au_TAREAD/12au_TAREAD.md whole before step 3. Where this brief disagrees with a tool
  or the record, the tool and the record govern and the difference is a finding.
  Readings the rules file does not hold, each from its ruling: a retired file's
  generated test cases retire with it, named in the report (R47); a scan before a commit
  reads what the commit adds (R891(a)); a file whose hit's whole token the record
  already holds is kept (R898(a)). The session runs no gate on main: the 12au-OPEN gate
  was green on this engine tree, and FL5's suite and FL7's gate follow. That is this
  brief's own term and states no rule.

TIMING: issued at the PI's message stamp, Monday 2026-12-21 23:10 America/Los_Angeles
  (UTC-08:00), which is 07:10 UTC on Tuesday 2026-12-22; it is that stamp and not a
  reading of the box's clock. Valid outside the day's window (R812(a)). At step 0, inside
  a day's window or within 150 minutes before one opens: STOP, write nothing. No commit
  is made on main within 15 minutes of an opening. The suite's unit must exit before the
  next opening: if step 5 cannot launch by 35 minutes before it, or if at any step the
  clock is within 20 minutes of an opening, check main out, leave the branch as it
  stands, and STOP with a report; main must be the tree checked out whenever a window is
  open. Every date and opening is read from date -u. The block's transcribed date is the
  item-0 commit's UTC date; its made date is the ruling's own, 2026-12-22.

ROWS (task-only; the package, in this order; each row's files are the only ones its
  commits may change; what each test asserts is the contract, and how it is written is
  CC's):
  HK-12C — retire analysis/eval/run_local_ab.py and analysis/eval/smoke_regression01.py.
    Test first, in a new file under tests/: every name a .py file under analysis/
    imports from engine, analysis or scripts is defined by the module it names, read
    from syntax trees and importing nothing. X2. If at HEAD it fails on a file other
    than the two, its scope is narrowed to analysis/eval/ and the other files are
    reported; if it still fails on another file, the row is left untouched and reported.
    Fix, one commit, in the form of 30b7f16ed676cbd204ac3a3dc11b1551e89484cf, whose
    message and diff are read first: git rm of the two files; in
    tests/test_review_paths.py their two list entries out, a dated comment in their
    place and the list's count comment brought to what the list then holds; in
    docs/architecture/modules.md their entries marked retired as that commit marked
    its own. Six generated ids retire with them (R47): those of
    tests/test_review_paths.py that end "[analysis/eval/run_local_ab.py]" or
    "[analysis/eval/smoke_regression01.py]". A test other than those six that names
    either file or pins the list's length is reported before the fix; if the fix would
    have to change another test file, the row is left untouched and reported. No
    retention-ledger row is written here (R901(c)). Files: the two scripts;
    tests/test_review_paths.py; the new test file; docs/architecture/modules.md.
  INT-m12-5 — the module list against the tree. Test first, in a new file under tests/:
    every file under scripts/ has a row or a heading in docs/architecture/modules.md;
    and every row or heading there that names a file and is not marked retired names a
    file that exists. X3. Fix, one commit, in docs/architecture/modules.md alone: an
    entry for each script that lacks one; the rows that name missing files corrected;
    and the sentence that begins "Complete inventory of every Python file" replaced by
    words that say what the document holds and that docs/inventory/ is the generated
    record. The new words are quoted in the report. Files: the new test file;
    docs/architecture/modules.md.
  INT-p12-1 — fewer full copies of the live database per run. Test first, in
    tests/test_codebook_staleness.py or a new file under tests/: read from the two
    files' syntax trees, no fixture of per-test scope makes a whole copy of the live
    review.db. Fix, one commit, in the two files alone: each file makes at most one
    whole copy of live per run. Every assert statement the two files hold at the base
    is kept (4d). Nothing is written beside live or anywhere under data/; live is
    opened read-only if it is opened; the engine's auto_backup is not called on live.
    If the assertions cannot all be kept with fewer copies, the row is left untouched
    and reported. Files: tests/test_codebook_staleness.py;
    tests/test_codebook_provenance.py; the new test file, if one is made.
  INT-ad12-3 — the suite's write into the real data/ tree. Test first, in
    tests/test_background.py: in each of the four tests the read-out's section (3)
    names, the log path in the tmux command lies under tmp_path. A test that only looks
    for a new directory under data/ would pass before the fix and is not the test. Fix,
    one commit, in that file alone: the data root the function reads is patched to a
    path under tmp_path in each of the four. Every assert statement the file holds at
    the base is kept (4d). engine/utils/background.py is not changed. Run before its
    fix, the test calls mkdir on four directories that already exist, as every gate
    does; that is not a write of this brief's. Files: tests/test_background.py.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12au-TAREAD final report, quoted; wrapped lines joined):
    "Commit: e42138542c9fe46e1cb1425466e684ee23c859e6, staging 12au_TAREAD.md, rows_12au_taread.tsv and taread_12au.py. Pushed, level.";
    "Ledger: 4c85a178bb7a003d799b4da57745fb4489056aa1, no other lane's rows."
  READ (the architect's clone of origin main at e42138542c9fe46e1cb1425466e684ee23c859e6):
    R1. The plan: sha256 01e41dfd82a7ec125ad3aa5cc122a8cc4981fa6d4260adf1753cdfcd180bc695,
        4887599 bytes, 30632 lines, last line "The decision log in this file ends at R900.",
        last block 298. In it 298 lines begin "**Block ", 255 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 218 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once.
    R2. 12au_TAREAD/ holds four files and no r901.txt; there is no 12au_TA1/.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-22 and
        the brief file a stand-in: r901.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 299 (R901): +98" and
        --check-plan
        "Block 299 (R901): byte-identical True; generated 13827 B, plan 13827 B"; the plan
        then had 30730 lines and 4901426 bytes, the whole file with its line ends, sha256
        c0c0d2a216037cf4ab6af0130dab1d3b62a7820c93483133820b76ded00feaed (it holds the
        date), and ended "The decision log in this file ends at R901."; git diff --numstat
        read 98 and 0 for the plan. Every term of 1d was run on it through checklib.py at
        the pinned bytes and held: O1 on the three paths; O2; O4's append, 13827 B and 98
        newlines; O5, 298 to 299, 255 to 256, 37 to 37, 5 to 5, 218 to 218 and 1 to 1;
        O3 over fifty-four files. Three of 1d(vi)'s four controls did not hold, as
        planted. NOT RUN: (v) and its control; the architect does not have the needle
        list. Readings; the box's figures govern.
    R4. 12au_TAREAD/rows_12au_taread.tsv is
        f16b268119e24813f745eaa23fcff41e07670b1f311e9492011ff413c99239c6;
        12au_TAREAD/12au_TAREAD.md
        d8250fb9293c92d8e2aaa22387f391f4bc2061a458ecf1ae4d9949d9555b82b3;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12at_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f;
        12au_open/gate_12au_open/collected_ids.txt
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50, 3829 lines, six
        of them the ids HK-12C names. Outside docs/plan/ and docs/session-reports/, the
        tree names the two scripts in themselves, in tests/test_review_paths.py, in the
        two files of docs/inventory/ and, for run_local_ab, in a docstring of
        analysis/eval/prime01.py, which is not changed.
    R5. The read-out, read whole: for HK-12C
        "names imported from the tree 15, not defined there ['engine.agents.extractor.MODEL']"
        for one script and the same with 14 for the other; for INT-m12-5
        "scripts/: files 16, without a row or heading 8" and two rows, at its lines 495
        and 522, that name test files that do not exist; for INT-p12-1
        "calls 3; live review.db 134361088 B"; for INT-ad12-3 four tests that reach the
        write. These are CC's readings of 12au-TAREAD; no test was run for them.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. main is checked out at e42138542c9fe46e1cb1425466e684ee23c859e6, proved by git
        cat-file -e (R783(d)), clean and level with origin after a fetch, one worktree;
        the plan at R1's values; no branch fast/12au-ta1 here or on origin.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 4c85a178bb7a003d799b4da57745fb4489056aa1 is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its class.
    B3. The five files of R4 have R4's hashes.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
    B5. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's.
    X2. HK-12C's test fails at the base on the two scripts and on no other file.
    X3. INT-m12-5's test, written after HK-12C's fix, fails on eight scripts and on the
        two rows R5 names.
    X4. The inventory check reports the tree out of step after the retirement, and the
        tool writes it again without a fault.
    X5. The suite: every selected test passes but the one xfailed; against the
        12au-OPEN gate's ids, the six ids HK-12C names are gone and every added id is in
        a test file ROWS names.

CONTRACT (steps, in order; evidence under ~/scratch/12au-ta1/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B5; 12au_TA1/ and ~/scratch/12au-ta1/ absent, the second then made.

  STEP 1 — Item 0, on main (one evidence-engine commit, one ledger commit).
    1a. 12au_TAREAD/r901.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12au-ta1/block299.json: tag R901; transcribed = the commit's UTC date;
        item "item 0 of the 12au-TA1 brief"; made_by PI; made_date 2026-12-22; session
        12au; sentence form model, followed "12au-TA1 brief"; prev_ends R900; and the
        three values between the markers, each without the eight leading spaces, on one
        line:
        ----- BEGIN 299 beside -----
        r901.txt and the brief file it orders
        ----- END 299 beside -----
        ----- BEGIN 299 report -----
        the PI's words "1 A 2 A 3 A 4 A" and the 12au-TAREAD final report (item 0 `4798d456f608c4317fc9ec6c7c134e8df4ec4ada`; read-out `e42138542c9fe46e1cb1425466e684ee23c859e6`)
        ----- END 299 report -----
        ----- BEGIN 299 report_short -----
        the PI's words "1 A 2 A 3 A 4 A" and the 12au-TAREAD final report (item 0 4798d45; read-out e421385)
        ----- END 299 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed.
    1c. 12au_TA1/brief_12au_TA1.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AU-TA1 line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1d. The item-0 check, from the library (R890(c)), its per-commit values from its
        arguments or the files it checks (R742(b)).
        (i) O1: the staged set is exactly three: M the plan; A 12au_TAREAD/r901.txt; A
            12au_TA1/brief_12au_TA1.md. O2 over those three: nothing else, ignored files
            not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 299 and R901; the last line is
            "The decision log in this file ends at R901."; --check-plan prints
            "byte-identical True" and exits 0; the numstat is read into the evidence
            (R772(c)).
        (iii) By hand: r901.txt has Section 1's sha256 and the brief file 1c's.
        (iv) O3, by files and never by a directory that gains a file (12au_TAREAD/ gains
            one): the three rules files, and every file docs/session-reports/tools/,
            12au_TAREAD/, 12au_open/ and 12ap_RELANE/ hold at HEAD, the list taken from
            git ls-tree at HEAD, have HEAD's blob ids; ignored files not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds: the appended bytes, r901.txt, the brief file, and the
            three paths as a path list. EXPECTED, to be measured: no hit. By hand, for a
            hit: its whole token is sought as a fixed string in the files tracked at
            HEAD; a token the record holds is a reading; one it does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (v)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 4798d456f608c4317fc9ec6c7c134e8df4ec4ada's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)).

  STEP 3 — The rows, on the branch. git switch -c fast/12au-ta1 from the 1e commit. The
    rows in ROWS' order. (This brief has no step 2.)
    3a. For each row: read its text in the plan and its section of the read-out; then a
        test commit, whose message names the row and says what the test asserts; the
        row's test ids run once at that commit, by pytest with --basetemp under
        ~/scratch/12au-ta1/ (R703(j)), and they fail on the row's finding, the first
        lines of the failure kept; then one fix commit, whose message names the row and
        says what changed (FL3); the same ids run once at that commit, and they pass.
    3b. A row whose test cannot be made to fail on its finding is left alone: its test
        commit, if made, is taken off by git revert, and the row is reported with what
        was tried (FL3). A row whose fix cannot be made inside its files, or within
        ROWS' terms, is left untouched the same way and reported with the line that
        shows why.
    3c. Nothing but a row's test ids is run by pytest before step 5, and no run is made
        without --basetemp under scratch.
    3d. A departure from the read-out's fix files or from its reading of a test is
        listed with the row and the reason.
    3e. The inventory: engine.tools.inventory's check run once after the last row (X4).
        If it reports the tree out of step, the inventory is written again by that tool
        and committed in one commit of its own that names the package and no row; if
        the tool faults, the fault is reported, nothing of docs/inventory/ is committed,
        and step 5 still runs.

  STEP 4 — The program check (FL4), written from the library where an operation applies;
    its text and its output are evidence. Over the branch from the 1e commit, the base,
    to its tip:
    4a. Files: every path the branch changes is a file ROWS names or a file under
        docs/inventory/; nothing under engine/, scripts/, review_specs/ or data/ changes,
        and under analysis/ only the two retired files, both deleted. Each row's commits
        change only that row's files; the inventory commit changes only docs/inventory/.
        Another path = the check fails for the row whose commit changed it.
    4b. Fails first, passes after: for each row, its test ids at its test commit and at
        its fix commit, each commit checked out detached in this checkout and its ids
        run once more with --basetemp under scratch: at the test commit at least one
        fails, at the fix commit every one passes. The branch's tip is checked out
        again after. Otherwise the check fails for that row.
    4c. Reach: 12ap_RELANE/reach_12ap_relane.py run at the base and at the tip, as its
        own usage says, into scratch. Every def in both tables has the same verdict
        columns, the line-number columns a reading; every def in the base's table alone
        lies in one of the two retired files and is not REACHED there; no def is in the
        tip's table alone. Otherwise the check fails, and the lines that differ are
        printed.
    4d. Assertions kept: for every test file that exists at the base and is changed,
        every assert statement at the base, read from the syntax tree with line numbers
        left out and counted with its repeats, is at the tip. One missing = the check
        fails for the row whose commit removed it, the statement printed.
    4e. The pin: 12l_U04/pin_tuples.py with both arguments at the tip, byte-equal to
        12at_close/pin_tuples_close.json. Not equal = STOP, the branch left as it
        stands; nothing is taken off to reach a match.
    4f. Negative controls on scratch copies, never on the branch: a changed-path list
        with one path under engine/ added makes 4a fail; a reach table with one verdict
        changed makes 4c fail; a copy of tests/test_background.py at the tip with one
        assert statement taken out makes 4d fail. One that does not fail = UNPROVEN =
        STOP before step 5.
    A row that fails 4a, 4b or 4d is taken off the branch by git revert of its commits,
    the newest first, each revert naming the row, and is listed in the report as to be
    listed slow (FL4); the check is then run once more, whole. A revert that does not
    apply cleanly, or a second failure = STOP before step 5, main checked out first.
    The lane list is not edited.

  STEP 5 — The suite (FL5): one full run on the branch's tip, the tip checked out and the
    tree clean. launch_gate.sh from the repository root: evidence_dir
    ~/scratch/12au-ta1/suite_12au_ta1/, session_name 12au_ta1 (its home is the transient
    user unit gate-12au_ta1, no memory cap; never a CC background task), ref_ids
    docs/session-reports/session-12/12au_open/gate_12au_open/collected_ids.txt,
    ref_durations
    docs/session-reports/session-12/12au_open/gate_12au_open/durations_12au_open.txt, no
    selection; what the launcher prints by redirect to
    ~/scratch/12au-ta1/suite_launcher_stdout.txt. One wait on gate_rc.txt, one waiting
    process, its pid reported (R702(b), R704(e)). This run is FL5's and is not a member
    of the gate series: its wall time is a reading, set against no band, and R805(f)'s
    hold is not taken. After the exit: the unit's start line in the user journal; the
    Ollama journal between launch and exit, a load or a generate there reported as a
    finding; the nineteen files by name. Compared test by test with main's last green
    gate, 12au_open/gate_12au_open/: X5. Any test that failed or errored, an id gone
    that is not one of HK-12C's six, an added id outside the test files ROWS names, or
    an exit code other than 0 is a new failure: it blocks the merge (FL5), is reported
    with its id and the first lines of its failure, and is not fixed and not run again.
    If a row was taken off at step 4, the ids its commits added or removed are expected
    as the branch then stands, and the report says so. The run continues to step 6
    either way.

  STEP 6 — The review (FL6). A second agent, started fresh by this session with no part
    of this session's reasoning, is given one file and nothing else:
    ~/scratch/12au-ta1/review_input.md, which holds, for each row on the branch in
    order, the row's id, its text from the plan with its dated notes, and the diffs of
    its test commit and its fix commit; for HK-12C one line more, that the PI ruled the
    two scripts retired (R901(c)); then the inventory commit's --stat. It does not hold
    the read-out, this brief or any report. The agent may read the repository at the
    branch's tip. It answers, for each row by name: does the fix address the problem
    the row states (yes, no or partly, with the line that shows it); does the test
    check it, and would the test have failed before the fix (yes, no or partly, with
    the line); did anything else change in those commits. Its answer is saved whole,
    unedited, as review_12au_ta1.md. The session changes nothing on the review's
    account; where it disagrees with the review it says so in the report.

  STEP 7 — The evidence, one commit on the branch, then main checked out. Into 12au_TA1/:
    package_12au_ta1.tsv (one line a row: id, test commit, fix commit, files, the test's
    ids, 4a, 4b and 4d each, the review's three answers; a row left untouched or taken
    off with its reason); the check's program and its output; the reach and pin outputs;
    the first lines of each row's failure at its test commit; the suite's nineteen files
    under suite_12au_ta1/ and the launcher's stdout; review_input.md and
    review_12au_ta1.md. Before the commit every file to be staged is read by O8, the
    whole-components rule, with B4's needle list and no other needle; a file with a hit
    whose whole token the record does not hold is left out, unedited, and reported by
    name and hash; negative control, the same read over a scratch copy of one of them
    with one needle's own text planted must report a hit, else UNPROVEN = STOP. The
    check: O1, the staged set is exactly the files this step names less any left out,
    every one as A; O2; one negative control, O1 given one path more does not hold.
    <check> && <commit>, one line; docs(session-reports) scope (R751(e)). Then git push
    -u origin fast/12au-ta1; then git switch main; main is level with origin and clean;
    the fingerprint compared, IDENTICAL, by the command 12at_close/fingerprint_close.txt
    records. The ledger: the rows the hook wrote for this session's commits after item
    0's, if it wrote any, are committed together in one ledger commit, staged names
    printed first, PROJECT_LEDGER.md alone staged; push; level; what the hook did for
    branch commits is said plainly.

ACCEPTANCE GATES:
  G1. Steps 0 and 1: B1 to B5 held; item 0 committed through 1d in one chain, its four
      controls failed as planted.
  G2. Step 3: each of the four rows has a test commit that failed on its finding and a
      fix commit at which its ids pass, or is reported as left untouched with its
      reason.
  G3. Step 4: 4a to 4e each held or its failing row was taken off; the three controls of
      4f failed as planted.
  G4. Step 5: the suite ran once to an exit code, with X5 held or each new failure
      reported.
  G5. Step 6: the review's answer saved whole, covering every row on the branch by name.
  G6. Step 7: the evidence committed on the branch, the branch pushed, main checked out,
      level and clean, fingerprint IDENTICAL.

OUT OF SCOPE: any merge, rebase or cherry-pick into main; marking any row CLOSED; any
  note on a row; any retention-ledger row; any edit to the lane list; C38, B12,
  INT-m12-3 and every other row; any change under engine/, scripts/ or review_specs/;
  removing anything under data/; a second suite run; a gate on main; a recount; any
  rules-file change; deleting or moving anything under ~/scratch; either primer; any
  model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12au-ta1/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails for a row is FL4's
  case and is handled as step 4 says; a check that crashes is a stop, and a corrected
  check runs only under a ruling (R705(d), R763(c)). A count arrived at by eye is said to
  be so. What may be committed at step 7 is settled by step 7's read and by nothing else
  in this brief. ROWS, and steps 3 to 6, are this package's only.

FINAL REPORT FORMAT: plain sentences first: how many of the four rows are fixed on the
  branch, how many were left or taken off and why, whether the program check, the suite
  and the review each came out clean, and what the PI needs to rule. Then steps 0 and 1
  in short (the blocking items; item 0's commit, hashes, check lines and controls). Then
  the package table, one line a row, with each test's assertion in words and the first
  line of its failure before the fix. Then step 4's result lines and its controls; step
  5's collection and summary lines, its wall time as a reading, the ids gone and added,
  each new failure; step 6's answers in short, and each place the review says no or
  partly, quoted; where the session disagrees with the review. Then the branch's tip,
  its commit count, the evidence commit, the ledger commit, main's HEAD and the
  fingerprint line. Then the time the session took from step 0 to STOP, read from date
  -u. Then findings and CC's own departures, numbered, anything in R1 to R5 or X1 to X5
  the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or the clock inside TIMING's bounds = STOP as
  TIMING says. A 1a mismatch, a refused render or append, or a failing, crashing or
  unproven check at 1d = STOP before the item-0 commit. A pin that moved (4e), an
  unproven control (4f), a revert that does not apply or a second failure of the
  program check = STOP before step 5, main checked out first. A row left untouched, a
  row that fails 4a, 4b or 4d, a new failure in the suite, a review answer of no or
  partly, and an expectation mismatch (X1 to X5) are reported and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not merge, and do not mark any row. Await the PI's ruling
  in this session.
  STOP-12AU-TA1

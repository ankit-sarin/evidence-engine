CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R902; not in the decision log)
================================================================================

R902 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 300.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r902.txt. The lines between them, exclusive of
those two, are the byte content of r902.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r902.txt: sha256
419a212beb09e4a6c60d849e37da240532a95c1da0c3d9d8e2deee59a342c588, 7764 bytes with its
line ends, 95 lines, one trailing newline. The ruling holds marker lines of its own
inside R902(b) and R902(d), each beginning with two spaces and five hyphens; they are
lines of the file, and neither of this section's two marker lines is the start of one
of them.

===== BEGIN r902.txt =====
RULING [evidence-engine 12au-R902] — the second fast package merged: fast/12au-ta1 to main
  by fast-forward; HK-12C, INT-m12-5, INT-p12-1 and INT-ad12-3 CLOSED; Class 1 rows admitted
  to the fast lane under three controls; the attended step by the brief below
STATUS: PI ruling, 2026-12-22 UTC, session 12au, on architect recommendation, on the PI's
  words "as recommended" and the 12au-TA1 final report (item 0
  2f848a82d2974a661238dd251e4d6a258ce0efbe; branch fast/12au-ta1 at
  3f0000719580352613d2cdc934d288fd441e4306). Transcribe at item 0 of 12au-FL7 by
  transcribe_ruling.py, in the block after R901's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12au-TA1 final report, quoted; wrapped lines joined):
    "All four rows are fixed on the branch fast/12au-ta1; none was left or taken off.";
    "Item 0: 2f848a82d2974a661238dd251e4d6a258ce0efbe, ledger abdf8c893e494e2f53e94bbe46b536617f388a66.";
    "4b: every row failed at its test commit and passed at its fix commit.";
    "4c: 2,143 defs at the base, 2,136 at the tip. The seven that went are in the two retired files, none REACHED, and no verdict changed.";
    "4d: no assert statement was lost in the four changed test files.";
    "4e: the pin is byte-equal.";
    "Result: 3,827 passed, 1 xfailed, 17 deselected, 2 warnings.";
    "Ids: HK-12C's six are gone and five were added, all in the package's new test files (X5 held).";
    "Branch tip and evidence commit: 3f0000719580352613d2cdc934d288fd441e4306, 10 commits, pushed.";
    "Ledger: 502e98760e8bb58f4da47a770463ff4db875f3b5.";
    "INT-m12-5: "it checks names, not purposes or arguments"";
    "INT-p12-1: "It passes when it finds nothing"";
    "INT-ad12-3: "the assertion reads the path in the tee command, not where the directory was made"".
  READ (the architect's clone: origin main at 2f848a82d2974a661238dd251e4d6a258ce0efbe,
    origin fast/12au-ta1 at 3f0000719580352613d2cdc934d288fd441e4306): the branch is ten
    commits on main's HEAD; outside docs/session-reports/ it changes twelve files, none
    under engine/, scripts/ or review_specs/, and under analysis/ only the two retired
    scripts, both deleted; the plan is the same file at both;
    12au_TA1/brief_12au_TA1.md and 12au_TAREAD/r901.txt byte-identical to the
    architect's copies; the suite's log reading
    "collected 3845 items / 17 deselected / 3828 selected"; the diffs of
    tests/test_codebook_staleness.py, tests/test_codebook_provenance.py and
    tests/test_background.py, and tests/test_live_copies_per_run.py, read whole.
  READ (the PI's messages of this architect session): his words quoted in STATUS.

R902(a) — The 12au-TA1 final report is accepted as committed: item 0 2f848a8 (Block 299;
  r901.txt; the brief file), ledger abdf8c8; the branch to 3f00007, ledger 502e987. Its
  findings are readings, taken up in (c). Its departures 1 to 5 are accepted; on 5, the
  reviewer's having CLAUDE.md, which every session in the repository loads, is a
  reading. The architect read the three places the review answers "partly" and agrees
  with the session: each is about how much the test proves, and none makes a fix wrong.
  A reading of the architect's on INT-p12-1: the three tests of each file now share one
  copy, and they do not depend on their order, live being migrated already, so each
  migration call changes nothing on the copy and each test asserts an outcome. One
  error of the architect's, the second of session 12au: the brief's 3e ordered one
  inventory commit after the last row, so the inventory's in-step test is red on the
  commits between b457636 and ce9520f; the tip is green.
R902(b) — The merge, the PI's ruling, in his words quoted in STATUS, on decisions 1 and 2
  as put, each on one line:
  ----- BEGIN decisions 1 and 2 as put -----
  **1. Merge the branch.**
  - **A. Merge.** Four rows close, and the pre-tag list goes to 203.
  - **B. Hold,** and have the three tests strengthened first. This costs another package turn for no change in engine behaviour.
  I recommend A. *Confidence: high.*
  **2. Close all four rows on the merge.** INT-ad12-3 would close with a note that the four empty directories remain until a removal step of their own. The stale lines the report found in the architecture documents go as a note on the open architecture-docs row (HK-ARCH), not as new rows.
  I recommend yes. *Confidence: high.*
  ----- END decisions 1 and 2 as put -----
  What is ruled: fast/12au-ta1 is merged into main by fast-forward (FL7), and HK-12C,
  INT-m12-5, INT-p12-1 and INT-ad12-3 are CLOSED on it, each by a dated note at the item
  0 of the attended step. The "203" is 207 less four and is the closeout's recount to
  measure (R883(b), clause 7).
R902(c) — Written at the same item 0: the dated notes R901(d) orders for C38, B12 and
  INT-m12-3, which stay OPEN; a dated note on HK-ARCH, which stays OPEN, for the stale
  lines the report and the review name in docs/architecture/, no row opened; and two
  rows in the retention ledger for the two retired scripts (R901(c); R31). The lane
  list of record is not edited.
R902(d) — FL8, Class 1 rows in the fast lane: the PI's ruling, in the same words, on
  decision 3 as put, each on one line:
  ----- BEGIN decision 3 as put -----
  **3. Class 1 rows in the fast lane.** You now have the evidence you asked for: two packages, 22 rows fixed, none bounced by the program check or the suite. The three controls you agreed in principle are:
  - you read the diff of every Class 1 row;
  - the reviewer must say yes on fix and test with no reservation, or the row goes slow;
  - a fix that touches more than the row's named files goes slow.
  Under the second control, three of this package's four rows would have gone to the slow lane, so the control is a real filter.
  - **A. Admit Class 1 rows now, under those three controls.** By my count this opens 28 rows to the fast lane. Your cost is reading each Class 1 diff. I would keep the first such package small, about five rows from one area.
  - **B. Not yet; run one more non-Class 1 package first.** There are few such rows left: the wording remainders and about fifteen Class 2 rows.
  - **C. Keep Class 1 slow for good.** All 28 go brief by brief.
  I recommend A. *Confidence: moderately high.* These rows sit in code Run 7 cannot reach, by the lane rule, which bounds the risk. The residual risk is a wrong fix in screening, search or export code that reads as right; the reviewer control and your read are what stand against it.
  ----- END decision 3 as put -----
  In it "I" is the architect and "you" is the PI. What is ruled: option A. From this
  ruling a Class 1 row that the lane list of record marks fast may be worked in a fast
  package (FL8), under three controls beside FL1 to FL7 and FL9: (1) the PI reads the
  diff of every Class 1 row before his package ruling; (2) the reviewer must answer yes
  on the fix and yes on the test, with no reservation, or the row goes to the slow
  lane; (3) a fix that touches more than the files the row names goes to the slow lane.
  The "28" is the architect's count, not a committed figure. This clause is a standing
  rule: "A R902(d)" joins the list at the item 0 of the first brief of a package that
  holds a Class 1 row, the rules file regenerated there (R754(c)(iii), R766(b)); until
  then a brief that needs it restates it.
R902(e) — Next: the attended step by the brief below, the fast-forward, item 0 and one
  gate on main (FL7). Then the session's closeout with the recount, the package being
  closed in it; then the read of a first, small package that holds Class 1 rows. The
  count for session 12au so far: no stop; two errors of the architect's (R900(d) and
  (a)); two rulings of the PI's on packages.
===== END r902.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12au-FL7] — FL7's attended step for the second fast package, on R902
  above in this block: fast-forward main to the branch; item 0 (R902 as Block 300; eight
  row notes; two retention-ledger rows; this brief committed as pasted); one gate on
  main; the evidence. STOP for the architect.
PURPOSE: Merge the second fast package, mark its rows, and prove main green with its
  changes in it. Mixed: one fast-forward, two docs commits, one standard gate. No engine,
  test or tool edit by this brief. No live write, no model call, no recount.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12au-TA1, continuing. If this block as pasted does not end
  with the line STOP-12AU-FL7, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes git merge --ff-only of fast/12au-ta1 into main and its push, and
  one transient systemd-run --user unit, gate-12au_fl7, launched by launch_gate.sh.
  Touched: main's HEAD (the fast-forward); docs/plan/ENGINE_REFACTOR_PLAN.md (eight
  notes, each appended at the end of its row's last cell; two rows inserted after the
  retention ledger's last row; Block 300 appended; nothing else); a new directory
  12au_FL7/; ~/scratch/12au-fl7/ (new); the claude-config ledger; git push on both.
  STOP / DO NOT TOUCH (beyond the global list): any file under engine/, tests/, scripts/,
  analysis/, review_specs/, docs/architecture/ or docs/inventory/ (the fast-forward
  brings the branch's changes; this brief edits none); the three rules files and every
  tool; the lane list; every earlier evidence directory's files, 12au_TA1/ among them;
  the branch fast/12au-ta1, here and on origin (not deleted, not moved); data/ (the four
  empty directories are not removed); the held files (not opened); every process and
  home folder of another lane; ollama.service. Both provider key names are removed from
  the environment of every check and of the gate's unit (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). Read from the rules file before step 0, whole: R869(b), R864(a), R805(f),
  R664(b), R716(b), R656(b), R890(c) and R812(a). The form of each step is
  12at_FL7/brief_12at_FL7.md's, with the deltas this brief states. Readings the rules
  file does not hold: a gate that J, or a job of J's kind, runs through is confounded
  (R887(b)), and so is one beside which a series of batch units of another lane ran
  from before its launch to after its exit (R893(b)); a brief that launches a gate
  carries its own read of what runs beside it (R887(e)); a file whose hit's whole token
  the record already holds is kept (R898(a)).
  The order is this brief's own: the fast-forward comes before item 0, because it is a
  fast-forward only while main stands at the branch's base, and the record keeps one
  straight chain. Nothing else precedes item 0.

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-22
  11:04 America/Los_Angeles (UTC-08:00), which is 19:04 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, inside a day's window or within 90 minutes before one opens: STOP,
  write nothing. The gate must exit before the next opening: if step 3 cannot launch by
  30 minutes before it, its hold included, STOP before step 3; the fast-forward and item
  0 stand. Within 15 minutes of an opening no commit is made. Every date and opening is
  read from date -u. The block's transcribed date and the notes' date are the item-0
  commit's UTC date; the block's made date is the ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone: origin main at 2f848a82d2974a661238dd251e4d6a258ce0efbe,
    origin fast/12au-ta1 at 3f0000719580352613d2cdc934d288fd441e4306):
    R1. The branch is ten commits on main's HEAD, so the merge is a fast-forward. The
        plan is the same file at both: sha256
        c0c0d2a216037cf4ab6af0130dab1d3b62a7820c93483133820b76ded00feaed, 4901426 bytes,
        30730 lines, last line "The decision log in this file ends at R901.", last block
        299.
    R2. The row commits, from the branch's log, test and fix: HK-12C
        0efca995bb9346d81233fbaa736fd82bb332d380 and
        b45763658e2915f22035db0361b0ebcea61aa025; INT-m12-5
        8c011a9c331102282ca6ce6e880b18f57ac81753 and
        bad87fde53e2823e474c9a18065cc9e0f753c93c; INT-p12-1
        ebd9b2415fedc9fe4b6a2727874fc7e3ac5459d7 and
        6f876026b47c037a405bdb126148dfbbaa7f367e; INT-ad12-3
        6ad52a1120373474c2331b1f75ae416c39ab2591 and
        ce9520f7d61d813706d0834ce0b434c18bd45297. The notes of 2b carry them.
    R3. The architect ran B4's rule on the plan at R1's hash for the eight ids of 2b: it
        found one row line for each, of six cells for INT-m12-5, INT-p12-1, INT-ad12-3
        and INT-m12-3, five for HK-12C and HK-ARCH, four for C38 and B12, each ending
        " |" and none holding "**CLOSED**". The retention ledger's last row begins
        "| `scripts/backfill_cloud_spans.py` and its 1 generated test case", is there
        once, and is followed by an empty line.
    R4. The architect's dry run of item 0 on a copy of the branch's tip, the date
        2026-12-22 and the brief file a stand-in, the notes and the two rows applied by
        the architect's own program from 2b's and 2c's text: eight lines of the plan
        changed, each the old line less its closing " |", a space, its note and " |";
        two lines inserted after R3's last row; lines holding "**CLOSED**" rose by
        four; the append then printed "appended Block 300 (R902): +106" and
        --check-plan
        "Block 300 (R902): byte-identical True; generated 13692 B, plan 13692 B"; the
        plan then had 30838 lines; git diff --numstat read 116 and 8 for the plan. Its
        sha256 and bytes are not carried: they hold the date and the brief's own text.
        Every term of 2f was run on it through checklib.py at the pinned bytes and
        held, (v) aside; O1's and O4's controls did not hold, as planted. NOT RUN: (v)
        and its control, and the notes program the box will write. Readings; the box's
        figures govern.
    R5. On the branch's tip: 12au_TA1/suite_12au_ta1/collected_ids.txt is
        ceb024ffbe2488d0a2d7d41398a76b35d8d4208e4f4bb2abe22e676c72b13c66, 3828 lines; the
        suite's log reads "collected 3845 items / 17 deselected / 3828 selected" and
        "3827 passed, 17 deselected, 1 xfailed, 2 warnings". The band for 12au is
        1022–1248 s (R899(b)); the durations reference is
        12au_open/gate_12au_open/durations_12au_open.txt (R900(b)).
        docs/architecture/README.md line 50 reads
        "Complete module inventory — every Python file with purpose, exports, dependencies";
        docs/architecture/modules.md reads
        "38 test files, 934 total tests (920 offline, 14 network/ollama/integration)."
        and "*Generated 2026-03-19 from commit e124b20*".
  MEASURED (the 12au-TA1 final report, quoted; wrapped lines joined):
    "Ledger: 502e98760e8bb58f4da47a770463ff4db875f3b5.";
    "INT-p12-1: the run's temp tree holds two full-size copies of live, where the row counts six.";
    "J: not present at either read, and no job of J's kind was seen." (the 12au-OPEN
    final report; J is pid 1483450, started 2026-12-19T21:08:07Z, by
    12ar_GATEREAD/12ar_GATEREAD.md).
  INFERRED — BLOCKING (verify at step 0; false = STOP, nothing done):
    B1. main is checked out at 2f848a82d2974a661238dd251e4d6a258ce0efbe, clean and level
        with origin after a fetch; fast/12au-ta1 is at
        3f0000719580352613d2cdc934d288fd441e4306 here and on origin; main's HEAD is an
        ancestor of it; each hash proved by git cat-file -e (R783(d)).
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 502e98760e8bb58f4da47a770463ff4db875f3b5 is
        HEAD or an ancestor of it.
    B3. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
    B4. For each of the eight rows of 2b, among the plan's lines that begin with its
        id's cell exactly one has more than two cells; that line is the row's, ends
        with " |" and does not hold "**CLOSED**". And R3's last row of the retention
        ledger is found once and is followed by an empty line. A row that fails this is
        reported with its lines = STOP before item 0; the fast-forward stands.
  INFERRED — expectation (report a mismatch, continue):
    X1. R4's figures, beside the box's.
    X2. The gate collects 3845 and selects 3828, with 3827 passed, 1 xfailed and 17
        deselected, ids 0 / 0 against R5's reference, its wall time inside 1022–1248 s.
    X3. The hook writes no ledger row for a fast-forward. What it does is to be measured.

CONTRACT (steps, in order; evidence under ~/scratch/12au-fl7/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B3; ~/scratch/12au-fl7/ and 12au_FL7/ absent, the first then made.

  STEP 1 — The fast-forward (R902(b)). git merge --ff-only fast/12au-ta1, on main. By
    hand, each printed: HEAD is 3f0000719580352613d2cdc934d288fd441e4306; no merge commit
    was made (the HEAD has one parent); the tree is clean; git diff --stat between
    2f848a8 and HEAD is printed. A refusal by git = STOP, nothing forced. Then git push
    of main; level. Then B4. The fingerprint compared, IDENTICAL, by the command
    12at_close/fingerprint_close.txt records. X3.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit).
    2a. 12au_FL7/r902.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    2b. The eight notes, composed by a program committed with its output as
        12au_FL7/notes_12au_fl7.py and 12au_FL7/notes_12au_fl7.tsv, made from
        12at_FL7/notes_12at_fl7.py where that serves, its diff against it printed. The
        note texts are read from the brief file, never retyped. Each note is appended
        at the end of the last cell of the row B4 found, a single space before it, the
        row's closing " |" after it; it holds no "|" (R656(b)). Before the plan is
        written, each note is printed beside its row id, and the most recent closed row
        of the same table is quoted with its note, so that the place and the form are
        the record's (R732(a)); where the record's form differs from this step's, the
        record governs and the difference is a finding. <date> is the commit's UTC
        date. Each note is between its markers, without the eight leading spaces, on
        one line:
        ----- BEGIN the closing note of HK-12C -----
        *Note <date> (12au-FL7 item 0, R902(b)):* **CLOSED** by the retirement of `analysis/eval/run_local_ab.py` and `analysis/eval/smoke_regression01.py` (R901(c); the retention ledger), on its two commits of the second fast package, the test `0efca995bb9346d81233fbaa736fd82bb332d380` and the fix `b45763658e2915f22035db0361b0ebcea61aa025`, merged to main by fast-forward at `3f0000719580352613d2cdc934d288fd441e4306`, by R902(b): the test failed before the fix and passes after (FL3; FL4's program check), and FL6's review (`12au_TA1/`). `tests/test_analysis_imports_resolve.py` now checks every name `analysis/` imports from the repository. Class and package unchanged.
        ----- END the closing note of HK-12C -----
        ----- BEGIN the closing note of INT-m12-5 -----
        *Note <date> (12au-FL7 item 0, R902(b)):* **CLOSED** on its two commits of the second fast package, the test `8c011a9c331102282ca6ce6e880b18f57ac81753` and the fix `bad87fde53e2823e474c9a18065cc9e0f753c93c`, merged to main by fast-forward at `3f0000719580352613d2cdc934d288fd441e4306`, by R902(b): the test failed before the fix and passes after (FL3; FL4's program check), and FL6's review (`12au_TA1/`). `tests/test_architecture_modules_doc.py` checks that every file under `scripts/` has an entry and that every entry not marked retired names a file that exists; it checks names, not what an entry says. The document no longer claims to list every file. Class and package unchanged.
        ----- END the closing note of INT-m12-5 -----
        ----- BEGIN the closing note of INT-p12-1 -----
        *Note <date> (12au-FL7 item 0, R902(b)):* **CLOSED** on its two commits of the second fast package, the test `ebd9b2415fedc9fe4b6a2727874fc7e3ac5459d7` and the fix `6f876026b47c037a405bdb126148dfbbaa7f367e`, merged to main by fast-forward at `3f0000719580352613d2cdc934d288fd441e4306`, by R902(b): the test failed before the fix and passes after (FL3; FL4's program check), and FL6's review (`12au_TA1/`). Each of the two files now makes one whole copy of live per run, shared by its three tests, two copies where there were six; the row's INFERRED clause about `test_codebook_provenance.py` was right (`12au_TAREAD/12au_TAREAD.md`). Class and package unchanged.
        ----- END the closing note of INT-p12-1 -----
        ----- BEGIN the closing note of INT-ad12-3 -----
        *Note <date> (12au-FL7 item 0, R902(b)):* **CLOSED** on its two commits of the second fast package, the test `6ad52a1120373474c2331b1f75ae416c39ab2591` and the fix `ce9520f7d61d813706d0834ce0b434c18bd45297`, merged to main by fast-forward at `3f0000719580352613d2cdc934d288fd441e4306`, by R902(b): the test failed before the fix and passes after (FL3; FL4's program check), and FL6's review (`12au_TA1/`). Its extent was wider than this row's text (`12au_TAREAD/12au_TAREAD.md`): four tests made the write, not one, and four directories exist, `data/my_review`, `data/myreview`, `data/review` and `data/test_review`, each holding one empty `logs/`. The fix is in `tests/test_background.py` alone; `engine/utils/background.py` is unchanged. The four directories are left in place, their removal a step of its own with the PI's ruling (R901(c)). Class and package unchanged.
        ----- END the closing note of INT-ad12-3 -----
        ----- BEGIN the dated note of C38 -----
        *Note <date> (12au-FL7 item 0, R901(d)):* read by 12au-TAREAD (`12au_TAREAD/12au_TAREAD.md`): each of the five postconditions holds at HEAD by reading, so a new test would pass as written and none can fail first (FL3); the third is met in part by tests that exist. The row moves to the slow lane (FL1) and rides with P6's migration session (R543), by R901(d); the lane list of record is not edited. A finding of that read, which opens no row: `test_T2_022_preserves_paper_events_rows_and_triggers` makes its UPDATE and DELETE through a read-only connection, so it would pass with the triggers gone; another test covers the triggers. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of C38 -----
        ----- BEGIN the dated note of B12 -----
        *Note <date> (12au-FL7 item 0, R901(d)):* read by 12au-TAREAD (`12au_TAREAD/12au_TAREAD.md`) and left out of the second fast package by R901(d), until the owner this row's text names for the cloud copy is read. A test of the fixture can fail first, where the 12ap sort said none could: a paper seeded at `EXTRACT_FAILED` gets no `eligible` event from `_seed_corpus_events`. No present test is affected. A fix that puts the tuple on one line would trip `tests/test_corpus_authority.py`. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of B12 -----
        ----- BEGIN the dated note of INT-m12-3 -----
        *Note <date> (12au-FL7 item 0, R901(d)):* a correction by 12au-TAREAD (`12au_TAREAD/12au_TAREAD.md`): the one test that takes this fixture is marked `ollama` and `integration`, and `scripts/nightly_tests.sh` deselects both, so no copy is made "every night at 09:00 UTC"; only a live-tier run makes it. Left out of the second fast package by R901(d): its fix could not be exercised without a model load (FL2), so the row waits for a slow-lane session that runs the live tier. The engine's `auto_backup` writes its copy beside its source and is not the call for this fix. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-m12-3 -----
        ----- BEGIN the dated note of HK-ARCH -----
        *Note <date> (12au-FL7 item 0, R902(c)):* further stale lines for the next wording package's read, from the 12au-TA1 report and its review (`12au_TA1/review_12au_ta1.md`): `docs/architecture/README.md` still calls `modules.md` a complete module inventory of every Python file, which `bad87fde53e2823e474c9a18065cc9e0f753c93c` corrected in `modules.md` itself; `modules.md` still gives a count of test files and of tests and a generated date of 2026-03-19; and its `run_pipeline.py` entry lists flags the script no longer takes. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of HK-ARCH -----
    2c. The two retention-ledger rows (R902(c); R31), by the same program: inserted, in
        this order, straight after the row R3 names, the empty line after it kept. The
        form of record is that row's own, three cells; it is quoted before the plan is
        written, and where it differs from this step's the record governs and the
        difference is a finding. Each row is between its markers, without the eight
        leading spaces, on one line:
        ----- BEGIN the retention row of run_local_ab.py -----
        | `analysis/eval/run_local_ab.py` and its 3 generated test cases in `tests/test_review_paths.py` | R901(c) (R31, R47; 12au-TA1, row HK-12C) | **Retired 2026-12-22**, 12au-TA1 (the second fast package), merged to main at `3f0000719580352613d2cdc934d288fd441e4306`. Why it goes (`12au_TAREAD/12au_TAREAD.md`, HK-12C): it could not be imported; it imported `MODEL` from `engine.agents.extractor`, a name that module no longer defines, and used it on three further lines. The PI ruled it retired, not repaired (R901(b), decision 4). `tests/test_review_paths.py` read it as text and nothing else under `tests/` named it. Recoverable at `2f848a82d2974a661238dd251e4d6a258ce0efbe:analysis/eval/run_local_ab.py` |
        ----- END the retention row of run_local_ab.py -----
        ----- BEGIN the retention row of smoke_regression01.py -----
        | `analysis/eval/smoke_regression01.py` and its 3 generated test cases in `tests/test_review_paths.py` | R901(c) (R31, R47; 12au-TA1, row HK-12C) | **Retired 2026-12-22**, 12au-TA1 (the second fast package), merged to main at `3f0000719580352613d2cdc934d288fd441e4306`. Why it goes (`12au_TAREAD/12au_TAREAD.md`, HK-12C): it could not be imported; it imported `MODEL` from `engine.agents.extractor`, a name that module no longer defines, and used it on two further lines. The PI ruled it retired, not repaired (R901(b), decision 4). `tests/test_review_paths.py` read it as text and nothing else under `tests/` named it. Recoverable at `2f848a82d2974a661238dd251e4d6a258ce0efbe:analysis/eval/smoke_regression01.py` |
        ----- END the retention row of smoke_regression01.py -----
        The plan as it stands after the notes and the two rows is copied to
        ~/scratch/12au-fl7/plan_after_notes.md and hashed.
    2d. ~/scratch/12au-fl7/block300.json: tag R902; transcribed = the commit's UTC date;
        item "item 0 of the 12au-FL7 brief"; made_by PI; made_date 2026-12-22; session
        12au; sentence form model, followed "12au-FL7 brief"; prev_ends R901; and the
        three values between the markers, each without the eight leading spaces:
        ----- BEGIN 300 beside -----
        the notes and the retention rows it orders, r902.txt and the brief file
        ----- END 300 beside -----
        ----- BEGIN 300 report -----
        the PI's words "as recommended" and the 12au-TA1 final report (item 0 `2f848a82d2974a661238dd251e4d6a258ce0efbe`; branch `fast/12au-ta1` at `3f0000719580352613d2cdc934d288fd441e4306`)
        ----- END 300 report -----
        ----- BEGIN 300 report_short -----
        the PI's words "as recommended" and the 12au-TA1 final report (item 0 2f848a8; branch fast/12au-ta1 at 3f00007)
        ----- END 300 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    2e. 12au_FL7/brief_12au_FL7.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AU-FL7 line, one trailing newline, written once by program; sha256, bytes
        and lines straight after, reported (R784(g)(v)). It is written before 2b's
        program runs, which reads it.
    2f. The item-0 check, from the library where an operation applies (R890(c)).
        (i) O1: the staged set is exactly five: M the plan; A 12au_FL7/r902.txt; A
            12au_FL7/brief_12au_FL7.md; A 12au_FL7/notes_12au_fl7.py; A
            12au_FL7/notes_12au_fl7.tsv. O2: nothing else, ignored files not examined.
        (ii) The notes and the rows, by hand where no operation applies: between HEAD's
            plan and plan_after_notes.md exactly eight lines differ in place, and for
            each the old line less its closing " |" is the start of the new line, what
            follows being a space, that row's note of 2b and " |" (R664(b)); exactly two
            lines are added, 2c's two, together, straight after R3's row (O4's
            insertion, asserted as holding and not as one place); no line is removed.
            The lines that hold "**CLOSED**" rise by exactly four.
        (iii) O4's append: plan_after_notes.md is the start of the staged plan. O5,
            between HEAD's plan and the staged plan: lines beginning "**Block " change by
            one; lines beginning "The decision log in this file ends at R" by one; lines
            beginning "*Dated " by none; six-cell rows whose first cell begins "INT-" by
            none. By hand: the last line is "The decision log in this file ends at R902.";
            --check-plan prints "byte-identical True" and exits 0; r902.txt has Section
            1's sha256 and the brief file 2e's; the numstat is read into the evidence.
        (iv) O3, by files: the three rules files, every tool, and every file under
            engine/, tests/, scripts/, analysis/, review_specs/, docs/architecture/,
            docs/inventory/ and 12au_TA1/ at HEAD have HEAD's blob ids.
        (v) O8, the whole-components rule, with the needle list
            ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle, over what
            item 0 adds: the eight notes, the two rows, the appended bytes, r902.txt, the
            brief file, the notes program and its output, and the five paths. A hit
            whose whole token the record does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a sixth path does not hold;
            O4's append given plan_after_notes.md with one byte changed does not hold; a
            copy of plan_after_notes.md with one note moved to the middle of its line
            fails (ii); a declared rise of five in the "**CLOSED**" lines fails (ii);
            (v)'s read with one needle's own text planted reports a hit. One that does
            not fail = UNPROVEN = STOP.
    2g. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 86cb17f0409cc1caa6f5556f4b830a4834f2edd9's, the 12at-FL7
        item 0. Push; level. The ledger row in ~/claude-config: staged names printed
        first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)), other
        lanes' rows it carries counted and named (R654(d)); push; level. A failing or
        crashing check = STOP, nothing committed (R705(d), R763(c)); the plan is put
        back to HEAD's bytes by git and proved equal, the work kept in scratch.

  STEP 3 — FL7's gate, a standard gate on main at the 2g commit.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12au_open/beside_12au_open.txt and by the terms
        of the 12au-OPEN brief's 3a, read from 12au_open/brief_12au_OPEN.md: two reads
        of every process of every user, the first straight before 3b and the second
        after gate_rc.txt is written; no threshold of age; 5 CPU seconds; the journal's
        count of units between launch and exit, with the run time of the other lanes'
        units together; J by its pid and start time as present or not; the proof by the
        gate unit's own CPU time. Written to ~/scratch/12au-fl7/beside_12au_fl7.txt. No
        command line, path, working directory or unit name of another lane is written.
    3b. The hold (R805(f)): the snapshot to ~/scratch/12au-fl7/hold_snapshot.txt in the
        form of 12au_open/hold_snapshot.txt. The clock against TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12au-fl7/gate_12au_fl7/, session_name 12au_fl7 (its home is the
        transient user unit gate-12au_fl7, no memory cap; never a CC background task),
        ref_ids
        docs/session-reports/session-12/12au_TA1/suite_12au_ta1/collected_ids.txt,
        ref_durations
        docs/session-reports/session-12/12au_open/gate_12au_open/durations_12au_open.txt,
        no selection; what the launcher prints by redirect to
        ~/scratch/12au-fl7/gate_launcher_stdout.txt. One wait on gate_rc.txt, one
        waiting process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required); the Ollama
        journal between launch and exit, a load or a generate there = STOP and a
        read-only request a reading (R696(b)); the temp root's listing as run_gate.sh
        wrote it (R660(c)); the nineteen files by name; then 3a's second read.
        Required: the collection line
        "collected 3845 items / 17 deselected / 3828 selected", the counts 3827 passed, 1
        xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured: the wall time against 1022–1248 s, and outside it
        reported with what ran beside it named by kind, not adapted to and not re-run
        (R864(a)); durations against the reference, the five new tests and any phase
        slower by more than 10 s named. For the ruling that accepts the gate, the
        report states the facts the 12au-OPEN brief's 3d lists. How the gate enters the
        series is the next ruling's to state.
        STOP before step 4 on: any red; a count or an id that differs from the required
        ones; a model load in the window; a unit that fails or is killed; no gate_rc.txt
        at the wait's bound; a launcher fault, reported as the launcher's.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    Before any copy, every file this step would stage is read by O8, the
    whole-components rule, with the needle list and no other needle: a file with a hit
    whose whole token the record does not hold is held out, unedited, and reported by
    name, sha256, bytes and lines; negative control, the same read over a scratch copy
    of hold_snapshot.txt with one needle's own text planted must report a hit, else
    UNPROVEN = STOP. Then cp, each file unless held out: the gate's nineteen files into
    12au_FL7/gate_12au_fl7/; gate_launcher_stdout.txt, hold_snapshot.txt and
    beside_12au_fl7.txt into 12au_FL7/; every sha256 equal after. The check, from the
    library: O1, the staged set is exactly those files less the held-out ones, every
    one as A; O2; one negative control, O1 given one path more does not hold.
    <check> && <commit>, one line; docs(session-reports) scope (R751(e)); the message
    modelled on the 12at-FL7 evidence commit's,
    9bb72b3b39f771c2488860a79e014b8c53baaafd. Push; level. The fingerprint compared once
    after the push, IDENTICAL. The ledger row as at 2g.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B3 held.
  G2. Step 1: main fast-forwarded to 3f00007, one parent, pushed, level; B4 held;
      fingerprint IDENTICAL.
  G3. Step 2: one commit that passed 2f in one chain, its five controls having failed as
      planted; r902.txt at the architect's hash; eight notes and two rows in the plan;
      pushed, level; the ledger row.
  G4. Step 3: the read made and proved or said to be unproven; the gate green at the
      required counts, ids 0 / 0, no load in its window, inside the band or reported
      outside it; the facts for the accepting ruling stated.
  G5. Step 4: the control reported its hit; every copy sha256-equal; pushed, level,
      fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: any edit to a file the fast-forward brings; any note or row but 2b's and
  2c's; the lane list; deleting the branch; removing anything under data/; a recount
  (the closeout's); the closeout; any rules-file change, R902(d)'s entry among them; any
  edit to a tool; a second gate; any ruling on how the gate enters the series; the next
  package or its read; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12au-fl7/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A count
  arrived at by eye is said to be so. J and every other process of another lane are
  named by pid, start time and kind only. What may be committed is settled by 2f(v) and
  step 4's read, and by nothing else in this brief.

FINAL REPORT FORMAT: plain sentences first: whether main holds the package, whether the
  rows are marked, whether the gate is green, and whether anything stopped. Then step
  0's items; step 1's lines (HEAD, its parent count, the --stat, B4 for each of the
  eight rows and the retention row, the fingerprint, what the hook did); item 0: the
  ruling file's and the brief file's sha256, bytes and lines, each note beside its row
  id and line, the two rows and their place, the record's forms as quoted and any
  difference, the rendered header, what the append and the check printed, R4's figures
  beside the box's, the check's result lines, its hand assertions named and its five
  controls, the plan's new sha256, bytes and lines, the commit, its staged names and
  its ledger commit; the gate: 3a's file whole and whether the read proved itself, the
  hold, what the launcher printed, the journal start line, the collection and summary
  lines, the wall time beside the band, ids, durations, the journal window, the facts
  for the accepting ruling; the evidence commit: the read's hits and its control, each
  held-out file, the staged set, the commit and its ledger commit, the last
  fingerprint line. Then findings and CC's own departures, numbered, anything in R1 to
  R5 or X1 to X3 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false, or the clock inside TIMING's bounds = STOP,
  nothing done. A refused fast-forward = STOP, nothing forced. B4 false = STOP before
  item 0, the fast-forward standing. A 2a mismatch, a refused render or append, or a
  failing, crashing or unproven check at 2f = STOP before the item-0 commit, the plan
  put back. The clock at the launch bound = STOP before step 3. A stop condition of 3d,
  or step 4's control reporting no hit = STOP before the evidence commit. An
  expectation mismatch (X1 to X3), a file held out at step 4 and a read that is unproven
  are reported and the run continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the closeout or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AU-FL7

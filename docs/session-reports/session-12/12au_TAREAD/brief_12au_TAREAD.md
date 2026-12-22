CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R900; not in the decision log)
================================================================================

R900 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 298.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r900.txt. The lines between them, exclusive of
those two, are the byte content of r900.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r900.txt: sha256
e23ac263041ff85f995d5967e716c805d83929fd745c87bfbf0cc2d226281828, 8301 bytes with its
line ends, 96 lines, one trailing newline. The ruling holds marker lines of its own
inside R900(c) and R900(d), each beginning with two spaces and five hyphens; they are
lines of the file, and neither of this section's two marker lines is the start of one
of them.

===== BEGIN r900.txt =====
RULING [evidence-engine 12au-R900] — the 12au-OPEN report accepted; its gate, 1144.65 s,
  enters the series with nothing beside it; the full checker not built now; Class 1 rows
  not yet in the fast lane; next, the package read of the seven test and analysis rows
STATUS: PI ruling, 2026-12-22 UTC, session 12au, on architect recommendation, on the PI's
  words "Agree with your recommendations on Q1 and Q2" and the 12au-OPEN final report
  (item 0 1c836142366b6a7768ca79d67119ddb2e04fa0fb; evidence
  118f3c9847a610352916a9736a9bfa915fd99788). R864(a)'s lines settle the gate, so that
  decision was not put to the PI. Transcribe at item 0 of 12au-TAREAD by
  transcribe_ruling.py, in the block after R899's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12au-OPEN final report, quoted; wrapped lines joined):
    "Nothing stopped, and E1 to E4 all held.";
    "Commit: 1c836142366b6a7768ca79d67119ddb2e04fa0fb, staging the plan and the three files above.";
    "Ledger: f7a0226c28eb03f86e166bcb2689ec79fbf5a802, no other lane's rows.";
    "P1 hash: 14c40b547ebbd0f9def74f06eceb56c470b4754c15280521f2ae3452edf90757, equal to R5's.";
    "Wall time: 1144.653 s, inside 1022–1248 s.";
    "Ids and durations: ids 0 / 0; no phase slower by more than 10 s.";
    "Full suite or encode of another lane: none in the hold snapshot or either host snapshot.";
    "Other lanes' test runs: none seen, so 0 s together.";
    "Hold: not needed, so the launch was not at the bound of one.";
    "J: not present at either read, and no job of J's kind was seen.";
    "Series of batch units: none seen. The 37 other units were short services of six names, 10.2 s in total, the longest 0.8 s.";
    "## proof, by the gate's own unit: its CPU time in the journal is 3min 12.146s (192.1 s): PROVED";
    "Commit: 118f3c9847a610352916a9736a9bfa915fd99788, parent 1c83614.";
    "Ledger: 950d0aefd91de2b0a73cf6ce94b3b0574c0a44eb, no other lane's rows."
  READ (the architect's clone at origin main 118f3c9847a610352916a9736a9bfa915fd99788): its
    parent 1c836142366b6a7768ca79d67119ddb2e04fa0fb, whose parent is
    874287e7b085e06a893a725145422dc4fdb9bc03, a straight chain; the plan's sha256
    2f5d83b39712c9f50bc3f322e70391cc5c2b7ac41a1062ddea5eeaf284df1f66, 4873104 bytes, 30525
    lines, last line "The decision log in this file ends at R899.";
    12au_open/brief_12au_OPEN.md and 12at_close/r899.txt byte-identical to the
    architect's copies; 12au_open/gate_12au_open/gate_wall.txt reading
    "wall: 1144.653211972 s"; 12au_open/hold_snapshot.txt ending
    "the hold (R805(f)): not needed — no full test suite of another lane and no encode in the snapshot above";
    git diff between ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 and that HEAD empty on
    engine, tests, scripts, analysis, review_specs and docs/inventory.
  READ (the PI's messages of this architect session): his words quoted in STATUS.

R900(a) — The 12au-OPEN final report is accepted as committed: item 0 1c83614 (Block 297;
  r899.txt and the lane-line copy; the brief file), ledger f7a0226; the evidence 118f3c9
  (the script's one run at the pinned bytes, exit 0, no difference, the ten readings the
  brief predicted; the hold snapshot; the read of what ran beside the gate; the gate;
  twenty-four files, none held out), ledger 950d0ae. Its finding 1 is a reading: the
  brief did not carry the expected-values block's line on the inventory, and the script
  does not check it; docs/inventory and the five engine paths are byte-equal to
  ec4c5e4's, where the inventory was last regenerated. Its findings 2 and 3 are
  readings. Its departures 1 to 5 are accepted; on 2, the pull in claude-config changed
  nothing.
R900(b) — The gate: the 12au-OPEN gate, 1144.65 s, is a standard gate and enters this host
  state's series, its eighteenth, with nothing beside it: no full suite of another lane
  and no encode in its window; no test run of another lane seen; not launched at the
  bound of a hold; J not present; no job of J's kind and no series of batch units of
  another lane. It enters the mean. Its durations file,
  12au_open/gate_12au_open/durations_12au_open.txt, is the reference the next gate is
  set against (R892(c)). The band in force for session 12au stays 1022–1248 s (R899(b));
  the band for the next session is the closeout's to compute and the wrap ruling's to
  record. The series has eighteen members, seven confounded.
R900(c) — The full checker: the PI's ruling, in his words quoted in STATUS. As put, each
  on one line:
  ----- BEGIN the three options and the recommendation as put, the full checker -----
  1. **Build it now.** Item-0 checks stop being composed per brief, and each brief loses about forty lines. It costs a tools build plus two side-by-side validation runs, none of it on the 207 rows.
  2. **Not now; keep the library.** The question comes back if an item-0 check written from the library ever faults, and otherwise at the freeze. It costs nothing now, and the hand-written assertions beside the library terms stay.
  3. **A read-only census of the ten item 0s first.** This gives measured counts of library terms and hand assertions. It costs one brief.
  I recommend 2. *Confidence: moderately high.* I read the rulings for all seven architect errors counted in 12as and 12at. They were in scan scope, predictions, a byte count, an environment instruction and a constraint's wording. None was in an item-0 check's mechanics, which is the only thing a full checker replaces. The tools change that bears on results is the launcher's snapshots, since seven of seventeen gates are confounded.
  ----- END the three options and the recommendation as put, the full checker -----
  In it "I" is the architect. What is ruled: option 2. A full checker is not built.
  R890(c) stands as it is. R884(c)'s question is answered for now and returns to the PI
  when an item-0 check written from the library fails or crashes through a fault of its
  own, and otherwise before the freeze. This clause states no standing rule.
R900(d) — FL8, Class 1 rows in the fast lane: the PI's ruling, in the same words. As put,
  each on one line:
  ----- BEGIN the three options and the recommendation as put, FL8 -----
  1. **Admit them now, under the three controls.** All 28 open to the fast lane at once. The first package to exercise the test-before-fix check would then be a Class 1 package.
  2. **Not yet.** The next package is the seven test-and-analysis rows, which are not Class 1 and do carry tests. You rule FL8 on its results. It costs one package of delay, about a working day.
  3. **Keep Class 1 slow for good.** This is the safest and the slowest: 28 rows move to the brief-by-brief process.
  I recommend 2. *Confidence: moderately high.* When you ruled, the missing evidence was the first package's bounce rate, and a wording package cannot supply it.
  ----- END the three options and the recommendation as put, FL8 -----
  What is ruled: option 2. No Class 1 row enters the fast lane yet (FL8). The next fast
  package is drawn from the seven rows R895(b) left for a later fast package: HK-12C,
  B12, C38, INT-m12-3, INT-m12-5, INT-p12-1 and INT-ad12-3, all Class 3 in P7. FL8's
  question is put to the PI again with that package's results. The "28" is the
  architect's count from the lane list of record, not a committed figure. One error of
  the architect's, the first of session 12au: the option said the seven rows
  "do carry tests", written from the unified plan's summary; 12as_WBREAD/12as_WBREAD.md
  gives each row's fix as test or analysis code and measures no failing test for any of
  them.
  Whether each row has a test that fails before its fix (FL3) is the package read's to
  measure, and the package is fixed on that read-out. This clause states no standing
  rule and changes none.
R900(e) — Next, by the brief below: the package read of those seven rows (R869(d)), read
  only. Whether INT-ad12-3, which holds a place Run 7 can reach, needs slow handling
  (FL1) is put to the PI with that read-out (R895(b)). The lane list of record is not
  edited, and no row is moved, marked, closed or noted by this ruling. The count for
  session 12au so far: no stop; one error of the architect's ((d)); one gate, entered
  with nothing beside it ((b)).
===== END r900.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12au-TAREAD] — read-only: the package read (Phase A) of the seven
  test and analysis rows, the candidates for the second fast package. Item 0 first (R900
  as Block 298; r900.txt; this brief committed as pasted). Then one read-out over the
  seven rows. No row is fixed, marked, closed, moved or noted. STOP for the architect.
PURPOSE: R869(d) keeps one Phase A read-out per package for both lanes. This one puts on
  disk, for the PI's ruling on the package and for the package brief that follows, what
  each row's fix would touch, whether a test can fail before that fix (FL3), and whether
  anything in it needs slow handling (FL1, FL2, FL4). It measures; it fixes nothing and
  recommends no ruling. Operational: two docs commits and reads. No engine, test, script
  or tool change. No gate, no pytest run, no model call, no live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12au-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AU-TAREAD, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 298 appended by the tool; nothing
  else); 12au_open/ (one new file, r900.txt; no file already there is changed); a new
  directory 12au_TAREAD/ (brief_12au_TAREAD.md at item 0; the read-out, its table and
  its programs at step 3); ~/scratch/12au-taread/ (new); the claude-config ledger (one
  commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; every
  file under engine/, tests/, scripts/, analysis/, review_specs/ and data/ (read, never
  edited, and nothing under data/ created, moved or removed); the three rules files and
  every tool (not one byte); every earlier evidence directory's files; 12ap_RELANE/,
  12ap_SORT/ and 12as_WBREAD/ (read and run, never edited); ~/scratch/12ar-ctrl/ (read,
  never edited); the held files (not opened); ollama.service (no model call). Both
  provider key names are set in the session's shell: no value is read, and every program
  of this brief is run with both removed from its environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)). The
  read-out's form is 12as_WBREAD/12as_WBREAD.md's (a package read with its table beside
  it), with the deltas TERMS states. Read from the rules file before step 0, whole:
  R869(b), R869(d) and R890(c). Two readings the rules file does not hold, each from its
  ruling: a scan before a commit reads what the commit adds (R891(a)); a file whose hit's
  whole token the record already holds is kept (R898(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  22:42 America/Los_Angeles (UTC-08:00), which is 06:42 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Within 15 minutes of an opening no commit is made: hold and resume after 10:35
  UTC; the reads may go on in scratch. Every date and opening is read from date -u. The
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the render; its made date is the ruling's own, 2026-12-22.

TERMS (task-only):
  T1. The rows, seven, as R900(d) names them: HK-12C, B12, C38, INT-m12-3, INT-m12-5,
      INT-p12-1 and INT-ad12-3.
  T2. A place: one location at HEAD where a row's finding stands, given by file, line
      number (a reading) and the line quoted. The read starts from the row's places in
      12as_WBREAD/rows_12as_wbread.tsv, each found again at HEAD by its content; a place
      that table lacks is added and said to be added.
  T3. A fix file: a file a fix of the row would change or add. Which files these are is
      CC's judgement and is said to be so. Its kind is decided by a program from its
      path: TEST (under tests/), ANALYSIS (under analysis/), ENGINE (under engine/ or
      scripts/), DOCUMENT (under docs/), else OTHER.
  T4. Reach: for each fix file of kind ANALYSIS or ENGINE, each def the fix would change,
      or its module level, is REACHED or not in a reach table made at HEAD by
      12ap_RELANE/reach_12ap_relane.py, run as its own usage says into
      ~/scratch/12au-taread/, with its seeds named. The repository's own reach table is
      not rewritten.
  T5. The FL3 shape of a row, one of: FAILS-FIRST (a test can be written that fails at
      HEAD on the row's finding and would pass after its fix: what it would assert is
      said in words, and the line at HEAD that makes it fail is quoted); PIN (the row's
      fix is itself one or more new tests that would pass at HEAD as written, so no test
      fails first); NO-TEST-SEEN (CC sees no test that could fail on the finding, and
      why). CC's judgement, said to be so. No test is written into the repository and
      none is run.
  T6. FL2's facts for a row, each from quoted lines: whether its fix or its test would
      open the live database, to read or to copy; would write under data/; would load a
      model; would run a migration on anything but a database it makes for itself.
  T7. A row's verdict, computed by a program from T3, T4 and T6 as CC entered them:
      FITS (every fix file is TEST or DOCUMENT, or ANALYSIS or ENGINE with no def of it
      REACHED; no fact of T6 is yes but a read or copy of the live database);
      REACHED-LINE (a fix would change a working line of a REACHED def, the def named);
      FL2 (a fact of T6 other than a read or copy of the live database is yes, the fact
      named); UNCLEAR (what the row asks cannot be placed, and why). The verdict
      describes; it moves no row and decides no lane.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12au-OPEN final report, quoted; wrapped lines joined):
    "Commit: 118f3c9847a610352916a9736a9bfa915fd99788, parent 1c83614.";
    "Ledger: 950d0aefd91de2b0a73cf6ce94b3b0574c0a44eb, no other lane's rows.";
    "The needle list is 251c969acdec57fdaa2c4f43a0b104b984d35d43e5913154e19d83bc30ed1612, 739 B, 23 lines."
  READ (the architect's clone of origin main at 118f3c9847a610352916a9736a9bfa915fd99788):
    R1. The plan: sha256 2f5d83b39712c9f50bc3f322e70391cc5c2b7ac41a1062ddea5eeaf284df1f66,
        4873104 bytes, 30525 lines, last line "The decision log in this file ends at R899.",
        last block 297. In it 297 lines begin "**Block ", 254 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 218 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. The rules files and
        the tools are as the 12au-OPEN brief's R2 has them.
    R2. 12au_open/ holds twenty-five files and no r900.txt; there is no 12au_TAREAD/.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-22 and
        the brief file a stand-in: r900.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 298 (R900): +107" and
        --check-plan
        "Block 298 (R900): byte-identical True; generated 14495 B, plan 14495 B"; the plan
        then had 30632 lines and 4887599 bytes, the whole file with its line ends, sha256
        01e41dfd82a7ec125ad3aa5cc122a8cc4981fa6d4260adf1753cdfcd180bc695 (it holds the
        date), and ended "The decision log in this file ends at R900."; git diff --numstat
        read 107 and 0 for the plan. Every term of 1d was run on it through checklib.py
        at the pinned bytes and held: O1 on the three paths; O2; O4's append, 14495 B and
        107 newlines; O5, 297 to 298, 254 to 255, 37 to 37, 5 to 5, 218 to 218 and 1 to
        1; O3 over fifty-five files. The four controls of 1d(vi) did not hold, as
        planted. NOT RUN as the box will run it: (v), run with a stand-in list of four
        needles, finding nothing; the architect does not have the needle list or the
        brief file as pasted. Readings; the box's figures govern.
    R4. 12ap_RELANE/lanes_12ap_relane.tsv is
        e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12as_WBREAD/rows_12as_wbread.tsv
        4bee531b1a052782123962c390d4b4a5ae280cf27786b11f4e9aaa28d0e09b12;
        12as_WBREAD/12as_WBREAD.md
        91a96873df4811b6835a4e76dfb7b70c00d759dfeb16ea041d082925d54a4ccc;
        12at_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f. Read by the
        architect's own program, the lane list gives each of T1's seven as Class 3, P7,
        OPEN and FAST, each the only row of its unit key. 12as_WBREAD/12as_WBREAD.md
        reads "NEEDS-WORKING-LINE: HK-ROOTDB, HK-12C, B12, C38, INT-m12-3, INT-m12-5, INT-p12-1, INT-ad12-3"
        and gives INT-ad12-3 a place at engine/utils/background.py that it marks
        "REACHED PATH+RESCREEN". The architect did not run the reach program.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 118f3c9847a610352916a9736a9bfa915fd99788, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 950d0aefd91de2b0a73cf6ce94b3b0574c0a44eb is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its hash, its
        files, its lane and its class.
    B3. The five files of R4 have R4's hashes.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's; with the commit on another UTC date
        the byte and line figures hold and the plan's sha256 differs.
    X2. The lane list and the plan give each of the seven as R4 has it, and no plan line
        that begins with a row's id holds "**CLOSED**".
    X3. The reach program runs as its usage says and writes its table into scratch. A
        table that differs from 12ap_RELANE/reach_12ap_relane.tsv is expected, the tree
        having moved in comments and docstrings; the count of lines that differ, and
        whether any verdict differs, are reported.

CONTRACT (steps, in order; evidence under ~/scratch/12au-taread/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; 12au_TAREAD/ and ~/scratch/12au-taread/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12au_open/r900.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12au-taread/block298.json: tag R900; transcribed = the commit's UTC
        date; item "item 0 of the 12au-TAREAD brief"; made_by PI; made_date 2026-12-22;
        session 12au; sentence form model, followed "12au-TAREAD brief"; prev_ends R899;
        and the three values between the markers, each without the eight leading spaces,
        on one line:
        ----- BEGIN 298 beside -----
        r900.txt and the brief file it orders
        ----- END 298 beside -----
        ----- BEGIN 298 report -----
        the PI's words "Agree with your recommendations on Q1 and Q2" and the 12au-OPEN final report (item 0 `1c836142366b6a7768ca79d67119ddb2e04fa0fb`; evidence `118f3c9847a610352916a9736a9bfa915fd99788`)
        ----- END 298 report -----
        ----- BEGIN 298 report_short -----
        the PI's words "Agree with your recommendations on Q1 and Q2" and the 12au-OPEN final report (item 0 1c83614; evidence 118f3c9)
        ----- END 298 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed. What the append and the
        check print is quoted beside R3's.
    1c. 12au_TAREAD/brief_12au_TAREAD.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AU-TAREAD line, one trailing newline, written once by program;
        sha256, bytes and lines straight after, reported (R784(g)(v)).
    1d. The item-0 check, from the library (R890(c)), its per-commit values from its
        arguments or the files it checks (R742(b)). Item 0 appends one block to the plan
        and adds two files; it removes nothing.
        (i) O1: the staged set is exactly three: M the plan; A 12au_open/r900.txt; A
            12au_TAREAD/brief_12au_TAREAD.md. O2 over those three: nothing else, ignored
            files not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 298 and R900; the last line is
            "The decision log in this file ends at R900."; --check-plan prints
            "byte-identical True" and exits 0; the numstat is read into the evidence
            (R772(c)).
        (iii) By hand: r900.txt has Section 1's sha256 and the brief file 1c's.
        (iv) O3, by files and never by a directory that gains a file (12au_open/ gains
            one): the three rules files, and every file docs/session-reports/tools/,
            12au_open/, 12as_WBREAD/ and 12ap_RELANE/ hold at HEAD, the list taken from
            git ls-tree at HEAD, have HEAD's blob ids; ignored files not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds: the appended bytes, r900.txt, the brief file, and the
            three paths as a path list. EXPECTED, to be measured: no hit. By hand, for a
            hit: its whole token is sought as a fixed string in the files tracked at
            HEAD; a token the record holds is a reading; one it does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (v)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
        The report lists the hand assertions as hand-written.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on cd7ef8298a93e4718b0b90cf9ef7e808321042b3's (one ruling and
        the brief file). Push; level. The ledger row in ~/claude-config: staged names
        printed first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)),
        other lanes' rows it carries counted and named (R654(d)); push; level. A failing
        or crashing check = STOP, nothing committed (R705(d), R763(c)); the files are
        left as they stand on disk and reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The rows (X2): for each of the seven, from the lane list: class, package, state,
        lane and unit key, and every other row with the same unit key, with its lane
        (FL9); from the plan, found by its first cell: the row's text whole, with its
        dated notes.
    2b. The places (T2), each quoted at HEAD.
    2c. The fix files (T3) and their reach (T4, X3).
    2d. The FL3 shape (T5) and FL2's facts (T6), then the verdict (T7).
    2e. For INT-ad12-3, beside the above: whether a change to tests/test_background.py
        alone would stop the write its row describes, with the lines of that test and of
        engine/utils/background.py that decide it quoted; and, for each of
        data/my_review, data/myreview and data/review, a listing and nothing more:
        whether it exists, how many entries it holds, its bytes, its newest
        modification time, how many files git tracks under it, and what git
        check-ignore prints for it. Nothing there is opened, moved or removed.
    2f. What the package's suite run (FL5) will stand on, a reading: for each TEST fix
        file, the number of ids 12au_open/gate_12au_open/collected_ids.txt holds for it;
        whether the fix would add, rename or remove ids, CC's judgement; and a grep of
        tests/ for each fix file's name read as text or pinned by hash, each hit quoted.
    2g. What the package's program check (FL4) will stand on, measured now and changed by
        nothing: the pin tuples by 12l_U04/pin_tuples.py with both arguments, byte-equal
        to 12at_close/pin_tuples_close.json or not; and the engine tree against
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 on the five engine paths.

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12au_TAREAD/:
    12au_TAREAD.md; rows_12au_taread.tsv, one line per place and one per fix file (row
    id, unit key, file, line number, the line, kind, reached or not and by which seeds,
    FL3 shape, FL2's facts, verdict); and every program that computed a figure. The
    read-out's sections: (1) the blocking answers first: rows by verdict and by FL3
    shape, each row on one line with its fix files; (2) each row in turn: its text, its
    places, its fix files, the test it would need in words, FL2's facts; (3) 2e; (4) 2f;
    (5) 2g; (6) method; (7) findings: any row found mis-described, already met, or
    holding a place 12as_WBREAD's table did not see, listed and not acted on; (8) what
    could not be established without running a test. It recommends nothing as decided.
    Before the commit every file to be staged is read by O8, the whole-components rule,
    with B4's needle list and no other needle; a hit whose whole token the record does
    not hold = that file is not staged and the commit waits for a ruling; negative
    control, the same read over a scratch copy of the read-out with one needle's own
    text planted must report a hit, else UNPROVEN = STOP. The step-3 check, from the
    library: O1, the staged set is exactly the files this step names, every one as A;
    O2; O3 by files, every file under engine/, tests/, scripts/, analysis/ and
    review_specs/ that holds a place or is a fix file at HEAD has HEAD's blob id; one
    negative control, O1 given one path more does not hold. <check> && <commit>, one
    line, after one dry run; docs(session-reports) scope (R751(e)); the message modelled
    on 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c's. Push; level. The fingerprint compared
    once after the push, by the command the 12au-OPEN step 4c used, IDENTICAL. The ledger
    row as at 1e.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: one commit that passed 1d in one chain, its four controls having failed as
      planted; r900.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: every one of the seven rows has its places, its fix files with a kind from
      the program, an FL3 shape, FL2's facts and a verdict.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths changed; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any fix, edit, test or branch; any pytest run; any row marked, closed,
  moved, re-laned or noted; any ruling or recommendation on the package or on a row's
  lane; the package brief; any gate; any edit to a tool, to the lane list or to the
  reach program; any rules-file change; any plan line but item 0's; removing the three
  directories of 2e or anything else under data/; deleting or moving anything under
  ~/scratch; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12au-taread/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A program
  that decides a kind or a reach reads files as text and syntax trees only; nothing
  under engine/, scripts/, analysis/ or tests/ is imported or executed by this read but
  12l_U04/pin_tuples.py's own imports at 2g. A count arrived at by eye is said to be so.
  T2 to T7 are this read's only.

FINAL REPORT FORMAT: plain sentences first: for each of the seven rows, in one line,
  what its fix touches, whether a test can fail first, and anything that would keep it
  out of a fast package. Then step 0's items as held or not; item 0: the ruling file's
  and the brief file's sha256, bytes and lines, the rendered header, what the append
  and the check printed, R3's figures beside the box's, the check's result lines, its
  hand assertions named and its four controls, the commit, its staged names and its
  ledger commit; then the read-out's sections (1) to (8) in short, each figure quoted
  from its output; the O8 read, its hits and its control; the step-3 commit, its staged
  names and its ledger commit; the fingerprint line. Then findings and CC's own
  departures, numbered, anything in R1 to R4 or X1 to X3 the box contradicts among
  them. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false = STOP before item 0. A 1a mismatch, a refused
  render or append, or a failing, crashing or unproven check = STOP before its commit.
  An O8 hit the record does not hold = that file is not staged and the report says so.
  An expectation mismatch (X1 to X3), a row that is not OPEN, and a read that is not
  possible are reported and the run continues. A spec premise that does not survive
  contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the package or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AU-TAREAD

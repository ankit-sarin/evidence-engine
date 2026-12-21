CLAUDE CODE

================================================================================
SECTION 1 — THE RULINGS TO TRANSCRIBE (R893 and R894; not in the decision log)
================================================================================

R893 and R894 are transcribed at item 0 of the brief below, by transcribe_ruling.py, as
Blocks 291 and 292. Below are two pairs of marker lines, each marker a whole line that
begins "===== BEGIN" or "===== END" and names its file. The lines between a pair,
exclusive of the two markers, are the byte content of that file. Write each file by
program from those lines exactly, one trailing newline; never retype it. The architect's
independent hashes (R684(e)):
  r893.txt: sha256 b5da5d71c7593d68d720c6002c3c41b4e9ef8ca2084ff11adba4ecc3de7c1cfa,
            7303 bytes, 87 lines.
  r894.txt: sha256 edd2362df73b2e83d6f3ad514b87d1f317de715ff1ee1366fa6a695984b44e92,
            2056 bytes, 29 lines.
Each ruling was first pasted with a resume after it; neither resume is part of its file.

===== BEGIN r893.txt =====
RULING [evidence-engine 12as-R893] — the 12as-OPEN report accepted; its gate, 1207.10 s,
  enters the series as confounded, in the PI's words; the 12as-GATEREAD stop upheld and its
  scan re-scoped; the read-out committed as written on (c)'s checks
STATUS: PI ruling, 2026-12-21 UTC, session 12as, on architect recommendation, on the PI's
  words "confounded (option 1)," and on the 12as-OPEN final report (item 0
  995fe4483e7f1c027d8a4d4e735e8f3d521f1eaf; evidence
  76aa2ef592fc8b9f715a6dfef9c30d2337b564af) and the 12as-GATEREAD stop report (item 0
  400b7a629b4f10734ed3563a6d1ee0bb55b4e094; step 3 not committed). Transcribe at the next
  item 0 by transcribe_ruling.py, in the block after R892's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12as-OPEN final report, quoted; wrapped lines joined):
    "It exited 0: 0 DIFF, 0 EXCUSED, 9 READING lines.";
    "Wall time: 1,207.10 s, inside 1,014–1,238 s."; "Ledger: commit 33256e8";
    "Ledger commit af2d4bd."; "The needle count is 23, not 24".
  MEASURED (the 12as-GATEREAD stop report, quoted; wrapped lines joined):
    "The four processes were another lane's batch jobs; none was this session's own.";
    "20 diagnostic units of another lane started in the window.";
    "the other lane's diagnostic units, 2169.8 s from the reads and journal (1.74 cores)";
    "J's unit was stopped at 21:45:35, 5 min 55 s before the launch.";
    "No full suite of another lane and no encode appear in the record; 0 s of other lanes' test runs.";
    "The launch was not at the bound of a hold.";
    "2893 phases in both, +75.36 s"; "For 12ar-OPEN the sum is +33.15 s.";
    "The read-out (~/scratch/12as-gateread/12as_GATEREAD.md, 271c7b7d…6613, 15,696 B, 171 lines)";
    "193 needles (23 from the list, plus process_detail tokens) gave 279 hits: 266 readings and 13 not held.";
    "All 13 are generic tokens from process_detail.txt, none from the needle list".
  READ (the architect's clone of origin main at 400b7a629b4f10734ed3563a6d1ee0bb55b4e094):
    its parent 76aa2ef592fc8b9f715a6dfef9c30d2337b564af;
    12as_GATEREAD/brief_12as_GATEREAD.md and 12as_open/brief_12as_OPEN.md byte-identical to
    the architect's copies; 12as_GATEREAD/ holding the brief file alone;
    12as_open/gate_12as_open/gate_wall.txt reading "wall: 1207.100389431 s".
  READ (the PI's message stamped 2026-12-21 22:59 UTC, and the architect's message it
    answers): his words in STATUS; the two options and the recommendation as put, in (b).
  INFERRED — BLOCKING (verified before (c) is carried out; false = STOP, nothing
    committed): the read-out in scratch is the file the stop report measured, and each of
    the thirteen tokens is of a kind (c) names. The architect has not read the read-out or
    the tokens; the report describes them.

R893(a) — The 12as-OPEN final report is accepted as committed: item 0 995fe44 (Block 290;
  r892.txt and the lane-line copy; the brief file), ledger 33256e8; the evidence 76aa2ef
  (the script's one run at the pinned bytes, exit 0, no difference; the read of long jobs;
  the gate; twenty-four files, none held out), ledger af2d4bd. Its findings 1 to 5 are
  readings; the needle list holds 23 lines, and the 24 of the brief's E1 was carried from
  an earlier report. One error of the architect's, the first of session 12as: the brief's
  3a listed a process seen in one read only if it was more than 15 minutes old, so a
  young process beside the gate was not listed.
R893(b) — The gate: the PI's ruling, in his words "confounded (option 1),". As put, each
  on one line:
  ----- BEGIN the two options and the recommendation as put -----
  1. **Confounded.** It stays in the series as the sixteenth, with the batch series named by kind, and stays out of the mean. The band remains 1,014–1,238 s. The cost is that seven of sixteen gates are then confounded, and the band rests on gates from 14 to 18 December.
  2. **Clean.** It enters the mean, which becomes 1,148.76 s, and the closeout's band would be about 1,034–1,263 s. The cost is that the mean absorbs a push from 1.74 cores of someone else's load, and the same kind of load is treated differently from J.
  I recommend 1. *Confidence: high.* You sorted J by what ran beside the gate, not by the size of the effect, and this load was more than twice J's. Nothing is re-run under either option.
  ----- END the two options and the recommendation as put -----
  The gate of 12as-OPEN, 1207.10 s, is a standard gate and enters this host state's
  series, its sixteenth, as confounded: a series of batch units of another lane, twenty
  of them started inside its window, ran beside it from before its launch to after its
  exit, as the 12as-GATEREAD read-out describes. It does not enter a mean. The band in
  force stays 1014–1238 s (R892(b)). The series has sixteen members, seven confounded.
  R864(a)'s three tests are met and its lines did not settle this case; it is ruled for
  this gate and adds no line to R864(a).
R893(c) — The 12as-GATEREAD stop is correct: the brief's read found tokens the record does
  not hold, and CC held the commit. The cause is the architect's, the second error of
  session 12as: the brief made every string of process_detail.txt longer than three
  characters a needle, ordinary words and times among them. The read is re-scoped for
  this commit. The read-out is committed as written when all of these hold, each printed:
  its sha256 in scratch is the one the stop report printed, beginning 271c7b7d and ending
  6613, at 15,696 bytes and 171 lines; no needle of the list of 23 has a hit whose whole
  token the record does not hold, read from the evidence the stop's read wrote; and each
  of the thirteen tokens, printed whole, is one of these kinds: a time or a date; a
  duration; an English word with punctuation attached; the name of a unit of the system
  manager, not of a user manager; the word tailscaled with punctuation attached. A token
  of any other kind, or one that names a path, a project, a unit or a file of another
  lane = STOP, nothing committed, the token not printed. Otherwise the read-out is copied
  back to 12as_GATEREAD/12as_GATEREAD.md, hashed equal, and step 3 of the 12as-GATEREAD
  brief is made as written from its check on: O1, O2, the control, the commit, the push,
  the fingerprint, the ledger row. process_detail.txt stays in scratch and is listed
  beside the held files at the closeout, by path and hash.
R893(d) — Readings, and what is carried. CC's finding 1 of the stop report is a reading and
  goes to the tools list with the launcher's snapshots: the 3a read marked every
  descendant of this session's ancestors as this session's, the login's editor server
  among them. Its departure 3, the unstaged read-out moved to scratch, is accepted.
  Finding 4 is a reading. Carried to the PI, with the launcher change: whether R864(a)
  names a series of batch jobs of another lane, in his words. Carried to the cross-lane
  items and Run 7's confounder statement: another lane's batch series beside a run, and
  the two memory kills inside that lane's own units. The count for session 12as so far:
  one stop, this one, on a term of the architect's; two errors of the architect's ((a);
  (c)). This ruling states no standing rule and changes none.
===== END r893.txt =====

===== BEGIN r894.txt =====
RULING [evidence-engine 12as-R894] — the 12as-GATEREAD-R2 stop upheld; R893(c)'s kinds
  gain the bare English word; the read-out committed as written
STATUS: PI ruling, 2026-12-21 UTC, session 12as, on architect recommendation, on the
  12as-GATEREAD-R2 stop report (nothing committed; HEAD
  400b7a629b4f10734ed3563a6d1ee0bb55b4e094). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R893's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12as-GATEREAD-R2 stop report, quoted; wrapped lines joined):
    "Check 1 held"; "Check 2 held"; "Check 3 did not hold.";
    "The two tokens at lines 124 and 153: a bare English word, which is none of the five kinds.";
    "It is in no committed file."
  INFERRED — BLOCKING (verified before (a) is carried out; false = STOP, nothing
    committed): the two tokens are one ordinary English word that names no path, project,
    unit or file of any lane. The architect has not read the read-out.

R894(a) — The stop is correct: a token fitted none of R893(c)'s kinds, and CC held the
  commit. The cause is the architect's, the third error of session 12as: R893(c) wrote
  "an English word with punctuation attached" where the stop report's own list held a
  word with none. R893(c)'s kinds gain one: an ordinary English word with nothing
  attached, which names no path, project, unit or file of any lane. Such a token is
  printed whole. With the two tokens so classed and printed, and the other eleven as the
  stop report classed them, R893(c) is carried out from its copy-back on: the read-out
  copied back to 12as_GATEREAD/12as_GATEREAD.md and hashed equal to
  271c7b7dbe99bbe8a6d0c96143e0025ea1d7f6f909c2642e90a3d3a5d3b86613; the 12as-GATEREAD
  brief's step-3 check, commit, push, fingerprint and ledger row. Checks 1 and 2 stand as
  measured and are not run again unless a file has changed. The count for session 12as so
  far: two stops, each on a term of the architect's; three errors of the architect's. This
  ruling states no standing rule and changes none.
===== END r894.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12as-WBREAD] — read-only: the package read (Phase A) of the wording
  batch, the first fast package. Item 0 first (SL2's dated line; R893 and R894 as Blocks
  291 and 292; this brief committed as pasted). Then one read-out over the batch's 29
  rows. No row is fixed, marked, closed, moved or noted. STOP for the architect.
PURPOSE: R869(d) keeps one Phase A read-out per package for both lanes. This one puts on
  disk, for the package brief that follows, where each row's wording stands at HEAD and
  whether its fix can be made in comments, docstrings and documents alone (FL4). It
  measures; it fixes nothing and recommends no ruling. Operational: two docs commits and
  reads. No engine, test, script or tool change. No gate, no pytest run, no model call,
  no live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12as-OPEN and 12as-GATEREAD, continuing. If this block as
  pasted does not end with the line STOP-12AS-WBREAD, it arrived cut off: write nothing
  and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (the dated line put in and Blocks 291 and 292
  appended by the tool; nothing else); 12as_open/ (two new files, r893.txt and r894.txt);
  a new directory 12as_WBREAD/ (brief_12as_WBREAD.md at item 0; the read-out, its table
  and its programs at step 3); ~/scratch/12as-wbread/ (new); the claude-config ledger (one
  commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; every
  file under engine/, tests/, scripts/, analysis/, review_specs/ and data/ (read, never
  edited); the three rules files and every tool (not one byte); every earlier evidence
  directory's files; 12ap_RELANE/ and 12ap_SORT/ (read and run, never edited);
  ~/scratch/12as-gateread/ and ~/scratch/12ar-ctrl/ (read, never edited); the held files
  (not opened); ollama.service (no model call).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped. The read-out's
  form is 12ap_P1READ/12ap_P1READ.md's (a package read with its table beside it), with the
  deltas TERMS states; one read, not two. Read from the rules file before step 0, whole:
  R869(b), R869(d), R872(a) and R890(c).

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  15:18 America/Los_Angeles (UTC-08:00), which is 23:18 UTC on Monday 2026-12-21; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Within 15 minutes of an opening no commit is made: hold and resume after 10:35
  UTC; the reads may go on in scratch. Every date and opening is read from date -u. Each
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the render; its made date is the ruling's own, 2026-12-21. The dated line's date
  is the date of the architect's read-out, 2026-12-21, and does not move with the commit.

TERMS (task-only):
  T1. The rows: the 29 that 12ap_RELANE/lanes_12ap_relane.py's report prints as the
      wording batch from 12ap_RELANE/lanes_12ap_relane.tsv, the lane list of record (FL1).
      They are, as the architect read them: A-4a, A-5, A-8, A-9, HK-ROOTDB, HK-12C,
      HK-ARCH, HK-WITHMODEL, INT-g12-3, INT-g12-5, INT-i12-40, INT-i12-78, INT-i12-79,
      INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-85, INT-i12-86, INT-i12-88, INT-i12-89,
      B12, C38, I20, INT-l12-5, INT-l12-21, INT-m12-3, INT-m12-5, INT-p12-1 and INT-ad12-3.
      The tool's list governs; a difference from these 29 is a finding.
  T2. A place: one location at HEAD where a row's wording stands or where its fix would
      go, given by file, line number (a reading) and the line quoted. Its kind is decided
      by a program, never by eye: for a .py file, from the tokens and the syntax tree,
      COMMENT (a comment token), DOCSTRING (the first statement of a module, class or def
      when it is a string), STRING (any other string literal) or CODE (any other line);
      for any other file, DOCUMENT when it lies under docs/ or is a .md or .txt file that
      no code under engine/, scripts/ or analysis/ names, else OTHER. Nothing under
      engine/, scripts/ or analysis/ is imported or executed to decide it.
  T3. A docstring in use: a DOCSTRING place whose text something reads when it runs. The
      program reports, for each DOCSTRING place, whether its file holds the name __doc__
      and the line that holds it. A place so marked is DOCSTRING-IN-USE.
  T4. A row's verdict, one of: WORDING-ONLY (every place is COMMENT, DOCSTRING or
      DOCUMENT, and none is DOCSTRING-IN-USE); NEEDS-WORKING-LINE (a place is STRING, CODE,
      OTHER or DOCSTRING-IN-USE, the place named); ALREADY-MET (the finding no longer
      holds at HEAD, the line that shows it quoted); UNCLEAR (what the row asks cannot be
      placed, and why). The kinds are the program's; which places belong to a row, and
      ALREADY-MET and UNCLEAR, are CC's judgement and are said to be so.
  T5. The proposed fix: for each place of a WORDING-ONLY row, the words CC would put
      there, in the table and nowhere else. It is a proposal for the package brief; it is
      not applied, and no file but this brief's own outputs is written.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12as-GATEREAD-R3 final report, quoted; wrapped lines joined):
    "Commit: c9b52068218a49985902676c2ea1df8326cfd2c2 (parent 400b7a6).";
    "Ledger: commit 0f2ed824a5d751e91496c9c21840f7439121cc62, carrying no other lane's row.";
    "r894.txt: sha256 edd2362df73b2e83d6f3ad514b87d1f317de715ff1ee1366fa6a695984b44e92, 2,056 bytes, 29 lines, equal to Section 1's hash."
  READ (the architect's clone of origin main at c9b52068218a49985902676c2ea1df8326cfd2c2):
    R1. The plan: sha256 586cfc6c1ba4798d3ea26edb7124ae05b3cacc0eb11da51a71908550d5d06d8b,
        4734871 bytes, 29628 lines, last line "The decision log in this file ends at R892.",
        last block 290. In it 290 lines begin "**Block ", 247 begin
        "The decision log in this file ends at R", 36 begin "*Dated ", 4 begin
        "*Dated line, no note (R869(c), SL2), " and 218 are six-cell rows whose first cell
        begins "INT-". The rules files are as the 12as-OPEN brief's R2 has them.
    R2. 12as_open/ holds twenty-five files and 12as_GATEREAD/ two; there is no
        12as_WBREAD/. 12as_GATEREAD/12as_GATEREAD.md is
        271c7b7dbe99bbe8a6d0c96143e0025ea1d7f6f909c2642e90a3d3a5d3b86613.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-21 and
        the brief file a stand-in: the dated line went in directly above the last line;
        the appends printed "appended Block 291 (R893): +98" and
        "appended Block 292 (R894): +40"; --check-plan printed
        "Block 291 (R893): byte-identical True; generated 12793 B, plan 12793 B" and
        "Block 292 (R894): byte-identical True; generated 3898 B, plan 3898 B"; the plan
        then had 29767 lines and 4751746 bytes, sha256
        8d94451fd98937f64bcbfd95e0da674eebfc856201d2e75cd47286b3f4ad8333 (it holds the
        date), and ended "The decision log in this file ends at R894."; git diff --numstat
        read 139 and 0 for the plan. Every term of 1e was run on it through checklib.py at
        the pinned bytes and held: O1 on the four paths; O2; O4's insertion, one place;
        O4's append, 16691 B; O5, 290 to 292, 247 to 249, 36 to 37, 4 to 5, 218 to 218 and
        1 to 1; O3 over forty-one files. Four of 1e's five controls did not hold, as
        planted. NOT RUN: (v) and its control; the architect does not have the needle
        list. Readings; the box's figures govern.
    R4. 12ap_RELANE/: lanes_12ap_relane.tsv is
        e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4;
        lanes_12ap_relane.py
        6c918e39455bff511388e1abe0d312112e0111e2ec5a3dd2fb6e72733db95f32;
        reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        reach_12ap_relane.tsv
        903868074cdb998859b4fa743b9f2eaaab81606ea9512751eae344129e06b9c8. Run in the
        clone, the lane tool's report printed
        "FAST rows whose targets are all WORDING or NONE in both reads (the wording batch): 29 (0 / 0 / 29); WORDING-ON-PATH among them 15"
        and T1's 29 ids after it. The architect did not run the reach program.
    R5. The rules file's R869(d) reads, in part:
        "R607's "one Phase A read-out per package covering every row in it" stands for both lanes".
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is c9b52068218a49985902676c2ea1df8326cfd2c2, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values.
    B2. ~/scratch/12as-gateread/r893.txt and r894.txt have Section 1's two hashes.
    B3. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; 0f2ed824a5d751e91496c9c21840f7439121cc62 is HEAD or an
        ancestor of it, and each commit after it is classed as the 12as-OPEN brief's I2
        classed them.
    B4. The four files of R4 have R4's hashes.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's; with the commit on 2026-12-22 UTC the
        byte and line figures hold and the plan's sha256 differs.
    X2. The lane tool prints T1's 29 ids and no other; each row's state in the plan is
        OPEN.
    X3. The reach program, run as its own usage says into ~/scratch/12as-wbread/, writes
        a table byte-equal to 12ap_RELANE/reach_12ap_relane.tsv, the engine tree being
        300d3b6's. If the engine tree has moved since that table was made, say so; the
        new table is then the one 2d reads, and the difference is a finding.

CONTRACT (steps, in order; evidence under ~/scratch/12as-wbread/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; 12as_WBREAD/ and ~/scratch/12as-wbread/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12as_open/r893.txt and 12as_open/r894.txt: for each, the lines between its markers
        in Section 1, taken from this paste by program, one write, hashed straight after
        against Section 1's hash (R738(b)), and equal to its scratch copy of B2. A
        mismatch = STOP (R739(b)).
    1b. The dated line (R872(a)), put in first: the one line between the markers, without
        the eight leading spaces, inserted just above the plan's last line, found by its
        content. The plan as it then stands is copied to
        ~/scratch/12as-wbread/plan_after_dated_line.md and hashed.
        ----- BEGIN the dated line -----
        *Dated line, no note (R869(c), SL2), 2026-12-21, session 12as:* the 12as-GATEREAD-R3 final report (read-out `c9b52068218a49985902676c2ea1df8326cfd2c2`) is accepted; nothing to decide.
        ----- END the dated line -----
    1c. Then the blocks. ~/scratch/12as-wbread/block291.json and block292.json. In both:
        transcribed = the commit's UTC date; item "item 0 of the 12as-WBREAD brief";
        made_by PI; made_date 2026-12-21; session 12as; sentence form model, followed
        "12as-WBREAD brief". For 291: tag R893, prev_ends R892. For 292: tag R894,
        prev_ends R893. The values between the markers, each without the eight leading
        spaces, on one line:
        ----- BEGIN 291 beside -----
        Block 292, the dated line, r893.txt, r894.txt and the brief file it orders
        ----- END 291 beside -----
        ----- BEGIN 291 report -----
        the PI's words "confounded (option 1)," and the 12as-OPEN final report (item 0 `995fe4483e7f1c027d8a4d4e735e8f3d521f1eaf`; evidence `76aa2ef592fc8b9f715a6dfef9c30d2337b564af`) and the 12as-GATEREAD stop report (item 0 `400b7a629b4f10734ed3563a6d1ee0bb55b4e094`; step 3 not committed)
        ----- END 291 report -----
        ----- BEGIN 291 report_short -----
        the PI's words "confounded (option 1)," and the 12as-OPEN final report (item 0 995fe44; evidence 76aa2ef) and the 12as-GATEREAD stop report (item 0 400b7a6; step 3 not committed)
        ----- END 291 report_short -----
        ----- BEGIN 292 beside -----
        Block 291, the dated line, r893.txt, r894.txt and the brief file it orders
        ----- END 292 beside -----
        ----- BEGIN 292 report -----
        the 12as-GATEREAD-R2 stop report (nothing committed; HEAD `400b7a629b4f10734ed3563a6d1ee0bb55b4e094`)
        ----- END 292 report -----
        ----- BEGIN 292 report_short -----
        the 12as-GATEREAD-R2 stop report (nothing committed; HEAD 400b7a6)
        ----- END 292 report_short -----
        Each block rendered to stdout and its header read as one sentence; then --append
        and --check-plan for 291, then for 292. A refusal = STOP, nothing committed. What
        the appends and the checks print is quoted beside R3's.
    1d. 12as_WBREAD/brief_12as_WBREAD.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AS-WBREAD line, one trailing newline, written once by program;
        sha256, bytes and lines straight after, reported (R784(g)(v)).
    1e. The item-0 check, from the library (R890(c)). Item 0 puts one line into the plan,
        appends two blocks to it and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12as_open/r893.txt; A
            12as_open/r894.txt; A 12as_WBREAD/brief_12as_WBREAD.md. O2 over those four:
            nothing else, ignored files not examined.
        (ii) O4's insertion: plan_after_dated_line.md is HEAD's plan with one run of one
            line put in; it holds, the number of places not asserted. By hand: that line
            is byte-equal to 1b's, and the line after it is HEAD's last line. O4's append:
            the staged plan begins with plan_after_dated_line.md's bytes. O5, between
            HEAD's plan and the staged plan: lines beginning "**Block " change by two;
            lines beginning "The decision log in this file ends at R" by two; lines
            beginning "*Dated " by one; lines beginning
            "*Dated line, no note (R869(c), SL2), " by one; six-cell rows whose first cell
            begins "INT-" by none; the line "## Decision log" by none. By hand: the two
            new block lines are for 291 and R893 and for 292 and R894, in that order; the
            last line is "The decision log in this file ends at R894."; --check-plan
            prints "byte-identical True" and exits 0 for each block; the numstat is read
            into the evidence (R772(c)).
        (iii) By hand: r893.txt and r894.txt have Section 1's two hashes and the brief
            file 1d's.
        (iv) O3, by files and never by a directory that gains a file: the three rules
            files, and every file docs/session-reports/tools/, 12as_open/ and
            12as_GATEREAD/ hold at HEAD, the list taken from git ls-tree at HEAD, have
            HEAD's blob ids; ignored files not examined.
        (v) O8, the whole-components rule, with the needle list
            ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle, over what
            this item 0 adds: the dated line, the appended bytes, the two ruling files,
            the brief file, and the four paths. EXPECTED, to be measured: no hit. By hand,
            for a hit: its whole token is sought as a fixed string in the files tracked
            at HEAD; a token the record holds is a reading; one it does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a fifth path does not hold;
            O4's append given plan_after_dated_line.md with one byte changed does not
            hold; O4's insertion given HEAD's plan with two lines put in does not hold; O5
            for "**Block " given a declared change of three does not hold; (v)'s read
            with one needle's own text planted reports a hit. One that does not fail =
            UNPROVEN = STOP.
        The report lists the hand assertions as hand-written.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on d0ebd194b3e65b80452889c4463f0d8a0f1e65db's (a dated line
        and a block). Push; level. The ledger row in ~/claude-config: staged names
        printed first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)),
        other lanes' rows it carries counted and named (R654(d)); push; level. A failing
        or crashing check = STOP, nothing committed (R705(d), R763(c)); the files are
        left as they stand on disk and reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The row list: the lane tool's report run on the lane list of record, its
        wording-batch lines set beside T1's 29 (X2). For each row, from the lane list:
        class, package, state, lane, its WORDING-ON-PATH mark and its unit key; and from
        the plan, found by its first cell: the row's text whole, with its dated notes.
        A row the plan gives as other than OPEN is listed and not read further.
    2b. FL9: for each of the 29, every other row of the lane list with the same unit key,
        with its lane. A unit that holds a SLOW row is named; by FL9 its rows go slow.
    2c. The places (T2, T3): for each row, every place, each with its kind from the
        program. HK-ARCH's places are every documentation line its row and its dated
        notes name, each as its own place.
    2d. Reach: for each place in a .py file, whether the def that holds it, or its
        module level, is REACHED in the reach table (X3), and by which seeds; and the
        lane list's WORDING-ON-PATH mark for the row beside it.
    2e. The verdict (T4) and, for WORDING-ONLY rows, the proposed fix (T5).
    2f. What the package's program check (FL4) will stand on, measured now and changed by
        nothing: the pin tuples by 12l_U04/pin_tuples.py with both arguments, byte-equal
        to 12ar_close/pin_tuples_close.json or not; the engine tree against
        300d3b65389cb2666f1e79bef74252ee060ac809 on the five engine paths; and, for each
        .py file that holds a place of a WORDING-ONLY row, whether the file's syntax
        tree with every docstring taken out is equal before and after the proposed fix
        applied to a scratch copy, the repository's file untouched. The same comparison
        on one scratch copy with one working line changed must read "not equal"; if it
        reads "equal" the comparison is UNPROVEN and said so.
    2g. Whether any place lies in a file that a test reads as text or pins by hash (a
        grep of tests/ for the file's name and for the words to be changed), each hit
        quoted. A reading for the package's suite run (FL5).

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12as_WBREAD/:
    12as_WBREAD.md; rows_12as_wbread.tsv, one line per place (row id, class, package,
    unit key, lane-list mark, file, line number, the line, kind, in use or not, reached
    or not and by which seeds, verdict, the proposed fix); and every program that
    computed a figure. The read-out's sections: (1) the blocking answers first, computed:
    rows by verdict; the WORDING-ONLY rows listed; the NEEDS-WORKING-LINE rows with the
    place that makes them so; the ALREADY-MET and UNCLEAR rows with their lines; (2) 2b's
    units; (3) places by kind and by reach; (4) 2f's three results; (5) 2g; (6) method;
    (7) findings: any row found mis-described, already fixed another way, or holding a
    place the lane list did not see, listed and not acted on; (8) what could not be
    established read-only. It recommends nothing as decided. Before the commit
    every file to be staged is read by O8, the whole-components rule, with the needle
    list of (v) and no other needle; a hit whose whole token the record does not hold =
    that file is not staged and the commit waits for a ruling; negative control, the
    same read over a scratch copy of the read-out with one needle's own text planted
    must report a hit, else UNPROVEN = STOP. The step-3 check, from the library: O1, the
    staged set is exactly the files this step names, every one as A; O2; O3 by files,
    every file under engine/, tests/, scripts/, analysis/ and review_specs/ that holds a
    place has HEAD's blob id; one negative control, O1 given one path more does not
    hold. <check> && <commit>, one line, after one dry run; docs(session-reports) scope
    (R751(e)). Push; level. The fingerprint compared once after the push, by the command
    the 12as-OPEN step 4c used, IDENTICAL. The ledger row as at 1f.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: one commit that passed 1e in one chain, its five controls having failed as
      planted; both ruling files at the architect's hashes; pushed, level; the ledger
      row.
  G3. Step 2: every one of the 29 rows has a verdict, every place a kind from the
      program, and 2f's comparison is proved or said to be unproven.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths changed; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any fix, edit or branch; any row marked, closed, moved, re-laned or noted;
  any ruling or recommendation on the package; the package brief; any gate or pytest
  run; any edit to a tool, to the lane list or to the reach program; any rules-file
  change; any plan line but item 0's; deleting or moving anything under ~/scratch;
  either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12as-wbread/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A program
  that decides a kind reads files as text and syntax trees only. A count arrived at by
  eye is said to be so. T2 to T5 are this read's only.

FINAL REPORT FORMAT: plain sentences first: how many of the 29 rows can be fixed in
  wording alone, how many cannot and why, and anything that would change the package.
  Then step 0's items as held or not; item 0: the two ruling files' and the brief
  file's sha256, bytes and lines, the rendered headers, what the appends and checks
  printed, R3's figures beside the box's, the check's result lines, its hand assertions
  named and its five controls, the commit, its staged names and its ledger commit; then
  the read-out's sections (1) to (8) in short, each figure quoted from its output; the
  O8 read, its hits and its control; the step-3 commit, its staged names and its ledger
  commit; the fingerprint line. Then findings and CC's own departures, numbered,
  anything in R1 to R5 or X1 to X3 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false = STOP before item 0. A 1a mismatch, a refused
  render or append, or a failing, crashing or unproven check = STOP before its commit.
  An O8 hit the record does not hold = that file is not staged and the report says so.
  An expectation mismatch (X1 to X3), a row that is not OPEN, and a read that is not
  possible are reported and the run continues. A spec premise that does not survive
  contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the wording batch or any other brief. Await the
  next brief or ruling in this session.
  STOP-12AS-WBREAD

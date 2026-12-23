CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R905; not in the decision log)
================================================================================

R905 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 303.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r905.txt. The lines between them, exclusive of
those two, are the byte content of r905.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r905.txt: sha256
118ad90f829fa941133b7b008471064ff0c4b28ce73819f6b449d25480eb05ea, 8611 bytes with its
line ends, 98 lines, one trailing newline. The ruling holds marker lines of its own
inside R905(c), each beginning with two spaces and five hyphens; they are lines of the
file, and neither of this section's two marker lines is the start of one of them.

===== BEGIN r905.txt =====
RULING [evidence-engine 12av-R905] — the 12av-OPEN report accepted; its gate, 1144.90 s,
  enters the series with nothing beside it; the architect's wrap rule approved with three
  limits; R902(d) joins the rules list; next, the read of a first package of five Class 1
  rows
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "B. Approve with the three limits added (recommended)." and the 12av-OPEN final
  report (item 0 599590af129ad086b7ccec302659c3fb3211dbb3; evidence
  b3bec7e316301d29483e74a904d3171512252e6b). R864(a)'s lines settle the gate, so that
  decision was not put to the PI. Transcribe at item 0 of 12av-C1READ by
  transcribe_ruling.py, in the block after R904's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-OPEN final report, quoted; wrapped lines joined):
    "Commit: 599590af129ad086b7ccec302659c3fb3211dbb3, parent 9c74930.";
    "Ledger: 4cb4fdd899afe512e0691314a5ca9ed626d91ebf, one row, none of another lane's.";
    "Result: exit 0; DIFF 0, EXCUSED 0, READING 16, REFUSED 0; stderr empty.";
    "Hold: not needed. The snapshot matched one process, another lane's long-running uvicorn.";
    "Ids: 0 / 0. Wall: 1144.896 s, exit at 05:16:14 UTC, with 3,828 tests selected.";
    "Durations: no phase slower by more than 10 s; the largest increase is 0.23 s.";
    "Other lanes' other test runs: none seen, so 0 s together.";
    "Launched at a hold's bound: no.";
    "J: not present at either read.";
    "Commit: b3bec7e316301d29483e74a904d3171512252e6b, parent 599590a, 05:17:05 UTC.";
    "Ledger: fd68d01e655ab5118a9cac3707df431b5ddec3c4, one row, none of another lane's.";
    "This session: pid 3612046, started 2026-12-23 04:54:51 UTC.";
    "I did not signal it."
  READ (the architect's clone at origin main b3bec7e316301d29483e74a904d3171512252e6b): its
    parent 599590af129ad086b7ccec302659c3fb3211dbb3, whose parent is
    9c7493099ad11d88649baf701d61a7fc00ac3204, a straight chain; the plan's sha256
    1370eef0a6fbb64c20051b85ffea1b4216794e92ce5a258cd578525c6b0fa318, 4982994 bytes, 31222
    lines, last line "The decision log in this file ends at R904."; 12av_open/ holding
    twenty-five files; 12av_open/gate_12av_open/gate_wall.txt reading
    "wall: 1144.896247354 s"; 12av_open/hold_snapshot.txt ending
    "the hold (R805(f)): not needed — no full test suite of another lane and no encode in the snapshot above";
    12av_open/beside_12av_open.txt reading
    "service: 37 units overlapped the gate, 0 of them begun before it; run time inside the window, summed 10.5 s, longest 0.9 s, median 0.2 s; wall covered by at least one 6.6 s; CPU in the journal 0.0 s over 0 units; distinct names 6"
    and "## proof, by the gate's own unit: its CPU time in the journal is 3min 16.814s (196.8 s): PROVED";
    12au_open/r900.txt reading, of the gate R900(b) entered with nothing beside it,
    "Series of batch units: none seen. The 37 other units were short services of six names, 10.2 s in total, the longest 0.8 s.";
    git diff between 3f0000719580352613d2cdc934d288fd441e4306 and that HEAD empty on
    engine, tests, scripts, analysis, review_specs and docs/inventory.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the three options (c) carries.

R905(a) — The 12av-OPEN final report is accepted as committed: item 0 599590a (Block 302;
  r904.txt and the lane-line copy; the brief file), ledger 4cb4fdd; the evidence b3bec7e
  (the script's one run at the pinned bytes, exit 0, no difference, the sixteen readings
  the brief predicted; the hold snapshot; the read of what ran beside the gate; the gate;
  twenty-four files, none held out), ledger fd68d01. Its note that the brief did not
  carry the expected-values block's line on the inventory is a reading, as R900(a) read
  the same: docs/inventory and the five engine paths are byte-equal to 3f00007's. Its
  finding 1 is a reading and joins the cross-lane item on Claude processes left stopped:
  a claude process of another lane, pid 3496017, in state T after the gate, not
  signalled. Its finding 2 is a reading: two processes of kind MainThread, started ten
  minutes apart, each in one read only, 6.3 and 7.4 CPU s. Its departures 1 to 5 are
  accepted; on 1, the pull in claude-config changed nothing.
R905(b) — The gate: the 12av-OPEN gate, 1144.90 s, is a standard gate, green at the
  required counts, and enters this host state's series, its twentieth, with nothing
  beside it: no full suite of another lane and no encode in its window; no test run of
  another lane seen; not launched at the bound of a hold; J not present; no job of J's
  kind and no batch series running from before its launch to after its exit. The
  thirty-seven short services of six names that began and ended inside its window, 10.5
  s together, are the kind the 12au-OPEN gate also had beside it when R900(b) entered it
  so, and are not the series R903(b) ruled on, which held fifty-three scopes. It enters
  the mean. Its durations file, 12av_open/gate_12av_open/durations_12av_open.txt, is the
  reference the next gate is set against (R892(c)). The band in force for session 12av
  stays 1029–1256 s (R904(b)); the band for the next session is the closeout's to compute
  and the wrap ruling's to record. The series has twenty members, eight confounded.
R905(c) — The architect's wrap rule: the PI's ruling, in his words quoted in STATUS. As
  put, each on one line:
  ----- BEGIN the three options and the recommendation as put -----
  - **A. Approve as written.** Shortest. It relies on Claude Code's judgement for ownership, which is the one place an error reaches another lane.
  - **B. Approve with the three limits added (recommended).** It costs a few more lines in each wrap report, and you still end by hand any process Claude Code cannot prove is its own.
  - **C. No standing rule yet.** Each wrap ruling carries its own term until the cause is known. Nothing is fixed prematurely, but you rule on it again at every wrap.
  *Confidence: moderate to high* on B. The 12av-OPEN report will list every Claude process in the repository with its state, which will show whether "evidence of ownership" is practical on this box. If you would rather rule after seeing that, C holds until then at no cost, because the next wrap ruling carries the term either way.
  ----- END the three options and the recommendation as put -----
  In it "you" is the PI. What is ruled: option B, in the wording put with it, on one
  line:
  ----- BEGIN the wrap rule as approved -----
  A wrap ruling has Claude Code list every Claude process of its own session before `/wrap`, printing for each the evidence that it belongs to that session, and end by process id each earlier one it finds stopped. It never signals the process it is running in or an ancestor of it, a process it cannot show to be its own session's, or any process of another session or lane; those it reports and leaves to the PI. It reports each process's id, start time and state before and after; a process that does not end is reported, not pursued.
  ----- END the wrap rule as approved -----
  It is a rule for the architect, on what a wrap ruling carries, and is kept with the
  architect's rules as rule 11. It is not a clause of the rules file and no id joins the
  list for it: each wrap ruling states its terms, the signal among them. This ruling
  orders no process signalled. Whether a resumed session leaves its earlier process
  behind stays a lead for the cross-lane item.
R905(d) — R902(d) joins the standing rules: "A R902(d)" is entered in the id list at
  item 0 of the brief below, the first brief of a package that holds a Class 1 row, with
  its gloss, and the rules file is regenerated there, its diff classified (R754(c)(iii),
  R766(b), R902(d), R904(e)). This clause changes no word of R902(d).
R905(e) — Next, by the brief below: the package read (R869(d)), read only, of five rows
  the architect proposes from the lane list of record, each Class 1, in P4, OPEN, FAST
  and the only row of its unit key: INT-j12-7 and INT-j12-8 (verify_downloads), INT-j12-9
  (a human PROCEED erased by the next quality-check run), INT-j12-10 (the quality review
  page) and INT-i12-17 (marker-only parsed text). The proposal fixes no package: the PI
  rules the package on the read-out. The lane list of record is not edited, and no row
  is moved, marked, closed or noted by this ruling. The count for session 12av so far:
  no stop; no error of the architect's; one gate, entered with nothing beside it ((b)).
===== END r905.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-C1READ] — the package read (Phase A) of five Class 1 rows, the
  candidates for the first fast package that holds Class 1 rows. Item 0 first (R905 as
  Block 303; r905.txt; "A R902(d)" on the id list with its gloss, the rules file
  regenerated; this brief committed as pasted). Then one read-only read-out over the five
  rows. No row is fixed, marked, closed, moved or noted. STOP for the architect.
PURPOSE: R869(d) keeps one Phase A read-out per package for both lanes. This one puts on
  disk, for the PI's ruling on the package and for the package brief that follows, what
  each row's fix would touch, whether its finding still stands at HEAD, whether a test
  can fail before that fix (FL3), whether the fix stays inside the files the row names
  (R902(d), control 3), and whether anything in it needs slow handling (FL1, FL2, FL4).
  It measures; it fixes nothing and recommends no ruling. Operational: two docs commits
  and reads. No engine, test, script or tool change. No gate, no pytest run, no model
  call, no live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AV-C1READ, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 303 appended by the tool; nothing
  else); docs/plan/standing_rules_ids.txt (one line added);
  docs/plan/standing_rules_glosses.json (one key added); docs/plan/STANDING_RULES.md
  (regenerated by the tool); 12av_open/ (one new file, r905.txt; no file already there
  is changed); a new directory 12av_C1READ/ (brief_12av_C1READ.md at item 0; the
  read-out, its table and its programs at step 3); ~/scratch/12av-c1read/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; every
  line the id list holds at HEAD and every key and value the glosses file holds at HEAD;
  12aa_SETUP/rules_glosses.json and CLAUDE.md; every file under engine/, tests/,
  scripts/, analysis/, review_specs/ and data/ (read, never edited, and nothing under
  data/ created, moved or removed); every tool (not one byte); every earlier evidence
  directory's files; 12ap_RELANE/, 12i_review_w1/, 12j_review_w2/ and 12au_TAREAD/ (read
  and run, never edited); ~/scratch/12ar-ctrl/ (read, never edited); the held files (not
  opened); ollama.service (no model call). Both provider key names are set in the
  session's shell: no value is read, and every program of this brief is run with both
  removed from its environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)). The
  read-out's form is 12au_TAREAD/12au_TAREAD.md's (a package read with its table beside
  it), with the deltas TERMS states. Read from the rules file before step 0, whole:
  R869(b), R869(d), R766(b) and R890(c); and after item 0, from the regenerated file,
  R902(d). Two readings the rules file does not hold, each from its ruling: a scan before
  a commit reads what the commit adds (R891(a)); a file whose hit's whole token the
  record already holds is kept (R898(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-22
  21:20 America/Los_Angeles (UTC-08:00), which is 05:20 UTC on Wednesday 2026-12-23; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Within 15 minutes of an opening no commit is made: hold and resume after 10:35
  UTC; the reads may go on in scratch. Every date and opening is read from date -u. The
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the render; its made date is the ruling's own, 2026-12-23.

TERMS (task-only):
  T1. The rows, five, as R905(e) names them: INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-10
      and INT-i12-17.
  T2. A place: one location at HEAD where a row's finding stands, given by file, line
      number (a reading) and the line quoted. The read starts from the row's targets in
      the lane list of record and from the reader file its Evidence cell names
      (12j_review_w2/readers/L10.md for the four INT-j12 rows, 12i_review_w1/readers/L07.md
      for INT-i12-17), each found again at HEAD by its content; a place those lack is
      added and said to be added.
  T3. Whether the finding stands at HEAD, one of: STANDS (the lines that make it are
      quoted); ALREADY-MET (the lines that meet it are quoted, with the commit that
      changed them); CHANGED (the code has moved so that the finding reads differently,
      and how). CC's judgement from quoted lines, said to be so. No reproducer is run.
  T4. A fix file: a file a fix of the row would change or add. Which files these are is
      CC's judgement and is said to be so. Its kind is decided by a program from its
      path: TEST (under tests/), ANALYSIS (under analysis/), ENGINE (under engine/ or
      scripts/), DOCUMENT (under docs/), else OTHER.
  T5. The files a row names (R902(d), control 3), computed by a program and not by eye:
      every repository path that occurs in the row's own plan text (its inventory row,
      found by its first cell and six cells, with its dated notes) or in its targets in
      the lane list. Each fix file of kind ANALYSIS, ENGINE or OTHER is then NAMED or
      NOT-NAMED. TEST and DOCUMENT fix files are listed apart and not classed: whether
      control 3 counts a test file is not settled by this read.
  T6. Reach: for each fix file of kind ANALYSIS or ENGINE, each def the fix would change,
      or its module level, is REACHED or not in a reach table made at HEAD by
      12ap_RELANE/reach_12ap_relane.py, run as its own usage says into
      ~/scratch/12av-c1read/, with its seeds named. The repository's own reach table is
      not rewritten.
  T7. The FL3 shape of a row, one of: FAILS-FIRST (a test can be written that fails at
      HEAD on the row's finding and would pass after its fix: what it would assert is
      said in words, and the line at HEAD that makes it fail is quoted); PIN (the row's
      fix is itself one or more new tests that would pass at HEAD as written, so no test
      fails first); NO-TEST-SEEN (CC sees no test that could fail on the finding, and
      why). CC's judgement, said to be so. No test is written into the repository and
      none is run.
  T8. FL2's facts for a row, each from quoted lines: whether its fix or its test would
      open the live database, to read or to copy; would write under data/; would load a
      model; would run a migration on anything but a database it makes for itself.
  T9. A row's verdict, computed by a program from T3 to T8 as CC entered them: FITS (the
      finding STANDS; every fix file is TEST or DOCUMENT, or is NAMED with no def of it
      REACHED; no fact of T8 is yes but a read or copy of the live database);
      NOT-STANDING (T3 is ALREADY-MET or CHANGED); OUTSIDE-NAMED (a fix file is
      NOT-NAMED, the file named); REACHED-LINE (a fix would change a working line of a
      REACHED def, the def named); FL2 (a fact of T8 other than a read or copy of the
      live database is yes, the fact named); UNCLEAR (what the row asks cannot be
      placed, and why). Where more than one applies, all are given. The verdict
      describes; it moves no row and decides no lane.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12av-OPEN final report, quoted; wrapped lines joined):
    "Commit: b3bec7e316301d29483e74a904d3171512252e6b, parent 599590a, 05:17:05 UTC.";
    "Ledger: fd68d01e655ab5118a9cac3707df431b5ddec3c4, one row, none of another lane's.";
    "Held. Needle list sha256 251c969acdec57fdaa2c4f43a0b104b984d35d43e5913154e19d83bc30ed1612, 739 bytes, 23 lines."
  READ (the architect's clone of origin main at b3bec7e316301d29483e74a904d3171512252e6b):
    R1. The plan: sha256 1370eef0a6fbb64c20051b85ffea1b4216794e92ce5a258cd578525c6b0fa318,
        4982994 bytes, 31222 lines, last line "The decision log in this file ends at R904.",
        last block 302. In it 302 lines begin "**Block ", 259 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 218 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once.
    R2. The rules files: docs/plan/STANDING_RULES.md
        c2400cadd65d20ac52b9b83e6c45dd9c5458d5be076aa6d98ffe5dbde400c2f7, its Selection
        line "- Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log.";
        docs/plan/standing_rules_ids.txt
        3234bbbebe8c2fb166eb0623b4f36ab7384498878da56076a1df3ad1a4fc8756, in which
        "A R890(c)" is the last line of Tier A, an empty line after it;
        docs/plan/standing_rules_glosses.json
        fc97de622f484ba896072af534ee354ba5373318ab1d906053a6e30d71f610c4, 58 keys, the
        last "R890(c)"; extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2; checklib.py at
        R890(b)'s pinned bytes. 12av_open/ holds twenty-five files and no r905.txt;
        there is no 12av_C1READ/.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-23 and
        the brief file a stand-in: r905.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 303 (R905): +109" and
        --check-plan
        "Block 303 (R905): byte-identical True; generated 14793 B, plan 14793 B"; the plan
        then had 31331 lines and 4997787 bytes, the whole file with its line ends, sha256
        bbcb6b87efc65f0171ca63a8b846f4051dfb9062563b6e4c5763bbf730fbcde8 (it holds the
        date), and ended "The decision log in this file ends at R905."; with 1c's line
        and key in, the id list hashed to
        043652073d6bd7e4b01b09819b04de08063ada1b999f7a412ac682a9b374404d and the
        regeneration printed "wrote docs/plan/STANDING_RULES.md: 110 clauses of 2281";
        the Selection line read
        "- Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log.";
        the rules file gained "## R902(d)" directly after R890(c)'s section and no other
        heading, and its other differing lines were the three header lines and fifteen
        "Named by" lines, each only appending ids. git diff --cached --numstat read 109
        and 0 for the plan, 52 and 18 for the rules file, 2 and 1 for the glosses file,
        1 and 0 for the id list. Every term of 1f was run on it through checklib.py at
        the pinned bytes and held: O1 on the six paths; O2; O4's append, 14793 B and 109
        newlines; O5 on the plan, 302 to 303, 259 to 260, 37 to 37, 5 to 5, 218 to 218
        and 1 to 1; O4's insertion on the id list, one place, after "A R890(c)" and
        before the empty line; O5 on the rules file, lines beginning "## " 109 to 110,
        "Named by: " 109 to 110, "Gloss (CC's, not ruled): " 109 to 110 and "# " 3 to 3;
        O7 for the Plan blob, Id list and Selection lines; the hand assertions of (v)
        and (vi); O3 over fifty-two files. The controls of (ix) for O1, O4 and O5 did
        not hold, as planted. NOT RUN as the box will run it: (viii), run with a
        stand-in list of two needles, finding nothing, and its control; (vi)'s control;
        the architect does not have the needle list or the brief file as pasted.
        Readings; the box's figures govern.
    R4. 12ap_RELANE/lanes_12ap_relane.tsv is
        e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12au_TAREAD/12au_TAREAD.md
        d8250fb9293c92d8e2aaa22387f391f4bc2061a458ecf1ae4d9949d9555b82b3;
        12au_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f;
        12au_close/collected_ids_12au_close.txt
        ceb024ffbe2488d0a2d7d41398a76b35d8d4208e4f4bb2abe22e676c72b13c66. Read by the
        architect's own program, the lane list gives each of T1's five as Class 1, P4,
        OPEN and FAST, each the only row of its unit key, and every target of each as
        "not REACHED"; the plan's row for each, found by its first cell, does not hold
        the closing mark. INT-j12-10's row reads
        "Pre-tag: closes on its minimum loud-failure fix (R601); full fix: requirement note on J1."
        The architect did not run the reach program and read no engine file for this
        brief: what each fix would touch is the read's to measure.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is b3bec7e316301d29483e74a904d3171512252e6b, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); fd68d01e655ab5118a9cac3707df431b5ddec3c4 is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its hash, its
        files, its lane and its class.
    B3. The files of R2 and R4 have R2's and R4's hashes; the id list holds the line
        "A R890(c)" once, an empty line after it, and no line "A R902(d)"; the glosses
        file parses and holds no key "R902(d)".
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's; with the commit on another UTC date
        the byte and line figures hold and the plan's sha256 differs.
    X2. The lane list and the plan give each of the five as R4 has it.
    X3. The reach program runs as its usage says and writes its table into scratch. A
        table that differs from 12ap_RELANE/reach_12ap_relane.tsv is expected, the tree
        having moved since; the count of lines that differ, and whether any verdict of
        a def this read names differs, are reported.

CONTRACT (steps, in order; evidence under ~/scratch/12av-c1read/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; 12av_C1READ/ and ~/scratch/12av-c1read/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12av_open/r905.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12av-c1read/block303.json, in the keys transcribe_ruling.py's docstring
        names: tag R905; transcribed = the commit's UTC date; item
        "item 0 of the 12av-C1READ brief"; made_by PI; made_date 2026-12-23; session 12av;
        sentence form model, followed "12av-C1READ brief"; prev_ends R904; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 303 beside -----
        r905.txt, the id "A R902(d)" and its gloss, the regenerated rules file and the brief file it orders
        ----- END 303 beside -----
        ----- BEGIN 303 report -----
        the PI's words "B. Approve with the three limits added (recommended)." and the 12av-OPEN final report (item 0 `599590af129ad086b7ccec302659c3fb3211dbb3`; evidence `b3bec7e316301d29483e74a904d3171512252e6b`)
        ----- END 303 report -----
        ----- BEGIN 303 report_short -----
        the PI's words "B. Approve with the three limits added (recommended)." and the 12av-OPEN final report (item 0 599590a; evidence b3bec7e)
        ----- END 303 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R3's.
    1c. The id list: the one line "A R902(d)" put in directly after the line "A R890(c)",
        found by its content; its diff printed whole. The glosses file: one key,
        "R902(d)", added after the last, written as the file writes its other entries,
        its value the text between the markers without the eight leading spaces, on one
        line:
        ----- BEGIN the gloss of R902(d) -----
        A Class 1 row that the lane list of record marks fast may be worked in a fast package (FL8), under three controls beside FL1 to FL7 and FL9: the PI reads the diff of every Class 1 row before his package ruling; the reviewer answers yes on the fix and yes on the test, with no reservation, or the row goes to the slow lane; a fix that touches more than the files the row names goes to the slow lane.
        ----- END the gloss of R902(d) -----
    1d. STANDING_RULES.md regenerated by extract_rules.py as f6d824b4d579e48df030465b270b31fbbad03cd2's
        item 0 ran it (--plan the plan; --ids the id list; --glosses
        12aa_SETUP/rules_glosses.json, then --glosses the glosses file; --adopted R754;
        --out the rules file itself), after 1b and 1c, when the plan and the id list
        have the bytes this commit will carry; the tool's printed line quoted; run again
        if either changes. A refusal or a nonzero exit = STOP, nothing committed.
    1e. 12av_C1READ/brief_12av_C1READ.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AV-C1READ line, one trailing newline, written once by program;
        sha256, bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1f. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan, adds one line to the id list and one key to the
        glosses file, regenerates the rules file, and adds two files; it removes nothing
        but the lines the regeneration replaces.
        (i) O1: the staged set is exactly six: M the plan; M docs/plan/STANDING_RULES.md;
            M docs/plan/standing_rules_ids.txt; M docs/plan/standing_rules_glosses.json;
            A 12av_open/r905.txt; A 12av_C1READ/brief_12av_C1READ.md. O2 over those six:
            nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (viii). O5, between HEAD's plan and the staged
            plan: lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 303 and R905; the staged plan's last
            line is "The decision log in this file ends at R905."; --check-plan prints
            "byte-identical True" and exits 0; the numstat of every staged file is read
            into the evidence (R772(c)).
        (iii) By hand: r905.txt has Section 1's sha256 and the brief file 1e's.
        (iv) O4's insertion: the staged id list is HEAD's with one run of one line put
            in and nothing else changed; it holds, and in a place it returns the line
            put in is "A R902(d)" and the line before it "A R890(c)".
        (v) By hand: the glosses file, parsed, is HEAD's parsed with the one key
            "R902(d)" added last, its value equal to 1c's text; every earlier key and
            value is HEAD's, in HEAD's order.
        (vi) The rules file (R766(b)). O5, between HEAD's and the staged: lines beginning
            "## " change by one, "Named by: " by one, "Gloss (CC's, not ruled): " by one
            and "# " by none. O7: the Plan blob line's value holds the sha256 of the
            staged plan and the Id list line's that of the staged id list, each
            computed; the Selection line's value is read into the evidence. By hand:
            the one new heading is "## R902(d)", directly after R890(c)'s section and
            before the Tier B heading; with that section taken out (from its heading to
            the line before the next line that begins "## " or "# ") the file has as
            many lines as HEAD's, and every pair of lines that differ, taken in order,
            is a header line (the Plan blob, Id list or Selection line) or a "Named by"
            line of which the new one only appends ids to the old, "Named by: none."
            counting as an empty list; each differing pair is written with its kind to
            an evidence file, and any other kind = the check fails.
        (vii) O3, by files and never by a directory that gains a file (12av_open/ gains
            one): every file docs/session-reports/tools/ holds at HEAD,
            12aa_SETUP/rules_glosses.json, and every file 12av_open/, 12ap_RELANE/ and
            12au_TAREAD/ hold at HEAD, the list taken from git ls-tree at HEAD, have
            HEAD's blob ids; ignored files not examined.
        (viii) O8, the whole-components rule, with B4's needle list and no other needle,
            over what this item 0 adds and nothing HEAD already holds: the bytes (ii)
            found appended, r905.txt, the brief file, 1c's gloss text, the new section
            of the rules file, and the six paths as a path list. EXPECTED, to be
            measured: no hit. By hand, for a hit: the whole token that holds the needle,
            from one white space to the next, is sought as a fixed string in the files
            tracked at HEAD; a token the record already holds is a reading, reported
            with its needle's position in the list and not its text; one the record
            does not hold = STOP.
        (ix) Negative controls, on scratch copies and never on the repository: O1 given
            a seventh path does not hold; O4's append given HEAD's plan with one byte
            changed does not hold; O5 for "**Block " given a declared change of two
            does not hold; (vi)'s pair test given a "Named by" pair whose new line
            lacks an id of the old reports another kind; (viii)'s read over the
            appended bytes with one needle's own text planted reports a hit. One that
            does not fail = UNPROVEN = STOP.
        The report lists the hand assertions of (ii), (iii), (v), (vi) and (viii) as
        hand-written.
    1g. <check> && <commit>, one line (R720(c)), after one dry run; the message built from
        the staged set, modelled on 96ec82e2a0e4051827b1279ae9b464839ff98845's (a ruling,
        an id with its gloss, the regenerated rules file and the brief file). Push;
        level. Then the ledger row the hook wrote, in ~/claude-config: the staged names
        printed first, PROJECT_LEDGER.md alone staged, the message with its subject and
        trailers (R680(b)), other lanes' pending rows it carries counted and named
        (R654(d)); push; level. A failure or a crash of the check = STOP, nothing
        committed (R705(d), R763(c)); the files are left as they stand on disk and
        reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The rows (X2): for each of the five, from the lane list: class, package, state,
        lane, targets and unit key, and every other row with the same unit key, with its
        lane (FL9); from the plan, found by its first cell: the row's text whole, with
        its dated notes; from its reader file: the finding's section, by its heading.
    2b. The places (T2), each quoted at HEAD, and whether the finding stands (T3).
    2c. The fix files (T4), the files the row names (T5) and the reach (T6, X3).
    2d. The FL3 shape (T7) and FL2's facts (T8), then the verdict (T9).
    2e. Two rows, beside the above. For INT-j12-10, which closes pre-tag on a minimum
        loud-failure fix (R601): what that minimum fix is, in words, set apart from the
        full fix its row leaves to J1, CC's judgement; and whether a test of the page's
        generated text can fail first on it. For INT-j12-8, whose dated note carries a
        second finding (verify_downloads repoints pdf_path on every full_text_assets row
        of a paper): whether that finding stands, which files a fix of it would change,
        and whether the row can be fixed without it, the lines that decide each quoted.
    2f. What the package's suite run (FL5) will stand on, a reading: for each TEST fix
        file that exists at HEAD, the number of ids
        12au_close/collected_ids_12au_close.txt holds for it; whether the fix would add,
        rename or remove ids, CC's judgement; and a grep of tests/ for each ENGINE fix
        file's changed defs patched by name, and for each fix file's name read as text
        or pinned by hash, each hit quoted.
    2g. What the package's program check (FL4) will stand on, measured now and changed by
        nothing: the pin tuples by 12l_U04/pin_tuples.py with both arguments, byte-equal
        to 12au_close/pin_tuples_close.json or not; and the engine tree against
        3f0000719580352613d2cdc934d288fd441e4306 on the five engine paths (engine,
        tests, scripts, analysis, review_specs).

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12av_C1READ/:
    12av_C1READ.md; rows_12av_c1read.tsv, one line per place and one per fix file (row
    id, unit key, file, line number, the line, kind, named or not, reached or not and by
    which seeds, whether the finding stands, FL3 shape, FL2's facts, verdict); and every
    program that computed a figure. The read-out's sections: (1) the blocking answers
    first: rows by verdict and by FL3 shape, each row on one line with its fix files and
    which of them it names; (2) each row in turn: its text, its places, whether it
    stands, its fix files, the test it would need in words, FL2's facts; (3) 2e; (4) 2f;
    (5) 2g; (6) method; (7) findings: any row found mis-described, already met, or
    holding a place its lane-list targets did not see, listed and not acted on; (8) what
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
    on e42138542c9fe46e1cb1425466e684ee23c859e6's. Push; level. The fingerprint compared
    once after the push, by the command this session's 12av-OPEN evidence step used,
    IDENTICAL. The ledger row as at 1g.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: one commit that passed 1f in one chain, its five controls having failed as
      planted; r905.txt at the architect's hash; the rules file holding "## R902(d)" and
      differing otherwise only as R766(b) allows; pushed, level; the ledger row.
  G3. Step 2: every one of the five rows has its places, whether it stands, its fix
      files with a kind from the program and named or not, an FL3 shape, FL2's facts and
      a verdict.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths changed; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any fix, edit, test or branch; any pytest run and any reproducer run; any
  row marked, closed, moved, re-laned or noted; any ruling or recommendation on the
  package or on a row's lane; the package brief; any gate; any edit to a tool, to the
  lane list or to the reach program; any id or gloss but R902(d)'s, and any edit to a
  clause's text; any plan line but item 0's; anything created, moved or removed under
  data/; deleting or moving anything under ~/scratch; either primer; any model call;
  /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-c1read/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A program
  that decides a kind, a named file or a reach reads files as text and syntax trees
  only; nothing under engine/, scripts/, analysis/ or tests/ is imported or executed by
  this read but 12l_U04/pin_tuples.py's own imports at 2g. A count arrived at by eye is
  said to be so. T2 to T9 are this read's only.

FINAL REPORT FORMAT: plain sentences first: for each of the five rows, in one line,
  whether its finding stands, what its fix touches and whether that stays inside the
  files it names, whether a test can fail first, and anything that would keep it out of
  a fast package. Then step 0's items as held or not; item 0: the ruling file's and the
  brief file's sha256, bytes and lines, the rendered header, what the append, the check
  and the regeneration printed, the id list's diff, R3's figures beside the box's, the
  check's result lines, the differing pairs of (vi) by kind, its hand assertions named
  and its five controls, the commit, its staged names and its ledger commit; then the
  read-out's sections (1) to (8) in short, each figure quoted from its output; the O8
  read, its hits and its control; the step-3 commit, its staged names and its ledger
  commit; the fingerprint line. Then findings and CC's own departures, numbered,
  anything in R1 to R4 or X1 to X3 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false = STOP before item 0. A 1a mismatch, a refused
  render, append or regeneration, or a failing, crashing or unproven check = STOP before
  its commit. An O8 hit the record does not hold = that file is not staged and the
  report says so. An expectation mismatch (X1 to X3), a row that is not OPEN, a finding
  that does not stand, and a read that is not possible are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not start the package or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AV-C1READ

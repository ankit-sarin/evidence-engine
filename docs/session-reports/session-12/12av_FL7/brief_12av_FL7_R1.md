CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R909; not in the decision log)
================================================================================

R909 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 307.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r909.txt. The lines between them, exclusive of
those two, are the byte content of r909.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r909.txt: sha256
a96c3fdb7124a54ec4caa2b0ead1f627bd648bb9591867fed2714656b576c4f3, 7103 bytes with its
line ends, 88 lines, one trailing newline. The ruling holds marker lines of its own
inside R909(b) and R909(c), each beginning with two spaces and five hyphens; they are
lines of the file, and neither of this section's two marker lines is the start of one of
them.

===== BEGIN r909.txt =====
RULING [evidence-engine 12av-R909] — the 12av-FL7 stop report accepted, its stop upheld;
  the PI's ruling: FL7's gate, 1284.23 s, is accepted as green and enters the series
  confounded, with no re-run; the corrected read of the evidence approved; a third
  error of the architect's; the evidence commit resumes
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "A yes" and the 12av-FL7 stop report (the fast-forward to
  e5433d2ced2960353798668c12fd60347e4f3f15; item 0
  ad9da8f70d578fe6336076956a7c5e8c72626ba7; step 4 not run). Transcribe at item 0 of
  12av-FL7-R1 by transcribe_ruling.py, in the block after R908's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-FL7 stop report, quoted; wrapped lines joined):
    "Commit ad9da8f70d578fe6336076956a7c5e8c72626ba7, pushed and level.";
    "Collection: collected 3852 items / 17 deselected / 3835 selected";
    "Summary: 3834 passed, 17 deselected, 1 xfailed, 2 warnings in 1279.99s (0:21:19)";
    "Ids: 0 / 0 against the reference. All nineteen files are present by name.";
    "Wall time: 1284.23 s with 3,835 tests selected, against 1144.90 s with 3,828 for the 12av-OPEN gate.";
    "Ollama: 18 /api/chat, 1,600 /api/show, 158 /api/tags, 7 /api/ps, 7 HEAD /.";
    "No model load is logged in the window.";
    "Hold: not needed. The snapshot showed no full suite and no encode.";
    "Launched at a hold's bound: no.";
    "J: not present at either read.";
    "A series that began and ended inside the window: yes, 164 scopes, first at +442 s and last at +1147 s, covering 412.6 s of wall time.";
    "Last fingerprint: IDENTICAL — schema, every table, and the overall hash all match."
  INFERRED (the same report's own inferences, said to be so there; expectations, on
    which no step of the brief below rests): that the eighteen chat requests were
    another lane's, the model having been loaded before the gate, no file of this
    repository naming it and the suite's own guard recording no blocked call; and that
    up to 63 test runs of other lanes began beside the gate, from the numbers of the
    shared temp root's folders. The journal names no caller.
  READ (the architect's clone at origin main ad9da8f70d578fe6336076956a7c5e8c72626ba7): its
    parent e5433d2ced2960353798668c12fd60347e4f3f15, the branch's tip, a straight chain;
    the plan's sha256 4cd6aeeab172eba1a8fd67824b34589d0c6de94c8e72b57380784d2190bb3672,
    306 lines beginning "**Block ", last line "The decision log in this file ends at R908.";
    12av_FL7/ holding four files, the brief file byte-identical to the architect's
    copy; no gate file committed.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the decision and the correction (b) and (c) carry.

R909(a) — The 12av-FL7 stop report is accepted, and its stop at step 3d is upheld: the
  brief made a generate in the gate's window a stop, and eighteen were logged. What
  stands, committed: the fast-forward of main to e5433d2 (FL7; R908(b)); item 0
  ad9da8f (Blocks 305 and 306; the six notes, INT-j12-9 and INT-i12-17 CLOSED; r908.txt,
  the notes program and its output, the brief file), ledger 6c83324. The gate's files
  stand in scratch, uncommitted. Its departures 1 to 3 are accepted; on 1, the second
  read was tried on five files while the gate ran and nothing was copied or staged.
R909(b) — The gate: the PI's ruling, in his words quoted in STATUS, on the decision as
  put, each on one line:
  ----- BEGIN the decision as put -----
  - **A. Accept it as green and enter it as confounded, with no re-run (recommended).** A confounded gate is still a valid pass or fail; only its time is set aside, so it stays in the series and out of the band's average. Your standing rule says a time outside the band is reported, not adapted to and not re-run. The cost is that the series then has nine confounded gates of twenty-one.
  - **B. Re-run the gate on a quiet box.** This gives a clean time and a window with no foreign model traffic. It costs about 25 minutes and needs the other lane's work paused first. It adds nothing on correctness, since the counts and test list are already exact.
  *Confidence: high* on A.
  ----- END the decision as put -----
  In it "your" is the PI's. What is ruled: option A. The 12av-FL7 gate, 1284.23 s, is
  a standard gate on main at ad9da8f, green at the required counts, its ids 0 / 0
  against the package's suite; it is FL7's gate for the third fast package. It enters
  this host state's series, its twenty-first member, confounded: test runs of other
  lanes began beside it, a series of 164 scopes began and ended inside its window, and
  a model another lane had loaded answered chat requests through it. It is outside
  the band in force, 1029–1256 s, by 28 s: reported, not adapted to and not re-run
  (R864(a)). It stays in the series and out of the mean. The generate requests in its
  window are ruled not the suite's, for this gate only, and R696(b)'s stop is not
  changed by this. The durations reference stays the 12av-OPEN gate's (R892(c),
  R905(b)). The series has twenty-one members, nine confounded.
R909(c) — The read of the evidence: the PI's word "yes", quoted in STATUS, to the
  correction as put, on one line:
  ----- BEGIN the correction as put -----
  The correction is small: the control's token is generated at run time, and paths under the repository or this brief's own scratch folder do not count. Claude Code proposed the same two changes. A corrected check runs only under a ruling, so I need your word for it.
  ----- END the correction as put -----
  What is ruled: the 12av-FL7 brief's second read of step 4 is withdrawn and the brief
  below states the corrected one, which runs under this ruling (R705(d), R763(c)). The
  error is the architect's, the third of session 12av: the read's control planted a
  token the brief itself carried into the record, so it could not fail; the read took
  this lane's own scratch path for another lane's; and neither was run on the
  architect's dry run nor named as not run.
R909(d) — Two readings of the report, each handled by the brief below: the after-gate
  host snapshot holds another lane's command line, so the corrected read decides
  whether that file is committed (R835(b)); and the read of what ran beside the gate
  lists three processes of this session's own as another lane's, which a dated
  correction appended to that file states before it is committed, the lines above it
  left as written.
R909(e) — Next, by the brief below: this ruling as Block 307, then the evidence commit.
  Then the closeout by the script, with the recount, the third fast package having
  closed on its gate; before it the architect puts to the PI the two findings R908(d)
  names. The count for session 12av so far: one stop, at the 12av-FL7 brief's step 3d,
  upheld ((a)); three errors of the architect's (R907(a), (c)); two gates, one entered
  with nothing beside it (R905(b)) and one confounded ((b)); three rulings of the PI's
  on a package.
===== END r909.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-FL7-R1] — a resume of FL7's attended step, on R909 above in
  this block: item 0 (R909 as Block 307; r909.txt; this brief committed as pasted);
  one dated correction appended to the read of what ran beside the gate; the evidence
  commit of the 12av-FL7 gate, by the corrected read. STOP for the architect.
PURPOSE: The gate ran and is accepted (R909(b)); its evidence stands in scratch because
  the brief's read of it was faulty. This resume commits it. Operational: two docs
  commits. No gate, no pytest run, no engine, test or tool edit, no live write, no
  model call, no recount.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-FL7, continuing. If this block as pasted does not end
  with the line STOP-12AV-FL7-R1, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 307 appended by the tool; nothing
  else); 12av_FL7/ (new files only: r909.txt, brief_12av_FL7_R1.md and step 3's
  evidence; no file already there is changed); ~/scratch/12av-fl7/ (one section
  appended to beside_12av_fl7.txt; the resume's own files, in a new folder r1/ under
  it; nothing else there is changed, moved or removed); the claude-config ledger; git
  push on both.
  STOP / DO NOT TOUCH (beyond the global list): every file under engine/, tests/,
  scripts/, analysis/, review_specs/ and docs/inventory/; the three rules files and
  every tool; the lane list; every earlier evidence directory's files; the gate's
  nineteen files, the launcher's stdout and the hold snapshot in scratch (copied,
  never edited); the branch fast/12av-c1p1; data/; the held files (not opened); every
  process and home folder of another lane; ollama.service. Both provider key names are
  removed from the environment of every check (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). The steps this brief does not restate are 12av_FL7/brief_12av_FL7.md's
  (the first brief), named by their numbers there; where the two disagree this brief
  governs, and the first brief's second read of step 4 is withdrawn (R909(c)).
  Readings the rules file does not hold: a snapshot that names another lane's path the
  record does not hold is held out (R835(b)); a file whose hit's whole token the record
  already holds is kept (R898(a)); a scan before a commit reads what the commit adds
  (R891(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Wednesday 2026-12-23
  15:14 America/Los_Angeles (UTC-08:00), which is 23:14 UTC on Wednesday 2026-12-23; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, inside a day's window or within 30 minutes before one opens:
  STOP, write nothing. Within 15 minutes of an opening no commit is made. Every date
  and opening is read from date -u. The block's transcribed date and the correction's
  date are the item-0 commit's UTC date; the block's made date is the ruling's own,
  2026-12-23.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12av-FL7 stop report, quoted; wrapped lines joined):
    "Commit ad9da8f70d578fe6336076956a7c5e8c72626ba7, pushed and level.";
    "Ledger commit 6c83324ef19359f4ee4f2d8ccac87c96787e40a3, pushed.";
    "The gate's files are in ~/scratch/12av-fl7/, uncommitted.";
    "This session is pid 593843, started 2026-12-23T21:46:48Z."
  READ (the architect's clone of origin main at ad9da8f70d578fe6336076956a7c5e8c72626ba7):
    R1. The plan: sha256 4cd6aeeab172eba1a8fd67824b34589d0c6de94c8e72b57380784d2190bb3672,
        5045741 bytes, 31654 lines, last line "The decision log in this file ends at R908.",
        last block 306. In it 306 lines begin "**Block ", 263 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 218 are six-cell
        rows whose first cell begins "INT-", and the line "## Decision log" is there
        once. 12av_FL7/ holds four files and no r909.txt.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-23 and
        the brief file a stand-in: r909.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 307 (R909): +99" and
        --check-plan
        "Block 307 (R909): byte-identical True; generated 12175 B, plan 12175 B"; the plan
        then had 31753 lines and 5057916 bytes, the whole file with its line ends; git
        diff --numstat read 99 and 0 for the plan. Its sha256 is not carried: it holds
        the date. Every term of 1c was run on it through checklib.py at the pinned
        bytes and held: O1 on the three paths; O2; O4's append, 12175 B and 99
        newlines; O5, 306 to 307, 263 to 264, 37 to 37, 218 to 218 and 1 to 1; O3 over
        sixty-seven files. The controls for O1, O4 and O5 did not hold, as planted. NOT
        RUN: (v) and its control; the architect does not have the needle list.
    R3. The architect's dry run of step 3's second read, by the architect's own program
        to 3b's terms, on files of the record standing in for the gate's: over
        12av_C1P1/suite_12av_c1p1_r1/host_snapshot_after_gate.txt it found one path the
        tracked files of 84a8cd9e73381c14283151184ad9144ac72d2d27 do not hold, and none
        against this HEAD, which holds that file; over the text of
        12av_open/gate_12av_open/launch_line.txt with its scratch folder's name changed
        to this brief's it found nothing, and two paths with the two own roots left
        out of the rule; its control, a token made at run time, was reported. NOT RUN
        on the gate's own files, which are on the box. Readings; the box's govern.
  INFERRED — BLOCKING (verify at step 0; false = STOP, nothing done):
    B1. main is checked out at ad9da8f70d578fe6336076956a7c5e8c72626ba7, proved by git
        cat-file -e (R783(d)), clean and level with origin after a fetch, one worktree;
        the plan at R1's values.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 6c83324ef19359f4ee4f2d8ccac87c96787e40a3 is
        HEAD or an ancestor of it.
    B3. In ~/scratch/12av-fl7/: gate_12av_fl7/ with its nineteen files, gate_rc.txt
        reading 0 among them; gate_launcher_stdout.txt; hold_snapshot.txt;
        beside_12av_fl7.txt. Each is listed with its sha256, bytes and lines, and that
        list is step 3's reference: a file that differs from it at the copy = STOP.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
    B5. No gate-* transient user unit is loaded.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's figures, beside the box's; with the commit on another UTC date the byte
        and line figures hold.
    X2. The parents of this session's process, read from the process table, include
        pids 593172, 593243 and 593310.
    X3. Step 3's second read holds out the after-gate host snapshot and no file that
        holds only this lane's own paths.

CONTRACT (steps, in order; the resume's own files under ~/scratch/12av-fl7/r1/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B5; ~/scratch/12av-fl7/r1/ absent, then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12av_FL7/r909.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12av-fl7/r1/block307.json: tag R909; transcribed = the commit's UTC
        date; item "item 0 of the 12av-FL7-R1 brief"; made_by PI; made_date 2026-12-23;
        session 12av; sentence form model, followed "12av-FL7-R1 brief"; prev_ends
        R908; and the three values between the markers, each without the eight leading
        spaces, on one line:
        ----- BEGIN 307 beside -----
        r909.txt and the brief file it orders
        ----- END 307 beside -----
        ----- BEGIN 307 report -----
        the PI's words "A yes" and the 12av-FL7 stop report (the fast-forward to `e5433d2ced2960353798668c12fd60347e4f3f15`; item 0 `ad9da8f70d578fe6336076956a7c5e8c72626ba7`; step 4 not run)
        ----- END 307 report -----
        ----- BEGIN 307 report_short -----
        the PI's words "A yes" and the 12av-FL7 stop report (the fast-forward to e5433d2; item 0 ad9da8f; step 4 not run)
        ----- END 307 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed.
    1c. 12av_FL7/brief_12av_FL7_R1.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AV-FL7-R1 line, one trailing newline, written once by program;
        sha256, bytes and lines straight after, reported (R784(g)(v)). Then the item-0
        check, from the library (R890(c)):
        (i) O1: the staged set is exactly three: M the plan; A 12av_FL7/r909.txt; A
            12av_FL7/brief_12av_FL7_R1.md. O2 over those three, ignored files not
            examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan. O5:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the new block line is for 307 and R909;
            the last line is "The decision log in this file ends at R909."; --check-plan
            prints "byte-identical True" and exits 0; the numstat is read into the
            evidence (R772(c)).
        (iii) By hand: r909.txt has Section 1's sha256 and the brief file its own.
        (iv) O3, by files: the three rules files, every tool, and every file 12av_FL7/
            and 12av_C1P1/ hold at HEAD, the list taken from git ls-tree at HEAD, have
            HEAD's blob ids.
        (v) O8, the whole-components rule, with B4's needle list and no other needle,
            over what item 0 adds: the appended bytes, r909.txt, the brief file and the
            three paths. EXPECTED, to be measured: no hit. A hit whose whole token the
            record does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (v)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
    1d. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 2f848a82d2974a661238dd251e4d6a258ce0efbe's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)).

  STEP 2 — The correction to the read of what ran beside the gate (R909(d)). X2: the
    chain of parents of this session's process is read from the process table and
    printed, pid, start time and kind only. If it holds pids 593172, 593243 and 593310,
    one section is appended by program to ~/scratch/12av-fl7/beside_12av_fl7.txt, after
    its last line, the lines above it left byte for byte as B3 listed them (proved by
    O4's append): the line between the markers, without the four leading spaces,
    <date> the commit's UTC date:
    ----- BEGIN the correction -----
    ## correction, <date> (12av-FL7-R1, R909(d)): pids 593172, 593243 and 593310, each given above as "this user, another lane", are parents of this session's own process (pid 593843) and are this lane's. Nothing else above is changed by this line.
    ----- END the correction -----
    If the chain does not hold all three, nothing is appended and the report says
    which it holds. The file's new sha256, bytes and lines replace B3's for step 3.

  STEP 3 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    The files this step would stage are B3's: the gate's nineteen, the launcher's
    stdout, the hold snapshot and the beside file as step 2 left it. Before any copy
    each is read twice, and a file either read holds out is left unedited and reported
    by name, sha256, bytes and lines, never by the token.
    3a. First, O8, the whole-components rule, with B4's needle list and no other
        needle: a file with a hit whose whole token the files tracked at HEAD do not
        hold is held out. Negative control: the same read over a scratch copy of
        hold_snapshot.txt with one needle's own text planted reports a hit.
    3b. Second, the corrected read (R909(c)), by a program. A candidate is every run of
        characters in the file that begins "/home/" and ends before the next white
        space, colon, comma, semicolon, equals sign, quote mark, round bracket or
        square bracket. A candidate passes if it is one of this lane's two own roots,
        or lies under one: the repository's root as git rev-parse --show-toplevel
        prints it, and ~/scratch/12av-fl7 written out in full; or if the files tracked
        at HEAD hold it whole, sought as a fixed string. A file with a candidate that
        does not pass is held out. The program prints, for each file, how many
        candidates it has, how many pass by a root and how many by the record, and no
        candidate's text. Negative controls, the first required to fail and the second
        to pass: over a scratch copy of hold_snapshot.txt with a candidate planted
        that is "/home/", then thirty-two characters made at run time by the program
        and written to no file but that copy, then "/x", the read reports one
        candidate that does not pass; over a scratch copy with a planted candidate
        under the scratch root, it reports none. A control that does not behave so =
        UNPROVEN = STOP.
    3c. Then cp, each file unless held out: the gate's nineteen files into
        12av_FL7/gate_12av_fl7/; gate_launcher_stdout.txt, hold_snapshot.txt and
        beside_12av_fl7.txt into 12av_FL7/; every sha256 equal after to B3's, or to
        step 2's for the beside file. The check, from the library: O1, the staged set
        is exactly those files less the held-out ones, every one as A; O2; O3 by
        files, the six files 12av_FL7/ holds at HEAD have HEAD's blob ids; one negative
        control, O1 given one path more does not hold. <check> && <commit>, one line;
        docs(session-reports) scope (R751(e)); the message modelled on
        301d11830dd0b51626b887743260bb83b8f1623f's and naming each held-out file by
        name. Push; level. The fingerprint compared once after the push, IDENTICAL, by
        the command 12au_close/fingerprint_close.txt records. The ledger row as at 1d.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B5 held.
  G2. Step 1: one commit that passed 1c in one chain, its four controls having failed
      as planted; r909.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: the correction appended with the lines above it unchanged, or not
      appended and said why.
  G4. Step 3: 3a's control reported its hit; 3b's two controls behaved as required;
      every copy sha256-equal; the staged set as named less any held-out file; pushed,
      level, fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: a gate or any pytest run; any edit to a gate file, the launcher's stdout or
  the hold snapshot; any note or mark on a row; a recount; the closeout; any rules-file
  change; deleting or moving anything under ~/scratch; either primer; any model call;
  /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-fl7/r1/ is the one
  place a helper may write to or delete from, but for step 2's append (R658(c)). A
  check that fails or crashes is a stop, and a corrected check runs only under a
  ruling (R705(d), R763(c)). A count arrived at by eye is said to be so. Every process
  of another lane is named by pid, start time and kind only, in every file and in the
  report. What may be committed is settled by 1c(v) and step 3's two reads, and by
  nothing else in this brief. 3b's rule is this brief's own and states no rule.

FINAL REPORT FORMAT: plain sentences first: whether the gate's evidence is committed,
  which files were held out and by which read, and whether anything stopped. Then step
  0's items, B3's list among them; item 0: the ruling file's and the brief file's
  sha256, bytes and lines, the rendered header, what the append and the check printed,
  R2's figures beside the box's, the check's result lines, its hand assertions named
  and its four controls, the plan's new sha256, bytes and lines, the commit and its
  ledger commit; step 2: the chain as read, whether the line was appended, the file's
  figures before and after; step 3: for each file the two reads' counts, each held-out
  file by name, sha256, bytes and lines, the three controls, the staged set, the commit
  and its ledger commit, the last fingerprint line. Then this session's own process id
  and start time, and every other claude process whose working directory is the
  repository, each with its pid, start time and state, or "none". Then findings and
  CC's own departures, numbered, anything in R1 to R3 or X1 to X3 the box contradicts
  among them. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or the clock inside TIMING's bounds = STOP,
  nothing done. A 1a mismatch, a refused render or append, or a failing, crashing or
  unproven check at 1c = STOP before the item-0 commit. A file that differs from B3's
  list, a control of step 3 that does not behave as required, or a failing or crashing
  check at 3c = STOP before the evidence commit. An expectation mismatch (X1 to X3) and
  a file held out at step 3 are reported and the run continues. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the closeout or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AV-FL7-R1

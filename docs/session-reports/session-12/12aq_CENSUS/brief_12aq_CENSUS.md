CLAUDE CODE

TASK [evidence-engine 12aq-CENSUS] — step 2 of R878(b), its first part: a read-only census of
  the item-0, commit and tree checks of record, those in scratch included, and of the fourteen
  faults in a check's own mechanics. Item 0: SL2's dated line accepting the 12aq-ADOPT final
  report, and this brief committed as pasted; no ruling is transcribed. One read-out. No build.
  STOP for the PI.
PURPOSE: Read and count, so that the PI can decide what the shared check library still needs and
  whether a full checker is built (R878(b)). No check of record is run, repaired or moved. No
  engine, test, script, spec, codebook, rules-file or tools change, so no gate. No model load,
  no live write, no row moved.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that ran 12aq-ADOPT, continuing. If this block as pasted does not end with the
  line STOP-12AQ-CENSUS, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one dated line inserted; nothing else); a new
  directory 12aq_CENSUS/ (brief_12aq_CENSUS.md at item 0; 12aq_CENSUS.md and census_12aq.tsv at
  step 4); ~/scratch/12aq-census/ (new); the claude-config ledger; git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every check, helper and evidence file the census
  reads, in the repository and under ~/scratch (opened for reading only; none run, edited,
  moved, copied out of its directory or deleted); the thirteen held files of
  12ap_close/held_files_close.txt and the eight it lists beside them (their paths are taken from
  that list first and no one of them is opened, whatever its name); every directory under
  ~/scratch whose name does not begin "12" or that is another lane's (not entered, not listed,
  not named); every clone under ~/scratch (no git command inside one; a check file lying inside
  a clone is read by its path); every file of docs/session-reports/tools/ and the three rules
  files (not one byte); ~/claude-config but for the fetch, the reads and the ledger commits. No
  Ollama request. Both provider key names are set in this shell: no value is read (R855(f)).

FORM (R784(g)(iv)): 12aq_CTRL/brief_12aq_CTRL.md (sha256
  7116f96e104f9f3d562fd1dd92dea1bb0d62f7ad7a46ffbb159854a6b3f27543, 400 lines), which this
  session ran, for TIMING's terms, step 0, the brief file, the check-and-commit chain, the
  ledger row and the hold-out scan with its negative control; 12ap_P1READ/brief_12ap_P1READ.md
  (sha256 ac1b8baf33847135ca86492ea7f5361726d5496873081b1cbbf63cbeb170eec3, 241 lines) for its
  1a, the way a dated line is inserted; 12aq_CTRL/12aq_CTRL.md for a read-out's form. Say before
  step 0 what was not read whole. Where a form and this brief disagree, this brief governs;
  where either disagrees with the code or the record, they govern and the difference is a
  finding (R732(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-19 21:16
  America/Los_Angeles (UTC−08:00), which is 05:16 UTC on Sunday 2026-12-20 (R838(c)). The day's
  windows and their margins as the 12aq-CTRL brief's TIMING has them: inside a window, or within
  30 minutes before one opens, STOP at step 0 and write nothing; later, no step starts there and
  the work holds on disk until 10:35 UTC, said so; within 15 minutes of an opening no commit is
  made. Every date and opening is read from date -u.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aq-ADOPT final report): item 0 9713322, pushed and level; claude-config then
    at 66718a98; no stop. The architect's read-out of it, given 2026-12-20 UTC, calls it clean
    by R872(a)'s test: no stop, no finding put to the PI, no departure that changes a figure.
  READ (the architect's clone of origin at 9713322ba90528aa243c48a94ed97a9c00a08af5; to be
    re-read on the box, not trusted):
    R1. HEAD 9713322ba90528aa243c48a94ed97a9c00a08af5, its parent
        78286b00a2cc8f68f0f35573d0370cdffb7e9398. The plan: sha256
        ccdbc7b02ba15b2bf0cd2ff5ded79ef925154cc5c81106d1b3626855b900a804, 4576042 bytes, 28538
        lines, last line "The decision log in this file ends at R883."; 33 lines begin "*Dated
        "; one line begins "*Dated line, no note (R869(c), SL2), ", the 12ap-OPENSCRIPT-C one.
        STANDING_RULES.md is bedf999717c875ee5bd0aa3a224e67b8f8f4f9f54e2d406697747e35e2f3a4a0.
    R2. R872(a): a clean report is accepted by one line of the form of record, "inserted by the
        next brief's item 0 just above the plan's last line, one line added and none removed,
        the item-0 check asserting exactly one new line that begins "*Dated line, no note
        (R869(c), SL2), "".
    R3. R878(b), step 2: "one read-only census of the item-0 and tree checks of record, those in
        scratch included; then one build brief for the other operations (a) names; then the
        standing-rule line, put to the PI in words. Whether a full checker (C) is built is
        decided on that census." The operations R878(a)'s option B names: reading a diff's added
        and removed lines; "the staged set is exactly this list" and "these files are
        unchanged"; the line-count sum, and finding a row after lines are inserted above it;
        per-commit values from a values file.
    R4. git ls-files lists 39 files whose names match check*.py or *check*.py, among them
        12ab_U21B/check_notes.py, 12am_close/check_item0_close_failed.py and
        check_item0_close_r1.py, and the tools' own. The checks of 12an to 12aq are not
        committed: their reports place them under ~/scratch/<session>-<task>/, in helpers/ where
        there is one.
  INFERRED — BLOCKING (verify before the next step; false = STOP): I1. Step 0 as the form's:
    HEAD and parent R1's, clean, level, one worktree; claude-config at 66718a98 or a descendant
    acceptable under R663(b), every commit past it classed; fingerprint IDENTICAL.
  INFERRED — expectation (report a mismatch, continue):
    E1. The fourteen faults, as the architect carries them from its proposal and this session's
        rulings, by the ruling that records each: R742, R763(c), R769, R771, R777, R830, R838,
        R844, R852, R874, R875, R879, R881(d)(6) and R882. The first eleven ids were not re-read
        by the architect at this writing. Each is confirmed or corrected from the ruling's own
        text at step 2; a ruling that records no such fault, or a fault of this kind the list
        lacks, is a finding.
    E2. The check files number in the low hundreds. If there are more than three hundred, say so
        before step 3 and go on.

CONTRACT (steps, in order; evidence under ~/scratch/12aq-census/):

  STEP 0 — Pre-check (read-only), as the form's, with R1 and I1. A mismatch = STOP before item
    0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. The dated line: the line between the markers inserted as its own line just above the
        plan's last line, as the form's 1a inserts one; the text between the markers without the
        eight leading spaces, on one line.
        ----- BEGIN the dated line -----
        *Dated line, no note (R869(c), SL2), 2026-12-20, session 12aq:* the 12aq-ADOPT final report (item 0 `9713322ba90528aa243c48a94ed97a9c00a08af5`) is accepted; nothing to decide.
        ----- END the dated line -----
    1b. 12aq_CENSUS/brief_12aq_CENSUS.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AQ-CENSUS line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after.
    1c. The item-0 check, written new on the terms of the 12aq-OPEN brief's D14: the staged set
        is exactly two paths, the plan as M and the brief file as A, nothing else modified or
        untracked; the staged plan's lines are HEAD's lines with one line put in directly before
        the last, that line byte-equal to 1a's, all of them and in order (computed from the two
        files' lines, not from a diff); the last line is HEAD's; lines that begin "*Dated line,
        no note (R869(c), SL2), " are HEAD's count plus one; the three rules files and every
        file of docs/session-reports/tools/ have HEAD's blob ids. Two negative controls on
        copies in scratch: the lines test given a plan with the new line put in two lines above
        the last reports false; the set test given a third path reports false. One that does not
        fail = UNPROVEN = STOP.
    1d. <check> && <commit>, one line, after one dry run; the message modelled on 0192e88's for
        its dated line. Fingerprint --compare before the push; push; level; --compare after. The
        ledger row, its staged names printed first.

  STEP 2 — The faults (read-only). For each ruling of E1, from the plan: the clause quoted that
    records the fault; the date; the brief and the check file it was in, with the file's path
    today and its sha256 if it can still be found; whose the check was (CC's, a tool's, the
    brief's own term); the operation that failed, in step 3's terms; the mechanism in one line,
    with the failing code line quoted where the file is found; how it was caught (its own
    control, a later step, the architect, a crash); and whether anything was committed on it. A
    search of the plan's rulings from R742 on for further faults of this kind, by reading and
    not by a pattern alone, each one found listed the same way. The table is CC's reading: a
    count in it is computed from its rows.

  STEP 3 — The checks (read-only).
    3a. The list first, before any file is opened: every file in the repository and under this
        lane's ~/scratch/12*/ directories that is a program run before a commit to decide
        whether the commit is made, or to prove files unchanged, or to scan what a commit
        stages: item-0 checks, step and commit checks, tree and unchanged-files checks, hold-out
        scans, literal scans and the like, with their negative controls where those are separate
        files. Found by name and by what a brief or report says ran, from the session directory
        that holds R742's check to today. The held files' and beside-files' paths are removed
        from the list before anything is opened, and the count removed is reported. Per
        directory: the files counted. A file that may be a check and may not is listed with the
        doubt stated.
    3b. One row a file in census_12aq.tsv, tab-separated, a header row first: path (as the
        record holds it; a scratch path from ~/scratch on); sha256; lines; date; the brief that
        ordered it; the commit it guarded, or "none"; committed or scratch; made new or by
        replacement from which file; then one column for each operation below, holding how the
        file does it in a few words, or empty; negative control (none, in the file, in another
        file); the faults of step 2 it carried, by ruling id; note.
    3c. The operations, each judged from the code and not from a comment: (1) the staged set
        equals a list, and how the names are read; (2) nothing else modified or untracked, and
        how; (3) files unchanged, and by what (blob ids, bytes, a status line, a diff); (4) a
        file's old content kept: append-only by bytes, by lines, or by a diff's removed count;
        (5) a line-count sum; (6) a count of lines of a kind before and after; (7) a row or line
        found after lines were inserted above it, by content or by position; (8) a diff's lines
        read, and by which filter (F1, F2 and F3 as checklib_controls.py names them, checklib's
        reader, or another, quoted); (9) a value read out of a line of another file by a
        pattern; (10) a hash compared with one typed into the check or the brief; (11) a tool
        run and its printed line read; (12) pairs of lines classed by kind, as for the rules
        file; (13) a scan for paths or literals, and its boundary rule; (14) anything else,
        named.
    3d. For operations (1) to (13): the distinct ways the files do each, each way with its
        count, its first and last use by date, one quoted line, and whether a fault of step 2 or
        a fail-open case is known for it. A way judged able to pass wrongly on some input is
        listed with that input, as a reading and not a test: no check of record is run.
    3e. What an item 0 has held, from the briefs and commits of the same span: the kinds of
        element (a block appended, more than one, a ruling file, a brief file, a dated line, a
        dated units line, closing notes on rows, a lane-line copy, an id or gloss with a
        regeneration, a copied evidence file, others), and for each item-0 commit which kinds it
        had. Then the distinct combinations, each with its count and its last date.

  STEP 4 — The read-out and its commit. 12aq_CENSUS/12aq_CENSUS.md: what was read and what was
    left out; step 2's table; 3a's counts; 3d's table whole; 3e's table whole; then, as CC's
    reading and marked so, which operations the library would have to hold to replace every
    hand-written way that carried a fault, and what in 3e a declared item 0 would have to
    express; findings; departures. census_12aq.tsv beside it. The hold-out scan and its negative
    control over both files first; a path of another lane is counted, not named. The commit
    check, on D14's terms: the staged set exactly those two as A, less a file held out, named;
    every other tracked file at HEAD's blob id; one negative control, the set test given a third
    path. <check> && <commit>, one line. Fingerprint IDENTICAL before and after the push; level;
    the ledger row.

ACCEPTANCE GATES: G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1c in one
  chain, its two controls having failed as planted. G3. Every fault of E1 confirmed or corrected
  from its ruling's text. G4. Every listed file has a row; no held file opened; no check run.
  G5. 3d and 3e computed from the rows. G6. Nothing changed but item 0's two paths and step 4's
  two; fingerprint IDENTICAL; pushed, level; ledger.

OUT OF SCOPE: any build, in checklib.py or elsewhere; any repair, rerun or removal of a check; a
  recommendation between the library and a full checker, which is the architect's to put and the
  PI's to rule; the standing-rule line; the 12aq closeout; 12ar-OPEN; any plan line but the
  dated line; any gate; /wrap.

CONSTRAINTS (task-only): ~/scratch/12aq-census/ is the one place a helper may write to or delete
  from (R658(c)). A check that fails or crashes before a commit is a stop, its own fault
  included (R705(d), R763(c)). A judgment in a table is marked as CC's reading; a count is
  computed. A term this brief leaves open is chosen by the narrowest reading and reported as a
  departure before the step that uses it.

FINAL REPORT FORMAT: plain sentences first, tables after. (0) the pre-check; (1) item 0: the
  dated line as inserted, the brief file's hash, the check's result and its controls' lines, the
  commit, the ledger; (2) the faults: the count, each E1 id confirmed or corrected, any added;
  (3) the checks: files by directory, the count left out, then 3d's table and 3e's combinations,
  each in a few lines with the read-out's path for the whole; (4) the commit, its staged names,
  hashes, any file held out; (5) findings and CC's own departures, numbered; (6) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, or a check failure, crash or unproven
  control at 1c = STOP before the item-0 commit. A check failure or crash at step 4 = STOP
  before that commit; item 0 stands. An expectation mismatch (E1, E2) is reported and the work
  continues. A spec premise that does not survive contact with disk is a finding, not an
  obstacle.

HANDBACK: Stop and report. Do not start a build or another brief. Await the next brief or ruling
  in this session.
  STOP-12AQ-CENSUS

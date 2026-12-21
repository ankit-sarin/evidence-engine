CLAUDE CODE

================================================================================
SECTION 1 — THE RULINGS TO TRANSCRIBE (R889 and R890; not in the decision log)
================================================================================

R889 and R890 are transcribed at item 0 of the brief below, by transcribe_ruling.py, as
Blocks 287 and 288. For each, the lines between its two marker lines, exclusive of those
two, are the file's byte content: same characters, same line breaks, one trailing newline.
The architect's independent hashes (R684(e)):
  r889.txt: sha256 5aac9009a5a3c2e464cd42860332f1f9b899d34da091cb9394bcdb7fe7af0f51,
            3854 bytes, 50 lines, one trailing newline.
  r890.txt: sha256 b94de5a69f33a462fc48fd0d1f23f118e7715fca18734f9cce49269a09a15db5,
            6167 bytes, 78 lines, one trailing newline.
Inside R890, the six marker lines that begin with two spaces and "-----", and the long
lines between each pair, are part of it. ~/scratch/12ar-ctrl/r889.txt, written under the
12ar-CTRL resume, holds r889.txt's bytes.

===== BEGIN r889.txt =====
RULING [evidence-engine 12ar-R889] — the 12ar-CTRL stop at step 3: correct; the cause is
  the architect's, a scan term written wider than the rule it serves; the controls table is
  committed as a byte copy; the read's other terms stand; step 3 made; no standing rule
STATUS: PI ruling, 2026-12-21 UTC, session 12ar, on architect recommendation, on the
  12ar-CTRL stop report (item 0 26830d97f0bb024a0d74b5d32e53cbd4364596cc; step 3's commit
  not made). Not on disk: written by CC to ~/scratch/12ar-ctrl/r889.txt now, and
  transcribed by transcribe_ruling.py at item 0 of the brief that follows 12ar-CTRL, in
  the block after R888's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ar-CTRL stop report, quoted; wrapped lines joined): "Held paths as
    listed: 1 hit. controls_12ar_ctrl.txt line 22, column 238, names
    ~/scratch/12aj-open/between_sessions_read.txt. That is row 20, held_files: the control
    plants a changed sha256 for the list's first row, and the script's DIFF line names that
    row's path."; "Held paths expanded: 0 hits. Other lanes and J's project name: 0 hits.
    12ar_CTRL.md is clean on all three."; "The held file itself was not opened: the script
    hashed it where it lies, as at 12aq-CTRL."; "Totals: controls 50: the forty-four
    (2a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six (2b_r1) PASS 6, RECORD 0, UNPROVEN 0;
    never-scan hits 0 and 0"; "Table of record: ~/scratch/12ar-ctrl/controls_12ar_ctrl.txt,
    e52dd1a8e976c66bfefc2c6db95e14c43c60514e4b6e64de7f8749dd5fbb391a, 25,963 B, 64 lines.";
    "Commit: 26830d97f0bb024a0d74b5d32e53cbd4364596cc (parent b0b73f9)"; "Ledger:
    e40a224be9092a847534996841d76d5fe6e51cd2".
  READ (the architect's clone at origin main 26830d97f0bb024a0d74b5d32e53cbd4364596cc):
    12ar_CTRL/brief_12ar_CTRL.md byte-identical to the architect's copy; the path the hit
    names occurs once in 12aq_close/held_files_close.txt, the committed list of record,
    once in 12aq_CTRL/controls_12aq_ctrl.txt at its line 22, the same control's row, and
    in thirty-two tracked files in all.
  INFERRED — BLOCKING (verified before the commit; false = STOP): the table in scratch is
    the one the report hashed, and both repositories are as the report left them.

R889(a) — The stop is correct: the brief made a held file's path in a staged file a hit,
  and CC held the commit. The cause is the architect's, the fourth error of session 12ar:
  what is held is a held file's content, which is never opened, quoted or committed; its
  path is in the committed list of record and in the record already, and the row that
  names it is the form of the control held_files, committed before at 12aq-CTRL. A scan
  before a commit looks for another lane's paths that the record does not hold, not for a
  path the list of record itself publishes.
R889(b) — The table is committed as a byte copy of its scratch source, CC's option (a).
  For this commit the read by O8 stands on its other terms, which found nothing: the
  expanded held paths, the other lanes' home folders and J's project name. Step 3 of the
  12ar-CTRL brief is then made as written, with that one term left out and said so in the
  read-out: the two files, the step-3 check with its control, the commit, the push, the
  fingerprint and the ledger row.
R889(c) — Readings, no row. Departure 2, the two untracked copies removed from
  12ar_CTRL/ at the stop, is accepted: files CC had made minutes before, never staged,
  equal to their scratch sources. Departure 3, the repository's own controls file run in
  place, is accepted: nothing was re-based. Finding 4, the regeneration baseline's nine
  readings, is a reading. The count for session 12ar so far: three stops (R886(a),
  R888(a), this one); four errors of the architect's. This ruling names no pin, adopts
  nothing, and states no standing rule.
===== END r889.txt =====

===== BEGIN r890.txt =====
RULING [evidence-engine 12ar-R890] — the 12ar-CTRL final report accepted; the new pinned
  bytes named and the suspension of the script's adoption lifted, and the library's line
  adopted, both in the PI's words "Approve 1 AND 2 AS RECOMMENDED", two standing rules;
  how they enter the rules file; what is carried
STATUS: PI ruling, 2026-12-21 UTC, session 12ar, on architect recommendation, on the PI's
  words "Approve 1 AND 2 AS RECOMMENDED" and the 12ar-CTRL final report (item 0
  26830d97f0bb024a0d74b5d32e53cbd4364596cc; read-out
  4608ce4c599bd1aa9140ffff61862561b140339b). Transcribe at item 0 of the brief below, in
  the block after R889's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ar-CTRL stop report and final report, quoted; wrapped lines joined):
    "Totals: controls 50: the forty-four (2a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six
    (2b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0 and 0"; "B4: sl1_check.py
    6a361bbf…f162 and checklib.py db57a2c3…3319 (with sl1_check_controls.py 035a2195…f77c)
    were equal before and after each run"; "Commit:
    4608ce4c599bd1aa9140ffff61862561b140339b (parent 26830d9)"; "Ledger:
    953c1ba5c970848cf0e714426c8e2ec176811c9b"; "Ledger:
    e40a224be9092a847534996841d76d5fe6e51cd2".
  READ (the architect's clone at origin main 4608ce4c599bd1aa9140ffff61862561b140339b, each
    hash from a line that was read): sl1_check.py sha256
    6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py sha256
    db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319;
    12ar_CTRL/controls_12ar_ctrl.txt sha256
    e52dd1a8e976c66bfefc2c6db95e14c43c60514e4b6e64de7f8749dd5fbb391a, its first line naming
    those two hashes; 12ar_CHECKLIB/controls_12ar_checklib.txt, the library's own controls
    on the same checklib.py; in docs/plan/standing_rules_ids.txt, "A R885(c)" the last line
    of Tier A.
  READ (the PI's message stamped 2026-12-21 06:01 UTC, and the architect's message it
    answers): his words in STATUS; the two items as put, quoted in (b) and (c).

R890(a) — The 12ar-CTRL final report is accepted as committed: item 0 26830d9 (SL2's dated
  line for the 12ar-CHECKLIB final report; Block 286; r888.txt; the brief file), ledger
  e40a224; the read-out and the controls table 4608ce4, ledger 953c1ba. Every control of
  sl1_check.py failed as planted on the new bytes of checklib.py: forty-two PASS and two
  RECORD of the forty-four, six PASS of the six, none UNPROVEN. CC's departures in both
  reports are accepted.
R890(b) — The pinned bytes: the PI's ruling, in his words "Approve 1 AND 2 AS
  RECOMMENDED". Item 1 as put, on one line:
  ----- BEGIN item 1 as put -----
  1. **The new pin.** Clause 4's first half is met. Do you name the new pinned bytes: `sl1_check.py` unchanged at `6a361bbf…f162`, and `checklib.py` at `db57a2c3…3319`? That replaces the hashes in standing rule R883(c) and lifts the suspension. I recommend yes. *Confidence: high.*
  ----- END item 1 as put -----
  From this ruling this clause is a standing rule. The bytes R883(b)'s clause 4 pins are
  these, in full, read from origin at 4608ce4, and they replace the two hashes of R883(c):
  sl1_check.py sha256 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162,
  unchanged; checklib.py sha256
  db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319. Wherever a clause says
  "the pinned bytes", or names R883(c) for them, these are meant; the full hashes govern
  the shortened ones of the item as put. The suspension that began at the commit b0b73f9
  is lifted: every control failed as planted on these bytes (12ar_CTRL/controls_12ar_ctrl.txt,
  and for the library's own operations 12ar_CHECKLIB/controls_12ar_checklib.txt), and this
  clause names the hashes. The script is again an open's and a closeout's check.
R890(c) — The library: the PI's ruling, in the same words. Item 2 as put, its
  recommendation on one line:
  ----- BEGIN item 2's recommendation as put -----
  I recommend approving it. *Confidence: moderately high.* It has now been used beside two item-0 checks and agreed on every line. The cost is that every library change suspends the script until the fifty are re-run, which today took 20 seconds.
  ----- END item 2's recommendation as put -----
  From this ruling the text between the markers below is a standing rule, as put and
  approved, on one line:
  ----- BEGIN the library's line as approved -----
  **Checks from the library.** An item-0 check or a tree check is written from the operations of `checklib.py` wherever one applies, and by hand only where none does. Each hand-written assertion is named as such in the report. Every check still proves itself with negative controls that must fail. `checklib.py` is changed only with its controls run before and after the change.
  ----- END the library's line as approved -----
  The operations are the nine of checklib.py at (b)'s bytes, as 12ar_CHECKLIB/12ar_CHECKLIB.md
  describes them, R888(d)'s readings among them. A hand assertion beside an operation is
  no longer ordered; a brief may still order one.
R890(d) — How (b) and (c) enter the rules file. At the item 0 that transcribes this
  ruling, "A R890(b)" and "A R890(c)" are added to the id list's Tier A after "A
  R885(c)", each with a gloss carried in that brief, and STANDING_RULES.md is regenerated
  by the command of record, its check allowing R766(b)'s three kinds of changed line and
  no other. "A R883(c)" stays in the list as the record of the first pin. No other
  standing rule changes.
R890(e) — Carried. The full-checker question returns to the PI when about ten item 0s
  have used the library (R884(c)); the item 0 that transcribes this ruling is the second.
  Next: the wording batch, the first fast package (R869(b)). The 12ar closeout is made by
  the script at (b)'s bytes (R885(c)), its band line read with R887(c), and its brief
  writes an empty diff file with its header alone (R886(c)). The tools list keeps the
  launcher's snapshots first (R887(e)). The count for session 12ar so far: three stops;
  four errors of the architect's (R889(c)).
===== END r890.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ar-ADOPT] — rules adoption, item 0 alone: R889 and R890 as Blocks
  287 and 288; "A R890(b)" and "A R890(c)" into the standing-rules list with their glosses;
  STANDING_RULES.md regenerated; this brief committed as pasted. STOP for the architect.
PURPOSE: R890 names the new pinned bytes of the open and closeout script and adopts the
  check library's line, both in the PI's words. This brief puts the two rulings and the two
  standing clauses on disk. Docs only: one evidence-engine commit and its ledger commit. No
  tool, engine or test edit. No gate. No model call. No live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ar-CTRL, continuing. If this block as pasted does not end with
  the line STOP-12AR-ADOPT, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 287 and 288 appended by the tool;
  nothing else); docs/plan/standing_rules_ids.txt (two lines added);
  docs/plan/standing_rules_glosses.json (two keys added); docs/plan/STANDING_RULES.md
  (regenerated by the command of record); 12ar_open/r889.txt and 12ar_open/r890.txt (new);
  a new directory 12ar_ADOPT/ (brief_12ar_ADOPT.md); ~/scratch/12ar-adopt/ (new); the
  claude-config ledger (one commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; every
  line of the three rules files but those step 1 names; every file under
  docs/session-reports/tools/ (run, never edited); 12aa_SETUP/rules_glosses.json and
  CLAUDE.md; every earlier evidence file; the held files (not opened). No pytest run.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/; a tool is named by its file name under
  docs/session-reports/tools/. Two rulings are transcribed in one commit: the order of the
  blocks and the "beside" clause of each are taken from the pattern, the record's most
  recent commit that transcribed more than one block, which CC finds in the log and quotes
  before composing (R732(a)); the "beside" values 1b carries are the architect's dry run's,
  and where the pattern's form differs the pattern governs and the difference is a finding.
  Every text this brief carries between markers, and the brief file, is written by a
  program from the session's transcript of this paste (R887(a)).

THE CHECK IS WRITTEN FROM THE LIBRARY (R890(c), a standing rule from that ruling and not in
  the rules file until this item 0 lands, so restated): "An item-0 check or a tree check is
  written from the operations of `checklib.py` wherever one applies, and by hand only where
  none does. Each hand-written assertion is named as such in the report. Every check still
  proves itself with negative controls that must fail."

TIMING: valid from issue. The issue time is the PI's message stamp, Sunday 2026-12-20 22:01
  America/Los_Angeles (UTC-08:00), which is 06:01 UTC on Monday 2026-12-21; it is that stamp
  and not a reading of the box's clock. Valid outside the day's window (R812(a)). Inside a
  window, or within 30 minutes before one opens, at step 0: STOP, write nothing. Within 15
  minutes of an opening no commit is made: hold with the work on disk and resume after
  10:35 UTC. The blocks' transcribed date is the item-0 commit's UTC date, read by date -u
  straight before the renders; their made dates are the rulings' own, 2026-12-21.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ar-CTRL final report, quoted): "Commit:
    4608ce4c599bd1aa9140ffff61862561b140339b (parent 26830d9)"; "Ledger:
    953c1ba5c970848cf0e714426c8e2ec176811c9b"; "r889.txt: ~/scratch/12ar-ctrl/r889.txt,
    written once by program from transcript entry 2230. It is
    5aac9009a5a3c2e464cd42860332f1f9b899d34da091cb9394bcdb7fe7af0f51, 3,854 B, 50 lines".
  READ (the architect's clone of origin main at 4608ce4c599bd1aa9140ffff61862561b140339b):
    R1. Its parent 26830d97f0bb024a0d74b5d32e53cbd4364596cc. The plan: sha256
        4306a41352a2ee931906bb169b1075d5300f553e49ac903740b100d281a1fbaf, 29146 lines, last
        line "The decision log in this file ends at R888.".
    R2. The rules files: docs/plan/STANDING_RULES.md
        808e068a0a6f18430de07099d39238d6ef5024eacf03c55268761dccbde61c64;
        docs/plan/standing_rules_ids.txt
        7541f6655949c83ef89a0972873df590b079f511c66f9a57d64dedf010988320, in which "A
        R885(c)" is the last line of Tier A, a blank line after it;
        docs/plan/standing_rules_glosses.json
        97fc50d71cc0b49529264eea9aef8ae0608457b5ce78e54304a77251c509449d, 56 keys, the last
        "R885(c)". The tools: checklib.py
        db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319; transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151; extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2.
    R3. The architect's dry run of this item 0 on a copy of that tree, the date 2026-12-21
        and the brief file a stand-in: the appends printed "appended Block 287 (R889): +61"
        and "appended Block 288 (R890): +89", and --check-plan "Block 287 (R889):
        byte-identical True; generated 6234 B, plan 6234 B" and "Block 288 (R890):
        byte-identical True; generated 11101 B, plan 11101 B"; the plan then had 29296 lines
        and 4682699 bytes; the id list was then
        3234bbbebe8c2fb166eb0623b4f36ab7384498878da56076a1df3ad1a4fc8756; the tool printed
        "wrote docs/plan/STANDING_RULES.md: 109 clauses of 2211"; the Selection line read "-
        Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log."; the
        regenerated file gained "## R890(b)" and "## R890(c)" directly after R885(c)'s
        section and no other heading; its other differing lines were the three header lines
        and eleven "Named by" lines that only append ids; git diff --numstat read 150 and 0
        for the plan, 64 and 14 for the rules file, 2 and 0 for the id list, 3 and 1 for the
        glosses file. Readings; the box's figures govern.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 4608ce4c599bd1aa9140ffff61862561b140339b, proved by git cat-file -e, the tree
        clean and level with origin after a fetch; the plan, the rules files and the tools
        at R1's and R2's values.
    B2. ~/scratch/12ar-ctrl/r889.txt has Section 1's sha256 for r889.txt.
    B3. claude-config is level with its origin after a fetch and clean but for other lanes'
        pending ledger rows; 953c1ba5c970848cf0e714426c8e2ec176811c9b is HEAD or an ancestor
        of it, and each commit after it is another lane's that removes no row of this lane
        and leaves this lane's lane lines as they are (R663(b) read with R834(b)).
    B4. The command of record, run at HEAD before any edit into a file under
        ~/scratch/12ar-adopt/, exits 0, and its output differs from HEAD's STANDING_RULES.md
        only in the Plan blob and Selection header lines and in "Named by" lines that only
        append ids. Any other differing line = STOP before the first edit.
    B5. After 1c and 1d the rules file differs from HEAD's only as R890(d) allows: R766(b)'s
        three kinds, checked at 1f. Any other changed line = STOP, nothing committed.
  INFERRED — expectation (report a mismatch, continue): X1. R3's figures, each printed
    beside the box's.

CONTRACT (steps, in order; evidence under ~/scratch/12ar-adopt/):

  STEP 0 — date -u against TIMING; B1 to B4; the fingerprint compared, IDENTICAL, by the
    command 12aq_close/fingerprint_close.txt records.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ar_open/r889.txt and 12ar_open/r890.txt: for each, the lines between its markers
        in Section 1, taken from this paste by program, one write, hashed straight after
        against Section 1's hash (R738(b)); r889.txt also equal to its scratch copy of B2.
        A mismatch = STOP (R739(b)).
    1b. ~/scratch/12ar-adopt/block287.json and block288.json. In both: transcribed = the
        commit's UTC date; item "item 0 of the 12ar-ADOPT brief"; made_by PI; made_date
        2026-12-21; session 12ar; sentence form model, followed "12ar-ADOPT brief". For 287:
        tag R889, prev_ends R888. For 288: tag R890, prev_ends R889. The values between the
        markers, each without the eight leading spaces, on one line; the two "beside"
        values are the dry run's (PATHS and FORM):
        ----- BEGIN 287 beside -----
        Block 288, the two ids and glosses, the regenerated rules file and the brief file it orders
        ----- END 287 beside -----
        ----- BEGIN 287 report -----
        the 12ar-CTRL stop report (item 0 `26830d97f0bb024a0d74b5d32e53cbd4364596cc`; step 3's commit not made)
        ----- END 287 report -----
        ----- BEGIN 287 report_short -----
        the 12ar-CTRL stop report (item 0 26830d9; step 3's commit not made)
        ----- END 287 report_short -----
        ----- BEGIN 288 beside -----
        Block 287, the two ids and glosses, the regenerated rules file and the brief file it orders
        ----- END 288 beside -----
        ----- BEGIN 288 report -----
        the PI's words "Approve 1 AND 2 AS RECOMMENDED" and the 12ar-CTRL final report (item 0 `26830d97f0bb024a0d74b5d32e53cbd4364596cc`; read-out `4608ce4c599bd1aa9140ffff61862561b140339b`)
        ----- END 288 report -----
        ----- BEGIN 288 report_short -----
        the PI's words "Approve 1 AND 2 AS RECOMMENDED" and the 12ar-CTRL final report (item 0 26830d9; read-out 4608ce4)
        ----- END 288 report_short -----
        Each block rendered to stdout and its header read as one sentence; then --append and
        --check-plan for 287, then for 288. A refusal = STOP, nothing committed.
    1c. The id list: the two lines "A R890(b)" and "A R890(c)", in that order, put in
        directly after the line "A R885(c)", found by its content; its diff printed whole.
        The glosses file: two keys, "R890(b)" then "R890(c)", added after the last, written
        as the file writes its other entries, each value the text between its markers
        without the eight leading spaces, on one line:
        ----- BEGIN the gloss of R890(b) -----
        The bytes R883(b)'s clause 4 pins, from 2026-12-21: sl1_check.py sha256 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162 and checklib.py sha256 db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319; they replace R883(c)'s two hashes, "the pinned bytes" in any clause means these, and the suspension that began when checklib.py changed is lifted.
        ----- END the gloss of R890(b) -----
        ----- BEGIN the gloss of R890(c) -----
        An item-0 check or a tree check is written from checklib.py's operations wherever one applies and by hand only where none does, each hand-written assertion named as such in the report; every check still proves itself with negative controls that must fail; checklib.py is changed only with its controls run before and after the change.
        ----- END the gloss of R890(c) -----
    1d. STANDING_RULES.md regenerated by the command of record (the one B4 ran, its --out
        the file itself), after 1b and 1c, when the plan and the id list have the bytes this
        commit will carry; the tool's printed line quoted. A refusal or a nonzero exit =
        STOP, nothing committed.
    1e. 12ar_ADOPT/brief_12ar_ADOPT.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AR-ADOPT line, one trailing newline, written once; sha256, bytes and
        lines straight after (R784(g)(v)).
    1f. The item-0 check, written from the library. Item 0 appends two blocks to the plan,
        adds two lines to the id list and two keys to the glosses file, regenerates the
        rules file, and adds three files; it removes nothing.
        (i) O1: the staged set is exactly seven: M the plan, docs/plan/STANDING_RULES.md,
            docs/plan/standing_rules_ids.txt and docs/plan/standing_rules_glosses.json; A
            12ar_open/r889.txt, 12ar_open/r890.txt and 12ar_ADOPT/brief_12ar_ADOPT.md. O2:
            nothing else, ignored files not examined.
        (ii) O4: HEAD's plan is the start of the staged plan. O5, between HEAD's plan and
            the staged plan: lines beginning "**Block " change by two; lines beginning
            "*Dated " by none; six-cell "| INT-" rows by none. By hand: the two new block
            lines are for 287 and R889 and for 288 and R890, in that order; the last line is
            "The decision log in this file ends at R890."; --check-plan prints
            "byte-identical True" and exits 0 for each block; the numstat is read into the
            evidence.
        (iii) O4: the staged id list is HEAD's with one run of two lines put in, the line
            before it "A R885(c)"; by hand, the two lines are 1c's, in order.
        (iv) By hand: the glosses file, parsed, is HEAD's parsed with the two keys added
            last, in order, each value equal to 1c's text; every earlier key and value is
            HEAD's, in HEAD's order.
        (v) By hand (no operation classes the rules file's line pairs): its "## " headings
            are HEAD's, in HEAD's order, with "## R890(b)" and "## R890(c)" directly after
            "## R885(c)" and no other new one. With those two sections taken out, it has as
            many lines as HEAD's file, and every pair of lines that differ is a header line
            (the Plan blob, Id list or Selection line) or a "Named by" line of which the new
            one only appends ids to the old, "Named by: none." counting as an empty list.
            The Plan blob line carries the sha256 of the staged plan and the Id list line
            that of the staged id list, each computed. Within R890(c)'s section the one line
            between the markers of "the library's line as approved" is byte-equal to the
            same line of r890.txt, and within R890(b)'s section the two full hashes are
            those of r890.txt's clause (b). Each differing pair is written with its kind to
            an evidence file.
        (vi) By hand: r889.txt and r890.txt have Section 1's two hashes and the brief file
            1e's. O3, by files: every tool, 12aa_SETUP/rules_glosses.json, and every file
            12ar_open/ and 12ar_CTRL/ hold at HEAD have HEAD's blob ids.
        (vii) O8, the whole-components rule, over the seven staged texts and paths, for the
            needle list of other lanes' home folders the 12ar-CTRL read used
            (~/scratch/12ar-ctrl/needles_other_homes.txt): no hit. A held file's listed path
            is not a needle (R889(a)).
        (viii) Negative controls on scratch copies: O1 given an eighth path does not hold;
            O4's start test given HEAD's plan with one byte changed does not hold; O4's
            insertion test given the id list with three lines put in does not hold; (v)'s
            "Named by" test given a pair whose new line lacks an id of the old reports
            false. One that does not fail = UNPROVEN = STOP.
        The report lists (ii)'s, (iv)'s, (v)'s and (vi)'s hand assertions as hand-written.
    1g. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 9713322ba90528aa243c48a94ed97a9c00a08af5's. Push; level; the
        fingerprint IDENTICAL. The ledger row in ~/claude-config: staged names printed
        first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)), other lanes'
        rows it carries counted and named (R654(d)); push; level. A failing or crashing
        check = STOP, nothing committed (R705(d), R763(c)); the tracked files are restored
        to HEAD's bytes, with the work kept in scratch (R888(d)).

ACCEPTANCE GATES:
  G1. One commit of the seven paths that passed 1f in one chain, its four controls having
      failed as planted; r889.txt and r890.txt at the architect's hashes; B5 held.
  G2. Pushed, level; fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: any run of sl1_check.py or of a controls file; any tool edit; any other id or
  gloss, and "A R883(c)" stays; any plan line but the two blocks; the wording batch; the
  12ar closeout; a gate or any pytest run; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ar-adopt/ is the one
  place a helper may write to or delete from (R658(c)).

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then step 0's lines; the pattern commit CC found and its form as quoted;
  both rendered headers; the sha256, bytes and lines of r889.txt, r890.txt and the brief
  file; what the appends and --check-plan printed; the id list's diff; the two glosses as
  written; the tool's printed line and the Selection line before and after; R3's figures
  each beside the box's; the check's lines by operation and by hand, its count of differing
  pairs by kind and its four controls; the new sha256, bytes and lines of the plan and the
  three rules files; the commit, its staged names, its ledger commit; the fingerprint line.
  Then findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false = STOP before item 0. A 1a mismatch, a refused
  render, append or regeneration, B5 false, or a check that fails, crashes or has an
  unproven control = STOP before the commit. X1 false and a finding outside these steps are
  reported and the run continues. A spec premise that does not survive contact with disk is
  a finding, not an obstacle.

HANDBACK: Stop and report. Do not start any other brief. Await the next brief or ruling in
  this session.
  STOP-12AR-ADOPT

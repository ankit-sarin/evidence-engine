CLAUDE CODE

================================================================================
SECTION 1 — RULINGS TO TRANSCRIBE (R882 and R883; neither is in the decision log)
================================================================================

The two rulings are transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next two blocks of the decision log:
R882 as Block 280, R883 as Block 281. The lines between each pair of marker lines, exclusive of
the markers, are the byte content of the file the markers name. Write each file from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype a ruling. The
architect's independent hashes:
  r882.txt: sha256 115f92a75ce7b34ed13a2ade69204013e06934c049039a6eab3548e6b246784c,
            6413 bytes, 80 lines, one trailing newline.
  r883.txt: sha256 d7099eaaa41ea51927eea603c6048481543b62bfdcd52b55f4bd1033cebf7059,
            8215 bytes, 82 lines, one trailing newline.
R882 was pasted before, with its resume, and CC wrote it to ~/scratch/12aq-ctrl/r882.txt; the
file of this item 0 is written from this section, and a cmp against that copy is a reading.
Inside r883.txt, the four marker lines whose text begins "-----" and the long lines between each
pair are part of the ruling.

===== BEGIN r882.txt =====
RULING [evidence-engine 12aq-R882] — the 12aq-CTRL stop before step 6: correct; every
  control held on the script's bytes; the fault is in the literal scan, CC's program on a
  loose term of the brief's; the corrected scan accepted on stated terms; the label kept by
  regen_gloss accepted; step 6 then run; no standing rule
STATUS: PI ruling, 2026-12-20 UTC, session 12aq, on architect recommendation, on the
  12aq-CTRL stop report (item 0 4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2; step 6 not made).
  Not on disk: written by CC to ~/scratch/12aq-ctrl/r882.txt now, and transcribed by
  transcribe_ruling.py at the next item 0, in the block after R881's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-CTRL stop report, quoted; wrapped lines joined): "Every control held
    on R2's two hashes: the forty-four gave 42 PASS and 2 RECORD, the six gave 6 PASS, no
    control was UNPROVEN, and the never scan had no hit."; "it found 11 of HEAD's 12
    literals and missed 12ao_close."; "In HEAD's file that name only occurs inside
    collected_ids_12ao_close.txt"; "On HEAD's file it found all 12 literals."; "On the
    working copy it found 0 hits."; "the scan of record (2b1f20b6…) is unchanged."; "The
    working copy is ~/scratch/12aq-ctrl/sl1_check_controls.py, 035a2195…, 678 lines.";
    "extract_rules.py:139 writes that label; sl1_check.py does not read by it."; "Nothing
    is staged; the tree is clean at 4dcc97e.".
  READ (the architect's clone at origin main 4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2): the
    item-0 commit, child of 79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a, three paths, 86 lines
    added to the plan, whose last line is "The decision log in this file ends at R881.";
    12aq_CTRL/brief_12aq_CTRL.md and 12aq_open/r881.txt byte-identical to the architect's
    copies; in sl1_check_controls.py there, the name 12ao_close occurs on two lines and
    only inside collected_ids_12ao_close.txt; extract_rules.py writes each gloss line with
    the words "Gloss (CC's, not ruled): " before it.
  INFERRED — BLOCKING (verified by (b)'s runs; false = STOP, nothing committed): the scan
    with its one boundary corrected finds all twelve of HEAD's literals and none in the
    working copy, as the report's reading has it, and the working copy and the two script
    files are the bytes the runs of step 4 used. The architect has read neither the scan
    nor the working copy: both lie in scratch.

R882(a) — The stop is correct: a negative control that does not find what was planted
  leaves its check unproven, and nothing was committed on it. The controls themselves are
  not in question: all fifty held on the two hashes of the brief's R2. The fault is in the
  literal scan. CC's pattern took a directory's name only where a word boundary stands on
  both sides, and none stands between an underscore and a digit. The brief's term is the
  architect's and was loose: it said "no token is" a name of that form, and the name of
  record stands inside a longer file name. The control the brief ordered caught it. The
  count so far in 12aq: two stops, R879's and this one, each on a check of CC's own; four
  errors of the architect's, this term the fourth.
R882(b) — The corrected scan is accepted on these terms. It is the scan of record with one
  change: a name of the form 12xx_close or 12xx_open is found wherever no letter and no
  digit stands directly before or after it, as the report's reading has it. No other line
  changes. Its diff against the scan of record is printed whole, and the scan of record is
  kept under its own name. Then, in order: (i) the sha256 of the working copy, of
  sl1_check.py and of checklib.py, each equal to the one step 4's table names; (ii) the
  negative control over HEAD's sl1_check_controls.py, which must find each of the twelve;
  (iii) one more control, a file made in scratch that holds one literal of each of the four
  forms, each standing inside a longer file name and joined to it by an underscore, of
  which the scan must find all four; (iv) the scan over the working copy, which must find
  none, or a hit is handled as step 5 has it. (ii) or (iii) short of all = STOP, nothing
  committed. Step 4 is not run again unless the working copy changes. Then the brief's step
  6 to its end, the read-out telling this stop with both scans' results. The clock is read
  by date -u first; the brief's TIMING holds.
R882(c) — Readings and dispositions, no row.
  (i) regen_gloss keeps the label that begins its gloss line: accepted. The brief's C1 lets
    a label stay when a file's format fixes it and names the script as its reader; this one
    is fixed by extract_rules.py, which writes the file, and it belongs to no close
    directory and no day. It is listed in the read-out beside the six labels the script
    reads by, with the line of extract_rules.py that writes it.
  (ii) The values a control invents for its own plant, which the inventory found and the
    brief's R4 did not list (the zeros, the planted file names, the date and directory name
    of temp_root's planted file, the model name in health_fail's planted line), are not
    literals of a close directory or a day and may stay. The read-out lists those kept.
  (iii) The inventory's control column is given exactly in the read-out, as the report says
    it would be.
  (iv) The stray sed in the item-0 ledger command, which wrote nothing: a reading
    (R656(d)).
  (v) claude-config one commit past 61cea96, another lane's change to primer.md, this
    lane's lane lines still one run: acceptable under R663(b), as the report reads it.
  (vi) Carried to step 2 of R878(b): this stop's kind, a pattern's word boundary beside an
    underscore; the fourteenth fault in a check's own mechanics since 2026-10-30.
R882(d) — When step 6 has landed, the condition of R880(c) and R881(c) is met on the
  record: every control failed as planted on the bytes of sl1_check.py and checklib.py that
  ran beside 12aq-OPEN, and that run is J's second. Adoption is not made by this ruling:
  the adopting ruling amends standing rules and is put to the PI in words. This ruling
  states no standing rule and changes none. After the step-6 commit and its ledger row,
  report as the brief's FINAL REPORT FORMAT has its items (5) to (8), with the corrected
  scan's diff, and stop. Do not use the script for an open. Do not start another brief.
===== END r882.txt =====

===== BEGIN r883.txt =====
RULING [evidence-engine 12aq-R883] — SL1's script adopted for opens, in the PI's words "1"
  and "approved"; the adopting text a standing rule; closeouts not yet adopted; the
  12aq-CTRL final report accepted and J's second run met; one error of the architect's in
  the text as put, corrected in (c)
STATUS: PI ruling, 2026-12-20 UTC, session 12aq, on architect recommendation, on the PI's
  words "1" and "approved" and the 12aq-CTRL final report (item 0
  4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2; step 6
  78286b00a2cc8f68f0f35573d0370cdffb7e9398). Transcribe at item 0 of the brief below by
  transcribe_ruling.py, in the block after R882's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-CTRL final report, made after R882, quoted; wrapped lines joined):
    "Step 6 is committed and pushed, after R882's corrected literal scan cleared its
    controls"; "Every control held on R2's two hashes: the forty-four gave 42 PASS and 2
    RECORD, the six gave 6 PASS, and none was UNPROVEN."; "The working copy did not change,
    so I didn't run them again."; "expected 12; found 12; not found []; rc 0"; "expected 4;
    found 4; rc 0"; "hits 0; rc 0"; "Fingerprint: IDENTICAL before and after the push.".
  READ (the architect's clone at origin main 78286b00a2cc8f68f0f35573d0370cdffb7e9398):
    that commit is the child of 4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2 and changes three
    paths; sl1_check.py is 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162
    and checklib.py 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1, each
    as it was at e0175ee; sl1_check_controls.py is
    035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c;
    12aq_CTRL/controls_12aq_ctrl.txt ends "controls 50: the forty-four (4a_r1) PASS 42,
    RECORD 2, UNPROVEN 0; the six (4b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0
    and 0; each part run once, so no earlier run's UNPROVEN row"; in the controls file the
    rule by which control() counts a PASS is as it was, and what changed beside it is the
    baseline column; 12ap_close/sl1_compare_12ap_close.txt names the script of the
    closeout's run as 86ba16a0….
  READ (the PI's messages stamped 2026-12-20 03:50 UTC and 04:14 UTC, and the architect's
    messages they answer): "1" and "approved"; the three options and the recommendation as
    put, and the seven clauses as put, quoted in (b).
  INFERRED: none that a clause below rests on.

R883(a) — The 12aq-CTRL final report is accepted as committed: item 0 4dcc97e, ledger
  cf33cea; step 6 78286b0, ledger 2bd98861. CC's departures 6 to 9 are accepted as
  reported. The condition of R880(c) is met: every control failed as planted on the bytes
  of sl1_check.py and checklib.py that ran beside 12aq-OPEN, and that run is J's second.
  J's first, beside the 12ap closeout, ran on the script's earlier bytes, before R877(c)'s
  fix.
R883(b) — The PI's rulings. On adoption, "1", of these as put, each on one line:
  ----- BEGIN the three options and the recommendation as put -----
  1. **Adopt for opens now; adopt for closeouts after one more side-by-side run.** The 12ar open is made by the script, with a short brief. The 12aq closeout is made the long way once more, with the script beside it on the current bytes. This costs one more long closeout.
  2. **Adopt for both now.** This is the fastest route to short sessions. The risk is that the first closeout made by the script alone runs on bytes never compared against a closeout.
  3. **Hold adoption and fix two known limits first.** The script checks only one ruling per open, and an exception silences a whole check. Fixing them changes the script, so both validation runs and the controls would have to be repeated.
  I recommend 1. *Confidence: moderately high.* The two limits in option 3 do not need a script change. The adopting ruling can say that exceptions are not used, and that extra rulings stay with the item-0 check, which remains in the brief either way.
  ----- END the three options and the recommendation as put -----
  On the wording, "approved". From this ruling the text between the markers below is a
  standing rule, in the PI's word as put, each clause on one line, the sub-items of 7
  joined to their item:
  ----- BEGIN the seven clauses as approved -----
  1. **Adopted for opens.** From 12ar-OPEN, an open's mechanical checks are made by `sl1_check.py` with `checklib.py` beside it. The script runs once, after item 0, with the last close directory named and a values file written from the brief. `session_open_check.py` is no longer run at an open, and earlier briefs are not re-read.
  2. **What the open brief still carries.** The rulings to transcribe; item 0 with its own check; the fetch, commits, pushes and ledger rows; the five values of the values file; the gate with its hold and band; and the evidence commit.
  3. **Reading the script's output.** Every line the script prints is explained in the report. A difference the brief did not predict is a stop before the gate. A crash or a refusal by the script is a stop.
  4. **Pinned bytes.** The script is adopted at `sl1_check.py` `6a361bbf…2162` and `checklib.py` `2e414c87…b9ab1`. The open hashes both before the run, and a mismatch is a stop. A change to either file suspends adoption until every control has failed as planted on the new bytes and a ruling names the new hashes. The controls are not run at each open.
  5. **Two limits, handled by rule.** No exception is given in the values file, because an exception excuses a whole check; an expected difference is predicted in the brief instead. The script checks one ruling and one block, so any further ruling in an item 0 is checked by item 0's own check.
  6. **Closeouts are not yet adopted.** The 12aq closeout is made by the 12ap closeout's form, with the script beside it at the pinned bytes and compared line by line. A ruling then adopts it for closeouts or does not.
  7. **What this amends.** R747(b): the nightly's ids and the health job's read are the script's at an open; the recount and the row count are made at package close only. R749(b): "as an explicit step" reads "by the script at an open". R869(c): its "until the script is validated and adopted" is met for opens.
  ----- END the seven clauses as approved -----
R883(c) — A standing rule with (b), correcting an error of the architect's in it. Clause 4
  as put shortens the hash of sl1_check.py to an ending the hash does not have: the
  architect typed it and did not read it from a line. The text as put is not edited (R102).
  The bytes adopted are these, in full, read from origin at 78286b0, and they govern clause
  4: sl1_check.py sha256 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162;
  checklib.py sha256 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1. The
  PI is told of it beside this ruling. The count so far in 12aq: two stops; five errors of
  the architect's, this the fifth.
R883(d) — How (b) and (c) enter the rules file. At the item 0 that transcribes this ruling,
  "A R883(b)" and "A R883(c)" are added to the id list's Tier A after "A R872(a)", with the
  two glosses carried in the brief below, and STANDING_RULES.md is regenerated by the
  command of record; its check allows R766(b)'s three kinds of changed line and no other.
  The clauses that clause 7 amends, R747(b), R749(b) and R869(c), stay in the file as they
  are written (R102); where one of them and R883(b) differ, R883(b) is the later rule and
  governs. No other standing rule changes.
R883(e) — Terms that follow from (b), task terms and no standing rule. The 12ar-OPEN brief
  is written in full for its own steps and names no chain of earlier open briefs as its
  form. The 12aq closeout's brief names the 12ap closeout's brief as its form and runs the
  script beside it (clause 6). Carried: the six newer controls need two reference
  directories on different engine trees; step 2 of R878(b), the census, is next in the
  tools work, with the fourteen faults of record.
R883(f) — Next: the brief below, which stops for the PI. Then the session's remaining work
  as the plan lists it, or its close, as the PI says.
===== END r883.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aq-ADOPT] — item 0 only: R882 and R883 as Blocks 280 and 281; two ids
  into the standing-rules list with their glosses; STANDING_RULES.md regenerated; this brief
  committed as pasted. SL1's script is adopted for opens by R883(b) and (c); nothing is run with
  it here. STOP for the PI.
PURPOSE: A docs change: the plan, the three rules files, two ruling files and this brief. No
  engine, test, script, spec, codebook or tools change, so no gate. No model load, no live
  write, no row moved, no plan line but the two blocks.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that ran 12aq-CTRL, continuing. If this block as pasted does not end with the
  line STOP-12AQ-ADOPT, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 280 and 281 appended by the tool; nothing
  else); docs/plan/standing_rules_ids.txt (two lines added);
  docs/plan/standing_rules_glosses.json (two keys added); docs/plan/STANDING_RULES.md
  (regenerated by the command of record); 12aq_open/r882.txt and 12aq_open/r883.txt (new); a new
  directory 12aq_ADOPT/ (brief_12aq_ADOPT.md); ~/scratch/12aq-adopt/ (new); the claude-config
  ledger; git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every file of docs/session-reports/tools/ (run,
  never edited; not one byte); 12aa_SETUP/rules_glosses.json and CLAUDE.md; every existing file
  of the record; every other line of the three rules files than this brief names;
  ~/scratch/12aq-ctrl/r882.txt (read, never edited). sl1_check.py is not run. Both provider key
  names are set in this shell: no value is read (R855(f)).

FORM (R784(g)(iv)): 12ap_P1READ/brief_12ap_P1READ.md (sha256
  ac1b8baf33847135ca86492ea7f5361726d5496873081b1cbbf63cbeb170eec3, 241 lines), the last item 0
  that added an id with its gloss and regenerated the rules file (0192e88), for its 1c and 1d
  and the brief it names for the way a gloss is written into the file; the command of record is
  the one its record ran. 12aq_CTRL/brief_12aq_CTRL.md (sha256
  7116f96e104f9f3d562fd1dd92dea1bb0d62f7ad7a46ffbb159854a6b3f27543, 400 lines), which this
  session ran, for TIMING's terms, step 0, the block's metadata form, the brief file, the
  check-and-commit chain and the ledger row. Verify the two hashes; say before step 0 what was
  not read whole. Where a form and this brief disagree, this brief governs; where either
  disagrees with the code or the record, they govern and the difference is a finding (R732(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-19 20:14
  America/Los_Angeles (UTC−08:00), which is 04:14 UTC on Sunday 2026-12-20 (R838(c)). The day's
  windows and their margins as the 12aq-CTRL brief's TIMING has them: inside a window, or within
  30 minutes before one opens, STOP at step 0 and write nothing; within 15 minutes of an opening
  no commit is made. Every date and opening is read from date -u. Each block's transcribed date
  is the item-0 commit's UTC date, read at commit time.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aq-CTRL final report, as R883 quotes it in Section 1): step 6 78286b0 pushed
    and level; claude-config then at 2bd98861; ~/scratch/12aq-ctrl/r882.txt at Section 1's hash.
  READ (the architect's clone of origin at 78286b00a2cc8f68f0f35573d0370cdffb7e9398; to be
    re-read on the box, not trusted):
    R1. HEAD 78286b00a2cc8f68f0f35573d0370cdffb7e9398, its parent
        4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2. The plan: sha256
        b54ce2a99321f571f292567dfcb852be98f1f6b52e3e3d246ac1fa37fa0b5e4b, 4550194 bytes, 28354
        lines, last line "The decision log in this file ends at R881.", last block 279.
    R2. The rules files at HEAD: docs/plan/STANDING_RULES.md
        e6e985f48ef6a6bad303e1b2e6bdb306822e0ea59f2dbc65ee1dd38e58ec6fb3, its Selection line "-
        Selection: the id list: Tier A 96, Tier B 8, 104 of 2123 clauses in the log.";
        docs/plan/standing_rules_ids.txt
        dc5a8cfeac329cec864f0cf0fc750fd57ef0671521106059e2011141f59d9a16, in which "A R872(a)"
        is the last line of Tier A, a blank line after it; docs/plan/standing_rules_glosses.json
        4fb78ffe7ae8831fb10f20ee0612fd19b5a5d02e32ebc4f7f5009cdb383c6c89, 53 keys, the last
        "R872(a)". extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2 and
        transcribe_ruling.py 18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151.
    R3. The architect ran this item 0 on a copy of the tree, the date a stand-in and the glosses
        file written by its own writer: the appends add 91 and 93 lines, 184 together, and
        remove none, each --check-plan "byte-identical True"; the plan then has 28,538 lines and
        ends "The decision log in this file ends at R883."; the tool prints "wrote
        docs/plan/STANDING_RULES.md: 106 clauses of 2178"; the Selection line reads "Tier A 98,
        Tier B 8, 106 of 2178 clauses in the log."; the regenerated file gains "## R883(b)" and
        "## R883(c)" after R872(a)'s section and no other heading; its other changed lines are
        the three header lines and twenty "Named by" lines that only append ids; git diff
        --numstat reads 72 and 23 for the rules file and 2 and 0 for the id list. Readings; the
        box's figures govern.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. Step 0 as the form's: HEAD and parent R1's, clean, level, one worktree; R2's hashes;
        claude-config at 2bd98861 or a descendant acceptable under R663(b), every commit past it
        classed by hash and lane; fingerprint IDENTICAL.
    I2. The command of record, run at HEAD before any edit into a file under
        ~/scratch/12aq-adopt/, exits 0, and its output differs from HEAD's STANDING_RULES.md
        only in header lines and in "Named by" lines that only append ids. Any other differing
        line = STOP before the first edit, the lines quoted.
    I3. After 1c and 1d the rules file differs from HEAD's only as R883(d) allows: R766(b)'s
        three kinds, checked at 1f. Any other changed line = STOP, nothing committed.
  INFERRED — expectation (report a mismatch, continue): E1. R3's figures, each printed beside
    the box's.

CONTRACT (steps, in order; evidence under ~/scratch/12aq-adopt/):

  STEP 0 — Pre-check (read-only): the clock; I1; then I2. A mismatch = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12aq_open/r882.txt and 12aq_open/r883.txt from Section 1, each one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)). cmp of
        r882.txt against the scratch copy, a reading.
    1b. ~/scratch/12aq-adopt/block280.json and block281.json. In both: transcribed = the
        commit's UTC date; item "item 0 of the 12aq-ADOPT brief"; made_by PI; made_date
        2026-12-20; session 12aq; sentence form model, followed "12aq-ADOPT brief". Per block,
        the values between the markers, each the text between its markers without the eight
        leading spaces, on one line.
        Block 280: tag R882; prev_ends R881.
        ----- BEGIN 280 beside -----
        Block 281, the two ids and glosses, the regenerated rules file and the brief file it orders
        ----- END 280 beside -----
        ----- BEGIN 280 report -----
        the 12aq-CTRL stop report (item 0 `4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2`; step 6 not made)
        ----- END 280 report -----
        ----- BEGIN 280 report_short -----
        the 12aq-CTRL stop report (item 0 4dcc97e; step 6 not made)
        ----- END 280 report_short -----
        Block 281: tag R883; prev_ends R882.
        ----- BEGIN 281 beside -----
        Block 280, the two ids and glosses, the regenerated rules file and the brief file it orders
        ----- END 281 beside -----
        ----- BEGIN 281 report -----
        the PI's words "1" and "approved" and the 12aq-CTRL final report (item 0 `4dcc97eda89c6f62a7f0ad9a42d315584b8d0fb2`; step 6 `78286b00a2cc8f68f0f35573d0370cdffb7e9398`)
        ----- END 281 report -----
        ----- BEGIN 281 report_short -----
        the PI's words "1" and "approved" and the 12aq-CTRL final report (item 0 4dcc97e; step 6 78286b0)
        ----- END 281 report_short -----
        Render each and read its header as one sentence; then --append 280, --check-plan,
        --append 281, --check-plan. A refusal = STOP, nothing committed, the plan as it then
        stands reported.
    1c. The id list: the two lines "A R883(b)" and "A R883(c)" put in directly after the line "A
        R872(a)", found by its content; its diff printed whole. The glosses file: two keys added
        after the last, written as the form writes a gloss, each value the text between its
        markers without the eight leading spaces, on one line:
        ----- BEGIN the gloss of R883(b) -----
        SL1's script is adopted for opens from 12ar-OPEN: sl1_check.py with checklib.py makes an open's mechanical checks, once, after item 0, and session_open_check.py and the re-reading of earlier briefs stop; the brief keeps the rulings, item 0 and its check, the fetch, commits, pushes and ledger rows, the values file's five values, the gate and the evidence commit; every printed line is explained, and an unpredicted difference, a crash or a refusal is a stop; the two files are pinned by hash, and a change to either suspends adoption until every control fails as planted on the new bytes and a ruling names the new hashes; no exception goes in the values file; closeouts are not yet adopted; R747(b), R749(b) and R869(c) are read with it.
        ----- END the gloss of R883(b) -----
        ----- BEGIN the gloss of R883(c) -----
        The bytes R883(b)'s clause 4 pins are sl1_check.py 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162 and checklib.py 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; the clause's shortened form of the first hash is mistyped, and the full hash governs.
        ----- END the gloss of R883(c) -----
    1d. STANDING_RULES.md regenerated by the command of record, after 1b and 1c, when the plan
        and the id list have the bytes this commit will carry; the tool's printed line quoted;
        run again if either changes. A refusal or a nonzero exit = STOP, nothing committed.
    1e. 12aq_ADOPT/brief_12aq_ADOPT.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AQ-ADOPT line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after.
    1f. The item-0 check, written new on the terms of the 12aq-OPEN brief's D14 (no filter over
        a diff's lines; bytes, git's own name-status and numstat, blob ids; a value computed and
        not read out of another file's line by a pattern):
        (i) the staged set is exactly seven paths: as M the plan, docs/plan/STANDING_RULES.md,
            docs/plan/standing_rules_ids.txt and docs/plan/standing_rules_glosses.json; as A
            12aq_open/r882.txt, 12aq_open/r883.txt and 12aq_ADOPT/brief_12aq_ADOPT.md; nothing
            else is modified or untracked.
        (ii) HEAD's plan is, byte for byte, the start of the staged plan; after that start two
            lines begin "**Block ", for 280 and R882 and for 281 and R883, in that order; no
            line begins "*Dated " and none is a six-cell "| INT-" row; the last line is "The
            decision log in this file ends at R883."; each --check-plan is "byte-identical
            True"; the two ruling files have Section 1's hashes and the brief file 1e's.
        (iii) the id list's lines are HEAD's lines with the two new lines directly after "A
            R872(a)", all of them and in order.
        (iv) the glosses file, parsed, is HEAD's parsed with the two keys added last, in that
            order, each value equal to 1c's text; every earlier key and value is HEAD's, in
            HEAD's order.
        (v) the rules file: its "## " headings are HEAD's, in HEAD's order, with "## R883(b)"
            and then "## R883(c)" directly after "## R872(a)" and no other new one. With those
            two sections taken out (each from its heading to the line before the next line that
            begins "## " or "# "), it has as many lines as HEAD's file, and every pair of lines
            that differ, taken in order, is a header line (the Plan blob, Id list or Selection
            line) or a "Named by" line of which the new one only appends ids to the old, "Named
            by: none." counting as an empty list. The Plan blob line carries the sha256 of the
            staged plan and the Id list line that of the staged id list, each computed. Within
            R883(b)'s section the seven lines between the markers of "the seven clauses as
            approved" are byte-equal to the same seven lines of r883.txt. Each differing pair is
            written with its kind to an evidence file.
        (vi) every file of docs/session-reports/tools/ and 12aa_SETUP/rules_glosses.json have
            HEAD's blob ids.
        (vii) three negative controls, on copies in scratch: (ii)'s start test given HEAD's plan
            with one byte changed reports false; (i)'s set test given an eighth path reports
            false; (v)'s "Named by" test given a pair whose new line lacks an id of the old
            reports false. One that does not fail = UNPROVEN = STOP.
    1g. <check> && <commit>, one line, after one dry run; the message modelled on 0192e88's.
        Fingerprint --compare before the push; push; level; --compare after. The ledger row, its
        staged names printed first.

ACCEPTANCE GATES: G1. Step 0 matched; I1 and I2 held. G2. One commit that passed 1f in one
  chain, its three controls having failed as planted; the two ruling files at the architect's
  hashes; I3 held. G3. Nothing changed but the seven paths; fingerprint IDENTICAL; pushed,
  level; ledger.

OUT OF SCOPE: running sl1_check.py or its controls; 12ar-OPEN; the 12aq closeout; step 2 of
  R878(b); any edit to a clause already in the rules file, R747(b), R749(b) and R869(c) among
  them (R883(d)); any other id or gloss; any tools change; any plan line but the two blocks; any
  gate; /wrap.

CONSTRAINTS (task-only): ~/scratch/12aq-adopt/ is the one place a helper may write to or delete
  from (R658(c)). A check that fails or crashes before the commit is a stop, its own fault
  included (R705(d), R763(c)); on such a stop the four tracked files are left as they stand on
  disk and reported, nothing staged is committed.

FINAL REPORT FORMAT: plain sentences first. (0) the pre-check and I2's differing lines by kind;
  (1) the two rendered headers; the hashes, bytes and lines of the two ruling files and the
  brief file; the id list's diff; the two glosses as written; the tool's printed line and the
  Selection line before and after; R3's figures each beside the box's; the check's result, its
  count of differing pairs by kind, and its three controls' lines; the commit, its staged names,
  the ledger; (2) findings and CC's own departures, numbered; (3) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 or I2 false, a 1a mismatch, a refused render,
  append or regeneration, I3 false, or a check failure, crash or unproven control = STOP before
  the commit. An expectation mismatch (E1) is reported and the work continues. A spec premise
  that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not run the script. Do not start another brief. Await the next
  brief or ruling in this session.
  STOP-12AQ-ADOPT

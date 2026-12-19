CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R881; not in the decision log)
================================================================================

R881 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log (Block
279). The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same line
breaks, one trailing newline. Never retype a ruling. The architect's independent hash:
  r881.txt: sha256 4e2a1867fcf21eb1f58372ed6b9a4dff7cd140df94e4cbbcc8b62618eda43096,
            5711 bytes, 75 lines, one trailing newline.

===== BEGIN r881.txt =====
RULING [evidence-engine 12aq-R881] — the 12aq-OPEN report accepted; its gate, 1151.70 s,
  enters the series with nothing beside it; SL1's script run beside the open, and what is
  still owed before the run counts as J's second; seven findings disposed of; no standing
  rule
STATUS: PI ruling, 2026-12-19 UTC, session 12aq, on architect recommendation, on the
  12aq-OPEN final report (item 0 9275dc7cf341a1de76f772905c6b852e2a7c5aff; evidence
  79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a). Transcribe at item 0 of the brief below by
  transcribe_ruling.py, in the block after R880's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-OPEN final report, quoted; wrapped lines joined): "I opened session
    12aq with no stop."; "The gate is green at 1151.70 s, inside 1014–1238 s."; "It exited
    1 on one expected difference (E16), all 22 of its printed lines are explained, and it
    missed nothing the open found."; "Only two Section 2s were read whole: 12af's, which
    holds the steps' text, and 12ap's, the direct form."; "0c: every value of R1–R10, R12,
    R13 and R15 matches (0 differences)."; "no full suite and no encode beside the gate; no
    other test runs; the launch was not made at the bound of a hold."; "Commits: 9275dc7,
    ledger f38d96d, no foreign pending rows."; "Commits: 79e69bc, 29 files, +14,325 / −0,
    pushed and level; ledger 61cea96.".
  READ (the architect's clone at origin main 79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a): its
    parent is 9275dc7cf341a1de76f772905c6b852e2a7c5aff, whose parent is e0175ee;
    12aq_open/brief_12aq_OPEN.md is byte-identical to the architect's copy (sha256
    efd34b60dbd8049fddc448013148d526d629bc22a88aec5610894ee9e2c139a1, 89131 bytes, 1091
    lines), and the four ruling files to theirs; the plan is
    7f40b1547787f049cf55990f5f708fc36ab4184e7bcebee618efdfbf3253c65c, 28268 lines, its last
    line "The decision log in this file ends at R880."; in 12aq_open/gate_12aq_open/,
    gate_wall.txt reads "wall: 1151.700773357 s" and gate.log "3828 passed, 17 deselected,
    1 xfailed, 2 warnings in 1149.18s"; 12aq_open/hold_snapshot.txt reads "the hold
    (R805(f)): not needed — no full test suite of another lane and no encode in the
    snapshot above" and lists one process, another lane's uvicorn service, started
    2026-12-17; each of the two host snapshots lists that process and no other under its
    concurrent-jobs line; 12aq_open/sl1_compare_12aq_open.txt ends "lines printed 22;
    unexplained 0; differences the open found that the script did not print: 0; lines
    nothing explains: 0; exit 1, on E16 alone, as expected"; sl1_check.py and checklib.py
    are at the two hashes of R880's READ.
  INFERRED: none that a clause below rests on.

R881(a) — The 12aq-OPEN open is accepted as committed: item 0 9275dc7 (Blocks 275 to 278,
  the four ruling files, the lane-line copy, the brief file), ledger f38d96d; the evidence
  79e69bc, ledger 61cea96. No stop. The carried values of E13 were found as carried, and
  E15 and E16 held. The report names no error in the brief.
R881(b) — The gate of 12aq-OPEN, 1151.70 s, is a standard gate inside the band of record
  and enters this host state's series, its fourteenth, with nothing beside it (R864(a)): no
  full test suite of another lane and no encode ran between its launch and its exit; no
  other lane's test run did; it was not launched at the bound of a hold. The one process
  its three snapshots name is a service of another lane that the snapshots of earlier clean
  gates also name (R842(b), R876(a)), recorded beside it. This ruling enters the gate and
  does not cut a band: the band for 12ar is the closeout's to compute.
R881(c) — SL1's script ran once beside the open at the bytes R880(c) names, and the
  comparison is committed: it printed every difference the open found and no line that is
  not explained. That is the first half of what R880(c) asks. The run counts as J's second
  only when the brief below has re-based the script's controls and every one of them has
  failed as planted on those same bytes of sl1_check.py and checklib.py. Readings for the
  adopting ruling: the values file takes one ruling file and one block, and item 0 carried
  four; an exception excuses a whole check by name, so none was given.
R881(d) — The report's findings, each disposed of, no row.
  (1) The form files not all read whole: accepted. CC said so before step 0, as R835(d)
    asks, and 0c matched every value. A reading for the adopting ruling: an open form
    thirteen files deep is hash-verified and not read.
  (2) cc_sessions carrying one session's id: a reading.
  (3) A stopped process of another lane: a reading, told to the PI in the read-out. It is
    not this lane's to stop.
  (4) ~/scratch's top level two entries smaller, thirteen entries not of this lane gone: a
    reading. The twenty-one rows of the held-files list read equal.
  (5) The ledger helpers rewritten to read a diff through checklib's reader: accepted,
    inside the brief's D14. They stay in ~/scratch/12aq-open/helpers/ for the census of
    R878(b).
  (6) CC's first width search in 3f matched one line only and was replaced before its
    result was used: a fault in a check's own mechanics, CC's, caught by CC, no stop. It
    joins the census of R878(b), the thirteenth of its kind since 2026-10-30.
  (7) The checks given by path and hash and not quoted: accepted for this report. The files
    are not removed.
R881(e) — The count so far in 12aq is unchanged: one stop, R879's, CC's; three errors of
  the architect's. This ruling states no standing rule and changes none. Next: the brief
  below; then the adopting ruling, if (c) holds.
===== END r881.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aq-CTRL] — the controls of sl1_check.py re-based (R880(c)): every
  control of docs/session-reports/tools/sl1_check_controls.py takes its fixtures from its
  arguments and the files it reads, and every one is run on the unchanged bytes of sl1_check.py
  and checklib.py. Item 0: R881 as Block 279, this brief committed as pasted. No adoption; no
  standing rule. STOP for the PI.
PURPOSE: A tools change to one file, sl1_check_controls.py. sl1_check.py and checklib.py are not
  edited: the open's run counts as J's second only on their bytes as they stand (R880(c),
  R881(c)). No engine change, so no gate (R869(c), SL4). No model load, no live write, no row
  moved, no plan line but the block.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that ran 12aq-OPEN, continuing. If this block as pasted does not end with the
  line STOP-12AQ-CTRL, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 279 appended by the tool; nothing else);
  12aq_open/r881.txt (new, at item 0); a new directory 12aq_CTRL/ (brief_12aq_CTRL.md at item 0;
  12aq_CTRL.md and controls_12aq_ctrl.txt at step 6);
  docs/session-reports/tools/sl1_check_controls.py (replaced at step 6 by the re-based file);
  ~/scratch/12aq-ctrl/ (new); the claude-config ledger; git push on both. The controls start one
  process whose argv names the repository and stop it by its pid (R697(b)), and one GET-only
  stub on 127.0.0.1, as the committed file does; nothing else is started. If a run of the
  controls is expected to pass about fifteen minutes, say so first and launch it in a tmux
  session named sl1ctrl_12aq, its output to a file under ~/scratch/12aq-ctrl/; it is never a
  background task.
  STOP / DO NOT TOUCH (beyond the global list): the 12aq-SL1FIX brief's list, read with
  ~/scratch/12aq-ctrl/ for its scratch directory, and with these: sl1_check.py, checklib.py,
  checklib_controls.py and every other file of docs/session-reports/tools/ but
  sl1_check_controls.py (not one byte); every file of 12ao_close/, 12ap_close/, 12aq_open/ and
  12aq_SL1FIX/ (read, and copied into fixtures under scratch; never written), r881.txt apart;
  the three rules files; the real ~/claude-config but for the fetch, the reads and the ledger
  commits (every fixture of it is a clone under ~/scratch/12aq-ctrl/); the thirteen held files
  and the eight listed beside them (hashed where they lie by the script's own check, never
  opened for content); every clone under ~/scratch that this brief does not make. No Ollama
  request is made but GET /api/version, /api/tags and /api/ps. Both provider key names are set
  in this shell: no value is read (R855(f)), and every run is made with both removed from its
  environment.

FORM (R784(g)(iv)): 12aq_SL1FIX/brief_12aq_SL1FIX.md (sha256
  ab5c8a2dc93d8d60e503dddfe70df3dca2e6c58cc81dd4925cad36a030a34fb0, 446 lines), which this
  session ran, for five passages of its Section 2, each read with 12aq-CTRL and
  ~/scratch/12aq-ctrl/ for its names: TIMING and PATHS as it takes them from the 12ap-SORT
  brief; its step 0; the ledger row; the hold-out scan and its negative control at its step 5;
  its CONSTRAINTS. 12aq_SL1FIX/12aq_SL1FIX.md (sha256
  6db95c751ee4f9620af8e784fa7816e285d132ec7941a0b954552bad3de5cc37, 663 lines) for the
  read-out's form, and 12aq_SL1FIX/controls_12aq_sl1fix.txt (sha256
  50889cef0f04b7bbc7e9d683a7304252a0e16b48283f93dfe7b5efff9b05f037, 23 lines) for a controls
  table's form. For item 0, the 12aq-OPEN brief's 2a, 2b, 2d, 2e and 2f, as this session ran
  them, with this brief's values (step 1). Verify the three hashes; say before step 0 what was
  not read whole. Where a form and this brief disagree, this brief governs; where either
  disagrees with the code or the record, they govern and the difference is a finding (R732(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-19 14:51
  America/Los_Angeles (UTC−08:00), which is 22:51 UTC on Saturday 2026-12-19 (R838(c)). Valid
  outside the day's window (R812(a)): 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on
  Sunday, by UTC day. Inside a window, or within 30 minutes before one opens, no step starts: at
  step 0 that is a STOP; later it is a hold, said so, with the work on disk, resumed after 10:35
  UTC. No run of the controls is in progress when a window opens. Within 15 minutes of an
  opening no commit is made. Every date, weekday and opening is read from date -u, never from
  this paragraph.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aq-OPEN final report, as R881 quotes it in Section 1): item 0 9275dc7 and the
    evidence 79e69bc, pushed and level; claude-config then at 61cea96; the script run once at
    the open, exit 1 on E16 alone.
  MEASURED (12aq_SL1FIX/12aq_SL1FIX.md, finding 7, CC's own list, committed): what the committed
    controls file would need before it could run against 12ap_close/, in four groups: (a) a
    lane-line file, since supplied by the open; (b) literals that name 12ao or 2026-12-17; (c)
    literals that still hold in 12ap_close/; (d) baselines that print the planted line.
  READ (the architect's clone of origin at 79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a; to be
    re-read on the box, not trusted):
    R1. HEAD 79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a, its parent
        9275dc7cf341a1de76f772905c6b852e2a7c5aff. The plan: sha256
        7f40b1547787f049cf55990f5f708fc36ab4184e7bcebee618efdfbf3253c65c, 4540850 bytes, 28268
        lines, last line "The decision log in this file ends at R880.", last block 278. The
        architect rendered and appended Block 279 with transcribe_ruling.py on a copy of the
        tree, from Section 1's text and 1b's values, the date a stand-in: 86 lines added, none
        removed, --check-plan "byte-identical True". A reading; the box's figures govern.
    R2. The tools, each under docs/session-reports/tools/: sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py
        2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; sl1_check_controls.py
        898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da, 458 lines;
        transcribe_ruling.py 18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151.
    R3. sl1_check_controls.py, read whole by the architect. It holds forty-four controls and
        then the six of 12aq-SL1FIX. It takes --script, --values, --close-dir and --work, and
        for the six --nightly-ref and --part new; it reads the repository from the working
        directory and the script from --script, so it runs from any path. Its function control()
        counts a control PASS when the planted run prints a line of the wanted kind for the
        wanted check that holds the string "want", and the baseline run prints no such line. The
        six take every fixture from the arguments and the files they read, and a fixture of
        theirs that cannot be built is an UNPROVEN row. The forty-four do not: a fixture that
        cannot be built ends the run, as cc_lane_line's did at control 7 on 2026-12-19.
    R4. The literals of the forty-four, as the architect read them; CC's own inventory at step 2
        governs. Names of 12ao or of 2026-12-17: in back_a_day, nightly_20261217.txt,
        nightly_20261216.txt, health_job_20261217.txt and health_job_20261216.txt;
        expected_nightly_20261217.md and "collected 3840 items"; collected_ids_12ao_close.txt;
        nightly_test_20261217.log and nightly_durations_20261217.txt;
        diff_engine_since_12f9437.txt, "HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032" and the
        revision 12f9437; ollama_health_20261217.log, twice, and "Mode: light". Values of one
        state of the box: the line of runner.py with its count 6, and the name
        diff_since_977c499.txt; "89dbfa91"; "31bb0ef5"; "7fd1a172"; "a418f583"; '{"version":
        "0.21.0"}'; "NRestarts=0"; "0 7 * * * /bin/bash"; the 999 of values_band. Strings "want"
        that an unrelated line could satisfy, among them "HEAD", "plan", "sha256", "digest",
        "version", "mode" and "FAIL".
    R5. 12ap_close/ now holds 36 files, among them one lane_line_*.txt
        (lane_line_12ap_r877.txt), r877.txt, and job files for two dates, 20261218 and 20261219.
        The script takes a close directory's last read of a kind as the greatest date among its
        <kind>_<date>.txt names (day_files). The 2026-12-19 nightly ran on 9a66262, whose engine
        tree is the tree of the HEAD that 12ap_close/diff_engine_since_84339c2.txt's first line
        names.
    R6. The six need two directories on different engine trees and a nightly, later than the
        close's last read, on the second one's tree (nightly_case). With --close-dir 12ap_close
        no such nightly exists: every nightly since 2026-12-18 ran on 300d3b6's tree.
        12aq-SL1FIX ran them with --close-dir 12ao_close and --nightly-ref 12ap_close, and its
        table reads "new controls 6: unfixed PASS 0, UNPROVEN 6; fixed PASS 6, UNPROVEN 0" on
        the two hashes of R2.
    R7. 12ap_OPENSCRIPT_C/controls_12ap_openscript_c.txt, the last whole table of the
        forty-four, on an earlier script: "controls 44: PASS 42, RECORD 2, UNPROVEN 0;
        never-scan hits 0".
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. Step 0 as the form's: HEAD and parent R1's, clean, level, one worktree; claude-config at
        61cea96 or a descendant acceptable under R663(b), every commit past it classed by hash
        and lane; fingerprint IDENTICAL.
    I2. sl1_check.py and checklib.py are at R2's hashes before the first run of step 4 and after
        the last, and git diff HEAD on the two is empty at the step-6 commit. False at any point
        = STOP: the runs prove nothing about J.
    I3. Every control of step 4 ends PASS, or RECORD for the two record-only checks, on those
        bytes; none UNPROVEN; the "never" scan has no hit. An UNPROVEN that 4c classes as the
        script's = STOP before step 6.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12aq-open/ holds block275.json and sl1_values_12aq_open.json, and
        ~/scratch/12aq-sl1fix/ the values file its 3d used. If one is gone, the values are built
        from the committed record and that is said.
    E2. The result is R7's and R6's: forty-two PASS and two RECORD of the forty-four, and six
        PASS of the six.
    E3. No control needs a change to what it plants or proves. One that does is 3's C5 case.

CONTRACT (steps, in order; evidence under ~/scratch/12aq-ctrl/):

  STEP 0 — Pre-check (read-only), as the form's step 0 with R1 and R2 for its values and I1. The
    scheduled jobs are not read. A mismatch = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit), as the 12aq-OPEN brief's item
    0 for one ruling.
    1a. 12aq_open/r881.txt from Section 1, one write, hashed straight after (R738(b)) against
        Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12aq-ctrl/block279.json: tag R881; transcribed = the commit's UTC date; item
        "item 0 of the 12aq-CTRL brief"; made_by PI; made_date 2026-12-19; session 12aq;
        prev_ends R880; sentence form model, followed "12aq-CTRL brief"; and the three values
        between the markers, each the text between its markers without the eight leading spaces,
        on one line.
        ----- BEGIN 279 beside -----
        the brief file it orders
        ----- END 279 beside -----
        ----- BEGIN 279 report -----
        the 12aq-OPEN final report (item 0 `9275dc7cf341a1de76f772905c6b852e2a7c5aff`; evidence `79e69bc9b13b0e6cd0b3dc51c2a2f2b51781418a`)
        ----- END 279 report -----
        ----- BEGIN 279 report_short -----
        the 12aq-OPEN final report (item 0 9275dc7; evidence 79e69bc)
        ----- END 279 report_short -----
        Render, read the header as one sentence, --append, --check-plan. A refusal = STOP,
        nothing committed.
    1c. 12aq_CTRL/brief_12aq_CTRL.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AQ-CTRL line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after.
    1d. The item-0 check, written new on the terms of the 12aq-OPEN brief's D14 and 2e, for this
        item 0: the staged set is exactly three paths, the plan as M, 12aq_open/r881.txt and
        12aq_CTRL/brief_12aq_CTRL.md as A, and nothing else is modified or untracked; HEAD's
        plan is, byte for byte, the start of the staged plan; after that start one line begins
        "**Block ", for 279 and R881, no line begins "*Dated " and none is a six-cell "| INT-"
        row; the last line is "The decision log in this file ends at R881."; --check-plan is
        "byte-identical True"; r881.txt has Section 1's sha256 and the brief file 1c's; the
        three rules files and every file of docs/session-reports/tools/ have HEAD's blob ids.
        Its two negative controls as 2e(vii)'s, run on copies in scratch; one that does not fail
        = UNPROVEN = STOP. The added count is printed beside R1's 86, a reading.
    1e. <check> && <commit>, one line. Fingerprint --compare before the push; push; level;
        --compare after. The ledger row, its staged names printed first.

  STEP 2 — The inventory (read-only). Every literal in the code of sl1_check_controls.py at
    HEAD, docstrings and comments apart, that is a date, a count, a hash or part of one, a
    revision, a file name or a value belonging to one close directory, one day's log or one
    state of the box, with its line and the control it serves; and every "want" string, with
    whether a line other than the planted one could hold it. Beside it R4 and finding 7's four
    groups, item by item: found, not found, or found and not listed there. Written to the
    read-out. A literal R4 does not list is a finding about R4, not a stop.

  STEP 3 — The re-base, made on a working copy at ~/scratch/12aq-ctrl/sl1_check_controls.py and
    run from there, so that the repository's tree stays clean while the controls run (finding
    7(d)). The contract:
    C1. No literal of step 2's kinds is left in the code. Each such value is read at run time
        from --close-dir, from --values, from the repository or from the file the control plants
        in. A label that a file's format fixes and that the script itself reads by (such as
        "uname -r: " or the words of a section header) may stay; each one kept is listed in the
        read-out with the line of sl1_check.py that reads by it.
    C2. A plant finds its place by the structure the script reads, changes one value there, and
        the control shows the planted file differs from its source in the lines it meant to
        change and in no other.
    C3. The day controls (the four nightly ones and the two health ones) move the fixture's last
        read of the kinds they need one read back, whatever dates the close directory holds, and
        plant in a day the planted run then reads again. The health-mode plant changes the mode
        the day's log has to the other one. The tree control names, for the close's engine HEAD,
        a commit whose engine tree differs from it, found from the close directory's own files.
    C4. Each "want" names its own planted line closely enough that no other line of that check
        could hold it; where the baseline prints any line of that check, the baseline column
        gives it whole.
    C5. What each control plants and what it proves do not change. The forty-four keep their
        names, checks, order and numbers, and the six follow; none is removed, merged or
        loosened; control()'s rule for PASS and the "never" scan are as they are. A control that
        cannot be re-based without changing what it proves is left as it is, reported with the
        reason, and not run as proof: that is a STOP before step 6.
    C6. A fixture that cannot be built makes its own control UNPROVEN with the reason, and the
        run goes on to the table. No control's fixture ends the run.
    C7. The forty-four can be run alone, the six alone, or all, by a selection argument, CC's
        choice, stated. The usage text says what each needs, R6's pair of directories among it.
    The diff of the working copy against HEAD's file is printed whole in the read-out. No other
    file is written outside ~/scratch/12aq-ctrl/.

  STEP 4 — The runs, each from the repository root with the tree clean, --script the
    repository's sl1_check.py, a fresh empty --work under ~/scratch/12aq-ctrl/, both key names
    removed. The two hashes of I2 are printed straight before each run and after the last.
    4a. The forty-four, --close-dir docs/session-reports/session-12/12ap_close, with a values
        file written for this run from sl1_values_12aq_open.json (E1): expected_head this
        brief's item-0 commit, expected_parent R1's HEAD, and the rest as the open had it
        (12ap_close/r877.txt with its hash, block 275 with block275.json's metadata, band 1014
        and 1238, no exception).
    4b. The six, --close-dir 12ao_close and --nightly-ref 12ap_close, as 12aq-SL1FIX's 3d ran
        them (R6), its values file with today's HEAD and parent.
    4c. An UNPROVEN row is read before anything is changed: the planted file beside its source,
        the script's record for that run, the line expected and the lines printed. It is the
        control's (its fixture, its plant or its "want") or the script's (the difference was
        planted as the script reads it, and the script did not print it). A control's fault is
        repaired in the working copy inside C1 to C7, the repair's diff listed, and that whole
        part run again in a fresh --work; the rows of every run are kept. The script's = STOP
        before step 6 with the row, the record and the reading; nothing of the script is edited
        (I3).
    The table of record, controls_12aq_ctrl.txt, in the form's table form: its first line names
    the sha256 of sl1_check.py, of checklib.py and of the working copy of the controls file as
    run; then the forty-four rows of 4a's last run and the six of 4b's; then both "never" scans;
    then one line of totals; then, if any, the earlier runs' UNPROVEN rows with their repairs.

  STEP 5 — The literal scan, a program in scratch, over the working copy's code with docstrings
    and comments left out as the "never" scan leaves them: no token is a date of eight digits, a
    close or open directory's name of the form 12xx_close or 12xx_open, or a run of seven or
    more hexadecimal characters holding both a digit and a letter; and no string holds
    "collected" followed by a number. Its negative control: the same scan over HEAD's
    sl1_check_controls.py finds each literal of step 2's inventory that is of those four forms.
    A hit in the working copy is removed under C1 and step 4 run again, or, if it is no literal
    of one directory or day, listed with the reason. The scan not finding HEAD's literals =
    UNPROVEN = STOP before step 6.

  STEP 6 — Commit (one evidence-engine commit, one ledger commit). The working copy is copied
    over docs/session-reports/tools/sl1_check_controls.py, sha256 equal after. Three paths: that
    file as M; 12aq_CTRL/12aq_CTRL.md as A, in the form of the read-out FORM names (what was
    re-based and why; step 2's inventory; the diff whole; the labels kept under C1; the two runs
    with their commands; step 5's scan and its control; findings; departures); and
    12aq_CTRL/controls_12aq_ctrl.txt as A. The commit check, written new on the 12aq-OPEN
    brief's D14 terms: the staged set exactly those three with those statuses, less any file the
    hold-out scan holds out, which is named; the sha256 of the staged controls file, computed by
    the check, occurs in the table's first line, as do the two hashes of R2, each also computed
    by the check from the staged tree; every other file of docs/session-reports/tools/, the plan
    and the three rules files have HEAD's blob ids; nothing is staged under engine/, tests/,
    scripts/, analysis/, review_specs/, data/ or docs/plan/. One negative control: the check's
    set test given a fourth path reports false. The hold-out scan and its negative control over
    every staged file. <check> && <commit>, one line. Fingerprint IDENTICAL before and after the
    push; level; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1d in one chain, its controls
  having failed as planted; r881.txt at the architect's hash; ledger. G3. The inventory written
  before the first edit. G4. C1 to C7 hold; the diff whole in the read-out. G5. I2 and I3 held:
  forty-two PASS, two RECORD and six PASS on R2's two hashes, or the stop 4c orders. G6. The
  literal scan clean, its control having found HEAD's literals. G7. Nothing changed but item 0's
  three paths and step 6's three; fingerprint IDENTICAL; pushed, level; ledger.

OUT OF SCOPE: any edit to sl1_check.py or checklib.py, whatever a control shows; adopting the
  script or using it for an open or a closeout; the adopting ruling and R747(b)'s amendment; the
  values file's one-ruling limit and the whole-check exception (R881(c)); step 2 of R878(b) (the
  census, any new operation in checklib.py, the standing-rule line); any change to another tool,
  the README or the values template; the 2026-12-20 and later jobs; any plan line but the block;
  any gate; /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12aq-ctrl/ as the one place a helper may
  write to or delete from (R658(c)). A check that fails or crashes before a commit is a stop,
  its own fault included (R705(d), R763(c)). A contract term this brief leaves open is chosen by
  the narrowest reading and reported as a departure before the step that uses it.

FINAL REPORT FORMAT: plain sentences first, tables after. First, in one sentence, whether every
  control held on the two hashes of R2. (0) the pre-check; (1) item 0: the rendered header, the
  hashes of r881.txt and the brief file, the check's result and its controls' lines, the ledger;
  (2) the inventory beside R4 and finding 7; (3) the re-base: C1 to C7 each as held or not, the
  labels kept, the selection argument; (4) the runs: the commands, the two hashes before and
  after, the totals, every UNPROVEN row of any run with 4c's reading and repair; (5) the literal
  scan and its control; (6) the commit, its staged names, hashes, any file held out; (7)
  findings and CC's own departures, numbered, each with its quoted line; (8) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a refused render or append,
  or a check failure, crash or unproven control at 1d = STOP before the item-0 commit. I2 false,
  C5's case, an UNPROVEN that is the script's, an unproven literal scan, or a check failure or
  crash at step 6 = STOP before the step-6 commit; item 0 stands and the working copy stays in
  scratch. An expectation mismatch (E1 to E3) is reported and the work continues. A spec premise
  that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not use the script for an open. Do not start another brief. Await
  the next brief or ruling in this session.
  STOP-12AQ-CTRL

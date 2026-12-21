CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R888; not in the decision log)
================================================================================

R888 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 286. The
lines between the two marker lines "===== BEGIN r888.txt =====" and "===== END r888.txt =====",
exclusive of those two, are its byte content. The architect's independent hash (R684(e)):
  r888.txt: sha256 3a3c8b322586a1589623cec4bc023e2595de5645437539386cca120b46cf7582,
            5332 bytes, 67 lines, one trailing newline.
The file ~/scratch/12ar-checklib/r888.txt, written under the 12ar-CHECKLIB resume, holds
these bytes.

===== BEGIN r888.txt =====
RULING [evidence-engine 12ar-R888] — the 12ar-CHECKLIB stop at step 4: correct; the fault
  is CC's, in one control's own case; the corrected control approved as proposed, on two
  conditions; the built tools put back from scratch; step 4 run again, then steps 5 and 6;
  CC's readings of the contract accepted; no standing rule
STATUS: PI ruling, 2026-12-21 UTC, session 12ar, on architect recommendation, on the
  12ar-CHECKLIB stop report (item 0 a8da8dd8765ae67e48086d99fc50e5bd4ebfe786; step 4
  crashed, steps 5 and 6 not made). Not on disk: written by CC to
  ~/scratch/12ar-checklib/r888.txt now, and transcribed by transcribe_ruling.py at item 0
  of the brief that follows 12ar-CHECKLIB, in the block after R887's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ar-CHECKLIB stop report, quoted; wrapped lines joined): "I stopped
    12ar-CHECKLIB at step 4: the step-4 controls run crashed."; "AttributeError: 'tuple'
    object has no attribute 'holds'"; "Cause, in the control: the real-list row passes
    held_paths through answer(), which reads .holds. But held_paths returns the tuple of
    paths by contract."; "Commit: a8da8dd8765ae67e48086d99fc50e5bd4ebfe786 (parent
    a649ded)"; "Ledger: 289da8ac18c64fc0ac7eb4bb760d8bf2840bd054"; "I saved both built
    tools to ~/scratch/12ar-checklib/built_at_stop/ and restored checklib.py and
    checklib_controls.py to HEAD's bytes. Both repositories are clean and level with
    origin."; "in built_at_stop/checklib.py, 1a9cd014…c396, 32,249 B, 525 lines";
    "checklib_controls.py: 6460ff18…cc28, 42,520 B, 554 lines";
    "(~/scratch/12ar-checklib/controls_before_12ar_checklib.txt, f4659197…576a, 133
    lines)"; and the correction as proposed, its two lines: "try: g2 = ("holds",
    hp(str(REAL)))" and "except checklib.CheckRefused as e: g2 = ("refused", str(e))".
  READ (the architect's clone at origin main a8da8dd8765ae67e48086d99fc50e5bd4ebfe786):
    its parent a649dedaa14f4e83f3187fe4d7360ca0f46d0476; 12ar_CHECKLIB/brief_12ar_CHECKLIB.md
    and 12ar_open/r887.txt byte-identical to the architect's copies; checklib.py at
    2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1, the pinned bytes.
  INFERRED — BLOCKING (verified before (b) is carried out; false = STOP, nothing put
    back): the two files in built_at_stop/ are the ones the report hashed, and both
    repositories are as the report left them.
  INFERRED — expectation (report a mismatch, continue): the corrected controls file, run
    on HEAD's library, writes the step-2 table byte for byte as before.

R888(a) — The stop is correct (R705(d), R763(c)): a control that crashes is a control that
  failed, and it was not corrected without a ruling. The fault is CC's, in the controls'
  own case for the list of record, not in the library. Item 0 stands as committed
  (a8da8dd, Block 285; ledger 289da8a). No commit has changed checklib.py, so the script's
  adoption is not suspended yet. The count for session 12ar so far: two stops, both CC's
  (R886(a) and this one); three errors of the architect's (R887(e)).
R888(b) — The correction is approved as proposed, on two conditions. First: it changes
  only the lines that build and print the row for the list of record; no other row, no
  planted value and no verdict rule changes, and the whole diff against
  built_at_stop/checklib_controls.py is quoted in the report. If any other line must
  change for that row to run, that is a stop before any run. Second: the corrected file is
  first run on HEAD's library, on a new empty --work, and its table is set beside the
  step-2 table of record; a difference in any line but that row's is a stop. That run's
  table is the one step 6 commits as controls_before_12ar_checklib.txt. The files are put
  back by copy from built_at_stop/, each hashed there first against the report's value and
  hashed again in place; built_at_stop/ is not edited.
R888(c) — Then the 12ar-CHECKLIB brief resumes at step 4 and runs to its end as written,
  on a new empty --work. Before the run of record, the corrected file may be run once on
  the built library in scratch to see that it reaches its last line; that run is
  reported, and a crash in it is a stop like any other. A second crash, or an operation
  UNPROVEN, is a stop with nothing committed, and the two tools are again restored to
  HEAD's bytes with the built ones kept in scratch.
R888(d) — CC's readings of the contract are accepted, each to be stated in the operation's
  docstring and in the read-out: O2 allows a declared path that is untracked, missing
  staging being O1's to find; O3 takes the ignored-files choice as a required argument
  and refuses a symbolic link, an unmerged path and a declared directory that is empty at
  the revision; O4's append holds where an old text with no last newline is ended by the
  new text before its lines; O8's whole-components rule counts a dot, an underscore, a
  hyphen and a tilde as a component's own characters. The cases marked "(added by CC)"
  stand. Departure 2, the tools restored to HEAD's bytes at the stop, is accepted and is
  the form for a stop inside a build. Finding 3 is a reading: the list of record is a
  committed file, and no listed path was opened, listed or hashed. This ruling states no
  standing rule and changes none.
===== END r888.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ar-CTRL] — the controls of sl1_check.py run on the new bytes of
  checklib.py (R883(b), clause 4): all fifty, no tool edited. Item 0 first (SL2's dated line
  for the 12ar-CHECKLIB final report; R888 as Block 286; this brief committed as pasted).
  STOP for the architect.
PURPOSE: The 12ar-CHECKLIB build changed checklib.py, one of the two files the open and
  closeout script is pinned to, and that suspends the script's adoption. Clause 4, quoted:
  "A change to either file suspends adoption until every control has failed as planted on
  the new bytes and a ruling names the new hashes." This brief makes the first half: the
  fifty controls of sl1_check_controls.py, run as 12aq-CTRL ran them, on sl1_check.py as it
  stands and the new checklib.py. It names no pin and adopts nothing; that is a ruling's.
  Operational: two docs commits and runs. No tool, engine or test edit. No gate. No model
  call. No live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ar-CHECKLIB, continuing. If this block as pasted does not end
  with the line STOP-12AR-CTRL, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one dated line put in just above its last
  line, then Block 286 appended by the tool; nothing else); 12ar_open/r888.txt (new); a new
  directory 12ar_CTRL/ (brief_12ar_CTRL.md at item 0; 12ar_CTRL.md and
  controls_12ar_ctrl.txt at step 3); ~/scratch/12ar-ctrl/ (new); the claude-config ledger
  (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every file under docs/session-reports/tools/
  (run, never edited, not one byte: an UNPROVEN row is not repaired here); the three rules
  files; every close and open directory but the one new file in 12ar_open/; the held files
  (hashed where they lie by the script's own check inside the controls, as at 12aq-CTRL;
  not opened, copied or quoted by any step of this brief); ollama.service (read only; the
  controls make no request but GET /api/version, /api/tags and /api/ps). Both provider key
  names are set in the shell: no value is read, and every run is made with both removed
  from its environment. No pytest run.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/; a tool is named by its file name under
  docs/session-reports/tools/. The table's form is 12aq_CTRL/controls_12aq_ctrl.txt's and
  the read-out's is 12aq_CTRL/12aq_CTRL.md's, less every section on the re-base (nothing is
  re-based here). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste (R887(a)).

TIMING: valid from issue. The issue time is the PI's message stamp, Sunday 2026-12-20 20:27
  America/Los_Angeles (UTC-08:00), which is 04:27 UTC on Monday 2026-12-21; it is that stamp
  and not a reading of the box's clock. Valid outside the day's window (R812(a)). Inside a
  window, or within 30 minutes before one opens, at step 0: STOP, write nothing. No run of
  the controls is in progress when a window opens, and none is started that cannot end 30
  minutes before it; within 15 minutes of an opening no commit is made: hold with the work
  on disk and resume after 10:35 UTC. The block's transcribed date is the item-0 commit's
  UTC date, read by date -u straight before the render; its made date is the ruling's own,
  2026-12-21. The dated line's date is 2026-12-21, the day the architect's read-out was
  given, whatever day the commit lands.

THE READ-OUT ON THE 12ar-CHECKLIB FINAL REPORT (the architect's, for SL2): the report is
  clean. Nothing stopped after R888; it holds no finding for the PI and no departure that
  changes a figure. Its finding 1 is a reading for brief writers: to say "the files this
  directory held at HEAD are unchanged", pass O3 those files, not the directory. Its
  departures 2 and 3 are accepted as reported.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ar-CHECKLIB final report, quoted; wrapped lines joined): "Commit:
    b0b73f9fceff3a79947bd98e921a0887558c8f1f (parent a8da8dd)"; "Ledger:
    90d5fb99332251e57872eb46e9ab628a2822e9b8"; "checklib.py:
    db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319, 32,741 B, 528 lines.";
    "~/scratch/12ar-checklib/r888.txt, written by program from transcript entry 1583.";
    "3a3c8b322586a1589623cec4bc023e2595de5645437539386cca120b46cf7582, 5,332 B, 67 lines. It
    matches the architect's hash."; "The list of record holds 23 rows".
  READ (the architect's clone of origin main at b0b73f9fceff3a79947bd98e921a0887558c8f1f):
    R1. Its parent a8da8dd8765ae67e48086d99fc50e5bd4ebfe786. The plan: 29067 lines, last
        line "The decision log in this file ends at R887.".
    R2. The tools: sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162, unchanged;
        checklib.py db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319;
        sl1_check_controls.py
        035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c;
        checklib_controls.py
        5af952662062fe462a04cee6e83bb7db6aaad8680a4518ddf9a5636284f78b6d.
    R3. sl1_check_controls.py's usage: "sl1_check_controls.py --script <sl1_check.py>
        --values <values.json for today> --close-dir <close directory> --work <empty
        directory under ~/scratch>", with "[--part all|old|new] [--nightly-ref
        <directory>]"; "The six need: --close-dir and --nightly-ref two reference
        directories on different engine trees". Its control() counts a control PASS when the
        planted run prints a line of the wanted kind for the wanted check that holds its
        "want" and the baseline run prints no such line.
    R4. The table of record of the last run, 12aq_CTRL/controls_12aq_ctrl.txt, its last
        line: "controls 50: the forty-four (4a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six
        (4b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0 and 0".
    R5. Why --close-dir is 12aq_close for the forty-four and not 12ap_close as last time:
        the script looks in ~/claude-config/primer.md for the lane lines of the close
        directory's lane_line_*.txt, and the primer now holds 12aq's, which
        12aq_close/lane_line_12aq_r885.txt carries. With 12ap_close the baseline itself
        would print the lane-line difference and that control could not be proven.
    R6. With 12aq_close the baseline of the check diffs prints differences of its own, which
        no control's "want" holds: the "(empty)" line of diff_engine_since_9a66262.txt
        (R886(c)), and diff_tools_since_9a66262.txt, since the tools changed at b0b73f9. The
        control diffs picks the first diff file whose read equals today's; by the
        architect's reading that is diff_since_977c499.txt.
    R7. The architect's dry run of item 0 on a copy of that tree: the dated line put in
        above the last line, then the append printed "appended Block 286 (R888): +78" and
        --check-plan "Block 286 (R888): byte-identical True; generated 8826 B, plan 8826 B";
        git diff --numstat read 79 and 0 for the plan, which then had 29146 lines and
        4665364 bytes. Readings; the box's figures govern.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is b0b73f9fceff3a79947bd98e921a0887558c8f1f, proved by git cat-file -e, the tree
        clean and level with origin after a fetch; the plan as R1 has it; the tools at R2's.
    B2. ~/scratch/12ar-checklib/r888.txt has Section 1's sha256.
    B3. claude-config is level with its origin after a fetch and clean but for other lanes'
        pending ledger rows; 90d5fb99332251e57872eb46e9ab628a2822e9b8 is HEAD or an ancestor
        of it, and each commit after it is another lane's that removes no row of this lane
        and leaves this lane's lane lines as they are (R663(b) read with R834(b)).
    B4. The two hashes of sl1_check.py and checklib.py in R2 hold straight before each run
        of step 2 and after the last. False at any point = STOP: the runs prove nothing.
  INFERRED — expectation (report a mismatch, continue):
    X1. R7's figures. X2. The result is R4's: forty-two PASS and two RECORD of the
        forty-four, six PASS of the six, no UNPROVEN, both "never" scans at 0. X3. R6's
        reading of the baseline's lines and of the file the control diffs picks. X4.
        ~/scratch/12ar-open/ still holds block283.json and sl1_values_12ar_open.json, and
        ~/scratch/12aq-ctrl/ the values file 12aq-CTRL's run of the six used; where one is
        gone its values are built from the committed record and that is said.

CONTRACT (steps, in order; evidence under ~/scratch/12ar-ctrl/):

  STEP 0 — date -u against TIMING; B1 to B3; the fingerprint compared, IDENTICAL, by the
    command 12aq_close/fingerprint_close.txt records.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ar_open/r888.txt, a byte copy of ~/scratch/12ar-checklib/r888.txt, hashed after
        the copy against Section 1's hash; and the lines between Section 1's markers, taken
        from this paste by program, hashed to the same value. Either mismatch = STOP.
    1b. The dated line (R872(a)), put in first: the one line between the markers, without
        the eight leading spaces, inserted just above the plan's last line, found by its
        content, so that the plan still ends "The decision log in this file ends at R887.".
        The plan as it then stands is copied to ~/scratch/12ar-ctrl/plan_after_dated_line.md
        and hashed.
        ----- BEGIN the dated line -----
        *Dated line, no note (R869(c), SL2), 2026-12-21, session 12ar:* the 12ar-CHECKLIB final report (item 0 `a8da8dd8765ae67e48086d99fc50e5bd4ebfe786`; build `b0b73f9fceff3a79947bd98e921a0887558c8f1f`) is accepted; nothing to decide.
        ----- END the dated line -----
    1c. Then the block. ~/scratch/12ar-ctrl/block286.json: tag R888; transcribed = the
        commit's UTC date; item "item 0 of the 12ar-CTRL brief"; beside "the dated line,
        r888.txt and the brief file it orders"; made_by PI; made_date 2026-12-21; session
        12ar; sentence form model, followed "12ar-CTRL brief"; prev_ends R887; and the two
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 286 report -----
        the 12ar-CHECKLIB stop report (item 0 `a8da8dd8765ae67e48086d99fc50e5bd4ebfe786`; step 4 crashed, steps 5 and 6 not made)
        ----- END 286 report -----
        ----- BEGIN 286 report_short -----
        the 12ar-CHECKLIB stop report (item 0 a8da8dd; step 4 crashed, steps 5 and 6 not made)
        ----- END 286 report_short -----
        Render to stdout and read the header as one sentence; --append; --check-plan. A
        refusal = STOP, nothing committed.
    1d. 12ar_CTRL/brief_12ar_CTRL.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AR-CTRL line, one trailing newline, written once; sha256, bytes and lines
        straight after (R784(g)(v)).
    1e. The item-0 check, written new from what this item 0 adds and removes: one line put
        into the plan, one block appended to it, two files added; nothing removed. Each
        assertion is made by hand, on bytes and git's own output with no filter over a
        diff's lines, and again by the library's operation where one applies (O1, O2, O3 by
        files, O4, O5), the two answers printed side by side. A disagreement between a hand
        assertion and its operation = STOP, nothing committed.
        (i) The staged set is exactly three: M the plan; A 12ar_open/r888.txt; A
            12ar_CTRL/brief_12ar_CTRL.md; nothing else modified or untracked, ignored files
            not examined and said so.
        (ii) plan_after_dated_line.md is HEAD's plan with one run of one line put in, that
            line byte-equal to 1b's and the line after it HEAD's last line. The staged plan
            begins with plan_after_dated_line.md's bytes; in the bytes after them one line
            begins "**Block ", for 286 and R888. Between HEAD's plan and the staged plan the
            lines beginning "*Dated line, no note (R869(c), SL2), " change by one, the
            six-cell "| INT-" rows by none. The last line is "The decision log in this file
            ends at R888.". --check-plan prints "byte-identical True" and exits 0. The
            numstat is read into the evidence.
        (iii) r888.txt has Section 1's sha256 and the brief file 1d's.
        (iv) The three rules files, every tool, and every file 12ar_open/ and 12ar_CHECKLIB/
            hold at HEAD have HEAD's blob ids, passed as files.
        (v) Three negative controls on scratch copies: the one-line test given HEAD's plan
            with two lines put in reports false; the start test given
            plan_after_dated_line.md with one byte changed reports false; the set test given
            a fourth path reports false. One that does not fail = UNPROVEN = STOP.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on ba8436ba000519f4af26fea0bd55ad29bf8b47db's (a dated line)
        and a8da8dd8765ae67e48086d99fc50e5bd4ebfe786's (a block). Push; level. The ledger
        row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md alone staged,
        subject and trailers (R680(b)), other lanes' rows it carries counted and named
        (R654(d)); push; level. A failing or crashing check = STOP (R705(d), R763(c)).

  STEP 2 — The runs, each from the repository root with the tree clean and both repositories
    fetched, --script the repository's sl1_check.py, a new empty --work under
    ~/scratch/12ar-ctrl/, both key names removed. B4's two hashes are printed straight
    before each run and after the last.
    2a. The forty-four: --part old, --close-dir docs/session-reports/session-12/12aq_close,
        with a values file written for this run from sl1_values_12ar_open.json (X4):
        expected_head this brief's item-0 commit, expected_parent
        b0b73f9fceff3a79947bd98e921a0887558c8f1f, and the rest as the open had it
        (12aq_close/r885.txt with its hash, block 283 with block283.json's object, band 1022
        and 1248, no exception). The file is quoted.
    2b. The six: --part new, --close-dir docs/session-reports/session-12/12ao_close and
        --nightly-ref docs/session-reports/session-12/12ap_close, as 12aq-CTRL's 4b ran
        them, its values file with today's HEAD and parent. The file is quoted.
    2c. Each part is run once. An UNPROVEN row is read and classed before anything else is
        done, and nothing is repaired: the planted file beside its source, the script's
        record for that run, the line expected and the lines printed; it is the control's
        (its fixture, its plant or its "want", this close directory included) or the
        script's or the library's (the difference was planted as the script reads it and was
        not printed). Either = STOP before step 3, with the row, the record and the classing.
        A crash of a run = STOP.
    The table of record, ~/scratch/12ar-ctrl/controls_12ar_ctrl.txt, in the form's table
    form: its first line names the sha256 of sl1_check.py, of checklib.py and of
    sl1_check_controls.py as run; then the forty-four rows and the six; then both "never"
    scans; then one line of totals.

  STEP 3 — The read-out and the commit (one evidence-engine commit, one ledger commit).
    Two paths, both A: 12ar_CTRL/12ar_CTRL.md (the two commands as run; the two values
    files; the totals beside R4's; each baseline line of 2a that R6 names, and any it does
    not; the file the control diffs picked; B4's hashes at each point; the adoption fact:
    the first half of clause 4 is met or is not, and no pin is named) and
    12ar_CTRL/controls_12ar_ctrl.txt, a byte copy of its scratch source. Before the commit,
    O8 with the whole-components rule over both files and their paths, for the held paths
    of the list of record and for the needle list of other lanes' home folders that the
    12ar-CHECKLIB step-6 check used, found in scratch and named, with J's project name from
    ~/scratch/12ar-gateread/job_detail.txt added: a hit = that file is not staged and the
    commit waits for a ruling. The step-3 check, by hand with the operations beside it: the
    staged set exactly the two, nothing else modified or untracked; every tool and the plan
    at HEAD's blob ids; the three hashes of the table's first line each computed by the
    check from the staged tree; one negative control, the set test given a third path
    reports false. <check> && <commit>, one line, after one dry run; docs(session-reports)
    scope (R751(e)). Push; level; the fingerprint IDENTICAL; the ledger row as at 1f.

ACCEPTANCE GATES:
  G1. Item 0: one commit that passed 1e in one chain, hand and operation agreeing on every
      line, its three controls having failed as planted; pushed, level; the ledger row.
  G2. Step 2: both parts run once on B4's bytes; every row PASS or RECORD; no UNPROVEN; both
      "never" scans at 0.
  G3. Step 3: no hit of O8 on a staged file; pushed, level; fingerprint IDENTICAL; the
      ledger row.

OUT OF SCOPE: any edit to a tool or a control; a repair of an UNPROVEN row; a new pin, an
  adoption or any standing rule; the standing-rule line for the library; a run of
  sl1_check.py as an open's or a closeout's check; a gate or any pytest run; any rules-file
  change; the wording batch; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ar-ctrl/ is the one place
  a helper or a run may write to or delete from (R658(c)); the controls' own process is
  stopped by its pid by the controls themselves and nothing else is signalled. A check that
  fails or crashes is a stop, and a corrected one runs only under a ruling (R705(d),
  R763(c)).

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, and
  whether every control failed as planted on the new bytes. Then (0) step 0's lines. (1)
  item 0: the rendered header; the dated line as it stands in the plan; r888.txt's and the
  brief file's sha256, bytes and lines; what the append and --check-plan printed beside
  R7's; the check's two columns and its three controls; the plan's new sha256, bytes and
  lines; the commit, its staged names, its ledger commit. (2) the two commands as run, the
  two values files, B4's hashes at each point, how long each part took, the totals line,
  and every row that is not PASS or RECORD in full; the baseline lines of 2a beside R6. (3)
  O8's read; the step-3 check; the commit and its ledger commit; the fingerprint line.
  Then findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false = STOP before item 0. B4 false at any point = STOP.
  A 1a mismatch, a refused render or append, a hand assertion and its operation disagreeing,
  or a check that fails, crashes or has an unproven control = STOP before its commit. An
  UNPROVEN row or a crashed run = STOP before step 3. X1 to X4 false and a finding outside
  these steps are reported and the run continues. A spec premise that does not survive
  contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start any other brief. Await the next brief or ruling in
  this session.
  STOP-12AR-CTRL

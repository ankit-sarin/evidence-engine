CLAUDE CODE

[evidence-engine 12at-CLOSE] One block, two sections. Section 1 is ruling R898. Section 2
is the brief that transcribes it and closes session 12at. Paste the whole block.

================================================================================
SECTION 1 — RULING R898 (carried text; written to 12at_FL7/r898.txt by program)
================================================================================
The file is the text between the two marker lines below, the marker lines left out, each
line as it stands, one trailing newline: 3738 bytes, 51 lines, sha256
f3fbf7a5ee89e5f8ca239653e31b9f6057804722126e3c1914f68380c582355c

----- BEGIN r898.txt -----
RULING [evidence-engine 12at-R898] — the 12at-FL7 report accepted; FL7's gate on main,
  1152.90 s, enters the series with nothing beside it; session 12at closes with the
  package
STATUS: PI ruling, 2026-12-22 UTC, session 12at, on architect recommendation, on the
  12at-FL7 final report (item 0 86cb17f0409cc1caa6f5556f4b830a4834f2edd9; evidence
  9bb72b3b39f771c2488860a79e014b8c53baaafd). R864(a)'s lines settle the gate, so no
  decision was put to the PI. Transcribe at item 0 of 12at-CLOSE by transcribe_ruling.py,
  in the block after R897's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12at-FL7 final report, quoted; wrapped lines joined):
    "Nothing stopped, and every expectation (X1 to X3) held.";
    "Exactly 21 lines differ, all by the rule, and closing marks rise by 19.";
    "Wall time: 1152.90 s, inside 1014–1238 s. No phase was slower by more than 10 s.";
    "Result: 3828 passed, 1 xfailed. Ids 0 / 0, and no test's outcome differs from main's last green gate.";
    "Launch: 04:33:59 UTC as gate-12at_fl7, Linger on, no hold needed.";
    "busy 0.26 of 20 cores on average";
    "## proof, by the gate's own unit: its CPU time in the journal is 3min 20.698s (200.7 s): PROVED";
    "J: not present at either read.";
    "A series of batch units: none. The 36 other units were one-shots of six names, 10.0 s of run time in total, the longest 0.9 s.";
    "Ledger: f5486433eb546b4702c5a4f635cc487c0d488578, no other lane's rows."
  READ (the architect's clone at origin main 9bb72b3b39f771c2488860a79e014b8c53baaafd): its
    parent 86cb17f0409cc1caa6f5556f4b830a4834f2edd9, whose parent is
    ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760, a straight chain; the plan's sha256
    cc71bf0b007550b0c61fb1ba7f559f666bc28cbb4867f4e45a6777e55ea9e14c, 4820160 bytes, 30173
    lines; 12at_FL7/brief_12at_FL7.md and 12at_FL7/r897.txt byte-identical to the
    architect's copies; 12at_FL7/gate_12at_fl7/gate_wall.txt reading
    "wall: 1152.897879880 s".

R898(a) — The 12at-FL7 final report is accepted as committed: the fast-forward of main to
  ec4c5e4; item 0 86cb17f (Block 295; the twenty-one notes, nineteen of them closing; the
  notes program and its output; r897.txt; the brief file), ledger 2064ec0; the evidence
  9bb72b3 (the gate's nineteen files, the hold snapshot, the read of what ran beside it),
  ledger f548643. CC's departures 1 to 3 are accepted and its finding 2 is a reading. On
  finding 1, one error of the architect's, the first of session 12at: the brief's
  constraint said that nothing committed names another lane's path, where its step 4
  keeps a file whose such token the record already holds; CC followed step 4, and step
  4's rule is the one that stands.
R898(b) — The gate: FL7's gate on main, 1152.90 s, is a standard gate and enters this host
  state's series, its seventeenth, with nothing beside it: no full suite of another lane
  and no encode in its window; no test run of another lane seen; not launched at the
  bound of a hold; J not present; no job of J's kind and no series of batch units of
  another lane. It enters the mean. Its durations are the reference the next gate is set
  against (R892(c)). The band for the next session is the closeout's to compute and the
  wrap ruling's to record.
R898(c) — FL5's suite on the branch, 1188 s, is not a member of the series (the 12at-WB1
  brief's own term, accepted here).
R898(d) — Session 12at closes by the brief below, the wording batch closing with it: the
  recount is made there (R883(b), clause 7; R510). The count for session 12at so far: no
  stop; one error of the architect's ((a)); nineteen rows CLOSED; no working line of the
  engine changed. This ruling states no standing rule and changes none.
----- END r898.txt -----

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12at-CLOSE] — close session 12at and, with it, the wording batch,
  the closeout made by SL1's script (R885(c)). Item 0 (R898 as Block 296; this brief
  committed as pasted); sl1_check.py once at the pinned bytes; then the closeout commit:
  12at_close/, the recount at the package's close, the band, the closure and the 12au
  expected-values block; the lane line drafted, not applied. STOP for the architect; the
  wrap ruling follows the report.
PURPOSE: Record session 12at, the first with a fast package, and count the pre-tag list
  after it. Operational: two docs commits, git, reads. No engine, test, script, spec,
  codebook, tools or rules-file change. No gate, no pytest run, no model call, no live
  write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12at-WB1 and 12at-FL7, continuing. If this block as pasted
  does not end with the line STOP-12AT-CLOSE, it arrived cut off: write nothing and say
  so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 296 appended by the tool at item 0;
  one run of lines put in above the line "## Decision log" at step 2; nothing else);
  12at_FL7/r898.txt (new); a new directory 12at_CLOSE/ (brief_12at_CLOSE.md); a new
  directory 12at_close/; ~/scratch/12at-close/ (new, with one clone in it); the
  claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12at's names in
  place of 12ar's; and the branch fast/12at-wb1, here and on origin.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/,
  and a tool is named by its file name under docs/session-reports/tools/. ~/scratch names
  are written whole. Every repository script is run with .venv/bin/python (R656(d)), and
  the script and every check with both provider key names removed from the environment.
  Every text this brief carries between markers, and the brief file, is written by a
  program from the session's transcript of this paste, never retyped.

FORM (R784(g)(iv)): two forms, each read whole before anything is composed, and the
  report says so before step 0.
  The closeout's form is 12ar_CLOSE/brief_12ar_CLOSE.md (sha256
  fe55e1d276669808a771e09f525cf8c0ded0e9c6be4a7325ecd3fb72df2092e6), its Section 2, and
  through it its own forms; its two worked examples are the 12ar closeout
  (af3c8819938634d81665a42e8d62454862500b58, 12ar_close/) and the 12as closeout
  (b5464539de62c4df69424198ada719dc87df91ed, 12as_close/), with the plan's paragraphs
  that begin "Session 12ar closed" and "Session 12as closed" and the block after each.
  Steps 0, 1S and 2a to 2h are that form's steps of the same names with 12at's sources:
  where it says 12ar read 12at, where it says 12aq read 12as, where it says 12as read
  12au, and its R5 stands as it is. Step 1 is written here in full.
  The recount's form is 12ap_CLOSE/brief_12ap_CLOSE.md (sha256
  ea63d97c4896748b4f3b0c75a1e6201ded0ded04a567d3ef283303a8a9763d07), its D7, E2 and 2c,
  with 12ap_close/recount_12ap_close.py, recount_12ap_close.json and r510_12ap.txt as the
  worked example.
  Where this brief and a form differ this brief governs; a form's step with no 12at
  source is reported as not done, with its reason. Where either disagrees with a tool or
  the record, the tool and the record govern and the difference is a finding (R732(a)).
  Read from the rules file before step 0, whole: R883(b), R885(c), R890(b), R890(c),
  R869(b), R864(a), R510 and R812(a).
  The deltas from the closeout's form:
  D1. Item 0: one block, R898 from Section 1 in the model form. No dated line: R898(a)
      accepts the 12at-FL7 report. No row touched, no standing rule and no rules file.
  D2. Units: no fix unit landed; P1's fix units 41, done 41; P1 closed. The engine tree
      changed in wording only: fifteen .py files, in comments and docstrings, by the
      wording batch, merged at ec4c5e4 (R897(a), R897(b)). No working line changed.
  D3. Rows: nineteen CLOSED at 86cb17f, the seventeen of R897(b) and A-9 and I20
      (R897(d)); HK-ARCH and A-5 noted there and OPEN (R897(c), R897(d)). No row opened.
  D4. No stop in 12at. One error of the architect's (R898(a)).
  D5. The reference gate for counts, ids and durations is FL7's:
      collected_ids_12at_close.txt is a copy of 12at_FL7/gate_12at_fl7/collected_ids.txt,
      cmp equal, set against 12as_close/collected_ids_12as_close.txt in
      ids_vs_12as_close.txt, EXPECTED only-gate 0, only-ref 0; durations_12at_fl7.txt is a
      copy of that gate's durations file, cmp equal, and is the durations the next gate
      is set against (R898(b)). The expected-values block says so.
  D6. The band (R864(a)): the series on this host state is seventeen, the sixteen of
      12as_close/band_computation.txt, then 1152.90 (12at-FL7), entered with nothing
      beside it by R898(b). Seven are confounded. The four inputs are the last four that
      entered with nothing beside them: 1114.82 (R861(b)), 1142.38 (R863(c)), 1130.74
      (R876(a)) and 1152.90 (R898(b)), each from its gate_wall.txt at full precision. The
      line the next script reads is followed in its parentheses by the words between the
      markers, without the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12au, computed under R864(a); the wrap ruling records it; the band in force for 12at was 1014–1238 s (R896(b))
      ----- END the band line's parentheses -----
      FL5's suite on the branch, 1188 s, is listed beside the series as a reading and is
      not a member of it (R898(c)).
  D7. The recount is made (R883(b), clause 7; R510), as the recount's form has it: a new
      script, 12at_close/recount_12at_close.py, its chain in recount_12ap_close.py's form,
      its baseline that script on its own plans reproducing
      12ap_close/recount_12ap_close.json byte for byte (sha256
      19a05384d332037f3ffb67a88e8d14963127ed1e37e5c33548402167ff2a1e42); its delta R897: a
      row whose line carries the closing mark at the item-0 commit of 12at-FL7 leaves the
      count. r510_12at.txt in r510_12ap.txt's form: the six-cell INT- rows at b546453 and
      at this closeout's item-0 commit; and the rows out and in at the wording batch's
      close, the out-set computed twice, by the script and independently from the plan's
      marks, and the two equal. It runs in a fresh clone under ~/scratch/12at-close/,
      named recount_clone, because each script of the chain writes its own JSON beside
      itself. A rows-in other than 0, or two out-sets that differ = STOP before the
      closeout commit.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S read.
  D9. The script's printed lines and their classing are committed in 12at_close/ as
      sl1_printed_12at_close.txt and sl1_explained_12at_close.txt.
  D10. A new expected-nightly file, 12at_close/expected_nightly_20261222.md, in the form
      of 12ap_close/expected_nightly_20261218.md, from FL7's gate: it governs a nightly
      on the engine tree of this closeout's HEAD. The engine tree changed at ec4c5e4, so
      12as_close/'s file no longer governs a nightly that runs after the merge.
  D11. The diff files, with b546453, the 12as closeout, as the session's base:
      diff_engine_since_b546453.txt, the two longer diffs from the same bases as
      12as_close/'s, and diff_tools_since_b546453.txt. EXPECTED: the engine diff names the
      fifteen .py files of D2 and ends
      "15 files changed, 64 insertions(+), 23 deletions(-)"; the tools diff is its header
      alone.
  D12. The held files: the thirteen of 12as_close/held_files_close.txt and the twelve
      listed beside them, each found where it lies. No file was held out in 12at.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only: the scratch copy is
      ~/scratch/12at-close/rehearsal/12at_close/, its stand-in a byte copy of
      12as_close/lane_line_12as_r896.txt, its printed lines
      12at_close/sl1_rehearsal_12at_close.txt.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle; a file whose hit
      token the record already holds is kept (R898(a)).
  D15. The closure and the block (the form's 2g), in the 12as block's element order with
      12at's content, each figure from a committed file or a command's output. The
      closure line: closed on the closeout commit's UTC date; opened 2026-12-22 on
      b546453, the 12as closeout, by the 12at-WB1 brief's pre-check, item 0 and the
      script, with no opening gate. The briefs in order, each with its rulings and its
      file's sha256: 12at-WB1 (R896, Block 294), 12at-FL7 (R897, Block 295), 12at-CLOSE
      (R898, Block 296). The package paragraph: the wording batch, the first fast
      package, on the branch fast/12at-wb1, twenty commits, its program check, suite and
      review (12at_WB1/), merged by fast-forward at ec4c5e4; the time the package's
      session took, from its report as 12at_WB1/ records it or said to be unrecorded; the
      rows out and in by the recount. One gate, FL7's, its row's concurrent-jobs cell
      "nothing beside it (R898(b))". The lanes paragraph: one fast package has run; by
      the recount, the rows left by lane, from the lane list of record less the rows
      out, computed and not edited into the lane list. Carried forward: HK-ARCH's and
      A-5's remainders and the 12at-WB1 report's wording findings, for the next wording
      package's read (R897); the seven test and analysis rows and INT-ad12-3's lane
      (R895(b)); HK-ROOTDB's removal; FL8's question for the PI (R897(e)); the
      launcher's snapshots, first on the tools list, with the read 12at-FL7's 3a used as
      the form to build from; whether R864(a) names J's kind of job or a series of batch
      jobs of another lane, for the PI with that change; and the items the 12as closure
      carried that 12at did not touch. Its last line:
      "**Session 12at closed.** Next: session 12au, fresh."
      Then the block, its first line
      "Expected values at session-12au open, as at this closeout (<the commit's UTC date>):",
      in the form of the block the 12as closeout wrote, with 12at_close/'s files: HEAD
      the 12at closeout commit;
      the decision log ending at R898, the wrap ruling at the next item 0; the script run
      with --close-dir docs/session-reports/session-12/12at_close at R890(b)'s two pinned
      hashes; the engine tree ec4c5e4's on the five engine paths; the gate's counts and
      ids from FL7's gate, its wall time against the band 2d computes, its durations
      against 12at_close/durations_12at_fl7.txt; the nightlies per
      12at_close/expected_nightly_20261222.md; the pre-tag list as the recount leaves it;
      the other bullets as that block has them. Its Scratch bullet begins
      "- **Scratch:**" and names in backticks exactly two clones,
      `12aq-close/recount_clone` and `12at-close/recount_clone`; the 12at scratch
      directories are named there with a trailing slash and no backticks. Then
      "12au's first items, in this order": 12au-OPEN, by the script; then what the PI
      rules for the next package, FL8's question with it.
  D16. The lane line (the form's 2f), ~/scratch/12at-close/lane_line_12at.txt, in the
      form of 12as_close/lane_line_12as_r896.txt, its "+" lines' content the closure's:
      the closeout commit and its parent; the plan's sha256, bytes and lines; the log
      ending at R898; the first fast package merged, nineteen rows CLOSED, the rows left
      by the recount; no working line of the engine changed; one gate, FL7's, 1152.90 s,
      with nothing beside it; the series seventeen, seven confounded; the band for 12au;
      no stop and one error of the architect's; fix units 41, done 41; P1 closed; pins
      unchanged; the held files in no backup; next, 12au-OPEN. Not applied.

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  21:29 America/Los_Angeles (UTC-08:00), which is 05:29 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 75 minutes before
  one opens: STOP, write nothing. Within 15 minutes of an opening no commit is made: hold
  with the work on disk and resume after 10:35 UTC; D8 then governs a job that ran in the
  hold, and D10's file governs that nightly. Every date and opening is read from date -u.
  The block's transcribed date is the item-0 commit's UTC date; its made date is the
  ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 9bb72b3b39f771c2488860a79e014b8c53baaafd):
    R1. Its parent 86cb17f0409cc1caa6f5556f4b830a4834f2edd9. The plan: sha256
        cc71bf0b007550b0c61fb1ba7f559f666bc28cbb4867f4e45a6777e55ea9e14c, 4820160 bytes,
        30173 lines, last line "The decision log in this file ends at R897.", last block
        295; 80 of its lines hold "**CLOSED**".
    R2. The architect's dry run of item 0 on a copy, the date 2026-12-22 and the brief
        file a stand-in: the append printed "appended Block 296 (R898): +62" and
        --check-plan "Block 296 (R898): byte-identical True; generated 6234 B, plan 6234 B";
        the plan then had 30235 lines and 4826394 bytes, sha256
        0594e7be26e9f417a8de8ccfa46a4edafe7746be7fa072c74007f85d5b21db27 (it holds the
        date). NOT RUN: 1d's check and its controls on this dry run; they are the
        operations that held on the 12at-FL7 and 12as-CLOSE dry runs.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run, with --close-dir 12as_close and 1S's
        values, and repo_state alone. Together they printed: ten READING lines in
        regeneration, the first between the markers and nine that begin
        "READING regeneration | was Named by:" and only append ids of rulings after R891;
        three DIFF lines in diffs, one for each of the bases af3c881, 977c499 and
        f4a5586, because the engine paths changed at ec4c5e4; and one DIFF line in
        repo_state that begins as the second pair of markers has it, for the same
        reason. The three diffs lines, each with its line end, were 747, 3808 and 9356
        bytes, sha256 48586321de56c1f66e5f3ba0c11d6e193628f4c9d32eccd325c703b5874bb5c9,
        ff52dd36a5009df94228fac238b7541217a83a92343ca4f4d4bd972711e0ff95 and
        2395ce258741f01b7d5cb3bcb771af28e1e54139d60b4be3bb71cecdb42503a4. The other
        checks read the box, and the architect did not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2245 clauses in the log.
        ----- END the predicted Selection line -----
        ----- BEGIN the start of the predicted repo_state line -----
        DIFF repo_state | expected engine tree diff from the close's HEAD 43ef614 '' | source 12as_close/diff_engine_since_*.txt header | found
        ----- END the start of the predicted repo_state line -----
    R4. 12as_close/ holds 27 files; there is no 12at_CLOSE/ and no 12at_close/.
        12at_FL7/gate_12at_fl7/gate_wall.txt reads "wall: 1152.897879880 s".
        12ap_close/recount_12ap_close.py is
        8a4b38fd8515a70ab7acffe63c3f1558696d0bd7674c52903714bf5094082baf.
    R5. The architect ran that script's counting lines, its own expectation left out, on
        the plan at 9bb72b3 in a scratch clone, with its fifteen earlier plans. They
        gave: rows out 85, the 66 of 12ap_close/r510_12ap.txt and nineteen more, each of
        the nineteen Class 3 in P7; rows left 207, by class 69 / 33 / 105; P7 left with
        102; the six-cell rows whose first cell begins "INT-" 218. X3 rests on this.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 9bb72b3b39f771c2488860a79e014b8c53baaafd on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree;
        the plan at R1's values; the rules files and the tools at R890(b)'s and the
        12as-OPEN brief's R2 values; the two form files at FORM's hashes.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; f5486433eb546b4702c5a4f635cc487c0d488578 is HEAD or
        an ancestor of it, each commit after it classed by lane.
    B3. The needle list is present and holds at least one line.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each beside the box's; the three hashes of R3 are a
        reading, the box's git deciding the lines' exact text.
    X2. The band, from two-place figures, the full precision governing: mean 1135.21;
        x0.9 1021.689; x1.1 1248.731; inward 1022–1248 s. The reading beside it, the last
        four standard gates of every kind, 1151.70, 1163.77, 1207.10 and 1152.90: inward
        1052–1285 s.
    X3. The recount, as R5 measured it: rows in 0; rows out at this package's close
        nineteen, the seventeen of R897(b) and A-9 and I20, all Class 3 in P7; 226 less
        nineteen leaves 207, by class 69 / 33 / 105, P7 holding 102; the six-cell INT-
        rows 218 at both commits; the plan's last dated fix-unit line 41 / 41.
    X4. D5's 0 and 0; D11's two expected results; retention 23 MATCH and 0 MISMATCH;
        dbchecks_close.txt, pin_tuples_close.json and codebook_spec_sha256.txt
        byte-identical to 12as_close/'s.
    X5. The rehearsal prints its summary line alone, with 17 checks run, and exits 0.

CONTRACT (steps, in order; evidence under ~/scratch/12at-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; pwd and the branch; git fetch in
    both repositories; B1 to B3; 12at_CLOSE/, 12at_close/ and ~/scratch/12at-close/
    absent, the last then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12at_FL7/r898.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12at-close/block296.json: tag R898; transcribed = the commit's UTC
        date; item "item 0 of the 12at-CLOSE brief"; made_by PI; made_date 2026-12-22;
        session 12at; sentence form model, followed "12at-CLOSE brief"; prev_ends R897;
        and the three values between the markers, each without the eight leading spaces:
        ----- BEGIN 296 beside -----
        r898.txt and the brief file it orders
        ----- END 296 beside -----
        ----- BEGIN 296 report -----
        the 12at-FL7 final report (item 0 `86cb17f0409cc1caa6f5556f4b830a4834f2edd9`; evidence `9bb72b3b39f771c2488860a79e014b8c53baaafd`)
        ----- END 296 report -----
        ----- BEGIN 296 report_short -----
        the 12at-FL7 final report (item 0 86cb17f; evidence 9bb72b3)
        ----- END 296 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    1c. 12at_CLOSE/brief_12at_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AT-CLOSE line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1d. The item-0 check, from the library (R890(c)). Item 0 appends one block to the
        plan and adds two files; it removes nothing.
        (i) O1: the staged set is exactly three: M the plan; A 12at_FL7/r898.txt; A
            12at_CLOSE/brief_12at_CLOSE.md. O2: nothing else, ignored files not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan. O5:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; six-cell rows whose first cell begins "INT-" by none. By hand: the new
            block line is for 296 and R898; the last line is
            "The decision log in this file ends at R898."; --check-plan prints
            "byte-identical True" and exits 0; the lines that hold "**CLOSED**" are 80
            at both ends; r898.txt has Section 1's sha256 and the brief file 1c's.
        (iii) O3, by files: the three rules files, every tool, and every file 12as_close/,
            12at_WB1/ and 12at_FL7/ hold at HEAD, the list from git ls-tree at HEAD, have
            HEAD's blob ids.
        (iv) O8, the whole-components rule, with B3's needle list and no other needle,
            over what item 0 adds. A hit whose whole token the record does not hold =
            STOP.
        (v) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (iv)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 43ef614cb3509462af24a07293d5fbce7dad9ee6's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)).

  STEP 1S — The script, once: the run of record (R883(b), R885(c), R890(b)). As the
    form's 1Sa to 1Sd, with: --close-dir docs/session-reports/session-12/12as_close; the
    values file ~/scratch/12at-close/sl1_values_12at_close.json, its expected_head the 1e
    commit's full hash, its expected_parent 9bb72b3b39f771c2488860a79e014b8c53baaafd, its
    ruling path docs/session-reports/session-12/12at_FL7/r898.txt with Section 1's
    sha256, its block number 296 with block296.json's object, its band low 1014, high
    1238, source "R896(b)", its exceptions an empty list; the record
    ~/scratch/12at-close/sl1_record_12at_close.txt; stdout to
    ~/scratch/12at-close/sl1_printed_12at_close.txt. The form's P1 to P8 do not apply.
    Predicted here, each to be measured:
    P1. READING lines in regeneration: R3's Selection line, and "Named by" lines that
        only append ids of rulings after R891; R3 counts nine, a reading.
    P2. Three DIFF lines in diffs, one each for the bases af3c881, 977c499 and f4a5586,
        and no other line in diffs: the engine paths changed at ec4c5e4. X1's hashes.
    P3. One DIFF line in repo_state that begins as R3's second markers have it, its
        found text the --stat of the fifteen files of D2, and no other DIFF line in
        repo_state.
    P4. One READING line in temp_root: the listing has moved since 12as_close/'s read.
    P5. READING lines of the kinds the 12as-CLOSE brief's P2, P4 and P5 name
        (claude_config, the NV_ERR count, a resident model of another lane), each only
        if it has moved.
    P6. The SUMMARY line with four differences; exit status 1.
    Every printed line is classed in ~/scratch/12at-close/sl1_explained_12at_close.txt.
    STOP before step 2 on any of these: a DIFF line that P2 and P3 do not name, a
    nightly's or a health run's among them; fewer than those four; an EXCUSED line; a
    READING line of a kind P1, P4 and P5 do not name; a REFUSED line; exit status 0, 2
    or 3. Item 0 stands and is reported.

  STEP 2 — The closeout commit, as the form's 2a to 2h with D2 to D16, its files under
    12at_close/ in 12as_close/'s counterpart names and forms, with the recount's files of
    D7, D5's durations file and D10's new file beside them; r896.txt and
    lane_line_12as_r896.txt have no counterpart at this commit. In 2h: O3's files are the
    three rules files, every tool, and every file 12as_close/, 12at_FL7/ and 12at_CLOSE/
    hold at the item-0 commit; O5's kinds are lines beginning "Session 12at closed " by
    one, "Expected values at session-12au open" by one and "- **Scratch:**" by one, with
    "**Block ", "*Dated ", "The decision log in this file ends at R" and the six-cell
    "INT-" rows by none; the last line is still
    "The decision log in this file ends at R898."; --check-plan for Block 296 prints
    "byte-identical True"; the commit's message is in
    b5464539de62c4df69424198ada719dc87df91ed's form. The plan's insertion is made by a
    program that is first run on a scratch copy and its result compared by line count
    with HEAD's plan plus the run. A band input that no ruling entered as clean, or D7's
    stop = STOP before the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the three paths that passed 1d in one chain, its four
      controls having failed as planted; r898.txt at the architect's hash; pushed, level,
      its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; the recount made, its two out-sets equal;
      12at_close/ holding a file of every kind the form's R5 names but the lane-line
      file; the band as D6; the rehearsal at exit 0, or corrected once and then at exit
      0; 2h's check passed in one chain, its controls having failed as planted; pushed,
      level, fingerprint IDENTICAL, its ledger row committed.
  G4. The lane line drafted, pasted whole in the report, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12au; any row; any note; any edit to
  the lane list; any rules file; any tool; deleting the branch; any gate or pytest run;
  any model call; a second run of record of the script.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12at-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No git
  command is run inside a kept clone but the recount's own in recount_clone (R822(e)).
  The rehearsal is this closeout's only.

FINAL REPORT FORMAT: as the form's, with 12at's names: plain sentences first; that both
  forms were read whole; step 0's lines; item 0; 1S with every printed line classed and
  each prediction not printed; 2a to 2e with their figures and X2 to X4 each as held or
  not; the recount's rows out by id, the counts by class and by package, and the rows
  left by lane; the band with its four inputs and the reading beside it; the rehearsal;
  2h's check lines by operation and by hand, its scan's candidates and the controls; the
  closeout commit's hash and parent, its staged names, the plan's final sha256, bytes
  and lines, its ledger commit, the fingerprint line; this session's own process id and
  its start time; the lane line pasted whole with its sha256, bytes and lines. Then
  findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false, or the clock inside TIMING's bound = STOP before
  item 0. A 1a mismatch, a refused render or append, or a check that fails, crashes or
  has an unproven control at 1d = STOP before the item-0 commit. A pinned-hash mismatch
  or anything on 1S's stop list = STOP before step 2; item 0 stands. The band's or the
  recount's stop condition, the rehearsal's stop condition as the form states it, or a
  check that fails, crashes or has an unproven control at 2h = STOP before the closeout
  commit; item 0 stands and the work is kept on disk. X1 to X5 are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the wrap
  ruling in this session.
  STOP-12AT-CLOSE

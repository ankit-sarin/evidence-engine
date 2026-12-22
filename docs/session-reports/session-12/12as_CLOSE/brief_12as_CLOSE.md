CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R895; not in the decision log)
================================================================================

R895 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 293.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r895.txt. The lines between them, exclusive of
those two, are the byte content of r895.txt. Write the file by program from those lines
exactly, one trailing newline; never retype it. The architect's independent hash
(R684(e)): sha256 2de4747a66406165c68e4d5b29f1f1c2d23da6550781eb37588433598dec0bd0, 5382
bytes, 66 lines.

===== BEGIN r895.txt =====
RULING [evidence-engine 12as-R895] — the 12as-WBREAD report accepted; the wording batch is
  the eighteen rows the package read found to be wording only; session 12as closes before
  the package runs, in the PI's words
STATUS: PI ruling, 2026-12-21 UTC, session 12as, on architect recommendation, on the PI's
  words "Close 12as first, then run the package later today" and the 12as-WBREAD final
  report (item 0 79b6e03f2600792b476ea1027b479b0fd76c2cec; read-out
  9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c). Transcribe at item 0 of 12as-CLOSE by
  transcribe_ruling.py, in the block after R894's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12as-WBREAD final report, quoted; wrapped lines joined):
    "Nothing stopped: item 0 and the read-out are committed, both repositories are pushed, level and clean, and the fingerprint is IDENTICAL.";
    "Item 0: commit 79b6e03f2600792b476ea1027b479b0fd76c2cec, ledger fa4662e.";
    "Read-out commit: 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c, ledger 1ac8d31.";
    "The reach verdicts are identical."; "The five controls failed as planted."
  READ (the architect's clone of origin main at 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c):
    its parent 79b6e03f2600792b476ea1027b479b0fd76c2cec;
    12as_WBREAD/brief_12as_WBREAD.md byte-identical to the architect's copy;
    12as_WBREAD/12as_WBREAD.md, its section (1), quoting its program:
    "rows by verdict: ALREADY-MET 3, NEEDS-WORKING-LINE 8, WORDING-ONLY 18", and the three
    lists (b) carries; its section (2): "units 21; units holding a SLOW row 0".
  READ (the rules file, R869(b), FL4):
    "For a wording row: only comments, docstrings and documents changed."
  READ (the PI's message stamped 2026-12-21 23:52 UTC, and the architect's message it
    answers): his words in STATUS; the two options and the recommendation as put, in (c).
  INFERRED — expectation: the proposed words of the read-out's table are sound. The
    architect has not read them one by one; the package's review does (FL6).

R895(a) — The 12as-WBREAD final report is accepted as committed: item 0 79b6e03 (SL2's
  dated line for the 12as-GATEREAD-R3 final report; Blocks 291 and 292; r893.txt and
  r894.txt; the brief file), ledger fa4662e; the read-out 9f2af87 (12as_WBREAD.md, its
  table and its three programs), ledger 1ac8d31. Its findings 1 to 9 are readings and its
  departures 10 to 12 are accepted. On finding 1: the reach table of record differs from
  one made at HEAD in six lines' line numbers and in no verdict; a package's program
  check runs the reach program on the tree it checks. The brief added no stop and no
  error of the architect's.
R895(b) — The wording batch, the first fast package, is the eighteen rows the read-out
  gives as WORDING-ONLY: A-4a, A-8, HK-ARCH, HK-WITHMODEL, INT-g12-3, INT-g12-5,
  INT-i12-40, INT-i12-78, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-85,
  INT-i12-86, INT-i12-88, INT-i12-89, INT-l12-5 and INT-l12-21. FL4 orders it: a wording
  row changes only comments, docstrings and documents. HK-ARCH's fix takes in the further
  stale line of docs/architecture/pipeline.md that the read-out's finding 7 names; it is
  HK-ARCH's, Class 3, P7, and opens no row. The three rows the read-out gives as
  ALREADY-MET, A-5, A-9 and I20, are put to the package's reviewer (FL6) as they stand at
  HEAD, and the package's ruling closes them or does not. The eight it gives as
  NEEDS-WORKING-LINE, HK-ROOTDB, HK-12C, B12, C38, INT-m12-3, INT-m12-5, INT-p12-1 and
  INT-ad12-3, are not in this package and stay OPEN: seven wait for a later fast package
  under FL3; whether INT-ad12-3, which holds a place Run 7 can reach, needs slow handling
  (FL1) is put to the PI with that package; HK-ROOTDB is the removal of an untracked
  file, a step of its own with the PI's ruling (R658(c)). The lane list of record is not
  edited, and no row is moved, marked, closed or noted by this ruling.
R895(c) — The session: the PI's ruling, in his words
  "Close 12as first, then run the package later today". As put, each on one line:
  ----- BEGIN the two options and the recommendation as put -----
  1. **Fresh session now, with session 12as left open and idle.** After your merge ruling, 12as does the attended step (mark rows closed, one gate on main) and closes once. The cost is two sessions on one checkout for a while; 12as must stay untouched until the package reports.
  2. **Close 12as first, then run the package tomorrow in its own session.** The cost is one extra open and closeout, roughly an hour of process, before any row moves.
  I recommend 1. *Confidence: moderately high.* The rules ask for one package per session and no slow-lane work at the same time; an idle session meets both.
  ----- END the two options and the recommendation as put -----
  Session 12as closes by the brief below, its closeout made by sl1_check.py (R885(c)).
  The package then runs in a session of its own, 12at, on the PI's word for the day. This
  clause states no standing rule.
R895(d) — The count for session 12as: two stops, R893's and R894's, each on a term of the
  architect's; three errors of the architect's (R893(a), R893(c), R894(a)); no engine
  change, no unit landed, no row moved; one gate, 12as-OPEN's, confounded (R893(b)). The
  wrap ruling follows the closeout's report. This ruling states no standing rule and
  changes none.
===== END r895.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12as-CLOSE] — close session 12as, the closeout made by SL1's script
  (R885(c)). Item 0 (R895 as Block 293; this brief committed as pasted), its check from
  the library; sl1_check.py once at the pinned bytes; then the closeout commit: 12as_close/,
  the band, the closure and the 12at expected-values block; the lane line drafted, not
  applied. STOP for the architect; the wrap ruling follows the report.
PURPOSE: Record session 12as as it stands and leave the base the wording batch's session
  opens on. Operational: two docs commits, git, reads. No engine, test, script, spec,
  codebook, tools or rules-file change. No gate, no pytest run, no model call, no live
  write, no recount.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12as-OPEN, 12as-GATEREAD and 12as-WBREAD, continuing. If this
  block as pasted does not end with the line STOP-12AS-CLOSE, it arrived cut off: write
  nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 293 appended by the tool at item 0;
  one run of lines put in above the line "## Decision log" at step 2; nothing else);
  12as_open/r895.txt (new); a new directory 12as_CLOSE/ (brief_12as_CLOSE.md); a new
  directory 12as_close/; ~/scratch/12as-close/ (new); the claude-config ledger (one commit
  per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12as's names in
  place of 12ar's; and ~/scratch/12as-gateread/process_detail.txt (hashed where it lies,
  not opened, not copied, not committed).

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/,
  and a tool is named by its file name under docs/session-reports/tools/. ~/scratch names
  are written whole. Every repository script is run with .venv/bin/python (R656(d)). Every
  text this brief carries between markers, and the brief file, is written by a program
  from the session's transcript of this paste, never retyped.

FORM (R784(g)(iv)): 12ar_CLOSE/brief_12ar_CLOSE.md (sha256
  fe55e1d276669808a771e09f525cf8c0ded0e9c6be4a7325ecd3fb72df2092e6, 681 lines), its
  Section 2, and through it its own forms. The worked example is the 12ar closeout it
  produced: the commit af3c8819938634d81665a42e8d62454862500b58, 12ar_close/, and the
  plan's paragraph that begins "Session 12ar closed" with the
  "Expected values at session-12as open" block after it, each found by its words. Read
  that Section 2 whole before anything is composed, and say before step 0 that it was
  read whole. Step 1 is written here in full. Steps 0, 1S and 2a to 2h are the form's
  steps of the same names with 12as's sources: where the form says 12ar read 12as, where
  it says 12aq read 12ar, where it says 12as read 12at, and its R5 stands as it is. Where
  this brief and the form differ this brief governs; a form's step with no 12as source is
  reported as not done, with its reason. Where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). Read
  from the rules file before step 0, whole: R883(b), R885(c), R890(b), R890(c), R869(b),
  R864(a) and R812(a).
  The deltas from the form:
  D1. Item 0: one block, R895 from Section 1 in the model form. No dated line: R895(a)
      accepts the 12as-WBREAD report. No row opened, closed or annotated, no dated units
      line, no standing rule and no rules file.
  D2. Units: unchanged. P1's fix units 41, done 41; P1 closed (R876(c)). No unit landed in
      12as and no engine path changed: the engine tree is 300d3b6's.
  D4. Two stops in 12as, each resumed on its ruling, each ruling transcribed: at
      12as-GATEREAD step 3 (R893, Block 291) and at 12as-GATEREAD-R2 step 3 (R894, Block
      292). Three errors of the architect's: R893(a), R893(c) and R894(a), as R895(d)
      counts.
  D5. The reference gate for counts and ids is 12as-OPEN's: collected_ids_12as_close.txt
      is a copy of 12as_open/gate_12as_open/collected_ids.txt, cmp equal, set against
      12ar_close/collected_ids_12ar_close.txt in ids_vs_12ar_close.txt; EXPECTED
      only-gate 0, only-ref 0. No durations file is written: the 12as-OPEN gate is
      confounded (R893(b)), and the durations the next gate is set against stay
      12ap_close/durations_12ap_u42.txt (R892(c)). The expected-values block says so.
  D6. The band (R864(a), read with R887(b) and R893(b)): the series on this host state is
      sixteen, the fifteen of 12ar_close/band_computation.txt, then 1207.10 (12as-OPEN),
      confounded by R893(b), its line written with that clause's words: a series of batch
      units of another lane beside it. Seven are confounded. It does not enter the mean,
      so the four inputs are unchanged: 1114.38 (R859(c)), 1114.82 (R861(b)), 1142.38
      (R863(c)) and 1130.74 (R876(a)). The line the next script reads is followed in its
      parentheses by the words between the markers, without the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12at, computed under R864(a); the wrap ruling records it; the band in force for 12as was 1014–1238 s (R892(b))
      ----- END the band line's parentheses -----
  D7. No recount and no recount reading: no package closed in 12as (R883(b), clause 7).
      The form's 2c is not done, and no clone is made.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S read.
  D9. The script is the check (R885(c)): its printed lines and their classing are
      committed in 12as_close/ as sl1_printed_12as_close.txt and
      sl1_explained_12as_close.txt, in the form of 12ar_close/'s two.
  D10. The expected-nightly file is a byte copy of
      12ar_close/expected_nightly_20261218.md under the same name, cmp equal: the engine
      tree has not changed.
  D11. The diff files, with af3c881, the 12ar closeout, as the session's base:
      diff_engine_since_af3c881.txt, the two longer diffs from the same bases as
      12ar_close/'s, and diff_tools_since_af3c881.txt. Each is its header line in
      12ar_close/'s form, then exactly what git diff --stat prints; a diff that prints
      nothing leaves the header line alone. EXPECTED: the engine diff and the tools diff
      are each their header alone.
  D12. The held files: the thirteen of 12ar_close/held_files_close.txt, each found where
      it lies, and any file a ruling of 12as names as held out; the architect knows of
      none (R893(a): "twenty-four files, none held out"). Beside the list, in that file's
      own section for them: its eleven, and one more,
      ~/scratch/12as-gateread/process_detail.txt, its first cell R893(c). Each by path,
      sha256, bytes and lines; nothing of a file's content. The needle list of
      ~/scratch/12ar-ctrl/ is not listed and not committed; the closure says that it
      lies in scratch and why.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only, as R892(c) leaves it to
      the brief: the scratch copy is ~/scratch/12as-close/rehearsal/12as_close/, its
      stand-in a byte copy of 12ar_close/lane_line_12ar_r892.txt, its printed lines
      12as_close/sl1_rehearsal_12as_close.txt. It is never the run of record.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle. By hand also:
      every line this commit adds that speaks of the other lane's batch series beside the
      12as-OPEN gate was read, and none gives a lane's name, project, path, command line
      or unit.
  D15. The closure and the block (the form's 2g), in the 12ar block's element order with
      12as's content, each figure from a committed file or a command's output. The
      closure line: closed on the closeout commit's UTC date; opened on af3c881, the 12ar
      closeout. The briefs in order: 12as-OPEN; 12as-GATEREAD with its two resumes, R2
      and R3; 12as-WBREAD; 12as-CLOSE; each with the rulings at its item 0 and its file's
      sha256. R892 to R895 one line each, R892 as 12ar's wrap ruling transcribed here.
      One SL2 dated line, at 79b6e03. No standing rule stated in 12as. The gates table,
      one row, its concurrent-jobs cell the words between the markers, without the six
      leading spaces:
      ----- BEGIN the gate row's concurrent-jobs cell -----
      a series of batch units of another lane, twenty of them started in its window; J not present; confounded (R893(b))
      ----- END the gate row's concurrent-jobs cell -----
      The lanes paragraph: the wording batch's package read made (12as_WBREAD/); by
      R895(b) the batch is eighteen rows, three rows go to its reviewer as already met,
      and eight are not in it; no fast package has run yet; no row moved. Carried
      forward: the wording batch, in a session of its own (R895(c)); the seven test and
      analysis rows for a later fast package, and INT-ad12-3's lane for the PI with it
      (R895(b)); HK-ROOTDB's removal, a step of its own with the PI's ruling; the
      launcher's snapshots, first on the tools list, with the 3a read's two gaps
      (R893(a), R893(d)), and until that change a brief that launches a gate carries its
      own read; for the PI with that change, whether R864(a) names J's kind of job or a
      series of batch jobs of another lane (R887(e), R893(d)); another lane's batch
      series beside a run, and the two memory kills inside that lane's own units, for
      the cross-lane items and Run 7's confounder statement (R893(d)); the full-checker
      question, the count of item 0s that have used the library given by its commits;
      and the items the 12ar closure carried that 12as did not touch, as that closure
      lists them. Its last line: "**Session 12as closed.** Next: session 12at, fresh."
      Then the block, its first line
      "Expected values at session-12at open, as at this closeout (<the commit's UTC date>):",
      in the 12as block's form with 12as_close/'s files, and stating: HEAD the 12as
      closeout commit; the decision log ending at R895, the wrap ruling at the next item
      0; the script run with --close-dir docs/session-reports/session-12/12as_close at
      R890(b)'s two pinned hashes in full, 12as_close/ gaining its lane-line file at that
      item 0; the rules files unchanged since f6d824b; the gate's counts from 12as-OPEN's
      gate, its ids against 12as_close/collected_ids_12as_close.txt, its wall time
      against the band 2d computes beside the series of sixteen, seven confounded, its
      durations against 12ap_close/durations_12ap_u42.txt, and the lines the 12as block
      has on what runs beside a gate, with R893(b)'s case beside R887(b)'s; the nightlies
      per 12as_close/expected_nightly_20261218.md; the other bullets as the 12as block
      has them, from 12as_close/'s files. Its Scratch bullet begins "- **Scratch:**" and
      names in backticks exactly one clone, `12aq-close/recount_clone`; the 12as scratch
      directories are named there with a trailing slash and no backticks. Then
      "12at's first items, in this order": the wording batch, the first fast package,
      the eighteen rows of R895(b), unattended, on a branch (FL2), its brief saying how
      it opens; then FL7's attended step.
  D16. The lane line (the form's 2f), ~/scratch/12as-close/lane_line_12as.txt, in the
      form of 12ar_close/lane_line_12ar_r892.txt: its five hyphen lines are this lane's
      five lane lines as ~/claude-config/primer.md holds them, found by content; its
      five "+" lines are 12as's, line for line in the model's order, their content the
      closure's: the closeout commit and its parent; the plan's sha256, bytes and lines;
      the log ending at R895; no fix unit and no engine change; the open by the script,
      exit 0, no difference; one gate, 12as-OPEN, 1207.10 s, confounded (R893(b)); the
      series sixteen, seven confounded; the band for 12at; the package read and
      R895(b)'s eighteen; two stops and three errors of the architect's; fix units 41,
      done 41; P1 closed; 226 rows; pins unchanged; the held files in no backup; next,
      the wording batch in session 12at. Not applied.

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  15:52 America/Los_Angeles (UTC-08:00), which is 23:52 UTC on Monday 2026-12-21; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 45 minutes before
  one opens: STOP, write nothing. Within 15 minutes of an opening no commit is made: hold
  with the work on disk and resume after 10:35 UTC; D8 then governs a job that ran in the
  hold. Every date, weekday and opening is read from date -u. The block's transcribed
  date is the item-0 commit's UTC date, read by date -u straight before the render; its
  made date is the ruling's own, 2026-12-21.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c,
    fetched after the PI's message stamp of TIMING; to be re-read on the box):
    R1. Its parent 79b6e03f2600792b476ea1027b479b0fd76c2cec. The plan: sha256
        8d94451fd98937f64bcbfd95e0da674eebfc856201d2e75cd47286b3f4ad8333, 4751746 bytes,
        29767 lines, last line "The decision log in this file ends at R894.", last block
        292; 292 lines begin "**Block ", 249 begin
        "The decision log in this file ends at R", 37 begin "*Dated " and 218 are six-cell
        rows whose first cell begins "INT-". The rules files and the pinned bytes are as
        the 12as-OPEN brief's R2 has them.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-22 and
        the brief file a stand-in: the append printed "appended Block 293 (R895): +77"
        and --check-plan
        "Block 293 (R895): byte-identical True; generated 9609 B, plan 9609 B"; the plan
        then had 29844 lines and 4761355 bytes, sha256
        0265246192fd6ba6a00b1816fe5a1f9b0f0ef98ea62605c83bb3ed0d95fc494a (it holds the
        date), and ended "The decision log in this file ends at R895."; git diff --numstat
        read 77 and 0 for the plan. Every term of 1d but (iv) was run on it through
        checklib.py at the pinned bytes and held: O1 on the three paths; O2; O4's append,
        9609 B; O5, 292 to 293, 249 to 250, 37 to 37 and 218 to 218; O3 over seventy-four
        files. The three controls of 1d(v) that the library answers did not hold, as
        planted. NOT RUN: (iv) and its control; the architect does not have the needle
        list.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, with --close-dir 12ar_close
        and 1S's values. They exited 0 and printed nine READING lines, all in
        regeneration, and the summary
        "SUMMARY checks run 6; differences 0; excused 0; readings changed 9; exit 0". The
        first is between the markers, without the eight leading spaces; the other eight
        each begin "READING regeneration | was Named by:" and append to a "Named by" line
        only ids of R892 or R895.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2230 clauses in the log.
        ----- END the predicted Selection line -----
        The four diff files of 12ar_close/ read as equal. The other nineteen checks read
        the box, and the architect did not run them.
    R4. 12ar_close/ holds 27 files and 12as_open/ 27, its gate directory's nineteen among
        them; there is no 12as_CLOSE/ and no 12as_close/.
        12as_open/gate_12as_open/gate_wall.txt reads "wall: 1207.100389431 s". That gate's
        collected_ids.txt is
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50, as is
        12ar_close/collected_ids_12ar_close.txt. 12ar_close/expected_nightly_20261218.md
        is b5d7dc2fe4a6b4458eb2a8bebb20a808e40f992b78fc776c6f7d1ac7dfb66bcc.
        12ar_close/lane_line_12ar_r892.txt is
        9dab0257c396df83ea2904647ae70fcb9a33d2934c2331f4bb20a59afe2090b6. git diff --stat
        af3c881 HEAD on docs/session-reports/tools prints nothing.
    R5. 12ar_close/temp_root_close.txt lists pytest-361, pytest-362, pytest-363 and
        pytest-current. The 12as-OPEN final report, quoted: "pytest-362 rotated out".
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan, the rules files and the tools at R1's values; the form file at FORM's hash.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; the commit the short hash 1ac8d31 names is HEAD or an
        ancestor of it, and each commit after it is classed as the 12as-OPEN brief's I2
        classed them.
    B3. The needle list is present, its sha256 the one the 12as-OPEN step 0i printed.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's, R3's and R4's figures, each printed beside the box's; with the item-0
        commit on 2026-12-21 UTC the byte and line figures hold and the plan's sha256
        differs.
    X2. The band: inputs 1114.38, 1114.82, 1142.38 and 1130.74, each from its
        gate_wall.txt at full precision; mean 1125.581; x0.9 1013.023; x1.1 1238.139;
        inward 1014–1238 s. The reading beside it, the last four standard gates of every
        kind, 1130.74, 1151.70, 1163.77 and 1207.10: mean 1163.3275; x0.9 1046.995; x1.1
        1279.660; inward 1047–1279 s.
    X3. D5's 0 and 0; D11's two expected results; retention 23 MATCH and 0 MISMATCH; the
        thirteen held files each at 12ar_close/'s values; dbchecks_close.txt,
        pin_tuples_close.json and codebook_spec_sha256.txt byte-identical to 12ar_close/'s.
    X4. The script reads the 2026-12-21 nightly again, a match that prints nothing, and
        no health run, unless this block is pasted after 07:00 UTC on 2026-12-22.
    X5. The rehearsal prints its summary line alone, with 17 checks run, and exits 0.

CONTRACT (steps, in order; evidence under ~/scratch/12as-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; pwd and the branch; git fetch in
    both repositories; B1 to B3; 12as_CLOSE/, 12as_close/ and ~/scratch/12as-close/
    absent, the last then made. A blocking item false = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12as_open/r895.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12as-close/block293.json, in the keys transcribe_ruling.py's docstring
        names: tag R895; transcribed = the commit's UTC date (TIMING); item
        "item 0 of the 12as-CLOSE brief"; made_by PI; made_date 2026-12-21; session 12as;
        sentence form model, followed "12as-CLOSE brief"; prev_ends R894; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 293 beside -----
        r895.txt and the brief file it orders
        ----- END 293 beside -----
        ----- BEGIN 293 report -----
        the PI's words "Close 12as first, then run the package later today" and the 12as-WBREAD final report (item 0 `79b6e03f2600792b476ea1027b479b0fd76c2cec`; read-out `9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c`)
        ----- END 293 report -----
        ----- BEGIN 293 report_short -----
        the PI's words "Close 12as first, then run the package later today" and the 12as-WBREAD final report (item 0 79b6e03; read-out 9f2af87)
        ----- END 293 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed. What the append and the check
        print is quoted beside R2's.
    1c. 12as_CLOSE/brief_12as_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AS-CLOSE line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1d. The item-0 check, from the library (R890(c)). Item 0 appends one block to the
        plan and adds two files; it removes nothing.
        (i) O1: the staged set is exactly three: M the plan; A 12as_open/r895.txt; A
            12as_CLOSE/brief_12as_CLOSE.md. O2 over those three: nothing else, ignored
            files not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan. O5,
            between HEAD's plan and the staged plan: lines beginning "**Block " change by
            one; lines beginning "The decision log in this file ends at R" by one; lines
            beginning "*Dated " by none; six-cell rows whose first cell begins "INT-" by
            none. By hand: the one new block line is for 293 and R895; the last line is
            "The decision log in this file ends at R895."; --check-plan prints
            "byte-identical True" and exits 0; the numstat is read into the evidence
            (R772(c)); r895.txt has Section 1's sha256 and the brief file 1c's.
        (iii) O3, by files and never by a directory that gains a file: the three rules
            files, and every file docs/session-reports/tools/, 12as_open/, 12as_WBREAD/
            and 12ar_close/ hold at HEAD, the list taken from git ls-tree at HEAD, have
            HEAD's blob ids; ignored files not examined.
        (iv) O8, the whole-components rule, with B3's needle list and no other needle,
            over what this item 0 adds: the appended bytes, r895.txt, the brief file,
            and the three paths. EXPECTED, to be measured: no hit. By hand, for a hit:
            its whole token is sought as a fixed string in the files tracked at HEAD; a
            token the record holds is a reading; one it does not hold = STOP.
        (v) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (iv)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
        The report lists the hand assertions as hand-written.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on d0ebd194b3e65b80452889c4463f0d8a0f1e65db's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)); the files are left as they stand on disk
        and reported.

  STEP 1S — The script, once: the run of record (R883(b), R885(c), R890(b)). As the
    form's 1Sa to 1Sd, with: --close-dir docs/session-reports/session-12/12ar_close; the
    values file ~/scratch/12as-close/sl1_values_12as_close.json, its expected_head the 1e
    commit's full hash, its expected_parent 9f2af871b1c9dd6cf2bd2c1023c17e99d345d45c, its
    ruling path docs/session-reports/session-12/12as_open/r895.txt with Section 1's
    sha256, its block number 293 with block293.json's object, its band low 1014, high
    1238, source "R892(b)", its exceptions an empty list; the record
    ~/scratch/12as-close/sl1_record_12as_close.txt; stdout to
    ~/scratch/12as-close/sl1_printed_12as_close.txt. The form's P1 to P8 do not apply.
    Predicted here, each to be measured:
    P1. READING lines in regeneration: R3's Selection line, and "Named by" lines that
        only append ids of R892 or R895; R3 counts eight, a reading.
    P2. READING lines in claude_config, one for each commit after the 12ar closeout's
        ledger commit that changes primer.md outside this lane's lane lines or changes
        another file: another lane's committed change, classed by the script's own
        record line for it.
    P3. One READING line in temp_root: the root's listing has moved from R5's four names.
        It is printed only when the listing has moved, and is recorded, never matched
        (R647(c)).
    P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only if
        it has moved from the 4 that 12ar_close/host_state_close.txt records.
    P5. A READING line in ollama naming models resident at the read, another lane's, only
        if one is resident.
    P6. The SUMMARY line; exit status 0.
    Every printed line is classed in ~/scratch/12as-close/sl1_explained_12as_close.txt,
    in the form of 12ar_close/sl1_explained_12ar_close.txt. STOP before step 2 on any of
    these: a DIFF line of any check, a nightly's or a health run's among them; an EXCUSED
    line; a READING line of a kind P1 to P5 do not name (a changed boot id, a changed
    Ollama service start or MainPID, and a missing lane model are of that kind); a
    REFUSED line; exit status 1, 2 or 3. Item 0 stands and is reported.

  STEP 2 — The closeout commit, as the form's 2a to 2h with D2 to D16, its files under
    12as_close/ in 12ar_close/'s counterpart names and forms, r892.txt and
    lane_line_12ar_r892.txt having no counterpart at this commit. In 2b, a nightly the
    script read is written in the forms the form's 2b names, governed by
    12ar_close/expected_nightly_20261218.md and 12ar_close/collected_ids_12ar_close.txt;
    if the script read no health run, health_job_20261221.txt is a byte copy of
    12ar_close/'s under the same name, cmp equal, said as the form says it. In 2h: O3's
    files are the three rules files, every tool, and every file 12ar_close/, 12as_open/
    and 12as_CLOSE/ hold at the item-0 commit; O5's kinds are lines beginning
    "Session 12as closed " by one, "Expected values at session-12at open" by one and
    "- **Scratch:**" by one, with "**Block ", "*Dated ",
    "The decision log in this file ends at R" and the six-cell "INT-" rows by none; the
    last line is still "The decision log in this file ends at R895."; --check-plan for
    Block 293 prints "byte-identical True"; the commit's message is in
    af3c8819938634d81665a42e8d62454862500b58's form. A band input that no ruling entered
    as clean = STOP before the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the three paths that passed 1d in one chain, its four
      controls having failed as planted; r895.txt at the architect's hash; pushed, level,
      its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; 12as_close/ holding a file of every kind the
      form's R5 names but the lane-line file; the band as D6; the rehearsal at exit 0, or
      corrected once and then at exit 0; 2h's check passed in one chain, its controls
      having failed as planted; pushed, level, fingerprint IDENTICAL, its ledger row
      committed.
  G4. The lane line drafted, pasted whole, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12at; the wording batch; any row; any
  rules file; any tool; HK-ROOTDB's file; any gate or pytest run; any model call; a
  recount; a second run of record of the script.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12as-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No file this
  closeout commits names the other lane whose batch series ran beside the gate, by name,
  project, path, command line or unit. The rehearsal is this closeout's only.

FINAL REPORT FORMAT: as the form's, with 12as's names: plain sentences first; that the
  form was read whole; step 0's lines; item 0; 1S with every printed line classed and
  each prediction not printed; 2a to 2e with their figures and X2 to X4 each as held or
  not; the band with its four inputs and the reading beside it; the rehearsal; 2h's
  check lines by operation and by hand, the candidates of its scan as file and line
  number with the lookup's answer, and the controls; the closeout commit's hash and
  parent, its staged names, the plan's final sha256, bytes and lines, its ledger commit,
  the fingerprint line; the lane line pasted whole with its sha256, bytes and lines.
  Then findings and CC's own departures, numbered, each with its quoted line. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false, or the clock inside TIMING's bound = STOP before
  item 0. A 1a mismatch, a refused render or append, or a check that fails, crashes or
  has an unproven control at 1d = STOP before the item-0 commit. A pinned-hash mismatch
  or anything on 1S's stop list = STOP before step 2; item 0 stands. The band's stop
  condition, the rehearsal's stop condition as the form states it, or a check that
  fails, crashes or has an unproven control at 2h = STOP before the closeout commit;
  item 0 stands and the work is kept on disk. X1 to X5 are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the wrap
  ruling in this session.
  STOP-12AS-CLOSE

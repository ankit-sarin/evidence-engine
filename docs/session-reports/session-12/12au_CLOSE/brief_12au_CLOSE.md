CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R903; not in the decision log)
================================================================================

R903 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 301.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r903.txt. The lines between them, exclusive of
those two, are the byte content of r903.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r903.txt: sha256
7b43e8ff68ddb4b2850b187d1118e7ada6c1788c99c5560cfd204abd610fc815, 6514 bytes with its
line ends, 76 lines, one trailing newline. The ruling holds marker lines of its own
inside R903(b), each beginning with two spaces and five hyphens; they are lines of the
file, and neither of this section's two marker lines is the start of one of them.

===== BEGIN r903.txt =====
RULING [evidence-engine 12au-R903] — the 12au-FL7 report accepted; its gate, 1163.47 s,
  enters the series as confounded; one clause of the HK-ARCH note corrected by a dated
  note; session 12au to close by the closeout below
STATUS: PI ruling, 2026-12-22 UTC, session 12au, on architect recommendation, on the PI's
  words "A. Confounded." and the 12au-FL7 final report (item 0
  fe63c5530c7696bf6bb0068cbb47e16f95fd89e6; evidence
  301d11830dd0b51626b887743260bb83b8f1623f). Transcribe at item 0 of 12au-CLOSE by
  transcribe_ruling.py, in the block after R902's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12au-FL7 final report, quoted; wrapped lines joined):
    "Commit: fe63c5530c7696bf6bb0068cbb47e16f95fd89e6, ledger 89f6f91349adc98e992e90455be0dcb46e8213bc (no foreign rows).";
    "Summary: "3827 passed, 17 deselected, 1 xfailed, 2 warnings in 1161.35s"; exit 0.";
    "Ids: 0 / 0; the id file is byte-equal to the reference.";
    "Wall time: 1,163.47 s, inside 1022–1248 s (X2 held).";
    "Hold: not needed.";
    "scope: 53 units overlapped the gate, 0 of them begun before it; run time inside the window, summed 433.1 s, longest 23.6 s, median 9.5 s; wall covered by at least one 311.1 s; CPU in the journal 429.3 s over 53 units; distinct names 53";
    "scopes: first at +221 s, last at +1138 s from launch; start gaps median 9.7 s";
    "the scopes: up to five at once, none running at the launch or at the exit; the journal's text of none of the units names pytest or an encode; what the scopes ran is not shown by the journal";
    "host CPU split between the reads: user 5.5%, nice 0.0%, system 1.7%, idle 89.3%, iowait 3.4%, irq 0.0%, softirq 0.0%, steal 0.0%; busy 1.44 of 20 cores on average";
    "read 1: not present; read 2: not present";
    "Commit: 301d11830dd0b51626b887743260bb83b8f1623f, ledger 3f65850f2e07c8fd29f60b08bb1bfdf80af73d01 (no foreign rows).";
    "The script still takes all three; --name is a deprecated alias of --review. What the entry lacks is --review and the newer flags."
  READ (the architect's clone at origin main 301d11830dd0b51626b887743260bb83b8f1623f): its
    parent fe63c5530c7696bf6bb0068cbb47e16f95fd89e6, whose parent is
    3f0000719580352613d2cdc934d288fd441e4306, a straight chain; the plan's sha256
    d190d54d437053f49a8d31b279aaff69a6c52c741df7f122b0adca7a080caa89, 4921874 bytes, 30838
    lines, last line "The decision log in this file ends at R902.", 84 of its lines
    holding the closing mark; 12au_FL7/brief_12au_FL7.md and 12au_FL7/r902.txt
    byte-identical to the architect's copies; 12au_FL7/gate_12au_fl7/gate_wall.txt
    reading "wall: 1163.473886497 s"; in scripts/run_pipeline.py the argument
    "--review", "--name" with the help text "--name is a deprecated alias.", and the
    arguments "--spec" and "--skip-to".
  READ (the PI's messages of this architect session): his words quoted in STATUS.

R903(a) — The 12au-FL7 final report is accepted as committed: the fast-forward of main to
  3f00007; item 0 fe63c55 (Block 300; eight row notes; two retention-ledger rows;
  r902.txt; the brief file), ledger 89f6f91; the evidence 301d118 (the hold snapshot;
  the read of what ran beside the gate; the gate; twenty-two files, none held out),
  ledger 3f65850. HK-12C, INT-m12-5, INT-p12-1 and INT-ad12-3 are CLOSED at fe63c55. Its
  finding 1 is taken up in (c). Its departures 1 to 3 are accepted; on 2, the program
  that measured the other units' run times and its raw reads stay in scratch, and its
  section of the committed file is a reading the launcher's change is to build from; on
  3, "another lane's" in the evidence commit's message is read as "other lanes'".
R903(b) — The gate, the PI's ruling, in his words quoted in STATUS. As put, each on one
  line:
  ----- BEGIN the two options and the recommendation as put -----
  - **A. Confounded.** The gate stays in the series as a valid pass and stays out of the mean that sets the band. The band for the next session becomes 1029–1256 s, from the four clean gates before it.
  - **B. Clean.** It enters the mean, and the band becomes 1034–1262 s. This risks letting an unknown load shift the reference upward; this is the slowest of the recent clean gates.
  I recommend A. *Confidence: moderately high.* The correctness result is unaffected either way; only the timing reference is at stake, and the cautious choice costs nothing. I would rule this gate only, and leave the wider wording question for the launcher change, where it is already listed.
  ----- END the two options and the recommendation as put -----
  In it "I" is the architect. What is ruled: the 12au-FL7 gate, 1163.47 s, is a standard
  gate, green at the required counts, and enters this host state's series, its
  nineteenth, as confounded: a series of fifty-three short units of other lanes ran
  inside its window, from 221 s after its launch to about 12 s before its exit, and
  what they ran is not known. It stays out of the mean. R864(a)'s lines and R893(b) do
  not settle such a series, so the decision was the PI's; it is ruled for this gate
  only, and whether R864(a) is to name a series inside a gate's window stays with the
  launcher's change (R887(e), R893(d)). The durations reference stays
  12au_open/gate_12au_open/durations_12au_open.txt, the file of the last gate that
  entered with nothing beside it (R892(c), R900(b)). The series has nineteen members,
  eight confounded. The band for the next session is the closeout's to compute and the
  wrap ruling's to record; the two figures in the options are the architect's, from
  two-place values.
R903(c) — One error of the architect's, the third of session 12au: the HK-ARCH note
  R902(c) ordered, written by the architect, says the modules.md entry for
  run_pipeline.py "lists flags the script no longer takes"; the script takes all three
  (finding 1). The note stands as written (R102), and a dated note correcting it is
  appended to HK-ARCH's row at the item 0 of the closeout, in the text the brief
  carries. The row stays OPEN.
R903(d) — Session 12au closes by the brief below, the closeout made by the script
  (R885(c)) with the recount, the second fast package being closed in it (R883(b),
  clause 7). The count for session 12au: no stop; three errors of the architect's
  (R900(d), R902(a) and (c)); two gates, one entered with nothing beside it (R900(b))
  and one confounded ((b)); one fast package merged, four rows CLOSED. This ruling
  states no standing rule and changes none.
===== END r903.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12au-CLOSE] — close session 12au and, with it, the second fast
  package, the closeout made by SL1's script (R885(c)). Item 0 (R903 as Block 301; one
  correcting note on HK-ARCH; this brief committed as pasted); sl1_check.py once at the
  pinned bytes; then the closeout commit: 12au_close/, the recount at the package's
  close, the band, the closure and the 12av expected-values block; the lane line
  drafted, not applied. STOP for the architect; the wrap ruling follows the report.
PURPOSE: Record session 12au, the second with a fast package and the first whose package
  carried tests, and count the pre-tag list after it. Operational: two docs commits, git,
  reads. No engine, test, script, spec, codebook, tools or rules-file change. No gate, no
  pytest run, no model call, no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12au-OPEN to 12au-FL7, continuing. If this block as pasted
  does not end with the line STOP-12AU-CLOSE, it arrived cut off: write nothing and say
  so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one note appended at the end of HK-ARCH's
  row and Block 301 appended by the tool, at item 0; one run of lines put in above the
  line "## Decision log" at step 2; nothing else); 12au_FL7/r903.txt (new); a new
  directory 12au_CLOSE/ (brief_12au_CLOSE.md); a new directory 12au_close/;
  ~/scratch/12au-close/ (new, with one clone in it); the claude-config ledger (one commit
  per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12au's names in
  place of 12ar's; and the branches fast/12at-wb1 and fast/12au-ta1, here and on origin;
  and data/, the four empty directories of INT-ad12-3's note among it.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/,
  and a tool is named by its file name under docs/session-reports/tools/. ~/scratch names
  are written whole. Every repository script is run with .venv/bin/python (R656(d)), and
  the script and every check with both provider key names removed from the environment
  (R896(c)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)).

FORM (R784(g)(iv)): three files, each read whole before anything is composed, and the
  report says so before step 0.
  The closeout's form is 12ar_CLOSE/brief_12ar_CLOSE.md (sha256
  fe55e1d276669808a771e09f525cf8c0ded0e9c6be4a7325ecd3fb72df2092e6), its Section 2, and
  through it its own forms. The nearest brief written by that form with a recount is
  12at_CLOSE/brief_12at_CLOSE.md (sha256
  d4dd4b21f69d3ee3e4589e0164b306dcf2b99d6cb9b5ce8413f6fd9c55cc8625), and its worked
  example is the 12at closeout (874287e7b085e06a893a725145422dc4fdb9bc03, 12at_close/),
  with the plan's paragraph that begins "Session 12at closed" and the block after it.
  Steps 0, 1S and 2a to 2h are the form's steps of the same names with 12au's sources:
  where it says 12ar read 12au, where it says 12aq read 12at, where it says 12as read
  12av, and its R5 stands as it is. Step 1 is written here in full.
  The recount's form is 12ap_CLOSE/brief_12ap_CLOSE.md (sha256
  ea63d97c4896748b4f3b0c75a1e6201ded0ded04a567d3ef283303a8a9763d07), its D7, E2 and 2c,
  with 12at_close/recount_12at_close.py, recount_12at_close.json and r510_12at.txt as the
  worked example.
  Where this brief and a form differ this brief governs; a form's step with no 12au
  source is reported as not done, with its reason. Where either disagrees with a tool or
  the record, the tool and the record govern and the difference is a finding (R732(a)).
  Read from the rules file before step 0, whole: R883(b), R885(c), R890(b), R890(c),
  R869(b), R864(a), R510, R664(b) and R812(a).
  The deltas from the closeout's form:
  D1. Item 0: one block, R903 from Section 1 in the model form, and one dated note on
      HK-ARCH's row (1b). No dated line: R903(a) accepts the 12au-FL7 report. No
      standing rule and no rules file.
  D2. Units: no fix unit landed; P1's fix units 41, done 41; P1 closed. The engine tree
      changed by the second fast package, merged at
      3f0000719580352613d2cdc934d288fd441e4306 (R902(b)): on the five engine paths, two
      analysis scripts retired, four test files changed and three test files added;
      beside them docs/architecture/modules.md and the two files of docs/inventory/. No
      working line under engine/, scripts/ or review_specs/ changed.
  D3. Rows: four CLOSED at fe63c5530c7696bf6bb0068cbb47e16f95fd89e6, HK-12C, INT-m12-5,
      INT-p12-1 and INT-ad12-3 (R902(b)); C38, B12, INT-m12-3 and HK-ARCH noted there and
      OPEN (R901(d), R902(c)), HK-ARCH noted again at this item 0 (R903(c)); two rows
      added to the retention ledger there. C38 moved to the slow lane by R901(d). No row
      opened.
  D4. No stop in 12au. Three errors of the architect's (R900(d), R902(a), R903(c)).
  D5. The reference gate for counts and ids is FL7's: collected_ids_12au_close.txt is a
      copy of 12au_FL7/gate_12au_fl7/collected_ids.txt, cmp equal, set against
      12at_close/collected_ids_12at_close.txt in ids_vs_12at_close.txt, EXPECTED only-gate
      5 and only-ref 6, the five ids the package's three new test files add and the six
      that retired with the two scripts, each listed. The durations the next gate is set
      against are the 12au-OPEN gate's, the last that entered with nothing beside it
      (R892(c), R900(b), R903(b)): durations_12au_open.txt is a copy of
      12au_open/gate_12au_open/durations_12au_open.txt, cmp equal. It lacks the five new
      tests and holds the six retired ones, and the expected-values block says so.
  D6. The band (R864(a)): the series on this host state is nineteen, the seventeen of
      12at_close/band_computation.txt, then 1144.65 (12au-OPEN), entered with nothing
      beside it by R900(b), then 1163.47 (12au-FL7), confounded by R903(b). Eight are
      confounded. The four inputs are the last four that entered with nothing beside
      them: 1142.38 (R863(c)), 1130.74 (R876(a)), 1152.90 (R898(b)) and 1144.65
      (R900(b)), each from its gate_wall.txt at full precision. The line the next script
      reads is followed in its parentheses by the words between the markers, without
      the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12av, computed under R864(a); the wrap ruling records it; the band in force for 12au was 1022–1248 s (R899(b))
      ----- END the band line's parentheses -----
      FL5's suite on the branch, 1209.55 s, is listed beside the series as a reading and
      is not a member of it.
  D7. The recount is made (R883(b), clause 7; R510), as the recount's form has it: a new
      script, 12au_close/recount_12au_close.py, its chain in recount_12at_close.py's
      form, its baseline that script on its own seventeen plans reproducing
      12at_close/recount_12at_close.json byte for byte (sha256
      9630e6a061e125784b2c15aa7c14bec63acbf683daa200a435e056bccf577b0e); its delta R902: a
      row whose line carries the closing mark at the item-0 commit of 12au-FL7 leaves the
      count. r510_12au.txt in r510_12at.txt's form: the six-cell INT- rows at
      874287e7b085e06a893a725145422dc4fdb9bc03 and at this closeout's item-0 commit; and
      the rows out and in at the second fast package's close, the out-set computed
      twice, by the script and independently from the plan's marks, and the two equal.
      It runs in a fresh clone under ~/scratch/12au-close/, named recount_clone, because
      each script of the chain writes its own JSON beside itself. A rows-in other than
      0, or two out-sets that differ = STOP before the closeout commit. The rows left by
      lane are given twice, each a reading: as the lane list of record has them, less
      the rows out; and with C38 counted slow (R901(d)). The lane list is not edited.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S read.
  D9. The script's printed lines and their classing are committed in 12au_close/ as
      sl1_printed_12au_close.txt and sl1_explained_12au_close.txt.
  D10. A new expected-nightly file, 12au_close/expected_nightly_20261223.md, in the form
      of 12at_close/expected_nightly_20261222.md, from FL7's gate: it governs a nightly
      on the engine tree of this closeout's HEAD. The engine tree changed at 3f00007, so
      12at_close/'s file no longer governs a nightly that runs after the merge.
  D11. The diff files, with 874287e, the 12at closeout, as the session's base:
      diff_engine_since_874287e.txt, the two longer diffs from the same bases as
      12at_close/'s, and diff_tools_since_874287e.txt. EXPECTED: the engine diff names
      the nine files of D2 on the five engine paths and ends
      "9 files changed, 224 insertions(+), 305 deletions(-)"; the tools diff is its header
      alone.
  D12. The held files: the thirteen of 12at_close/held_files_close.txt and the twelve
      listed beside them, each found where it lies. No file was held out in 12au.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only: the scratch copy is
      ~/scratch/12au-close/rehearsal/12au_close/, its stand-in a byte copy of
      12at_close/lane_line_12at_r899.txt, its printed lines
      12au_close/sl1_rehearsal_12au_close.txt.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle; a file whose hit
      token the record already holds is kept (R898(a)).
  D15. The closure and the block (the form's 2g), in the 12at block's element order with
      12au's content, each figure from a committed file or a command's output. The
      closure line: closed on the closeout commit's UTC date; opened 2026-12-22 on
      874287e, the 12at closeout, by the 12au-OPEN brief, with its opening gate. The
      briefs in order, each with its ruling and its file's sha256: 12au-OPEN (R899,
      Block 297), 12au-TAREAD (R900, Block 298), 12au-TA1 (R901, Block 299), 12au-FL7
      (R902, Block 300), 12au-CLOSE (R903, Block 301). The package paragraph: the second
      fast package, four rows with a test first, on the branch fast/12au-ta1, ten
      commits, its package read (12au_TAREAD/), its program check, suite and review
      (12au_TA1/), merged by fast-forward at 3f00007; the time the package's session
      took, from its report as 12au_TA1/ records it or said to be unrecorded; the rows
      out and in by the recount; the three rows the read left out (R901(d)); the two
      scripts retired, with the retention ledger's two rows. Two gates: 12au-OPEN's, its
      row's concurrent-jobs cell "nothing beside it (R900(b))"; and FL7's, its cell
      "confounded (R903(b)): fifty-three short units of other lanes inside its window".
      The rulings paragraph: the full checker not built (R900(c)); Class 1 rows admitted
      to the fast lane under three controls (R902(d)), the clause to join the rules
      list at the item 0 of the first brief of a package that holds one. The lanes
      paragraph: two fast packages have run; by the recount, the rows left by lane, as
      D7 gives them. Carried forward: HK-ARCH's and A-5's remainders and the wording
      findings of both packages, for the next wording package's read (R897, R902(c),
      R903(c)); C38 with P6's migration session; B12 until its owner is read;
      INT-m12-3 with a slow-lane session that runs the live tier; the four empty
      directories under data/ and HK-ROOTDB, each removal a step of its own with the
      PI's ruling; the read of a first, small package that holds Class 1 rows
      (R902(e)); the launcher's snapshots, first on the tools list, with 12au-FL7's read
      and its unit-run-time section as the form to build from; whether R864(a) is to
      name J's kind of job, a series of batch jobs of another lane, or a series inside
      a gate's window, for the PI with that change (R903(b)); a package's inventory
      regeneration to ride in the commit that causes it (R902(a)); and the items the
      12at closure carried that 12au did not touch. Its last line:
      "**Session 12au closed.** Next: session 12av, fresh."
      Then the block, its first line
      "Expected values at session-12av open, as at this closeout (<the commit's UTC date>):",
      in the form of the block the 12at closeout wrote, with 12au_close/'s files: HEAD
      the 12au closeout commit; the decision log ending at R903, the wrap ruling at the
      next item 0; the script run with --close-dir
      docs/session-reports/session-12/12au_close at R890(b)'s two pinned hashes; the
      engine tree 3f00007's on the five engine paths; the gate's counts and ids from
      FL7's gate, its wall time against the band 2d computes, its durations against
      12au_close/durations_12au_open.txt as D5 says; the nightlies per
      12au_close/expected_nightly_20261223.md; the pre-tag list as the recount leaves
      it; the other bullets as that block has them. Its Scratch bullet begins
      "- **Scratch:**" and names in backticks exactly three clones,
      `12aq-close/recount_clone`, `12at-close/recount_clone` and
      `12au-close/recount_clone`; the 12au scratch directories are named there with a
      trailing slash and no backticks. Then "12av's first items, in this order":
      12av-OPEN, by the script; then the read of the first package that holds Class 1
      rows.
  D16. The lane line (the form's 2f), ~/scratch/12au-close/lane_line_12au.txt, in the
      form of 12at_close/lane_line_12at_r899.txt, its "+" lines' content the closure's:
      the closeout commit and its parent; the plan's sha256, bytes and lines; the log
      ending at R903; the second fast package merged, four rows CLOSED, the rows left by
      the recount; no working line of engine/, scripts/ or review_specs/ changed; two
      gates, 1144.65 s with nothing beside it and 1163.47 s confounded; the series
      nineteen, eight confounded; the band for 12av; no stop and three errors of the
      architect's; fix units 41, done 41; P1 closed; pins unchanged; Class 1 rows
      admitted to the fast lane (R902(d)); the held files in no backup;
      `12au_close/expected_nightly_20261223.md` governs the nightlies while the engine
      tree is `3f00007`'s; next, 12av-OPEN. Not applied.

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-22
  12:51 America/Los_Angeles (UTC-08:00), which is 20:51 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 75 minutes before
  one opens: STOP, write nothing. At step 0, if the repository's logs/ holds a nightly
  log dated 2026-12-23 or later: STOP, write nothing, and say so; that nightly ran on
  the merged tree, which no expected file yet governs, and the architect reissues this
  brief with it predicted. Within 15 minutes of an opening no commit is made: hold with
  the work on disk and report. Every date and opening is read from date -u. The block's
  transcribed date and the note's date are the item-0 commit's UTC date; the block's
  made date is the ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 301d11830dd0b51626b887743260bb83b8f1623f):
    R1. Its parent fe63c5530c7696bf6bb0068cbb47e16f95fd89e6. The plan: sha256
        d190d54d437053f49a8d31b279aaff69a6c52c741df7f122b0adca7a080caa89, 4921874 bytes,
        30838 lines, last line "The decision log in this file ends at R902.", last block
        300; 84 of its lines hold "**CLOSED**". One line begins "| HK-ARCH |" and has
        more than two cells; it ends " |" and does not hold "**CLOSED**".
    R2. The architect's dry run of item 0 on a copy, the date 2026-12-22 and the brief
        file a stand-in, 1b's note applied by the architect's own program: one line of
        the plan changed in place; the append printed "appended Block 301 (R903): +87"
        and --check-plan
        "Block 301 (R903): byte-identical True; generated 10906 B, plan 10906 B"; the plan
        then had 30925 lines and 4933227 bytes, the whole file with its line ends, sha256
        3b297cfe0039c153b51bb0a4fd40d7c8752330f20679a7d6ef554e61a96581ac (it holds the
        date); git diff --numstat read 88 and 1; 84 lines held "**CLOSED**" at both
        ends. Every term of 1e was run on it through checklib.py at the pinned bytes
        and held, (iv) aside, O3 over 103 files; O1's, O4's and O5's controls did not
        hold, as planted. NOT RUN: (iv) and its control.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run, with --close-dir 12at_close and 1S's
        values, and repo_state alone. Together they printed: sixteen READING lines in
        regeneration, the first between the markers and fifteen that begin
        "READING regeneration | was Named by:" and only append ids of rulings after
        R891; three DIFF lines in diffs, one for each of the bases b546453, 977c499 and
        f4a5586, because the engine paths changed at 3f00007; and one DIFF line in
        repo_state that begins as the second pair of markers has it, for the same
        reason. The three diffs lines, each with its line end, were 1709, 4568 and 9932
        bytes, sha256 3027c9b0d608f83908a9df80b0c123453ffdf486495ca6076b3fc1f5c4274305,
        fea4fffb53ecfc00840c7bef12b6881e60279cfc69cfc242b32214e75460b62e and
        18c439208988a186d3ceaaa48ed2dacae799fef6f92c6c2dbf0a081a37093c1e. The other
        checks read the box, and the architect did not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2270 clauses in the log.
        ----- END the predicted Selection line -----
        ----- BEGIN the start of the predicted repo_state line -----
        DIFF repo_state | expected engine tree diff from the close's HEAD cd7ef82 '' | source 12at_close/diff_engine_since_*.txt header | found
        ----- END the start of the predicted repo_state line -----
    R4. 12at_close/ holds 31 files; there is no 12au_CLOSE/ and no 12au_close/. The gate
        walls: 12au_open/gate_12au_open/gate_wall.txt reads "wall: 1144.653211972 s",
        12au_FL7/gate_12au_fl7/gate_wall.txt "wall: 1163.473886497 s" and
        12au_TA1/suite_12au_ta1/gate_wall.txt "wall: 1209.554753255 s".
        12at_close/recount_12at_close.py is
        fb907b9ea3576ad5fa737d9a12665970bd4b2147687d0052e03557b9b18c0397. git diff --stat
        between 874287e and HEAD on the five engine paths ends
        "9 files changed, 224 insertions(+), 305 deletions(-)", and on
        docs/session-reports/tools it is empty.
    R5. The architect ran 12at_close/recount_12at_close.py on its seventeen plans in a
        scratch clone, where it reproduced its JSON; and then its counting lines, its
        own expectation left out, with the plan at fe63c55 in place of the
        seventeenth. They gave: rows out since the 12ap baseline 23, the nineteen of
        12at_close/r510_12at.txt and HK-12C, INT-ad12-3, INT-m12-5 and INT-p12-1, each of
        the four Class 3 in P7; rows left 203, by class 69 / 33 / 101; P7 left with 98;
        rows in 0. X3 rests on this.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 301d11830dd0b51626b887743260bb83b8f1623f on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree;
        the plan at R1's values; the rules files and the tools at R890(b)'s and the
        12au-OPEN brief's R2 values; the three form files at FORM's hashes.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 3f65850f2e07c8fd29f60b08bb1bfdf80af73d01 is
        HEAD or an ancestor of it, each commit after it classed by lane.
    B3. The needle list is present and holds at least one line.
    B4. HK-ARCH's row is as R1 has it.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each beside the box's; the three hashes of R3 are a
        reading, the box's git deciding the lines' exact text.
    X2. The band, from two-place figures, the full precision governing: mean 1142.67;
        x0.9 1028.402; x1.1 1256.935; inward 1029–1256 s. The reading beside it, the last
        four standard gates of every kind, 1207.10, 1152.90, 1144.65 and 1163.47: inward
        1051–1283 s.
    X3. The recount, as R5 measured it: rows in 0; rows out at this package's close
        four, HK-12C, INT-m12-5, INT-p12-1 and INT-ad12-3, all Class 3 in P7; 207 less
        four leaves 203, by class 69 / 33 / 101, P7 holding 98; the six-cell INT- rows
        218 at both commits; the plan's last dated fix-unit line 41 / 41. By lane, a
        reading: 133 SLOW and 70 FAST as the lane list has them; 134 and 69 with C38
        counted slow.
    X4. D5's 5 and 6; D11's two expected results; retention 23 MATCH and 0 MISMATCH;
        dbchecks_close.txt, pin_tuples_close.json and codebook_spec_sha256.txt
        byte-identical to 12at_close/'s.
    X5. The rehearsal prints its summary line alone, with 17 checks run, and exits 0.
    X6. The script reads the 2026-12-22 health run and nightly, the nightly against
        12at_close/expected_nightly_20261222.md, and prints nothing for either: that
        nightly ran before the merge.

CONTRACT (steps, in order; evidence under ~/scratch/12au-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; the nightly logs' dates against
    TIMING; pwd and the branch; git fetch in both repositories; B1 to B4; 12au_CLOSE/,
    12au_close/ and ~/scratch/12au-close/ absent, the last then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12au_FL7/r903.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. The note on HK-ARCH (R903(c)), appended by a program kept in scratch at the end
        of the last cell of the row B4 found, a single space before it and the row's
        closing " |" after it; it holds no "|" (R656(b)); <date> is the commit's UTC
        date. Its text is read from the brief file of 1d, which is written first. The
        note is between the markers, without the eight leading spaces, on one line:
        ----- BEGIN the correcting note of HK-ARCH -----
        *Note <date> (12au-CLOSE item 0, R903(c)):* a correction to this row's note of 12au-FL7 item 0: `scripts/run_pipeline.py` still takes all three flags the `modules.md` entry lists, `--name` being a deprecated alias of `--review`; what the entry lacks is `--review` and the flags added since. The words "lists flags the script no longer takes" in that note are wrong and stand as written (R102). The row stays OPEN. Class and package unchanged.
        ----- END the correcting note of HK-ARCH -----
        The plan as it stands after the note is copied to
        ~/scratch/12au-close/plan_after_note.md and hashed.
    1c. ~/scratch/12au-close/block301.json: tag R903; transcribed = the commit's UTC
        date; item "item 0 of the 12au-CLOSE brief"; made_by PI; made_date 2026-12-22;
        session 12au; sentence form model, followed "12au-CLOSE brief"; prev_ends R902;
        and the three values between the markers, each without the eight leading spaces:
        ----- BEGIN 301 beside -----
        the note it orders, r903.txt and the brief file
        ----- END 301 beside -----
        ----- BEGIN 301 report -----
        the PI's words "A. Confounded." and the 12au-FL7 final report (item 0 `fe63c5530c7696bf6bb0068cbb47e16f95fd89e6`; evidence `301d11830dd0b51626b887743260bb83b8f1623f`)
        ----- END 301 report -----
        ----- BEGIN 301 report_short -----
        the PI's words "A. Confounded." and the 12au-FL7 final report (item 0 fe63c55; evidence 301d118)
        ----- END 301 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    1d. 12au_CLOSE/brief_12au_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AU-CLOSE line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1e. The item-0 check, from the library where an operation applies (R890(c)).
        (i) O1: the staged set is exactly three: M the plan; A 12au_FL7/r903.txt; A
            12au_CLOSE/brief_12au_CLOSE.md. O2: nothing else, ignored files not examined.
        (ii) The note, by hand: between HEAD's plan and plan_after_note.md exactly one
            line differs in place, none is added or removed, and the old line less its
            closing " |" is the start of the new line, what follows being a space, 1b's
            note and " |" (R664(b)). O4's append: plan_after_note.md is the start of the
            staged plan. O5, between HEAD's plan and the staged plan: lines beginning
            "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; six-cell rows whose first cell begins "INT-" by none. By hand: the new
            block line is for 301 and R903; the last line is
            "The decision log in this file ends at R903."; --check-plan prints
            "byte-identical True" and exits 0; the lines that hold "**CLOSED**" are 84
            at both ends; r903.txt has Section 1's sha256 and the brief file 1d's; the
            numstat is read into the evidence (R772(c)).
        (iii) O3, by files: the three rules files, every tool, and every file 12at_close/,
            12au_TA1/ and 12au_FL7/ hold at HEAD, the list from git ls-tree at HEAD, have
            HEAD's blob ids.
        (iv) O8, the whole-components rule, with B3's needle list and no other needle,
            over what item 0 adds. A hit whose whole token the record does not hold =
            STOP.
        (v) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given plan_after_note.md with one byte changed does not hold; O5
            for "**Block " given a declared change of two does not hold; a copy of
            plan_after_note.md with the note moved to the middle of its line fails (ii);
            (iv)'s read with one needle's own text planted reports a hit. One that does
            not fail = UNPROVEN = STOP.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on cd7ef8298a93e4718b0b90cf9ef7e808321042b3's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)); the plan is put back to HEAD's bytes by git
        and proved equal, the work kept in scratch.

  STEP 1S — The script, once: the run of record (R883(b), R885(c), R890(b)). As the
    form's 1Sa to 1Sd, with: --close-dir docs/session-reports/session-12/12at_close; the
    values file ~/scratch/12au-close/sl1_values_12au_close.json, its expected_head the 1f
    commit's full hash, its expected_parent 301d11830dd0b51626b887743260bb83b8f1623f, its
    ruling path docs/session-reports/session-12/12au_FL7/r903.txt with Section 1's
    sha256, its block number 301 with block301.json's object, its band low 1022, high
    1248, source "R899(b)", its exceptions an empty list; the record
    ~/scratch/12au-close/sl1_record_12au_close.txt; stdout to
    ~/scratch/12au-close/sl1_printed_12au_close.txt. The form's P1 to P8 do not apply.
    Predicted here, each to be measured:
    P1. READING lines in regeneration: R3's Selection line, and "Named by" lines that
        only append ids of rulings after R891; R3 counts fifteen, a reading.
    P2. Three DIFF lines in diffs, one each for the bases b546453, 977c499 and f4a5586,
        and no other line in diffs: the engine paths changed at 3f00007. X1's hashes.
    P3. One DIFF line in repo_state that begins as R3's second markers have it, its
        found text the --stat of the nine files of D2, and no other DIFF line in
        repo_state.
    P4. One READING line in temp_root: the listing has moved since 12at_close/'s read.
    P5. READING lines of the kinds the 12au-OPEN brief's P2, P4 and P5 name
        (claude_config, the NV_ERR count, a resident model of another lane), each only
        if it has moved.
    P6. The SUMMARY line with four differences; exit status 1.
    Every printed line is classed in ~/scratch/12au-close/sl1_explained_12au_close.txt.
    STOP before step 2 on any of these: a DIFF line that P2 and P3 do not name, a
    nightly's or a health run's among them; fewer than those four; an EXCUSED line; a
    READING line of a kind P1, P4 and P5 do not name; a REFUSED line; exit status 0, 2
    or 3. Item 0 stands and is reported. Among the leftovers the script lists, a claude
    process that is not this session's is reported with its pid, start time and state,
    and whether it is this lane's; it is not signalled.

  STEP 2 — The closeout commit, as the form's 2a to 2h with D2 to D16, its files under
    12au_close/ in 12at_close/'s counterpart names and forms, with the recount's files of
    D7, D5's durations file and D10's new file beside them; r899.txt and
    lane_line_12at_r899.txt have no counterpart at this commit. In 2h: O3's files are the
    three rules files, every tool, and every file 12at_close/, 12au_FL7/ and 12au_CLOSE/
    hold at the item-0 commit; O5's kinds are lines beginning "Session 12au closed " by
    one, "Expected values at session-12av open" by one and "- **Scratch:**" by one, with
    "**Block ", "*Dated ", "The decision log in this file ends at R" and the six-cell
    "INT-" rows by none; the last line is still
    "The decision log in this file ends at R903."; --check-plan for Block 301 prints
    "byte-identical True"; the commit's message is in
    874287e7b085e06a893a725145422dc4fdb9bc03's form. The plan's insertion is made by a
    program that is first run on a scratch copy and its result compared by line count
    with HEAD's plan plus the run. A band input that no ruling entered as clean, or D7's
    stop = STOP before the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the three paths that passed 1e in one chain, its five
      controls having failed as planted; r903.txt at the architect's hash; the one note
      on HK-ARCH; pushed, level, its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; the recount made, its two out-sets equal;
      12au_close/ holding a file of every kind the form's R5 names but the lane-line
      file; the band as D6; the rehearsal at exit 0, or corrected once and then at exit
      0; 2h's check passed in one chain, its controls having failed as planted; pushed,
      level, fingerprint IDENTICAL, its ledger row committed.
  G4. The lane line drafted, pasted whole in the report, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12av; any row or note but 1b's; any
  edit to the lane list; any rules file, R902(d)'s entry among them; any tool; deleting
  a branch; removing anything under data/; any gate or pytest run; any model call; a
  second run of record of the script.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12au-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No git
  command is run inside a kept clone but the recount's own in recount_clone (R822(e)).
  The rehearsal, 1b's program in scratch and the claude-process line of 1S are this
  closeout's only.

FINAL REPORT FORMAT: as the form's, with 12au's names: plain sentences first; that the
  three form files were read whole; step 0's lines; item 0, with the note beside its
  row's line; 1S with every printed line classed and each prediction not printed, and
  X6; 2a to 2e with their figures and X2 to X4 each as held or not; the recount's rows
  out by id, the counts by class and by package, and the rows left by lane, both ways;
  the band with its four inputs and the reading beside it; the rehearsal; 2h's check
  lines by operation and by hand, its scan's candidates and the controls; the closeout
  commit's hash and parent, its staged names, the plan's final sha256, bytes and lines,
  its ledger commit, the fingerprint line; this session's own process id and its start
  time, and 1S's claude-process line; the lane line pasted whole with its sha256, bytes
  and lines. Then findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false, or TIMING's stop = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an
  unproven control at 1e = STOP before the item-0 commit, the plan put back. A
  pinned-hash mismatch or anything on 1S's stop list = STOP before step 2; item 0
  stands. The band's or the recount's stop condition, the rehearsal's stop condition as
  the form states it, or a check that fails, crashes or has an unproven control at 2h =
  STOP before the closeout commit; item 0 stands and the work is kept on disk. X1 to X6
  are reported and the run continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the wrap
  ruling in this session.
  STOP-12AU-CLOSE

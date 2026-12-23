CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R910; not in the decision log)
================================================================================

R910 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 308.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r910.txt. The lines between them, exclusive of
those two, are the byte content of r910.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r910.txt: sha256
5ad207c7b23aadca4b44f14050002b8bf2e1eb82302b31fb49ab895579e9021a, 5530 bytes with its
line ends, 74 lines, one trailing newline. The ruling holds marker lines of its own
inside R910(b) and R910(c), each beginning with two spaces and five hyphens; they are
lines of the file, and neither of this section's two marker lines is the start of one of
them.

===== BEGIN r910.txt =====
RULING [evidence-engine 12av-R910] — the 12av-FL7-R1 report accepted, the third fast
  package closed on its gate; the PI's two rulings on the findings R908(d) names: one
  row opened, INT-av12-1, and no row for the other; the session is closed by the script,
  with the recount
STATUS: PI ruling, 2026-12-23 UTC, session 12av, on architect recommendation, on the PI's
  words "1 A 2 A" and the 12av-FL7-R1 final report (item 0
  6a2fafc132dfa2695643910c8b9db58648af4bcf; evidence
  6f4fd06616abc97379a07593325eb9320e153418). Transcribe at item 0 of 12av-CLOSE by
  transcribe_ruling.py, in the block after R909's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-FL7-R1 final report, quoted; wrapped lines joined):
    "The gate's evidence is committed and pushed: 21 of its 22 files.";
    "The one held out is gate_12av_fl7/host_snapshot_after_gate.txt, by the second (corrected) read.";
    "The chain of parents holds all three pids, so the line was appended:";
    "ITEM0-CHECK PASS";
    "STEP3-CHECK PASS";
    "Last fingerprint: IDENTICAL — schema, every table, and the overall hash all match."
  READ (the architect's clone at origin main 6f4fd06616abc97379a07593325eb9320e153418): its
    parent 6a2fafc132dfa2695643910c8b9db58648af4bcf, whose parent is
    ad9da8f70d578fe6336076956a7c5e8c72626ba7, a straight chain; the plan's sha256
    9ff6263c92d7d5b450b4d75ab784280266d02cd1ec6ec8fcd15d066f8e5bd786, last line
    "The decision log in this file ends at R909."; 12av_FL7/ holding twenty-seven files,
    its brief_12av_FL7_R1.md byte-identical to the architect's copy and no
    host_snapshot_after_gate.txt among them; engine/parsers/pdf_parser.py, in whose
    parse_with_vision the lines "page_text = response.message.content" and
    "pages_md.append(f"<!-- Page {page_num + 1} -->\n{page_text}")" follow one another;
    no row of the plan's Step 2 that names that reading; one row, INT-j12-9's, that
    names _get_papers_to_check, and the note on INT-j12-8 that holds the second finding.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry.

R910(a) — The 12av-FL7-R1 final report is accepted as committed: item 0 6a2fafc (Block
  307; r909.txt; the brief file), ledger bfad57b; the evidence 6f4fd06 (the gate's
  files, twenty-one of twenty-two, with the dated correction on the read of what ran
  beside it), ledger 6d2993d. One file is held out by the corrected read and is not
  published (R835(b)): gate_12av_fl7/host_snapshot_after_gate.txt, sha256
  4532e422269089bdc8c1b7b6b1a42b4a8d0efe489f9249cbe751e2f183f5313c, 2378 bytes, 36
  lines; it stays where it lies in scratch and joins the held files. Its departures 1
  and 2 are accepted. Its finding 2 is a reading that joins the tools item on the
  launcher's snapshots (R908(c)). With FL7's gate accepted (R909(b)) and its evidence
  committed, the third fast package is closed: two rows CLOSED, INT-j12-9 and
  INT-i12-17.
R910(b) — A model reply with no content: the PI's ruling, in his words quoted in STATUS,
  on decision 1 as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Open a row: Class 1, conditional, in P4 (recommended).** This matches how its sibling INT-i12-17 was classed: a text-free page accepted as text, with a trigger not yet seen. It adds one row to the count.
  - **B. No row.** It stays as a line in the closed row's note, where nobody will pick it up.
  *Confidence: moderately high* on A. The class mirrors the sibling row; a later read of that row may lower it.
  ----- END decision 1 as put -----
  What is ruled: option A. One row is opened at item 0 of the brief below, INT-av12-1,
  Class 1, conditional, in P4, in a table of its own (R509, R541): parse_with_vision
  writes a page's model reply into the page text as it comes, so a reply with no
  content is written as the text "None" under its page marker and is text to the
  gate; the trigger, a reply with no content, was not established. Its text cells are
  the architect's, as the brief carries them. Its Phase A may lower the class. It is on
  no lane list; it is counted slow until a lane read sorts it, and that is the
  architect's call, not put to the PI.
R910(c) — One paper selected twice: the PI's ruling, in the same words, on decision 2 as
  put, each on one line:
  ----- BEGIN decision 2 as put -----
  - **A. No row; it stays in the note on INT-j12-8 (recommended).** That slow-lane row changes how those file records are written, which is what would make this more or less frequent, so the two are best fixed together.
  - **B. Open a row: Class 3, in P7.** It is tracked on its own, at the cost of one more row for a cosmetic fault.
  *Confidence: high* on A.
  ----- END decision 2 as put -----
  What is ruled: option A. No row is opened for it; INT-j12-8's note of 12av-FL7 item 0
  carries it, and no further note is written.
R910(d) — Session 12av is closed by the script, by the brief below (R885(c)), with the
  recount, a package having closed (R883(b), clause 7; R510): rows in one, INT-av12-1;
  rows out two, INT-j12-9 and INT-i12-17; the closeout computes the band for the next
  session under R864(a) and the wrap ruling records it. The count for session 12av: one
  stop, at the 12av-FL7 brief's step 3d, upheld (R909(a)); three errors of the
  architect's (R907(a), R909(c)); two gates, one entered with nothing beside it
  (R905(b)) and one confounded (R909(b)); four rulings of the PI's on a package.
===== END r910.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-CLOSE] — close session 12av and, with it, the third fast
  package, the closeout made by SL1's script (R885(c)). Item 0 (R910 as Block 308; one
  row opened, INT-av12-1, in a table of its own; this brief committed as pasted);
  sl1_check.py once at the pinned bytes; then the closeout commit: 12av_close/, the
  recount at the package's close, the band, the closure and the 12aw expected-values
  block; the lane line drafted, not applied. STOP for the architect; the wrap ruling
  follows the report.
PURPOSE: Record session 12av, the first whose fast package held Class 1 rows, and count
  the pre-tag list after it. Operational: two docs commits, git, reads. No engine, test,
  script, spec, codebook, tools or rules-file change. No gate, no pytest run, no model
  call, no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12av-FL7-R1, continuing. If this block as pasted does not
  end with the line STOP-12AV-CLOSE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one run of six lines put in before the
  heading "### Not engine defects — plan v50 wording" and Block 308 appended by the
  tool, at item 0; one run of lines put in above the line "## Decision log" at step 2;
  nothing else); 12av_FL7/r910.txt (new); a new directory 12av_CLOSE/
  (brief_12av_CLOSE.md); a new directory 12av_close/; ~/scratch/12av-close/ (new, with
  one clone in it); the claude-config ledger (one commit per evidence-engine commit);
  git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12av's names in
  place of 12ar's; and the branches fast/12at-wb1, fast/12au-ta1 and fast/12av-c1p1,
  here and on origin; and data/; and every file under ~/scratch/12av-fl7/, the held
  snapshot among them, which is hashed where it lies and not opened.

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
  12au_CLOSE/brief_12au_CLOSE.md (sha256
  c4f43b55d774f71cca1fc128e901e1aaadbbaba374371f91550cb120866618b0), and its worked
  example is the 12au closeout (9c7493099ad11d88649baf701d61a7fc00ac3204, 12au_close/),
  with the plan's paragraph that begins "Session 12au closed" and the block after it.
  Steps 0, 1S and 2a to 2h are the form's steps of the same names with 12av's sources:
  where it says 12ar read 12av, where it says 12aq read 12au, where it says 12as read
  12aw, and its R5 stands as it is. Step 1 is written here in full.
  The recount's form is 12ap_CLOSE/brief_12ap_CLOSE.md (sha256
  ea63d97c4896748b4f3b0c75a1e6201ded0ded04a567d3ef283303a8a9763d07), its D7, E2 and 2c,
  with 12au_close/recount_12au_close.py, recount_12au_close.json and r510_12au.txt as the
  worked example.
  Where this brief and a form differ this brief governs; a form's step with no 12av
  source is reported as not done, with its reason. Where either disagrees with a tool or
  the record, the tool and the record govern and the difference is a finding (R732(a)).
  Read from the rules file before step 0, whole: R883(b), R885(c), R890(b), R890(c),
  R869(b), R902(d), R864(a), R510, R541, R664(b) and R812(a).
  The deltas from the closeout's form:
  D1. Item 0: one block, R910 from Section 1 in the model form, and one row opened in
      a table of its own (1b). No dated line: R910(a) accepts the 12av-FL7-R1 report.
      No standing rule and no rules file.
  D2. Units: no fix unit landed; P1's fix units 41, done 41; P1 closed. The engine tree
      changed by the third fast package, merged at
      e5433d2ced2960353798668c12fd60347e4f3f15 (R908(b)): on the five engine paths, three
      engine files changed (engine/acquisition/pdf_quality_check.py,
      engine/parsers/parse_quality.py, engine/parsers/pdf_parser.py), two test files
      changed and one added; beside them the two files of docs/inventory/. The working
      lines changed lie in defs the reach program gives as not REACHED (12av_C1P1/).
  D3. Rows: two CLOSED at ad9da8f70d578fe6336076956a7c5e8c72626ba7, INT-j12-9 and
      INT-i12-17 (R908(b)); INT-j12-10, INT-j12-7, INT-j12-8 and INT-i12-77 noted there
      and OPEN (R906(b), R907(c), R908(b)); INT-j12-10, INT-j12-7 and INT-j12-8 moved to
      the slow lane (R906(b), R907(c)). One row opened at this item 0, INT-av12-1
      (R910(b)).
  D4. One stop in 12av, at the 12av-FL7 brief's step 3d, upheld (R909(a)). Three errors
      of the architect's (R907(a), R909(c)).
  D5. The reference gate for counts and ids is FL7's: collected_ids_12av_close.txt is a
      copy of 12av_FL7/gate_12av_fl7/collected_ids.txt, cmp equal, set against
      12au_close/collected_ids_12au_close.txt in ids_vs_12au_close.txt, EXPECTED only-gate
      7 and only-ref 0, the seven ids the package's three test files add, each listed.
      The durations the next gate is set against are the 12av-OPEN gate's, the last
      that entered with nothing beside it (R892(c), R905(b), R909(b)):
      durations_12av_open.txt is a copy of
      12av_open/gate_12av_open/durations_12av_open.txt, cmp equal. It lacks the seven
      new tests, and the expected-values block says so.
  D6. The band (R864(a)): the series on this host state is twenty-one, the nineteen of
      12au_close/band_computation.txt, then 1144.90 (12av-OPEN), entered with nothing
      beside it by R905(b), then 1284.23 (12av-FL7), confounded by R909(b). Nine are
      confounded. The four inputs are the last four that entered with nothing beside
      them: 1130.74 (R876(a)), 1152.90 (R898(b)), 1144.65 (R900(b)) and 1144.90
      (R905(b)), each from its gate_wall.txt at full precision. The line the next script
      reads is followed in its parentheses by the words between the markers, without
      the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12aw, computed under R864(a); the wrap ruling records it; the band in force for 12av was 1029–1256 s (R904(b))
      ----- END the band line's parentheses -----
      The two suites of the package on its branch, the first not run and the second
      1257.70 s (12av_C1P1/suite_12av_c1p1_r1/), are listed beside the series as
      readings and are not members of it.
  D7. The recount is made (R883(b), clause 7; R510), as the recount's form has it: a new
      script, 12av_close/recount_12av_close.py, its chain in recount_12au_close.py's
      form, its baseline that script on its own eighteen plans reproducing
      12au_close/recount_12au_close.json byte for byte (sha256
      85c79f4b1f13bce8c2adf1c7479b03b952922c4a56611d9a31d4c259e71a9a57); its delta, read
      from the plan at this closeout's item-0 commit, two things: a row the 12au recount
      left whose line carries the closing mark leaves the count (R908(b)); and a
      six-cell INT- row that the plan at fe63c5530c7696bf6bb0068cbb47e16f95fd89e6 does
      not hold enters it, with the class and the package its own cells give, section
      L's last table being the 12av one and holding that row alone (R910(b)).
      r510_12av.txt in r510_12au.txt's form: the six-cell INT- rows at
      9c7493099ad11d88649baf701d61a7fc00ac3204 and at this closeout's item-0 commit; and
      the rows out and in at the third fast package's close, the out-set computed
      twice, by the script and independently from the plan's marks, and the two equal.
      It runs in a fresh clone under ~/scratch/12av-close/, named recount_clone, because
      each script of the chain writes its own JSON beside itself. A rows-in other than
      the one row INT-av12-1, or two out-sets that differ = STOP before the closeout
      commit. The rows left by lane are given twice, each a reading: as the lane list
      of record has them, less the rows out, with INT-j12-7, INT-j12-8 and INT-j12-10
      counted slow (R906(b), R907(c)) and INT-av12-1 counted slow (R910(b)); and the
      same with C38 counted slow (R901(d)). The lane list is not edited.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S read.
  D9. The script's printed lines and their classing are committed in 12av_close/ as
      sl1_printed_12av_close.txt and sl1_explained_12av_close.txt.
  D10. A new expected-nightly file, 12av_close/expected_nightly_20261224.md, in the form
      of 12au_close/expected_nightly_20261223.md, from FL7's gate: it governs a nightly
      on the engine tree of this closeout's HEAD. The engine tree changed at e5433d2, so
      12au_close/'s file no longer governs a nightly that runs after the merge.
  D11. The diff files, with 9c74930, the 12au closeout, as the session's base:
      diff_engine_since_9c74930.txt, the two longer diffs from the same bases as
      12au_close/'s, and diff_tools_since_9c74930.txt. EXPECTED: the engine diff names
      the six files of D2 on the five engine paths and ends
      "6 files changed, 170 insertions(+), 6 deletions(-)"; the tools diff is its header
      alone.
  D12. The held files: the thirteen of 12au_close/held_files_close.txt and the twelve
      listed beside them, each found where it lies; and a fourteenth, held out in 12av
      (R910(a)): ~/scratch/12av-fl7/gate_12av_fl7/host_snapshot_after_gate.txt, sha256
      4532e422269089bdc8c1b7b6b1a42b4a8d0efe489f9249cbe751e2f183f5313c, 2378 bytes, 36
      lines, hashed where it lies and not opened.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only: the scratch copy is
      ~/scratch/12av-close/rehearsal/12av_close/, its stand-in a byte copy of
      12au_close/lane_line_12au_r904.txt, its printed lines
      12av_close/sl1_rehearsal_12av_close.txt.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle; a file whose hit
      token the record already holds is kept (R898(a)). Beside it, this brief's own
      term (R908(c)): every file 12av_close/ would hold that is a host read (the
      host-state file, the health and nightly reads, the Ollama reads, the temp-root
      listing) is read by the 12av-FL7-R1 brief's 3b, the two own roots being the
      repository's and ~/scratch/12av-close written out in full, with 3b's two
      controls; a file with a candidate that does not pass is not committed as it
      stands: it is reported by name, and the closeout commit waits for a ruling.
  D15. The closure and the block (the form's 2g), in the 12au block's element order with
      12av's content, each figure from a committed file or a command's output. The
      closure line: closed on the closeout commit's UTC date; opened 2026-12-23 on
      9c74930, the 12au closeout, by the 12av-OPEN brief, with its opening gate. The
      briefs in order, each with its ruling and its file's sha256: 12av-OPEN (R904,
      Block 302), 12av-C1READ (R905, Block 303), 12av-C1P1 (R906, Block 304),
      12av-C1P1-R1 (R907, written to disk on the branch and transcribed as Block 305
      at 12av-FL7's item 0), 12av-FL7 (R908, Block 306), 12av-FL7-R1 (R909, Block 307),
      12av-CLOSE (R910, Block 308). The package paragraph: the third fast package, the
      first that held Class 1 rows, on the branch fast/12av-c1p1, seventeen commits; its
      package read of five rows (12av_C1READ/); three rows worked, each with tests that
      failed first; all three taken off at the first review on an open reservations
      line, the brief's own fault (R907(a)); two put back unchanged, reviewed again in
      R907(b)'s form with no doubt stated, and run through the suite (12av_C1P1/);
      merged by fast-forward at e5433d2 after the PI read both diffs (R908(b)); the
      times the package's two runs took, from their reports as 12av_C1P1/ records them
      or said to be unrecorded; the rows out and in by the recount; INT-j12-7 and
      INT-j12-8 to the slow lane with INT-i12-77 (R906(b)), INT-j12-10 to the slow lane,
      R906(c)'s wording of its fix not carried forward (R907(c), (d)). Two gates:
      12av-OPEN's, its row's concurrent-jobs cell "nothing beside it (R905(b))"; and
      FL7's, its cell
      "confounded (R909(b)): test runs of other lanes beside it, a series of 164 scopes inside its window, chat requests to a model another lane had loaded"
      , outside the band in force by 28 s and not re-run. The rulings paragraph:
      R902(d) entered in the rules file (R905(d)); its second control read as a doubt
      about the fix or the test (R907(b)); its third as not counting tests or the
      inventory (R906(d)); the gap INT-j12-9's fix leaves noted on INT-j12-8, Class 1
      (R908(b)); one host snapshot accepted against R835(b) this once (R908(c)); the
      architect's wrap rule (R905(c)). The lanes paragraph: three fast packages have
      run; by the recount, the rows left by lane, as D7 gives them. Carried forward:
      INT-av12-1, opened at this item 0, for a lane read; the two findings that open
      no row (R908(d), R910(c)); INT-j12-7, INT-j12-8 and INT-j12-10 with the slow
      lane, the first two with INT-i12-77's Phase A, the third with the question of
      which papers its page lists, for the PI on that row's read; the launcher's
      snapshots, first on the tools list, with the 12av-FL7-R1 brief's 3b as the read
      to build from and the needle list's gap (R908(c), R910(a)); whether R864(a) is to
      name a series inside a gate's window and a model another lane has loaded, for
      the PI with that change (R903(b), R909(b)); the fourteenth held file; and the
      items the 12au closure carried that 12av did not touch. Its last line:
      "**Session 12av closed.** Next: session 12aw, fresh."
      Then the block, its first line
      "Expected values at session-12aw open, as at this closeout (<the commit's UTC date>):",
      in the form of the block the 12au closeout wrote, with 12av_close/'s files: HEAD
      the 12av closeout commit; the decision log ending at R910, the wrap ruling at the
      next item 0; the script run with --close-dir
      docs/session-reports/session-12/12av_close at R890(b)'s two pinned hashes; the
      engine tree e5433d2's on the five engine paths; the gate's counts and ids from
      FL7's gate, its wall time against the band 2d computes, its durations against
      12av_close/durations_12av_open.txt as D5 says; the nightlies per
      12av_close/expected_nightly_20261224.md; the pre-tag list as the recount leaves
      it; the other bullets as that block has them. Its Scratch bullet begins
      "- **Scratch:**" and names in backticks exactly four clones,
      `12aq-close/recount_clone`, `12at-close/recount_clone`, `12au-close/recount_clone`
      and `12av-close/recount_clone`; the 12av scratch directories are named there with
      a trailing slash and no backticks. Then "12aw's first items, in this order":
      12aw-OPEN, by the script; then what the PI rules next.
  D16. The lane line (the form's 2f), ~/scratch/12av-close/lane_line_12av.txt, in the
      form of 12au_close/lane_line_12au_r904.txt, its "+" lines' content the closure's:
      the closeout commit and its parent; the plan's sha256, bytes and lines; the log
      ending at R910; the third fast package merged, two Class 1 rows CLOSED, one row
      opened, the rows left by the recount; the working lines changed under engine/ not
      REACHED; two gates, 1144.90 s with nothing beside it and 1284.23 s confounded;
      the series twenty-one, nine confounded; the band for 12aw; one stop and three
      errors of the architect's; fix units 41, done 41; P1 closed; pins unchanged;
      fourteen held files in no backup; `12av_close/expected_nightly_20261224.md`
      governs the nightlies while the engine tree is `e5433d2`'s; next, 12aw-OPEN. Not
      applied.

TIMING: valid from issue. The issue time is the PI's message stamp, Wednesday 2026-12-23
  15:32 America/Los_Angeles (UTC-08:00), which is 23:32 UTC on Wednesday 2026-12-23; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 75 minutes before
  one opens: STOP, write nothing. At step 0, if the repository's logs/ holds a nightly
  log dated 2026-12-24 or later: STOP, write nothing, and say so; that nightly ran on
  the merged tree, which no expected file yet governs, and the architect reissues this
  brief with it predicted. Within 15 minutes of an opening no commit is made: hold with
  the work on disk and report. Every date and opening is read from date -u. The block's
  transcribed date and the row table's date are the item-0 commit's UTC date; the
  block's made date is the ruling's own, 2026-12-23.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 6f4fd06616abc97379a07593325eb9320e153418):
    R1. Its parent 6a2fafc132dfa2695643910c8b9db58648af4bcf. The plan: sha256
        9ff6263c92d7d5b450b4d75ab784280266d02cd1ec6ec8fcd15d066f8e5bd786, 5057916 bytes,
        31753 lines, last line "The decision log in this file ends at R909.", last block
        307; 86 of its lines hold "**CLOSED**"; 218 are six-cell rows whose first cell
        begins "INT-"; 36 begin "**L ("; the heading
        "### Not engine defects — plan v50 wording" is there once, an empty line before
        it and the row of INT-ao12-1 before that.
    R2. The architect's dry run of item 0 on a copy, the date 2026-12-23 and the brief
        file a stand-in, 1b's six lines put in by the architect's own program: O4's
        insertion held for a run of six lines; the append printed
        "appended Block 308 (R910): +85" and --check-plan
        "Block 308 (R910): byte-identical True; generated 9669 B, plan 9669 B"; the plan
        then had 31844 lines and 5069218 bytes, the whole file with its line ends; git
        diff --numstat read 91 and 0. Its sha256 is not carried: it holds the date.
        Every term of 1e was run on it through checklib.py at the pinned bytes and
        held, (iv) aside: O1 on the three paths; O2; O4's insertion and append, 9669 B
        and 85 newlines; O5, 307 to 308, 264 to 265, 37 to 37, 218 to 219, 36 to 37 and
        1 to 1; 86 lines holding "**CLOSED**" at both ends; O3 over seventy-three
        files. The controls for O1, O4's append and O5's two did not hold, as planted.
        NOT RUN: (iv) and its control.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs, codebook_spec and repo_state on that dry run, committed in a scratch
        clone, with --close-dir 12au_close and 1S's values. Together they printed:
        twelve READING lines in regeneration, the first between the markers and eleven
        that begin "READING regeneration | was Named by:" and only append ids of
        rulings after R905; three DIFF lines in diffs, one for each of the bases
        874287e, 977c499 and f4a5586, because the engine paths changed at e5433d2; and
        one DIFF line in repo_state that begins as the second pair of markers has it,
        for the same reason. The three diffs lines, each with its line end, were 1242,
        5094 and 10420 bytes, sha256
        7f9449171617509b8fdd0607c307127053395400ecef53663a8e4dbbb4ae4203,
        f0c0afc7916fbc5ecad502592d7a7108c6e50bf1add68b6a3a6cb1f48c2e5ad5 and
        3def7cb625a5d8559e3ce3d3f6c4fe9bfcc855864aac86f120c95ee7e72d6881. A fifth DIFF
        line, ahead of origin, was the dry run's own, the clone not being pushed; the
        box will not print it. The other checks read the box, and the architect did
        not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 102, Tier B 8, 110 of 2305 clauses in the log.
        ----- END the predicted Selection line -----
        ----- BEGIN the start of the predicted repo_state line -----
        DIFF repo_state | expected engine tree diff from the close's HEAD bf7ed90 '' | source 12au_close/diff_engine_since_*.txt header | found
        ----- END the start of the predicted repo_state line -----
    R4. 12au_close/ holds 32 files; there is no 12av_CLOSE/ and no 12av_close/. The gate
        walls: 12av_open/gate_12av_open/gate_wall.txt reads "wall: 1144.896247354 s",
        12av_FL7/gate_12av_fl7/gate_wall.txt "wall: 1284.232158936 s" and
        12av_C1P1/suite_12av_c1p1_r1/gate_wall.txt "wall: 1257.700360457 s".
        12au_close/recount_12au_close.py is
        bf9079ce51f9e6b2fab13049750f0a18db3d43f293d90805b02aae6277cd2687.
        12av_FL7/gate_12av_fl7/collected_ids.txt is
        a541df37a4519cf127883f04b2136851ea4b83b135944b342b2c0efecd8431f5, 3835 lines, seven
        ids more than 12au_close/collected_ids_12au_close.txt and none fewer. git diff
        --stat between 9c74930 and HEAD on the five engine paths ends
        "6 files changed, 170 insertions(+), 6 deletions(-)", and on
        docs/session-reports/tools it is empty.
    R5. The architect ran 12au_close/recount_12au_close.py on its eighteen plans in a
        scratch clone, where it reproduced its JSON; and then its counting lines, its
        own expectation left out, on the dry run's plan. They gave: rows out two,
        INT-i12-17 and INT-j12-9, each Class 1 in P4; of the 203 the 12au recount left,
        201 left; rows in one, INT-av12-1, the only six-cell INT- row the plan at
        fe63c55 does not hold; section L's last two tables the 12ao and the 12av; the
        last dated fix-unit line 41 / 41. With the row in, by its cells Class 1 in P4:
        202 rows, by class 68 / 33 / 101, P4 holding 34. X3 rests on this.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 6f4fd06616abc97379a07593325eb9320e153418 on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree;
        the plan at R1's values; the tools at R890(b)'s pinned bytes; the three form
        files at FORM's hashes.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 6d2993daf9127727ace88db1c90b211687e3745f is
        HEAD or an ancestor of it, each commit after it classed by lane.
    B3. The needle list is present and holds at least one line.
    B4. The heading of R1 and the two lines before it are as R1 has them, and no line of
        the plan begins "| INT-av12-1 |" or "**L (12av additions".
    B5. ~/scratch/12av-fl7/gate_12av_fl7/host_snapshot_after_gate.txt has D12's sha256,
        hashed where it lies.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each beside the box's; the three hashes of R3 are a
        reading, the box's git deciding the lines' exact text; with the commit on
        another UTC date the byte and line figures of R2 hold.
    X2. The band, from two-place figures, the full precision governing: mean 1143.30;
        x0.9 1028.968; x1.1 1257.628; inward 1029–1257 s. The reading beside it, the last
        four standard gates of every kind, 1144.65, 1163.47, 1144.90 and 1284.23: mean
        1184.31; inward 1066–1302 s.
    X3. The recount, as R5 measured it: rows in one, INT-av12-1, Class 1 in P4; rows out
        at this package's close two, INT-j12-9 and INT-i12-17, both Class 1 in P4; 203
        less two and one more leaves 202, by class 68 / 33 / 101, P4 holding 34; the
        six-cell INT- rows 218 at 9c74930 and 219 at the item-0 commit; the plan's last
        dated fix-unit line 41 / 41. By lane, a reading: 137 SLOW and 65 FAST with D7's
        four counted slow; 138 and 64 with C38 counted slow as well.
    X4. D5's 7 and 0; D11's two expected results; retention 23 MATCH and 0 MISMATCH;
        dbchecks_close.txt, pin_tuples_close.json and codebook_spec_sha256.txt
        byte-identical to 12au_close/'s.
    X5. The rehearsal prints its summary line alone and exits 0.
    X6. The script reads the 2026-12-23 health run and nightly, the nightly against
        12au_close/expected_nightly_20261223.md, and prints nothing for either: that
        nightly ran before the merge.

CONTRACT (steps, in order; evidence under ~/scratch/12av-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; the nightly logs' dates against
    TIMING; pwd and the branch; git fetch in both repositories; B1 to B5; 12av_CLOSE/,
    12av_close/ and ~/scratch/12av-close/ absent, the last then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12av_FL7/r910.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. The row (R910(b); R509, R541), in a table of its own, in the form of the table
        "L (12ao additions, R863)", whose head paragraph, two header lines and row are
        quoted before anything is written (R732(a)); where the record's form differs
        from this step's, the record governs and the difference is a finding. A run of
        six lines is put in by a program kept in scratch, directly before the heading
        "### Not engine defects — plan v50 wording", found by its content, so that the
        empty line that stood before the heading stands before the run: the head
        paragraph; an empty line; the header line; the line
        "| --- | --- | --- | --- | --- | --- |"; the row; an empty line. The three texts
        are read from the brief file of 1d, which is written first; each is between
        its markers, without the eight leading spaces, on one line; <date> is the
        commit's UTC date; the row holds seven "|" and six cells:
        ----- BEGIN the head paragraph -----
        **L (12av additions, R910).** *Opened <date> (12av-CLOSE item 0) under R509, R541 and R910(b).* One row: `INT-av12-1`, from the second review of the third fast package (`12av_C1P1/review_12av_c1p1_r1.md`, its observation 4 on INT-i12-17) and the architect's reading of `engine/parsers/pdf_parser.py` (R910(b)), placed in its own table so that the earlier recounts' bounds are unchanged (R649(a), R651(a)). The text cells are the architect's, as the 12av-CLOSE brief carries them; class and package are R910(b)'s. No commit fixes it.
        ----- END the head paragraph -----
        ----- BEGIN the header line -----
        | # | On disk (`engine/parsers/pdf_parser.py`, under R910(b)) | Class | Owning package | Governing ruling | Evidence |
        ----- END the header line -----
        ----- BEGIN row INT-av12-1 -----
        | INT-av12-1 | `parse_with_vision` writes each page's model reply into the page text as it comes: `page_text = response.message.content`, then the page marker and that text. A reply with no content, None, is therefore written as the text "None" under its marker. That is text to `compute_metrics` and to `parse_pdf`, so a page from which nothing was read can be judged and stored as read. INT-i12-17's fix, which makes a text of page markers alone empty, does not catch it. Whether the vision model ever returns a reply with no content was not established; no test covers the case. | 1 (conditional — R910(b): the trigger is a vision reply with no content, which was not established; the row's Phase A may lower the class) | P4 | R910(b) | `12av_C1P1/review_12av_c1p1_r1.md` (INT-i12-17, observation 4); `engine/parsers/pdf_parser.py` at `6f4fd06616abc97379a07593325eb9320e153418`, `parse_with_vision`, the two lines quoted; R910(b) |
        ----- END row INT-av12-1 -----
        The plan as it stands after the run is copied to
        ~/scratch/12av-close/plan_after_row.md and hashed.
    1c. ~/scratch/12av-close/block308.json: tag R910; transcribed = the commit's UTC
        date; item "item 0 of the 12av-CLOSE brief"; made_by PI; made_date 2026-12-23;
        session 12av; sentence form model, followed "12av-CLOSE brief"; prev_ends R909;
        and the three values between the markers, each without the eight leading spaces:
        ----- BEGIN 308 beside -----
        the row it orders, r910.txt and the brief file
        ----- END 308 beside -----
        ----- BEGIN 308 report -----
        the PI's words "1 A 2 A" and the 12av-FL7-R1 final report (item 0 `6a2fafc132dfa2695643910c8b9db58648af4bcf`; evidence `6f4fd06616abc97379a07593325eb9320e153418`)
        ----- END 308 report -----
        ----- BEGIN 308 report_short -----
        the PI's words "1 A 2 A" and the 12av-FL7-R1 final report (item 0 6a2fafc; evidence 6f4fd06)
        ----- END 308 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    1d. 12av_CLOSE/brief_12av_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AV-CLOSE line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1e. The item-0 check, from the library where an operation applies (R890(c)). Item 0
        puts one run of six lines into the plan, appends one block and adds two files;
        it removes nothing.
        (i) O1: the staged set is exactly three: M the plan; A 12av_FL7/r910.txt; A
            12av_CLOSE/brief_12av_CLOSE.md. O2: nothing else, ignored files not examined.
        (ii) O4's insertion: plan_after_row.md is HEAD's plan with one run of six lines
            put in and nothing else changed; it holds, asserted as holding and not as
            one place. By hand: in plan_after_row.md the run's six lines are 1b's, in
            order, the line after them is the heading, and the line before them is the
            row of INT-ao12-1's table's last line or an empty line as the record's form
            has it. O4's append: plan_after_row.md is the start of the staged plan.
            O5, between HEAD's plan and the staged plan: lines beginning "**Block "
            change by one; lines beginning "The decision log in this file ends at R" by
            one; lines beginning "*Dated " by none; six-cell rows whose first cell
            begins "INT-" by one; lines beginning "**L (" by one; the line
            "## Decision log" by none. By hand: the new block line is for 308 and R910;
            the last line is "The decision log in this file ends at R910."; --check-plan
            prints "byte-identical True" and exits 0; the lines that hold "**CLOSED**"
            are 86 at both ends; r910.txt has Section 1's sha256 and the brief file
            1d's; the numstat is read into the evidence (R772(c)).
        (iii) O3, by files: the three rules files, every tool, and every file
            12au_close/ and 12av_FL7/ hold at HEAD, the list from git ls-tree at HEAD,
            have HEAD's blob ids.
        (iv) O8, the whole-components rule, with B3's needle list and no other needle,
            over what item 0 adds. EXPECTED, to be measured: no hit. A hit whose whole
            token the record does not hold = STOP.
        (v) Negative controls on scratch copies: O1 given a fourth path does not hold;
            O4's append given plan_after_row.md with one byte changed does not hold; O5
            for "**Block " given a declared change of two does not hold; O5 for the
            six-cell "INT-" rows given a declared change of none does not hold; a copy
            of plan_after_row.md with the row's line moved above the header line fails
            (ii); (iv)'s read with one needle's own text planted reports a hit. One that
            does not fail = UNPROVEN = STOP.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on bf7ed9075f835332080c068cba86f624c368b665's, with the row
        named as f9f455e's message names its own. Push; level. The ledger row in
        ~/claude-config: staged names printed first, PROJECT_LEDGER.md alone staged,
        subject and trailers (R680(b)), other lanes' rows it carries counted and named
        (R654(d)); push; level. A failing or crashing check = STOP, nothing committed
        (R705(d), R763(c)); the plan is put back to HEAD's bytes by git and proved
        equal, the work kept in scratch.

  STEP 1S — The script, once: the run of record (R883(b), R885(c), R890(b)). As the
    form's 1Sa to 1Sd, with: --close-dir docs/session-reports/session-12/12au_close; the
    values file ~/scratch/12av-close/sl1_values_12av_close.json, its expected_head the 1f
    commit's full hash, its expected_parent 6f4fd06616abc97379a07593325eb9320e153418, its
    ruling path docs/session-reports/session-12/12av_FL7/r910.txt with Section 1's
    sha256, its block number 308 with block308.json's object, its band low 1029, high
    1256, source "R904(b)", its exceptions an empty list; the record
    ~/scratch/12av-close/sl1_record_12av_close.txt; stdout to
    ~/scratch/12av-close/sl1_printed_12av_close.txt. The form's P1 to P8 do not apply.
    Predicted here, each to be measured:
    P1. READING lines in regeneration: R3's Selection line, and "Named by" lines that
        only append ids of rulings after R905; R3 counts eleven, a reading.
    P2. Three DIFF lines in diffs, one each for the bases 874287e, 977c499 and f4a5586,
        and no other line in diffs: the engine paths changed at e5433d2. X1's hashes.
    P3. One DIFF line in repo_state that begins as R3's second markers have it, its
        found text the --stat of the six files of D2, and no other DIFF line in
        repo_state.
    P4. One READING line in temp_root: the listing has moved since 12au_close/'s read.
    P5. READING lines of the kinds the 12av-OPEN brief's P2, P4 and P5 name
        (claude_config, the NV_ERR count, a resident model of another lane), each only
        if it has moved; a model of another lane was resident at the 12av-FL7 gate.
    P6. The SUMMARY line with four differences; exit status 1.
    Every printed line is classed in ~/scratch/12av-close/sl1_explained_12av_close.txt.
    STOP before step 2 on any of these: a DIFF line that P2 and P3 do not name, a
    nightly's or a health run's among them; fewer than those four; an EXCUSED line; a
    READING line of a kind P1, P4 and P5 do not name; a REFUSED line; exit status 0, 2
    or 3. Item 0 stands and is reported. Among the leftovers the script lists, a claude
    process that is not this session's is reported with its pid, start time and state,
    and whether it is this lane's; it is not signalled.

  STEP 2 — The closeout commit, as the form's 2a to 2h with D2 to D16, its files under
    12av_close/ in 12au_close/'s counterpart names and forms, with the recount's files of
    D7, D5's durations file and D10's new file beside them; r904.txt and
    lane_line_12au_r904.txt have no counterpart at this commit. In 2h: O3's files are the
    three rules files, every tool, and every file 12au_close/, 12av_FL7/ and 12av_CLOSE/
    hold at the item-0 commit; O5's kinds are lines beginning "Session 12av closed " by
    one, "Expected values at session-12aw open" by one and "- **Scratch:**" by one, with
    "**Block ", "*Dated ", "The decision log in this file ends at R" and the six-cell
    "INT-" rows by none; the last line is still
    "The decision log in this file ends at R910."; --check-plan for Block 308 prints
    "byte-identical True"; the commit's message is in
    9c7493099ad11d88649baf701d61a7fc00ac3204's form. The plan's insertion is made by a
    program that is first run on a scratch copy and its result compared by line count
    with HEAD's plan plus the run. A band input that no ruling entered as clean, D7's
    stop, or D14's own term = STOP before the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the three paths that passed 1e in one chain, its six
      controls having failed as planted; r910.txt at the architect's hash; the one row
      in its own table; pushed, level, its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; the recount made, its two out-sets equal and its
      one row in; 12av_close/ holding a file of every kind the form's R5 names but the
      lane-line file; the band as D6; the rehearsal at exit 0, or corrected once and
      then at exit 0; 2h's check passed in one chain, its controls having failed as
      planted; pushed, level, fingerprint IDENTICAL, its ledger row committed.
  G4. The lane line drafted, pasted whole in the report, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12aw; any row or note but 1b's; any
  edit to the lane list; any rules file; any tool; deleting a branch; removing anything
  under data/; any gate or pytest run; any model call; a second run of record of the
  script; signalling any process.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No git
  command is run inside a kept clone but the recount's own in recount_clone (R822(e)).
  The rehearsal, 1b's program in scratch, D14's own term and the claude-process line of
  1S are this closeout's only.

FINAL REPORT FORMAT: as the form's, with 12av's names: plain sentences first; that the
  three form files were read whole; step 0's lines; item 0, with the row and its table
  as written and the record's form as quoted; 1S with every printed line classed and
  each prediction not printed, and X6; 2a to 2e with their figures and X2 to X4 each as
  held or not; the recount's rows out and in by id, the counts by class and by package,
  and the rows left by lane, both ways; the band with its four inputs and the reading
  beside it; the rehearsal; 2h's check lines by operation and by hand, both scans'
  results and the controls; the closeout commit's hash and parent, its staged names,
  the plan's final sha256, bytes and lines, its ledger commit, the fingerprint line;
  this session's own process id and its start time, every earlier process of this
  session with its pid, start time and state, and 1S's claude-process line; the lane
  line pasted whole with its sha256, bytes and lines. Then findings and CC's own
  departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or TIMING's stop = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an
  unproven control at 1e = STOP before the item-0 commit, the plan put back. A
  pinned-hash mismatch or anything on 1S's stop list = STOP before step 2; item 0
  stands. The band's or the recount's stop condition, D14's own term, the rehearsal's
  stop condition as the form states it, or a check that fails, crashes or has an
  unproven control at 2h = STOP before the closeout commit; item 0 stands and the work
  is kept on disk. X1 to X6 are reported and the run continues. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the wrap
  ruling in this session.
  STOP-12AV-CLOSE

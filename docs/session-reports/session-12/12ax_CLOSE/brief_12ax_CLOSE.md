CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R924; not in the decision log)
================================================================================

R924 accepts the 12ax-U2BFIN final report, orders one row note and carries the PI's ruling
that session 12ax closes. It is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 322. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r924.txt. The
lines between them, exclusive of those two, are the byte content of r924.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r924.txt: sha256
c97f820b3b3d028d5be507f0398b312b80b84ccde580f2e7b609aa29ddf4af2a, 8020 bytes with its
line ends, 104 lines, one trailing newline. The ruling holds two marker lines of its
own, inside R924(d), each beginning with two spaces and five hyphens, and no backtick;
they are lines of the file, and neither of this section's two marker lines is one of
them.

===== BEGIN r924.txt =====
RULING [evidence-engine 12ax-R924] — the 12ax-U2BFIN final report accepted, its stop at
  step 3 upheld and the PI's word in the Claude Code session recorded; the model the
  journal gives by a digest is looked up at the closeout; one row note, on INT-j12-8;
  the PI's ruling that session 12ax closes now
STATUS: PI ruling, 2026-12-25 UTC, session 12ax, on architect recommendation, on the PI's
  words "Close the session. after this" and "YES" and the 12ax-U2BFIN final report (item
  0 077292c10953919863a6f750110ee2179fe12fe5; evidence
  909f59b18ca98fde9c8b676126b3056fad1f2133). Transcribe at item 0 of 12ax-CLOSE by
  transcribe_ruling.py, in the block after R923's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ax-U2BFIN report, its stop and its resumed end, quoted; wrapped lines
    joined):
    "12ax-U2BFIN stopped at step 3, before the evidence commit: my step-3 check crashed.";
    "I ported the script from 12ax-U2 by substitution, which missed the two names without the 12ax_ prefix.";
    "The script: ~/scratch/12ax-u2b/check_step3_fin.py, sha256 556a1c2b4d836d275c0d5f9880b871561b4020d8ec3eb9e7ed5b33ccee6956dd.";
    "May I correct those two file names in the scratch check script, re-run it on the 30 staged files, and if it passes commit and push them to evidence-engine main with their ledger row?";
    "12ax-U2BFIN is finished: U2B's evidence is committed and pushed.";
    "The corrected check: ~/scratch/12ax-u2b/check_step3_fin.py, sha256 2e3edf661fa008aeee20830b5ef6fe0c1e6b8f8bae5503a34eeb7657822e700e.";
    "Before running it, a program confirmed that its file list equals the step's.";
    "STEP3-CHECK PASS, with the same output in both runs:";
    "Origin main read back: d585949b250448786b7dd88a8dd2f19659a9a6c2, level.";
    "Each ledger commit carries one row of this lane and none of another.";
    "The check: ITEM0-CHECK PASS, the same in the dry run and the commit's chain.";
    "Hold-out reads ("4a PROVED"): nothing held out.";
    "Both repositories are clean and level with origin, and the live database is IDENTICAL.";
    "The committed evidence does not mention the crashed check.";
    and, from its table of commits: the engine commit's ledger commit
    e0504c359c565c2aad7e31fb2aa17abf95b92206, item 0's
    926d2eb80ecb8647727c2fc0871352575af1a6e0 and the evidence's
    013fcf1546ae6f6b96babd6fea383cc5da207fd3; and, from its first finding, that the
    journal gives the model loaded in the U2B gate's window by a file digest and not
    by a name, and that no name was looked up.
  READ (the architect's clone at origin main 909f59b18ca98fde9c8b676126b3056fad1f2133): its
    parent 077292c10953919863a6f750110ee2179fe12fe5, whose parent is
    d585949b250448786b7dd88a8dd2f19659a9a6c2, whose parent is
    2d9281d38e0c8609473d1a2cd567ac52f31f189b, a straight chain; the plan's sha256
    cd7e0885be84a9a6ec6a558d80e33e74b27a568eadb13794e60d717f93ffa4fc, 5338985 bytes, 33660
    lines, last line "The decision log in this file ends at R923.", the dry run's
    figures; 12ax_U2B/r923.txt and 12ax_U2B/brief_12ax_U2BFIN.md byte-identical to the
    architect's copies; 12ax_U2B/ holding thirty-three files; the diff of
    engine/acquisition/verify_downloads.py between 3d0bbda and d585949, read whole: no
    UPDATE of a paper's quality-check fields is left, the hash is made by a def of the
    file's own, _file_sha256, and nothing is imported from engine.parsers;
    12ax_U2/12ax_U2.md, whose line that begins "**Held out.** One file," names
    hold_snapshot_needed.txt; and 12ax_U2B/gate_12ax_u2b/gate_wall.txt reading
    "wall: 1299.661078566 s".
  READ (the PI's messages of this architect session, and the Claude Code session's
    lines as the PI pasted them): his words "Close the session. after this", given on
    the question R923(e) left to him; and his word "YES", typed in the Claude Code
    session in reply to its question quoted above.
  INFERRED — expectation (the closeout measures it): that the 2026-12-25 nightly ran at
    09:00 UTC on the box's tree at 3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609, U2's engine
    commit, which was made at 00:36 UTC that day and pushed at 19:40 UTC.

R924(a) — The 12ax-U2BFIN final report is accepted as committed: the engine commit
  d585949 pushed as gated, ledger e0504c3; item 0 077292c (Block 321; r923.txt; the
  brief file), ledger 926d2eb; the evidence 909f59b (thirty files, none held out),
  ledger 013fcf1. Its stop at step 3 is upheld: a check that crashes is a stop, its
  own fault included (R705(d), R763(c)), and the check crashed on two file names of
  Claude Code's own porting, before it printed a result or ran a control. The ruling
  under which the corrected check ran is the PI's word "YES", given in the Claude
  Code session to the question quoted above; no block holds it but this one. The
  corrected script differs from the crashed one in those two names; it passed in its
  dry run and in the commit's chain. The evidence commit and its read-out were
  written before the crash and say nothing of it; they are not edited, and this
  clause and the session's closure are its record. The report's three departures
  are accepted. One file was held out in this session and is listed with
  the held files at the closeout: ~/scratch/12ax-u2/hold_snapshot_needed.txt, of the
  12ax-U2 unit, as its read-out gives it. The architect has read the pushed engine
  commit, and its diff is as the 12ax-U2B stop report said.
R924(b) — The report's first finding, on R923(c). The journal gives the model loaded in
  the U2B gate's window by the digest of a file, and its name was not established;
  the model resident after the exit is one this repository names nowhere under its
  five engine paths. R923(b) entered that gate on the PI's ruling of it and is not
  touched. The closeout makes the look-up R923(c) names, once and read-only: a
  request that shows a model's record, never one that loads, generates or pulls. It
  is a reading, written to the closeout's directory. If it shows the loaded file to
  be a model this repository names, that is a finding for the PI and nothing is
  changed by the closeout. From the next gate the look-up is part of the gate's own
  evidence.
R924(c) — INT-j12-8 gets one dated note at the item 0 of the brief below, the
  architect's text: its finding F4 read as R920(b) reads it and met by U2; its
  finding F5 open, in R923(d)'s terms; its finding on a file matched on the key
  alone standing. The row stays OPEN. No other row is marked or noted.
R924(d) — The close: the PI's ruling, in his words "Close the session. after this", on
  the choice as put, each on one line; it was put with no recommendation:
  ----- BEGIN the choice as put -----
  - **Close the session.** The closeout writes the expected nightly values for the new engine tree and the row notes for INT-j12-8.
  - **Another unit.** The next on the paper key is U7, which needs your rulings on D6 and D9 first.
  ----- END the choice as put -----
  In it "your" is the PI. What is ruled: session 12ax closes by the brief below, the
  closeout made by SL1's script (R885(c)). No recount is made: no package closed in
  this session (R883(b), clause 7). One note is written, not several: the words
  "row notes" in the choice as put were loose. The 2026-12-25 nightly is read by the
  closeout against the gate of the tree it ran on, no committed file governing that
  tree; the script's one difference for it is predicted in the brief. The wrap
  ruling follows the closeout's report.
R924(e) — The count for session 12ax: four stops, all upheld; four errors of the
  architect's (R919(c), R921(c), R922(a), R923(d)); three gates, one with nothing
  beside it and two confounded; eight rulings of the PI's, on thirteen decisions,
  one of them given in the Claude Code session. Two readings are adopted, R919(b)'s
  and R923(c)'s, and one instruction of the PI's binds the architect's briefs
  (R922(d)); no clause of the rules file is stated or changed.
===== END r924.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ax-CLOSE] — close session 12ax, the closeout made by SL1's script
  (R885(c)). Item 0 (R924 as Block 322; one row note, on INT-j12-8; this brief committed
  as pasted); sl1_check.py once at the pinned bytes; then the closeout commit:
  12ax_close/, the 2026-12-25 nightly read, the band, the closure and the 12ay
  expected-values block; the lane line drafted, not applied. No recount (D7). STOP for
  the architect; the wrap ruling follows the report.
PURPOSE: Record session 12ax: one read and two slow-lane units, U2 and U2B, on what a
  replaced PDF does to a paper's records. Operational: two docs commits, git, reads. No
  engine, test, script, spec, codebook, tools or rules-file change. No gate, no pytest
  run, no model call, no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ax-OPEN through 12ax-U2BFIN, continuing. If this block as
  pasted does not end with the line STOP-12AX-CLOSE, it arrived cut off: write nothing
  and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one row line lengthened by one note, and
  Block 322 appended by the tool, at item 0; one run of lines put in above the line
  "## Decision log" at step 2; nothing else); 12ax_U2B/r924.txt (new); a new directory
  12ax_CLOSE/ (brief_12ax_CLOSE.md, notes_12ax_close.py, notes_12ax_close.tsv); a new
  directory 12ax_close/; ~/scratch/12ax-close/ (new); the claude-config ledger (one
  commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12ax's names;
  and the three fast branches, here and on origin; and data/; and every file under
  the session's other scratch directories, those of the open, the read and the two
  units, the held file of D12 among them, which is hashed where it lies and not
  opened.

FORM (R784(g)(iv)): this brief is carried out in the form of
  12aw_CLOSE/brief_12aw_CLOSE.md (sha256
  dbab15be207ac9eba44bf6658da7fe8bc978adb6dfafeb7bee59e11494c71ab4), its Section 2: its
  PATHS paragraph, its steps 0, 1, 1S and 2, its acceptance gates, its out of scope,
  its constraints, its report format and its contradiction handling. Through it, its
  two forms: 12ar_CLOSE/brief_12ar_CLOSE.md (sha256
  fe55e1d276669808a771e09f525cf8c0ded0e9c6be4a7325ecd3fb72df2092e6) and
  12av_CLOSE/brief_12av_CLOSE.md (sha256
  c369b637b895e5468a5832aff491698ecab066320a033f337c711d96e0d14be2), the second read
  with R911(b), R911(c), R912(b) and R912(c). The three files are read whole before
  anything is composed, and the report says so before step 0. The worked example is
  the 12aw closeout (b29aeb6207a406ae3332cbc5ed62fe171fef6799, 12aw_close/), with the
  plan's paragraph that begins "Session 12aw closed" and the block after it.
  Replaced whole by this brief's own: that brief's D1 to D16, its TIMING, its
  assumption ledger, its notes of 1b, its values of 1c and its predictions P1 to P6.
  Read with 12ax's sources: where that brief's Section 2 says 12aw read 12ax, where it
  says 12av read 12aw, and where it says 12ax read 12ay. The names that do not follow
  from that, each given here:
    N1. its 12aw_U1B/r917.txt is 12ax_U2B/r924.txt; its Block 315, R917 and R916 are
        Block 322, R924 and R923.
    N2. its notes program and output are 12ax_CLOSE/notes_12ax_close.py and
        12ax_CLOSE/notes_12ax_close.tsv, made from 12aw_CLOSE/notes_12aw_close.py, the
        diff against it printed; one note, of the kind that closes no row.
    N3. the script's --close-dir is docs/session-reports/session-12/12aw_close; the
        rehearsal's stand-in is a byte copy of 12aw_close/lane_line_12aw_r918.txt.
    N4. the item-0 commit's message is modelled on
        ad25d3c2b40182e756ce286352ddb8197014e2ac's and the closeout commit's on
        b29aeb6207a406ae3332cbc5ed62fe171fef6799's.
    N5. the scratch directory is ~/scratch/12ax-close/; its files carry 12ax's names
        (plan_after_notes.md, block322.json, sl1_values_12ax_close.json,
        sl1_record_12ax_close.txt, sl1_printed_12ax_close.txt,
        sl1_explained_12ax_close.txt, lane_line_12ax.txt).
  Task-only, after the 12ax-U2BFIN stop: before a check program made from an earlier
  one is run, every file name and path it holds is set, by a program, beside the
  names this brief and the staged set give, and the comparison is printed; a name
  that is in neither is corrected before the first run, not after a crash.
  Where this brief and a form differ this brief governs; a form's step with no 12ax
  source is reported as not done, with its reason. Where either disagrees with a tool
  or the record, the tool and the record govern and the difference is a finding
  (R732(a)). Read from the rules file before step 0, whole: R883(b), R885(c), R890(b),
  R890(c), R869(c), R864(a), R664(b), R812(a), R749(b) and R696(b).
  Other lanes (R922(d)): at every step, a state of claude-config or of the shared
  ledger that another lane's ordinary work has changed is a reading, classed and
  reported, and the work goes on. What stops there is only a ledger row of this lane
  removed or altered, or this lane's lane lines not standing (R663(b)).

  The deltas from the closeout's form:
  D1. Item 0: one block, R924 from Section 1 in the model form, and one row note (1b).
      No dated line: R924(a) accepts the 12ax-U2BFIN report. No row opened or closed.
      No standing rule and no rules file: the readings of R919(b) and R923(c) and the
      instruction of R922(d) are not entered there.
  D2. Units: two slow-lane units landed under SL3, U2 at
      3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609 and U2B at
      d585949b250448786b7dd88a8dd2f19659a9a6c2, after one read, the unit's own Phase A
      (12ax_U2READ/). They are not fix units of P1: P1's fix units 41, done 41; P1
      closed; no dated units line is written. The engine tree changed twice: on the
      five engine paths, engine/acquisition/verify_downloads.py changed and two test
      files were added, tests/test_u2_verify_downloads_replaced_pdf.py and
      tests/test_u2b_verify_downloads_reports_a_replacement.py; beside them the two
      files of docs/inventory/. No documentation line changed. No def changed is
      REACHED by the reach program's seeds (12ax_U2/reach_12ax_u2.txt,
      12ax_U2B/reach_12ax_u2b.txt).
  D3. Rows: none closed and none opened. INT-j12-8 is noted at this item 0 and OPEN.
  D4. Four stops in 12ax, all upheld (R921(a), R922(a), R923(a), R924(a)). Four errors
      of the architect's (R919(c), R921(c), R922(a), R923(d)).
  D5. The reference gate for counts and ids is U2B's (R923(b)):
      collected_ids_12ax_close.txt is a copy of
      12ax_U2B/gate_12ax_u2b/collected_ids.txt, cmp equal, set against
      12aw_close/collected_ids_12aw_close.txt in ids_vs_12aw_close.txt, EXPECTED
      only-gate 20 and only-ref 0: the thirteen ids of U2's test file, two of them
      under the names U2B gave them, and the seven of U2B's, each listed. The
      durations the next gate is set against are those of the last gate that entered
      with nothing beside it, 12ax-OPEN's (R919(b), R892(c)): durations_12ax_open.txt
      is a copy of 12ax_open/gate_12ax_open/durations_12ax_open.txt, cmp equal. It
      lacks the twenty tests added since, and the expected-values block says so.
  D6. The band (R864(a)): the series on this host state is twenty-seven, the
      twenty-four of 12aw_close/band_computation.txt, then 1160.13 (12ax-OPEN), entered
      with nothing beside it by R919(b), then 1222.87 (12ax-U2), confounded by R921(b),
      then 1299.66 (12ax-U2B), confounded by R923(b). Twelve are confounded. The four
      inputs are the last four that entered with nothing beside them: 1144.90
      (R905(b)), 1175.99 (R916(b)), 1159.15 (R917(b)) and 1160.13 (R919(b)), each from
      its gate_wall.txt at full precision. The computation's first line names, beside
      the rulings 12aw_close/'s names, R919(b), R921(b) and R923(b). The line the next
      script reads is followed in its parentheses by the words between the markers,
      without the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12ay, computed under R864(a); the wrap ruling records it; the band in force for 12ax was 1041–1271 s (R918(b))
      ----- END the band line's parentheses -----
      Beside the series, as a reading: the gates of the mean selected 3,828, 3,847,
      3,856 and 3,856 tests.
  D7. No recount is made: R883(b)'s clause 7 has the recount and the row count made at
      package close only, and no package closed in 12ax. The form's 2c is not done.
      The rows are given in the closure as a reading and said to be one, unchanged
      from the 12aw closure's: 201 by arithmetic on the 12av recount
      (12av_close/recount_12av_close.json) less INT-j12-7; by class 67 / 33 / 101, P4
      holding 33; by lane 137 SLOW and 64 FAST, or 138 and 63 with C38 counted slow
      (R901(d)). Beside the reading, computed by this step and printed: the number of
      lines of the plan at the item-0 commit that hold the closing mark, EXPECTED 87,
      the same as at 909f59b18ca98fde9c8b676126b3056fad1f2133.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S
      read, and the 2026-12-25 nightly as D10 has it.
  D9. The script's printed lines and their classing are committed in 12ax_close/ as
      sl1_printed_12ax_close.txt and sl1_explained_12ax_close.txt.
  D10. The nightlies.
      (a) The 2026-12-25 nightly. EXPECTED: it ran at 09:00 UTC on the box's tree at
      3d0bbda, U2's engine commit, then not yet pushed. No committed file governs
      that tree, so the script prints one difference for it (P5) and reads nothing
      more of it. This step reads it: nightly_20261225.txt and nightly_ids_20261225.txt
      in the form of 12aw_close/'s two for 2026-12-24. The HEAD it ran on is found by
      the reflog method (R779(c)). Where that HEAD's tree on the five engine paths
      equals 3d0bbda's, the file's governing line names the gate of that tree,
      12ax_U2/gate_12ax_u2/ (R921(b)), and its match line is computed against: the
      collection line "collected 3886 items / 17 deselected / 3869 selected"; the
      summary line "3868 passed, 17 deselected, 1 xfailed, 2 warnings"; the last line
      "pytest exit code: 0"; the durations file present; the ids against
      12ax_U2/gate_12ax_u2/collected_ids.txt, 0 and 0; the lock file's time
      unchanged. The Ollama journal from 09:00 to 09:25 UTC is read as the form reads
      it: no entry, or read-only requests alone, is a reading; a load or a generate
      is classed as R923(c) classes one for a gate, the look-up of D17 made for it,
      and is reported as a finding. STOP before the closeout commit, item 0 standing,
      on any of: the HEAD it ran on not found, or its tree equal to neither 3d0bbda's
      nor 77677a0's; a collection, summary, exit or ids line that does not match; a
      load or a generate of a model this repository names, or of one whose name
      cannot be established. If logs/ holds no nightly log dated 20261225, this step
      and P5 are reported as not done and the run goes on.
      (b) A new expected-nightly file, 12ax_close/expected_nightly_20261226.md, in the
      form of 12aw_close/expected_nightly_20261225.md, from U2B's gate: it governs a
      nightly on an engine tree equal to d585949's. It says that the gate entered the
      series confounded (R923(b)) and that the file takes its counts and ids, not its
      time; and that 2026-12-25's nightly ran on 3d0bbda's tree, which no file
      governed, and was read by this closeout against U2's gate.
  D11. The diff files, with b29aeb6, the 12aw closeout, as the session's base:
      diff_engine_since_b29aeb6.txt, the two longer diffs from the same bases as
      12aw_close/'s, and diff_tools_since_b29aeb6.txt. EXPECTED: the engine diff names
      the three files of D2 on the five engine paths and ends
      "3 files changed, 407 insertions(+), 2 deletions(-)"; the tools diff is its
      header alone.
  D12. The held files: the seventeen of 12aw_close/held_files_close.txt and the twelve
      listed beside them, each found where it lies; and one more, held out in 12ax
      and listed in that file's form under R924(a), hashed where it lies and not
      opened: ~/scratch/12ax-u2/hold_snapshot_needed.txt. Eighteen.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only: the scratch copy is
      ~/scratch/12ax-close/rehearsal/12ax_close/, its stand-in as N3 has it, its
      printed lines 12ax_close/sl1_rehearsal_12ax_close.txt. It is run only after the
      closure and the block are proved to be in the working plan (R911(c)). It passes
      if it exits 0 and prints no line of difference, refusal or excuse; a reading it
      prints is classed in the committed file. Its failure is handled as the form's
      2g2 says.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle; a file whose hit
      token the record already holds is kept (R898(a)). Beside it, this brief's own
      term (R908(c)): every file 12ax_close/ would hold that is a host read (the
      host-state file, the health and nightly reads, the Ollama reads, the temp-root
      listing, D17's file) is read by the second read of 12aw_open/brief_12aw_OPEN.md's
      4a, as R914(c) reads it, with R911(b)'s pass, the two own roots being the
      repository's and ~/scratch/12ax-close written out in full, and its three
      controls each over a copy from which every line with a candidate that does not
      pass has been taken out; a file with a candidate that does not pass is not
      committed as it stands: it is reported by name, and the closeout commit waits
      for a ruling. By hand, and said to be by hand: a file this commit would add
      that names a unit, a worktree or a project of another lane which the record
      does not already hold has each such name reworded to its kind, by program,
      nothing else in the file changed, before the commit (R912(c)).
  D15. The closure and the block (the form's 2g), in the 12aw block's element order
      with 12ax's content, each figure from a committed file, the git log or a
      command's output. The closure line: closed on the closeout commit's UTC date;
      opened 2026-12-24 on b29aeb6, the 12aw closeout, by the 12ax-OPEN brief, with
      its opening gate. The briefs in order, each with its ruling and its file's
      sha256: 12ax-OPEN (R918, Block 316), 12ax-U2READ (R919, Block 317), 12ax-U2
      (R920, Block 318), 12ax-U2FIN and its resume (R921 and R922, Blocks 319 and
      320), 12ax-U2B (no ruling: SL2's dated line), 12ax-U2BFIN (R923, Block 321),
      12ax-CLOSE (R924, Block 322). The slow-lane paragraph: the read for U2
      (12ax_U2READ/: three stored hashes, twenty-five readers of which none pairs a
      row's path with its hash, eight writers); the PI's rulings on D3 and D4
      (R920(b), R920(c)); U2, which reported a replacement and cleared the quality
      check; the fault in that contract found by its own report, a re-confirmed paper
      cleared again on every run, and the PI's reversal (R921(c)); U2B, which reports
      and clears nothing and no longer loads the parser module; each unit with tests
      that failed on the parent, one engine commit and one gate; the limit U2B's
      report found, that a replacement is listed only until the new file is parsed
      (R923(d)); the time each brief took on the box, from the commits' times and the
      reports' clocks the evidence files hold. Three gates: 12ax-OPEN's, its cell
      "nothing beside it (R919(b))"; U2's, its cell
      "confounded (R921(b)): four generate requests of another lane's, seven test runs of other lanes of 609 s together and seventy-one service units of 326.9 s together"
      ; and U2B's, its cell
      "confounded (R923(b)): a model load and four generates of another lane's, nine test runs of other lanes of 1,155 s together and 155 units of 1,179.4 s together; outside the band in force by 28.7 s, not re-run"
      . The stops paragraph: the four stops, each one line, the fourth with what
      R924(a) records, that the evidence commit 909f59b says nothing of the crashed
      check and that the PI's word in the Claude Code session let the corrected check
      run. The rulings paragraph: R918 to R924 one line each; the two readings, of
      R864(a) for short test runs (R919(b)) and of R696(b) for a model of another
      lane (R923(c)), neither entered in the rules file; the PI's instruction that
      the state other lanes leave does not block this lane's briefs (R922(d)), which
      binds the architect's briefs and for which a rule's wording is the PI's to
      approve. The rows paragraph: no row closed or opened; no recount, and the rows
      as D7's reading has them. The nightly paragraph: D10(a)'s read, with the HEAD
      it ran on, and that a nightly runs on whatever tree the box holds at 09:00 UTC,
      pushed or not, as a reading. Carried forward: INT-j12-8's finding F5, open, and
      the column that would close it, for migration 023's questions (R920(c)); its
      finding on a file matched on the key alone; the units the package read proposes
      that are not made, with its design choices D5 to D9 and D11, none ruled; the
      findings of 12ax_U2READ/12ax_U2READ.md's section (10), each to be set beside
      the inventory before a disposition (R920(a)), the third stored hash that
      nothing reads among them; whether CLAUDE.md and docs/architecture/ need a line
      for the replaced-PDF report, with the three clauses R917(a) carried, for the
      next wording package's read; for the tools list: the program that sums other
      lanes' unit times (R919(c)), a hold that does not look for model requests, the
      look-up of a loaded model's name as part of a gate's own evidence (R924(b)),
      and the launcher's snapshots; that the next brief to launch a gate states
      R923(c)'s reading in full; the eighteen held files; INT-av12-1 for a lane read;
      INT-j12-10 with its question for the PI; and the items the 12aw closure carried
      that 12ax did not touch. Its last line:
      "**Session 12ax closed.** Next: session 12ay, fresh."
      Then the block, its first line
      "Expected values at session-12ay open, as at this closeout (<the commit's UTC date>):",
      in the form of the block the 12aw closeout wrote, with 12ax_close/'s files: HEAD
      the 12ax closeout commit; the decision log ending at R924, the wrap ruling at
      the next item 0; the script run with --close-dir
      docs/session-reports/session-12/12ax_close at R890(b)'s two pinned hashes; the
      engine tree d585949's on the five engine paths; the gate's counts and ids from
      U2B's gate, its wall time against the band 2d computes, its durations against
      12ax_close/durations_12ax_open.txt as D5 says; the readings of R917(b), R919(b)
      and R923(c) beside the lines on what makes a gate confounded or stops it; the
      nightlies per 12ax_close/expected_nightly_20261226.md; the pre-tag list as D7's
      reading has it, said not to be a recount; the other bullets as that block has
      them. Its Scratch bullet begins "- **Scratch:**" and names in backticks exactly
      four clones, `12aq-close/recount_clone`, `12at-close/recount_clone`,
      `12au-close/recount_clone` and `12av-close/recount_clone`; the 12ax scratch
      directories are named there with a trailing slash and no backticks. Then
      "12ay's first items, in this order": 12ay-OPEN, by the script; then what the PI
      rules next.
  D16. The lane line (the form's 2f), ~/scratch/12ax-close/lane_line_12ax.txt, in the
      form of 12aw_close/lane_line_12aw_r918.txt, its "+" lines' content the
      closure's: the closeout commit and its parent; the plan's sha256, bytes and
      lines; the log ending at R924; one read and two slow-lane units landed, no row
      closed, 201 rows by arithmetic on the 12av recount and not recounted; no def
      changed under engine/ REACHED; three gates, 1160.13 s with nothing beside it,
      1222.87 s and 1299.66 s confounded; the series twenty-seven, twelve confounded;
      the band for 12ay; four stops and four errors of the architect's; fix units 41,
      done 41; P1 closed; pins unchanged; eighteen held files in no backup;
      `12ax_close/expected_nightly_20261226.md` governs the nightlies while the engine
      tree is `d585949`'s; next, 12ay-OPEN. Not applied.
  D17. The look-up (R924(b)), a step of this closeout only, made once, after 1S and
      before the closeout commit, its result written to
      12ax_close/model_lookup_12ax.txt. The digest looked up is the one in the second
      "starting runner" line of 12ax_U2B/ollama_window_12ax_u2b.txt, read from that
      file by program. By GET /api/tags and POST /api/show alone, the installed model
      whose record names that file is found, the model the gate's after-read found
      resident being tried first. Never: generate, chat, pull, create, copy, delete,
      or a run of any model. The file holds the time of the read, the digest, the
      name found or the words "not established" with what was tried, and whether
      that name is found as a fixed string in a file tracked under engine, tests,
      scripts, analysis or review_specs at d585949. EXPECTED: the model resident
      after the exit, which this repository names nowhere. A name this repository
      names is the report's first finding; the closeout goes on (R924(b)).

TIMING: valid from issue. The issue time is the PI's message stamp, Friday 2026-12-25
  12:44 America/Los_Angeles (UTC-08:00), which is 20:44 UTC on Friday 2026-12-25; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 75 minutes before
  one opens: STOP, write nothing. At step 0, if the repository's logs/ holds a nightly
  log dated 2026-12-26 or later: STOP, write nothing, and say so; that nightly ran on
  an engine tree whose expected file this brief has yet to write, and the architect
  reissues this brief with it predicted. Within 15 minutes of an opening no commit is
  made: hold with the work on disk and report. Every date and opening is read from
  date -u. The block's transcribed date and the note's date are the item-0 commit's
  UTC date; the block's made date is the ruling's own, 2026-12-25.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 909f59b18ca98fde9c8b676126b3056fad1f2133):
    R1. Its parent 077292c10953919863a6f750110ee2179fe12fe5. The plan: sha256
        cd7e0885be84a9a6ec6a558d80e33e74b27a568eadb13794e60d717f93ffa4fc, 5338985 bytes,
        33660 lines, last line "The decision log in this file ends at R923.", last block
        321; 87 of its lines hold the closing mark; 219 are six-cell rows whose first
        cell begins "INT-"; 38 begin "*Dated ", and 6 of those begin
        "*Dated line, no note (R869(c), SL2), ". The row of INT-j12-8 is there once as
        a six-cell row, at line 642, without the closing mark.
    R2. The architect's dry run of item 0 on a copy, the date 2026-12-25, the brief file
        and the notes program and its output stand-ins, the note put in by the
        architect's own program: r924.txt written from Section 1's text hashed to
        Section 1's value; one line differed in place and was its old line with the
        note put in before its closing " |"; the lines holding the closing mark stayed
        87; the append printed "appended Block 322 (R924): +115" and --check-plan
        "Block 322 (R924): byte-identical True; generated 12718 B, plan 12718 B"; the plan
        then had 33775 lines and 5353256 bytes, the whole file with its line ends; git
        diff --numstat read 116 and 1. Its sha256 is not carried: it holds the date.
        The terms of 1e were run on it through checklib.py at the pinned bytes with
        this brief's real text staged; what held and what was not run is in X1.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs, codebook_spec and repo_state on that dry run, committed in a scratch
        clone, with --close-dir 12aw_close and 1S's values. Together they printed:
        sixteen READING lines in regeneration, the first between the markers and
        fifteen that begin "READING regeneration | was Named by:" and only append ids
        of rulings after R905; three DIFF lines in diffs, one for each of the bases
        2216d99, 977c499 and f4a5586, because the engine paths changed at 3d0bbda and
        at d585949; and one DIFF line in repo_state that begins as the second pair of
        markers has it, for the same reason. The sixteen regeneration lines, in order,
        each with its line end, hash to
        c3095274b77a561d2494e666a4a744650b3a0519b505ccfc81a9561f5f5819b9; they hold no
        date. The three diffs lines, each with its line end, were 777, 5796 and 11086
        bytes, sha256
        ed8ec13e9322f433c83c60aca5400258509f697e901a739ea122783f82d514bb,
        585d2ef2ce6e0a11d2cbdad97c475aeb3ec9d1529dccb47724be879b9fbc5c48 and
        c76604643b5ebf71c80c10f7f9000b8ce221030e8b5f9a00810d80847c64e5a3. A fifth DIFF
        line, ahead of origin, was the dry run's own, the clone not being pushed; the
        box will not print it. The other checks read the box, and the architect did
        not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 102, Tier B 8, 110 of 2382 clauses in the log.
        ----- END the predicted Selection line -----
        ----- BEGIN the start of the predicted repo_state line -----
        DIFF repo_state | expected engine tree diff from the close's HEAD ad25d3c '' | source 12aw_close/diff_engine_since_*.txt header | found
        ----- END the start of the predicted repo_state line -----
    R4. The script's own code for a nightly whose tree no reference directory has
        (sl1_check.py, c_nightly, its comment "C3"): one difference and nothing more
        for that nightly. With the HEAD at 3d0bbda the line it prints is, whole:
        ----- BEGIN the predicted nightly line -----
        DIFF nightly | expected 2026-12-25 engine tree of the HEAD it ran on (3d0bbda, reflog) equal to a reference directory's | source R877(c); tried 12aw_close (ad25d3c) | found none
        ----- END the predicted nightly line -----
    R5. 12aw_close/ holds 29 files, lane_line_12aw_r918.txt and r918.txt among them;
        there is no 12ax_CLOSE/ and no 12ax_close/; 12ax_U2B/ holds thirty-three files
        and no r924.txt. The gate walls: 12ax_open/gate_12ax_open/gate_wall.txt reads
        "wall: 1160.131336447 s", 12ax_U2/gate_12ax_u2/gate_wall.txt
        "wall: 1222.867795830 s" and 12ax_U2B/gate_12ax_u2b/gate_wall.txt
        "wall: 1299.661078566 s". 12ax_U2B/gate_12ax_u2b/collected_ids.txt is
        3d88e076d8208ae0ba4538ea400e408248dad4112c9c02bc8794d5e2f469113b, 3876 lines,
        twenty ids more than 12aw_close/collected_ids_12aw_close.txt and none fewer;
        12ax_U2/gate_12ax_u2/collected_ids.txt is
        acc1cfe46cd7e7395828ef13d67ea2fef720087d812dc99b7343b67a7f59e4e8, 3869 lines;
        12ax_open/gate_12ax_open/durations_12ax_open.txt is
        d7370a6b4e939e735632fa975322e1cfacabd7fb7d4408c6bcd684a77366311e. The two
        gates' logs hold the collection and summary lines D10 and its file carry: for
        U2 as D10(a) quotes them; for U2B
        "collected 3893 items / 17 deselected / 3876 selected" and
        "3875 passed, 17 deselected, 1 xfailed, 2 warnings". git diff --stat between
        b29aeb6 and HEAD on the five engine paths ends
        "3 files changed, 407 insertions(+), 2 deletions(-)", and on
        docs/session-reports/tools it is empty. 12ax_U2/12ax_U2.md gives the held file
        of D12 as sha256
        287c02ec8bee52df55778ce6b861e0244725408c920a75a5c95d02cf15a684b0, 1,476 bytes,
        12 lines.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 909f59b18ca98fde9c8b676126b3056fad1f2133 on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree;
        the plan at R1's values; the tools at R890(b)'s pinned bytes; the three form
        files at FORM's hashes.
    B2. In claude-config, after a fetch: no ledger row of this lane is removed or
        altered since 013fcf1546ae6f6b96babd6fea383cc5da207fd3, and this lane's lane
        lines stand, found by content as one run (R663(b)). Everything else there is
        a reading (R922(d)): each commit after 013fcf1 classed by lane, other lanes'
        pending rows counted and named.
    B3. The needle list is present and holds at least one line.
    B4. The row of INT-j12-8 is as R1 has it.
    B5. The held file of D12 is present where D12 names it. EXPECTED, a reading: R5's
        three values; the list records what the box measures.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each beside the box's; the three diffs hashes of R3 are
        a reading, the box's git deciding the lines' exact text; with the commit on
        another UTC date the byte and line figures of R2 hold. Run by the architect
        on the dry run, with this brief's real text staged, and held: O1 on the five
        paths; O2; (ii) by the architect's own lines; O4's append; O5 for its six
        kinds; O3 by files; O8 with stand-in needles. Their controls did not hold, as
        planted. NOT RUN: O8 with the box's needle list, and (vi)'s two controls on
        the note.
    X2. The band, from two-place figures, the full precision governing: mean 1160.04;
        x0.9 1044.038; x1.1 1276.047; inward 1045–1276 s. The reading beside it, the
        last four standard gates of every kind, 1159.15, 1160.13, 1222.87 and 1299.66:
        mean 1210.45; inward 1090–1331 s.
    X3. D7's figures: 87 lines with the closing mark at the item-0 commit; the six-cell
        INT- rows 219 at b29aeb6 and at the item-0 commit.
    X4. D5's 20 and 0; D11's two expected results; retention 23 MATCH and 0 MISMATCH;
        dbchecks_close.txt, pin_tuples_close.json and codebook_spec_sha256.txt
        byte-identical to 12aw_close/'s.
    X5. The rehearsal exits 0 and prints no line of difference, refusal or excuse.
    X6. The script reads the 2026-12-25 health run and prints nothing for it; for the
        2026-12-25 nightly it prints R4's line and no other.
    X7. D10(a): the nightly ran on 3d0bbda; every line of its match line True. D17: the
        name found is the model resident after the gate.

CONTRACT (steps, in order; evidence under ~/scratch/12ax-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; the nightly logs' dates against
    TIMING; pwd and the branch; git fetch in both repositories; B1 to B5; 12ax_CLOSE/,
    12ax_close/ and ~/scratch/12ax-close/ absent, the last then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit), as the form's 1a to
    1f with N1 to N5 and these values.
    1a. 12ax_U2B/r924.txt from Section 1's marker lines.
    1b. One note, on INT-j12-8, appended at the end of the last cell of its row as the
        form's 1b orders, the most recent note of the same row quoted beside it. It
        is between its markers, without the eight leading spaces, on one line:
        ----- BEGIN the dated note of INT-j12-8 -----
        *Note <date> (12ax-CLOSE item 0, R924(c)):* the two findings that the read `12aw_KEYREAD/12aw_KEYREAD.md` calls F4 and F5 were read by the unit's own Phase A (`12ax_U2READ/12ax_U2READ.md`) and worked by the units U2 (`3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609`) and U2B (`d585949b250448786b7dd88a8dd2f19659a9a6c2`), each with its gate, green (`12ax_U2/gate_12ax_u2/`, `12ax_U2B/gate_12ax_u2b/`). F4, the repointing of every `full_text_assets` row of a paper, is read otherwise than R602 has it, on what the read measured (R920(b)): the path on every row of a paper is where that paper's PDF is now, and `verify_downloads` goes on writing it; a row's `pdf_hash`, which it never writes, says which bytes that row's parse was made from; what was wrong is that a replacement passed in silence. Met, as so read: a recorded file that matches none of its paper's stored hashes is reported as replaced, and a checked paper with no stored hash is listed as not compared. F5, a replaced PDF leaving `HUMAN_CONFIRMED` standing, stays open (R921(c), R923(d)): `verify_downloads` clears no field; a replaced paper at `HUMAN_CONFIRMED` or `AI_CHECKED` is listed on each run only until its new file is parsed, and from then the check made of the old file stands with no report. What closes it is a column that binds a check to a file's hash, a question for migration 023 (R920(c)). Standing as before, for a unit not yet made: a file matched to a paper on the key alone, by a bare number or an `EE-` name (R596(d)). The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-j12-8 -----
        The notes program checks each of the note's two full commit hashes against
        the git log: the first's subject begins "fix(acquisition): U2 " and the
        second's "fix(acquisition): U2B ".
    1c. ~/scratch/12ax-close/block322.json: tag R924; transcribed = the commit's UTC
        date; item "item 0 of the 12ax-CLOSE brief"; made_by PI; made_date 2026-12-25;
        session 12ax; sentence form model, followed "12ax-CLOSE brief"; prev_ends R923;
        and the three values between the markers, each without the eight leading
        spaces, on one line:
        ----- BEGIN 322 beside -----
        the note, r924.txt, the notes program and its output and the brief file it orders
        ----- END 322 beside -----
        ----- BEGIN 322 report -----
        the PI's words "Close the session. after this" and "YES" and the 12ax-U2BFIN final report (item 0 `077292c10953919863a6f750110ee2179fe12fe5`; evidence `909f59b18ca98fde9c8b676126b3056fad1f2133`)
        ----- END 322 report -----
        ----- BEGIN 322 report_short -----
        the PI's words "Close the session. after this" and "YES" and the 12ax-U2BFIN final report (item 0 077292c; evidence 909f59b)
        ----- END 322 report_short -----
    1d. 12ax_CLOSE/brief_12ax_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AX-CLOSE line, written before 1b's program runs, which reads it.
    1e. The item-0 check. Item 0 changes one line of the plan in place, appends one
        block and adds four files; it removes nothing.
        (i) O1: the staged set is exactly five: M the plan; A 12ax_U2B/r924.txt; A
            12ax_CLOSE/brief_12ax_CLOSE.md; A 12ax_CLOSE/notes_12ax_close.py; A
            12ax_CLOSE/notes_12ax_close.tsv. O2: nothing else.
        (ii) The note, by hand: HEAD's plan and plan_after_notes.md have as many
            lines; exactly one line differs in place, INT-j12-8's, and its old line
            less its closing " |" is the start of the new line, what follows being a
            space, the note of 1b and " |" (R664(b)). The lines that hold the closing
            mark do not change in number.
        (iii) O4's append: plan_after_notes.md is the start of the staged plan. O5,
            between HEAD's plan and the staged plan: lines beginning "**Block " change
            by one, from 321; lines beginning
            "The decision log in this file ends at R" by one, from 278; lines beginning
            "*Dated ", of which there are 38, by none; the six SL2 dated lines by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the new block line is for 322 and R924;
            the last line is "The decision log in this file ends at R924."; --check-plan
            prints "byte-identical True" and exits 0; r924.txt has Section 1's sha256
            and the brief file 1d's; the numstat is read into the evidence.
        (iv) O3, by files: the three rules files, every tool,
            12aa_SETUP/rules_glosses.json, and every file 12ax_U2B/ and 12aw_close/
            hold at HEAD have HEAD's blob ids (12ax_U2B/ gains one file, and by
            directory O3 does not hold).
        (v) O8, the whole-components rule, with B3's needle list and no other needle,
            over what item 0 adds: the note, the appended bytes, r924.txt, the brief
            file, the notes program and its output, and the five paths. EXPECTED, to
            be measured: no hit. A hit whose whole token the record does not hold =
            STOP.
        (vi) Negative controls on scratch copies: O1 given a sixth path does not hold;
            O4's append given plan_after_notes.md with one byte changed does not hold;
            O5 for "**Block " given a declared change of two does not hold; a copy of
            plan_after_notes.md with the note moved to the middle of its line fails
            (ii); a declared rise of one in the lines with the closing mark fails
            (ii); (v)'s read with one needle's own text planted reports a hit. One
            that does not fail = UNPROVEN = STOP.
    1f. As the form's 1f.

  STEP 1S — The script, once: the run of record. As the form's 1S, with: --close-dir
    docs/session-reports/session-12/12aw_close and no --nightly-ref; the values file's
    expected_head the 1f commit's full hash, its expected_parent
    909f59b18ca98fde9c8b676126b3056fad1f2133, its ruling path
    docs/session-reports/session-12/12ax_U2B/r924.txt with Section 1's sha256, its
    block number 322 with block322.json's object, its band low 1041, high 1271, source
    "R918(b)", its exceptions an empty list. Predicted here, each to be measured:
    P1. Sixteen READING lines in regeneration: R3's Selection line, and fifteen
        "Named by" lines that only append ids of rulings after R905. The sixteen, in
        the order printed, each with its line end, are hashed and set beside R3's
        hash; an unequal hash is a reading where every line is still of these two
        kinds, and the lines are then printed whole.
    P2. Three DIFF lines in diffs, one each for the bases 2216d99, 977c499 and f4a5586,
        and no other line in diffs. X1's hashes.
    P3. One DIFF line in repo_state that begins as R3's second markers have it, its
        found text the --stat of the three files of D2, and no other DIFF line in
        repo_state.
    P4. One READING line in temp_root, if the listing has moved since 12aw_close/'s.
    P5. One DIFF line in nightly, R4's, and no other line in nightly. If the HEAD it
        names is not 3d0bbda the line is still this prediction's kind, and D10(a)
        decides what follows.
    P6. READING lines of the kinds the 12aw-OPEN brief's P2, P4 and P5 name
        (claude_config, the NV_ERR count, the resident models), each only if it has
        moved.
    P7. The SUMMARY line with five differences; exit status 1.
    Every printed line is classed in ~/scratch/12ax-close/sl1_explained_12ax_close.txt.
    STOP before step 2 on any of these: a DIFF line that P2, P3 and P5 do not name, a
    health run's or a second nightly line among them; fewer than those five, unless
    the one missing is P5's and logs/ holds no nightly log dated 20261225; an EXCUSED
    line; a READING line of a kind P1, P4 and P6 do not name; a REFUSED line; exit
    status 0, 2 or 3. Item 0 stands and is reported. Among the leftovers the script
    lists, a claude process that is not this session's is reported with its pid,
    start time and state, and whether it is this lane's; it is not signalled.

  STEP 2 — The closeout commit, as the form's step 2 with D2 to D17, its files under
    12ax_close/ in 12aw_close/'s counterpart names and forms, with D5's durations
    file, D10's two nightly files and its new expected file, and D17's file beside
    them; r918.txt and lane_line_12aw_r918.txt have no counterpart at this commit. In
    2h: O3's files are the three rules files, every tool, and every file 12aw_close/,
    12ax_U2B/ and 12ax_CLOSE/ hold at the item-0 commit; O5's kinds are lines
    beginning "Session 12ax closed " by one, "Expected values at session-12ay open" by
    one and "- **Scratch:**" by one, with "**Block ", "*Dated ",
    "The decision log in this file ends at R" and the six-cell "INT-" rows by none; the
    last line is still "The decision log in this file ends at R924."; --check-plan for
    Block 322 prints "byte-identical True"; the fingerprint IDENTICAL. A band input
    that no ruling entered as clean, D10(a)'s stop, or D14's own term = STOP before
    the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the five paths that passed 1e in one chain, its six
      controls having failed as planted; r924.txt at the architect's hash; the note in
      its row; pushed, level, its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; no recount, and D7's reading stated as one;
      12ax_close/ holding a file of every kind the form's R5 names but the lane-line
      file; the 2026-12-25 nightly read as D10(a); the band as D6; the look-up as D17;
      the rehearsal as D13; 2h's check passed in one chain, its controls having failed
      as planted; pushed, level, fingerprint IDENTICAL, its ledger row committed.
  G4. The lane line drafted, pasted whole in the report, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12ay; a recount; any row or note
  but 1b's one; any edit to the lane list; any rules file; any tool; any edit to a
  committed evidence file; deleting a branch; removing anything under data/; any gate
  or pytest run; any model call; verify_downloads on the live review; a second run of
  record of the script; signalling any process.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ax-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No git
  command is run inside a kept clone (R822(e)). The rehearsal, D14's own term, D17's
  look-up, FORM's name comparison and the claude-process line of 1S are this
  closeout's only.

FINAL REPORT FORMAT: as the form's, with 12ax's names: plain sentences first; that the
  three form files were read whole; FORM's name comparison for each check program;
  step 0's lines; item 0, with the note as written beside its row id and the record's
  form as quoted; 1S with every printed line classed and each prediction not printed,
  P1's hash beside R3's, P5's line beside R4's; D10(a)'s read with the HEAD the
  nightly ran on and its match line; D17's file whole; 2a to 2e with their figures and
  X2 to X4 each as held or not; D7's reading and its count of lines with the closing
  mark; the band with its four inputs and the reading beside it; the rehearsal; 2h's
  check lines by operation and by hand, both scans' results and the controls; the
  closeout commit's hash and parent, its staged names, the plan's final sha256, bytes
  and lines, its ledger commit, the fingerprint line; this session's own process id
  and its start time, every earlier process of this session with its pid, start time
  and state, or "none", and 1S's claude-process line; the lane line pasted whole with
  its sha256, bytes and lines; the clock at step 0 and at the last commit. Then
  findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or TIMING's stop = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an
  unproven control at 1e = STOP before the item-0 commit, the plan put back. A
  pinned-hash mismatch or anything on 1S's stop list = STOP before step 2; item 0
  stands. The band's stop condition, D10(a)'s stop, D14's own term, the rehearsal's
  stop condition as the form states it, or a check that fails, crashes or has an
  unproven control at 2h = STOP before the closeout commit; item 0 stands and the work
  is kept on disk. X1 to X7 are reported and the run continues. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the
  wrap ruling in this session.
  STOP-12AX-CLOSE

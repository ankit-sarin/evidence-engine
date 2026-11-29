CLAUDE CODE

================================================================================
SECTION 1 — RULING (R838, PI ruling 2026-11-29 UTC; not on disk). Transcribed at the
next item 0, not now. The lines between the markers are the byte content of r838.txt
when that item 0 writes it; the architect's hash of that content:
  sha256 de0c84115749f6036dd2f5d6ee2e916928a1d4dab77c1b065515d8874496fcc5,
  4624 bytes, 58 lines, one trailing newline.
================================================================================

===== BEGIN r838.txt =====
RULING [evidence-engine 12ak-R838] — the 12ak-U32A stop before the item-0 commit is correct
  and CC's; the corrected check accepted, on two terms; an architect's error in the briefs'
  issue times; no standing rule; the brief resumes at its item-0 check
STATUS: PI ruling, 2026-11-29 UTC, session 12ak, on architect recommendation, on the
  12ak-U32A stop report (HEAD c42c882565544ac61a0fd942a5c756e1b3133079; stopped before the
  item-0 commit, three files staged, nothing committed). Transcribe at the next item 0, by
  transcribe_ruling.py, in the block after R837's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the stop report, quoted; wrapped lines joined): "Clock 20:22 UTC Sunday, outside
    the window; no 2026-11-30 nightly yet."; "12ak_open/r837.txt: 64e30e25…948f, 7,976 B, 98
    lines, equal to Section 1's hash."; "12ak_U32A/brief_12ak_U32A.md:
    5b6d031665f4ffcba017d41f9e38412442fba38529984eeea4f91538080823f8, 32,806 B, 436 lines."
    (the architect's copy: the same); "Block 235 appended (+109); element order equal to
    Block 219's."; "290 rows (95 / 59 / 136, 0 unclassed), rows in 1, out 0"; "Staged
    numstat: plan +114 / −3; staged plan
    91e05660d5ec5908c7663fae1b0e38b1c2a4a90551de719883891ed0680b8afb, 3,685,193 B, 22,446
    lines."; "The dry run printed RESULT: FAIL (4); every other assertion passed."; "The
    check takes "HEAD's last line beginning *Dated ", which is line 4100"; "The check looks
    for INT-ak12-1 at its HEAD line, 988, in the staged plan. The dated line and its blank
    go in above it, so the row sits at 990."; "the dated line is at :942, and the three "−"
    lines are HEAD's three rows and nothing else (that assertion passed)."
  READ (CC's): the two faults as the report describes them; the proposed correction's two
    changes; that the staged plan reads as intended. The architect cannot read a staged
    tree and accepts nothing of item 0 before it is committed.
  READ (the architect's clone at c42c882): the plan's lines beginning "*Dated " are twenty-two
    units lines at the even lines 898–940, then :3116 and :4100; :940 is the 12ai-CLNA
    line, :941 is blank and :942 begins "**L (12w additions, R707).**". The report's list
    of such lines starts at 930 and is not whole; nothing rests on it.
  INFERRED — expectation (report a mismatch, continue): with the dated line and its blank
    inserted after :941, the staged plan holds HEAD's :940 line at 940, the new line at 942
    and the "L (12w additions" head at 944.

R838(a) — The stop is correct: a check that fails is a stop when the check is at fault
  (R705(d), R763(c)). The cause is CC's, two faults in its own item-0 check: it anchored
  the dated units line on the file's last line beginning "*Dated ", which is not a units
  line, and it looked for a row at its HEAD line number below an insertion. The count so
  far in 12ak: three stops; no pause; five architect's errors, the fifth in (c).
R838(b) — The corrected check is accepted as proposed, on two terms. First, the dated line's
  anchor is the last line beginning "*Dated " that is followed by a blank line and then the
  head "**L (12w additions, R707).**", and the check also asserts that the units line two
  lines above it is HEAD's last units line, unchanged, so the new line's place is tied to
  HEAD and not only to its neighbour below. Second, each closed row is compared at its HEAD
  line plus the number of lines the staged diff inserts above it, that number computed from
  the diff and not written as a literal (R742(b)). No other line of the check changes; its
  diff is quoted in the report. The failed dry run's output is kept unedited and is
  committed with the evidence beside the passing run's (R763(c)). A second failure, or a
  crash, = STOP with the three files still staged.
R838(c) — An architect's error, found by setting the report's clock beside the briefs'. Four
  briefs of 12ak state "issued at" or "the architect's clock read" a time that was an
  estimate and not a reading: 12ak-OPEN-R1 (04:46 UTC, CC's step at 04:44:26), 12ak-OPEN-R2
  (05:15, CC's at 05:14:27), 12ak-U31B (05:50) and 12ak-U32A (20:25, CC's at 20:22).
  Nothing rested on them: every bound in TIMING is read from the box's clock. The briefs
  are record and are not edited. The resume below states the time stamp of the PI's
  message it answers, and names it as that.
R838(d) — Readings. The brief's E3 held as staged: 290 rows (95 / 59 / 136, 0 unclassed),
  rows in 1, rows out 0. This ruling states no standing rule. The brief resumes at its
  item-0 check under the resume below.
===== END r838.txt =====

================================================================================
SECTION 2 — RESUME [evidence-engine 12ak-U32A-R1] under the ruling above, in this block
================================================================================

Same session, same task, same scratch directory (~/scratch/12ak-u32a/). MACHINE: DGX,
~/projects/evidence-engine. 12ak-U32A's PERMISSIONS, PATHS, FORM, ASSUMPTION LEDGER,
CONSTRAINTS, FINAL REPORT FORMAT and CONTRADICTION HANDLING stand, with: Touched gains
12ak_U32A/brief_12ak_U32A_R1.md and the two check-evidence files of R4. The form for a
resume whose ruling is transcribed later is 12aj_U31R/brief_12aj_U31R_R1.md.
TIMING: the PI's message carrying the stop report is stamped 12:27 Pacific on Sunday
2026-11-29, which is 20:27 UTC; this resume was written after it. 12ak-U32A's TIMING
stands: the next window opens at 09:00 UTC on Monday 2026-11-30.

R0. date -u. evidence-engine HEAD c42c882565544ac61a0fd942a5c756e1b3133079 (cat-file -e
    with ^{commit}), level with origin, one worktree; the index as the stop left it:
    the plan staged at sha256
    91e05660d5ec5908c7663fae1b0e38b1c2a4a90551de719883891ed0680b8afb, 12ak_open/r837.txt
    and 12ak_U32A/brief_12ak_U32A.md staged at the stop report's hashes, nothing
    unstaged and nothing else staged. claude-config at
    5338b717a7c0aebc1da8467fa0269f1f69bb72a7 or a descendant, classed as step 0
    classes one, the lane lines one run (R834(b)). A 2026-11-30 nightly, if one has
    run, read as R837(d) states. A mismatch = STOP.
R1. The check, corrected as R838(b) rules and in no other way. Before the edit, copy
    the failed dry run's output to ~/scratch/12ak-u32a/ under a name of its own,
    unedited, and print its sha256. Then the two changes; then the check's diff against
    its failed version, quoted whole. A changed line that is not one of the two
    changes = STOP.
R2. The dry run of the corrected check. EXPECTED: RESULT: PASS, every assertion of
    12ak-U32A's 1f among them, and R838's expectation on lines 940, 942 and 944
    printed beside it. Then 12ak-U32A's 1g as written: <check> && <commit> in one
    line, the fingerprint compares, the push, the ledger row. A failure or a crash at
    either run = STOP, the three files still staged.
R3. Step 2 as written, 2a–2k.
R4. Step 2k with one addition. The read-out's commit also carries this resume as
    pasted, 12ak_U32A/brief_12ak_U32A_R1.md ("CLAUDE CODE" through the
    STOP-12AK-U32A-R1 line, one trailing newline, written once, hashed straight after,
    reported), the failed dry run's output of R1 and the check's diff of R1; the
    staged set is 2k's and those three. R838 is not written to disk.

HANDBACK: Stop and report in 12ak-U32A's format, with R0–R2 added first: the check's
  diff, both runs' result lines, the item-0 commit's hash and parent, the plan's
  sha256, bytes and lines, and the resume file's sha256, bytes and lines. Do not start
  U32's design or build. Await the next brief or ruling in this session.
  STOP-12AK-U32A-R1

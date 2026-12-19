CLAUDE CODE

================================================================================
SECTION 1 — RULINGS TO TRANSCRIBE (R877, R878, R879 and R880; none is in the decision
log)
================================================================================

The four rulings are transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next four blocks of the decision log, in
this order: R877 as Block 275, R878 as Block 276, R879 as Block 277, R880 as Block 278.
The lines between each pair of marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write each file from those lines exactly: same characters, same line
breaks, one trailing newline. Never retype a ruling. The architect's independent hashes:
  r877.txt: sha256 6b71c7106fed140f9be486b9ff71291237f372bf9d787dfb3364702d3a401e3b,
            6060 bytes, 77 lines, one trailing newline.
  r878.txt: sha256 3fc724246f8e7352bff2eef0407becf503a887568532aef4060bd9b8f4b84d0d,
            6428 bytes, 63 lines, one trailing newline.
  r879.txt: sha256 cf0cb0a9dc47cac5f2bf4b255fc677c321dc9cc79c1c09aa3ab888620c5db250,
            6407 bytes, 80 lines, one trailing newline.
  r880.txt: sha256 7c8d5134f18deebf573f8e76dfcc8bda2304dba615bc86b32e1e6fb615c94ffe,
            5739 bytes, 69 lines, one trailing newline.
Inside r880.txt, the two lines that read "----- BEGIN the three options and the recommendation
as put -----" and "----- END the three options and the recommendation as put -----", and the
four long lines between them, are part of the ruling. R878 and R879 were pasted before, with the
12aq-SL1FIX brief and its resume, and CC wrote each to ~/scratch/12aq-sl1fix/; the files of this
open are written from this section, and a cmp against those two scratch copies is a reading
(2a). The block pasted at the 12ap wrap carried a "CLAUDE CODE" header, marker lines and a
HANDBACK around R877; none of those is part of r877.txt.

===== BEGIN r877.txt =====
RULING [evidence-engine 12ap-R877] — wrap ruling: closeout accepted; the band for 12aq
  recorded, 1014–1238 s, as the closeout computed it under R864(a); no stop in the
  closeout; readings; one fix to sl1_check.py carried before J's second run; no standing
  rule; lane line approved on its checks and applied; close now
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  word "wrap" and the 12ap-CLOSE final report (item 0
  82820289960eba65568288e6e83d29f46c0a746e; closeout
  9a66262b3f3d057789c2560583fead87a2f3bdfd). Transcribe at item 0 of 12aq-OPEN by
  transcribe_ruling.py, in the block after R876's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-CLOSE final report, quoted; wrapped lines joined): "Nothing hit a
    stop."; "Commit: 82820289960eba65568288e6e83d29f46c0a746e, ledger 8ab2052. The item-0
    check passed."; "Commit: 9a66262b3f3d057789c2560583fead87a2f3bdfd, child of 8282028,
    ledger 66c478e."; "Its sha256 is
    0b70cd9867ee14be4a54d61bce0fc17f2a69ed7715712f98dc1c3664b3a58485, 4,497,608 B, 27,935
    lines."; "It matched U42's gate line for line: 3,828 passed, 1138.17 s, ids 0 / 0.";
    "rows out 66: P1's 64 plus INT-j12-51 and INT-h12-2;"; "226 rows left, Class 1 / 2 / 3
    = 69 / 33 / 124;"; "2d band (E1 matched): 1014–1238 s, from a mean of 1125.581 s.";
    "drafted in scratch as ~/scratch/12ap-close/lane_line_12ap.txt (009d6e2b…)."; "It
    exited 1: 8 differences, 17 readings changed, 26 lines printed. Every line is
    explained; none is unexplained."; "The script judges each nightly against the one
    expected file in --close-dir.".
  READ (the architect's clone at origin main 9a66262): the two commits in a straight chain
    on b44be72; the plan's sha256 0b70cd9867ee14be…, last line "The decision log in this
    file ends at R876."; 12ap_close/ holding twenty-nine files.
  INFERRED — BLOCKING (verified before R877(e) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (e)'s
    checks. The architect has not read that file; it lies in scratch.

R877(a) — The 12ap-CLOSE closeout is accepted as committed: item 0 8282028 (Blocks 272 to
  274; INT-l12-12 CLOSED; the dated units line recording P1's close; the brief file),
  ledger 8ab2052; the closeout 9a66262 (the closure and the 12aq expected-values block;
  12ap_close/'s files; the new recount, 66 out, 0 in, 226 left; the band computation; the
  new expected-nightly file; SL1's script run beside and compared), ledger 66c478e. E1 to
  E3 held. CC's departures 1 to 3 are accepted.
R877(b) — The band for session 12aq is recorded: 1014–1238 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1125.581 s, of the last four standard gates on this host
  state that entered the series with nothing beside them, 1114.38 (R859(c)), 1114.82
  (R861(b)), 1142.38 (R863(c)) and 1130.74 s (R876(a)), rounded inward. This ruling records
  the band and does not choose it.
R877(c) — The count for session 12ap stands as R876(e) has it; the closeout added no stop,
  no pause and no architect's error. SL1's first validation run (J): every line the script
  printed is explained; its two misses are readings that the 12ap close directory now
  resolves (a tools reference and thirteen held files); its fault is that it reads every
  nightly against the one expected-nightly file of --close-dir. Before J's second run, one
  fix brief makes the script choose the expected-nightly file whose engine tree is the
  nightly's, with a control that fails before the fix.
R877(d) — Carried to 12aq and the plan: the sl1_check.py fix of (c); J's second run beside
  12aq-OPEN, then the adopting ruling and R747(b)'s amendment; the wording batch, the first
  fast package; the five pin rows and the one rehearsal decision after them; INT-g12-1's
  decision, the PI's; R873(c)'s remainders; the architect's proposal on faults in a check's
  own mechanics; R866(h)'s items; the 2026-12-19 and later nightlies against
  12ap_close/expected_nightly_20261218.md while the engine tree is 300d3b6's.
R877(e) — The lane line (~/scratch/12ap-close/lane_line_12ap.txt) is approved as drafted,
  on these checks, each run on the file and printed: its sha256 begins 009d6e2b and equals
  the one the closeout recorded; it has ten lines, five that begin "−" and five that begin
  "+"; its five "−" lines equal this lane's five lane lines in ~/claude-config/primer.md,
  found by content as one run (R834(b)); its "+" lines hold each of 9a66262, R876, U42,
  "41", "P1", "226", 1014–1238 and 12aq-OPEN; the file is printed whole. Any check false =
  STOP before anything is applied, and report what stands. Otherwise apply it as R865(g)
  applied its own: the five "−" lines replaced by the five "+" lines in primer.md, applied
  from the file; primer.md committed with any uncommitted hook row, the staged names
  printed first (R846(b)); push; level. The clock is read by date -u first; inside the
  day's window (R812(a)), hold and say so.
R877(f) — 12aq-OPEN checks claude-config at the commit the wrap leaves, level and clean as
  R862(a) reads "clean", the lane lines found by content. Its item 0 writes this ruling as
  the next block (Block 275) and copies the applied lane-line file into 12ap_close/ with
  r877.txt beside it. It is made by 12ap_open/brief_12ap_OPEN.md's form, against "Expected
  values at session-12aq open", its band line read with (b), with sl1_check.py run beside
  it once fixed (J). This ruling states no standing rule.
R877(g) — Session 12ap closes now. After R877(e) has landed, run /wrap; this ruling
  authorizes /wrap's own commits and pushes and nothing else. The project primer and the
  global primer record the session as the lane line states it. Lane status: closed clean;
  next, the sl1_check.py fix, then 12aq-OPEN. Report the lane-line checks, the lane-line
  commit's hash and parent, the wrap's verdict, and the archive command to be run after
  /exit.
===== END r877.txt =====

===== BEGIN r878.txt =====
RULING [evidence-engine 12aq-R878] — faults in a check's own mechanics, ruled in the PI's
  words "B, and step 1 ride in the `sl1_check.py` fix brief": a small shared library of
  tested check operations, in two steps; step 1 in the fix brief below, beside R877(c)'s
  fix; a full checker decided on a census, not now; no standing rule
STATUS: PI ruling, 2026-12-19 UTC, session 12aq, on architect recommendation, on the PI's
  words "B, and step 1 ride in the `sl1_check.py` fix brief" and the architect's proposal
  of the same day on faults in a check's own mechanics (R876(f), R877(d)). Not on disk:
  written by CC to ~/scratch/12aq-sl1fix/r878.txt at step 1 of the brief below, and
  transcribed at item 0 of 12aq-OPEN, by transcribe_ruling.py, in the block after R877's,
  in the form R737(c) names for a ruling first reaching disk through a later brief.

ASSUMPTIONS IN THIS RULING:
  READ (the architect's clone at origin main 9a66262b3f3d057789c2560583fead87a2f3bdfd): in
    the plan, R763's "check_notes.py hit IndexError on an empty diff line", R830's "The
    line before it filters diff lines with l[:1] in "+-", and the empty string passes that
    test", R844's "the filter l[:1] in "+-" is true for an empty string, so the diff
    output's trailing empty line was counted as a changed line." and R875's "Its filter is
    l[:1] in "+-"."; in 12am_close/check_item0_close_r1.py, "MINUS = lambda l:
    l.startswith("-") and not l.startswith("---")"; in
    docs/session-reports/tools/sl1_check.py
    (86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b), at :156 and at
    :182, "if l[:1] in "+-" and l[:3] not in ("+++", "---")".
  READ (the PI's message stamped 2026-12-19 18:50 UTC, and the architect's message it
    answers): his words in STATUS; the options and the two recommendations as put, quoted
    in (a).
  INFERRED — BLOCKING (verified by the brief below before its fix; false = STOP): the box
    reproduces what the architect measured in its own workspace and not on the box (git
    2.43.0, a scratch repository; three lines removed by git's own numstat, two of them
    beginning with two hyphens; the 12am filter and sl1_check.py's filter each found one):
    a removed line that begins with two hyphens is counted by numstat and found by neither
    filter.

R878(a) — The PI's ruling, in his words "B, and step 1 ride in the `sl1_check.py` fix
  brief". As put, each option and each recommendation on one line, the sub-items of B
  joined to their item:
  ----- BEGIN the options and the two recommendations as put -----
  - **A. Leave it.** Cautions plus §8 rule 9. It costs nothing now. The stop rate continues and the fail-open filter stays.
  - **B. A small shared library with controls.** One tools file holds the operations that have failed: reading a diff's added and removed lines from the diff's own section headers, not from each line's first character; "the staged set is exactly this list" and "these files are unchanged"; the line-count sum, and finding a row after lines are inserted above it; per-commit values from a values file, as SL1's script takes them. Each brief's check is still written for that brief, but reads a diff only through the library. The cost is step 1 in the fix brief, then one read-only census and one build brief after the open, then a one-line standing rule for your approval. You give up two things: a wrong assertion chosen for a brief (R874's kind) can still happen, and a library fault would hit every brief at once.
  - **C. A full checker.** The brief declares what its item 0 adds and removes, and a fixed tool checks it. This removes R874's kind too. I estimate a build comparable to SL1's script, with two validation runs and a tools change whenever item 0 gains an element. Its form has changed at least three times since late October 2026 (R769(b), R777(b), R872(a)).
  **I recommend B.** This is narrower than the shared check I named at the wrap, and I reverse that. The recent check scripts sit in scratch on the box and I have not read them, so I cannot say how many shapes an item 0 takes. The census answers that, and C is decided on it. *Confidence: high for B over A; moderate for B over C.*
  **I also recommend step 1 rides in the fix brief.** It would carry the diff reader, its controls, and `sl1_check.py`'s two filters moved to it, beside R877(c)'s fix. R871(b) fixed the script's known faults before its validation runs, and this is a known fault found before J's second run. It widens R877(c)'s one fix, so it is yours to allow. It stays one tools task with no gate. *Confidence: moderately high.*
  ----- END the options and the two recommendations as put -----
  In it "I" is the architect and "you" is the PI.
R878(b) — B, as ruled, in two steps. Step 1, under the brief below: a new tools file,
  docs/session-reports/tools/checklib.py, holding one operation, the diff reader, which
  takes a unified diff's text and gives each file's removed and added lines by the counts
  in the diff's own hunk headers; its controls, checklib_controls.py, in which each filter
  of record gives a count that differs from git's own numstat on a known bad input and the
  reader gives numstat's count on every input; and sl1_check.py's two diff filters, both in
  c_claude_config, moved to the reader, each with a control. Step 2, after 12aq-OPEN: one
  read-only census of the item-0 and tree checks of record, those in scratch included; then
  one build brief for the other operations (a) names; then the standing-rule line, put to
  the PI in words. Whether a full checker (C) is built is decided on that census.
R878(c) — R877(c) is widened by this much and no further: its one fix brief carries step 1
  beside the expected-nightly fix, both before J's second run, each fault with a control
  that fails before its fix, as R871(b) had it. It stays one tools task: no engine change,
  no gate, no adoption.
R878(d) — Until step 2 has landed and a ruling has adopted it, a brief's check is written
  as its form has it; a brief may order its own check to read a diff through the reader, as
  a term of that brief only. This ruling states no standing rule and changes none: the id
  list, the glosses file and STANDING_RULES.md are untouched at the item 0 that transcribes
  it, asserted by content. The architect's rules are unchanged. Next: the brief below,
  which stops for the PI; then 12aq-OPEN.
===== END r878.txt =====

===== BEGIN r879.txt =====
RULING [evidence-engine 12aq-R879] — the 12aq-SL1FIX stop before the step-5 commit:
  correct; the fault is CC's, in its own commit check; the corrected check accepted on
  stated terms; the chain run again on the eight staged paths; readings; two errors of the
  architect's in the brief; no standing rule
STATUS: PI ruling, 2026-12-19 UTC, session 12aq, on architect recommendation, on the
  12aq-SL1FIX stop report. Not on disk: written by CC to ~/scratch/12aq-sl1fix/r879.txt
  now, and transcribed at item 0 of 12aq-OPEN, by transcribe_ruling.py, in the block after
  R878's, in the form R737(c) names for a ruling first reaching disk through a later brief.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-SL1FIX stop report, quoted; wrapped lines joined): "Item 0 is
    committed and pushed. The eight step-5 paths are staged and not committed, and the
    database fingerprint compares IDENTICAL."; "One assertion of 17 in check_step5.py:
    "staged sl1_check.py is the bytes controls_12aq_sl1fix.txt names". It searches the
    table's first line for sl1_check.py sha256 <hash>, but that line says script sha256
    6a361bbf…."; "The other 16 assertions passed."; "F1, F2 and F3 differ from numstat in
    14, 2 and 4 of 14 rows; the reader is EQUAL in all 14."; "All six fail on the unfixed
    script and pass on the fixed one."; "Controls 1–6 give the same outcomes on both
    scripts."; "The committed controls file stops at control 7 (E1)."; "over the staged
    files it held nothing out".
  READ (the architect's clone at origin main 74df889d8a5bc55966d315820c6d107f24854866): the
    item-0 commit, child of 9a66262b3f3d057789c2560583fead87a2f3bdfd, one path added,
    12aq_SL1FIX/brief_12aq_SL1FIX.md, byte-identical to the architect's copy (sha256
    ab5c8a2dc93d8d60e503dddfe70df3dca2e6c58cc81dd4925cad36a030a34fb0, 36297 bytes, 446
    lines); in sl1_check.py at 9a66262, :127, engine_base takes "next(f.name for f in
    sorted(r.close.glob("diff_engine_since_*.txt")))", the first by name; in
    controls_12ap_openscript_c.txt, the line the brief's R4 quoted is the second-to-last.
  INFERRED — BLOCKING (verified by the corrected check of (b); false = STOP, nothing
    committed): the staged sl1_check.py's sha256 is the one the first line of
    controls_12aq_sl1fix.txt names for the script, as the report reads it ("The staged
    sl1_check.py is 6a361bbf…, the same hash the table gives."), and the index holds the
    eight paths as they stood at the stop. The architect has read none of the eight: they
    are staged on the box and not at origin.

R879(a) — The stop is correct (R705(d), R763(c)): nothing was committed on a failed check.
  The fault is CC's and lies in its own commit check: check_step5.py looked in the table's
  first line for a label that the table, which CC had also written, does not carry. On the
  report's evidence the staged work is not at fault. The brief's design is the architect's
  and made the fault possible: it had the check take a hash out of a table's first line and
  left that line's wording open. The count so far in 12aq: one stop, this one, CC's; two
  errors of the architect's, in (c)(i), which stopped nothing.
R879(b) — The corrected check is accepted on these terms. Its one failing assertion reads
  the script's sha256 from the first line of controls_12aq_sl1fix.txt under the label that
  line carries, and compares it with the sha256 of the staged sl1_check.py. No other line
  of check_step5.py changes. The diff of the corrected check against the stopped one is
  printed whole, and the stopped check is kept under its own name. One dry run; then the
  chain, <check> && <commit>, one line, on the eight staged paths as they stand: nothing is
  restaged, regenerated or edited first. Then the brief's step 5 to its end: fingerprint
  --compare before the push; push; level; --compare after; the ledger row. A failure or a
  crash of the corrected check = STOP, nothing committed. The clock is read by date -u
  first; inside a day's window, or within fifteen minutes of its opening, hold and say so.
R879(c) — Readings and dispositions, no row.
  (i) Two errors of the architect's in the brief, found by CC, stopping nothing. R4 said
    the table "ends" with a line that is its second-to-last. T2 said "the newest by name,
    as today" of a file that engine_base takes first by name. The code and the record
    governed, as the brief has it. R1's nine files are the tracked ones; the box's tools/
    also holds an ignored __pycache__/, which a clone cannot show.
  (ii) CC's departures are accepted as reported: the SORT passages and the --part argument
    named after their steps and not before; controls 1 to 6 judged again from their records
    by two scratch helpers, reconstruct_3b.py and merge_controls.py, which stay in
    ~/scratch/12aq-sl1fix/ and are not removed; engine_base's first-by-name kept; the order
    of a nightly's checks in the record; a log with no Run line given C3's line, which C3
    orders; the script's changes beyond C5's two places (one import, engine_base's
    parameter, three helpers, the refusal for a named directory), accepted on the report's
    description as what C1 to C5 need; the new controls' own copy of the rule for the HEAD
    a nightly ran on; the reader's corrected message; the diffs given by path in the report
    and whole in the read-out.
  (iii) The architect reads both diffs whole from origin before the 12aq-OPEN brief is
    written. A finding there is a new brief's and does not reopen this commit.
  (iv) Carried to step 2 of R878(b): F1 also counts a diff's file headers; .splitlines()
    also splits at a form feed, which no case of 2a covers; and this stop's kind, a value
    read out of a line of a table by a pattern.
  (v) E1 is confirmed: the committed controls file stops at control 7 today, and controls 8
    to 44 were reached on neither script. What it needs before it can run against
    12ap_close/ is listed in the read-out. Whether it is re-based before J's second run is
    the PI's to rule, and is put to him beside this ruling.
R879(d) — This ruling states no standing rule and changes none. After the step-5 commit and
  its ledger row, report as the brief's FINAL REPORT FORMAT has its item (5), with the
  corrected check's diff, and stop. Do not use the script for an open. Do not start
  12aq-OPEN.
===== END r879.txt =====

===== BEGIN r880.txt =====
RULING [evidence-engine 12aq-R880] — the 12aq-SL1FIX fix accepted as committed; J's second
  run, ruled in the PI's words "Run beside 12aq-OPEN as planned, and re-base the controls
  right after the open."; the architect's reading of the diffs; one error of the
  architect's in R878's STATUS; no standing rule
STATUS: PI ruling, 2026-12-19 UTC, session 12aq, on architect recommendation, on the PI's
  words "Run beside 12aq-OPEN as planned, and re-base the controls right after the open."
  and the 12aq-SL1FIX final report (item 0 74df889d8a5bc55966d315820c6d107f24854866; the
  fix e0175ee795d0b01ac943a6f4c0d080a0be770e37). Transcribe at item 0 of 12aq-OPEN by
  transcribe_ruling.py, in the block after R879's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-SL1FIX final report, made after R879, quoted; wrapped lines joined):
    "I committed and pushed the step-5 work as e0175ee, under R879(b)."; "the corrected
    check passed 17 of 17 before the commit"; "The fix changed two lines, not one.";
    "claude-config 7532482 "ledger: rows through 2026-12-19T21:03:02Z", one row
    (e0175ee),"; "My first fingerprint compare before the push named venv/ instead of
    .venv/, so it never ran (rc 127) and read nothing.".
  READ (the architect's clone at origin main e0175ee795d0b01ac943a6f4c0d080a0be770e37):
    that commit is the child of 74df889d8a5bc55966d315820c6d107f24854866 and changes eight
    paths, two modified and six added; of docs/session-reports/tools/, the plan and the
    five engine paths, only sl1_check.py, sl1_check_controls.py, checklib.py and
    checklib_controls.py differ from 9a66262; sl1_check.py is
    6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162 and checklib.py
    2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; both diffs read
    whole; controls_12aq_sl1fix.txt reads "new controls 6: unfixed PASS 0, UNPROVEN 6;
    fixed PASS 6, UNPROVEN 0" and checklib_controls_12aq_sl1fix.txt "checklib controls:
    HOLD".
  READ (the PI's message stamped 2026-12-19 21:04 UTC, and the architect's message it
    answers): his words in STATUS; the three options and the recommendation as put, quoted
    in (b).
  INFERRED: none that a clause below rests on.

R880(a) — The 12aq-SL1FIX final report is accepted as committed: the fix e0175ee, ledger
  7532482. CC's departure is accepted: two lines of the check changed where R879(b) named
  one assertion, and both lines are that assertion's. The first fingerprint compare, which
  named venv/ and never ran, is a reading (R656(d)); the compare of record ran before the
  push. The architect has read both diffs whole from origin, as R879(c)(iii) orders: the
  script's changes are what the brief's C1 to C5 name, and no finding needs a brief. One
  reading, carried to the brief of (c): for a nightly whose reference was chosen, the
  script's tree line now compares True with True and can no longer differ; the choice by
  tree makes that comparison before it.
R880(b) — J's second run: the PI's ruling, in his words "Run beside 12aq-OPEN as planned,
  and re-base the controls right after the open.". As put, each on one line:
  ----- BEGIN the three options and the recommendation as put -----
  1. **Run beside 12aq-OPEN as planned, and re-base the controls right after the open.** The run counts as J's second only if every control then fails as planted on the same script bytes. If the script has to change, the open run is repeated at 12ar-OPEN. This relaxes J from "before the run" to "before adoption" and costs one tools brief after the open.
  2. **Re-base the controls before the open.** This keeps J to the letter. It puts a second tools brief ahead of a session that is not yet opened and verified, and it must work on a scratch copy, because `12ap_close` gets its lane-line file only at the open's item 0.
  3. **Run the script at 12aq-OPEN as a reading only.** J's open run moves to 12ar-OPEN. This keeps J to the letter and adoption slips a session.
  I recommend 1. *Confidence: moderately high.*
  ----- END the three options and the recommendation as put -----
R880(c) — What (b) orders. sl1_check.py and checklib.py, at the two hashes of this ruling's
  READ, are run beside 12aq-OPEN with --close-dir 12ap_close, and the printed lines are
  compared line by line with the open's own steps. Right after the open, one tools brief
  re-bases the script's controls, so that each takes its fixtures from its arguments and
  the files it reads, and runs every one of them. The open's run counts as J's second only
  if every control then fails as planted on those same bytes of the two files. If either
  file has to change first, the open run is repeated at 12ar-OPEN. For this run only,
  R870(b) J's "before either run" reads "before the adopting ruling". The adopting ruling
  waits for that brief's report.
R880(d) — An error of the architect's, stopping nothing: the STATUS of R878 and of R879
  each names for its block the form R737(c) gives a ruling whose text first reached disk
  through a later brief's paste. Neither ruling is such a one. Each was written to scratch
  from its own paste, R878's with the 12aq-SL1FIX brief and R879's with that brief's
  resume, and no resume carried either in substance. Blocks 276 and 277 are transcribed in
  the form of a ruling followed in its paste by a brief, as Blocks 275 and 278 are: the
  12aq-OPEN brief, whose Section 1 carries the four texts. The texts of R878 and R879 are
  not edited (R102). The count so far in 12aq: one stop, R879's, CC's; three errors of the
  architect's, R879(c)(i)'s two and this one.
R880(e) — This ruling states no standing rule and changes none. Next: 12aq-OPEN, below;
  then the brief of (c).
===== END r880.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aq-OPEN] — session 12aq open: pre-check (the 12ap close and wrap claims
  and the two 12aq-SL1FIX commits against disk; the between-session readings), the scheduled-job
  reads from the 2026-12-19 pair on, item 0 (R877 to R880 as Blocks 275 to 278 by
  transcribe_ruling.py; the 12ap lane-line copy; no change to a rules file; no plan line but the
  blocks; this brief committed as pasted), the reference files read against the open check's
  readers, session_open_check.py plus the explicit steps, sl1_check.py run once beside them and
  compared line by line (J's second run, R880(b)), the gate as a unit against 1014–1238 s, the
  evidence in a commit of its own.
PURPOSE: Open refactor session 12aq on origin main and leave a verified base for the tools brief
  R880(c) orders after it. Mixed: two docs commits, git, one standard pytest gate. No engine,
  test, script, spec, codebook, rules-file or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that ran 12aq-SL1FIX and stopped after its resume report, continuing. If this
  is a fresh session instead, say so before step 0 and go on: no step rests on session memory.
  If this block as pasted does not end with the line STOP-12AQ-OPEN, it arrived cut off: write
  nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12aq_open, launched by
  docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd. Touched:
  docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 275 to 278 appended by the tool; nothing else);
  docs/session-reports/session-12/12ap_close/ (at item 0, two new files, r877.txt and
  lane_line_12ap_r877.txt; the job-read files at step 4; no file already there is changed); a
  new directory docs/session-reports/session-12/12aq_open/ (at item 0 r878.txt, r879.txt,
  r880.txt and brief_12aq_OPEN.md; at step 4 gate_12aq_open/, gate_launcher_stdout.txt,
  hold_snapshot.txt, between_sessions_read.txt, sl1_printed_12aq_open.txt and
  sl1_compare_12aq_open.txt, each file of these unless D12 holds it out); ~/scratch/12aq-open/
  (new); the claude-config ledger (one commit per evidence-engine commit); git push on both
  repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12ap for 12ao and
  12aq for 12ap (so: every file already in 12ap_close/, with no exception; every earlier close
  or open directory; ~/scratch/12ap-*/ and ~/scratch/12aq-sl1fix/ read and copied from, never
  edited); every line the plan holds at HEAD (none is edited or removed, and no dated line is
  added); the three rules files, 12aa_SETUP/rules_glosses.json and CLAUDE.md (not one byte);
  every file under docs/session-reports/tools/ (run, never edited; sl1_check.py and checklib.py
  stay at R9's bytes, R880(c)); every file of 12aq_SL1FIX/; every clone under ~/scratch (named
  and tested from outside; not entered, and no git command run inside one, R822(e)) but the one
  3c makes, and every other entry of ~/scratch (nothing deleted, moved or cleaned; none entered
  except where a step names it); the thirteen held files of V7 and the eight files R15 lists
  beside them (hashed where they lie; not opened, not copied, not quoted, not committed); every
  home folder of another lane (not read, and not named in any file this open commits);
  ~/claude-config/skills/.trash/ (not this lane's: not opened, not listed, not moved, removed or
  staged, R846(b)); the health job, its script, its schedule and every file of the lane that
  owns it (read, never edited); ollama.service (read by systemctl show; no restart, no stop, no
  pull, no model call; of its environment nothing is printed but the one assignment that begins
  "OLLAMA_KEEP_ALIVE="). Both provider key names are set in this shell: no value is read
  (R855(f)), and every test and probe runs with both removed from its environment.

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R877(f)): 12ap_open/brief_12ap_OPEN.md (sha256
  3c0d371c3ce760ea36b3a494dd4116a674f46f0749da028fbe5f4ba6b7a3763a, 1102 lines) is this brief's
  form; it had no resume. Its own FORM paragraph names 12ao_open/brief_12ao_OPEN.md, and through
  it the twelve files that brief is written on, each with its sha256 and line count, the 12af
  open brief holding the steps' full text. The architect re-computed the thirteen at HEAD and
  each equals the value those paragraphs give. Verify the thirteen hashes and read the eleven
  briefs' Section 2s and the two resumes' Section 2s whole before step 0. If any of the thirteen
  is not read whole, say so before step 0 and not after the work (R835(d)). Each step below is
  the step of the same number, 12af's text read through the deltas of 12ag to 12ap in order,
  with this brief's values in place of theirs; this brief states only what differs. Quote the
  step before running its counterpart. The record of the 12ap open is the model for each file
  this open writes: item 0 0352e3e6d4578f55b58f788bcb63576cf7186a72, evidence
  79b26778dfb1ef3226e6c87a5d03b443e4eccc11, and ~/scratch/12ap-open/. Where a form and this
  brief disagree, this brief governs; where either disagrees with a tool or the record, the tool
  and the record govern and the difference is a finding (R732(a)). The deltas from 12ap's brief:
  D1. Four rulings, R877 to R880. None states a standing rule and none changes a rules file:
      12ap's D16, 0i, 2c3, I9 and E14 have no counterpart, and the three rules files are
      asserted byte-equal to HEAD's (2e). Item 0 writes no line into the plan but the four
      blocks, and no dated line: the 12aq-SL1FIX report is accepted by R880(a), a full ruling,
      so SL2's dated line (R872(a)) is not written. Two models (R732(a)): for four blocks in one
      commit, the most recent commit that appended more than one, the 12ap closeout's item 0
      82820289960eba65568288e6e83d29f46c0a746e (Blocks 272 to 274: the order of the appends,
      each block's "beside" naming the others, the commit message); for a wrap ruling's
      lane-line copy and everything else, the 12ap open's item 0.
  D2. 0f reads the 12ap session (V3) and, if this session is the one that ran 12aq-SL1FIX, names
      this session as that one from its own record. 12ap's wrap printed a clean verdict, as
      unified plan v114 carries it, so 12ap's one read more has no counterpart and 0f is the
      form's.
  D3. Job reads: the 2026-12-19 pair, then every job after it. 12ap_close/ holds job files for
      2026-12-18 and no later date (R4). The nightly's model is 12ap_close/'s own, read on this
      engine tree. The weekday of each date is read from the log and from date, never from this
      brief; a Sunday by UTC is a sweep day and every other day a light-check day (R813(b)). No
      line of any log is predicted here.
  D4. 0h keeps the form's (i) to (viii) with this brief's values. (iv) is every clone under
      ~/scratch, listed from outside and counted, beside the twenty-three of 12ap's V6 and
      whatever 12ap and 12aq-SL1FIX added (V6); the count is a reading. (vii) is written to
      ~/scratch/12aq-open/lane_models_read.txt and to no other file, never committed. (viii) is
      the thirteen held files, hashed where they lie against 12ap_close/held_files_close.txt,
      and with them the eight files R15 lists beside them, hashed the same way and not opened.
  D5. The job-read files, r877.txt and the lane-line copy go to 12ap_close/, as 12ap's went to
      12ao_close/. r878.txt, r879.txt and r880.txt are 12aq's own and go to 12aq_open/, as
      12ap's rulings lie in 12ap_open/.
  D6. The form's D6, as written.
  D7. The engine tree changed once in 12ap, at 300d3b65389cb2666f1e79bef74252ee060ac809 (U42),
      and not since. Every comparison 12ap's brief made against 7bfb5c8's tree is made here
      against 300d3b6's (R8), and the nightly's expected file is
      12ap_close/expected_nightly_20261218.md (R10).
  D8, D9, D11, D12 and D15. The form's, taken up again as written, task-only for this open.
      D12's negative control reads ~/scratch/12ak-open/hold_snapshot.txt, still a held file
      (R15). D12's read also covers the two sl1 files of D19 before step 4.
  D10. The retention reference is 12ap_close/retention_close.txt (R13(a)).
  D13. The form's D13 stands: item 0 moves no row and no dated line, so the recount's own
      expectation holds (R7, E2).
  D14. The item-0 check is written new for this brief (R794(i)) from what this item 0 adds and
      removes, and not by replacement from an earlier check. Item 0 adds four blocks to the end
      of the plan and six files; it removes nothing; it leaves every other tracked file as HEAD
      has it. So the check's assertions are 2e's and no others. Task-only, under R878(d): the
      check uses no filter over the lines of a diff's text. It reads bytes, git's own
      name-status and numstat output, and git's blob ids; if it must read a diff's lines it
      reads them through docs/session-reports/tools/checklib.py's read_diff and through nothing
      else. It reads no value out of a line of another file by a pattern where it can compute
      the value itself (R879(c)(iv)). If a part of it is nonetheless made from an earlier check
      by replacement, the form's D14 binds that part: read whole, its diff against its model
      printed, every literal listed beside its 12aq source.
  D16. No counterpart (D1).
  D17. The form's D17, with this open's carried values (V1, V2): the lane-line commit's full
      hash, its parent and the lane-line file's sha256 and lines are carried from the 12ap
      wrap's report through unified plan v114 and were not set beside a line the author read.
      They are expectations (E13) and gate nothing. The stops rest on what the box proves: the
      closeout's ledger commit, which R877 quotes ("ledger 66c478e"); the chain from it to HEAD,
      classed (0d); this lane's lane lines in primer.md by content (R834(b)); the lane-line file
      by its content (0e).
  D18. New. HEAD is not the closeout: two commits of 12aq-SL1FIX stand on it (R1b). They change
      no engine path, no plan line and no rules file; they add 12aq_SL1FIX/ and two tools and
      change two tools. So: 0b's HEAD and parent are R1b's; the plan's "Expected values at
      session-12aq open" is read with R2's list; the tools' hashes are R9's; and of the four
      diff files of 12ap_close/, the three on engine paths must match at 3f and the fourth,
      diff_tools_since_84339c2.txt, is expected to differ by those two commits and by nothing
      else (E16), a reading and no stop.
  D19. New. SL1's script, beside (R870(b) J; R876(f); R880(b), (c)), at 3b2: after 3b and before
      3c, sl1_check.py is run once from the repository root at R9's bytes, checklib.py beside it
      at R9's bytes, with --close-dir docs/session-reports/session-12/12ap_close, --values a
      file written to ~/scratch/12aq-open/ for this run, and --record under
      ~/scratch/12aq-open/. No --nightly-ref is given: 12ap_close/ is this tree's own reference.
      The values file, in sl1_values_template.json's keys: expected_head the 2f commit and
      expected_parent R1b's HEAD; ruling 12ap_close/r877.txt with Section 1's hash; block 275
      with block275.json's metadata as 2b composed it; band 1014 and 1238, source "R877(b)";
      exceptions an empty list. No exception is given because the script excuses a whole check
      by its name: excusing "diffs" for E16 would also excuse an engine-path difference. The
      script's first run, at the 12ap closeout, is the model: 12ap_CLOSE/brief_12ap_CLOSE.md's
      D9 and 12ap_close/sl1_compare_12ap_close.txt with sl1_printed_12ap_close.txt. Then the
      comparison, line by line: every difference steps 0 to 3b found, the script printed; every
      line the script printed is a difference one of those steps found, or a reading explained
      by committed work or by this brief (E16 among them). The printed lines go to
      ~/scratch/12aq-open/sl1_printed_12aq_open.txt and the comparison to
      sl1_compare_12aq_open.txt, in the model's form, its header naming the sha256 of
      sl1_check.py and of checklib.py as hashed straight before the run, the exit status and the
      counts of DIFF, EXCUSED and READING lines; both are committed at step 4 unless D12 holds
      one out; the record stays in scratch (R870(b) H). A difference the script missed, a line
      nothing explains, exit 2 or exit 3 is a finding, reported whole, and not a stop: the
      open's own steps govern. The script is not edited and not run a second time, with one
      exception: exit 2 on a fault of the values file this step wrote is corrected in that file,
      said so, and the run made once more. This run covers one ruling file and one block of the
      four; that is a reading for the adopting ruling.

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-19 13:04
  America/Los_Angeles (UTC−08:00), which is 21:04 UTC on Saturday 2026-12-19; it is that stamp
  and not a reading of the box's clock (R838(c)). Valid outside the day's window (R812(a)):
  09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on Sunday, by UTC day. If the clock at
  step 0 is inside a day's window, or within 30 minutes before one opens, STOP at once, write
  nothing and say so. The gate must exit before the next opening of a day's window: if step 3e
  cannot launch by 30 minutes before that opening, the hold included, STOP before 3e and report;
  item 0 stands. (Run on 2026-12-19 after 10:35 UTC, or on 2026-12-20 before 06:30 UTC, that
  opening is 07:00 UTC on Sunday 2026-12-20 and the launch bound 06:30 UTC that day. Run after
  10:35 UTC on 2026-12-20, the opening is 09:00 UTC on Monday 2026-12-21 and the bound 08:30 UTC
  that day.) If the clock reaches 15 minutes before an opening with a commit pending, hold with
  the work on disk uncommitted and resume after 10:35 UTC, as the form's TIMING. Every date,
  weekday and opening is read from date -u and the logs, never from this paragraph. Each block's
  transcribed date is the item-0 commit's UTC date, read at commit time beside the day boundary
  (R775(a), (d)); its made date is the ruling's own (2b).

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-CLOSE final report, as R877 quotes it in Section 1): the closeout is
    9a66262, its parent item 0 8282028; their ledger commits in claude-config, 66c478e and
    8ab2052; the plan 0b70cd98…8485, 4,497,608 B, 27,935 lines; 226 rows left (69 / 33 / 124);
    the band 1014–1238 s (R877(b)); the lane-line draft ~/scratch/12ap-close/lane_line_12ap.txt
    (009d6e2b…), not applied when that report was printed.
  MEASURED (the 12aq-SL1FIX stop and final reports; R879 and R880 quote the first three in
    Section 1): item 0 74df889 and the fix e0175ee, pushed; claude-config then at 7532482, one
    ledger row for e0175ee; the database fingerprint IDENTICAL; ~/scratch/12aq-sl1fix/r878.txt
    and r879.txt each at Section 1's hash when CC wrote it.
  READ (the architect's clone of origin at e0175ee795d0b01ac943a6f4c0d080a0be770e37, made after
    the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        0b70cd9867ee14be4a54d61bce0fc17f2a69ed7715712f98dc1c3664b3a58485, 4497608 bytes, 27935
        lines; last line "The decision log in this file ends at R876."; last block 274; no
        "**Block 275.**"; 231 lines begin "The decision log in this file ends at R" (counted by
        grep on that prefix at line start); 33 lines begin "*Dated ".
    R1b. HEAD e0175ee795d0b01ac943a6f4c0d080a0be770e37; its parent
        74df889d8a5bc55966d315820c6d107f24854866; that commit's parent
        9a66262b3f3d057789c2560583fead87a2f3bdfd, the 12ap closeout. git diff --name-status
        9a66262 HEAD lists nine paths: seven added (five files of 12aq_SL1FIX/, tools
        checklib.py and checklib_controls.py) and two modified (tools sl1_check.py and
        sl1_check_controls.py); its shortstat reads "9 files changed, 1685 insertions(+), 57
        deletions(-)".
    R2. "Expected values at session-12aq open" starts at plan line 7337 and its list of first
        items ends at 7373, positions that are readings; the block is found by its first words.
        It is the expected-values source for this open; read it whole at 0c. Seven of its lines
        are read with later rulings and are not contradictions: its HEAD bullet names the
        closeout, and HEAD is R1b's (D18); its decision-log bullet names one wrap ruling to
        transcribe, and item 0 transcribes four (D1); its SL1 bullet names the script at
        86ba16a0…9b2b, and the script is at R9's hash since e0175ee (R879, R880(a)); its
        diff-list bullet's "the tools since 84339c2, 3 files added" is the closeout's figure
        (D18, E16); its claude-config bullet names the closeout's ledger commit, and the
        lane-line commit and two ledger commits of 12aq-SL1FIX come after it (V1); its Scratch
        bullet does not name ~/scratch/12aq-sl1fix/ (V6); its last first-item, the adopting
        ruling, waits for the brief R880(c) orders. Its pre-tag bullet holds at this open (D13).
        This brief repeats a value from the block only where the value gates a stop.
    R3. Rules files at HEAD, unchanged since 0192e88 as the block says:
        docs/plan/STANDING_RULES.md
        e6e985f48ef6a6bad303e1b2e6bdb306822e0ea59f2dbc65ee1dd38e58ec6fb3;
        docs/plan/standing_rules_ids.txt
        dc5a8cfeac329cec864f0cf0fc750fd57ef0671521106059e2011141f59d9a16;
        docs/plan/standing_rules_glosses.json
        4fb78ffe7ae8831fb10f20ee0612fd19b5a5d02e32ebc4f7f5009cdb383c6c89. No regeneration is run
        by this open's own steps; the script of D19 runs one into its record's directory, which
        is its own business.
    R4. 12ap_close/ holds 29 files. None is named r877.txt and none lane_line_*.txt. Its job
        files are for 2026-12-18: health_job_20261218.txt, its header naming its form "light
        check", and health_journal_20261218.txt; nightly_20261218.txt and
        nightly_ids_20261218.txt, read at 12ap-CLOSE on 300d3b6's tree;
        nvrm_this_boot_20261218.txt, which records the three NV_ERR_NO_MEMORY lines this boot.
        The names of record for a sweep day are 12am_close/health_job_20261213.txt and
        health_journal_20261213.txt. The open's one NVRM read takes its name's form from
        12ao_close/nvrm_this_boot_20261217_read.txt. 12ap_U42/gate_u42/ holds 19 files and is
        the gate's model for file names; 12ap_open/gate_12ap_open/ holds 17, two host snapshots
        having been held out there (R866(f)). No 12aq_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12ap_close/r510_12ap.txt reads "b44be72: 218;
        8282028: 218; rows in 0 []; rows out 0 []", its method line "lines starting '| INT-'
        with six ' | '-separated cells, as 12ao_close/r510_12ao.txt's method line". The
        architect's count by that method at e0175ee: 218.
    R6. The block headers that are the models for item 0's metadata: Blocks 272 to 274 (three
        blocks of one commit, each naming the other two first in its "beside") and Block 263 (a
        wrap ruling with its lane-line copy, "on the PI's words "…" and the 12ao-CLOSE final
        report (item 0 <full hash>; closeout <full hash>)", each hash in backticks, the row's
        last cell the same with short hashes and no backticks). transcribe_ruling.py is
        unchanged (R9). The architect rendered and appended the four blocks with that tool on a
        copy of the tree at e0175ee, from Section 1's texts and 2b's values, the transcribed
        date a stand-in: each render exits 0; the four appends add 88, 74, 91 and 80 lines, 333
        together, and remove none; the plan then has 28,268 lines, 235 "ends at" lines and the
        last line "The decision log in this file ends at R880."; six-cell INT- rows 218; 33
        lines begin "*Dated "; each --check-plan prints "byte-identical True". These are the
        architect's readings; the box's own figures govern (I4).
    R7. 12ap_close/recount_12ap_close.py (sha256
        8a4b38fd8515a70ab7acffe63c3f1558696d0bd7674c52903714bf5094082baf) gives its usage in its
        docstring: sixteen arguments, fifteen plans at the fifteen commits it names (d7bafc4,
        8b2c388, 1e15b50, 8659035, 52be363, 95873b5, 2f73fd6, df3e721, 4884bc3, 45980ce,
        7265c08, 0fa9748, 90e4f98, 12f9437, 84339c2) and then docs/plan/ENGINE_REFACTOR_PLAN.md;
        "Writes recount_12ap_close.json beside itself and prints it."; "run this script in a
        scratch clone before a commit (R673(b))". It runs 12ao_close/recount_12ao_close.py
        inside itself on the fifteen plans. It ends "sys.exit(0 if holds else 1)". Its committed
        JSON is 19a05384d332037f3ffb67a88e8d14963127ed1e37e5c33548402167ff2a1e42: "now" rows
        226, class_1 69, class_2 33, class_3 124, without_class 0; fix_units_dated_lines units
        41, done 41; expected_holds true. The architect did not run it: the clone is shallow and
        holds none of the fifteen commits. By the script's text the four blocks cannot move its
        result: no line of Section 1 begins "| INT-", "*Dated " or "**Block ", and none carries
        the mark "**CLOSED**". That is a reading of the script, to be measured at 3c.
    R8. On engine tests scripts analysis review_specs: git diff --stat 300d3b6 HEAD is empty;
        from 84339c2, "4 files changed, 78 insertions(+), 6 deletions(-)", as
        12ap_close/diff_engine_since_84339c2.txt has it. 12ap_close/ also holds
        diff_since_977c499.txt (its last line "39 files changed, 5070 insertions(+), 754
        deletions(-)") and diff_since_f4a5586.txt ("112 files changed, 11627 insertions(+), 1047
        deletions(-)"); the architect's clone does not reach those two commits, so those two are
        not re-computed here. On docs/session-reports/tools from 84339c2: "5 files changed, 1269
        insertions(+)" at HEAD, where 12ap_close/diff_tools_since_84339c2.txt has three files
        (D18). The first line of each of the four files begins "#" and carries the time and HEAD
        of its read, so a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327; transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151; session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4; extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2. Each of the five
        equals the value 12ap's brief gave, so what the forms quote of them stands. Since
        e0175ee: sl1_check.py 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162;
        checklib.py 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1;
        sl1_check_controls.py 898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da;
        checklib_controls.py acaf75f5fc316cabf6dbb1e9f16de9a1538a8784f79377c2c71959e07cfe8ac4.
        sl1_values_template.json is
        370975bf5269eadfb40778b36af0da753137e4060c7636b85d0dd00211464523. By sl1_check.py's text
        (read whole by the architect, with checklib.py): its values file takes one ruling file
        and one block; an exception excuses every difference of the check it names; with no
        --nightly-ref, each nightly after the close directory's last read is read against the
        close directory's own references when the engine tree of the HEAD it ran on is the tree
        of the HEAD that diff_engine_since_*.txt's first line names, here 8282028; it needs
        exactly one lane_line_*.txt in the close directory, which item 0 supplies.
    R10. 12ap_close/expected_nightly_20261218.md is
        b5d7dc2fe4a6b4458eb2a8bebb20a808e40f992b78fc776c6f7d1ac7dfb66bcc;
        12ap_close/collected_ids_12ap_close.txt holds 3,829 lines
        (1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50);
        12ap_close/durations_12ap_u42.txt is
        0c393fa06bf88fdc2dd23690feb96d37d653deb0e212d51a56382c0ec52d1e73. The gate of record on
        this tree, 12ap_U42/gate_u42/gate.log: "collected 3846 items / 17 deselected / 3829
        selected" and "3828 passed, 17 deselected, 1 xfailed, 2 warnings in 1128.12s"; its
        gate_wall.txt "wall: 1130.744702607 s". git ls-files lists 96 files named brief_*.md.
    R12. 12ap_close/host_state_close.txt (sha256
        73d895037565d713d455a22b8fa1d171c071d5108658afce691d539e20404ba1, 27 lines). Its four
        band values: "uname -r: 6.17.0-1032-nvidia"; "python: Python 3.12.3"; "libsqlite3-0: ii
        libsqlite3-0:arm64 3.45.1-1ubuntu2.11 arm64 SQLite 3 shared library"; "nvidia driver:
        580.173.02". Its readings lines give the boot id 28c259b3-9066-4919-9662-d53ab21975ee,
        up since 2026-11-30 00:59:33 UTC; "ollama.service ExecMainStartTimestamp=Mon 2026-11-30
        01:01:23 UTC; MainPID=2743; NRestarts=0; RestartUSec=10s; OLLAMA_KEEP_ALIVE=30m (among 5
        OLLAMA_ values of its environment)"; the health job's crontab line and its script's
        sha256, 42c11f18ba8d3411b79196cc7c39c893ed67331669fc9cc7fa1ae058cd7de50b, both read from
        that file, not from this brief; and "kernel NV_ERR_NO_MEMORY lines this boot: 3", one at
        2026-12-06T07:03:15+00:00 and two at 2026-12-13T07:03:15+00:00. Each is found in the
        file by its words, not by a line number.
    R13. The reference files a section of the open check parses, each read against its reader by
        the architect, the reader's rule run on the committed file:
        (a) retention: the reader takes each line that does not begin "#" and holds " MATCH",
            and splits it into three tokens. 12ap_close/retention_close.txt (sha256
            433a286a35137a436dbbb0c22544053898e74550c8bd430b5959c7a0176175b9, 29 lines):
            twenty-three such lines, each of three tokens; eight paths are relative, ten begin
            "/", five begin "data/". It also holds "# total: 23 MATCH / 0 MISMATCH", "requests:
            10 of 10 equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
        (b) nightly: the reader's pattern and lookups, run on
            12ap_close/expected_nightly_20261218.md, yield "collected 3846 items / 17 deselected
            / 3829 selected"; "3828 passed, 17 deselected, 1 xfailed, 2 warnings"; "pytest exit
            code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's output:
            12ap_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12ap_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763), each the sha256
            12ap's R13(c) gave for 12ao_close/'s. The hashes section takes each path and its
            sha256 from the config (3a).
        (d) probe_scratch: 12v_U37R/requests_index.json (sha256
            ab9f5c3e9471e58fe58658c79fbede4eb8f42d23de55ab83d0e452d382fde805) loads, holds ten
            keys, and every value holds "full_request_file_sha256".
    R15. 12ap_close/held_files_close.txt (sha256
        deb22472de21f442c5cb4fe2676be4c7e2f9e8348091c3067cc467a1268b470e, 26 lines): thirteen
        rows, each "ruling | path | sha256 | bytes | lines"; then a line beginning "# count: 13
        of 13 found where the rulings name them"; then a comment beginning "# beside the list,
        not held files"; then the eight rows it introduces, in the same five cells: the
        lane_models_read.txt files of ~/scratch/12ak-open/, 12al-open/, 12am-open/, 12an-open/,
        12ao-open/ and 12ap-open/, ~/scratch/12ao-u36b/scratch_backup_read.txt and
        ~/scratch/12ap-open/3e_beside.txt; then a comment beginning "# backup (R863(g))". The
        twenty-one rows' values are read from that file, not from this brief.
  READINGS FROM OUTSIDE THE CLONE (unified plan v114, the wrap and the 12aq-SL1FIX reports;
    INFERRED by source; each is the value an item below is checked against):
    V1. claude-config: the closeout's ledger commit, short hash 66c478e (R877's quote); the 12ap
        lane-line commit bc5a239e3f821642fc77b4a598944fae0021d812, primer.md only, its parent
        66c478e, as unified plan v114 carries them from the wrap's report, neither set beside
        the report by the author (D17); then this lane's two ledger commits of 12aq-SL1FIX,
        41e237e and 7532482, as its reports give them. Whether /wrap or another lane committed
        between or after them is not known to the architect; 0d classes every commit.
    V2. ~/scratch/12ap-close/lane_line_12ap.txt, as R877 and unified plan v114 carry it: sha256
        009d6e2b138c673c2ce83bc215d3612cfb7a4ecdefeec2f1c4f716be0e317762, 10 lines; its bytes
        are not carried. Since the wrap applied it (R877(e)), its five "+" lines are in
        ~/claude-config/primer.md as one run.
    V3. CC session b7f37dcd-a06a-4060-a067-5c25d93b0325 (12ap; opened 2026-12-17 19:26 UTC, as
        the plan carries it; wrapped with a clean verdict, exited and archived). Its archive was
        held up by its own stopped "claude --continue" process, which then exited, as unified
        plan v114 records. After it, the one CC session of this lane the architect knows of is
        the one that ran 12aq-SL1FIX on 2026-12-19; its id is not known to the architect. First
        and last entries and archive state are read from the record, never from this line.
    V4. The last jobs read on the record before this open: 2026-12-18's pair, at 12ap-CLOSE. The
        script's reading of the 2026-12-19 nightly in 12aq_SL1FIX/sl1_reading_12aq_sl1fix.txt is
        not a job read of record.
    V5. ollama.service as R12 quotes it; Ollama 0.21.0; nothing resident at the closeout.
    V6. ~/scratch: the ten 12ap directories the block's Scratch bullet names and
        ~/scratch/12aq-sl1fix/, beside those present at the 12ap open and retained/.
    V7. The thirteen held files, not published (R847(e)) and in no backup (R863(g)), at R15's
        thirteen rows.
    V8. The lane-model list as ~/scratch/12ap-open/lane_models_read.txt read it at the 12ap
        open. Whether it has changed is not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before the next step, whatever it is; false = STOP, D11):
    I1. claude-config is at a commit acceptable under R663(b) as R834(b) reads it: the short
        hash 66c478e names one commit there, the closeout's ledger commit; every commit after it
        up to HEAD is classed at 0d with none of the last class; one of them, and one only, is
        the lane-line commit; the repository is level with origin and clean as D6 reads "clean";
        no row of this lane is missing, the rows for 74df889 and e0175ee among those present;
        and the lane-line file's five "+" lines are present in primer.md as one contiguous run,
        in order, byte-equal, the run present once.
    I2. The CC session of V3 is exited with no running process, nothing of this lane survives
        it, no gate-* user unit is loaded, and no CC session of this lane has a record entry
        between that session's last entry and this open's first but the one that ran
        12aq-SL1FIX, which is either this session or exited with no running process. Any other
        session found in that interval is reported with its id, first and last entry, and =
        STOP.
    I3. Every nightly from 2026-12-19's on ran on a HEAD whose engine tree (R8's five paths)
        equals 300d3b6's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends: the plan as HEAD has it is, byte for byte,
        the start of the plan after the four appends (2e), and the numstat's removed count is
        zero, read and not assumed (R766(c)).
    I5. The form's I5, against R12's crontab line and script hash.
    I6. evidence-engine HEAD is R1b's commit on R1b's chain, clean and level; between the
        closeout's push and this open no ref of the repository moved but by the two pushes of
        12aq-SL1FIX.
    I7. Read on the box by each reader's rule (3a2), the parsed reference files give what
        R13(a), R13(b) and R13(d) state.
    I10. The file at V2's path is the lane line the wrap applied: either its sha256 is V2's, or
        0e's (a) and (b) both hold. 0e's (c) is I1's and is blocking in either case.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12ap-open/ still holds the config its passing open check ran on,
        block263.json, the item-0 and step-4 checks and the step-4 scan; ~/scratch/12ap-close/
        still holds block272.json to block274.json and the closeout's item-0 check and its
        values file for the script; ~/scratch/12aq-sl1fix/ still holds r878.txt and r879.txt. If
        one is gone, the committed evidence, the block headers of R6, the briefs and the tools'
        docstrings govern, and what was missing is named in the report.
    E2. The recount exits 0, and its JSON is byte-equal to the committed one (R7, D13).
    E3. The form's E3, with 3 NV_ERR_NO_MEMORY lines this boot before this open's reads (R12).
        The first Sunday after the closeout is 2026-12-20, read from date.
    E4. The gate lands inside 1014–1238 s with no full suite and no encode beside it and no
        hold.
    E5. The host's four band values equal R12's. If one differs the band series restarts: report
        it before the gate and do not match the wall time.
    E6. Every clone 12ap's V6 names is present.
    E7. ollama.service reads as V5 states it, and the five digests equal
        12ap_close/ollama_reads.txt's. A new boot id, service start or MainPID is a reading,
        reported before the gate.
    E8. No file of this open's steps is read from a clone of evidence-engine under ~/scratch
        other than the one this open makes at 3c.
    E9. The thirteen held files read at R15's values, and the eight files beside them at R15's
        eight rows.
    E10 and E12. The form's, with the 12ap session's last entry as read at 0f.
    E13. The lane-line commit found at 0d is V1's, it changes primer.md and no other file, its
        parent is the closeout's ledger commit, and the file of 0e has V2's sha256 and ten
        lines. Each carried value is printed beside the box's, and a difference is reported with
        both.
    E15. New. The numstat's added count for the plan is 333, and the four appends print 88, 74,
        91 and 80 (R6). Printed beside the box's as readings; 2e matches none of them.
    E16. New (D18, D19). At 3f, git diff --stat 84339c2 HEAD on docs/session-reports/tools lists
        five files where 12ap_close/diff_tools_since_84339c2.txt lists three; the two more are
        checklib.py and checklib_controls.py, and sl1_check.py's and sl1_check_controls.py's
        counts are larger; no other tool's line differs. The script of D19 prints one DIFF for
        it under "diffs". It also prints READING lines under "regeneration" for the log's clause
        count and for "Named by" lines that only append, since four blocks joined the log. The
        script's other lines are not predicted. An exit status of 1 is expected on E16 alone.

CONTRACT (steps, in order; evidence under ~/scratch/12aq-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h; no 0i (D1):
    0a. Every 07:00 health run and every 09:00 nightly from 2026-12-19's on (V4). EXPECTED: a
        day's pair exists once the clock is past 10:35 UTC that day, and not before; a day's
        health run alone exists from 07:00 UTC that day (D3). (Run on 2026-12-19 after 10:35
        UTC, or on 2026-12-20 before 06:30 UTC: the one pair of 2026-12-19. Run after 10:35 UTC
        on 2026-12-20 and before 07:00 UTC on 2026-12-21: the two pairs of 2026-12-19 and
        2026-12-20, the second on a sweep day if date says Sunday.) A nightly that should exist
        and cannot be found = STOP. A health run that is not where the earlier ones were is a
        finding.
    0b. HEAD, its parent and that commit's parent as R1b gives them, each proved by cat-file -e;
        clean; fetch; 0 0; one worktree (I6). git diff --name-status 9a66262 HEAD printed whole
        against R1b's nine paths. git diff --stat 300d3b6 HEAD on R8's paths empty. Before this
        step's own fetch, 0h(v) is read. A commit on HEAD, a tenth path, or any other mismatch =
        STOP.
    0c. R1–R10, R12, R13 and R15, and the plan's block read whole with R2's list. The directory
        listings are read and printed, not asserted. A name step 1, 2 or 4 will write that
        already exists = STOP (nothing is overwritten); the plan is the one existing file this
        open writes to, and only by 2b's four appends.
    0d. claude-config (I1, V1, D17), as the form's 0d with the short hash 66c478e: it must name
        one commit; its full hash is printed and proved by cat-file -e, and the row it added is
        shown to be this lane's row for 9a66262. Then git log from that commit to HEAD, every
        commit named by hash and lane and classed as the form classes them; this lane's ledger
        commits for 74df889 and e0175ee are of the ledger-rows class and are named. No lane-line
        commit in that chain, or more than one, = STOP. git status --porcelain printed whole and
        read as D6 reads "clean"; fetch; 0 0. Then E13's first half, each value beside V1's. No
        dated note is written to the plan by this open.
    0e. The lane line (V2, I1, I10, D17), as the form's 0e (a) to (c), with
        ~/scratch/12ap-close/lane_line_12ap.txt for the file, and for (b) the "+" lines of the
        committed 12ao_close/lane_line_12ao_r865.txt, the lane line the 12ao wrap applied and
        the 12ap wrap replaced. For (d), a reading: each of the eight values R877(e) names for
        its "+" lines (Section 1) occurs among them. The file is printed whole with its code
        marks visible. The stops are the form's: (c) false = STOP (I1); the sha256 not V2's and
        (a) or (b) false = STOP (I10).
    0f. Leftovers (I2, V3, D2): as the form's 0f, with V3's session found in the record by its
        first eight characters, and the 12aq-SL1FIX session named by its id, first entry and, if
        it is not this session, last entry and archive state. The count of transient user units
        and timers whose names begin "run-" or "gate-" is printed, a reading; one this lane
        started and left = STOP (I2).
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is a
        finding, and another lane's entry is counted, not named); the listings of
        ~/scratch/12ap-open/, 12ap-close/ and 12aq-sl1fix/ (E1); the temp root; the project
        primer's 12ap block.
    0h. The between-session readings (read-only), written with each command and its timestamp to
        ~/scratch/12aq-open/between_sessions_read.txt, in the form of
        12ap_open/between_sessions_read.txt, (vii) and (viii) apart (D4): (i) to (viii) as the
        form's, with R12 for the health job and ollama.service, 9a66262 and R1b's two commits
        for the refs (v), the config E1 names for (vi), R15's six rows for the earlier
        lane_models_read.txt files (vii), and R15's thirteen rows and eight rows for (viii).
        Nothing of a held file's content is printed, to the session or to a file.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12aq-open/ in R4's names with that date; one
    nvrm_this_boot_<read date>_read.txt for the whole open. Models: R4's, by the day's kind.
    Quote each model's header first.
    1a. Health (readings): as the form's 1a, the NV_ERR_NO_MEMORY count against 3, and model
        loads outside the health windows counted from the 12ap session's last entry as read at
        0f (E10). For a sweep day also the log's own mode line, quoted, the number of models
        tested beside the twenty of 2026-12-13, and each new NV_ERR_NO_MEMORY line with the load
        beside it.
    1b. Nightly (governed): line for line against 12ap_close/expected_nightly_20261218.md (R10),
        that date in the log and durations names; ids as a set against
        12ap_close/collected_ids_12ap_close.txt, 0 / 0 (R655(b)); the HEAD each ran on, named,
        and its engine tree compared with 300d3b6's (I3).
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both values
    and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written new for this
    brief, D14). The form's 2a–2f as 12ap ran them, without 2c3. The two models of D1 are quoted
    before each counterpart is composed.
    2a. Four files, each one write, each hashed straight after (R738(b), R739(b)) with its bytes
        and lines, against Section 1's hashes: 12ap_close/r877.txt, 12aq_open/r878.txt,
        12aq_open/r879.txt, 12aq_open/r880.txt. A mismatch = STOP, before 2b; a file is not
        edited to match. cmp of r878.txt and r879.txt against ~/scratch/12aq-sl1fix/'s two (E1),
        and of r877.txt against a ~/scratch/12ap-close/r877.txt if one exists, are readings and
        not stops.
    2b. ~/scratch/12aq-open/block275.json to block278.json in the models' key set (E1, R6). In
        all four: transcribed = the commit's UTC date; item "item 0 of the 12aq-OPEN brief";
        made_by PI; sentence form model, followed "12aq-OPEN brief" (R880(d)). Per block, the
        values between the markers below; each is the text between its markers without the eight
        leading spaces, on one line.
        Block 275: tag R877; made_date 2026-12-18; session 12ap; prev_ends R876.
        ----- BEGIN 275 beside -----
        Blocks 276, 277 and 278, the lane-line copy and the brief file it orders
        ----- END 275 beside -----
        ----- BEGIN 275 report -----
        the PI's word "wrap" and the 12ap-CLOSE final report (item 0 `82820289960eba65568288e6e83d29f46c0a746e`; closeout `9a66262b3f3d057789c2560583fead87a2f3bdfd`)
        ----- END 275 report -----
        ----- BEGIN 275 report_short -----
        the PI's word "wrap" and the 12ap-CLOSE final report (item 0 8282028; closeout 9a66262)
        ----- END 275 report_short -----
        Block 276: tag R878; made_date 2026-12-19; session 12aq; prev_ends R877.
        ----- BEGIN 276 beside -----
        Blocks 275, 277 and 278, the lane-line copy and the brief file it orders
        ----- END 276 beside -----
        ----- BEGIN 276 report -----
        the PI's words "B, and step 1 ride in the `sl1_check.py` fix brief" and the architect's proposal of the same day on faults in a check's own mechanics
        ----- END 276 report -----
        ----- BEGIN 276 report_short -----
        the PI's words "B, and step 1 ride in the `sl1_check.py` fix brief" and the architect's proposal of the same day on faults in a check's own mechanics
        ----- END 276 report_short -----
        Block 277: tag R879; made_date 2026-12-19; session 12aq; prev_ends R878.
        ----- BEGIN 277 beside -----
        Blocks 275, 276 and 278, the lane-line copy and the brief file it orders
        ----- END 277 beside -----
        ----- BEGIN 277 report -----
        the 12aq-SL1FIX stop report (item 0 `74df889d8a5bc55966d315820c6d107f24854866`; the step-5 work staged, not committed)
        ----- END 277 report -----
        ----- BEGIN 277 report_short -----
        the 12aq-SL1FIX stop report (item 0 74df889; the step-5 work staged, not committed)
        ----- END 277 report_short -----
        Block 278: tag R880; made_date 2026-12-19; session 12aq; prev_ends R879.
        ----- BEGIN 278 beside -----
        Blocks 275, 276 and 277, the lane-line copy and the brief file it orders
        ----- END 278 beside -----
        ----- BEGIN 278 report -----
        the PI's words "Run beside 12aq-OPEN as planned, and re-base the controls right after the open." and the 12aq-SL1FIX final report (item 0 `74df889d8a5bc55966d315820c6d107f24854866`; the fix `e0175ee795d0b01ac943a6f4c0d080a0be770e37`)
        ----- END 278 report -----
        ----- BEGIN 278 report_short -----
        the PI's words "Run beside 12aq-OPEN as planned, and re-base the controls right after the open." and the 12aq-SL1FIX final report (item 0 74df889; the fix e0175ee)
        ----- END 278 report_short -----
        Quote the composed values. Render each to stdout and compare each header's element order
        with Block 272's and Block 263's. If the tool refuses, or a header does not read as one
        sentence, STOP before any --append and report the render. Otherwise --append, in the
        order 275, 276, 277, 278, each followed by its --check-plan. A refusal at an --append =
        STOP, nothing committed, the plan left as it then stands on disk and reported.
    2c. cp ~/scratch/12ap-close/lane_line_12ap.txt to 12ap_close/lane_line_12ap_r877.txt; sha256
        equal to 0e's.
    2c2 and 2c3. No counterpart (D1).
    2d. 12aq_open/brief_12aq_OPEN.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AQ-OPEN line, one trailing newline, written once; sha256, bytes and lines
        straight after the write, reported. The file is not edited after.
    2e. The item-0 check (D14), every value computed by the check from the files and from git
        and none typed into it but the four ruling hashes of Section 1, the tags and block
        numbers, and the paths:
        (i) git diff --cached --name-status lists exactly seven paths: the plan as M, and as A
            12ap_close/r877.txt, 12ap_close/lane_line_12ap_r877.txt, 12aq_open/r878.txt,
            12aq_open/r879.txt, 12aq_open/r880.txt and 12aq_open/brief_12aq_OPEN.md; git status
            --porcelain shows those seven and nothing else, tracked or untracked.
        (ii) the bytes of the plan at HEAD (git show HEAD:<plan>) are the first bytes of the
            staged plan: nothing HEAD holds is changed or removed. The numstat's removed count
            for the plan is 0 and its added count N; the staged plan's line count is HEAD's plus
            N.
        (iii) in the bytes after that start: four lines begin "**Block ", for 275, 276, 277 and
            278 in that order, naming R877, R878, R879 and R880; no line begins "*Dated " and
            none is a six-cell "| INT-" row. The staged plan's last line is "The decision log in
            this file ends at R880.", present once; lines that begin "The decision log in this
            file ends at R" are HEAD's count plus four.
        (iv) transcribe_ruling.py --check-plan prints "byte-identical True" and exits 0 for each
            of the four, each ruling file with its block number and its JSON.
        (v) each of the four ruling files has Section 1's sha256; the lane-line copy has the
            sha256 of ~/scratch/12ap-close/lane_line_12ap.txt as hashed by the check; the brief
            file has 2d's sha256.
        (vi) for docs/plan/STANDING_RULES.md, docs/plan/standing_rules_ids.txt and
            docs/plan/standing_rules_glosses.json, git hash-object of the working file equals
            git rev-parse HEAD:<path>.
        (vii) a negative control, run by the check on copies under ~/scratch/12aq-open/ and
            never on the repository: (ii)'s test given HEAD's plan with one byte of its first
            line changed as the "before" must report false, and (i)'s test given a list with an
            eighth path must report false. A control that does not fail = the check is UNPROVEN
            = STOP.
        The counts printed beside R1's, R5's and R6's as readings: "ends at" 231 and 235,
        "*Dated " 33 and 33, six-cell INT- rows 218 and 218, N beside 333. One dry run, then the
        chain, <check> && <commit>, one line. Both outputs are kept, and the check's text is
        quoted in the report. A failure or a crash of the check = STOP, nothing committed
        (R763(c)).
    2f. As the form's. The commit message is modelled on 8282028's. The ledger message is built
        from the diff (R801(f)), its subject naming this lane's row (R845(e)); other lanes'
        pending hook rows it carries are counted from the diff and named (R654(d)); the staged
        names are printed first (D6).

  STEP 3 — The session-open check, the explicit steps, SL1's script beside them, and the gate.
    3a. ~/scratch/12aq-open/expected_12aq.json in the shape of the config E1 names:
        evidence-engine at the 2f commit and its parent; claude-config at its HEAD and parent as
        measured when this file is written (D6), reported before 3b; the post-item-0 plan
        values; the three rules files at R3's values; each tool the model's hashes section lists
        at HEAD's value (R9); every reference file 12ap_close/'s, as the 12aq block names them,
        the retention reference 12ap_close/retention_close.txt with a match count of 23 (D10)
        and the root the model file gives; nightly at the latest nightly date read in step 1;
        health by D8; the Ollama service start as read at 0h; cc_sessions as the model has it,
        with V3's id and window as read at 0f and, if the section takes more than one, the
        12aq-SL1FIX session's; if it takes one and this session is that one, V3's alone, said
        so. Every value from the 12aq block, a 12ap_close/ file or this run's own measurements.
        Quote the file, and print its diff of keys against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run, as the form's
        3a2. EXPECTED: R13(a), R13(b) and R13(d) as stated. A line a reader would fail on, a
        count of retention lines other than twenty-three, or a lookup that finds nothing = STOP
        before 3b, the line quoted.
    3b. As the form's, whole, on expected_12aq.json, its output by redirect to a file that stays
        in scratch (R854(d)). EXPECTED: exit 0, RESULT: PASS, and no SKIPPED line but D8's one
        on a light-check latest date. A crash in any section = STOP, the traceback and the line
        it failed on reported (R763(c)). A failed section other than health stops as the form's;
        health by D8.
    3b2. New (D19): SL1's script, once, and the comparison. No stop arises from this step.
    3c. Recount (R7, D13), in a clone made by this step at ~/scratch/12aq-open/recount and used
        for nothing else, with the sixteen arguments its docstring names, the sixteenth the plan
        at the 2f commit. EXPECTED: rows 226, 69 / 33 / 124, 0; fix_units_dated_lines units 41,
        done 41; expected_holds true; exit status 0; E2. Rows, classes or dated lines other than
        those, or expected_holds false, = STOP before the gate. An assertion failure or any
        other crash = STOP before the gate, the traceback reported (R763(c)).
    3d. R510 at this open: the six-cell INT- rows at 9a66262, at R1b's HEAD and at the 2f commit
        by R5's method. EXPECTED 218, 218 and 218, in 0, out 0, no class or package move;
        written to ~/scratch/12aq-open/r510_12aq_open.txt. Another value = STOP before the gate.
    3e. The gate, as the 12aq block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12aq-open/gate_12aq_open/, session_name 12aq_open (its home is the transient
        user unit gate-12aq_open, no memory cap; never a CC background task), ref_ids
        12ap_close/collected_ids_12ap_close.txt, ref_durations
        12ap_close/durations_12ap_u42.txt, no selection. The model is the 12ap open's step 3e
        and its record. One wait on gate_rc.txt, its pid reported. Report at launch what the
        launcher prints: the launch line, the unit's status and the Linger line. EXPECTED: the
        12aq block's counts line for line (3,828 passed / 1 xfailed / 17 deselected, collected
        3,846, selected 3,829; R10's two gate lines, the seconds apart); exit 0; ids 0 / 0; the
        unit's start line in the user journal; no model load in the gate's journal window (E12);
        wall time inside 1014–1238 s — outside it, reported with the concurrent jobs named and
        with the number of tests it selected, not adapted to and not re-run (R877(b), R864(a));
        by E5, not matched at all if a band value changed; the nineteen files by name against
        12ap_U42/gate_u42/'s (R4), the durations file's name apart; durations against the
        reference, any phase slower by more than 10 s named. Every job of another lane beside
        the gate or inside its window is reported as the form's 3e has it, with what R864(a)'s
        three tests need. How the gate enters the series is the next ruling's to state. A red, a
        model load in the window, a unit that fails or is killed, or no gate_rc.txt at the
        wait's bound = STOP before 3f, the unit's status and journal reported.
    3f. As the form's, with the 12aq block's collection figure (3,846), every other count of the
        form's 3f taken from the 12ap open's record, and R8's diffs against 12ap_close/'s four
        diff files, their lines after the first compared by content: the three on engine paths
        equal, a difference there = STOP; the tools file by E16, a reading.

  STEP 4 — The evidence commit (R731(c); model 79b26778dfb1ef3226e6c87a5d03b443e4eccc11). First
    D12's read and its negative control, over every file named in this step. Then cp the gate's
    files into 12aq_open/gate_12aq_open/, gate_launcher_stdout.txt, hold_snapshot.txt,
    between_sessions_read.txt, sl1_printed_12aq_open.txt and sl1_compare_12aq_open.txt into
    12aq_open/, and step 1's files into 12ap_close/ under their step-1 names, each file unless
    D12 holds it out; every sha256 equal after; scratch untouched. The step-4 check's staged set
    is exactly those files less the held-out ones, every one of them as A, and no path named
    lane_models_read.txt, expected_12aq.json, r510_12aq_open.txt, block275.json to block278.json
    or recount_12ap_close.json, and not the open check's output, the script's record or its
    values file, or the item-0 check's evidence. The step-4 check is written under D14's terms.
    The chain, the pushes, the fingerprint compares and the ledger row as the form's step 4, the
    ledger commit's staged names printed first (D6).

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5, I6 and I10 verified; the
      closeout's ledger commit resolved from its short hash and the chain from it classed; E13's
      values each printed beside the box's; 0h's two files written; no git command run inside a
      clone but 3c's; the thirteen held files and the eight beside them hashed and not opened;
      nothing under skills/.trash/ read.
  G2. Step 1: each nightly a line-for-line match on a tree equal to 300d3b6's, ids 0 / 0, its
      window empty; each health job reported as readings with its form named; the files written
      per date.
  G3. Step 2: one item-0 commit that passed 2e in one chain, its two controls having failed as
      planted; four blocks, four ruling files at their hashes, HEAD's plan the start of the new
      one; the three rules files untouched; pushed, level, fingerprint IDENTICAL; the ledger row
      with trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's one
      SKIPPED line or none; the script run once at R9's bytes and every printed line classed;
      the recount at 226 with 41 / 41 and exit status 0; R510 218 / 218 / 218; the gate at the
      12aq block's counts, inside the band or reported outside it, the hold reported as taken or
      not needed, R864(a)'s three tests answered from the snapshots; 3f's three engine diffs
      matched.
  G5. Step 4: D12's negative control found its path; every copy sha256-equal to its source; each
      held-out file reported and not staged; pushed, level, fingerprint IDENTICAL; its ledger
      row.

OUT OF SCOPE: the brief R880(c) orders (re-basing the script's controls), the adopting ruling,
  step 2 of R878(b), the wording batch and every later brief. Any ruling on a finding of this
  open: it follows this open's report. Any edit to sl1_check.py, checklib.py, their controls or
  any other tool; any use of the script's result in place of an open step. Any edit to a dated
  units line or to any other plan line; any unit or row moved. Any change to R864(a) or to the
  band: the band is R877(b)'s. Any change to a rules file or a gloss. The held files' backup,
  the dgx-infra lane's change or the PI's (R863(g)). The publication of any held file (R847(e)).
  skills/.trash/ in claude-config. A dated note to the plan on claude-config's commits, or on a
  difference from V1 or V2. Any edit to a file already in 12ap_close/ or 12aq_SL1FIX/. Deleting,
  moving or cleaning any clone, record, log or database under ~/scratch, the test databases and
  the pytest temp root included. Any file of another lane, and any message to another lane. Any
  edit to the expected nightly file, either primer, the retention file, or a committed read-out
  or brief. Killing or cleaning any process, unit, tmux session or worktree. Any model call or
  Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12aq-open/ as the one place a helper may
  write to or delete from (R658(c)). D6's reading of "clean", D8, D9, D11, D12, D14, D17's
  reading of V1 and V2, D18 and D19 are this open's only and expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), as the form's FINAL REPORT FORMAT words them,
  with: first, one line per form file of FORM saying it was read whole, and whether this session
  is the one that ran 12aq-SL1FIX; in (0) 0b's name-status list, the closeout's ledger commit as
  resolved, the claude-config chain from it, each commit with its hash, lane and class, git
  status --porcelain there whole, the carried values of E13 each beside the box's, 0e's (a) to
  (d) each as held or not, 0f's sessions and its count of transient units, the clone count of
  0h(iv), and 0h(viii)'s rows beside R15's; in (1) one row per date, and E10's reading; in (2)
  each block's metadata as composed with the models quoted, the four rendered headers, the
  sha256, bytes and lines of the four ruling files, the lane-line copy and the brief file, what
  each append printed beside E15's figures, the check's text and both its outputs with the two
  controls' lines, and the new sha256, bytes and lines of the plan; in (3) 3a2's printed lines,
  the claude-config values 3a used, the open check's output, then for 3b2 the two hashes, the
  command as run, the exit status, the three counts, every printed line with its class, each
  difference the script missed and each line nothing explains, then the recount's exit status
  and its JSON's cmp against the committed one; in (4) what the launcher printed, the unit's
  journal start line, the hold, the four band values beside R12's, what the snapshots show for
  each of R864(a)'s three tests, and E12's lines if the window held 07:00 UTC; in the step-4
  section D12's negative control, the count of files read, and each held-out file by name with
  its sha256, bytes and lines and nothing of its content. Then the list of scratch paths read
  (E8). Then findings, numbered, each with its quoted line, including anything in R1–R15, V1–V8
  or the FORM section the box contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values. A blocking item that reads
  false = STOP before the next step, whatever it is (D11): a step-0 mismatch, a hash cat-file -e
  does not prove, a short hash that names no commit or more than one, or I1, I2, I5, I6 or I10
  false stops before step 1; a nightly mismatch or I3 false stops before step 2. A 2a mismatch,
  a render the tool refuses or that does not read (2b), a refused --append, I4 false, a changed
  byte in a rules file, or a check that fails, crashes or is unproven (R763(c)) = STOP before
  the item-0 commit. I7 false = STOP before 3b; item 0 stands. A recount whose rows, classes or
  dated lines differ, whose expected_holds is false, or that crashes, = STOP before the gate.
  The clock at the launch bound before 3e launches (a hold included) = STOP before the gate;
  item 0 stands. D12's negative control finding nothing = STOP before the evidence commit. An
  expectation mismatch (E1–E16), every result of 3b2, every health reading, 0h(vii)'s and
  0h(viii)'s readings, a difference from V1 or V2 with I1 and I10 holding, a file held out under
  D12, and every difference from V1–V8 that no blocking item names are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not an
  obstacle.

HANDBACK: Stop and report. Do not start the controls brief or any other. Await the next brief or
  ruling in this session.
  STOP-12AQ-OPEN

CLAUDE CODE

================================================================================
SECTION 1 — RULING (R878, PI ruling 2026-12-19 UTC; not on disk; not transcribed here)
================================================================================

R878 is the ruling the brief below works under. This brief does not transcribe it: R877 is the
next block of the decision log, at 12aq-OPEN's item 0 (R5), and R878 follows it there. Step 1a
writes it to ~/scratch/12aq-sl1fix/r878.txt.
The lines between the two marker lines, exclusive of the markers, are the byte content of the
file the markers name. Write the file from those lines exactly: same characters, same line
breaks, one trailing newline. Never retype a ruling. The architect's independent hash:
  r878.txt: sha256 3fc724246f8e7352bff2eef0407becf503a887568532aef4060bd9b8f4b84d0d,
            6428 bytes, 63 lines, one trailing newline.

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

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aq-SL1FIX] — two fixes to sl1_check.py before J's second run, each
  proved by a control that fails before its fix and passes after: (1) the script chooses the
  expected-nightly file whose engine tree is the nightly's (R877(c), quoted in R5); (2) step 1
  of R878(b): the diff reader, a new tools file checklib.py, with its controls, and the script's
  two diff filters moved to it. Item 0: this brief committed as pasted; nothing is transcribed.
  No adoption; no standing rule. STOP for the PI.
PURPOSE: A tools change in docs/session-reports/tools/: sl1_check.py and sl1_check_controls.py
  are edited; checklib.py and checklib_controls.py are new; nothing else there changes. No
  engine change, so no gate (R869(c), SL4). No model load, no live write, no row moved, no plan
  line.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session, the first of session 12aq. 12aq-OPEN has not run; it follows this brief
  (R5). If this block as pasted does not end with the line STOP-12AQ-SL1FIX, it arrived cut off:
  write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/session-reports/tools/sl1_check.py and sl1_check_controls.py (edited);
  docs/session-reports/tools/checklib.py and checklib_controls.py (new); a new directory
  12aq_SL1FIX/ (brief_12aq_SL1FIX.md at item 0; four files at step 5); ~/scratch/12aq-sl1fix/
  (new); the claude-config ledger; git push on both. The 12ap briefs named no unit for a run of
  the controls; if a run here is expected to pass about fifteen minutes, say so first and launch
  it as a transient systemd-run --user unit named sl1fix-<n>, from this directory, which this
  brief authorizes and nothing else of systemd; it is never a background task.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), docs/architecture/, docs/inventory/, CLAUDE.md; the plan, the id list,
  the glosses file and STANDING_RULES.md (not one byte); every other file of
  docs/session-reports/tools/ (README.md, sl1_values_template.json, session_open_check.py and
  the rest; not one byte); every file of 12ao_close/, of 12ap_close/ and of every other existing
  directory of the record (read, and copied into fixtures under scratch; never written); the
  codebook (R26); every path under data/ (nothing created, written or removed there; no
  connection to review.db but through the fingerprint instrument and 12f_repro/dbchecks.py, both
  read-only, at step 0 and where an earlier control runs them in 3b and 3d); any .env or API
  key; the thirteen held files of 12ap_close/held_files_close.txt and the files it lists beside
  them (never opened for content; the script's held-files check hashes them where they lie, as
  in 12ap); ~/scratch/12ap-close/lane_line_12ap.txt (read and copied, never edited); every clone
  under ~/scratch that this brief does not make (no git command inside one);
  ~/claude-config/skills/.trash/; the real ~/claude-config but for the fetch, the reads and the
  ledger commit (every fixture of it is a clone under ~/scratch/12aq-sl1fix/, and a git command
  that writes runs only inside this brief's own clones and fixture repositories); any scratch
  directory other than ~/scratch/12aq-sl1fix/, except where a step names a file to read. Nothing
  is installed. No server is started but the committed controls' own GET-only stub on 127.0.0.1.
  No model is loaded and no Ollama request is made but GET /api/version, /api/tags and /api/ps.
  No pytest run is needed; if one is made it passes --basetemp under scratch (R703(j)).

FORM (R784(g)(iv)): 12ap_SORT/brief_12ap_SORT.md (sha256
  7d7b1d0fe3b2f2140a4adb5731731c80d745f0f99e9bceb1c879dfaa64f72ca9, 742 lines) for four passages
  of its Section 2, each read with ~/scratch/12aq-sl1fix/ for its scratch directory: TIMING,
  PATHS, the ledger row of its 1e and the hold-out scan of its step 3.
  12ap_OPENSCRIPT_C/12ap_OPENSCRIPT_C.md (sha256
  838668ab9458cb6d1f3d36e297f467158c4b4baad10ca97d7672a2f028148d46, 258 lines) for the
  read-out's form, and 12ap_OPENSCRIPT_C/controls_12ap_openscript_c.txt (sha256
  0b30d97ce3f606c033affa6ce036282cd9d04c80f98f5432b3b611fd7c296a9a, 54 lines) for a controls
  table with a column for the unfixed script. Verify the three hashes and read the four passages
  and the two files whole before step 0; say before step 0 what was not read whole. This brief
  is written in full for its own steps. Where a form and this brief disagree, this brief
  governs; where either disagrees with the code or the record, they govern and the difference is
  a finding (R732(a)).

TIMING: as the SORT brief's TIMING, with this issue time: the PI's message stamp, Saturday
  2026-12-19 10:50 America/Los_Angeles (UTC-08:00), which is 18:50 UTC on Saturday 2026-12-19.
  Every run of the script or of a controls file is made outside the day's window as well. This
  brief transcribes nothing, so that paragraph's sentence on a block's dates has no object here.

TERMS (task-only; they expire with this brief):
  T1. "The unfixed script" and "the committed controls file" are sl1_check.py and
      sl1_check_controls.py as HEAD 9a66262 holds them, each read out of git into a file under
      ~/scratch/12aq-sl1fix/ and run as that file, from the repository root as its usage says,
      its sha256 R1's. "The fixed script" is the working sl1_check.py after 3c.
  T2. A reference directory holds an expected_nightly_*.md, a collected_ids_*.txt and a
      diff_engine_since_*.txt whose first line names the HEAD its values were read at, as
      engine_base reads --close-dir's today (R2); of several files of one kind, the newest by
      name, as today. Its engine tree is that HEAD's, on the five paths ENGINE_PATHS names.
  T3. The filters of record, each applied to the whole text git prints for a diff; Section 1's
      READ quotes the source of each. F1: the test l[:1] in "+-" on each line of the text split
      on "\n" (R844's and R875's stop reports). F2: l.startswith("-") and not
      l.startswith("---") on the same lines, for removed lines
      (12am_close/check_item0_close_r1.py:13). F3: l[:1] in "+-" and l[:3] not in ("+++", "---")
      on the text's .splitlines() (sl1_check.py :156 and :182).

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-CLOSE final report, as R877 quotes it: "Commit:
    9a66262b3f3d057789c2560583fead87a2f3bdfd, child of 8282028, ledger 66c478e."): HEAD
    9a66262b3f3d057789c2560583fead87a2f3bdfd, pushed.
  READ (the architect's clone at origin main 9a66262b3f3d057789c2560583fead87a2f3bdfd, fetched
    again after the PI's message stamp and unmoved; re-read on the box, not trusted):
    R1. git rev-parse 9a66262^ gives 82820289960eba65568288e6e83d29f46c0a746e; git diff --stat
        300d3b6 9a66262 over the five engine paths prints nothing. The plan sha256
        0b70cd9867ee14be4a54d61bce0fc17f2a69ed7715712f98dc1c3664b3a58485, 4497608 bytes, 27935
        lines, last line "The decision log in this file ends at R876."; no "**Block 275.**".
        STANDING_RULES.md e6e985f48ef6a6bad303e1b2e6bdb306822e0ea59f2dbc65ee1dd38e58ec6fb3; the
        id list dc5a8cfeac329cec864f0cf0fc750fd57ef0671521106059e2011141f59d9a16; the glosses
        4fb78ffe7ae8831fb10f20ee0612fd19b5a5d02e32ebc4f7f5009cdb383c6c89.
        docs/session-reports/tools/ holds nine files and none named checklib*; sl1_check.py
        86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b, 530 lines;
        sl1_check_controls.py 7c202801454c0ef2abe37ebcc5042f70f7f8f514e68a9524ceb352a3b304f513,
        285 lines.
    R2. sl1_check.py. c_nightly (:370) reads every nightly log after the close directory's last
        read against one expected file, "md = exp[-1].read_text(" (:377), and one id list,
        "ids_ref[-1]" (:381), both --close-dir's; its tree line (:400) compares the HEAD the
        nightly ran on with engine_base (:126), the HEAD named in the first line of
        --close-dir's diff_engine_since_*.txt. c_claude_config reads two diffs through one
        filter, at :156 (the uncommitted change of PROJECT_LEDGER.md) and at :182 (a commit's
        change of primer.md): "if l[:1] in "+-" and l[:3] not in ("+++", "---")", over
        .splitlines(). Line :176 reads the lane-line file, which is not a diff. The arguments
        are --repo, --close-dir, --values, --record (:488) and --only (:489). NEEDED (:481)
        lists what --close-dir must hold, "lane_line_*.txt" among it.
    R3. 12ao_close/ holds expected_nightly_20261217.md, collected_ids_12ao_close.txt,
        nightly_20261217.txt, lane_line_12ao_r865.txt and diff_engine_since_12f9437.txt, whose
        first line ends "HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032". 12ap_close/ holds
        expected_nightly_20261218.md, collected_ids_12ap_close.txt, nightly_20261218.txt and
        diff_engine_since_84339c2.txt, whose first line ends "HEAD
        82820289960eba65568288e6e83d29f46c0a746e", and no lane_line_*.txt, so the script refuses
        it as --close-dir until 12aq-OPEN's item 0 adds one (R5).
        12ap_close/sl1_compare_12ap_close.txt records the fault: with --close-dir 12ao_close the
        2026-12-18 nightly printed four differences, because it "ran on 300d3b6's tree, so
        12ao_close/expected_nightly_20261217.md (7bfb5c8's tree), the only one in --close-dir,
        does not govern it".
    R4. sl1_check_controls.py runs the script as "[sys.executable, "-I", "-B", str(S)," (:51)
        and names its fixtures by literal, "nightly_20261217.txt",
        "expected_nightly_20261217.md", "collected_ids_12ao_close.txt",
        "diff_engine_since_12f9437.txt" and "ollama_health_20261217.log" among them. Its last
        table, controls_12ap_openscript_c.txt, ends "controls 44: PASS 42, RECORD 2, UNPROVEN 0;
        never-scan hits 0". 12ap_OPENSCRIPT_C.md gives that day's values file: "R871's file at
        the architect's hash, Block 269's metadata as committed, the band 1000–1221 s of
        R865(b), and no exceptions".
    R5. R877, the wrap ruling (not on disk until 12aq-OPEN's item 0; the architect's copy sha256
        6b71c7106fed140f9be486b9ff71291237f372bf9d787dfb3364702d3a401e3b, 6060 bytes, 77 lines).
        (c): "Before J's second run, one fix brief makes the script choose the expected-nightly
        file whose engine tree is the nightly's, with a control that fails before the fix." (f):
        "Its item 0 writes this ruling as the next block (Block 275) and copies the applied
        lane-line file into 12ap_close/ with r877.txt beside it." (g): "next, the sl1_check.py
        fix, then 12aq-OPEN". And the plan (:7371), of 12aq-OPEN: "it reads the 2026-12-19 and
        later jobs against `12ap_close/expected_nightly_20261218.md`".
    R6. The architect's own workspace, not the box (git 2.43.0, scratch repositories). Over 2a's
        seven cases, at -U0 and at the default width, a reader that follows the hunk headers'
        counts gave numstat's counts every time; F1's list held the empty string that ends the
        split text; F2 found neither of two removed lines that begin with two hyphens; F3 found
        neither of them, and neither of two added lines that begin with two plus signs. On L1's
        and L2's inputs (3a) F3 read no changed line where a reader by the headers' counts read
        one. Readings; the box's own runs govern.
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config: level with origin after the fetch; clean but for other lanes' pending
        ledger rows; this lane's five lane lines, which are the five "+" lines of
        ~/scratch/12ap-close/lane_line_12ap.txt (its sha256 begins 009d6e2b), one run in
        primer.md, present once (R834(b)); no row of this lane missing; HEAD the commit that
        applied those lines at the 12ap wrap (reported as bc5a239, a reading) or a descendant
        acceptable under R663(b), every commit past it classed by hash and lane.
    I2. On the box, over 2a's cases, F2 and F3 each fail to return a removed line that begins
        with two hyphens, which git's own numstat counts (R878's INFERRED). False = STOP before
        2b. What F1 returns is a reading beside it (R6).
    I3. Each new control of 3a fails on the unfixed script and passes on the fixed one. N1, L1
        and L2 fail there on behaviour. N2, N3 and N4 fail there only because the unfixed script
        does not know the argument, which is reported as a failure by a missing name (R746(d)).
        A new control that does not fail before = UNPROVEN = STOP before step 5, with what was
        tried.
    I4. No earlier control that holds on the unfixed script in 3b fails to hold on the fixed
        script in 3d, the tree control as 3d has it aside. Any other = STOP before step 5.
  INFERRED — expectation (report a mismatch, continue):
    E1. The committed controls file, run today (3b), does not reproduce R4's table: some
        controls read UNPROVEN, or the file stops on a fixture, because its fixtures are
        12ao_close's and 2026-12-17's by literal (R4) and the repository and claude-config have
        moved since 2026-12-18 (U42 at 300d3b6; the 12ap wrap's lane line). That is drift of the
        fixtures and no fault of the script. It is reported and not repaired.
    E2. 4a: with --close-dir alone, every nightly after 2026-12-17 prints C3's one line and none
        of the four differences the closeout's run printed for 2026-12-18 (R3); with 12ap_close
        named as well, the 2026-12-18 nightly prints no difference (the 12ap-CLOSE final report,
        as R877 quotes it: "It matched U42's gate line for line: 3,828 passed, 1138.17 s, ids 0
        / 0.").
    E3. 4b: the unfixed and the fixed script print the same claude_config lines on the real
        repositories.

CONTRACT (steps, in order; evidence under ~/scratch/12aq-sl1fix/):

  STEP 0 — Pre-check (read-only). date -u (TIMING). pwd; branch main. HEAD and parent proved by
    git cat-file -e <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values. R2
    to R5's quoted lines found where the box holds their files (R877's text is not on the box;
    its quotes stand on the architect's copy); a line not found as quoted is a finding, and the
    code and the record govern. claude-config fetched and read as I1 states it; git status
    --porcelain there printed whole; no git add of a directory there, and each ledger commit's
    staged names printed first. Fingerprint --compare IDENTICAL. The scheduled jobs are not read
    here: the 2026-12-19 and later jobs stay 12aq-OPEN's to read (R5). A mismatch = STOP before
    item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. ~/scratch/12aq-sl1fix/r878.txt from Section 1, one write, hashed straight after
        (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. 12aq_SL1FIX/brief_12aq_SL1FIX.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AQ-SL1FIX line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after.
    1c. The item-0 check, written for this brief from this list and made from no earlier check:
        the staged set is exactly one path, 12aq_SL1FIX/brief_12aq_SL1FIX.md, added, its name
        and status read from git diff --cached --name-status -z; nothing else in the repository
        is modified or untracked; the brief file begins "CLAUDE CODE" and ends with the STOP
        line and one newline; the lines it holds between Section 1's two markers are byte-equal
        to 1a's r878.txt; the plan, the three rules files and every file of
        docs/session-reports/tools/ are byte-equal to HEAD's blobs (git hash-object against git
        rev-parse HEAD:<path>). It reads no line of any diff. Evidence by a redirect inside the
        check; quote the check.
    1d. <check> && <commit>, one line; docs scope. Fingerprint --compare before the push; push;
        level; --compare after (IDENTICAL). The ledger row as the SORT brief's 1e states it.

  STEP 2 — The reader (R878(b), step 1).
    2a. The cases first, in a scratch repository built for them, each a staged change whose
        counts git's own numstat gives: (i) one line replaced; (ii) two lines removed that begin
        with two hyphens, one of them exactly "---"; (iii) two lines added that begin with two
        plus signs, one of them exactly "+++"; (iv) an empty line removed and empty lines added;
        (v) a file with no newline at its end, its last line changed; (vi) two files changed in
        one diff; (vii) a removed line that is one hyphen and an added line that is one plus
        sign. Each is read at -U0 and at the default width. One table row a case and width:
        numstat's added and removed; what F1, F2 and F3 each return; and, after 2b, what the
        reader returns. Then I2.
    2b. docs/session-reports/tools/checklib.py, holding one operation, the diff reader.
        Contract:
        - Input: the text of a unified diff as git diff or git show prints it, whole: any
          context width, one file or several, with whatever git prints before the first file.
        - Output: for each file, its removed lines and its added lines, in order, each the
          line's own text without its sign.
        - What a line is, is decided by the counts in its hunk header, which say how many lines
          follow; never by a line's leading characters alone, and never by taking headers out by
          their look. "\ No newline at end of file" is not a line of the file.
        - It refuses, by raising with its reason named, what it cannot read exactly: a binary
          patch; a combined diff; a hunk with fewer or more lines than its header says. It never
          returns a partial reading.
        - It runs no command, opens no file, writes nothing and imports only the standard
          library. Every per-use value comes from its arguments (R742(b)).
    2c. docs/session-reports/tools/checklib_controls.py builds 2a's cases under a --work
        directory under ~/scratch and prints 2a's table, checklib.py's sha256 in its first line.
        It holds when, on every case and width, the reader's counts equal numstat's and its
        lines equal the lines the case removed and added; when each of F1, F2 and F3 differs
        from numstat on at least one case; and when each refusal of 2b raises. Exit 0 only then.
        Its printed table: checklib_controls_12aq_sl1fix.txt.

  STEP 3 — sl1_check.py.
    3a. New controls first, added to sl1_check_controls.py and run on the unfixed script (I3).
        They run on their own, whatever an earlier control of the file does today (E1): by a
        selection argument or a part of the file that runs alone, CC's choice, stated. Each
        builds its fixtures under --work from the controls file's arguments and the files it
        reads; a new control holds no date, count, hash or file name of one close directory as a
        literal (R742(b)).
        N1. A nightly whose engine tree is not the close directory's, its log right for its own
            tree, read with --close-dir alone: C3's one line for it, and no line that compares
            it with the close directory's expected-nightly file or id list.
        N2. The same nightly with a second reference directory, one for its tree, named (C1): no
            difference for it, and the record names that directory as the one it was read
            against; a nightly on the close directory's own tree, in the same run, is read
            against the close directory.
        N3. N2 with one value of the second directory's expected-nightly file changed: that
            difference is printed, with that directory's file as its source.
        N4. A named directory that lacks one of its three files (T2): refused before any check
            by the script's own REFUSED line, which names the directory and the file; exit 2.
        L1. In a claude-config clone, an uncommitted PROJECT_LEDGER.md change that adds one
            well-formed row and removes a line that begins with two hyphens: "uncommitted ledger
            change is added rows only" prints as a difference.
        L2. With a fixture close directory in whose lane-line file one lane line's text begins
            with two hyphens, and a claude-config clone whose primer.md holds that line: a
            commit that removes that line and changes no other lane line is classed as this
            lane's lane-line commit.
    3b. The committed controls file, on the unfixed script, once, as 12ap-OPENSCRIPT-C ran it:
        --close-dir 12ao_close; a values file as R4 quotes that day's, its expected HEAD and
        parent the box's own now; a new --work under scratch. Its table, or the line it stops
        on, is saved. E1.
    3c. The fix.
        C1. A new optional argument, --nightly-ref <directory>, repeatable. The reference
            directories (T2) are --close-dir and then each directory so named, in the order
            given.
        C2. For each nightly log after the close directory's last read, the HEAD it ran on is
            found as today (the log's Run line and the reflog). Its reference is the first
            reference directory whose engine tree equals that HEAD's, by the comparison the tree
            line makes today (R2). Every comparison of that nightly reads that directory's
            expected-nightly file and id list, and a line that names a close directory's file
            today names the chosen directory's. The record notes, for each nightly, the
            directory chosen and any other whose tree also matched.
        C3. When no reference directory's tree is the nightly's, or the HEAD it ran on cannot be
            found: one difference for that nightly, which says so and names the HEAD and every
            directory tried. That nightly's other lines are not made, against any directory.
        C4. The close directory's last read, the lock-file line and every other check stay
            --close-dir's. A named directory that lacks one of its three files is refused as N4
            has it. With no --nightly-ref and every nightly on the close directory's tree, the
            script prints what it prints today.
        C5. c_claude_config's two filters (R2) read their diffs through checklib's reader. A
            refusal of the reader ends the run as a crash, exit 3, never as a pass. sl1_check.py
            finds checklib.py beside itself from any working directory and under the flags R4
            quotes. Line :176 does not change.
        C6. Nothing else in the script changes but its docstring's lines on usage. Its diff
            against 9a66262 is printed whole. The controls' "never" scan reads checklib.py as it
            reads the script.
    3d. The working controls file on the fixed script, with 3b's arguments and any the new
        controls add: the new controls (I3), and the earlier ones as far as 3b went, compared
        with 3b control by control (I4). The tree control ("nightly_tree") plants a difference
        that C3 now reports in other words: its expected text may be changed to C3's line, its
        plant unchanged, the old and the new text listed. No other earlier control's plant or
        expected text is changed. The table: controls_12aq_sl1fix.txt, in the form of the table
        R4 names, with a column for the unfixed script and, in its first line, the sha256 of the
        script and of checklib.py it ran.

  STEP 4 — Readings on the box, after a fetch of both repositories, outside the window. They
    validate nothing (R870(c)), and they are not the read of the 2026-12-19 jobs. The values
    file is 3b's.
    4a. The fixed script, --only nightly, --close-dir 12ao_close: once alone, and once with
        --nightly-ref 12ap_close. E2. A difference printed for a nightly later than 2026-12-18
        is that nightly's own state: reported whole, not repaired; 12aq-OPEN reads it.
    4b. --only claude_config, --close-dir 12ao_close: the unfixed script, then the fixed one.
        E3. A line that differs is reported with both texts and explained from 2a's table.
    The printed lines and exit codes go to sl1_reading_12aq_sl1fix.txt; the records stay in
    scratch (R870(b), H). Both repositories' HEAD, index and refs are equal before and after.

  STEP 5 — Commit (one evidence-engine commit, one ledger commit). Eight paths: the four tools
    files; 12aq_SL1FIX/12aq_SL1FIX.md, in the form of the read-out FORM names (what was fixed;
    both diffs whole; 2a's table; the two controls tables; step 4's printed lines and their
    classing; findings; departures); and beside it checklib_controls_12aq_sl1fix.txt,
    controls_12aq_sl1fix.txt and sl1_reading_12aq_sl1fix.txt. The commit check, written for this
    brief from this list and reading no line of any diff: the staged set exactly those eight,
    two modified and six added, less any file the hold-out scan holds out, which is named; the
    staged sl1_check.py and checklib.py the bytes the controls tables name by sha256; every
    other file of docs/session-reports/tools/, the plan and the three rules files byte-equal to
    HEAD's blobs; nothing staged under engine/, tests/, scripts/, analysis/, review_specs/,
    data/ or docs/plan/. The hold-out scan and its negative control as the SORT brief's step 3
    states them, over every staged file. <check> && <commit>, one line. Fingerprint IDENTICAL
    before and after the push; level; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1c in one chain; r878.txt at
  the architect's hash; ledger. G3. I2 held; 2c holds. G4. I3 and I4 held; the "never" scan
  found no hit in the script or in checklib.py. G5. Step 4 ran outside the window; E2 and E3
  held, or each miss is reported. G6. Nothing changed but item 0's one path and step 5's eight;
  fingerprint IDENTICAL; pushed, level; ledger.

OUT OF SCOPE: adopting the script, or making an open or a closeout with it; J's second run; the
  read of the 2026-12-19 jobs; re-basing the earlier controls' fixtures (E1 is reported and the
  PI rules it); step 2 of R878(b): any other operation in checklib.py, the census, the
  standing-rule line; any change to another tool, the README or the values template;
  transcribing R877 or R878; any plan line; any gate; /wrap.

CONSTRAINTS (task-only): ~/scratch/12aq-sl1fix/ is the one place a helper may write to or delete
  from (R658(c)). A departure from a value this brief gives is reported before the check that
  uses it runs. A contract term this brief leaves open is chosen by the narrowest reading and
  reported as a departure before the step that uses it. A check that fails or crashes before a
  commit is a stop, its own fault included (R705(d), R763(c)); a fixture of an earlier control
  that no longer fits today's box, in 3b or 3d, is E1's reading and no such stop. T1 to T3
  expire with this brief.

FINAL REPORT FORMAT: plain sentences first, tables after. (0) the pre-check table; (1) item 0:
  r878.txt's hash, the brief file's sha256, bytes and lines, the check verbatim, hashes, the
  ledger message; (2) the reader: 2a's table whole, I2, the contract as built, 2c; (3) the
  script: both diffs whole, each new control before and after, 3b beside 3d control by control
  with E1's list, the "never" scan; (4) step 4's printed lines classed, E2, E3; (5) the commit,
  its staged names, hashes, any file held out; (6) findings and CC's own departures, numbered,
  each with its quoted line, among them what the committed controls file would need before it
  could be run against 12ap_close/, listed and not done; (7) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, or a check failure or crash
  at 1c = STOP before the item-0 commit. I2 false = STOP before 2b; item 0 stands. I3 or I4
  false, a "never" hit, or a check failure or crash at step 5 = STOP before the step-5 commit;
  item 0 stands and nothing staged is committed. An expectation mismatch (E1 to E3) is reported
  and the work continues. A difference a reading prints that looks like a fault of the script is
  reported, never repaired here. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not use the script for an open. Do not start 12aq-OPEN. Await the
  next brief or ruling in this session.
  STOP-12AQ-SL1FIX

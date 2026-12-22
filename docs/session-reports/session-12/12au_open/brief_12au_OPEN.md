CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R899; not in the decision log)
================================================================================

R899, the 12at wrap ruling, is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 297. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r899.txt. The
lines between them, exclusive of those two, are the byte content of r899.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r899.txt: sha256
012eb803f0cb84d1b7a1559cc2e0204186e254ffbd7ec55eab8fb36cbe76e348, 8232 bytes with its
line ends, 108 lines, one trailing newline. The block pasted at the 12at wrap carried a
"CLAUDE CODE" header and two lines above the ruling and a HANDBACK line below it; they
are not part of r899.txt. The ruling holds marker lines of its own inside R899(d), each
beginning with two spaces and five hyphens; they are lines of the file, and neither of
this section's two marker lines is the start of one of them.

===== BEGIN r899.txt =====
RULING [evidence-engine 12at-R899] — wrap ruling: closeout accepted; the band for 12au
  recorded, 1022–1248 s, as the closeout computed it under R864(a); the recount accepted,
  207 rows; no stop in session 12at; one more error of the architect's counted, two in
  all; lane line approved on its checks, one sentence restored if absent, and applied;
  close now
STATUS: PI ruling, 2026-12-22 UTC, session 12at, on architect recommendation, on the PI's
  word "wrap" and the 12at-CLOSE final report (item 0
  cd7ef8298a93e4718b0b90cf9ef7e808321042b3; closeout
  874287e7b085e06a893a725145422dc4fdb9bc03). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R898's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12at-CLOSE final report, quoted; wrapped lines joined):
    "Commit: cd7ef8298a93e4718b0b90cf9ef7e808321042b3, ledger b683d92.";
    "It ran once at the pinned bytes and exited 1 with 16 lines: DIFF 4, EXCUSED 0, READING 11. Nothing was on the stop list.";
    "2c, X3 held: rows in 0, rows out nineteen, all Class 3 in P7. The two out-sets are equal.";
    "Left: 207, by class 69 / 33 / 105."; "By lane: 133 SLOW, 74 FAST.";
    "The mean is 1135.209 s; ×0.9 is 1021.689 and ×1.1 is 1248.730, so inward 1022–1248 s.";
    "SUMMARY checks run 17; differences 0; excused 0; readings changed 0; exit 0";
    "Controls: all four failed as planted.";
    "Commit: 874287e7b085e06a893a725145422dc4fdb9bc03, parent cd7ef82, pushed and level.";
    "Ledger: dd4dfdf3029af8679e5d0b27f6e8c22cf34d2d90, no other lane's rows.";
    "This session: pid 1089595, started 2026-12-22 03:14:51 UTC.";
    "5b117e927f28a8f6c8ea4741a79fc616ec0ac8c986b73f5ae2e7db0ffcab9a3b, 11,552 B, 10 lines".
  READ (the architect's clone at origin main 874287e7b085e06a893a725145422dc4fdb9bc03):
    the two commits in a straight chain on 9bb72b3; 12at_CLOSE/brief_12at_CLOSE.md and
    12at_FL7/r898.txt byte-identical to the architect's copies; the plan's sha256
    4e37de7645f3449a961a9605f90da8fc81cb51a47d9926b5b65f75777ae03d9c, 4858805 bytes, 30406
    lines, last line "The decision log in this file ends at R898."; 12at_close/ holding
    twenty-nine files and no lane-line file; its band_computation.txt reading
    "rounded inward: 1022–1248 s"; its recount_12at_close.json reading 207 rows, 69 / 33 /
    105, its own expectation holding.
  READ (the PI's messages of this architect session): his word quoted in STATUS.
  INFERRED — BLOCKING (verified before R899(d) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (d)'s
    checks. The architect has not read the file; it lies in scratch. In the report's
    paste its last "+" line runs "join its confounder `ec4c5e4`'s. next:", which lacks
    the words (d) carries; whether the file lacks them is (d)'s to measure.

R899(a) — The 12at-CLOSE closeout is accepted as committed: item 0 cd7ef82 (Block 296;
  r898.txt; the brief file), ledger b683d92; the closeout 874287e (the closure and the
  12au expected-values block; 12at_close/'s twenty-nine files; the band computation; the
  script's run of record, exit 1 on the four differences the brief predicted, all from
  the merge at ec4c5e4, and no other; the rehearsal, exit 0), ledger dd4dfdf. X1 to X5
  held but for the readings of (c). It is the third closeout made by sl1_check.py
  (R885(c)) and the first with a recount since the script's adoption.
R899(b) — The band for session 12au is recorded: 1022–1248 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1135.209 s, of the last four standard gates on this host
  state that entered the series with nothing beside them, 1114.82 (R861(b)), 1142.38
  (R863(c)), 1130.74 (R876(a)) and 1152.90 s (R898(b)), rounded inward. The series has
  seventeen members, seven confounded. This ruling records the band and does not choose
  it.
R899(c) — The recount at the wording batch's close is accepted (R883(b), clause 7; R510):
  rows in none; rows out nineteen, all Class 3 in P7; 207 rows left, 69 / 33 / 105; by
  lane 133 SLOW and 74 FAST, a reading. The architect's calls in the closeout brief, made
  without a ruling, are accepted: the closeout written by its two forms with its deltas;
  the four differences predicted in the brief and no exception given (R883(b), clause
  5); a new expected-nightly file and a durations file from FL7's gate; the rehearsal
  ordered again, that closeout's only; the session's own process id in the report, that
  report's only. CC's findings are readings and its four departures are accepted;
  departure 2's part of B1, completed after the closeout commit, holds as reported. One
  error of the architect's is added to R898(a)'s one, making two for session 12at: the
  brief's R3 gave three byte counts as "with its line end" where they left it out, the
  hashes being right (finding 3). Finding 2 is a reading: X2 was worked from two-place
  figures, as it said. Finding 4 is a reading: B1 named values that the 12as-OPEN brief
  holds for five of the eleven tools. Session 12at had no stop.
R899(d) — The lane line (~/scratch/12at-close/lane_line_12at.txt). The clock is read by
  date -u first; inside the day's window (R812(a)), or within 15 minutes of its opening,
  hold and say so. Then these checks, each run on the file and printed.
  (i) Its sha256 is 5b117e927f28a8f6c8ea4741a79fc616ec0ac8c986b73f5ae2e7db0ffcab9a3b.
  (ii) The text between the markers below, without its two leading spaces, is counted in
  the file:
  ----- BEGIN the sentence the last line holds -----
  join its confounder statement; `12at_close/expected_nightly_20261222.md` governs the nightlies while the engine tree is `ec4c5e4`'s.
  ----- END the sentence the last line holds -----
  If it is present once, the file stands as drafted. If it is absent and the text between
  the next markers is present once, that text is replaced by (ii)'s, by program, in one
  write to the same file, the file as drafted first copied beside it as
  lane_line_12at_drafted.txt; the new sha256, bytes and lines are printed, and the
  changed line is printed before and after:
  ----- BEGIN the text replaced if the sentence is absent -----
  join its confounder `ec4c5e4`'s.
  ----- END the text replaced if the sentence is absent -----
  Any other count = STOP.
  (iii) On the file as it then stands: it has ten lines, five that begin with the ASCII
  hyphen and five that begin "+"; its five hyphen lines, each without that first
  character, equal this lane's five lane lines in ~/claude-config/primer.md, found by
  content as one run, present once (R834(b)); its "+" lines hold each of 874287e, R898,
  12au and "207"; the file is printed whole.
  Any check false = STOP before anything is applied, and report what stands. Otherwise
  apply it as R896(d) applied its own: the five lane lines replaced by the five "+"
  lines, each without its first character, in primer.md, applied from the file;
  primer.md committed with any uncommitted hook row, the staged names printed first;
  push; level.
R899(e) — The next session, 12au, opens by the script from a brief of its own (R883(b)).
  That brief's item 0 writes this ruling as the next block (Block 297) and copies the
  applied lane-line file into 12at_close/ with r899.txt beside it; this ruling changes no
  rules file. claude-config is checked there at the commit the wrap leaves, level and
  clean but for other lanes' pending ledger rows, the lane lines found by content. Put
  to the PI with that open: the full-checker question, now due (R890(e), R884(c)), and
  FL8's question with the next package (R897(e)).
R899(f) — Session 12at closes now. After R899(d) has landed, run /wrap; this ruling
  authorizes /wrap's own commits and pushes and nothing else. The project primer and the
  global primer record the session as the lane line states it. Lane status: closed clean;
  next, 12au-OPEN. Report the lane-line checks, whether (ii) replaced anything, the
  lane-line commit's full hash and its parent's, the lane-line file's sha256 and bytes,
  the wrap's verdict, this session's process id and its state, and the archive command
  to be run after /exit.
===== END r899.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12au-OPEN] — session 12au open, made by SL1's script (R883(b)): a
  short pre-check; item 0 (R899 as Block 297; r899.txt and the 12at lane-line copy into
  12at_close/; this brief committed as pasted), its check written from the library
  (R890(c)); sl1_check.py once at the pinned bytes (R890(b)); the brief's own read of
  what runs beside the gate; the gate as a unit against 1022–1248 s; the evidence in a
  commit of its own. STOP for the architect.
PURPOSE: Open refactor session 12au on origin main and leave a verified base for the next
  fast package. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, tools or rules-file edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12at was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AU-OPEN, it arrived
  cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12au_open, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 297 appended by the tool; nothing
  else); 12at_close/ (two new files, r899.txt and lane_line_12at_r899.txt; no file already
  there is changed); a new directory 12au_open/ (at item 0 brief_12au_OPEN.md; at step 4
  gate_12au_open/, gate_launcher_stdout.txt, hold_snapshot.txt, beside_12au_open.txt,
  sl1_printed_12au_open.txt and sl1_explained_12au_open.txt, each unless 4a holds it out);
  ~/scratch/12au-open/ (new); the claude-config ledger (one commit per evidence-engine
  commit); git push on both; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD (none is
  edited or removed; no dated line is added); the three rules files; every file already in
  12at_close/ and every earlier close or open directory; every file under
  docs/session-reports/tools/ (run, never edited); CLAUDE.md; the branch fast/12at-wb1,
  here and on origin (kept, not deleted, not moved); ~/scratch/12at-close/ and
  ~/scratch/12ar-ctrl/ (read and copied from, never edited); every clone under ~/scratch
  (not entered, and no git command run inside one); every other entry of ~/scratch
  (nothing deleted, moved or cleaned); the thirteen held files of
  12at_close/held_files_close.txt and the twelve files listed beside them (hashed where
  they lie by the script; not opened, not copied, not quoted, not committed, by any step
  or check of this brief); every home folder of another lane (not read); every process of
  another lane (read from /proc at 3a, never signalled); the health job, its script and
  its schedule; ollama.service (read only; no restart, no pull, no model call). Both
  provider key names are set in the session's shell: no value is read; the script and
  every check of this brief are run with both removed from their environment (R896(c)),
  and the gate's unit is given no variable but the one its launcher passes.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/,
  and a tool is named by its file name under docs/session-reports/tools/. ~/scratch names
  are written whole. Every repository script is run with .venv/bin/python (R656(d)). Every
  text this brief carries between markers, and the brief file, is written by a program
  from the session's transcript of this paste, never retyped (R887(a)).

FORM (R784(g)(iv)): this brief is written in full for its own steps and names no earlier
  brief as its form; none is re-read (R883(b), clause 1). Each deliverable's form is named
  where its step names it, by the path of a committed file. Where this brief disagrees
  with a tool or the record, the tool and the record govern and the difference is a
  finding. Read from the rules file before step 0, whole: R883(b), R885(c), R890(b),
  R890(c), R869(c), R864(a), R812(a), R805(f), R834(b), R663(b) and R654(d). Read the plan
  in R751(c)'s scope, the "Expected values at session-12au open" block whole (0c).
  Readings the rules file does not hold are stated here for this brief, each from its
  ruling in the decision log:
  - "clean" for claude-config means clean but for other lanes' pending ledger rows
    (R862(a)); ~/claude-config is shared by the lanes and is not another lane's place.
  - A file that names another lane's path the record does not hold is held out of a
    commit, unedited (R835(b)); a file whose such token the record already holds is kept
    (R898(a)). What is held is a held file's content; its listed path is not a hit
    (R889(a)). A scan before a commit reads what the commit adds, never lines the record
    already holds (R891(a)).
  - ~/logs is the host's shared log directory and not another lane's place (R842(d)).
  - A gate that J, or a job of J's kind, runs through is confounded (R887(b)); so is a
    gate beside which a series of batch units of another lane ran from before its launch
    to after its exit (R893(b)). While the launcher's snapshots are as they are, a brief
    that launches a gate carries its own read of what runs beside it (R887(e)).

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  22:01 America/Los_Angeles (UTC-08:00), which is 06:01 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 30 minutes before
  one opens, STOP at once, write nothing and say so. The gate must exit before the next
  opening of a day's window: if step 3 cannot launch by 30 minutes before that opening,
  its hold included, STOP before step 3 and report; item 0 and step 2 stand. Within 15
  minutes of an opening no commit is made: hold with the work on disk and resume after
  10:35 UTC. Every date, weekday and opening is read from date -u, never from this
  paragraph. The block's transcribed date is the item-0 commit's UTC date, read by date -u
  straight before the render; if the commit would land on another UTC date, the metadata
  is rewritten and the block rendered again before the append. Its made date is the
  ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12at-CLOSE final report, as R899 quotes it in Section 1):
    "Commit: 874287e7b085e06a893a725145422dc4fdb9bc03, parent cd7ef82, pushed and level.";
    "Ledger: dd4dfdf3029af8679e5d0b27f6e8c22cf34d2d90, no other lane's rows.";
    "The mean is 1135.209 s; ×0.9 is 1021.689 and ×1.1 is 1248.730, so inward 1022–1248 s.";
    "5b117e927f28a8f6c8ea4741a79fc616ec0ac8c986b73f5ae2e7db0ffcab9a3b, 11,552 B, 10 lines".
  READ (the architect's clone of origin main at 874287e7b085e06a893a725145422dc4fdb9bc03,
    a full clone of 886 commits made after the PI's message stamp of TIMING; to be re-read
    on the box, not trusted):
    R1. HEAD 874287e7b085e06a893a725145422dc4fdb9bc03, its parent
        cd7ef8298a93e4718b0b90cf9ef7e808321042b3. The engine paths (engine, tests,
        scripts, analysis, review_specs) do not differ between
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 and HEAD. The plan: sha256
        4e37de7645f3449a961a9605f90da8fc81cb51a47d9926b5b65f75777ae03d9c, 4858805 bytes,
        30406 lines, last line "The decision log in this file ends at R898.", last block
        296. In it 296 lines begin "**Block ", 253 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 218 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once.
    R2. The rules files at HEAD: docs/plan/STANDING_RULES.md
        c2400cadd65d20ac52b9b83e6c45dd9c5458d5be076aa6d98ffe5dbde400c2f7, its Selection line
        "- Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log.";
        docs/plan/standing_rules_ids.txt
        3234bbbebe8c2fb166eb0623b4f36ab7384498878da56076a1df3ad1a4fc8756;
        docs/plan/standing_rules_glosses.json
        fc97de622f484ba896072af534ee354ba5373318ab1d906053a6e30d71f610c4. The pinned bytes
        (R890(b)): sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py
        db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319.
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151; launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327.
    R3. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-22, the
        lane-line copy and the brief file stand-ins: r899.txt written from Section 1's text
        hashed to Section 1's value; the append printed "appended Block 297 (R899): +119"
        and --check-plan
        "Block 297 (R899): byte-identical True; generated 14299 B, plan 14299 B"; the plan
        then had 30525 lines and 4873104 bytes, the whole file with its line ends, sha256
        2f5d83b39712c9f50bc3f322e70391cc5c2b7ac41a1062ddea5eeaf284df1f66 (it holds the
        date), and ended "The decision log in this file ends at R899."; git diff --numstat
        read 119 and 0 for the plan. Readings; the box's figures govern.
    R4. Every term of 1e was run on that dry run through checklib.py at the pinned bytes.
        (i), (ii) and (iv) held, and (iii) for r899.txt: O1 on the four paths; O2; O4's
        append, 14299 B and 119 newlines appended; O5 on the six kinds, 296 to 297, 253 to
        254, 37 to 37, 5 to 5, 218 to 218 and 1 to 1; O3 over forty-four files. O3 given
        the directory 12at_close/ in place of its files did not hold, as 1e(iv) says. The
        four controls of 1e(vi) did not hold, as planted. NOT RUN as the box will run
        them: (v), which the architect ran with a stand-in list of four needles over the
        appended bytes, r899.txt and the four paths, finding nothing; the architect does
        not have the box's needle list, the lane-line file or the brief file as pasted.
    R5. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, with --close-dir 12at_close
        and 2b's values. They exited 0 and printed ten READING lines, all in regeneration,
        and the summary
        "SUMMARY checks run 6; differences 0; excused 0; readings changed 10; exit 0". The
        first is between the markers, without the eight leading spaces. The other nine,
        each read whole, begin "READING regeneration | was Named by:" and append to a
        "Named by" line only ids of R892, R893, R895, R896, R897, R898 or R899; two of
        the nine are the same text. The ten lines as printed, in order, each with its
        line end, hash to
        14c40b547ebbd0f9def74f06eceb56c470b4754c15280521f2ae3452edf90757; they hold no
        date.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2251 clauses in the log.
        ----- END the predicted Selection line -----
        The four diff files of 12at_close/ read as equal, the tools one with its header
        alone. The check clones, run alone, read two names from the plan's Scratch
        bullet, 12aq-close/recount_clone and 12at-close/recount_clone. The other eighteen
        checks read the box, and the architect did not run them.
    R6. 12at_close/ holds twenty-nine files, no lane_line_*.txt and no r899.txt; there is
        no 12au_open/. Its gate references: collected_ids_12at_close.txt
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50, 3829 lines; and
        durations_12at_fl7.txt
        624faf7be1d5a8d709c33ccc254c16e45951b1e06106c836524bb3c450fce353. Its
        temp_root_close.txt lists pytest-365, pytest-366, pytest-367 and pytest-current; its
        host_state_close.txt reads "kernel NV_ERR_NO_MEMORY lines this boot: 4". The gate
        log of record, 12at_FL7/gate_12at_fl7/gate.log, ends its summary
        "3828 passed, 17 deselected, 1 xfailed, 2 warnings"; that directory holds nineteen
        files. 12ar_GATEREAD/12ar_GATEREAD.md reads
        "J is another lane's process: pid 1483450, started 2026-12-19T21:08:07Z".
    R7. sl1_check.py, read from its source and described: it refuses a --record path that
        is not under ~/scratch; its claude_config check asks of the close directory
        exactly one lane_line_*.txt, reads that file's lines that begin "+" as the lane
        lines, and prints nothing for a commit it classes as this lane's lane-line commit
        or as ledger rows alone; its temp_root line is printed only when the root's
        listing has moved; its fingerprint check runs .venv/bin/python -m
        engine.tools.db_fingerprint data/surgical_autonomy/review.db --compare with the
        record that 12at_close/fingerprint_close.txt names after "compared against".
    R8. 12at_CLOSE/brief_12at_CLOSE.md names the needle list its checks used:
        "~/scratch/12ar-ctrl/needles_other_homes.txt".
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. The base (0b to 0e): HEAD and parent R1's, each proved by git cat-file -e
        (R783(d)); the tree clean, level with origin after a fetch, one worktree; the
        engine paths unchanged since ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760; the plan,
        the rules files and the tools at R1's and R2's values; 12at_close/ as R6 has it.
    I2. claude-config (0f): level with its origin after a fetch; clean, as FORM reads
        "clean"; the commit dd4dfdf3029af8679e5d0b27f6e8c22cf34d2d90, the closeout's
        ledger commit, exists and is an ancestor of HEAD; every commit after it up to
        HEAD removes no ledger row of this lane and leaves this lane's lane lines as 0g
        finds them (R663(b) read with R834(b)), each listed with its hash, its files, its
        lane and its class. No git add of a directory there, at any step.
    I3. The lane-line file ~/scratch/12at-close/lane_line_12at.txt (0g) is the one R899(d)
        approved and the wrap applied: it has ten lines, five beginning with the ASCII
        hyphen and five with "+"; its five "+" lines, each without that first character,
        are one contiguous run in ~/claude-config/primer.md, in order, byte-equal, present
        once; the run of its five hyphen lines, each without that first character, is not
        there.
    I4. No survivor of this lane (0h): no process of this user, outside this session's own
        process tree, whose arguments name the repository's path or run_gate.sh, no
        pytest with its working directory in the repository, and no other claude process
        whose working directory is the repository; no gate-* transient user unit loaded.
        One found = STOP, reported with its pid, state and start time, not signalled and
        not killed.
    I5. The needle list R8 names is present and holds at least one line (0i). It is read
        by 1e(v) and 4a and is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    E1. Carried from the 12at wrap's report through the unified plan, not set beside a
        line the architect read: the lane-line file's sha256 is
        5b117e927f28a8f6c8ea4741a79fc616ec0ac8c986b73f5ae2e7db0ffcab9a3b at 11552 bytes,
        R899(d)(ii) having replaced nothing, and no lane_line_12at_drafted.txt lies
        beside it; claude-config's HEAD is 402ddcf5673201a2433bd38aa2f8d7c9e13b30a6, the
        lane-line commit, or a descendant of it; that commit's parent is
        dd4dfdf3029af8679e5d0b27f6e8c22cf34d2d90; the CC session
        40128ebc-6e60-4209-9e79-22cddd617680 has no live process; the needle list holds
        23 lines. If the lane-line file's hash differs and lane_line_12at_drafted.txt is
        there, R899(d)(ii) replaced the sentence: report both files' sha256, bytes and
        lines, and continue on I3, which is what blocks. A later HEAD in claude-config is
        settled by I2, not by this item.
    E2. R3's figures, each printed beside the box's.
    E3. The script prints R5's ten lines and P2 to P5's as they apply, no DIFF line, and
        exits 0 (step 2). What stops is 2c's list, not this item.
    E4. The gate's wall time is inside 1022–1248 s, and no phase is slower than its
        reference by more than 10 s. What stops is 3d's list, not this item.

CONTRACT (steps, in order; evidence under ~/scratch/12au-open/):

  STEP 0 — Pre-check, short (read-only but for the two fetches and the new scratch
    directory). The comparisons against the last close directory are the script's, at
    step 2.
    0a. date -u; pwd and the branch; say that this is a fresh session. The clock against
        TIMING.
    0b. evidence-engine: git fetch; I1's repository items; fast/12at-wb1 at
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 here and on origin, a reading.
    0c. The plan: sha256, bytes, lines, last line, last block; no line begins
        "**Block 297.". Read the "Expected values at session-12au open" block whole and
        report any line of it that this brief contradicts or does not carry; such a line is
        a finding, and a stop only where a blocking item rests on it.
    0d. The three rules files and the five tools of R2, each by sha256.
    0e. 12at_close/'s listing against R6; 12au_open/ and ~/scratch/12au-open/ absent, the
        second then made.
    0f. claude-config: git fetch; I2; E1's values beside the box's.
    0g. The lane-line file: sha256, bytes and lines printed; I3, each test's result
        printed. The file is printed whole.
    0h. I4, by the process table, systemctl --user and tmux ls; E1's session id searched
        for in the process table's arguments.
    0i. I5: the needle list's sha256, bytes and number of lines, and nothing of its text.
    A mismatch in a blocking item = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12at_close/r899.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. 12at_close/lane_line_12at_r899.txt, a byte copy of
        ~/scratch/12at-close/lane_line_12at.txt (the name's form is
        12as_close/lane_line_12as_r896.txt's); both hashed after the copy, equal to each
        other and to 0g's value.
    1c. ~/scratch/12au-open/block297.json, in the keys transcribe_ruling.py's docstring
        names: tag R899; transcribed = the commit's UTC date (TIMING); item
        "item 0 of the 12au-OPEN brief"; made_by PI; made_date 2026-12-22; session 12at;
        sentence form model, followed "12au-OPEN brief"; prev_ends R898; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 297 beside -----
        r899.txt, the lane-line copy and the brief file it orders
        ----- END 297 beside -----
        ----- BEGIN 297 report -----
        the PI's word "wrap" and the 12at-CLOSE final report (item 0 `cd7ef8298a93e4718b0b90cf9ef7e808321042b3`; closeout `874287e7b085e06a893a725145422dc4fdb9bc03`)
        ----- END 297 report -----
        ----- BEGIN 297 report_short -----
        the PI's word "wrap" and the 12at-CLOSE final report (item 0 cd7ef82; closeout 874287e)
        ----- END 297 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R3's.
    1d. 12au_open/brief_12au_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AU-OPEN line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1e. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12at_close/r899.txt; A
            12at_close/lane_line_12at_r899.txt; A 12au_open/brief_12au_OPEN.md. O2 over
            those four: nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 297 and R899; the staged plan's last line
            is "The decision log in this file ends at R899."; --check-plan prints
            "byte-identical True" and exits 0; the numstat for the plan is read into the
            evidence (R772(c)).
        (iii) By hand: r899.txt has Section 1's sha256; the lane-line copy has 0g's; the
            brief file has 1d's.
        (iv) O3, by files and never by a directory that gains a file (12at_close/ gains
            two, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json, and
            every file 12at_close/ holds at HEAD, the list taken from git ls-tree at HEAD,
            have HEAD's blob ids; ignored files not examined.
        (v) O8, the whole-components rule, with I5's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r899.txt, the lane-line copy, the brief file, and the four paths as
            a path list. EXPECTED, to be measured: no hit, or hits whose whole tokens the
            record already holds. By hand, for a hit: the whole token that holds the
            needle, from one white space to the next, is sought as a fixed string in the
            files tracked at HEAD; a token the record already holds is a reading,
            reported with its needle's position in the list and not its text; one the
            record does not hold = STOP.
        (vi) Negative controls, on scratch copies and never on the repository: O1 given a
            fifth path does not hold; O4's append given HEAD's plan with one byte changed
            does not hold; O5 for "**Block " given a declared change of two does not
            hold; (v)'s read over the appended bytes with one needle's own text planted
            reports a hit. One that does not fail = UNPROVEN = STOP.
        The report lists the hand assertions of (ii), (iii) and (v) as hand-written.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message built from
        the staged set, modelled on 89b874623e31ab13ca8d18b27d14f6744e87d0c3's (a wrap
        ruling with its lane-line copy). Push; level. Then the ledger row the hook wrote,
        in ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone
        staged, the message with its subject and trailers (R680(b)), other lanes' pending
        rows it carries counted and named (R654(d)); push; level. A failure or a crash of
        the check = STOP, nothing committed (R705(d), R763(c)); the files are left as
        they stand on disk and reported.

  STEP 2 — The script, once: the run of record (R883(b), R890(b)).
    2a. git fetch in both repositories. sl1_check.py and checklib.py hashed against R2's
        two pinned values straight before the run; a mismatch = STOP, the script not run.
    2b. ~/scratch/12au-open/sl1_values_12au_open.json, in sl1_values_template.json's keys:
        expected_head the 1f commit's full hash; expected_parent
        874287e7b085e06a893a725145422dc4fdb9bc03; ruling path
        docs/session-reports/session-12/12at_close/r899.txt with Section 1's sha256; block
        number 297 with block297.json's object as 1c composed it; band low 1022, high
        1248, source "R899(b)"; exceptions an empty list; no paths key. Quote the file.
    2c. The run, from the repository root, both provider key names removed from its
        environment, as the script's usage line has it: --repo the repository,
        --close-dir docs/session-reports/session-12/12at_close, --values 2b's file,
        --record ~/scratch/12au-open/sl1_record_12au_open.txt, no --only and no
        --nightly-ref; stdout by redirect to ~/scratch/12au-open/sl1_printed_12au_open.txt;
        the exit status recorded. It is run once and not edited. Predicted, each to be
        measured:
        P1. Ten READING lines in regeneration: R5's Selection line, and nine "Named by"
            lines that only append ids of R892, R893, R895, R896, R897, R898 or R899.
            The ten, in the order printed, each with its line end, are hashed and set
            beside R5's hash; an unequal hash is a reading where every line is still of
            these two kinds, and the lines are then printed whole.
        P2. READING lines in claude_config, one for each commit after the closeout's
            ledger commit that changes primer.md outside this lane's lane lines or
            changes a file other than the ledger: another lane's committed change,
            classed by the script's own record line for it and set beside 0f's class.
        P3. One READING line in temp_root, if the root's listing has moved from R6's four
            names. It is printed only when the listing has moved, and is recorded, never
            matched (R647(c)).
        P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only
            if it has moved from R6's 4.
        P5. A READING line in ollama naming models resident at the read, another lane's,
            only if one is resident.
        P6. The SUMMARY line; exit status 0.
        The script reads every nightly and health log dated after
        12at_close/nightly_20261221.txt and 12at_close/health_job_20261221.txt, a nightly
        against 12at_close/expected_nightly_20261222.md; a job that matches prints
        nothing, and one that has not yet run is not read.
        Every line the script prints is classed in
        ~/scratch/12au-open/sl1_explained_12au_open.txt, in the form of
        12as_open/sl1_explained_12as_open.txt: its header naming the two hashes as hashed
        at 2a, the command as run, the exit status and the counts of DIFF, EXCUSED and
        READING lines; then every printed line with what explains it; then each
        prediction that was not printed, with the record's line for it.
        STOP before step 3 on any of these: a DIFF line of any check, a nightly's or a
        health run's among them; an EXCUSED line; a READING line of a kind P1 to P5 do not
        name (a changed boot id, a changed Ollama service start or MainPID, and a missing
        lane model are of that kind); a REFUSED line; exit status 1, 2 or 3. Item 0
        stands and is reported.
    2d. From the record, into the report and into no committed file: the nightly and
        health sections' lines (the last read, the logs after it, each date's reference
        directory and the HEAD it ran on, or "none"), the fingerprint line, the leftovers
        section, and the claude_config section's class of each commit. The record and the
        values file stay in scratch.

  STEP 3 — The gate, as the plan's block states it, a standard gate on an engine tree
    equal to ec4c5e4's.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12at_FL7/beside_12at_fl7.txt. Two reads, the
        first straight before 3b and the second after gate_rc.txt is written, each of
        every process on the host, of every user: pid, start time, user, state, CPU
        seconds since its start, and its kind, which is its comm name and nothing else.
        ~/scratch/12au-open/beside_12au_open.txt lists, with no threshold of age: every
        process in both reads that used 5 CPU seconds or more between them; every process
        in one read and not the other that had 5 CPU seconds or more at its read; each as
        pid, start time, kind, CPU seconds, and one of "this session",
        "the gate's unit", "this user, another lane", "root" or "another user". Beside
        them: the host's CPU split between the reads from /proc/stat; from the user
        journal between the gate's launch and exit, the count of units started and
        stopped, those of this lane named and the rest given as a count by kind; and J,
        by R6's pid and start time, as present or not present at each read, whatever its
        figures. No command line, path, working directory or unit name of another lane is
        written. A process that started and ended between the reads is not seen, and the
        file says so; the journal's count stands beside that gap. The read proves itself
        by the gate's own unit: its CPU time from the journal's line for it must be above
        zero and is printed; if not, the read is UNPROVEN and said so, and the gate
        stands. The launch does not wait for a job this read finds: R805(f)'s hold names
        a full suite or an encode.
    3b. The hold (R805(f)): the snapshot written to ~/scratch/12au-open/hold_snapshot.txt
        in the form of 12at_FL7/hold_snapshot.txt, its last line saying whether the hold
        was needed. The clock against TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12au-open/gate_12au_open/, session_name 12au_open (its home is the
        transient user unit gate-12au_open, no memory cap; never a CC background task),
        ref_ids docs/session-reports/session-12/12at_close/collected_ids_12at_close.txt,
        ref_durations docs/session-reports/session-12/12at_close/durations_12at_fl7.txt,
        no selection. What the launcher prints goes by redirect to
        ~/scratch/12au-open/gate_launcher_stdout.txt and is reported at launch: the launch
        line, the unit's status and the Linger line. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required; a stop line is
        reported if one appears); the Ollama journal between the launch and the exit, a load
        or a generate there = STOP and a read-only request a reading (R696(b)); the temp
        root's listing as run_gate.sh wrote it (R660(c)); the nineteen files present by name
        against 12at_FL7/gate_12at_fl7/'s, the durations file's name apart; then 3a's
        second read. Required: the collection line
        "collected 3846 items / 17 deselected / 3829 selected", the counts 3828 passed, 1
        xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured against E4: the wall time against 1022–1248 s, and outside
        it reported with what ran beside it named by kind and the number of tests selected,
        not adapted to and not re-run (R864(a)); durations against the reference, any phase
        slower by more than 10 s named.
        For the ruling that accepts the gate, the report states, from the hold snapshot,
        the two host snapshots, the temp root's listing and 3a's file: whether a full
        suite of another lane or an encode ran between launch and exit; how long other
        lanes' other test runs lasted, together; whether the launch was made at the bound
        of a hold; whether J was present; and whether a job of J's kind, or a series of
        batch units of another lane, ran beside the gate, with the figures from 3a. How
        the gate enters the series is the next ruling's to state.
        STOP before step 4 on: any red (the tree is unchanged, so R746(c)'s census miss
        cannot apply); a count or an id that differs from the required ones; a model load
        in the window; a unit that fails or is killed; no gate_rc.txt at the wait's
        bound; a launcher fault, reported as the launcher's. The unit's status and
        journal are reported.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    4a. The hold-out read, task-only, before any copy: O8, the whole-components rule,
        with I5's needle list and no other needle, over the text of every file this step
        would stage. For a hit, the whole token that holds the needle is sought as a
        fixed string in the files tracked at HEAD: a token the record already holds is a
        reading, and its file is kept; a file with a token the record does not hold is
        held out. It stays in ~/scratch/12au-open/ unedited, is not staged, and is
        reported by name with its sha256, bytes and lines and nothing of its content.
        Negative control: the same read over a scratch copy of hold_snapshot.txt with one
        needle's own text planted must report a hit; if it does not, the read is
        UNPROVEN = STOP before the commit. The control file is not committed. No held
        file is opened.
    4b. cp, each file unless 4a holds it out: the gate's nineteen files into
        12au_open/gate_12au_open/; gate_launcher_stdout.txt, hold_snapshot.txt,
        beside_12au_open.txt, sl1_printed_12au_open.txt and sl1_explained_12au_open.txt
        into 12au_open/. Every sha256 equal after; scratch untouched.
    4c. The step-4 check, from the library: O1, the staged set is exactly 4b's files less
        the held-out ones, every one as A; O2 over them, nothing else, ignored files not
        examined; by hand, no staged path is the script's record, its values file,
        block297.json, a check or its evidence, the needle list or 4a's control file; the
        numstat read into the evidence (R772(c)); one negative control, O1 given one path
        more does not hold. <check> && <commit>, one line, after one dry run;
        docs(session-reports) scope (R751(e)); the message from the staged set, modelled
        on 76aa2ef592fc8b9f715a6dfef9c30d2337b564af's. Push; level. The fingerprint
        compared once after the push by R7's command, IDENTICAL. The ledger row as at 1f.

ACCEPTANCE GATES (each step's stated values are its gate; in summary):
  G1. Step 0: I1 to I5 held, every full hash proved; E1 printed beside the box's values.
  G2. Step 1: one commit that passed 1e in one chain, its four controls having failed as
      planted; r899.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: the script run once at the pinned bytes; every printed line classed; no
      stop condition of 2c met.
  G4. Step 3: 3a's two reads made and its file written, proved or said to be unproven;
      the gate green at the required counts, ids 0 / 0, no load in its window, inside the
      band or reported outside it; the hold reported as taken or not needed; the facts
      for the accepting ruling stated.
  G5. Step 4: 4a's control reported its hit; every copy sha256-equal to its source; each
      held-out file reported and not staged; pushed, level, fingerprint IDENTICAL; the
      ledger row.

OUT OF SCOPE: the next fast package, its read and every later brief; any ruling on a
  finding of this open, how the gate enters the series among them; the full-checker
  question and FL8's question, which the architect puts to the PI; any edit to a tool,
  the launcher's snapshots included; a second run of the script; an exception in the
  values file; session_open_check.py, the recount and the row count (R883(b), clauses 1
  and 7); any dated line or other plan line; any rules-file change; any unit or row
  moved; any change to the band; the held files' backup or publication; deleting, moving
  or cleaning anything under ~/scratch or the pytest temp root; killing, signalling or
  cleaning any process, unit, tmux session or worktree, J included; any file of another
  lane; either primer; any model call or Ollama restart; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12au-open/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)). A count arrived at by eye is said to be so; a computed one is quoted from its
  output. A proof that files are unchanged never uses git status on a path git ignores. J
  and every other process of another lane are named by pid, start time and kind only, in
  every file and in the report. What may be committed is settled by 1e(v) and 4a, and by
  nothing else in this brief. 2c's stop list, 3a's read and threshold, and 4a's rule are
  this open's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then (0) the pre-check: 0a's clock; I1 to I5 each as held or not; the
  claude-config chain from dd4dfdf with each commit's hash, files, lane and class, and git
  status --porcelain there whole; E1's values beside the box's; I3's tests; 0h's findings;
  0c's lines of the plan's block this brief contradicts or does not carry. (1) item 0: the
  rendered header; the sha256, bytes and lines of r899.txt, the lane-line copy and the
  brief file; what the append and --check-plan printed; R3's figures each beside the
  box's; the check's text, both its outputs, each operation's result lines, (v)'s count of
  hits with each one's class, the hand assertions named, and the four controls' lines;
  the new sha256, bytes and lines of the plan; the commit, its staged names, its ledger
  commit. (2) the script: the two hashes; the values file; the command as run; the exit
  status; the counts of DIFF, EXCUSED and READING lines; every printed line with what
  explains it; P1's hash beside R5's; each prediction not printed with the record's line;
  2d's lines. (3) the gate: 3a's file whole and whether the read proved itself; the hold;
  what the launcher printed; the journal start line; the collection and summary lines,
  the wall time beside the band, ids, durations; the journal window; the facts for the
  accepting ruling. (4) the evidence commit: 4a's control line, the count of files read,
  each hit's class, each held-out file by name with its sha256, bytes and lines; the
  staged set; the commit and its ledger commit; the last fingerprint line. Then findings
  and CC's own departures, numbered, each with its quoted line, anything in R1 to R8 or
  E1 to E4 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: I1
  to I5 before item 0; a 1a mismatch, a refused render or append, or a check that fails,
  crashes or has an unproven control before the item-0 commit; 2a's hash mismatch before
  the run; a stop condition of 2c before the gate; the clock at the launch bound before
  step 3; a stop condition of 3d or 4a's control reporting no hit before the evidence
  commit. An expectation mismatch (E1 to E4), a file held out at 4a, 3a's read unproven,
  and a pre-existing finding outside these steps are reported and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the next package's read or any other brief. Await
  the next brief or ruling in this session.
  STOP-12AU-OPEN

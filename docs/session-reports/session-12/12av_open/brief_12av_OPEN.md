CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R904; not in the decision log)
================================================================================

R904, the 12au wrap ruling, is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 302. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r904.txt. The
lines between them, exclusive of those two, are the byte content of r904.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r904.txt: sha256
1325c7ec0e1f37db02795569cc3867900f68585e6a0924810d0752c64d6a38e2, 7946 bytes with its
line ends, 102 lines, one trailing newline. The block pasted at the 12au wrap carried a
"CLAUDE CODE" header and two lines above the ruling and a HANDBACK of two lines below it;
they are not part of r904.txt. The ruling holds no marker lines of its own.

===== BEGIN r904.txt =====
RULING [evidence-engine 12au-R904] — wrap ruling: closeout accepted; the band for 12av
  recorded, 1029–1256 s, as the closeout computed it under R864(a); the recount accepted,
  203 rows; no stop in session 12au; three errors of the architect's in all; lane line
  approved on its checks and applied; close now
STATUS: PI ruling, 2026-12-22 UTC, session 12au, on architect recommendation, on the PI's
  word "wrap" and the 12au-CLOSE final report (item 0
  bf7ed9075f835332080c068cba86f624c368b665; closeout
  9c7493099ad11d88649baf701d61a7fc00ac3204). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R903's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12au-CLOSE final report, quoted; wrapped lines joined):
    "Commit: bf7ed9075f835332080c068cba86f624c368b665, parent 301d118; ledger eb27560c09256b42812a64c2362238bf0c169d17.";
    "It ran once at both pinned hashes: exit 1, 22 lines, DIFF 4, READING 17, EXCUSED 0, REFUSED 0. Nothing on the stop list was printed.";
    "2c, X3 held: rows in 0, rows out four: HK-12C, INT-ad12-3, INT-m12-5 and INT-p12-1. The two out-sets are equal.";
    "Rows left are 203 (69 / 33 / 101), listed by package below.";
    "By lane that is 133 SLOW and 70 FAST, or 134 and 69 with C38 counted slow.";
    "The mean is 1142.669 s, so ×0.9 is 1028.402 and ×1.1 is 1256.935.";
    "Rehearsal: 17 checks, exit 0 on the first run, with the summary line alone.";
    "Controls: all four failed as planted, and the dry run equalled the real run.";
    "Commit: 9c7493099ad11d88649baf701d61a7fc00ac3204, parent bf7ed90, 22:05:52 UTC, pushed and level.";
    "Ledger: 7b7cb361390c9a12c862b728d7410bedd7fb6fea, one row, no other lane's.";
    "This session: pid 3105989, started 2026-12-22 21:57:54 UTC.";
    "By hand, pid 2851035 (started 18:17:57 UTC, stopped) is an earlier process of this same session, and I did not signal it.";
    "00a486dbef5ee1450ab93eee1454c7d9ce9c373c54bb66c95360d6fb27c1c025, 12,325 bytes, 10 lines".
  READ (the architect's clone at origin main 9c7493099ad11d88649baf701d61a7fc00ac3204):
    the two commits in a straight chain on 301d118; 12au_CLOSE/brief_12au_CLOSE.md and
    12au_FL7/r903.txt byte-identical to the architect's copies; the plan's sha256
    9dbad07168ece7461f92a13407721bc96b9792c15ad7230f793628639b709639, 4969328 bytes, 31109
    lines; 12au_close/ holding thirty files and no lane-line file; its
    band_computation.txt reading "rounded inward: 1029–1256 s"; its
    recount_12au_close.json reading 203 rows, 69 / 33 / 101, its own expectation
    holding.
  READ (the PI's messages of this architect session): his word quoted in STATUS.
  INFERRED — BLOCKING (verified before R904(d) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (d)'s
    checks. The architect read it in the report's paste and has not read the file; it
    lies in scratch.

R904(a) — The 12au-CLOSE closeout is accepted as committed: item 0 bf7ed90 (Block 301; the
  correcting note on HK-ARCH; r903.txt; the brief file), ledger eb27560; the closeout
  9c74930 (the closure and the 12av expected-values block; 12au_close/'s thirty files;
  the band computation; the script's run of record, exit 1 on the four differences the
  brief predicted, all from the merge at 3f00007, and no other; the rehearsal, exit 0),
  ledger 7b7cb36. X1 to X6 held. It is the fourth closeout made by sl1_check.py
  (R885(c)) and the second with a recount.
R904(b) — The band for session 12av is recorded: 1029–1256 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1142.669 s, of the last four standard gates on this host
  state that entered the series with nothing beside them, 1142.38 (R863(c)), 1130.74
  (R876(a)), 1152.90 (R898(b)) and 1144.65 s (R900(b)), rounded inward. The series has
  nineteen members, eight confounded. This ruling records the band and does not choose
  it.
R904(c) — The recount at the second fast package's close is accepted (R883(b), clause 7;
  R510): rows in none; rows out four, HK-12C, INT-m12-5, INT-p12-1 and INT-ad12-3, all
  Class 3 in P7; 203 rows left, 69 / 33 / 101; by lane 133 SLOW and 70 FAST as the lane
  list has them, or 134 and 69 with C38 counted slow (R901(d)), readings. The
  architect's calls in the closeout brief, made without a ruling, are accepted: the
  closeout written by its forms with its deltas; the four differences predicted in the
  brief and no exception given (R883(b), clause 5); the stop on a nightly log dated
  2026-12-23 or later, that brief's only; a new expected-nightly file from FL7's gate;
  the durations reference left at the 12au-OPEN gate's; the rehearsal ordered again,
  that closeout's only; the session's own process id and the line on other claude
  processes in the report, that report's only. CC's findings are readings: 1, the
  2026-12-22 nightly ran 1869.27 s against 1160.86 s the day before and passed, with
  other runs' directories in the shared temp root across its window, which joins the
  cross-lane item; 2, the package session's length is unrecorded in 12au_TA1/, its
  commits running from 18:18:56 to 18:46:30 UTC; 3, a failed user unit of another lane,
  its name kept out of the committed host file, which says a name was withheld. On 3,
  the edit is accepted this once; that the needle list holds home folders and no unit
  name joins the tools list with the launcher's change. Its departures 1 to 3 are
  accepted. No error of the architect's is added: three for session 12au (R903(d)).
  Session 12au had no stop.
R904(d) — The lane line (~/scratch/12au-close/lane_line_12au.txt). The clock is read by
  date -u first; inside the day's window (R812(a)), or within 15 minutes of its opening,
  hold and say so. Then these checks, each run on the file and printed.
  (i) Its sha256 is 00a486dbef5ee1450ab93eee1454c7d9ce9c373c54bb66c95360d6fb27c1c025.
  (ii) It has ten lines, five that begin with the ASCII hyphen and five that begin "+";
  its five hyphen lines, each without that first character, equal this lane's five lane
  lines in ~/claude-config/primer.md, found by content as one run, present once
  (R834(b)); its "+" lines hold each of 9c74930, R903, 12av and "203"; the file is
  printed whole.
  Any check false = STOP before anything is applied, and report what stands. Otherwise
  apply it as R899(d) applied its own: the five lane lines replaced by the five "+"
  lines, each without its first character, in primer.md, applied from the file;
  primer.md committed with any uncommitted hook row, the staged names printed first;
  push; level.
R904(e) — The next session, 12av, opens by the script from a brief of its own (R883(b)).
  That brief's item 0 writes this ruling as the next block (Block 302) and copies the
  applied lane-line file into 12au_close/ with r904.txt beside it; this ruling changes no
  rules file. claude-config is checked there at the commit the wrap leaves, level and
  clean but for other lanes' pending ledger rows, the lane lines found by content. Then
  the read of the first package that holds Class 1 rows, R902(d) joining the rules list
  at that brief's item 0 (R902(e)).
R904(f) — Session 12au closes now. After R904(d) has landed, run /wrap; this ruling
  authorizes /wrap's own commits and pushes and nothing else. The project primer and the
  global primer record the session as the lane line states it. Lane status: closed clean;
  next, 12av-OPEN. No process is signalled by this session: pid 2851035, an earlier
  process of this session that the closeout found stopped, is reported again with its
  state, and ending it is the PI's. Report the lane-line checks, the lane-line commit's
  full hash and its parent's, the lane-line file's sha256 and bytes, the wrap's
  verdict, this session's process id and its state, pid 2851035's state, and the
  archive command to be run after /exit.
===== END r904.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12av-OPEN] — session 12av open, made by SL1's script (R883(b)): a
  short pre-check; item 0 (R904 as Block 302; r904.txt and the 12au lane-line copy into
  12au_close/; this brief committed as pasted), its check written from the library
  (R890(c)); sl1_check.py once at the pinned bytes (R890(b)); the brief's own read of
  what runs beside the gate; the gate as a unit against 1029–1256 s; the evidence in a
  commit of its own. STOP for the architect.
PURPOSE: Open refactor session 12av on origin main and leave a verified base for the read
  of the first package that holds Class 1 rows. Mixed: two docs commits, git, one
  standard pytest gate. No engine, test, script, spec, codebook, tools or rules-file edit.
  No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12au was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AV-OPEN, it arrived
  cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12av_open, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 302 appended by the tool; nothing
  else); 12au_close/ (two new files, r904.txt and lane_line_12au_r904.txt; no file already
  there is changed); a new directory 12av_open/ (at item 0 brief_12av_OPEN.md; at step 4
  gate_12av_open/, gate_launcher_stdout.txt, hold_snapshot.txt, beside_12av_open.txt,
  sl1_printed_12av_open.txt and sl1_explained_12av_open.txt, each unless 4a holds it out);
  ~/scratch/12av-open/ (new); the claude-config ledger (one commit per evidence-engine
  commit); git push on both; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD (none is
  edited or removed; no dated line is added); the three rules files; every file already in
  12au_close/ and every earlier close or open directory; every file under
  docs/session-reports/tools/ (run, never edited); CLAUDE.md; the branches fast/12at-wb1
  and fast/12au-ta1, here and on origin (kept, not deleted, not moved);
  ~/scratch/12au-close/, ~/scratch/12au-fl7/ and ~/scratch/12ar-ctrl/ (read and copied
  from, never edited); every clone under ~/scratch (not entered, and no git command run
  inside one); every other entry of ~/scratch (nothing deleted, moved or cleaned); the
  thirteen held files of 12au_close/held_files_close.txt and the twelve files listed
  beside them (hashed where they lie by the script; not opened, not copied, not quoted,
  not committed, by any step or check of this brief); every home folder of another lane
  (not read); every process of another lane (read from /proc at 3a, never signalled);
  the health job, its script and its schedule; ollama.service (read only; no restart, no
  pull, no model call). Both provider key names are set in the session's shell: no value
  is read; the script and every check of this brief are run with both removed from their
  environment (R896(c)), and the gate's unit is given no variable but the one its
  launcher passes.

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
  in R751(c)'s scope, the "Expected values at session-12av open" block whole (0c).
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
    to after its exit (R893(b)). A series of short units of other lanes that begins and
    ends inside a gate's window is settled by no rule: R903(b) ruled one such gate
    confounded, for that gate only, and the next such gate goes to the PI with its
    figures. While the launcher's snapshots are as they are, a brief that launches a gate
    carries its own read of what runs beside it (R887(e)).

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-22
  19:45 America/Los_Angeles (UTC-08:00), which is 03:45 UTC on Wednesday 2026-12-23; it is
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
  MEASURED (the 12au-CLOSE final report, as R904 quotes it in Section 1):
    "Commit: 9c7493099ad11d88649baf701d61a7fc00ac3204, parent bf7ed90, 22:05:52 UTC, pushed and level.";
    "Ledger: 7b7cb361390c9a12c862b728d7410bedd7fb6fea, one row, no other lane's.";
    "The mean is 1142.669 s, so ×0.9 is 1028.402 and ×1.1 is 1256.935.";
    "00a486dbef5ee1450ab93eee1454c7d9ce9c373c54bb66c95360d6fb27c1c025, 12,325 bytes, 10 lines".
  READ (the architect's clone of origin main at 9c7493099ad11d88649baf701d61a7fc00ac3204,
    a full clone with both fast branches, made after the PI's message stamp of TIMING; to
    be re-read on the box, not trusted):
    R1. HEAD 9c7493099ad11d88649baf701d61a7fc00ac3204, its parent
        bf7ed9075f835332080c068cba86f624c368b665. The engine paths (engine, tests,
        scripts, analysis, review_specs) do not differ between
        3f0000719580352613d2cdc934d288fd441e4306 and HEAD. origin's fast/12at-wb1 is at
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 and its fast/12au-ta1 at
        3f0000719580352613d2cdc934d288fd441e4306. The plan: sha256
        9dbad07168ece7461f92a13407721bc96b9792c15ad7230f793628639b709639, 4969328 bytes,
        31109 lines, last line "The decision log in this file ends at R903.", last block
        301. In it 301 lines begin "**Block ", 258 begin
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
    R3. The architect's dry run of item 0 on a full copy of that clone, the date
        2026-12-23, the lane-line copy and the brief file stand-ins: r904.txt written from
        Section 1's text hashed to Section 1's value; the append printed
        "appended Block 302 (R904): +113" and --check-plan
        "Block 302 (R904): byte-identical True; generated 13666 B, plan 13666 B"; the plan
        then had 31222 lines and 4982994 bytes, the whole file with its line ends, sha256
        1370eef0a6fbb64c20051b85ffea1b4216794e92ce5a258cd578525c6b0fa318 (it holds the
        date), and ended "The decision log in this file ends at R904."; git diff --numstat
        read 113 and 0 for the plan. Readings; the box's figures govern.
    R4. Every term of 1e was run on that dry run through checklib.py at the pinned bytes.
        (i), (ii) and (iv) held, and (iii) for r904.txt: O1 on the four paths; O2; O4's
        append, 13666 B and 113 newlines appended; O5 on the six kinds, 301 to 302, 258 to
        259, 37 to 37, 5 to 5, 218 to 218 and 1 to 1; O3 over forty-five files. O3 given
        the directory 12au_close/ in place of its files did not hold, as 1e(iv) says. The
        four controls of 1e(vi) did not hold, as planted. NOT RUN as the box will run
        them: (v), which the architect ran with a stand-in list of four needles over the
        appended bytes, r904.txt, the two stand-in files and the four paths, finding
        nothing; and (iii) for the lane-line copy and the brief file. The architect does
        not have the box's needle list, the lane-line file or the brief file as pasted.
    R5. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, with --close-dir 12au_close
        and 2b's values. They exited 0 and printed sixteen READING lines, all in
        regeneration, and the summary
        "SUMMARY checks run 6; differences 0; excused 0; readings changed 16; exit 0". The
        first is between the markers, without the eight leading spaces. The other
        fifteen, each read whole, begin "READING regeneration | was Named by:" and append
        to a "Named by" line only ids of R892, R893, R895, R896, R897, R898, R899, R900,
        R901, R902, R903 or R904; no two of the fifteen are the same text. The sixteen
        lines as printed, in order, each with its line end, hash to
        7cb2731e2d9337a520b1c728103c3d2c0f24dd564d0bcf0802bfa010fadb5ed5; they hold no
        date.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2276 clauses in the log.
        ----- END the predicted Selection line -----
        The four diff files of 12au_close/ read as equal, the tools one with its header
        alone. The check clones, run alone, read three names from the plan's Scratch
        bullet, 12aq-close/recount_clone, 12at-close/recount_clone and
        12au-close/recount_clone. The other eighteen checks read the box, and the
        architect did not run them.
    R6. 12au_close/ holds thirty files, no lane_line_*.txt and no r904.txt; there is no
        12av_open/. Its gate references: collected_ids_12au_close.txt
        ceb024ffbe2488d0a2d7d41398a76b35d8d4208e4f4bb2abe22e676c72b13c66, 3828 lines; and
        durations_12au_open.txt
        f939d65bf6a50251a99606406c8b14f350f9773d6478e27a7cc392d05029cc15. Its
        temp_root_close.txt holds the temp root's listing at the closeout; its
        host_state_close.txt reads "kernel NV_ERR_NO_MEMORY lines this boot: 4". The gate
        log of record, 12au_FL7/gate_12au_fl7/gate.log, reads
        "collected 3845 items / 17 deselected / 3828 selected" and ends its summary
        "3827 passed, 17 deselected, 1 xfailed, 2 warnings"; that directory holds nineteen
        files. 12ar_GATEREAD/12ar_GATEREAD.md reads
        "J is another lane's process: pid 1483450, started 2026-12-19T21:08:07Z".
    R7. sl1_check.py, read from its source and described: its usage line asks for a
        --record path under ~/scratch; its claude_config check asks of the close
        directory exactly one lane_line_*.txt and reads that file's lines that begin "+"
        as the lane lines; its fingerprint check reads the record that
        12au_close/fingerprint_close.txt names after "compared against", which is
        docs/session-reports/migration-02/review_db_fingerprint_20260929T172123Z.json.
        Carried from the 12au-OPEN brief's R7 and not re-read by the architect: that the
        claude_config check prints nothing for a commit it classes as this lane's
        lane-line commit or as ledger rows alone, and that its temp_root line is printed
        only when the root's listing has moved.
    R8. 12au_CLOSE/brief_12au_CLOSE.md names the needle list its checks used:
        "~/scratch/12ar-ctrl/needles_other_homes.txt".
    R9. 12au_FL7/beside_12au_fl7.txt, read whole: its last section is headed
        "## the run time of the other lanes' user units inside the gate's window, from the journal, by kind (start and end lines paired by invocation)"
        and gives, for each kind of unit, how many overlapped the gate and how many of
        them had begun before it, their run time inside the window summed, longest and
        median, the wall time covered by at least one, the CPU time the journal gives and
        the number of distinct names; then all kinds together against the gate's wall
        time, with any unit begun in the window that has no end line by 60 s after it;
        then when the first and the last scope began, counted from the launch, and the
        median gap between starts; then the service runs longer than 5 s, counted and
        described by length and outcome; then whether the journal's text of any unit
        names pytest or an encode. It names no unit of another lane.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. The base (0b to 0e): HEAD and parent R1's, each proved by git cat-file -e
        (R783(d)); the tree clean, level with origin after a fetch, one worktree; the
        engine paths unchanged since 3f0000719580352613d2cdc934d288fd441e4306; the plan,
        the rules files and the tools at R1's and R2's values; 12au_close/ as R6 has it.
    I2. claude-config (0f): level with its origin after a fetch; clean, as FORM reads
        "clean"; the commit 7b7cb361390c9a12c862b728d7410bedd7fb6fea, the closeout's
        ledger commit, exists and is an ancestor of HEAD; every commit after it up to
        HEAD removes no ledger row of this lane and leaves this lane's lane lines as 0g
        finds them (R663(b) read with R834(b)), each listed with its hash, its files, its
        lane and its class. No git add of a directory there, at any step.
    I3. The lane-line file ~/scratch/12au-close/lane_line_12au.txt (0g) is the one R904(d)
        approved and the wrap applied: it has ten lines, five beginning with the ASCII
        hyphen and five with "+"; its five "+" lines, each without that first character,
        are one contiguous run in ~/claude-config/primer.md, in order, byte-equal, present
        once; the run of its five hyphen lines, each without that first character, is not
        there.
    I4. No survivor of this lane (0h): no process of this user, outside this session's own
        process tree, whose arguments name the repository's path or run_gate.sh, no
        pytest with its working directory in the repository, and no other claude process
        whose working directory is the repository, in any state, a stopped one included;
        no gate-* transient user unit loaded. One found = STOP, reported with its pid,
        state and start time, not signalled and not killed.
    I5. The needle list R8 names is present and holds at least one line (0i). It is read
        by 1e(v) and 4a and is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    E1. Carried from the 12au wrap's report through the unified plan, not set beside a
        line the architect read: the lane-line file's sha256 is
        00a486dbef5ee1450ab93eee1454c7d9ce9c373c54bb66c95360d6fb27c1c025 at 12325 bytes;
        claude-config's HEAD is 67d31caa50bb3f83df3872f7b8a8155931e73538, the lane-line
        commit, or a descendant of it; that commit's parent is
        7b7cb361390c9a12c862b728d7410bedd7fb6fea; the CC session
        8154ac93-18cc-4ebb-86fe-679ed600b12d has no live process; pid 2851035, the
        stopped earlier process of that session which the PI ended by hand, is not
        present; the needle list holds 23 lines. A later HEAD in claude-config is settled
        by I2, not by this item. A process of session 8154ac93 found in the repository is
        I4's stop, not this item's.
    E2. R3's figures, each printed beside the box's.
    E3. The script prints R5's sixteen lines and P2 to P5's as they apply, no DIFF line,
        and exits 0 (step 2). What stops is 2c's list, not this item.
    E4. The gate's wall time is inside 1029–1256 s, and no phase is slower than its
        reference by more than 10 s. What stops is 3d's list, not this item.
    E5. The program that wrote R9's section at 12au-FL7 lies in ~/scratch/12au-fl7/. If
        it does, it may be read and a copy of it run from ~/scratch/12av-open/ with this
        gate's values; if it does not, 3a's last section is written to R9's terms by a
        new program there. Either way the report says which.

CONTRACT (steps, in order; evidence under ~/scratch/12av-open/):

  STEP 0 — Pre-check, short (read-only but for the two fetches and the new scratch
    directory). The comparisons against the last close directory are the script's, at
    step 2.
    0a. date -u; pwd and the branch; say that this is a fresh session. The clock against
        TIMING.
    0b. evidence-engine: git fetch; I1's repository items; fast/12at-wb1 and fast/12au-ta1
        at R1's two commits here and on origin, a reading.
    0c. The plan: sha256, bytes, lines, last line, last block; no line begins
        "**Block 302.". Read the "Expected values at session-12av open" block whole and
        report any line of it that this brief contradicts or does not carry; such a line is
        a finding, and a stop only where a blocking item rests on it.
    0d. The three rules files and the five tools of R2, each by sha256.
    0e. 12au_close/'s listing against R6; 12av_open/ and ~/scratch/12av-open/ absent, the
        second then made.
    0f. claude-config: git fetch; I2; E1's values beside the box's.
    0g. The lane-line file: sha256, bytes and lines printed; I3, each test's result
        printed. The file is printed whole.
    0h. I4, by the process table, systemctl --user and tmux ls; E1's session id and pid
        searched for in the process table.
    0i. I5: the needle list's sha256, bytes and number of lines, and nothing of its text.
    A mismatch in a blocking item = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12au_close/r904.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. 12au_close/lane_line_12au_r904.txt, a byte copy of
        ~/scratch/12au-close/lane_line_12au.txt (the name's form is
        12at_close/lane_line_12at_r899.txt's); both hashed after the copy, equal to each
        other and to 0g's value.
    1c. ~/scratch/12av-open/block302.json, in the keys transcribe_ruling.py's docstring
        names: tag R904; transcribed = the commit's UTC date (TIMING); item
        "item 0 of the 12av-OPEN brief"; made_by PI; made_date 2026-12-22; session 12au;
        sentence form model, followed "12av-OPEN brief"; prev_ends R903; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 302 beside -----
        r904.txt, the lane-line copy and the brief file it orders
        ----- END 302 beside -----
        ----- BEGIN 302 report -----
        the PI's word "wrap" and the 12au-CLOSE final report (item 0 `bf7ed9075f835332080c068cba86f624c368b665`; closeout `9c7493099ad11d88649baf701d61a7fc00ac3204`)
        ----- END 302 report -----
        ----- BEGIN 302 report_short -----
        the PI's word "wrap" and the 12au-CLOSE final report (item 0 bf7ed90; closeout 9c74930)
        ----- END 302 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R3's.
    1d. 12av_open/brief_12av_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AV-OPEN line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1e. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12au_close/r904.txt; A
            12au_close/lane_line_12au_r904.txt; A 12av_open/brief_12av_OPEN.md. O2 over
            those four: nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan:
            lines beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated " by
            none; lines beginning "*Dated line, no note (R869(c), SL2), " by none; six-cell
            rows whose first cell begins "INT-" by none; the line "## Decision log" by none.
            By hand: the one new block line is for 302 and R904; the staged plan's last line
            is "The decision log in this file ends at R904."; --check-plan prints
            "byte-identical True" and exits 0; the numstat for the plan is read into the
            evidence (R772(c)).
        (iii) By hand: r904.txt has Section 1's sha256; the lane-line copy has 0g's; the
            brief file has 1d's.
        (iv) O3, by files and never by a directory that gains a file (12au_close/ gains
            two, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json, and
            every file 12au_close/ holds at HEAD, the list taken from git ls-tree at HEAD,
            have HEAD's blob ids; ignored files not examined.
        (v) O8, the whole-components rule, with I5's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r904.txt, the lane-line copy, the brief file, and the four paths as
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
        the staged set, modelled on 1c836142366b6a7768ca79d67119ddb2e04fa0fb's (a wrap
        ruling with its lane-line copy and the brief file). Push; level. Then the ledger
        row the hook wrote, in ~/claude-config: the staged names printed first,
        PROJECT_LEDGER.md alone staged, the message with its subject and trailers
        (R680(b)), other lanes' pending rows it carries counted and named (R654(d)); push;
        level. A failure or a crash of the check = STOP, nothing committed (R705(d),
        R763(c)); the files are left as they stand on disk and reported.

  STEP 2 — The script, once: the run of record (R883(b), R890(b)).
    2a. git fetch in both repositories. sl1_check.py and checklib.py hashed against R2's
        two pinned values straight before the run; a mismatch = STOP, the script not run.
    2b. ~/scratch/12av-open/sl1_values_12av_open.json, in sl1_values_template.json's keys:
        expected_head the 1f commit's full hash; expected_parent
        9c7493099ad11d88649baf701d61a7fc00ac3204; ruling path
        docs/session-reports/session-12/12au_close/r904.txt with Section 1's sha256; block
        number 302 with block302.json's object as 1c composed it; band low 1029, high
        1256, source "R904(b)"; exceptions an empty list; no paths key. Quote the file.
    2c. The run, from the repository root, both provider key names removed from its
        environment, as the script's usage line has it: --repo the repository,
        --close-dir docs/session-reports/session-12/12au_close, --values 2b's file,
        --record ~/scratch/12av-open/sl1_record_12av_open.txt, no --only and no
        --nightly-ref; stdout by redirect to ~/scratch/12av-open/sl1_printed_12av_open.txt;
        the exit status recorded. It is run once and not edited. Predicted, each to be
        measured:
        P1. Sixteen READING lines in regeneration: R5's Selection line, and fifteen
            "Named by" lines that only append ids of R892, R893 or R895 to R904. The
            sixteen, in the order printed, each with its line end, are hashed and set
            beside R5's hash; an unequal hash is a reading where every line is still of
            these two kinds, and the lines are then printed whole.
        P2. READING lines in claude_config, one for each commit after the closeout's
            ledger commit that changes primer.md outside this lane's lane lines or
            changes a file other than the ledger: another lane's committed change,
            classed by the script's own record line for it and set beside 0f's class.
        P3. One READING line in temp_root, if the root's listing has moved from the one
            12au_close/temp_root_close.txt holds. It is printed only if the listing has
            moved, and is recorded, never matched (R647(c)).
        P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only
            if it has moved from R6's 4.
        P5. A READING line in ollama naming models resident at the read, another lane's,
            only if one is resident.
        P6. The SUMMARY line; exit status 0.
        The script reads every nightly and health log dated after
        12au_close/nightly_20261222.txt and 12au_close/health_job_20261222.txt, a nightly
        against 12au_close/expected_nightly_20261223.md; a job that matches prints
        nothing, and one that has not yet run is not read.
        Every line the script prints is classed in
        ~/scratch/12av-open/sl1_explained_12av_open.txt, in the form of
        12au_open/sl1_explained_12au_open.txt: its header naming the two hashes as hashed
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
    equal to 3f00007's.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12au_FL7/beside_12au_fl7.txt, every section of
        it. Two reads, the first straight before 3b and the second after gate_rc.txt is
        written, each of every process on the host, of every user: pid, start time, user,
        state, CPU seconds since its start, and its kind, which is its comm name and
        nothing else. ~/scratch/12av-open/beside_12av_open.txt lists, with no threshold
        of age: every process in both reads that used 5 CPU seconds or more between them;
        every process in one read and not the other that had 5 CPU seconds or more at
        its read; each as pid, start time, kind, CPU seconds, and one of "this session",
        "the gate's unit", "this user, another lane", "root" or "another user". Beside
        them: the host's CPU split between the reads from /proc/stat; from the user
        journal between the gate's launch and exit, the count of units started and
        stopped, those of this lane named and the rest given as a count by kind; J, by
        R6's pid and start time, as present or not present at each read, whatever its
        figures; and, as its last section, the run time of the other lanes' user units
        inside the gate's window, to R9's terms, by E5's program. No command line, path,
        working directory or unit name of another lane is written. A process that
        started and ended between the reads is not seen by the two reads, and the file
        says so; the journal's sections stand beside that gap. The read proves itself by
        the gate's own unit: its CPU time from the journal's line for it must be above
        zero and is printed; if not, the read is UNPROVEN and said so, and the gate
        stands. The launch does not wait for a job this read finds: R805(f)'s hold names
        a full suite or an encode.
    3b. The hold (R805(f)): the snapshot written to ~/scratch/12av-open/hold_snapshot.txt
        in the form of 12au_open/hold_snapshot.txt, its last line saying whether the hold
        was needed. The clock against TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12av-open/gate_12av_open/, session_name 12av_open (its home is the
        transient user unit gate-12av_open, no memory cap; never a CC background task),
        ref_ids docs/session-reports/session-12/12au_close/collected_ids_12au_close.txt,
        ref_durations docs/session-reports/session-12/12au_close/durations_12au_open.txt,
        no selection. What the launcher prints goes by redirect to
        ~/scratch/12av-open/gate_launcher_stdout.txt and is reported at launch: the launch
        line, the unit's status and the Linger line. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required; a stop line is
        reported if one appears); the Ollama journal between the launch and the exit, a load
        or a generate there = STOP and a read-only request a reading (R696(b)); the temp
        root's listing as run_gate.sh wrote it (R660(c)); the nineteen files present by name
        against 12au_FL7/gate_12au_fl7/'s, the durations file's name apart; then 3a's
        second read. Required: the collection line
        "collected 3845 items / 17 deselected / 3828 selected", the counts 3827 passed, 1
        xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured against E4: the wall time against 1029–1256 s, and outside
        it reported with what ran beside it named by kind and the number of tests selected,
        not adapted to and not re-run (R864(a)); durations against the reference, any phase
        slower by more than 10 s named. The durations reference is the 12au-OPEN gate's:
        it lacks the five tests the second package added and holds the six that retired
        with the two scripts, so those phases have no counterpart, and each is named as
        such and not as a difference.
        For the ruling that accepts the gate, the report states, from the hold snapshot,
        the two host snapshots, the temp root's listing and 3a's file: whether a full
        suite of another lane or an encode ran between launch and exit; how long other
        lanes' other test runs lasted, together; whether the launch was made at the bound
        of a hold; whether J was present; whether a job of J's kind, or a series of batch
        units of another lane, ran beside the gate from before its launch to after its
        exit; and whether a series of units of other lanes began and ended inside the
        window, with the figures of 3a's last section. How the gate enters the series is
        the next ruling's to state.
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
        held out. It stays in ~/scratch/12av-open/ unedited, is not staged, and is
        reported by name with its sha256, bytes and lines and nothing of its content.
        Negative control: the same read over a scratch copy of hold_snapshot.txt with one
        needle's own text planted must report a hit; if it does not, the read is
        UNPROVEN = STOP before the commit. The control file is not committed. No held
        file is opened. The needle list holds no unit name (R904(c)): by hand, and said
        to be by hand, a file this step would stage that is seen to name a user unit of
        another lane is held out the same way, unedited, and reported.
    4b. cp, each file unless 4a holds it out: the gate's nineteen files into
        12av_open/gate_12av_open/; gate_launcher_stdout.txt, hold_snapshot.txt,
        beside_12av_open.txt, sl1_printed_12av_open.txt and sl1_explained_12av_open.txt
        into 12av_open/. Every sha256 equal after; scratch untouched.
    4c. The step-4 check, from the library: O1, the staged set is exactly 4b's files less
        the held-out ones, every one as A; O2 over them, nothing else, ignored files not
        examined; by hand, no staged path is the script's record, its values file,
        block302.json, a check or its evidence, E5's program, the needle list or 4a's
        control file; the numstat read into the evidence (R772(c)); one negative control,
        O1 given one path more does not hold. <check> && <commit>, one line, after one
        dry run; docs(session-reports) scope (R751(e)); the message from the staged set,
        modelled on 118f3c9847a610352916a9736a9bfa915fd99788's. Push; level. The
        fingerprint compared once after the push, by .venv/bin/python -m
        engine.tools.db_fingerprint data/surgical_autonomy/review.db --compare with R7's
        record, IDENTICAL. The ledger row as at 1f.

ACCEPTANCE GATES (each step's stated values are its gate; in summary):
  G1. Step 0: I1 to I5 held, every full hash proved; E1 printed beside the box's values.
  G2. Step 1: one commit that passed 1e in one chain, its four controls having failed as
      planted; r904.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: the script run once at the pinned bytes; every printed line classed; no
      stop condition of 2c met.
  G4. Step 3: 3a's two reads made and its file written with its last section, proved or
      said to be unproven; the gate green at the required counts, ids 0 / 0, no load in
      its window, inside the band or reported outside it; the hold reported as taken or
      not needed; the facts for the accepting ruling stated.
  G5. Step 4: 4a's control reported its hit; every copy sha256-equal to its source; each
      held-out file reported and not staged; pushed, level, fingerprint IDENTICAL; the
      ledger row.

OUT OF SCOPE: the read of the first package that holds Class 1 rows and every later
  brief; R902(d)'s entry in the rules list, which is that read's item 0; any ruling on a
  finding of this open, how the gate enters the series among them; any edit to a tool,
  the launcher's snapshots included; a second run of the script; an exception in the
  values file; session_open_check.py, the recount and the row count (R883(b), clauses 1
  and 7); any dated line or other plan line; any rules-file change; any unit or row
  moved; any change to the band; the held files' backup or publication; deleting, moving
  or cleaning anything under ~/scratch or the pytest temp root; killing, signalling or
  cleaning any process, unit, tmux session or worktree, J and any earlier process of a
  CC session included; any file of another lane; either primer; any model call or Ollama
  restart; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12av-open/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)). A count arrived at by eye is said to be so; a computed one is quoted from its
  output. A proof that files are unchanged never uses git status on a path git ignores. J
  and every other process of another lane are named by pid, start time and kind only, in
  every file and in the report; no unit of another lane is named anywhere. What may be
  committed is settled by 1e(v) and 4a, and by nothing else in this brief. 2c's stop
  list, 3a's read and threshold, and 4a's rule are this open's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then (0) the pre-check: 0a's clock; I1 to I5 each as held or not; the
  claude-config chain from 7b7cb36 with each commit's hash, files, lane and class, and git
  status --porcelain there whole; E1's values beside the box's; I3's tests; 0h's findings;
  0c's lines of the plan's block this brief contradicts or does not carry. (1) item 0: the
  rendered header; the sha256, bytes and lines of r904.txt, the lane-line copy and the
  brief file; what the append and --check-plan printed; R3's figures each beside the
  box's; the check's text, both its outputs, each operation's result lines, (v)'s count of
  hits with each one's class, the hand assertions named, and the four controls' lines;
  the new sha256, bytes and lines of the plan; the commit, its staged names, its ledger
  commit. (2) the script: the two hashes; the values file; the command as run; the exit
  status; the counts of DIFF, EXCUSED and READING lines; every printed line with what
  explains it; P1's hash beside R5's; each prediction not printed with the record's line;
  2d's lines. (3) the gate: 3a's file whole, whether the read proved itself and which
  program wrote its last section (E5); the hold; what the launcher prints; the journal
  start line; the collection and summary lines, the wall time beside the band, ids,
  durations; the journal window; the facts for the accepting ruling. (4) the evidence
  commit: 4a's control line, the count of files read, each hit's class, each held-out file
  by name with its sha256, bytes and lines; the staged set; the commit and its ledger
  commit; the last fingerprint line. Then this session's own process id and start time,
  and every other claude process whose working directory is the repository, each with its
  pid, start time and state, or "none". Then findings and CC's own departures, numbered,
  each with its quoted line, anything in R1 to R9 or E1 to E5 the box contradicts among
  them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: I1
  to I5 before item 0; a 1a mismatch, a refused render or append, or a check that fails,
  crashes or has an unproven control before the item-0 commit; 2a's hash mismatch before
  the run; a stop condition of 2c before the gate; the clock at the launch bound before
  step 3; a stop condition of 3d or 4a's control reporting no hit before the evidence
  commit. An expectation mismatch (E1 to E5), a file held out at 4a, 3a's read unproven,
  and a pre-existing finding outside these steps are reported and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the package's read or any other brief. Await the
  next brief or ruling in this session.
  STOP-12AV-OPEN

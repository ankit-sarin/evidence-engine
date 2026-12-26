CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO WRITE (R925, the 12ax wrap ruling; it is not in the log)
================================================================================

R925 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 323.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r925.txt. The lines between them, exclusive of
those two, are the byte content of r925.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r925.txt: sha256
e686e29c548e334b6683e242447cf45f921381ea8bf1bc3e458c611f9c785feb, 9073 bytes with its
line ends, 115 lines, one trailing newline. The block pasted at the 12ax wrap carried a
"CLAUDE CODE" header, a paragraph above the ruling, two marker lines and a handback below
it; they are not part of r925.txt. The ruling holds no marker line of its own and no
backtick.

===== BEGIN r925.txt =====
RULING [evidence-engine 12ax-R925] — wrap ruling: the 12ax closeout accepted; the band for
  12ay recorded, 1045–1276 s, as the closeout computed it under R864(a); 201 rows, by
  arithmetic and not by a recount; four stops in session 12ax and five errors of the
  architect's; no primer note; lane line approved on its checks and applied; close now
STATUS: PI ruling, 2026-12-25 UTC, session 12ax, on architect recommendation, on the PI's
  words "Close the session. after this" and the 12ax-CLOSE final report (item 0
  861e956032969515476d5110196f3a022c1243d8; closeout
  3f017cbeb02465f0e2243a44436d79c55fa4af00). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R924's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ax-CLOSE final report, quoted; wrapped lines joined):
    "12ax-CLOSE is finished: session 12ax's closeout is committed and pushed.";
    "Ledger: each ledger commit carries one row of this lane and none of another's.";
    "Exit 1, 23 lines: DIFF 5, READING 17, one summary line. Nothing on the stop list.";
    "Result: CLOSE-CHECK PASS, with the same output in the dry run and in the commit's chain.";
    "The second run exited 0 with 17 checks and one temp-root reading.";
    "A program then proved that only that one line differs, and that the expected-values block is byte-identical.";
    "so, under R923(c)'s reading: a model this repository names nowhere under its five engine paths";
    "This session: pid 724564, started 2026-12-25 19:30:59 UTC, state S. Earlier processes of this session: none running.";
    "~/scratch/12ax-close/lane_line_12ax.txt: sha256 511d1e8080466c514ec1738b841d0ce92311c178ee275f57d94b0759245c68e0, 16,521 bytes, 10 lines.";
    and, from its table of commits: item 0's ledger commit
    0cb0e01a0d465d52b7d893a25e930290eccefec9 and the closeout's
    3cedf076542cc5f9dcb0b5bc676b657b8091b4ae.
  READ (the architect's clone at origin main 3f017cbeb02465f0e2243a44436d79c55fa4af00):
    its parent 861e956032969515476d5110196f3a022c1243d8; twenty-eight files added and
    the plan changed, nothing else; the plan's sha256
    18784486de5bdb413a4911e08d4113f16dcf26cd33c9cf14c16357e10a93a2b7, 5399868 bytes, 33981
    lines, last line "The decision log in this file ends at R924."; 12ax_U2B/r924.txt
    and 12ax_CLOSE/brief_12ax_CLOSE.md byte-identical to the architect's copies;
    12ax_close/ holding twenty-eight files and no lane-line file; its
    band_computation.txt reading "rounded inward: 1045–1276 s"; its
    sl1_rehearsal_12ax_close.txt ending
    "SUMMARY checks run 17; differences 0; excused 0; readings changed 1; exit 0"; and
    its nightly_20261225.txt ending
    "-- match: collection True; summary True; exit-last True; durations True; journal-empty True; lock True; ids True; head True".
  READ (the PI's messages of this architect session): his words quoted in STATUS, by
    which R924(d) ordered the close; the closeout's report came with no further word.
  INFERRED — BLOCKING (verified before R925(d) is carried out; false = STOP, nothing
    applied): the lane-line file on the box is the one the closeout drafted, at the
    sha256 of (d)(i). The architect could not rebuild it from the report's paste, whose
    line wrapping does not give the file's bytes; it lies in scratch.

R925(a) — The 12ax closeout is accepted as committed: item 0 861e956 (Block 322; the
  note on INT-j12-8; r924.txt; the notes program and its output; the brief file),
  ledger 0cb0e01; the closeout 3f017cb (the closure and the 12ay expected-values
  block; 12ax_close/'s twenty-eight files; the band computation; the script's run of
  record, exit 1 on the five differences the brief predicted, four from the engine
  commits 3d0bbda and d585949 and one for the tree of the 2026-12-25 nightly, and no
  other), ledger 3cedf07. It is the seventh closeout made by sl1_check.py (R885(c)).
  The 2026-12-25 nightly ran on 3d0bbda and matched U2's gate in every line read. The
  look-up of R924(b) names the model loaded in the U2B gate's window: one this
  repository names nowhere under its five engine paths; R923(b) stands on firmer
  ground and is not changed. The report's findings: the rehearsal's first run
  failed on four files that were not in the form its reader takes, and they were
  rewritten with no measured value changed, as the form orders; that a long test
  path is shortened in the three diff files is an item for the tools list, carried
  by the next closure; and where the closure and the lane line differ, on a model
  another lane has loaded, the lane line is right, R923(c) now reading that case,
  and the closure is not edited. Its three departures are accepted. The first is a
  reading: the second rehearsal read the closure one line short of its final text,
  the expected-values block being byte-identical, and the next open's run is the
  check of record. The brief's expectation X2 gave x0.9 as 1044.038 where the full
  precision gives 1044.039: the architect's rounding, the fifth error of the session,
  with no effect on the band.
R925(b) — The band for session 12ay is recorded: 1045–1276 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1160.043 s, of the last four standard gates on this
  host state that entered the series with nothing beside them, 1144.90 (R905(b)),
  1175.99 (R916(b)), 1159.15 (R917(b)) and 1160.13 s (R919(b)), rounded inward. The
  series has twenty-seven members, twelve confounded. This ruling records the band
  and does not choose it. No recount was made (R883(b), clause 7; R924(d)): the rows
  are 201 by arithmetic on the 12av recount, less INT-j12-7, by class 67 / 33 / 101; by
  lane 137 SLOW and 64 FAST, or 138 and 63 with C38 counted slow (R901(d)); all
  readings until the next package close counts them. The count for session 12ax is
  R924(e)'s, with the fifth error of (a), and this ruling is the PI's ninth.
R925(c) — No note for the global primer and no rules file change.
R925(d) — The lane line (~/scratch/12ax-close/lane_line_12ax.txt). The clock is read by
  date -u first; inside the day's window (R812(a)), or within 15 minutes of its opening,
  hold and say so. Then these checks, each run on the file and printed.
  (i) Its sha256 is 511d1e8080466c514ec1738b841d0ce92311c178ee275f57d94b0759245c68e0.
  (ii) It has ten lines, five that begin with the ASCII hyphen and five that begin "+";
  its five hyphen lines, each without that first character, equal this lane's five lane
  lines in ~/claude-config/primer.md, found by content as one run, present once
  (R834(b)); its "+" lines hold each of 3f017cb, R924, 12ay and "201"; the file is
  printed whole.
  Any check false = STOP before anything is applied, and report what stands. Otherwise
  apply it as R918(d) applied its own: the five lane lines replaced by the five "+"
  lines, each without its first character, in primer.md, applied from the file;
  primer.md committed with any uncommitted hook row, the staged names printed first,
  other lanes' pending rows counted and named (R654(d)); push; level. A state of
  claude-config that another lane's ordinary work has changed is a reading and does
  not stop this (R922(d)). Each chain of commands here is joined with && throughout
  or run as a script file under its own bash.
R925(e) — The next session, 12ay, opens by the script from a brief of its own (R883(b)).
  That brief's item 0 writes this ruling as the next block (Block 323) and copies the
  applied lane-line file into 12ax_close/ with r925.txt beside it. claude-config is
  read there at the commit the wrap leaves, the lane lines found by content. Then
  what the PI rules next.
R925(f) — Session 12ax closes now, on these terms (R905(c)). Before /wrap, every claude
  process of this session is listed, with the evidence for each that it is this
  session's: its place in the chain of parents of the process now running, or the
  session file that names it. Each earlier one found stopped is ended by its process
  id with the terminate signal, SIGTERM, sent once. Never signalled: the process now
  running or a parent of it; a process that cannot be shown to be this session's; any
  process of another session or lane. Those are reported and left to the PI, the four
  the closeout report lists among them: pid 3496017, stopped, and pids 723662, 741777
  and 741796. For each process: its id, start time and state before and after. One
  that does not end is reported, not pursued. On the closeout report nothing of this
  session's is left to end; the list is made all the same. Then, after (d) has
  landed, run /wrap; this ruling authorizes /wrap's own commits and pushes and
  nothing else. The project primer and the global primer record the session as the
  lane line states it. Lane status: closed clean; next, 12ay-OPEN. Report the
  lane-line checks, the commit's full hash and its parent's, the lane-line file's
  sha256 and bytes, the process list with its evidence and states, the wrap's
  verdict, and the archive command to be run after /exit.
===== END r925.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ay-OPEN] — session 12ay open, made by SL1's script (R883(b)): a
  short pre-check; item 0 (R925 as Block 323; r925.txt and the 12ax lane-line copy into
  12ax_close/; this brief committed as pasted), its check written from the library
  (R890(c)); sl1_check.py once at the pinned bytes (R890(b)); the brief's own read of
  what runs beside the gate; the gate as a unit against 1045–1276 s; the evidence in a
  commit of its own. STOP for the architect.
PURPOSE: Open refactor session 12ay on origin main and leave a verified base for what the
  PI rules next. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, tools or rules-file edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12ax was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AY-OPEN, it arrived
  cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ay_open, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 323 appended by the tool; nothing
  else); 12ax_close/ (two new files, r925.txt and lane_line_12ax_r925.txt; no file
  already there is changed); a new directory 12ay_open/ (at item 0 brief_12ay_OPEN.md; at
  step 4 gate_12ay_open/, gate_launcher_stdout.txt, hold_snapshot.txt,
  beside_12ay_open.txt, ollama_window_12ay_open.txt, sl1_printed_12ay_open.txt and
  sl1_explained_12ay_open.txt, and model_lookup_12ay_open.txt if 3d makes it, each unless
  4a holds it out); ~/scratch/12ay-open/ (new); the claude-config ledger (one commit per
  evidence-engine commit); git push on both; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD (none is
  edited or removed; no dated line is added); the three rules files; every file already in
  12ax_close/ and 12ax_CLOSE/ and every earlier close or open directory; every file under
  docs/session-reports/tools/ (run, never edited); CLAUDE.md; the branches fast/12at-wb1,
  fast/12au-ta1 and fast/12av-c1p1, here and on origin (kept, not deleted, not moved);
  ~/scratch/12ax-close/, ~/scratch/12ax-u2b/ and ~/scratch/12ar-ctrl/ (read and copied
  from, never edited); every clone under ~/scratch (not entered, and no git command run
  inside one); every other entry of ~/scratch (nothing deleted, moved or cleaned); the
  eighteen held files of 12ax_close/held_files_close.txt and the twelve files listed
  beside them (hashed where they lie by the script; not opened, not copied, not quoted,
  not committed, by any step or check of this brief); every home folder of another lane
  (not read); every process of another lane (read from /proc at 0h and 3a, never
  signalled); the health job, its script and its schedule; ollama.service (read only; no
  restart, no pull, no model call; the one request beyond a GET is 3d's look-up, which
  shows a model's record and is made only where 2c or 3d orders it). Both provider key
  names are set in the session's shell: no value is read; the script and every check of
  this brief are run with both removed from their environment (R896(c)), and the gate's
  unit is given no variable but the one its launcher passes.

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
  R890(c), R869(c), R864(a), R812(a), R805(f), R696(b), R834(b), R663(b) and R654(d). Read
  the plan in R751(c)'s scope, the "Expected values at session-12ay open" block whole
  (0c). Readings the rules file does not hold are stated here for this brief, each from
  its ruling in the decision log:
  - Other lanes (R922(d), the PI's instruction to the architect): at every step, a state
    of claude-config or of the shared ledger that another lane's ordinary work has
    changed is a reading, classed and reported, and the work goes on: pending rows of any
    lane, another lane's commits, and a row of this lane's that another lane's commit has
    carried, which is then this lane's ledger commit for it, accepted as found. What
    stops there is a ledger row of this lane removed or altered, this lane's lane lines
    not standing (R663(b)), and whatever else R654(d) itself still orders as a stop, as
    the rules file has it: R922(d) changes no stop a standing rule orders.
    ~/claude-config is shared by the lanes and is not another lane's place; "clean"
    there means clean but for pending ledger rows (R862(a)).
  - A file that names another lane's path the record does not hold is held out of a
    commit, unedited (R835(b)); a file whose such token the record already holds is kept
    (R898(a)), and a hold-out made by hand is no narrower than that (R914(c)). What is
    held is a held file's content; its listed path is not a hit (R889(a)). A scan before
    a commit reads what the commit adds, never lines the record already holds (R891(a)).
  - A brief that commits a gate's snapshots also scans them for home-folder paths the
    record does not hold (R908(c)); in that scan the health job's own dated log passes,
    matched whole and exactly (R911(b)). 4a states the scan in full.
  - ~/logs is the host's shared log directory and not another lane's place (R842(d)).
  - How a gate enters the series (readings of R864(a) for the ruling that enters it). A
    gate that J, or a job of J's kind, runs through is confounded (R887(b)); so is a gate
    beside which a series of batch units of another lane ran from before its launch to
    after its exit (R893(b)). R917(b), in the words approved, on one line:
    "Under R864(a), service units of other lanes that begin and end inside a gate's window do not make the gate confounded where their run time inside the window, summed, is under 60 s and the journal's text of none names pytest or an encode. Anything more goes to the PI."
    R919(b), in the words approved, on one line:
    "Under R864(a), test runs of other lanes inside a gate's window do not make the gate confounded where their run time, summed, is under 60 s, whether or not any of them was a full suite. Anything more goes to the PI."
    While the launcher's snapshots are as they are, a brief that launches a gate carries
    its own read of what runs beside it (R887(e)), with a section on services that did
    not both begin and end inside the window (R919(c)).
  - Model traffic in a gate's window (R923(c), a reading of R696(b), stated in full as
    that clause orders), in the words approved, on one line:
    "A model load or a generate in a gate's window is a reading and not a stop where every model the journal's load lines name, and every model resident at the gate's two reads, is one this repository names nowhere under its five engine paths, and the gate's log holds no blocked call. The gate then enters the series confounded. A load or a generate of a model this repository names stays a stop."
    Made exact by the architect in R923(c) and here: a model is one this repository
    names where its name, as a fixed string, is found in a file tracked under engine,
    tests, scripts, analysis or review_specs at the gate's commit; where the journal
    gives a load by a digest, its name is taken from a read-only request to Ollama that
    shows a model's record, never one that loads, generates or pulls, made as part of
    the gate's own evidence (R924(b)); a model whose name cannot be established is
    treated as one this repository names. The gate's log holds no blocked call where no
    line of gate.log holds the fixed string "BLOCKED:", the word the suite's fence
    writes (tests/conftest.py).
  - In this tool's shell set -e does not halt a chain of commands (R913(c)). Every chain
    of this brief in which a later command must not run after a failed one is joined
    with && throughout, or is one script file run under its own bash, and the report
    says which.

TIMING: valid from issue. The issue time is the PI's message stamp, Friday 2026-12-25
  21:07 America/Los_Angeles (UTC-08:00), which is 05:07 UTC on Saturday 2026-12-26; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 60 minutes before
  one opens, STOP at once, write nothing and say so; the 60 minutes are this brief's own
  bound, set so that steps 0 to 2 and the gate fit before the opening. The gate must exit
  before the next opening of a day's window: if step 3 cannot launch by 30 minutes before
  that opening, its hold included, STOP before step 3 and report; item 0 and step 2
  stand. Within 15 minutes of an opening no commit is made: hold with the work on disk and
  resume after 10:35 UTC. Every date, weekday and opening is read from date -u, never from
  this paragraph. The block's transcribed date is the item-0 commit's UTC date, read by
  date -u straight before the render; if the commit would land on another UTC date, the
  metadata file is rewritten and the block rendered again before the append. Its made
  date is the ruling's own, 2026-12-25, read from its STATUS line.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ax-CLOSE final report, as R925 quotes it in Section 1):
    "~/scratch/12ax-close/lane_line_12ax.txt: sha256 511d1e8080466c514ec1738b841d0ce92311c178ee275f57d94b0759245c68e0, 16,521 bytes, 10 lines.";
    and, from its table of commits, the closeout's ledger commit
    3cedf076542cc5f9dcb0b5bc676b657b8091b4ae.
  READ (the architect's clone of origin main at 3f017cbeb02465f0e2243a44436d79c55fa4af00,
    a full clone with the three fast branches, made at 05:08 UTC on 2026-12-26, after the
    PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. HEAD 3f017cbeb02465f0e2243a44436d79c55fa4af00, its parent
        861e956032969515476d5110196f3a022c1243d8. The engine paths (engine, tests,
        scripts, analysis, review_specs) do not differ between
        d585949b250448786b7dd88a8dd2f19659a9a6c2 and HEAD. origin's fast/12at-wb1 is at
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760, its fast/12au-ta1 at
        3f0000719580352613d2cdc934d288fd441e4306 and its fast/12av-c1p1 at
        e5433d2ced2960353798668c12fd60347e4f3f15. The plan: sha256
        18784486de5bdb413a4911e08d4113f16dcf26cd33c9cf14c16357e10a93a2b7, 5399868 bytes,
        33981 lines, last line "The decision log in this file ends at R924.", last block
        322. In it 322 lines begin "**Block ", 279 begin
        "The decision log in this file ends at R", 38 begin "*Dated ", 6 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once.
    R2. The rules files at HEAD: docs/plan/STANDING_RULES.md
        a5d722b62c9e1ac3173f70efacbb103e26eacf13f1d4848787e04c1ecb3b613b, its Selection line
        "- Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log.";
        docs/plan/standing_rules_ids.txt
        043652073d6bd7e4b01b09819b04de08063ada1b999f7a412ac682a9b374404d;
        docs/plan/standing_rules_glosses.json
        8af72375b91d8ccf0099d979a49c08f34ef3a290c7a29aa0747d2950c10bcb01. The pinned bytes
        (R890(b)): sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py
        db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319.
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151; launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327.
    R3. The architect's dry run of item 0 on a full copy of that clone, the lane-line
        copy and the brief file stand-ins, made once with the date 2026-12-26 and once
        with 2026-12-27: r925.txt written from Section 1's text hashed to Section 1's
        value; the append printed "appended Block 323 (R925): +126", and --check-plan
        printed "Block 323 (R925): byte-identical True; generated 15592 B, plan 15592 B";
        the plan then had 34107 lines and 5415460 bytes, the whole file with its line
        ends, and ended "The decision log in this file ends at R925."; its sha256, which
        holds the date, was
        75f0f5daafdc4bf45470b12f075f9e0f360be89b70a5c86854f93bdcb7ed480c with 2026-12-26
        and 99b6f84877fe6e507790fbac54f6f5daa08c2f160eca3299ebd1fdbbc16908f4 with
        2026-12-27; git diff --numstat read 126 and 0 for the plan. Readings; the box's
        figures govern.
    R4. Every term of 1e was run on that dry run through checklib.py at the pinned bytes.
        (i), (ii) and (iv) held, and (iii) for r925.txt: O1 on the four paths; O2; O4's
        append, 15592 B and 126 newlines appended; O5 on the six kinds, 322 to 323, 279 to
        280, 38 to 38, 6 to 6, 219 to 219 and 1 to 1; O3 over forty-six files. O3 given
        the directory 12ax_close/ in place of its files did not hold, as 1e(iv) says. The
        four controls of 1e(vi) did not hold, as planted. NOT RUN as the box will run
        them: (v), which the architect ran with a stand-in list of four needles over the
        appended bytes, r925.txt, a stand-in lane-line file, this brief's text and the
        four paths, finding nothing; and (iii) for the lane-line copy and the brief file.
        The architect does not have the box's needle list, the lane-line file or the
        brief file as pasted.
    R5. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, committed there and not
        pushed, with --close-dir 12ax_close and 2b's values. They printed no DIFF line
        and sixteen READING lines, all in regeneration. The first is between the markers,
        without the eight leading spaces. The other fifteen, each read by program, begin
        "READING regeneration | was Named by:" and append to a "Named by" line only ids
        of R906, R907, R908, R909, R910, R913, R914, R916, R917, R918, R919, R921, R922,
        R923, R924 or R925; no two of the sixteen are the same text. The sixteen lines
        as printed, in order, each with its line end, hash to
        3e4deab0a8227ff1085f9aa9c7e05299afaecba4ce2eab57b8e94bbab3665bde; they hold no
        date.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 102, Tier B 8, 110 of 2388 clauses in the log.
        ----- END the predicted Selection line -----
        The check values matched Block 323 by --check-plan, the band 1045 and 1276 and
        r925.txt's hash. The four diff files of 12ax_close/ read as equal, the tools one
        with its header alone: they were written at the closeout on an engine tree equal
        to HEAD's, so no difference is predicted for diffs or for repo_state's tree line.
        Run beside them, repo_state printed one DIFF line, ahead of origin by one, which
        belongs to a dry run that is not pushed and not to the box; and clones read four
        names from the plan's Scratch bullet, 12aq-close/recount_clone,
        12at-close/recount_clone, 12au-close/recount_clone and 12av-close/recount_clone,
        none of which the architect's machine holds. The other seventeen checks read the
        box, and the architect did not run them.
    R6. 12ax_close/ holds twenty-eight files, no lane_line_*.txt and no r925.txt;
        12ax_CLOSE/ holds three files; there is no 12ay_open/. The gate references:
        12ax_close/collected_ids_12ax_close.txt
        3d88e076d8208ae0ba4538ea400e408248dad4112c9c02bc8794d5e2f469113b, 3876 lines; and
        12ax_close/durations_12ax_open.txt
        d7370a6b4e939e735632fa975322e1cfacabd7fb7d4408c6bcd684a77366311e, which lacks the
        twenty tests added since the gate it was taken from. Its band_computation.txt
        holds "rounded inward: 1045–1276 s"; its temp_root_close.txt holds the temp
        root's listing at the closeout; its host_state_close.txt reads
        "kernel NV_ERR_NO_MEMORY lines this boot: 6"; its ollama_reads.txt records one
        resident model at the closeout's read, a model of another lane; its
        held_files_close.txt has thirty rows. The gate log of record,
        12ax_U2B/gate_12ax_u2b/gate.log, reads
        "collected 3893 items / 17 deselected / 3876 selected" and its summary line holds
        "3875 passed, 17 deselected, 1 xfailed, 2 warnings". 12ax_U2B/gate_12ax_u2b/
        holds the nineteen files of a gate's evidence set. 12ar_GATEREAD/12ar_GATEREAD.md
        reads "J is another lane's process: pid 1483450, started 2026-12-19T21:08:07Z".
        tests/conftest.py builds the fence's message with the words "BLOCKED: ".
    R7. sl1_check.py, read from its source and described: its usage line asks for a
        --record path under ~/scratch; its claude_config check takes as its base the
        ledger commit that carries the row of the commit that first added the close
        directory, asks of the close directory exactly one lane_line_*.txt, reads that
        file's lines that begin "+" as the lane lines, and prints nothing for a commit it
        classes as this lane's lane-line commit or as ledger rows alone; it prints a
        DIFF line where claude-config is not level with its origin, where its status
        holds a file other than the ledger, or where an uncommitted ledger change is
        not added rows only; its temp_root line is printed only when the root's listing
        has moved; its ollama check prints a line for the resident models only when the
        set at the read differs from the one 12ax_close/ollama_reads.txt holds, which is
        one model, so that line is printed if no model is resident or another is; its
        nightly check reads each nightly log dated after 20261225 against
        12ax_close/expected_nightly_20261226.md, by the HEAD the nightly ran on as the
        reflog gives it, and counts as a load any journal line of 09:00 to 09:25 UTC
        that holds "llama_context", "starting runner" or "POST"; its health check reads
        each health log dated after 20261225 and, for a light check, counts
        "starting runner" lines of 06:59 to 07:12 UTC; its fingerprint check reads the
        record that 12ax_close/fingerprint_close.txt names after "compared against",
        which is docs/session-reports/migration-02/review_db_fingerprint_20260929T172123Z.json.
    R8. 12ax_open/brief_12ax_OPEN.md names the needle list its checks used:
        "~/scratch/12ar-ctrl/needles_other_homes.txt".
    R9. 12ax_U2B/beside_12ax_u2b.txt, read. Its sections, in order: a header of three
        lines; the two reads, each with its time, load average and process count; the
        seconds between them and the host's CPU split; the processes in both reads with
        5 CPU s or more between them; those in read 1 only and in read 2 only; the user
        journal's units started and stopped between launch and exit, this lane's named
        and the rest counted by kind; J; the proof by the gate's own unit; other lanes'
        test runs and encodes inside the gate's window, from a read of /proc every 5 s,
        which says from when to when it sampled, how many samples it took, each run by
        pid, start, last seen and its count of .py arguments, the runs' time summed, the
        wall time covered by at least one, and what the read can miss; services of other
        lanes that did not both begin and end inside the gate's window, by pids, times
        and kinds only; and last the run time of the other lanes' user units inside the
        gate's window, from the journal, by kind, start and end lines paired by
        invocation, with all kinds together against the gate's wall time, any unit begun
        in the window with no end line, and the read of the journal's text for pytest
        and an encode by a program whose output stays in scratch. It names no unit of
        another lane. 12ax_U2B/ollama_window_12ax_u2b.txt, read: a header; the launch and
        exit times; the count of journal lines and of request lines; the requests by
        method and endpoint; each chat request as the journal has it; the load and
        runner lines; and the models resident at the gate's two reads.
        12ax_close/model_lookup_12ax.txt, read: the requests it made, GET /api/tags once
        and POST /api/show once for each installed model and no other; the digest; the
        name found; and the search for that name under the five engine paths.
    R10. The architect's program, written to 4a's second read, was run over the
        twenty-three evidence files 12ax_U2B/ holds (its hold snapshot, its beside file,
        its launcher output, its Ollama window file and its gate's nineteen), against
        the files tracked at 077292c10953919863a6f750110ee2179fe12fe5, the commit before
        they were added, with that unit's scratch root in place of this one's:
        twenty-three candidates in eight files, seventeen passing by a root and six by
        the record, none failing. The same over the twenty-four files 12ax_open/ holds
        but its brief, against dad394f4ac394ba9e2cce1bd2fa6f656c137ecea: twenty-seven
        candidates, none failing. The same over 12ax_close/health_job_20261225.txt and
        12ax_close/model_lookup_12ax.txt: one candidate, passing by R911(b). 4a's three
        path controls were run on scratch copies of 12ax_U2B/hold_snapshot.txt: the
        first reported one candidate that does not pass and the other two none. NOT RUN:
        4a's needle read and its control, for want of the box's needle list; inventory
        --check as the box will run it (on the clone it reports drift only in data/,
        which a clone does not hold); and steps 0, 3 and 4b to 4c, which read the box.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. The base (0b to 0e): HEAD and parent R1's, each proved by git cat-file -e
        (R783(d)); the tree clean, level with origin after a fetch, one worktree; the
        engine paths unchanged since d585949b250448786b7dd88a8dd2f19659a9a6c2; the plan,
        the rules files and the tools at R1's and R2's values; 12ax_close/ and
        12ax_CLOSE/ as R6 has them.
    I2. claude-config (0f), after a fetch: the commit
        3cedf076542cc5f9dcb0b5bc676b657b8091b4ae, the closeout's ledger commit, exists
        and is an ancestor of HEAD; no ledger row of this lane that its
        PROJECT_LEDGER.md holds is removed or altered at HEAD or in the working file;
        this lane's lane lines stand as 0g finds them (R663(b) read with R834(b)); and
        no other stop that R654(d) orders is met, as the rules file has it. Everything
        else there is a reading (FORM, "Other lanes"): each commit after 3cedf07 listed
        with its hash, its files, its lane and its class, other lanes' pending rows
        counted and named. No git add of a directory there, at any step.
    I3. The lane-line file ~/scratch/12ax-close/lane_line_12ax.txt (0g) is the one R925(d)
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
    E1. Carried from the 12ax wrap's report through the unified plan, not set beside a
        line the architect read: the lane-line file's sha256 is
        511d1e8080466c514ec1738b841d0ce92311c178ee275f57d94b0759245c68e0 at 16521 bytes;
        claude-config's HEAD is 80987ebb996064bbf1ec9ec131764d6cf3770f9b, the lane-line
        commit, or a descendant of it; that commit's parent is
        ced1a4b94117dd6c2f2d100a64ba4bf4e3896474, a commit of another lane's; this lane
        has 899 ledger rows; the CC session 23c94530-b9af-4965-a983-4570e09e350c has no
        live process; pids 3496017, 723662, 741777 and 741796, four claude processes
        that R925(f) names as reported and left to the PI, the first of them stopped,
        are each present or not present, a reading either way, given by pid, start
        time, kind and state and never signalled. A later HEAD in claude-config is
        settled by I2, not by this item. A process of session 23c94530, or one of the
        four, found with its working directory in the repository is I4's stop, not
        this item's.
    E2. R3's figures, each printed beside the box's.
    E3. The script prints R5's sixteen lines and P2 to P5's as they apply, no DIFF line,
        and exits 0 (step 2). What stops is 2c's list, not this item.
    E4. The gate's wall time is inside 1045–1276 s, and no phase is slower than its
        reference by more than 10 s. What stops is 3d's list, not this item.
    E5. The programs that wrote R9's sections at 12ax-U2B lie in ~/scratch/12ax-u2b/. If
        they do, they may be read and copies of them run from ~/scratch/12ay-open/ with
        this gate's values; if they do not, those sections are written to R9's terms by
        new programs there. Either way the report says which.
    E6. A file is held out at 4a: at the 12ax open none was. Whether one is held out
        here is to be measured.
    E7. The inventory is in sync: .venv/bin/python -m engine.tools.inventory --check
        prints "inventory in sync" and exits 0 at step 0. A drift is reported with its
        output, and the open goes on.

CONTRACT (steps, in order; evidence under ~/scratch/12ay-open/):

  STEP 0 — Pre-check, short (read-only but for the two fetches and the new scratch
    directory). The comparisons against the last close directory are the script's, at
    step 2.
    0a. date -u; pwd and the branch; say that this is a fresh session. The clock against
        TIMING.
    0b. evidence-engine: git fetch; I1's repository items; fast/12at-wb1, fast/12au-ta1
        and fast/12av-c1p1 at R1's three commits here and on origin, a reading; E7.
    0c. The plan: sha256, bytes, lines, last line, last block; no line begins
        "**Block 323.". Read the "Expected values at session-12ay open" block whole and
        report any line of it that this brief contradicts or does not carry; such a line is
        a finding, and a stop only where a blocking item rests on it.
    0d. The three rules files and the five tools of R2, each by sha256.
    0e. 12ax_close/'s and 12ax_CLOSE/'s listings against R6; 12ay_open/ and
        ~/scratch/12ay-open/ absent, the second then made.
    0f. claude-config: git fetch; I2; E1's values beside the box's; git status
        --porcelain there printed whole, and the count ahead of and behind its origin.
    0g. The lane-line file: sha256, bytes and lines printed; I3, each test's result
        printed. The file is printed whole.
    0h. I4, by the process table, systemctl --user and tmux ls; E1's session id and four
        pids searched for in the process table.
    0i. I5: the needle list's sha256, bytes and number of lines, and nothing of its text.
    A mismatch in a blocking item = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ax_close/r925.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. 12ax_close/lane_line_12ax_r925.txt, a byte copy of
        ~/scratch/12ax-close/lane_line_12ax.txt (the name's form is
        12aw_close/lane_line_12aw_r918.txt's); both hashed after the copy, equal to each
        other and to 0g's value.
    1c. ~/scratch/12ay-open/block323.json, in the keys transcribe_ruling.py's docstring
        names: tag R925; transcribed = the commit's UTC date (TIMING); item
        "item 0 of the 12ay-OPEN brief"; made_by PI; made_date 2026-12-25; session 12ax;
        sentence form model, followed "12ay-OPEN brief"; prev_ends R924; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 323 beside -----
        r925.txt, the lane-line copy and the brief file it orders
        ----- END 323 beside -----
        ----- BEGIN 323 report -----
        the PI's words "Close the session. after this" and the 12ax-CLOSE final report (item 0 `861e956032969515476d5110196f3a022c1243d8`; closeout `3f017cbeb02465f0e2243a44436d79c55fa4af00`)
        ----- END 323 report -----
        ----- BEGIN 323 report_short -----
        the PI's words "Close the session. after this" and the 12ax-CLOSE final report (item 0 861e956; closeout 3f017cb)
        ----- END 323 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R3's.
    1d. 12ay_open/brief_12ay_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AY-OPEN line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1e. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12ax_close/r925.txt; A
            12ax_close/lane_line_12ax_r925.txt; A 12ay_open/brief_12ay_OPEN.md. O2 over
            those four: nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan,
            each kind given as a tuple: lines beginning "**Block " change by one; lines
            beginning "The decision log in this file ends at R" by one; lines beginning
            "*Dated " by none; lines beginning "*Dated line, no note (R869(c), SL2), " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the one new block line is for 323 and
            R925; the staged plan's last line is
            "The decision log in this file ends at R925."; --check-plan prints
            "byte-identical True" and exits 0; the numstat for the plan is read into the
            evidence (R772(c)).
        (iii) By hand: r925.txt has Section 1's sha256; the lane-line copy has 0g's; the
            brief file has 1d's.
        (iv) O3, by files and never by a directory that gains a file (12ax_close/ gains
            two, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json,
            every file 12ax_close/ holds at HEAD and every file 12ax_CLOSE/ holds at
            HEAD, the lists taken from git ls-tree at HEAD, have HEAD's blob ids; ignored
            files not examined.
        (v) O8, the whole-components rule, with I5's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r925.txt, the lane-line copy, the brief file, and the four paths as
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
        the staged set, modelled on dad394f4ac394ba9e2cce1bd2fa6f656c137ecea's (the
        record's most recent open that transcribed one wrap ruling). Push; level. Then
        the ledger row the hook wrote, in ~/claude-config: the staged names printed
        first, PROJECT_LEDGER.md alone staged, the message with its subject and trailers
        (R680(b)), other lanes' pending rows it carries counted and named in that
        message as the shared ledger names its lanes (R654(d)); push; level. Where
        another lane's commit has already carried this lane's row, that commit is this
        lane's ledger commit for it, accepted as found and reported by its hash
        (R922(d)). A failure or a crash of the check = STOP, nothing committed (R705(d),
        R763(c)); the files are left as they stand on disk and reported.

  STEP 2 — The script, once: the run of record (R883(b), R890(b)).
    2a. git fetch in both repositories. sl1_check.py and checklib.py hashed against R2's
        two pinned values straight before the run; a mismatch = STOP, the script not run.
    2b. ~/scratch/12ay-open/sl1_values_12ay_open.json, in sl1_values_template.json's keys:
        expected_head the 1f commit's full hash; expected_parent
        3f017cbeb02465f0e2243a44436d79c55fa4af00; ruling path
        docs/session-reports/session-12/12ax_close/r925.txt with Section 1's sha256; block
        number 323 with block323.json's object as 1c composed it; band low 1045, high
        1276, source "R925(b)"; exceptions an empty list; no paths key. Quote the file.
    2c. The run, from the repository root, both provider key names removed from its
        environment, as the script's usage line has it: --repo the repository,
        --close-dir docs/session-reports/session-12/12ax_close, --values 2b's file,
        --record ~/scratch/12ay-open/sl1_record_12ay_open.txt, no --only and no
        --nightly-ref; stdout by redirect to ~/scratch/12ay-open/sl1_printed_12ay_open.txt;
        the exit status recorded. It is run once and not edited. Predicted, each to be
        measured:
        P1. Sixteen READING lines in regeneration: R5's Selection line, and fifteen
            "Named by" lines that only append ids of R906, R907, R908, R909, R910, R913,
            R914, R916, R917, R918, R919, R921, R922, R923, R924 or R925. The sixteen, in
            the order printed, each with its line end, are hashed and set beside R5's
            hash; an unequal hash is a reading where every line is still of these two
            kinds, and the lines are then printed whole.
        P2. READING lines in claude_config, one for each commit after the closeout's
            ledger commit that is neither ledger rows alone nor a change to primer.md
            that touches this lane's lane lines: another lane's committed change, or a
            commit the wrap itself made, classed by the script's own record line for it
            and set beside 0f's class. The lane-line commit of E1 is expected to print
            none.
        P3. One READING line in temp_root, if the root's listing has moved from the one
            12ax_close/temp_root_close.txt holds. It is printed only if the listing has
            moved, and is recorded, never matched (R647(c)).
        P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only
            if it has moved from R6's 6.
        P5. A READING line in ollama for the resident models, only if the set at the read
            differs from the one model 12ax_close/ollama_reads.txt holds: no model
            resident is such a line, and so is another model. A model of another lane
            resident is a reading; a model of this lane's resident is the same line and
            is named as a finding.
        P6. The SUMMARY line; exit status 0.
        The script reads every nightly and health log dated after
        12ax_close/nightly_20261225.txt and 12ax_close/health_job_20261225.txt, a nightly
        against 12ax_close/expected_nightly_20261226.md; a job that matches prints
        nothing, and one that has not yet run is not read. A nightly it reads ran on
        3f017cbeb02465f0e2243a44436d79c55fa4af00 or on this open's item 0, and the engine
        tree is d585949b250448786b7dd88a8dd2f19659a9a6c2's on both.
        Every line the script prints is classed in
        ~/scratch/12ay-open/sl1_explained_12ay_open.txt, in the form of
        12ax_open/sl1_explained_12ax_open.txt: its header naming the two hashes as hashed
        at 2a, the command as run, the exit status and the counts of DIFF, EXCUSED and
        READING lines; then every printed line with what explains it; then each
        prediction that was not printed, with the record's line for it. That file names
        another lane's unit, worktree or project by its kind only, from its first write.
        The explaining program may be corrected and run again; the script may not.
        STOP before step 3 on any of these: a DIFF line of any check, claude_config's, a
        nightly's or a health run's among them; an EXCUSED line; a READING line of a
        kind P1 to P5 do not name (a changed boot id, a changed Ollama service start or
        MainPID, and a missing lane model are of that kind); a REFUSED line; exit status
        1, 2 or 3. Item 0 stands and is reported. For a DIFF line of claude_config, of a
        nightly's journal or of a health run's journal, the stop report gives what the
        PI needs to rule on it: for claude_config, each commit not pushed and each file
        changed, with its lane; for a journal line, the count of matching lines by
        method and endpoint and the models the load lines name, looked up as 3d has it.
    2d. From the record, into the report and into no committed file: the nightly and
        health sections' lines (the last read, the logs after it, each date's reference
        directory and the HEAD it ran on, or "none"), the fingerprint line, the leftovers
        section, the held-files section's count of matches, and the claude_config
        section's class of each commit. The record and the values file stay in scratch.

  STEP 3 — The gate, as the plan's block states it, a standard gate on an engine tree
    equal to d585949's.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12ax_U2B/beside_12ax_u2b.txt, every section of
        it as R9 lists them, each written into the file before the step ends. Two
        reads, the first straight before 3b and the second after gate_rc.txt is
        written, each of every process on the host, of every user: pid, start time, user,
        state, CPU seconds since its start, and its kind, which is its comm name and
        nothing else. ~/scratch/12ay-open/beside_12ay_open.txt lists, with no threshold
        of age: every process in both reads that used 5 CPU seconds or more between them;
        every process in one read and not the other that had 5 CPU seconds or more at
        its read; each as pid, start time, kind, CPU seconds, and one of "this session",
        "the gate's unit", "this user, another lane", "root" or "another user". The
        class "this session" is given only to processes of this user: the session's own
        claude process, a process descended from it, and those of its chain of parents
        that this user owns; a parent that root owns is "root". Beside them: the host's
        CPU split between the reads from /proc/stat; from the user journal between the
        gate's launch and exit, the count of units started and stopped, those of this
        lane named and the rest given as a count by kind; J, by R6's pid and start time,
        as present or not present at each read, whatever its figures; the proof; a read
        of /proc every 5 s through the gate's whole window for test runs and encodes of
        other lanes, each given by pid, start time and kind, with how many there were,
        their run time summed and longest, the wall time covered by at least one, when
        the first began and the last ended counted from the launch, and what the
        sampling can miss; the services of other lanes that did not both begin and end
        inside the window, by pids, times and kinds only (R919(c)); and, as its last
        section, the run time of the other lanes' user units inside the gate's window,
        to R9's terms, with whether each such unit began and ended inside the window
        and whether the journal's text of any names pytest or an encode. E5 says which
        programs write these. No command line, path, working directory, worktree,
        project or unit name of another lane is written; a process whose comm name is
        a project's is given without its kind, and the file says so. A process that
        started and ended between the two reads is not seen by them, and the file says
        so; the 5 s read and the journal's sections stand beside that gap. The read
        proves itself by the gate's own unit: its CPU time from the journal's line for
        it must be above zero and is printed; if not, the read is UNPROVEN and said so,
        and the gate stands. The launch does not wait for a job this read finds:
        R805(f)'s hold names a full suite or an encode.
    3b. The hold (R805(f)): the snapshot written to ~/scratch/12ay-open/hold_snapshot.txt
        in the form of 12ax_U2B/hold_snapshot.txt, its last line saying whether the hold
        was needed. No wait is made that R805(f) does not order. The clock against
        TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12ay-open/gate_12ay_open/, session_name 12ay_open (its home is the
        transient user unit gate-12ay_open, no memory cap; never a CC background task),
        ref_ids docs/session-reports/session-12/12ax_close/collected_ids_12ax_close.txt,
        ref_durations docs/session-reports/session-12/12ax_close/durations_12ax_open.txt,
        no selection. What the launcher prints goes by redirect to
        ~/scratch/12ay-open/gate_launcher_stdout.txt and is reported at launch: the launch
        line, the unit's status and the Linger line. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required; a stop line is
        reported if one appears); the temp root's listing as run_gate.sh wrote it
        (R660(c)); the nineteen files present by name against 12ax_U2B/gate_12ax_u2b/'s,
        the durations file's name apart; then 3a's second read.
        The Ollama journal between the launch and the exit is written, whether or not it
        holds a line, to ~/scratch/12ay-open/ollama_window_12ay_open.txt in the form of
        12ax_U2B/ollama_window_12ax_u2b.txt: the requests counted by method and endpoint
        as the journal has them, each generate or chat request as the journal has it,
        the load and runner lines, and the models resident at the gate's two reads; no
        caller is named that the journal does not name. A request that is neither a
        load nor a generate is a reading (R696(b)). Where the window holds a load or a
        generate, R923(c) as FORM states it decides, each of its tests printed with its
        evidence: the models the load lines name, a load given by a digest looked up
        once into ~/scratch/12ay-open/model_lookup_12ay_open.txt in the form of
        12ax_close/model_lookup_12ax.txt, by requests that list the installed models
        and show a model's record and no other; the models resident at the gate's two
        reads; each of those names sought as a fixed string in the files tracked under
        engine, tests, scripts, analysis and review_specs at the gate's commit; and the
        count of lines of gate.log that hold "BLOCKED:". Every test met: a reading, the
        gate goes on to step 4 and enters the series confounded, as the next ruling
        states. Any test not met, a name not established among them = STOP.
        Required: the collection line
        "collected 3893 items / 17 deselected / 3876 selected", the counts 3875 passed,
        1 xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured against E4: the wall time against 1045–1276 s, and
        outside it reported with what ran beside it named by kind and the number of
        tests selected, not adapted to and not re-run (R864(a)); durations against the
        reference, which lacks the twenty tests added since, their phases counted and
        given no reference, any other phase slower by more than 10 s named.
        For the ruling that accepts the gate, the report states, each on a line of its
        own, from the hold snapshot, the two host snapshots, the temp root's listing,
        3a's file and the Ollama window file: whether a full suite of another lane or
        an encode ran between launch and exit; how long other lanes' test runs lasted,
        together, how much of the gate's wall time at least one of them covered, and
        whether that sum is under 60 s (R919(b)); whether the launch was made at the
        bound of a hold; whether J was present; whether a job of J's kind, or a series
        of batch units of another lane, ran beside the gate from before its launch to
        after its exit; for the units of other lanes that began and ended inside the
        window, how many they were, their run time inside the window summed, whether
        that sum is under 60 s, and whether the journal's text of any names pytest or
        an encode (R917(b)'s two tests); any unit or service of another lane that
        overlapped the window and did not both begin and end inside it; whether a model
        was resident before the launch or after the exit, and which; and whether the
        window held a load or a generate, with R923(c)'s tests as met or not. How the
        gate enters the series is the next ruling's to state.
        STOP before step 4 on: any red (the tree is unchanged, so R746(c)'s census miss
        cannot apply); a count or an id that differs from the required ones; a model load
        or a generate in the window that R923(c)'s tests do not all read as another
        lane's; a unit that fails or is killed; no gate_rc.txt at the wait's bound; a
        launcher fault, reported as the launcher's. The unit's status and journal are
        reported, and the gate's files stay in scratch.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    4a. The hold-out reads, task-only, before any copy, two, each over the text of every
        file this step would stage. A file either read holds out stays in
        ~/scratch/12ay-open/ unedited, is not staged, and is reported by name with its
        sha256, bytes and lines and nothing of its content. No held file is opened.
        First, the needle read: O8, the whole-components rule, with I5's needle list and
        no other needle. For a hit, the whole token that holds the needle is sought as a
        fixed string in the files tracked at HEAD: a token the record already holds is a
        reading, and its file is kept; a file with a token the record does not hold is
        held out.
        Second, the path read (R908(c)), by a program. A candidate is every run of
        characters in the file that begins "/home/" and ends before the next white
        space, colon, comma, semicolon, equals sign, quote mark, round bracket or square
        bracket. A candidate passes if it is one of this lane's two own roots, or lies
        under one: the repository's root as git rev-parse --show-toplevel prints it, and
        ~/scratch/12ay-open written out in full; or if it is, whole and exactly,
        "/home/ankitsarin/logs/ollama_health_", then eight digits, then ".log", the health
        job's own dated log (R911(b)); or if the files tracked at HEAD hold it whole,
        sought as a fixed string. A file with a candidate that does not pass is held out.
        The program prints, for each file, how many candidates it has, how many pass by
        a root, how many by R911(b) and how many by the record, and no candidate's text.
        The controls, four. Each is run over a scratch copy of hold_snapshot.txt from
        which every line with a needle hit or a candidate that does not pass has first
        been taken out; the snapshot is not assumed clean, and the report says how many
        lines were taken out. The needle read over that copy with one needle's own text
        planted must report a hit. The path read over that copy with a planted candidate
        that is "/home/", then thirty-two characters made at run time by the program and
        written to no file but that copy, then "/x", must report one candidate that does
        not pass; with a planted candidate under the scratch root, it must report none;
        with a planted candidate of R911(b)'s form, its eight digits the day's date, it
        must report none.
        A control of either read that does not behave so = UNPROVEN = STOP before the
        commit. No control file is committed. The needle list holds no unit name and no
        worktree name (R904(c), R912(c)): by hand, and said to be by hand, a file this
        step would stage that is seen to name a user unit, a worktree or a project of
        another lane is held out the same way, unedited, and reported, unless a file
        tracked at HEAD already holds that name whole, in which case it is kept and the
        name is a reading (R898(a), R914(c)). A model's name is not such a name.
    4b. cp, each file unless 4a holds it out: the gate's nineteen files into
        12ay_open/gate_12ay_open/; gate_launcher_stdout.txt, hold_snapshot.txt,
        beside_12ay_open.txt, ollama_window_12ay_open.txt, sl1_printed_12ay_open.txt and
        sl1_explained_12ay_open.txt into 12ay_open/, and model_lookup_12ay_open.txt if 3d
        made it. Every sha256 equal after; scratch untouched.
    4c. The step-4 check, from the library: O1, the staged set is exactly 4b's files less
        the held-out ones, every one as A; O2 over them, nothing else, ignored files not
        examined; by hand, no staged path is the script's record, its values file, the
        block JSON file, a check or its evidence, one of E5's programs or its output,
        the needle list or a control file of 4a; the numstat read into the evidence
        (R772(c)); one negative control, O1 given one path more does not hold. <check>
        && <commit>, one line, after one dry run; docs(session-reports) scope (R751(e));
        the message from the staged set, modelled on
        99187fc2f5cf25daf65d37b8ca21ce212bf554d0's. Push; level. The fingerprint compared
        once after the push, by .venv/bin/python -m engine.tools.db_fingerprint
        data/surgical_autonomy/review.db --compare with R7's record, IDENTICAL. The
        ledger row as at 1f.

ACCEPTANCE GATES (each step's stated values are its gate; in summary):
  G1. Step 0: I1 to I5 held, every full hash proved; E1 and E7 printed beside the box's
      values.
  G2. Step 1: one commit that passed 1e in one chain, its four controls having failed as
      planted; r925.txt at the architect's hash; the block byte-identical by
      --check-plan; pushed, level; the ledger row.
  G3. Step 2: the script run once at the pinned bytes; every printed line classed; no
      stop condition of 2c met.
  G4. Step 3: 3a's two reads made and its file written with every section, proved or
      said to be unproven; the gate green at the required counts, ids 0 / 0, its Ollama
      window file written, no load and no generate in its window or R923(c)'s tests all
      met, inside the band or reported outside it; the hold reported as taken or not
      needed; the facts for the accepting ruling stated.
  G5. Step 4: 4a's four controls behaved as required; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; the ledger row.

OUT OF SCOPE: what the PI rules next, a slow-lane unit or a fast package's read, and
  every later brief; any ruling on a finding of this open, how the gate enters the series
  among them; any edit to a tool, the launcher's snapshots included; a second run of the
  script; an exception in the values file; session_open_check.py, the recount and the row
  count (R883(b), clauses 1 and 7); any dated line or other plan line; any rules-file
  change; any unit or row moved; any change to the band; the held files' backup or
  publication; deleting, moving or cleaning anything under ~/scratch or the pytest temp
  root; killing, signalling or cleaning any process, unit, tmux session or worktree, J,
  pids 3496017, 723662, 741777 and 741796 and any earlier process of a CC session
  included; any file of another lane; either primer; any model call, load, pull or
  Ollama restart; verify_downloads on the live review; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ay-open/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)). A count arrived at by eye is said to be so; a computed one is quoted from its
  output. A proof that files are unchanged never uses git status on a path git ignores. J
  and every other process of another lane are named by pid, start time and kind only, in
  every file this brief commits to this repository and in the report; no unit, worktree
  or project of another lane is named in them. The shared ledger names its lanes by
  design, and a ledger message that counts and names other lanes' pending rows (R654(d))
  is not against this. What may be committed is settled by 1e(v) and 4a, and by nothing
  else in this brief. TIMING's 60 minutes, 2c's stop list, 3a's read and threshold, 3d's
  look-up and 4a's two reads are this open's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then (0) the pre-check: 0a's clock; I1 to I5 each as held or not; the
  claude-config chain from 3cedf07 with each commit's hash, files, lane and class, git
  status --porcelain there whole and the counts ahead and behind; E1's values beside the
  box's; I3's tests; 0h's findings; E7's output; 0c's lines of the plan's block this
  brief contradicts or does not carry. (1) item 0: the rendered header; the sha256, bytes
  and lines of r925.txt, the lane-line copy and the brief file; what the append and the
  --check-plan run printed; R3's figures each beside the box's; the check's text, both
  its outputs, each operation's result lines, (v)'s count of hits with each one's class,
  the hand assertions named, and the four controls' lines; the new sha256, bytes and
  lines of the plan; the commit, its staged names, its ledger commit. (2) the script: the
  two hashes; the values file; the command as run; the exit status; the counts of DIFF,
  EXCUSED and READING lines; every printed line with what explains it; P1's hash beside
  R5's; each prediction not printed with the record's line; 2d's lines. (3) the gate:
  3a's file whole, whether the read proved itself and which programs wrote its sections
  (E5); the hold; what the launcher prints; the journal start line; the collection and
  summary lines, the wall time beside the band, ids, durations; the Ollama window file
  whole, the look-up file if made, and R923(c)'s tests each as met or not; the facts for
  the accepting ruling, each on a line of its own. (4) the evidence commit: for each of
  4a's two reads its control lines, the count of lines taken out of the controls' copy,
  the count of files read, each hit's or candidate's class by count, each held-out file
  by name with its sha256, bytes and lines; the staged set; the commit and its ledger
  commit; the last fingerprint line. Then the clock at step 0, at the gate's launch and
  exit and at the last commit; this session's own process id and start time, and every
  other claude process whose working directory is the repository, each with its pid,
  start time and state, or "none"; and for each of pids 3496017, 723662, 741777 and
  741796 its state, or "not present". Then findings and CC's own departures, numbered,
  each with its quoted line, anything in R1 to R10 or E1 to E7 the box contradicts among
  them, and for each chain that had to halt whether it was joined with && or run as a
  script file. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: I1
  to I5 before item 0; a 1a mismatch, a refused render or append, or a check that fails,
  crashes or has an unproven control before the item-0 commit; 2a's hash mismatch before
  the run; a stop condition of 2c before the gate; the clock at the launch bound before
  step 3; a stop condition of 3d or a control of 4a that does not behave as required
  before the evidence commit. An expectation mismatch (E1 to E7), a file held out at 4a,
  3a's read unproven, a state of claude-config that FORM reads as another lane's, and a
  pre-existing finding outside these steps are reported and the run continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start a slow-lane unit, a package's read or any other
  brief. Await the next brief or ruling in this session.
  STOP-12AY-OPEN

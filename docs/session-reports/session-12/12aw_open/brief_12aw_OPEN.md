CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO WRITE (R913; R911 and R912 are on disk; none is in the log)
================================================================================

R911, R912 and R913 are transcribed at item 0 of the brief below, by transcribe_ruling.py,
as Blocks 309, 310 and 311, in that order. R911 and R912 are files of the record already,
12av_CLOSE/r911.txt and 12av_CLOSE/r912.txt, and are read where they lie. R913, the 12av
wrap ruling, is carried here. Below are two marker lines, each a whole line: the first
begins "===== BEGIN" and the second begins "===== END", and each names r913.txt. The
lines between them, exclusive of those two, are the byte content of r913.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r913.txt: sha256
2a463c9a6b88aea28eaeb16c0ae82a42205d9372e8629084c0b6912fffaad4a3, 9179 bytes with its
line ends, 115 lines, one trailing newline. The block pasted at the 12av wrap carried a
"CLAUDE CODE" header and a paragraph above the ruling and an end line below it; they are
not part of r913.txt. The ruling holds two marker lines of its own inside R913(c), each
beginning with two spaces and five hyphens, and a line with backticks between them; they
are lines of the file, and neither of this section's two marker lines is one of them.

===== BEGIN r913.txt =====
RULING [evidence-engine 12av-R913] — wrap ruling: closeout accepted; the band for 12aw
  recorded, 1029–1257 s, as the closeout computed it under R864(a); the recount accepted,
  202 rows; three stops in session 12av, five errors of the architect's and one of
  Claude Code's; one note for the global primer, in the PI's approved words; lane line
  approved on its checks and applied; close now
STATUS: PI ruling, 2026-12-24 UTC, session 12av, on architect recommendation, on the PI's
  words "primer note as worded, and wrap ruling now" and the 12av-CLOSE-R2 final report
  (item 0 948138fb8d52b2bea5b769e4dcfd1b070127827f; closeout
  2216d99e6de1b89466f45c699ea9a5201e8c09f5). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R912's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12av-CLOSE-R2 final report, quoted; wrapped lines joined):
    "The 12av closeout is committed and pushed, and the lane line is drafted but not applied.";
    "2216d99e6de1b89466f45c699ea9a5201e8c09f5, parent 948138f, level with origin";
    "35 files: the plan as M, 30 files in 12av_close/, the four C4 files";
    "64c5095a37f5e3f6ffc1089b83ecfb2efafe6dec, level; one row of ours and 29 of one other lane";
    "I made it with set -e, as the brief allows, but set -e has no effect in this tool's shell; I tested it with a bare false.";
    "It passed on its one run: exit 0, SUMMARY checks run 17; differences 0; excused 0; readings changed 2; exit 0.";
    "34 files read, none held, and all four controls as required.";
    "It passed in the dry run and again in the commit's own chain: 20 of 20 lines True, and five of five controls failed as planted.";
    "This session: now pid 1820135, started 2026-12-24 04:55:20 UTC, state S. Its earlier process, 593843, is gone.";
    "7946764d5709cfc6fcc0d15ee8e873a5662eda8adf8d0d78dadeea26bfe51d04, 13,641 B, 10 lines."
  READ (the architect's clone at origin main 2216d99e6de1b89466f45c699ea9a5201e8c09f5):
    its parent 948138fb8d52b2bea5b769e4dcfd1b070127827f; thirty-four files added and the
    plan changed, nothing else; the plan's sha256
    dcb9f12b391c003d64f2b1e0224e9fd0a70e211eea743a79626d591a0cd36589, 5111950 bytes, 32041
    lines, last line "The decision log in this file ends at R910."; in 12av_CLOSE/,
    r911.txt, r912.txt and the two resume briefs byte-identical to the architect's
    copies; 12av_close/ holding thirty files and no lane-line file; its
    band_computation.txt reading "rounded inward: 1029–1257 s"; its
    recount_12av_close.json reading 202 rows, 68 / 33 / 101; its
    sl1_rehearsal_12av_close.txt ending
    "SUMMARY checks run 17; differences 0; excused 0; readings changed 2; exit 0"; and
    no tracked file that holds the worktree name R912(c) ordered worded out.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the note (c) carries, put to him word for word, and to the question
    whether the wrap ruling is to be issued.
  INFERRED — BLOCKING (verified before R913(d) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (d)'s
    checks. The architect read its five "+" lines in the report's paste and has not
    read the file; it lies in scratch.

R913(a) — The 12av closeout is accepted as committed: item 0 948138f (Block 308; the row
  INT-av12-1; r910.txt; the brief file), ledger 62da990; the closeout 2216d99 (the
  closure and the 12aw expected-values block; 12av_close/'s thirty files; the band
  computation; the script's run of record, exit 1 on the four differences the brief
  predicted, all from the merge at e5433d2, and no other; the rehearsal, exit 0 on its
  third run by R912(b); r911.txt, r912.txt and the two resume briefs), ledger 64c5095.
  It is the fifth closeout made by sl1_check.py (R885(c)) and the third with a
  recount. The report's finding 1 is accepted: gate G3's words
  "in one chain that halts" were not met, no command of that chain failed, and the
  check had printed that it held before the rehearsal began. Its findings 2 to 5 and
  its miss of X1 by two lines are readings; its departures are accepted.
R913(b) — The band for session 12aw is recorded: 1029–1257 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1143.298 s, of the last four standard gates on this
  host state that entered the series with nothing beside them, 1130.74 (R876(a)),
  1152.90 (R898(b)), 1144.65 (R900(b)) and 1144.90 s (R905(b)), rounded inward. The
  series has twenty-one members, nine confounded. This ruling records the band and
  does not choose it. The recount at the third fast package's close is accepted
  (R883(b), clause 7; R510): rows in one, INT-av12-1; rows out two, INT-j12-9 and
  INT-i12-17, both Class 1 in P4; 202 rows left, 68 / 33 / 101; by lane 137 SLOW and 65
  FAST, or 138 and 64 with C38 counted slow (R901(d)), readings. The count for session
  12av is R912(d)'s, and this ruling is the PI's seventh.
R913(c) — A note for the global primer, the PI's, approved in his words quoted in STATUS
  as put to him, on one line between the markers:
  ----- BEGIN the primer note -----
  In this tool's shell, `set -e` does not stop a chain of commands when one fails (measured 2026-12-24, evidence-engine brief 12av-CLOSE-R2). A chain that must halt is joined with `&&` throughout, or is run as a script file under its own bash.
  ----- END the primer note -----
  It is a note for every project on this machine and states no rule of this
  project's; no rules file changes. It is put into ~/claude-config/primer.md as one
  line, written by program from this ruling's text, in the part of that file that
  holds notes for every lane, outside every lane's own lines. The place chosen and
  the diff are printed before the commit of (d), which carries it. If that file has
  no such part, or the place is in doubt, the note is not put in: the diff that
  would have been made is printed, and its placing is the PI's.
R913(d) — The lane line (~/scratch/12av-close/lane_line_12av.txt). The clock is read by
  date -u first; inside the day's window (R812(a)), or within 15 minutes of its opening,
  hold and say so. Then these checks, each run on the file and printed.
  (i) Its sha256 is 7946764d5709cfc6fcc0d15ee8e873a5662eda8adf8d0d78dadeea26bfe51d04.
  (ii) It has ten lines, five that begin with the ASCII hyphen and five that begin "+";
  its five hyphen lines, each without that first character, equal this lane's five lane
  lines in ~/claude-config/primer.md, found by content as one run, present once
  (R834(b)); its "+" lines hold each of 2216d99, R912, 12aw and "202"; the file is
  printed whole.
  Any check false = STOP before anything is applied, and report what stands. Otherwise
  apply it as R904(d) applied its own: the five lane lines replaced by the five "+"
  lines, each without its first character, in primer.md, applied from the file; (c)'s
  note with it, if (c) places it; primer.md committed with any uncommitted hook row,
  the staged names printed first, other lanes' pending rows counted and named
  (R654(d)); push; level. Each chain of commands here is joined with && throughout or
  run as a script file under its own bash.
R913(e) — The next session, 12aw, opens by the script from a brief of its own (R883(b)).
  That brief's item 0 writes R911, R912 and this ruling as the next three blocks, in
  that order (Blocks 309, 310 and 311), and copies the applied lane-line file into
  12av_close/ with r913.txt beside it. claude-config is checked there at the commit
  the wrap leaves, level and clean but for other lanes' pending ledger rows, the lane
  lines found by content. Then what the PI rules next.
R913(f) — Session 12av closes now, on these terms (R905(c)). Before /wrap, every claude
  process of this session is listed, with the evidence for each that it is this
  session's: its place in the chain of parents of the process now running, or the
  session file that names it. Each earlier one found stopped is ended by its process
  id with the terminate signal, SIGTERM, sent once. Never signalled: the process now
  running or a parent of it; a process that cannot be shown to be this session's; any
  process of another session or lane. Those are reported and left to the PI, the
  stopped process of another lane the closeout report lists, pid 3496017, among them.
  For each process: its id, start time and state before and after. One that does not
  end is reported, not pursued. On the closeout report nothing of this session's is
  left to end; the list is made all the same. Then, after (d) has landed, run /wrap;
  this ruling authorizes /wrap's own commits and pushes and nothing else. The project
  primer and the global primer record the session as the lane line states it. Lane
  status: closed clean; next, 12aw-OPEN. Report the lane-line checks, (c)'s place and
  diff or why it was not placed, the commit's full hash and its parent's, the
  lane-line file's sha256 and bytes, the process list with its evidence and states,
  the wrap's verdict, and the archive command to be run after /exit.
===== END r913.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aw-OPEN] — session 12aw open, made by SL1's script (R883(b)): a
  short pre-check; item 0 (R911, R912 and R913 as Blocks 309, 310 and 311; r913.txt and
  the 12av lane-line copy into 12av_close/; this brief committed as pasted), its check
  written from the library (R890(c)); sl1_check.py once at the pinned bytes (R890(b));
  the brief's own read of what runs beside the gate; the gate as a unit against
  1029–1257 s; the evidence in a commit of its own. STOP for the architect.
PURPOSE: Open refactor session 12aw on origin main and leave a verified base for what the
  PI rules next. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, tools or rules-file edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12av was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AW-OPEN, it arrived
  cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12aw_open, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 309, 310 and 311 appended by the
  tool; nothing else); 12av_close/ (two new files, r913.txt and lane_line_12av_r913.txt;
  no file already there is changed); a new directory 12aw_open/ (at item 0
  brief_12aw_OPEN.md; at step 4 gate_12aw_open/, gate_launcher_stdout.txt,
  hold_snapshot.txt, beside_12aw_open.txt, sl1_printed_12aw_open.txt and
  sl1_explained_12aw_open.txt, each unless 4a holds it out); ~/scratch/12aw-open/ (new);
  the claude-config ledger (one commit per evidence-engine commit); git push on both; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD (none is
  edited or removed; no dated line is added); the three rules files; every file already in
  12av_close/ and 12av_CLOSE/ and every earlier close or open directory; every file under
  docs/session-reports/tools/ (run, never edited); CLAUDE.md; the branches fast/12at-wb1,
  fast/12au-ta1 and fast/12av-c1p1, here and on origin (kept, not deleted, not moved);
  ~/scratch/12av-close/, ~/scratch/12av-fl7/ and ~/scratch/12ar-ctrl/ (read and copied
  from, never edited); every clone under ~/scratch (not entered, and no git command run
  inside one); every other entry of ~/scratch (nothing deleted, moved or cleaned); the
  fourteen held files of 12av_close/held_files_close.txt and the twelve files listed
  beside them (hashed where they lie by the script; not opened, not copied, not quoted,
  not committed, by any step or check of this brief); every home folder of another lane
  (not read); every process of another lane (read from /proc at 0h and 3a, never
  signalled); the health job, its script and its schedule; ollama.service (read only; no
  restart, no pull, no model call). Both provider key names are set in the session's
  shell: no value is read; the script and every check of this brief are run with both
  removed from their environment (R896(c)), and the gate's unit is given no variable but
  the one its launcher passes.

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
  the plan in R751(c)'s scope, the "Expected values at session-12aw open" block whole
  (0c). Readings the rules file does not hold are stated here for this brief, each from
  its ruling in the decision log or, for R911, from its file:
  - "clean" for claude-config means clean but for other lanes' pending ledger rows
    (R862(a)); ~/claude-config is shared by the lanes and is not another lane's place.
  - A file that names another lane's path the record does not hold is held out of a
    commit, unedited (R835(b)); a file whose such token the record already holds is kept
    (R898(a)). What is held is a held file's content; its listed path is not a hit
    (R889(a)). A scan before a commit reads what the commit adds, never lines the record
    already holds (R891(a)).
  - A brief that commits a gate's snapshots also scans them for home-folder paths the
    record does not hold (R908(c)); in that scan the health job's own dated log passes,
    matched whole and exactly (R911(b)). 4a states the scan in full.
  - ~/logs is the host's shared log directory and not another lane's place (R842(d)).
  - A gate that J, or a job of J's kind, runs through is confounded (R887(b)); so is a
    gate beside which a series of batch units of another lane ran from before its launch
    to after its exit (R893(b)). A series of short units of other lanes that begins and
    ends inside a gate's window is settled by no rule: R903(b) and R909(b) each ruled one
    such gate confounded, for that gate only, and the next such gate goes to the PI with
    its figures. While the launcher's snapshots are as they are, a brief that launches a
    gate carries its own read of what runs beside it (R887(e)).
  - In this tool's shell set -e does not halt a chain of commands (R913(c)). Every chain
    of this brief in which a later command must not run after a failed one is joined
    with && throughout, or is one script file run under its own bash, and the report
    says which.

TIMING: valid from issue. The issue time is the PI's message stamp, Wednesday 2026-12-23
  23:14 America/Los_Angeles (UTC-08:00), which is 07:14 UTC on Thursday 2026-12-24; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 60 minutes before
  one opens, STOP at once, write nothing and say so; the 60 minutes are this brief's own
  bound, set so that steps 0 to 2 and the gate fit before the opening. The gate must exit
  before the next opening of a day's window: if step 3 cannot launch by 30 minutes before
  that opening, its hold included, STOP before step 3 and report; item 0 and step 2
  stand. Within 15 minutes of an opening no commit is made: hold with the work on disk and
  resume after 10:35 UTC. Every date, weekday and opening is read from date -u, never from
  this paragraph. The three blocks' transcribed date is the item-0 commit's UTC date, read
  by date -u straight before the renders, one date in all three; if the commit would land
  on another UTC date, the three metadata files are rewritten and the blocks rendered
  again before the first append. Their made dates are the rulings' own: R911 2026-12-23,
  R912 2026-12-24, R913 2026-12-24, each read from its STATUS line.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12av-CLOSE-R2 final report, as R913 quotes it in Section 1):
    "2216d99e6de1b89466f45c699ea9a5201e8c09f5, parent 948138f, level with origin";
    "64c5095a37f5e3f6ffc1089b83ecfb2efafe6dec, level; one row of ours and 29 of one other lane";
    "7946764d5709cfc6fcc0d15ee8e873a5662eda8adf8d0d78dadeea26bfe51d04, 13,641 B, 10 lines."
  READ (the architect's clone of origin main at 2216d99e6de1b89466f45c699ea9a5201e8c09f5,
    a full clone with the three fast branches, made after the PI's message stamp of
    TIMING; to be re-read on the box, not trusted):
    R1. HEAD 2216d99e6de1b89466f45c699ea9a5201e8c09f5, its parent
        948138fb8d52b2bea5b769e4dcfd1b070127827f. The engine paths (engine, tests,
        scripts, analysis, review_specs) do not differ between
        e5433d2ced2960353798668c12fd60347e4f3f15 and HEAD. origin's fast/12at-wb1 is at
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760, its fast/12au-ta1 at
        3f0000719580352613d2cdc934d288fd441e4306 and its fast/12av-c1p1 at
        e5433d2ced2960353798668c12fd60347e4f3f15. The plan: sha256
        dcb9f12b391c003d64f2b1e0224e9fd0a70e211eea743a79626d591a0cd36589, 5111950 bytes,
        32041 lines, last line "The decision log in this file ends at R910.", last block
        308. In it 308 lines begin "**Block ", 265 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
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
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327. The two ruling
        files on disk: 12av_CLOSE/r911.txt
        c5610b25198728fa42bd51081ca6627b11cbb5d5548794c413ba2f6e1fd047a7, 5885 bytes, 75
        lines; 12av_CLOSE/r912.txt
        f8e8cb3b35b1c7e1fca1d0cde30260153f1e559760de7ea55159aee413c6f6bc, 5414 bytes, 67
        lines.
    R3. The architect's dry run of item 0 on a full copy of that clone, the date
        2026-12-24, the lane-line copy and the brief file stand-ins: r913.txt written from
        Section 1's text hashed to Section 1's value; the three appends, made in order in
        one item 0, printed "appended Block 309 (R911): +86",
        "appended Block 310 (R912): +78" and "appended Block 311 (R913): +126", and
        --check-plan printed
        "Block 309 (R911): byte-identical True; generated 9882 B, plan 9882 B",
        "Block 310 (R912): byte-identical True; generated 9612 B, plan 9612 B" and
        "Block 311 (R913): byte-identical True; generated 15866 B, plan 15866 B"; the plan
        then had 32331 lines and 5147310 bytes, the whole file with its line ends, sha256
        b2ef933d4093335038e15bf87eaa709a8798c39c203e1da0bd40389d8b404f13 (it holds the
        date), and ended "The decision log in this file ends at R913."; git diff --numstat
        read 290 and 0 for the plan. Readings; the box's figures govern.
    R4. Every term of 1e was run on that dry run through checklib.py at the pinned bytes.
        (i), (ii) and (iv) held, and (iii) for r913.txt: O1 on the four paths; O2; O4's
        append, 35360 B and 290 newlines appended; O5 on the six kinds, 308 to 311, 265 to
        268, 37 to 37, 5 to 5, 219 to 219 and 1 to 1; O3 over fifty files. O3 given the
        directory 12av_close/ in place of its files did not hold, as 1e(iv) says. The
        four controls of 1e(vi) did not hold, as planted. NOT RUN as the box will run
        them: (v), which the architect ran with a stand-in list of four needles over the
        appended bytes, r913.txt, the two stand-in files and the four paths, finding
        nothing; and (iii) for the lane-line copy and the brief file. The architect does
        not have the box's needle list, the lane-line file or the brief file as pasted.
    R5. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, committed there and not
        pushed, with --close-dir 12av_close and 2b's values. They printed no DIFF line
        and fifteen READING lines, all in regeneration. The first is between the markers,
        without the eight leading spaces. The other fourteen, each read by program, begin
        "READING regeneration | was Named by:" and append to a "Named by" line only ids
        of R906, R907, R908, R909, R910 or R913; no two of the fifteen are the same text.
        The fifteen lines as printed, in order, each with its line end, hash to
        475d75ed77b4e9d4caa99014754b9182f10b056a45e3b98426aa836a6c8ebe7e; they hold no
        date.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 102, Tier B 8, 110 of 2321 clauses in the log.
        ----- END the predicted Selection line -----
        The check values matched Block 311 by --check-plan, the band 1029 and 1257 and
        r913.txt's hash. The four diff files of 12av_close/ read as equal, the tools one
        with its header alone. Run beside them, repo_state printed one DIFF line, ahead
        of origin by one, which belongs to a dry run that is not pushed and not to the
        box; and clones read four names from the plan's Scratch bullet,
        12aq-close/recount_clone, 12at-close/recount_clone, 12au-close/recount_clone and
        12av-close/recount_clone, none of which the architect's machine holds. The other
        seventeen checks read the box, and the architect did not run them.
    R6. 12av_close/ holds thirty files, no lane_line_*.txt and no r913.txt; 12av_CLOSE/
        holds five files; there is no 12aw_open/. The gate references:
        12av_close/collected_ids_12av_close.txt
        a541df37a4519cf127883f04b2136851ea4b83b135944b342b2c0efecd8431f5, 3835 lines; and
        12av_close/durations_12av_open.txt
        f70a1d48acde68f52d636440d5b2d48e163311fad7f9eb3c53d738247b65bcd7. Its
        temp_root_close.txt holds the temp root's listing at the closeout; its
        host_state_close.txt reads "kernel NV_ERR_NO_MEMORY lines this boot: 6"; its
        ollama_reads.txt records one resident model at the closeout's read, another
        lane's. The gate log of record, 12av_FL7/gate_12av_fl7/gate.log, reads
        "collected 3852 items / 17 deselected / 3835 selected" and its summary line holds
        "3834 passed, 17 deselected, 1 xfailed, 2 warnings". 12av_open/gate_12av_open/
        holds the nineteen files of a gate's evidence set. 12ar_GATEREAD/12ar_GATEREAD.md
        reads "J is another lane's process: pid 1483450, started 2026-12-19T21:08:07Z".
    R7. sl1_check.py, read whole from its source and described: its usage line asks for a
        --record path under ~/scratch; its claude_config check asks of the close
        directory exactly one lane_line_*.txt, reads that file's lines that begin "+" as
        the lane lines, and prints nothing for a commit it classes as this lane's
        lane-line commit or as ledger rows alone; its temp_root line is printed only when
        the root's listing has moved; its ollama check prints a line for the resident
        models whenever the set at the read differs from the one 12av_close/ollama_reads.txt
        holds, so with no model resident now that line is printed; its fingerprint check
        reads the record that 12av_close/fingerprint_close.txt names after
        "compared against", which is
        docs/session-reports/migration-02/review_db_fingerprint_20260929T172123Z.json.
    R8. 12av_CLOSE/brief_12av_CLOSE.md names the needle list its checks used:
        "~/scratch/12ar-ctrl/needles_other_homes.txt".
    R9. 12av_FL7/beside_12av_fl7.txt, read whole. Its sections, in order: a header of
        three lines; the two reads, each with its time, load average and process count;
        the seconds between them and the host's CPU split; the processes in both reads
        with 5 CPU s or more between them; those in read 1 only and in read 2 only; the
        user journal's units started and stopped between launch and exit; J; the proof
        by the gate's own unit; and last the section headed
        "## the run time of the other lanes' user units inside the gate's window, from the journal, by kind (start and end lines paired by invocation)",
        which gives, for each kind of unit, how many overlapped the gate and how many of
        them had begun before it, their run time inside the window summed, longest and
        median, the wall time covered by at least one, the CPU time the journal gives and
        the number of distinct names; then all kinds together against the gate's wall
        time, with any unit begun in the window that has no end line by 60 s after it;
        then when the first and the last scope began, counted from the launch, and the
        median gap between starts; then the service runs longer than 5 s, counted and
        described by length and outcome; then whether the journal's text of any unit
        names pytest or an encode. It names no unit of another lane. Its last line is a
        dated correction: three processes it had classed "this user, another lane" were
        parents of the session's own process and were this lane's.
    R10. The architect's program, written to 4a's second read, was run over the
        twenty-four evidence files 12av_open/ holds, against the files tracked at
        599590af129ad086b7ccec302659c3fb3211dbb3, the commit before they were added, with
        that open's scratch root in place of this one's: candidates in nine files, every
        one passing by a root or by the record, none failing. No file of those held the
        health job's log path, so the R911(b) pass was exercised only by 4a's three
        path controls, which the architect ran on scratch copies of
        12av_open/hold_snapshot.txt: the first reported one candidate that does not
        pass and the other two none. NOT RUN: 4a's needle read and its control, for
        want of the box's needle list; and steps 0, 3 and 4b to 4c, which read the box.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. The base (0b to 0e): HEAD and parent R1's, each proved by git cat-file -e
        (R783(d)); the tree clean, level with origin after a fetch, one worktree; the
        engine paths unchanged since e5433d2ced2960353798668c12fd60347e4f3f15; the plan,
        the rules files, the tools and the two ruling files at R1's and R2's values;
        12av_close/ and 12av_CLOSE/ as R6 has them.
    I2. claude-config (0f): level with its origin after a fetch; clean, as FORM reads
        "clean"; the commit 64c5095a37f5e3f6ffc1089b83ecfb2efafe6dec, the closeout's
        ledger commit, exists and is an ancestor of HEAD; every commit after it up to
        HEAD removes no ledger row of this lane and leaves this lane's lane lines as 0g
        finds them (R663(b) read with R834(b)), each listed with its hash, its files, its
        lane and its class. No git add of a directory there, at any step.
    I3. The lane-line file ~/scratch/12av-close/lane_line_12av.txt (0g) is the one R913(d)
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
    E1. Carried from the 12av wrap's report through the unified plan, not set beside a
        line the architect read: the lane-line file's sha256 is
        7946764d5709cfc6fcc0d15ee8e873a5662eda8adf8d0d78dadeea26bfe51d04 at 13641 bytes;
        claude-config's HEAD is 1b29d2beaff407d107ae686e4d00d01e20cee717, the lane-line
        commit, or a descendant of it; that commit's parent is
        64c5095a37f5e3f6ffc1089b83ecfb2efafe6dec; that commit also puts one line, the
        note of R913(c), into primer.md outside every lane's own lines; the CC session
        4b14b07b-70de-42f3-ac6d-57a07cfd9458 has no live process; pid 3496017, a stopped
        claude process of another lane that the wrap reported and left to the PI, is
        present or not present, a reading either way, given by pid, start time, kind
        and state and never signalled. A later HEAD in claude-config is settled by I2,
        not by this item. A process of session 4b14b07b found in the repository is I4's
        stop, not this item's.
    E2. R3's figures, each printed beside the box's.
    E3. The script prints R5's fifteen lines and P2 to P5's as they apply, no DIFF line,
        and exits 0 (step 2). What stops is 2c's list, not this item.
    E4. The gate's wall time is inside 1029–1257 s, and no phase is slower than its
        reference by more than 10 s. What stops is 3d's list, not this item.
    E5. The program that wrote R9's last section at 12av-FL7 lies in ~/scratch/12av-fl7/.
        If it does, it may be read and a copy of it run from ~/scratch/12aw-open/ with
        this gate's values; if it does not, 3a's last section is written to R9's terms by
        a new program there. Either way the report says which.

CONTRACT (steps, in order; evidence under ~/scratch/12aw-open/):

  STEP 0 — Pre-check, short (read-only but for the two fetches and the new scratch
    directory). The comparisons against the last close directory are the script's, at
    step 2.
    0a. date -u; pwd and the branch; say that this is a fresh session. The clock against
        TIMING.
    0b. evidence-engine: git fetch; I1's repository items; fast/12at-wb1, fast/12au-ta1
        and fast/12av-c1p1 at R1's three commits here and on origin, a reading.
    0c. The plan: sha256, bytes, lines, last line, last block; no line begins
        "**Block 309.". Read the "Expected values at session-12aw open" block whole and
        report any line of it that this brief contradicts or does not carry; such a line is
        a finding, and a stop only where a blocking item rests on it.
    0d. The three rules files, the five tools of R2 and the two ruling files of R2, each
        by sha256; the two ruling files also by bytes and lines.
    0e. 12av_close/'s and 12av_CLOSE/'s listings against R6; 12aw_open/ and
        ~/scratch/12aw-open/ absent, the second then made.
    0f. claude-config: git fetch; I2; E1's values beside the box's.
    0g. The lane-line file: sha256, bytes and lines printed; I3, each test's result
        printed. The file is printed whole.
    0h. I4, by the process table, systemctl --user and tmux ls; E1's session id and pid
        searched for in the process table.
    0i. I5: the needle list's sha256, bytes and number of lines, and nothing of its text.
    A mismatch in a blocking item = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12av_close/r913.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. 12av_close/lane_line_12av_r913.txt, a byte copy of
        ~/scratch/12av-close/lane_line_12av.txt (the name's form is
        12au_close/lane_line_12au_r904.txt's); both hashed after the copy, equal to each
        other and to 0g's value.
    1c. ~/scratch/12aw-open/block309.json, block310.json and block311.json, in the keys
        transcribe_ruling.py's docstring names. In all three: transcribed = the commit's
        UTC date (TIMING); item "item 0 of the 12aw-OPEN brief"; made_by PI; session
        12av; sentence form model. For 309: tag R911; made_date 2026-12-23; followed
        "12av-CLOSE-R1 brief"; prev_ends R910; its ruling file 12av_CLOSE/r911.txt. For
        310: tag R912; made_date 2026-12-24; followed "12av-CLOSE-R2 brief"; prev_ends
        R911; its ruling file 12av_CLOSE/r912.txt. For 311: tag R913; made_date
        2026-12-24; followed "12aw-OPEN brief"; prev_ends R912; its ruling file
        12av_close/r913.txt. And the nine values between the markers, each without the
        eight leading spaces, on one line:
        ----- BEGIN 309 beside -----
        Blocks 310 and 311, r913.txt, the lane-line copy and the brief file
        ----- END 309 beside -----
        ----- BEGIN 309 report -----
        the PI's word "A" and the 12av-CLOSE stop report (item 0 `948138fb8d52b2bea5b769e4dcfd1b070127827f`; no closeout commit)
        ----- END 309 report -----
        ----- BEGIN 309 report_short -----
        the PI's word "A" and the 12av-CLOSE stop report (item 0 948138f; no closeout commit)
        ----- END 309 report_short -----
        ----- BEGIN 310 beside -----
        Blocks 309 and 311, r913.txt, the lane-line copy and the brief file
        ----- END 310 beside -----
        ----- BEGIN 310 report -----
        the PI's word "A" and the 12av-CLOSE-R1 stop report (no commit made; HEAD still `948138fb8d52b2bea5b769e4dcfd1b070127827f`)
        ----- END 310 report -----
        ----- BEGIN 310 report_short -----
        the PI's word "A" and the 12av-CLOSE-R1 stop report (no commit made; HEAD still 948138f)
        ----- END 310 report_short -----
        ----- BEGIN 311 beside -----
        Blocks 309 and 310, r913.txt, the lane-line copy and the brief file it orders
        ----- END 311 beside -----
        ----- BEGIN 311 report -----
        the PI's words "primer note as worded, and wrap ruling now" and the 12av-CLOSE-R2 final report (item 0 `948138fb8d52b2bea5b769e4dcfd1b070127827f`; closeout `2216d99e6de1b89466f45c699ea9a5201e8c09f5`)
        ----- END 311 report -----
        ----- BEGIN 311 report_short -----
        the PI's words "primer note as worded, and wrap ruling now" and the 12av-CLOSE-R2 final report (item 0 948138f; closeout 2216d99)
        ----- END 311 report_short -----
        Each block is rendered to stdout and its header read as one sentence. Then
        --append for 309, then for 310, then for 311, in one chain that halts (FORM): a
        refused append leaves the later ones unmade. Then --check-plan for each of the
        three. A refusal = STOP, nothing committed, the plan as it then stands reported.
        What the appends and the checks print is quoted beside R3's.
    1d. 12aw_open/brief_12aw_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AW-OPEN line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1e. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends three blocks to the plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12av_close/r913.txt; A
            12av_close/lane_line_12av_r913.txt; A 12aw_open/brief_12aw_OPEN.md. O2 over
            those four: nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan,
            each kind given as a tuple: lines beginning "**Block " change by three; lines
            beginning "The decision log in this file ends at R" by three; lines beginning
            "*Dated " by none; lines beginning "*Dated line, no note (R869(c), SL2), " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the three new block lines are for 309 and
            R911, 310 and R912, 311 and R913, in that order; the staged plan's last line
            is "The decision log in this file ends at R913."; --check-plan prints
            "byte-identical True" and exits 0 for each of the three blocks, each with its
            own ruling file and metadata; the numstat for the plan is read into the
            evidence (R772(c)).
        (iii) By hand: r913.txt has Section 1's sha256; the lane-line copy has 0g's; the
            brief file has 1d's.
        (iv) O3, by files and never by a directory that gains a file (12av_close/ gains
            two, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json,
            every file 12av_close/ holds at HEAD and every file 12av_CLOSE/ holds at
            HEAD, the lists taken from git ls-tree at HEAD, have HEAD's blob ids; ignored
            files not examined.
        (v) O8, the whole-components rule, with I5's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r913.txt, the lane-line copy, the brief file, and the four paths as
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
        the staged set, modelled on ad9da8f70d578fe6336076956a7c5e8c72626ba7's for its
        blocks (the record's most recent commit that transcribed more than one) and on
        599590af129ad086b7ccec302659c3fb3211dbb3's for the wrap ruling's file, its
        lane-line copy and the brief file. Push; level. Then the ledger row the hook
        wrote, in ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone
        staged, the message with its subject and trailers (R680(b)), other lanes' pending
        rows it carries counted and named (R654(d)); push; level. A failure or a crash of
        the check = STOP, nothing committed (R705(d), R763(c)); the files are left as they
        stand on disk and reported.

  STEP 2 — The script, once: the run of record (R883(b), R890(b)).
    2a. git fetch in both repositories. sl1_check.py and checklib.py hashed against R2's
        two pinned values straight before the run; a mismatch = STOP, the script not run.
    2b. ~/scratch/12aw-open/sl1_values_12aw_open.json, in sl1_values_template.json's keys:
        expected_head the 1f commit's full hash; expected_parent
        2216d99e6de1b89466f45c699ea9a5201e8c09f5; ruling path
        docs/session-reports/session-12/12av_close/r913.txt with Section 1's sha256; block
        number 311 with block311.json's object as 1c composed it; band low 1029, high
        1257, source "R913(b)"; exceptions an empty list; no paths key. The script checks
        one ruling and one block (R883(b), clause 5): Blocks 309 and 310 are proved by
        1e(ii). Quote the file.
    2c. The run, from the repository root, both provider key names removed from its
        environment, as the script's usage line has it: --repo the repository,
        --close-dir docs/session-reports/session-12/12av_close, --values 2b's file,
        --record ~/scratch/12aw-open/sl1_record_12aw_open.txt, no --only and no
        --nightly-ref; stdout by redirect to ~/scratch/12aw-open/sl1_printed_12aw_open.txt;
        the exit status recorded. It is run once and not edited. Predicted, each to be
        measured:
        P1. Fifteen READING lines in regeneration: R5's Selection line, and fourteen
            "Named by" lines that only append ids of R906, R907, R908, R909, R910 or
            R913. The fifteen, in the order printed, each with its line end, are hashed
            and set beside R5's hash; an unequal hash is a reading where every line is
            still of these two kinds, and the lines are then printed whole.
        P2. READING lines in claude_config, one for each commit after the closeout's
            ledger commit that is neither ledger rows alone nor a change to primer.md
            that touches this lane's lane lines: another lane's committed change,
            classed by the script's own record line for it and set beside 0f's class.
            The lane-line commit of E1 is expected to print none.
        P3. One READING line in temp_root, if the root's listing has moved from the one
            12av_close/temp_root_close.txt holds. It is printed only if the listing has
            moved, and is recorded, never matched (R647(c)).
        P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only
            if it has moved from R6's 6.
        P5. A READING line in ollama for the resident models, if the set at the read is
            not the one 12av_close/ollama_reads.txt holds: none resident now, or other
            models of another lane. A model of this lane's resident at the read is the
            same line and is named as a finding.
        P6. The SUMMARY line; exit status 0.
        The script reads every nightly and health log dated after
        12av_close/nightly_20261223.txt and 12av_close/health_job_20261223.txt, a nightly
        against 12av_close/expected_nightly_20261224.md; a job that matches prints
        nothing, and one that has not yet run is not read.
        Every line the script prints is classed in
        ~/scratch/12aw-open/sl1_explained_12aw_open.txt, in the form of
        12av_open/sl1_explained_12av_open.txt: its header naming the two hashes as hashed
        at 2a, the command as run, the exit status and the counts of DIFF, EXCUSED and
        READING lines; then every printed line with what explains it; then each
        prediction that was not printed, with the record's line for it. That file names
        another lane's unit, worktree or project by its kind only, from its first write.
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
    equal to e5433d2's.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal), in the form of 12av_FL7/beside_12av_fl7.txt, every section of
        it. Two reads, the first straight before 3b and the second after gate_rc.txt is
        written, each of every process on the host, of every user: pid, start time, user,
        state, CPU seconds since its start, and its kind, which is its comm name and
        nothing else. ~/scratch/12aw-open/beside_12aw_open.txt lists, with no threshold
        of age: every process in both reads that used 5 CPU seconds or more between them;
        every process in one read and not the other that had 5 CPU seconds or more at
        its read; each as pid, start time, kind, CPU seconds, and one of "this session",
        "the gate's unit", "this user, another lane", "root" or "another user". A process
        in the chain of parents of this session's own process, or descended from that
        process, is "this session". Beside them: the host's CPU split between the reads
        from /proc/stat; from the user journal between the gate's launch and exit, the
        count of units started and stopped, those of this lane named and the rest given
        as a count by kind; J, by R6's pid and start time, as present or not present at
        each read, whatever its figures; and, as its last section, the run time of the
        other lanes' user units inside the gate's window, to R9's terms, by E5's program.
        No command line, path, working directory, worktree, project or unit name of
        another lane is written. A process that started and ended between the reads is
        not seen by the two reads, and the file says so; the journal's sections stand
        beside that gap. The read proves itself by the gate's own unit: its CPU time from
        the journal's line for it must be above zero and is printed; if not, the read is
        UNPROVEN and said so, and the gate stands. The launch does not wait for a job
        this read finds: R805(f)'s hold names a full suite or an encode.
    3b. The hold (R805(f)): the snapshot written to ~/scratch/12aw-open/hold_snapshot.txt
        in the form of 12av_open/hold_snapshot.txt, its last line saying whether the hold
        was needed. The clock against TIMING's launch bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12aw-open/gate_12aw_open/, session_name 12aw_open (its home is the
        transient user unit gate-12aw_open, no memory cap; never a CC background task),
        ref_ids docs/session-reports/session-12/12av_close/collected_ids_12av_close.txt,
        ref_durations docs/session-reports/session-12/12av_close/durations_12av_open.txt,
        no selection. What the launcher prints goes by redirect to
        ~/scratch/12aw-open/gate_launcher_stdout.txt and is reported at launch: the launch
        line, the unit's status and the Linger line. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal (required; a stop line is
        reported if one appears); the Ollama journal between the launch and the exit, a
        load or a generate there = STOP and a read-only request a reading (R696(b)), the
        requests counted by endpoint as the journal has them and no caller named that
        the journal does not name; the temp root's listing as run_gate.sh wrote it
        (R660(c)); the nineteen files present by name against 12av_open/gate_12av_open/'s,
        the durations file's name apart; then 3a's second read. Required: the collection
        line "collected 3852 items / 17 deselected / 3835 selected", the counts 3834
        passed, 1 xfailed and 17 deselected, exit code 0, and ids 0 / 0 against the
        reference (R655(b)). To be measured against E4: the wall time against 1029–1257 s,
        and outside it reported with what ran beside it named by kind and the number of
        tests selected, not adapted to and not re-run (R864(a)); durations against the
        reference, any phase slower by more than 10 s named. The durations reference is
        the 12av-OPEN gate's: it lacks the seven tests the third package added, so those
        phases have no counterpart, and each is named as such and not as a difference.
        For the ruling that accepts the gate, the report states, from the hold snapshot,
        the two host snapshots, the temp root's listing and 3a's file: whether a full
        suite of another lane or an encode ran between launch and exit; how long other
        lanes' other test runs lasted, together; whether the launch was made at the bound
        of a hold; whether J was present; whether a job of J's kind, or a series of batch
        units of another lane, ran beside the gate from before its launch to after its
        exit; whether a series of units of other lanes began and ended inside the window,
        with the figures of 3a's last section; and whether a model of another lane was
        resident before the launch or after the exit. How the gate enters the series is
        the next ruling's to state.
        STOP before step 4 on: any red (the tree is unchanged, so R746(c)'s census miss
        cannot apply); a count or an id that differs from the required ones; a model load
        or a generate in the window; a unit that fails or is killed; no gate_rc.txt at
        the wait's bound; a launcher fault, reported as the launcher's. The unit's status
        and journal are reported, and the gate's files stay in scratch.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    4a. The hold-out reads, task-only, before any copy, two, each over the text of every
        file this step would stage. A file either read holds out stays in
        ~/scratch/12aw-open/ unedited, is not staged, and is reported by name with its
        sha256, bytes and lines and nothing of its content. No held file is opened.
        First, the needle read: O8, the whole-components rule, with I5's needle list and
        no other needle. For a hit, the whole token that holds the needle is sought as a
        fixed string in the files tracked at HEAD: a token the record already holds is a
        reading, and its file is kept; a file with a token the record does not hold is
        held out. Negative control: the same read over a scratch copy of
        hold_snapshot.txt with one needle's own text planted must report a hit.
        Second, the path read (R908(c)), by a program. A candidate is every run of
        characters in the file that begins "/home/" and ends before the next white
        space, colon, comma, semicolon, equals sign, quote mark, round bracket or square
        bracket. A candidate passes if it is one of this lane's two own roots, or lies
        under one: the repository's root as git rev-parse --show-toplevel prints it, and
        ~/scratch/12aw-open written out in full; or if it is, whole and exactly,
        "/home/ankitsarin/logs/ollama_health_", then eight digits, then ".log", the health
        job's own dated log (R911(b)); or if the files tracked at HEAD hold it whole,
        sought as a fixed string. A file with a candidate that does not pass is held out.
        The program prints, for each file, how many candidates it has, how many pass by
        a root, how many by R911(b) and how many by the record, and no candidate's text.
        Negative controls, each over a scratch copy of hold_snapshot.txt, the first
        required to fail and the other two to pass: with a planted candidate that is
        "/home/", then thirty-two characters made at run time by the program and written
        to no file but that copy, then "/x", the read reports one candidate that does
        not pass; with a planted candidate under the scratch root, it reports none; with
        a planted candidate of R911(b)'s form, its eight digits the day's date, it
        reports none.
        A control of either read that does not behave so = UNPROVEN = STOP before the
        commit. No control file is committed. The needle list holds no unit name and no
        worktree name (R904(c), R912(c)): by hand, and said to be by hand, a file this
        step would stage that is seen to name a user unit, a worktree or a project of
        another lane is held out the same way, unedited, and reported.
    4b. cp, each file unless 4a holds it out: the gate's nineteen files into
        12aw_open/gate_12aw_open/; gate_launcher_stdout.txt, hold_snapshot.txt,
        beside_12aw_open.txt, sl1_printed_12aw_open.txt and sl1_explained_12aw_open.txt
        into 12aw_open/. Every sha256 equal after; scratch untouched.
    4c. The step-4 check, from the library: O1, the staged set is exactly 4b's files less
        the held-out ones, every one as A; O2 over them, nothing else, ignored files not
        examined; by hand, no staged path is the script's record, its values file, one of
        the three block JSON files, a check or its evidence, E5's program, the needle
        list or a control file of 4a; the numstat read into the evidence (R772(c)); one
        negative control, O1 given one path more does not hold. <check> && <commit>, one
        line, after one dry run; docs(session-reports) scope (R751(e)); the message from
        the staged set, modelled on b3bec7e316301d29483e74a904d3171512252e6b's. Push;
        level. The fingerprint compared once after the push, by .venv/bin/python -m
        engine.tools.db_fingerprint data/surgical_autonomy/review.db --compare with R7's
        record, IDENTICAL. The ledger row as at 1f.

ACCEPTANCE GATES (each step's stated values are its gate; in summary):
  G1. Step 0: I1 to I5 held, every full hash proved; E1 printed beside the box's values.
  G2. Step 1: one commit that passed 1e in one chain, its four controls having failed as
      planted; r913.txt at the architect's hash; the three blocks byte-identical by
      --check-plan; pushed, level; the ledger row.
  G3. Step 2: the script run once at the pinned bytes; every printed line classed; no
      stop condition of 2c met.
  G4. Step 3: 3a's two reads made and its file written with its last section, proved or
      said to be unproven; the gate green at the required counts, ids 0 / 0, no load and
      no generate in its window, inside the band or reported outside it; the hold
      reported as taken or not needed; the facts for the accepting ruling stated.
  G5. Step 4: 4a's four controls behaved as required; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; the ledger row.

OUT OF SCOPE: what the PI rules next, a fast package's read or a slow-lane unit, and
  every later brief; any ruling on a finding of this open, how the gate enters the series
  among them; any edit to a tool, the launcher's snapshots included; a second run of the
  script; an exception in the values file; session_open_check.py, the recount and the row
  count (R883(b), clauses 1 and 7); any dated line or other plan line; any rules-file
  change; any unit or row moved; any change to the band; the held files' backup or
  publication; deleting, moving or cleaning anything under ~/scratch or the pytest temp
  root; killing, signalling or cleaning any process, unit, tmux session or worktree, J,
  pid 3496017 and any earlier process of a CC session included; any file of another
  lane; either primer; any model call or Ollama restart; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12aw-open/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)). A count arrived at by eye is said to be so; a computed one is quoted from its
  output. A proof that files are unchanged never uses git status on a path git ignores. J
  and every other process of another lane are named by pid, start time and kind only, in
  every file and in the report; no unit, worktree or project of another lane is named
  anywhere. What may be committed is settled by 1e(v) and 4a, and by nothing else in this
  brief. TIMING's 60 minutes, 2c's stop list, 3a's read and threshold, and 4a's two reads
  are this open's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then (0) the pre-check: 0a's clock; I1 to I5 each as held or not; the
  claude-config chain from 64c5095 with each commit's hash, files, lane and class, and git
  status --porcelain there whole; E1's values beside the box's; I3's tests; 0h's findings;
  0c's lines of the plan's block this brief contradicts or does not carry. (1) item 0: the
  three rendered headers; the sha256, bytes and lines of r913.txt, the lane-line copy and
  the brief file; what the three appends and the three --check-plan runs printed; R3's
  figures each beside the box's; the check's text, both its outputs, each operation's
  result lines, (v)'s count of hits with each one's class, the hand assertions named, and
  the four controls' lines; the new sha256, bytes and lines of the plan; the commit, its
  staged names, its ledger commit. (2) the script: the two hashes; the values file; the
  command as run; the exit status; the counts of DIFF, EXCUSED and READING lines; every
  printed line with what explains it; P1's hash beside R5's; each prediction not printed
  with the record's line; 2d's lines. (3) the gate: 3a's file whole, whether the read
  proved itself and which program wrote its last section (E5); the hold; what the
  launcher prints; the journal start line; the collection and summary lines, the wall
  time beside the band, ids, durations; the Ollama journal's requests in the window by
  endpoint; the facts for the accepting ruling. (4) the evidence commit: for each of
  4a's two reads its control lines, the count of files read, each hit's or candidate's
  class by count, each held-out file by name with its sha256, bytes and lines; the staged
  set; the commit and its ledger commit; the last fingerprint line. Then this session's
  own process id and start time, and every other claude process whose working directory
  is the repository, each with its pid, start time and state, or "none"; and pid
  3496017's state, or "not present". Then findings and CC's own departures, numbered,
  each with its quoted line, anything in R1 to R10 or E1 to E5 the box contradicts among
  them, and for each chain that had to halt whether it was joined with && or run as a
  script file. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: I1
  to I5 before item 0; a 1a mismatch, a refused render or append, or a check that fails,
  crashes or has an unproven control before the item-0 commit; 2a's hash mismatch before
  the run; a stop condition of 2c before the gate; the clock at the launch bound before
  step 3; a stop condition of 3d or a control of 4a that does not behave as required
  before the evidence commit. An expectation mismatch (E1 to E5), a file held out at 4a,
  3a's read unproven, and a pre-existing finding outside these steps are reported and the
  run continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not start a package's read, a slow-lane unit or any other
  brief. Await the next brief or ruling in this session.
  STOP-12AW-OPEN

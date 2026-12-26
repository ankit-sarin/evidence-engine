CLAUDE CODE

================================================================================
SECTION 1 — THE TWO RULINGS TO TRANSCRIBE (R926 and R927; neither is in the log)
================================================================================

R926 and R927 are transcribed at item 0 of the brief below, by transcribe_ruling.py, as
Blocks 324 and 325, in that order. Below are two pairs of marker lines, each a whole
line: the first of a pair begins "===== BEGIN" and the second begins "===== END", and
each names its file. The lines between a pair, exclusive of those two, are the byte
content of that file. Write each file by program from those lines exactly: same
characters, same line breaks, one trailing newline. Never retype one. The architect's
independent hashes (R684(e)): r926.txt: sha256
edc350e13bf4f52c86f8dbbd8c037638052e19e3bee82868ff269dc604bada10, 3706 bytes with its
line ends, 48 lines; it is the ruling pasted in this session at the second stop, and the
copy written then to ~/scratch/12ay-open/r926.txt has that hash. r927.txt: sha256
77633d7697ad6bfc3148a07944f71c9d8ac7c8ca4afda17760a8cd9309be1b56, 6726 bytes with its
line ends, 83 lines. R927 holds marker lines of its own inside R927(c), each beginning
with two spaces and five hyphens; they are lines of the file, and none of this
section's four marker lines is the start of one of them. Neither ruling holds a
backtick.

===== BEGIN r926.txt =====
RULING [evidence-engine 12ay-R926] — the second stop of 12ay-OPEN upheld and its fix
  approved; from here a narrow reading of R705(d) and R763(c): Claude Code may correct a
  helper of its own and run the step again once, without a ruling, on four conditions
STATUS: PI ruling, 2026-12-26 UTC, session 12ay, on architect recommendation, on the PI's
  words "I want to say yes and also ask cc to change the rule to allow it to correct with narrow scope"
  and the two 12ay-OPEN stop reports. Transcribe at the next item 0 after 12ay-OPEN's own,
  by transcribe_ruling.py, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the second 12ay-OPEN stop report, quoted, each on one line):
    "block number 323,120 | the brief's 323 | DOES NOT AGREE";
    "Remove | cut -c1-120 from step1b_r.sh (now f9732ac3…bd50), so the block header prints in full. Nothing else in the script changes.";
    "Leave pairs.py (089baaa1…2981) and check_item0.py exactly as they are.";
    "The plan is unchanged, nothing is committed or pushed, and HEAD is still 3f017cb, level with origin."
  READ (docs/plan/STANDING_RULES.md in the architect's clone at
    3f017cbeb02465f0e2243a44436d79c55fa4af00): R705(d) holds
    "From here a check command that fails is a stop, including when the check itself is"
    and R763(c) holds "R705(d) is restated,".
  INFERRED — BLOCKING (verified before (a) is carried out; false = STOP): the base is as
    the stop report gives it: HEAD, the plan and the three staged files unchanged since
    the resume terms' T1, each by its hash.

R926(a) — Both stops of 12ay-OPEN are upheld (R705(d), R763(c)). The fix the second
  report proposes is approved as it words it: the display-only trim is removed from the
  append script, nothing else in that script changes, pairs.py and check_item0.py stay
  byte-unchanged, the new diff is printed, and the pairs program is run again. Every
  pair agreeing, the open goes on from T3 of the resume terms and then by its brief. The
  second stop came from the architect's own term T2, which made a loosely specified
  check a stop: the architect's error.
R926(b) — Rule from here, the PI's, a reading of R705(d) and R763(c) that narrows them
  in one case. Where a step stops, or would stop, on a failed check or a crash, Claude
  Code may make one correction and run that step again once, without a ruling, where
  all four of these hold. (1) Only a helper of Claude Code's own is changed: a script or
  program it wrote for the step that is not the check and not a tool of the repository.
  The check's file is byte-unchanged, its sha256 printed in full before and after. (2)
  The failed run committed and pushed nothing, and the tree and the staged set are as
  they stood before it, proved by hashes. (3) The correction changes no condition,
  expected value, staged set, stop or prediction of the brief or of the check. (4) The
  diff of the correction is printed whole before the second run, and the failed run's
  files are kept unedited. The correction is reported as a departure, with its diff and
  both runs. Everything else stays a stop under R705(d) and R763(c) as they read: a
  second failure of the same step; any change to the check or to a tool; a condition
  that failed on its merits; a step that had already committed or pushed; and any doubt
  as to which case it is.
R926(c) — (b) binds from this ruling, the rest of 12ay-OPEN included. No rules file is
  changed now: 12ay-OPEN's item 0 leaves the three rules files untouched, as its brief
  and its check have it. (b) joins docs/plan/STANDING_RULES.md by a rules adoption at a
  later item 0, on the PI's word then; until it does, a brief that needs it states it.
===== END r926.txt =====

===== BEGIN r927.txt =====
RULING [evidence-engine 12ay-R927] — the 12ay-OPEN report accepted; its gate, 1201.65 s,
  enters the series confounded; the architect's rule on other lanes approved with one
  clause added; next, the read of a fast package of Class 1 rows from P3, search and
  reporting
STATUS: PI ruling, 2026-12-26 UTC, session 12ay, on architect recommendation, on the PI's
  words "1 a 2 a", "A. Fast package, Class 1 rows (recommended)" and
  "With one clause added (recommended)." and the 12ay-OPEN final report (item 0
  e3a5a6214826f84a921ccde80f2ab8ed5b985615; evidence
  8decf4bd2315b57369495422f09fa2459030d4f5). Transcribe at item 0 of 12ay-C1READ by
  transcribe_ruling.py, in the block after R926's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ay-OPEN final report, quoted, each on one line):
    "Commit: e3a5a6214826f84a921ccde80f2ab8ed5b985615, holding the plan, r925.txt, lane_line_12ax_r925.txt and brief_12ay_OPEN.md.";
    "Ledger: 985e8ed4096057786c048c463b25cc212d87763b, one row of this lane and four pending rows of another.";
    "Exit 0, with 20 lines printed: DIFF 0, EXCUSED 0, READING 19, and the summary.";
    "Wall time: 1201.65 s, inside the 1045–1276 s band.";
    "Other lanes' test runs: 280 s summed, covering 80 s of the gate's wall time (7%).";
    "Launch at a hold's bound: no.";
    "J: not present at either read.";
    "Load or generate in the window: none.";
    "Commit: 8decf4bd2315b57369495422f09fa2459030d4f5, 14,268 insertions, pushed and level.";
    "Ledger: af49f8d9788b234bfdc0cd10273eb24ff05d8f8b, one row and none of another lane.";
    and its line that gives the PI's word in the Claude Code session at the first stop
    as "I approve."
  READ (the architect's clone at origin main 8decf4bd2315b57369495422f09fa2459030d4f5):
    its parent e3a5a6214826f84a921ccde80f2ab8ed5b985615, whose parent is
    3f017cbeb02465f0e2243a44436d79c55fa4af00; the plan's sha256
    75f0f5daafdc4bf45470b12f075f9e0f360be89b70a5c86854f93bdcb7ed480c, last line
    "The decision log in this file ends at R925."; 12ay_open/ holding twenty-six files;
    12ay_open/gate_12ay_open/gate_wall.txt reading "wall: 1201.645227836 s";
    12ay_open/beside_12ay_open.txt reading
    "pytest apart: 4, summed 280 s, longest 80 s, wall covered 80 s; first began +10 s, last ended by +90 s",
    "encode apart: 8, summed 60 s, longest 32 s, wall covered 51 s; first began +16 s, last ended by +80 s"
    and "## proof, by the gate's own unit: its CPU time in the journal is 3min 24.371s (204.4 s): PROVED".
  READ (the PI's messages of this architect session): his words quoted in STATUS. The
    first answers the two decisions put with the read-out of the 12ay-OPEN report: 1,
    how the gate enters the series, A, confounded; 2, the area of the fast package, A,
    search and reporting, package P3. The second and third answer, earlier in the
    session, what comes after the open and the wording of the rule on other lanes.

R927(a) — The 12ay-OPEN final report is accepted as committed: item 0 e3a5a62 (Block 323;
  r925.txt; the lane-line copy; the brief file), ledger 985e8ed; the evidence 8decf4b
  (the script's one run at the pinned bytes, exit 0, no difference, nineteen readings,
  each of a kind the brief predicted; the hold; the read of what ran beside the gate;
  the Ollama window file; the gate; twenty-five files, none held out), ledger af49f8d.
  Its two stops before item 0 are upheld (R926(a)). The ruling under which the first
  corrected script ran is the PI's word "I approve.", given in the Claude Code session
  to the first stop report's question; no block holds it but this one (the form is
  R924(a)'s). Its departures are accepted: the sampler restarted before the launch; two
  evidence files regenerated before staging, no earlier figure changed; the report
  condensed. That the twenty newer tests' phases were not counted apart is a reading.
R927(b) — The gate: the 12ay-OPEN gate, 1201.65 s, is a standard gate, green at the
  required counts, ids 0 / 0, inside the band, and enters this host state's series, its
  twenty-eighth member, confounded: eight encodes of another lane ran in its window
  (R864(a), its first test), and other lanes' test runs lasted 280 s together, over the
  60 s of R919(b). Its launch waited once for another lane's full suite, which ended
  before the hold's bound; J was not present; its window held no model load and no
  generate. It is a valid pass and does not enter the mean. The band in force for
  session 12ay stays 1045–1276 s (R925(b)), and the gate references the 12ay-OPEN brief
  names are not changed by this ruling. The series has twenty-eight members, thirteen
  confounded.
R927(c) — The architect's rule on other lanes: the PI's ruling, in his third words
  quoted in STATUS. As approved, on one line:
  ----- BEGIN the rule on other lanes as approved -----
  A brief or ruling makes no blocking item and no stop of a state that another lane's ordinary work changes: the pending rows of the shared ledger, another lane's commits in claude-config, or a row of this lane that another lane's commit has carried. Each is read, classed and reported, and the work goes on. What stays blocking there is a ledger row of this lane removed or altered, this lane's lane lines not standing (R663(b)), and any other stop a standing rule orders (R654(d): an uncommitted change that is not added ledger rows; divergence from origin).
  ----- END the rule on other lanes as approved -----
  It is a rule for the architect, kept with the architect's rules as rule 12. It is not
  a clause of the rules file and no id joins the list for it. It changes no word of
  R654(d) or R663(b).
R927(d) — Next, by the brief below: the package read (R869(d)), read only, of six rows
  the architect proposes from the lane list of record, each Class 1, in P3, OPEN and
  FAST: B-F07 and E-METHODS (the methods section and the run's recorded calls), B-F08
  and INT-g2-1 (the OpenAlex search and its advertised count), INT-j12-16 (the PubMed
  search and its fetched count) and INT-i12-72 (the pipeline's search stage and the
  spec's list of databases). The proposal fixes no package: the PI rules the package on
  the read-out. The lane list of record is not edited, and no row is moved, marked,
  closed or noted by this ruling. R926(b) is not yet in the rules file; its adoption
  waits for the PI's word (R926(c)), and the brief below states it. The count for
  session 12ay so far: two stops, both upheld; two errors of the architect's (the open
  brief carried no term against a helper ported by substitution; the resume term T2);
  one gate, entered confounded; three PI rulings, R926, this one, and his word at the
  first stop.
===== END r927.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ay-C1READ] — the package read (Phase A) of six Class 1 rows of
  P3, search and reporting, the candidates for the next fast package. Item 0 first (R926
  as Block 324 and R927 as Block 325; r926.txt and r927.txt; this brief committed as
  pasted). Then one read-only read-out over the six rows. No row is fixed, marked,
  closed, moved or noted. STOP for the architect.
PURPOSE: R869(d) keeps one Phase A read-out per package for both lanes. This one puts on
  disk, for the PI's ruling on the package and for the package brief that follows, what
  each row's fix would touch, whether its finding still stands at HEAD, whether a test
  can fail before that fix (FL3), whether the fix stays inside the files the row names
  (R902(d), control 3, as R906(d) reads it), and whether anything in it needs slow
  handling (FL1, FL2, FL4, FL9). It measures; it fixes nothing and recommends no ruling.
  Operational: two docs commits and reads. No engine, test, script or tool change. No
  gate, no pytest run, no model call, no network call, no live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ay-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AY-C1READ, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 324 and 325 appended by the tool;
  nothing else); 12ay_open/ (two new files, r926.txt and r927.txt; no file already there
  is changed); a new directory 12ay_C1READ/ (brief_12ay_C1READ.md at item 0; the
  read-out, its table and its programs at step 3); ~/scratch/12ay-c1read/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files (no id, no gloss and no regeneration in this brief);
  12aa_SETUP/rules_glosses.json and CLAUDE.md; every file under engine/, tests/,
  scripts/, analysis/, review_specs/ and data/ (read, never edited, and nothing under
  data/ created, moved or removed); pyproject.toml and every other file at the
  repository's root (read, never edited); the virtual environment (read, nothing
  installed, upgraded or removed); every tool (not one byte); every earlier evidence
  directory's files; 12ap_RELANE/ and 12av_C1READ/ (read and run, never edited);
  ~/scratch/12ay-open/ and ~/scratch/12ar-ctrl/ (read and copied from, never edited);
  the held files (not opened); ollama.service (no model call); PubMed, OpenAlex and
  every other outside service (no request). Both provider key names are set in the
  session's shell: no value is read, and every program of this brief is run with both
  removed from its environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)). The
  read-out's form is 12av_C1READ/12av_C1READ.md's (a package read of Class 1 rows with
  its table beside it), with the deltas TERMS states. Read from the rules file before
  step 0, whole: R869(b), R869(d), R902(d), R890(c), R705(d), R763(c) and R654(d).
  Readings the rules file does not hold, each from its ruling in the decision log or
  from Section 1:
  - R906(d): in R902(d)'s third control, the files a row names are set against the fix's
    files under engine/, scripts/ and analysis/ and any other file that is neither a test
    nor a document; a row's test files under tests/ and the regenerated files of
    docs/inventory/ are not counted.
  - A scan before a commit reads what the commit adds (R891(a)); a file whose hit's
    whole token the record already holds is kept (R898(a)).
  - Other lanes (R922(d), and R927(c) in Section 1): a state of claude-config or of the
    shared ledger that another lane's ordinary work has changed is a reading, classed
    and reported, and the work goes on; a row of this lane's that another lane's commit
    has carried is this lane's ledger commit for it, accepted as found. What stops there
    is a ledger row of this lane removed or altered, this lane's lane lines not standing
    (R663(b)), and whatever else R654(d) itself orders as a stop.
  - A helper's own fault (R926(b) in Section 1, the PI's reading of R705(d) and R763(c),
    binding from that ruling and not yet in the rules file): it applies to every step of
    this brief exactly as R926(b) words it, its four conditions each printed as met.
  - In this tool's shell set -e does not halt a chain of commands (R913(c)). Every chain
    of this brief in which a later command must not run after a failed one is joined
    with && throughout, or is one script file run under its own bash in which no
    command that must halt the script is the left side of an && pair, and the report
    says which.
  - Helpers. A helper for item 0 is written for this brief's own names: the two block
    numbers, the two tags, the two ruling files, the plan's path and the brief file's
    path stand in one list at its top, and that list is printed before its first run.
    This is a term on how the helper is written; it is not a check and stops nothing.

TIMING: valid from issue. The issue time is the PI's message stamp, Saturday 2026-12-26
  15:40 America/Los_Angeles (UTC-08:00), which is 23:40 UTC on Saturday 2026-12-26; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Within 15 minutes of an opening no commit is made: hold and resume after 10:35
  UTC; the reads may go on in scratch. Every date and opening is read from date -u. Each
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the renders; if the commit would land on another UTC date, both metadata files
  are rewritten and both blocks rendered again before the appends. Their made date is
  the rulings' own, 2026-12-26, read from each STATUS line.

TERMS (task-only):
  T1. The rows, six, as R927(d) names them: B-F07, E-METHODS, B-F08, INT-g2-1,
      INT-j12-16 and INT-i12-72.
  T2. A place: one location at HEAD where a row's finding stands, given by file, line
      number (a reading) and the line quoted. The read starts from the row's targets in
      the lane list of record and from the evidence the row's own plan text names (for
      these six: 12f_triage_rows.md, 12g_measurements.md, 12i_review_w1.md,
      12j_review_w2/readers/L10.md and the session reports E-METHODS's row cites), each
      found by CC, named by its path and found again at HEAD by its content; a place
      those lack is added and said to be added.
  T3. Whether the finding stands at HEAD, one of: STANDS (the lines that make it are
      quoted); ALREADY-MET (the lines that meet it are quoted, with the commit that
      changed them); CHANGED (the code has moved so that the finding reads differently,
      and how). CC's judgement from quoted lines, said to be so. No reproducer is run.
      Where a row's text holds more than one finding, each is answered apart.
  T4. A fix file: a file a fix of the row would change or add. Which files these are is
      CC's judgement and is said to be so. Its kind is decided by a program from its
      path: TEST (under tests/), ANALYSIS (under analysis/), ENGINE (under engine/ or
      scripts/), DOCUMENT (under docs/), else OTHER.
  T5. The files a row names (R902(d), control 3, read with R906(d)), computed by a
      program and not by eye: every repository path that occurs in the row's own plan
      text (every plan row whose first cell is the row's id, with its dated notes) or in
      its targets in the lane list. Each fix file of kind ANALYSIS, ENGINE or OTHER is
      then NAMED or NOT-NAMED. TEST fix files and the regenerated files of
      docs/inventory/ are listed apart and not counted (R906(d)); any other DOCUMENT fix
      file is listed apart and said to be so.
  T6. Reach: for each fix file of kind ANALYSIS or ENGINE, each def the fix would change,
      or its module level, is REACHED or not in a reach table made at HEAD by
      12ap_RELANE/reach_12ap_relane.py, run as its own usage says into
      ~/scratch/12ay-c1read/, with its seeds named. The repository's own reach table is
      not rewritten.
  T7. The FL3 shape of a row, one of: FAILS-FIRST (a test can be written that fails at
      HEAD on the row's finding and would pass after its fix: what it would assert is
      said in words, and the line at HEAD that makes it fail is quoted); PIN (the row's
      fix is itself one or more new tests that would pass at HEAD as written, so no test
      fails first); NO-TEST-SEEN (CC sees no test that could fail on the finding, and
      why). CC's judgement, said to be so. No test is written into the repository and
      none is run.
  T8. FL2's facts for a row, each from quoted lines: whether its fix or its test would
      open the live database, to read or to copy; would write under data/; would load a
      model; would run a migration on anything but a database it makes for itself; would
      send a request to PubMed, OpenAlex or any other outside service; would install,
      upgrade or pin a package.
  T9. A row's verdict, computed by a program from T3 to T8 as CC entered them: FITS (the
      finding STANDS; every fix file is TEST, a regenerated file of docs/inventory/, or
      is NAMED with no def of it REACHED; no fact of T8 is yes but a read or copy of the
      live database); NOT-STANDING (T3 is ALREADY-MET or CHANGED); OUTSIDE-NAMED (a fix
      file is NOT-NAMED, the file named); REACHED-LINE (a fix would change a working line
      of a REACHED def, the def named); FL2 (a fact of T8 other than a read or copy of
      the live database is yes, the fact named); FL9 (another row of its unit key is
      SLOW in the lane list, the row named); UNCLEAR (what the row asks cannot be
      placed, and why). Where more than one applies, all are given. The verdict
      describes; it moves no row, changes no class and decides no lane.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ay-OPEN final report, quoted, each on one line):
    "Commit: 8decf4bd2315b57369495422f09fa2459030d4f5, 14,268 insertions, pushed and level.";
    "Ledger: af49f8d9788b234bfdc0cd10273eb24ff05d8f8b, one row and none of another lane.";
    "r926.txt: sha256 edc350e13bf4f52c86f8dbbd8c037638052e19e3bee82868ff269dc604bada10, 3,706 B, 48 lines, equal to the architect's."
  READ (the architect's clone of origin main at 8decf4bd2315b57369495422f09fa2459030d4f5,
    updated at 23:40 UTC on 2026-12-26; to be re-read on the box, not trusted):
    R1. HEAD 8decf4bd2315b57369495422f09fa2459030d4f5, its parent
        e3a5a6214826f84a921ccde80f2ab8ed5b985615. The plan: sha256
        75f0f5daafdc4bf45470b12f075f9e0f360be89b70a5c86854f93bdcb7ed480c, 5415460 bytes,
        34107 lines, last line "The decision log in this file ends at R925.", last block
        323. In it 323 lines begin "**Block ", 280 begin
        "The decision log in this file ends at R", 38 begin "*Dated ", 6 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12ay_open/ holds
        twenty-six files and no r926.txt or r927.txt; there is no 12ay_C1READ/.
    R2. checklib.py db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319 and
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151.
        12ap_RELANE/lanes_12ap_relane.tsv
        e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12av_C1READ/12av_C1READ.md
        1c0b27a130a27386180377d49a66cb2061b43d8d7b8997cddfa33780c4872924;
        12ax_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f;
        12ax_close/collected_ids_12ax_close.txt
        3d88e076d8208ae0ba4538ea400e408248dad4112c9c02bc8794d5e2f469113b.
    R3. The architect's dry run of item 0 on a full copy of that clone, the brief file a
        stand-in, made once with the date 2026-12-26 and once with 2026-12-27: each
        ruling file written from Section 1's text hashed to Section 1's value; the
        appends printed "appended Block 324 (R926): +59" and
        "appended Block 325 (R927): +94", and --check-plan printed
        "Block 324 (R926): byte-identical True; generated 6706 B, plan 6706 B" and
        "Block 325 (R927): byte-identical True; generated 11284 B, plan 11284 B"; the
        plan then had 34260 lines and 5433450 bytes, the whole file with its line ends,
        and ended "The decision log in this file ends at R927."; its sha256, which holds
        the date, was 7c2ae912b8141619495dfaf1a09ef768f3528cb7fe831a4f35156ddd33e74f96
        with 2026-12-26 and
        2a51830b23e8c278865ab4642fed28f2d41f933c047e12fc29f61019276b64a7 with 2026-12-27;
        git diff --numstat read 153 and 0 for the plan. Every term of 1e was run on it
        through checklib.py at the hash of R2 and held: O1 on the four paths; O2; O4's
        append, 17990 B and 153 newlines; O5 on the six kinds, 323 to 325, 280 to 282,
        38 to 38, 6 to 6, 219 to 219 and 1 to 1; O3 over fifty-six files. O3 given the
        directory 12ay_open/ in place of its files did not hold, as 1e(iv) says. The
        four controls of 1e(vi) did not hold, as planted. NOT RUN as the box will run
        them: (v), run with a stand-in list of four needles over the appended bytes,
        both ruling files, this brief's text and the four paths, finding nothing; and
        (iii) for the brief file. The architect does not have the needle list or the
        brief file as pasted. Readings; the box's figures govern.
    R4. Read by the architect's own program, the lane list gives each of T1's six as
        Class 1, P3, OPEN and FAST, and every target of each as "not REACHED". B-F07 and
        E-METHODS share one unit key and are its only two rows, both FAST; B-F08 and
        INT-g2-1 share another and are its only two rows, both FAST; INT-j12-16 and
        INT-i12-72 are each the only row of its unit key. No plan row whose first cell
        is one of the six ids holds the closing mark. The plan's row for B-F07 reads
        "P3, with E-METHODS and C36"; that for INT-i12-72 reads "P3, with B-F06", and
        the lane list gives B-F06 as SLOW under another unit key; that for INT-g2-1
        holds
        "P3's Phase A first recovers the March query text read-only; the call is decided after (R547)."
        and that for B-F08 holds "Pin `pyalex`; refuse a result shorter than the advertised count."
        The architect did not run the reach program and read no engine file for this
        brief: what each fix would touch is the read's to measure.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 8decf4bd2315b57369495422f09fa2459030d4f5, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values.
    B2. claude-config, after a fetch: af49f8d9788b234bfdc0cd10273eb24ff05d8f8b is HEAD
        or an ancestor of it; no ledger row of this lane that it holds is removed or
        altered at HEAD or in the working file; this lane's lane lines stand, found by
        content (R663(b) read with R834(b)); and no other stop that R654(d) orders is
        met. Each commit after af49f8d is listed with its hash, its files, its lane and
        its class, a reading.
    B3. The files of R2 have R2's hashes.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R3's figures, each printed beside the box's.
    X2. The lane list and the plan give each of the six as R4 has it.
    X3. The reach program runs as its usage says and writes its table into scratch. A
        table that differs from 12ap_RELANE/reach_12ap_relane.tsv is expected, the tree
        having moved since; the count of lines that differ, and whether any verdict of
        a def this read names differs, are reported.

CONTRACT (steps, in order; evidence under ~/scratch/12ay-c1read/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; 12ay_C1READ/ and ~/scratch/12ay-c1read/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ay_open/r926.txt and 12ay_open/r927.txt, each from its pair of Section 1's
        marker lines, by program, one write each, hashed straight after (R738(b)) against
        Section 1's hashes; r926.txt is also set beside ~/scratch/12ay-open/r926.txt,
        byte-equal. A mismatch = STOP; no file is edited to reach a match (R739(b)).
    1b. ~/scratch/12ay-c1read/block324.json and block325.json, in the keys
        transcribe_ruling.py's docstring names. Both: transcribed = the commit's UTC date
        (TIMING); item "item 0 of the 12ay-C1READ brief"; made_by PI; made_date
        2026-12-26; session 12ay; sentence form model. Block 324: tag R926; followed
        "12ay-OPEN resume"; prev_ends R925. Block 325: tag R927; followed
        "12ay-C1READ brief"; prev_ends R926. And the values between the markers, each
        without the eight leading spaces, on one line; Block 324's report_short is equal
        to its report:
        ----- BEGIN 324 beside -----
        R927 (Block 325), r926.txt, r927.txt and the brief file it orders
        ----- END 324 beside -----
        ----- BEGIN 324 report -----
        the PI's words "I want to say yes and also ask cc to change the rule to allow it to correct with narrow scope" and the two 12ay-OPEN stop reports
        ----- END 324 report -----
        ----- BEGIN 325 beside -----
        R926 (Block 324), r926.txt, r927.txt and the brief file it orders
        ----- END 325 beside -----
        ----- BEGIN 325 report -----
        the PI's words "1 a 2 a" and the 12ay-OPEN final report (item 0 `e3a5a6214826f84a921ccde80f2ab8ed5b985615`; evidence `8decf4bd2315b57369495422f09fa2459030d4f5`)
        ----- END 325 report -----
        ----- BEGIN 325 report_short -----
        the PI's words "1 a 2 a" and the 12ay-OPEN final report (item 0 e3a5a62; evidence 8decf4b)
        ----- END 325 report_short -----
        Render each block to stdout and read its header as one sentence; then --append
        Block 324 and --check-plan it; then --append Block 325 and --check-plan it. A
        refusal = STOP, nothing committed, the plan as it then stands reported. What the
        appends and the checks print is quoted beside R3's.
    1c. 12ay_C1READ/brief_12ay_C1READ.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AY-C1READ line, one trailing newline, written once by program;
        sha256, bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1d. The helper's list of names (FORM, "Helpers") printed.
    1e. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends two blocks to the plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12ay_open/r926.txt; A
            12ay_open/r927.txt; A 12ay_C1READ/brief_12ay_C1READ.md. O2 over those four:
            nothing else, ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan,
            each kind given as a tuple: lines beginning "**Block " change by two; lines
            beginning "The decision log in this file ends at R" by two; lines beginning
            "*Dated " by none; lines beginning "*Dated line, no note (R869(c), SL2), " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the two new block lines are for 324 and
            R926 and for 325 and R927, in that order; the staged plan's last line is
            "The decision log in this file ends at R927."; each --check-plan prints
            "byte-identical True" and exits 0; the numstat for the plan is read into the
            evidence (R772(c)).
        (iii) By hand: r926.txt and r927.txt have Section 1's sha256s and the brief file
            1c's.
        (iv) O3, by files and never by a directory that gains a file (12ay_open/ gains
            two, and by directory O3 does not hold): the three rules files,
            12aa_SETUP/rules_glosses.json, every file docs/session-reports/tools/ holds
            at HEAD, and every file 12ay_open/, 12ap_RELANE/ and 12av_C1READ/ hold at
            HEAD, the lists taken from git ls-tree at HEAD, have HEAD's blob ids; ignored
            files not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r926.txt, r927.txt, the brief file, and the four paths as a path
            list. EXPECTED, to be measured: no hit, or hits whose whole tokens the record
            already holds. By hand, for a hit: the whole token that holds the needle,
            from one white space to the next, is sought as a fixed string in the files
            tracked at HEAD; a token the record already holds is a reading, reported
            with its needle's position in the list and not its text; one the record
            does not hold = STOP.
        (vi) Negative controls, on scratch copies and never on the repository: O1 given a
            fifth path does not hold; O4's append given HEAD's plan with one byte changed
            does not hold; O5 for "**Block " given a declared change of three does not
            hold; (v)'s read over the appended bytes with one needle's own text planted
            reports a hit. One that does not fail = UNPROVEN = STOP.
        The report lists the hand assertions of (ii), (iii) and (v) as hand-written.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message built from
        the staged set, modelled on 2e47ea18b75b89a49e3c18c01590f4328e9cfee2's (two
        rulings as two blocks, and the brief file). Push; level. Then the ledger row the
        hook wrote, in ~/claude-config: the staged names printed first,
        PROJECT_LEDGER.md alone staged, the message with its subject and trailers
        (R680(b)), other lanes' pending rows it carries counted and named in that
        message as the shared ledger names its lanes (R654(d)); push; level. A failure
        or a crash of the check = STOP, nothing committed (R705(d), R763(c)), unless
        R926(b)'s four conditions are all met, in which case its one correction and
        second run are made and reported; the files are left as they stand on disk and
        reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The rows (X2): for each of the six, from the lane list: class, package, state,
        lane, targets and unit key, and every other row with the same unit key, with its
        lane (FL9); from the plan: every row whose first cell is its id, whole, with its
        dated notes; from the evidence its plan text names: the finding's section, by its
        heading. For each row the plan sets it "with" (C36 and B-F06 among them): that
        row's state, class, package and lane as the plan and the lane list give them,
        and whether a fix of the candidate would change a file or a def that row's
        targets name.
    2b. The places (T2), each quoted at HEAD, and whether the finding stands (T3).
    2c. The fix files (T4), the files the row names (T5) and the reach (T6, X3).
    2d. The FL3 shape (T7) and FL2's facts (T8), then the verdict (T9).
    2e. Four things beside the above, each from quoted lines, none decided.
        For INT-g2-1 and B-F08, the OpenAlex pair: which version of pyalex the virtual
        environment holds, read from its installed metadata and not by importing or
        installing anything; where the repository declares that dependency and whether
        it is pinned there; what the installed paginator does with its n_max default
        and with a failed page, read from the installed source and quoted; and whether
        each row's fix needs the declaration changed, a file T4 then lists. What R547
        asks of P3's Phase A, the March query text, is looked for read-only: where the
        query text of the stored search is recorded, in the repository or in the live
        database opened read-only, with no row's content printed beyond the query
        itself; if it is not found, that is said. No request is sent to OpenAlex.
        For INT-j12-16 and INT-i12-72, each entered at Class 1 with a condition: the
        condition as its row states it, set beside the code at HEAD that decides
        whether it can be met, quoted; CC's reading of whether the trigger is
        established, said to be CC's. The class is not changed.
        For B-F07 and E-METHODS, one unit: every finding the two rows' texts and notes
        hold, numbered, each with its place; which of them a test of the generated
        methods text can fail on first; and which rest on a cloud arm being enabled,
        which R71 keeps off.
        For INT-i12-72: whether scripts/run_pipeline.py's _stage_search, or any def a
        fix would change in that file, is REACHED in the table of T6, with its seeds;
        and whether Run 7's command of record, which skips to extraction, calls it.
    2f. What the package's suite run (FL5) will stand on, a reading: for each TEST fix
        file that exists at HEAD, the number of ids
        12ax_close/collected_ids_12ax_close.txt holds for it; whether the fix would add,
        rename or remove ids, CC's judgement; and a grep of tests/ for each ENGINE fix
        file's changed defs patched by name, and for each fix file's name read as text
        or pinned by hash, each hit quoted.
    2g. What the package's program check (FL4) will stand on, measured now and changed by
        nothing: the pin tuples by 12l_U04/pin_tuples.py with both arguments, byte-equal
        to 12ax_close/pin_tuples_close.json or not; and the engine tree against
        d585949b250448786b7dd88a8dd2f19659a9a6c2 on the five engine paths (engine,
        tests, scripts, analysis, review_specs).

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12ay_C1READ/:
    12ay_C1READ.md; rows_12ay_c1read.tsv, one line per place and one per fix file (row
    id, unit key, file, line number, the line, kind, named or not, reached or not and by
    which seeds, whether the finding stands, FL3 shape, FL2's facts, verdict); and every
    program that computed a figure. The read-out's sections: (1) the blocking answers
    first: rows by verdict and by FL3 shape, each row on one line with its fix files and
    which of them it names; (2) each row in turn: its text, its places, whether it
    stands, its fix files, the test it would need in words, FL2's facts; (3) 2e; (4) 2f;
    (5) 2g; (6) method; (7) findings: any row found mis-described, already met, or
    holding a place its lane-list targets did not see, listed and not acted on; (8) what
    could not be established without running a test or sending a request. It recommends
    nothing as decided. Before the commit every file to be staged is read by O8, the
    whole-components rule, with B4's needle list and no other needle; a hit whose whole
    token the record does not hold = that file is not staged and the commit waits for a
    ruling; negative control, the same read over a scratch copy of the read-out with one
    needle's own text planted must report a hit, else UNPROVEN = STOP. The step-3 check,
    from the library: O1, the staged set is exactly the files this step names, every one
    as A; O2; O3 by files, every file under engine/, tests/, scripts/, analysis/ and
    review_specs/ that holds a place or is a fix file at HEAD has HEAD's blob id; one
    negative control, O1 given one path more does not hold. <check> && <commit>, one
    line, after one dry run; docs(session-reports) scope (R751(e)); the message modelled
    on b8feecda8049ed0a87d80ba8a279b4ba2acc3f90's. Push; level. The fingerprint compared
    once after the push, by .venv/bin/python -m engine.tools.db_fingerprint
    data/surgical_autonomy/review.db --compare with the record
    docs/session-reports/migration-02/review_db_fingerprint_20260929T172123Z.json,
    IDENTICAL. The ledger row as at 1f.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: one commit that passed 1e in one chain, its four controls having failed as
      planted; both ruling files at the architect's hashes; both blocks byte-identical
      by --check-plan; pushed, level; the ledger row.
  G3. Step 2: every one of the six rows has its places, whether it stands, its fix files
      with a kind from the program and named or not, an FL3 shape, FL2's facts and a
      verdict; 2e's four answers are given or said to be not established.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths changed; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any fix, edit, test or branch; any pytest run and any reproducer run; any
  request to PubMed, OpenAlex or another outside service; any install, upgrade or pin;
  any row marked, closed, moved, re-laned, re-classed or noted; any ruling or
  recommendation on the package or on a row's lane; the package brief; any gate; any
  edit to a tool, to the lane list or to the reach program; any id, gloss or
  regeneration of the rules file, R926(b)'s adoption included; any plan line but item
  0's; anything created, moved or removed under data/; deleting or moving anything
  under ~/scratch; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ay-c1read/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)); a helper
  that is not the check is R926(b)'s case where its four conditions hold. A program that
  decides a kind, a named file or a reach reads files as text and syntax trees only;
  nothing under engine/, scripts/, analysis/ or tests/ is imported or executed by this
  read but 12l_U04/pin_tuples.py's own imports at 2g. The live database is opened
  read-only, for 2e's one look and for the fingerprint, and by nothing else. A count
  arrived at by eye is said to be so. No unit, worktree or project of another lane is
  named in any file this brief commits or in the report. T2 to T9 are this read's only.

FINAL REPORT FORMAT: plain sentences first: for each of the six rows, in one line,
  whether its finding stands, what its fix touches and whether that stays inside the
  files it names, whether a test can fail first, and anything that would keep it out of
  a fast package. Then step 0's items as held or not, with the claude-config chain; item
  0: each ruling file's and the brief file's sha256, bytes and lines, the two rendered
  headers, what the appends and the checks printed, R3's figures beside the box's, the
  helper's list of names, the check's result lines, its hand assertions named and its
  four controls, the commit, its staged names and its ledger commit; then the
  read-out's sections (1) to (8) in short, each figure quoted from its output; the O8
  read, its hits and its control; the step-3 commit, its staged names and its ledger
  commit; the fingerprint line. Then each use of R926(b), if any, with its four
  conditions each as met, its diff and both runs; for each chain that had to halt,
  whether it was joined with && or run as a script file; findings and CC's own
  departures, numbered, anything in R1 to R4 or X1 to X3 the box contradicts among
  them. Then STOP.

CONTRADICTION HANDLING: B1 to B4 false = STOP before item 0. A 1a mismatch, a refused
  render or append, or a failing, crashing or unproven check = STOP before its commit,
  R926(b)'s case apart. An O8 hit the record does not hold = that file is not staged and
  the report says so. An expectation mismatch (X1 to X3), a row that is not OPEN, a
  finding that does not stand, a state of claude-config that FORM reads as another
  lane's, and a read that is not possible are reported and the run continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the package or any other brief. Await the next
  brief or ruling in this session.
  STOP-12AY-C1READ

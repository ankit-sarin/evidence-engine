CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R921; not in the decision log)
================================================================================

R921 accepts the 12ax-U2 stop report, rules on its gate and reverses R920(c) in one part.
It is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 319.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r921.txt. The lines between them, exclusive of
those two, are the byte content of r921.txt. Write the file by program from those lines
exactly: same characters, same line breaks, one trailing newline. Never retype it. The
architect's independent hash (R684(e)): r921.txt: sha256
00a6403844d80f55467bce4dc4ca13c871606f7cc440a7e88c52af6414e46beb, 8599 bytes with its
line ends, 104 lines, one trailing newline. The ruling holds four marker lines of its
own, inside R921(b) and R921(c), each beginning with two spaces and five hyphens, and no
backtick; they are lines of the file, and neither of this section's two marker lines is
one of them.

===== BEGIN r921.txt =====
RULING [evidence-engine 12ax-R921] — the 12ax-U2 stop report accepted and its stop
  upheld; the PI's two rulings: the U2 gate, 1222.87 s, stands as a valid pass and
  enters the series confounded, with no re-run; and R920(c) is reversed in one part,
  verify_downloads clearing no confirmation until one can be bound to a file; U2 is
  pushed as gated and its evidence committed; a second error of the architect's
STATUS: PI ruling, 2026-12-25 UTC, session 12ax, on architect recommendation, on the PI's
  words "As recommended" and the 12ax-U2 stop report (item 0
  fd8ee074407c0446974bc71923ae6d9f7ff4fc77; engine commit, not pushed,
  3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609). Transcribe at item 0 of 12ax-U2FIN by
  transcribe_ruling.py, in the block after R920's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ax-U2 stop report, quoted; wrapped lines joined):
    "The engine commit 3d0bbda is made but not pushed, and there is no evidence commit.";
    "Engine commit: 3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609";
    "Tests at the commit: 13, 42, 12 and 9 passed. Inventory in sync.";
    "Ids: 13 only in the gate, all U2's; none missing.";
    "Wall time: 1222.87 s, inside 1041–1271 s.";
    "Counts: 3873 + 13 = 3886, 3856 + 13 = 3869, 3855 + 13 = 3868.";
    "No model load: 0 load or runner lines in the window.";
    "Other requests in the window: 140 POST /api/show, 13 GET /api/tags, 1 GET /api/ps, 1 HEAD /.";
    "Seven test runs of other lanes did, each naming files (1, 20 or 21). Together they ran 609 s, the longest 214 s, covering 249 s of the gate.";
    "71 units of other lanes began and ended inside the window, 326.9 s summed, also over 60 s.";
    "The launch was not made at the hold's bound.";
    "J was not present.";
    "Reach (E4): "no" for every def of the file, under all three seeds.";
    and, from its table of the stop: four POST /api/chat requests, each status 200 from
    127.0.0.1, logged at 00:43:22, 00:43:30, 00:43:35 and 00:43:46 UTC, taking 3.90,
    7.09, 4.39 and 9.70 s; the gate launched at 00:37:53 and exited at 00:58:16.
  READ (the architect's clone at origin main fd8ee074407c0446974bc71923ae6d9f7ff4fc77): its
    parent 6829a1bd4c18b94de959b85557febc8de346e780; the plan's sha256
    a6b4a2e96eb31325dfcb17d9c088e940bb73847c0b29d3a935d365a4e8d7f68b, last line
    "The decision log in this file ends at R920."; 12ax_U2/brief_12ax_U2.md
    byte-identical to the architect's copy, sha256
    afeb16246b65349995ae46176686d518313c933d15ebf0468c05480afe30da32; no file under
    engine/, tests/, scripts/, analysis/ or review_specs/ there names the model that
    the report says was resident before and after the gate; and R696(b), R864(a) and
    R909(b), each read whole.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry, each put with its recommendation.
  INFERRED — expectation (the architect has not read the engine commit, which is not
    pushed): what the report says of its diff and its defs.

R921(a) — The 12ax-U2 stop report is accepted and its stop upheld: a generate in a
  gate's window is the stop (R696(b)), and four reached Ollama in this one. What
  stands as committed: item 0 fd8ee07 (Block 318; r920.txt; the brief file), ledger
  2d6be88. What stands on the box, not pushed: the engine commit 3d0bbda (U2: the
  def verify_downloads changed, one def added, thirteen tests in a new file, the
  inventory regenerated). The report's four departures are accepted: one test added,
  for a file that cannot be hashed, with a second case of K9 and three rows in K4;
  two further test runs; a helper that failed in item 0's first script before the
  plan was touched, mended and run on; and the first launch script halted at the
  hold as written. Its finding 3, the heading of the report's section for papers
  that could not be compared, stands as built.
R921(b) — The gate: the PI's ruling, in his words quoted in STATUS, on decision 1 as put,
  each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. It stands as a valid pass and enters the series as confounded, with no re-run (recommended).** A confounded gate still proves correctness; only its time is set aside. You ruled the same way on the same kind of traffic in R909(b). The band for the next session is then unchanged by it.
  - **B. Re-run on the same commit.** This costs about 20 minutes, and the other lane is still using that model, so the same could happen again. It adds nothing on correctness.
  ----- END decision 1 as put -----
  In it "you" is the PI. What is ruled: option A. The 12ax-U2 gate, 1222.87 s, is a
  standard gate on the engine commit 3d0bbda, 3869 tests selected, green at 3868
  passed, 1 xfailed and 17 deselected, every id of
  12aw_close/collected_ids_12aw_close.txt collected and thirteen more, all this
  unit's; it is U2's gate and is not run again. The four generate requests are
  recorded as another lane's: no model was loaded in the window, a model of another
  lane was resident before and after it, and this repository names that model
  nowhere under its five engine paths. The gate enters this host state's series, its
  twenty-sixth member, confounded: beside it ran those four requests, seven test
  runs of other lanes of 609 s together, and seventy-one service units of other
  lanes of 326.9 s together. The series has twenty-six members, eleven confounded.
  The band in force is not moved by it. From here the gate of record for counts and
  ids is 12ax_U2/gate_12ax_u2/: collected 3886, selected 3869, 3868 passed, 1
  xfailed, 17 deselected. The durations a gate is set against stay
  12ax_open/gate_12ax_open/durations_12ax_open.txt (R892(c)), which lack this
  unit's thirteen tests.
R921(c) — R920(c) reversed in one part: the PI's ruling, in the same words, on decision 2
  as put, each on one line:
  ----- BEGIN decision 2 as put -----
  - **A. Report, do not clear, until the confirmation can be bound to a file (recommended).** A short follow-up unit (U2B) removes the clearing and keeps everything else. A replaced PDF on a confirmed paper is listed on every run as "confirmed on a file that has since been replaced". The clearing returns with the hash column at migration 023, where it can happen once and correctly. Finding F5 stays open on the row, but it is no longer silent. The cost is one more unit and gate, about 45 minutes. Until P6 the quality check does not re-check a replaced file by itself.
  - **B. Land it as built.** The first clearing is right. But a person's re-confirmation is undone on every later run, and they must confirm again each time. Each clearing is reported.
  - **C. Clear once, by comparing the file's modification time with the last run's time.** This needs no column, but a copied file can keep an old time, and then the replacement is missed. I do not recommend it.
  ----- END decision 2 as put -----
  In it "I" is the architect. What is ruled: option A. The report's finding 1 is
  true of the contract R920(c) made: verify_downloads writes no hash, so a paper it
  has cleared is seen as replaced again on every later run until its new file is
  parsed, and a person's new confirmation is cleared each time. That is the
  architect's error: option A of D4 was recommended to the PI without it. From here
  verify_downloads clears no field of a paper. A replaced paper at HUMAN_CONFIRMED or
  AI_CHECKED is listed on every run, its status left as it is. R920(b) stands whole,
  and so does the rest of R920(c): what a stored hash is, the listing of a paper
  that has none, and the column for migration 023, with which the clearing returns.
  Finding F5 of INT-j12-8 stays open. The change is U2B's, a unit of its own with
  its own gate, by a brief the architect writes after reading the pushed engine
  commit; in U2B the hash is also made inside verify_downloads.py, so that the
  acquisition code does not load the parser module (the report's finding 2; the
  architect's call, said to be so). U2 is pushed as it was gated. No brief runs
  verify_downloads on the live review.
R921(d) — The brief below finishes U2's step 4 under this ruling: the engine commit
  pushed, this ruling transcribed, the evidence committed. It builds nothing. Its
  report, if clean, is accepted by SL2's dated line at U2B's item 0.
R921(e) — The count for session 12ax so far: one stop, upheld; two errors of the
  architect's (R919(c) and (c) above); two gates, one with nothing beside it and one
  confounded; four rulings of the PI's, on seven decisions.
===== END r921.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ax-U2FIN] — U2's step 4, finished under R921: the engine commit
  3d0bbda pushed as gated; item 0 (R921 as Block 319; r921.txt; this brief committed as
  pasted); the unit's evidence committed. Nothing is built, no test is run and no gate
  is launched. STOP for the architect.
PURPOSE: The 12ax-U2 brief stopped at its step 3 on four generate requests in the gate's
  window. R921(b) rules that the gate stands, so what that brief's step 4 ordered is
  done here, with three files added to the evidence. Operational: two pushes of commits
  already made or made here, two docs commits, the ledger rows. No engine, test, script
  or tool edit; no pytest run; no gate; no model call; no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ax-OPEN, 12ax-U2READ and 12ax-U2, continuing. If this
  block as pasted does not end with the line STOP-12AX-U2FIN, it arrived cut off: write
  nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: origin main (the engine commit 3d0bbda pushed, then two docs commits);
  docs/plan/ENGINE_REFACTOR_PLAN.md (Block 319 appended by the tool; nothing else);
  12ax_U2/ (r921.txt and brief_12ax_U2FIN.md at item 0; the unit's evidence at step 3;
  brief_12ax_U2.md, already there, is not changed); ~/scratch/12ax-u2/ (the unit's
  scratch, written to again); the claude-config ledger (one commit per evidence-engine
  commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every tool; every file under engine/, tests/,
  scripts/, analysis/, review_specs/, docs/inventory/ and data/ (the engine commit is
  pushed as it is: not amended, not rebased, not followed by an edit); every earlier
  evidence directory's files; the gate's nineteen files in scratch (copied, never
  edited); ~/scratch/12ar-ctrl/ (read, never edited); the held files (not opened);
  every process of another lane; ollama.service (read only, its journal; no model
  call). Both provider key names are set in the session's shell: no value is read, and
  every check and program of this brief is run with both removed from its environment
  (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)).
  Forms, each a committed file, governed by this brief where they differ: for item 0,
  12ax_U2READ/brief_12ax_U2READ.md's step 1; for the evidence commit and its hold-out
  reads, 12ax_U2/brief_12ax_U2.md's step 4 and 12ax_open/brief_12ax_OPEN.md's 4a; for
  the unit's evidence files, 12aw_U1B/'s. A chain in which a later command must not run
  after a failed one is joined with && throughout or is one script file under its own
  bash (R913(c)).

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  18:23 America/Los_Angeles (UTC-08:00), which is 02:23 UTC on Friday 2026-12-25; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP,
  write nothing. Inside a window, and in the 15 minutes before one opens, no commit or
  push is made and nothing is written in the repository's working tree. Every date and
  opening is read from date -u. The block's transcribed date is the item-0 commit's
  UTC date; its made date is the ruling's own, 2026-12-25. The report gives the clock
  at step 0 and at the last commit.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ax-U2 stop report, as R921 quotes it in Section 1):
    "The engine commit 3d0bbda is made but not pushed, and there is no evidence commit.";
    "Engine commit: 3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609";
    "Wall time: 1222.87 s, inside 1041–1271 s."
  READ (the architect's clone of origin main at fd8ee074407c0446974bc71923ae6d9f7ff4fc77,
    which does not hold the engine commit):
    R1. The plan: sha256 a6b4a2e96eb31325dfcb17d9c088e940bb73847c0b29d3a935d365a4e8d7f68b,
        5299504 bytes, 33352 lines, last line "The decision log in this file ends at R920.",
        last block 318. In it 318 lines begin "**Block " and 275 begin
        "The decision log in this file ends at R". 12ax_U2/ holds one file,
        brief_12ax_U2.md.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-25:
        r921.txt written from Section 1's text hashed to Section 1's value; the append
        printed "appended Block 319 (R921): +115" and --check-plan
        "Block 319 (R921): byte-identical True; generated 14886 B, plan 14886 B"; the plan
        then had 33467 lines and 5314390 bytes, the whole file with its line ends, sha256
        a49b1b3817b27aa346c7677fc1cf029bc1bf27a5eed118d6123463e99511e7ec (it holds the
        date), and ended "The decision log in this file ends at R921."; git diff --numstat
        read 115 and 0. Every term of step 2's check was run on it through checklib.py
        at the pinned bytes and held: O1 on the three paths; O2; O4's append, 14886 B
        and 115 newlines; O5 on the six kinds, 318 to 319, 275 to 276 and the other
        four unchanged; O3 over twenty-three files, and O3 given the directory 12ax_U2/
        did not hold; the four controls did not hold, as planted. The dry run's tree
        lacks the engine commit, which by the report changes no file these terms read.
        NOT RUN as the box will run it: the needle read, run with a stand-in list.
        Readings.
  INFERRED — BLOCKING (verify at step 0; false = STOP, nothing pushed):
    B1. evidence-engine: HEAD is 3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609, its parent
        fd8ee074407c0446974bc71923ae6d9f7ff4fc77, each proved by git cat-file -e
        (R783(d)); after a fetch origin main is at fd8ee074407c0446974bc71923ae6d9f7ff4fc77,
        so the branch is ahead by one and behind by none; the tree is clean; one
        worktree; the plan at R1's values.
    B2. The gate ran on that commit: the gate's own tree_at_launch.txt in
        ~/scratch/12ax-u2/gate_12ax_u2/ names 3d0bbda as the HEAD it launched on, its
        gate_rc.txt holds 0, and its nineteen files are there. No file under the five
        engine paths (engine, tests, scripts, analysis, review_specs) or docs/inventory/
        differs between 3d0bbda and the working tree.
    B3. claude-config: level with its origin after a fetch;
        2d6be88e9a387c53643f690be3cbc53a009cea1e HEAD or an ancestor of it, each later
        commit classed; its working tree holds the pending ledger row of 3d0bbda, not
        committed, and beside it only pending rows of other lanes (R862(a)).
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present with at
        least one line; no gate-* unit is loaded.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's figures, each printed beside the box's.
    E2. The inventory is in sync and the fingerprint IDENTICAL at step 0.
    E3. The measurements for the beside file's last three sections, and the output of
        the run that showed the report's finding 1, are still in ~/scratch/12ax-u2/.
    E4. No file is held out at step 3.

CONTRACT (steps, in order):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; inventory --check and the fingerprint (E2).

  STEP 1 — U2 pushed as gated (R921(b), (c)). git push of the one commit 3d0bbda; level;
    origin main read back at 3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609. Then its ledger
    row, in ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone
    staged, the message with its subject and trailers (R680(b)), other lanes' pending
    rows it carries counted and named in that message as the shared ledger names its
    lanes (R654(d)); push; level. This ruling is acted on here before item 0
    transcribes it, so that each evidence-engine commit has a ledger commit of its
    own.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit), in the form of
    12ax_U2READ/brief_12ax_U2READ.md's step 1, 1a to 1e, with these values in place of
    its own: the ruling file 12ax_U2/r921.txt, from Section 1; Block 319, tag R921,
    prev_ends R920, item "item 0 of the 12ax-U2FIN brief", made_date 2026-12-25, session
    12ax, sentence form model, followed "12ax-U2FIN brief", its metadata file
    ~/scratch/12ax-u2/block319.json; the brief file 12ax_U2/brief_12ax_U2FIN.md, through
    the STOP-12AX-U2FIN line; the staged set exactly three, M the plan, A
    12ax_U2/r921.txt, A 12ax_U2/brief_12ax_U2FIN.md; O5's two changing kinds from 318
    and 275, each by one, the last line "The decision log in this file ends at R921.";
    O3 by files over the three rules files, the tools, 12aa_SETUP/rules_glosses.json and
    every file 12ax_U2/ and 12ax_U2READ/ hold at HEAD (12ax_U2/ gains two, and by
    directory O3 does not hold); the same four negative controls; the commit message
    modelled on fd8ee074407c0446974bc71923ae6d9f7ff4fc77's. No dated line is added.
    The three values between the markers, each without the four leading spaces, on one
    line:
    ----- BEGIN 319 beside -----
    r921.txt and the brief file it orders
    ----- END 319 beside -----
    ----- BEGIN 319 report -----
    the PI's words "As recommended" and the 12ax-U2 stop report (item 0 `fd8ee074407c0446974bc71923ae6d9f7ff4fc77`; engine commit, not pushed, `3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609`)
    ----- END 319 report -----
    ----- BEGIN 319 report_short -----
    the PI's words "As recommended" and the 12ax-U2 stop report (item 0 fd8ee07; engine commit 3d0bbda)
    ----- END 319 report_short -----
    A hash mismatch, a refused render or append, or a check that fails, crashes or has
    an unproven control = STOP, nothing committed; step 1 stands.

  STEP 3 — The evidence commit (one evidence-engine commit, one ledger commit). In
    12ax_U2/, as 12ax_U2/brief_12ax_U2.md's step 4 names them: the parent run; the
    census; the pin statement; the reach read; the gate's nineteen files in
    gate_12ax_u2/; gate_launcher_stdout.txt; hold_snapshot.txt, with the snapshot of
    the hold that was needed and the one after it; beside_12ax_u2.txt; and 12ax_U2.md,
    the unit's read-out. With these, which that brief did not name:
    3a. beside_12ax_u2.txt is completed before it is copied: its last three sections
        (other lanes' test runs and encodes; services that did not both begin and end
        inside the window; the run time of other lanes' units) are written from the
        measurements already taken and held in scratch. Nothing is measured anew; a
        figure that cannot be recovered from scratch is said to be missing, not made
        again. The file names no unit, worktree or project of another lane.
    3b. ollama_window_12ax_u2.txt, a new file, from the Ollama journal between the
        gate's launch and exit: the requests counted by method and endpoint; for each
        POST /api/chat its time, status, duration and client address as the journal
        has them; the count of load and runner lines; and the models resident before
        the launch and after the exit as the gate's own two reads have them. No
        caller is named that the journal does not name.
    3c. finding1_12ax_u2.txt, a new file: the output of the run on a throwaway database
        that showed the stop report's finding 1, as it lies in scratch (E3), with the
        command that made it; or, if it is not there, a line saying so. It is not
        run again.
    3d. 12ax_U2.md, in the form of 12aw_U1B/12aw_U1B.md: C1 to C9 each beside the lines
        of 3d0bbda that meet it and the case that tests it; the stop, with 3b's file
        named; the stop report's three findings; and, each in one sentence and marked
        as ruled after the build, that the gate stands and enters the series
        confounded (R921(b)) and that the clearing C4 orders is reversed and is
        removed by a later unit (R921(c)).
    Before any copy, the two hold-out reads of 12ax_open/brief_12ax_OPEN.md's 4a over
    every file this step would stage, with ~/scratch/12ax-u2 as the scratch root and
    that step's four controls. A file held out stays in scratch, unedited, and is
    reported by name, sha256, bytes and lines. The step-3 check from the library: O1,
    the staged set exactly the files named less the held-out ones, every one as A;
    O2; O3 by files, every file under engine/, tests/, scripts/, analysis/,
    review_specs/ and docs/inventory/ has 3d0bbda's blob id; one negative control.
    <check> && <commit>, one line, after one dry run; docs(session-reports) scope
    (R751(e)); the message modelled on 210e98128e46262e94a7351c38cc22c6d9e6ac02's,
    saying that the gate was stopped on and ruled to stand. Push; level; the
    fingerprint compared, IDENTICAL; the ledger row as at step 1.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: origin main at 3d0bbda, level; its ledger row committed and pushed.
  G3. Step 2: one commit that passed its check in one chain, its four controls having
      failed as planted; r921.txt at the architect's hash; pushed, level; the ledger row.
  G4. Step 3: both hold-out reads' controls behaved; the staged set as named; no file
      under the five engine paths or docs/inventory/ differs from 3d0bbda's; pushed,
      level, fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: any edit to engine/, tests/ or any other code; U2B and every other unit; a
  second run of the gate, and any pytest run; any new measurement of what ran beside
  the gate; any row marked, closed or noted; the expected-nightly file for the new
  engine tree, which is the closeout's; any ruling; any edit to a tool; any rules-file
  change; any plan line but item 0's; running verify_downloads anywhere but in the
  tests already run; deleting or moving anything under ~/scratch; killing or
  signalling any process; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ax-u2/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)). A count arrived at by eye is said to be so; a computed one is quoted from its
  output. A proof that files are unchanged never uses git status on a path git ignores.
  This repository's files and the report name no unit, worktree or project of another
  lane; the shared ledger names its lanes by design. TIMING's bounds and step 3's
  three added files are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clock at step 0 and at the last commit. Then (0) B1 to B4 each
  as held or not, the claude-config chain from 2d6be88, E2's two lines. (1) the push:
  origin main's hash read back; the ledger commit, its staged names and rows. (2) item
  0: the rendered header; r921.txt's and the brief file's sha256, bytes and lines; what
  the append and --check-plan printed; R2's figures each beside the box's; the check's
  result lines, the needle read's count of hits, the hand assertions named, the four
  controls' lines; the commit, its staged names, its ledger commit. (3) the evidence
  commit: 3a's three sections whole, with any figure said to be missing; 3b's file
  whole; whether 3c's output was there; each hold-out read's control lines and counts,
  each held-out file; the staged set; the commit and its ledger commit; the last
  fingerprint line. Then findings and CC's own departures, numbered, each with its
  quoted line. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before step 1, nothing
  pushed. A hash mismatch, a refused render or append, or a check that fails, crashes
  or has an unproven control = STOP before that commit; what was pushed stands. An
  expectation mismatch (E1 to E4), a file held out, and a pre-existing finding outside
  these steps are reported and the run continues. A spec premise that does not survive
  contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U2B or any other brief. Await the next brief or
  ruling in this session.
  STOP-12AX-U2FIN

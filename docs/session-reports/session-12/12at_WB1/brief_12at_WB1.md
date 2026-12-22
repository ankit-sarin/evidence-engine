CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R896; not in the decision log)
================================================================================

R896, the 12as wrap ruling, is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 294. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r896.txt. The
lines between them, exclusive of those two, are the byte content of r896.txt. Write the
file by program from those lines exactly, one trailing newline; never retype it. The
architect's independent hash (R684(e)): sha256
9d126013f8f6ff668e9a68c6c37bd77028fb16e80036d2eab3fca9d2d23fa432, 6833 bytes, 87 lines.
The block pasted at the 12as wrap carried a "CLAUDE CODE" header line above the ruling;
it is not part of r896.txt.

===== BEGIN r896.txt =====
RULING [evidence-engine 12as-R896] — wrap ruling: closeout accepted; the band for 12at
  recorded, 1014–1238 s, as the closeout computed it under R864(a); no stop in the
  closeout; the architect's calls in the closeout brief and CC's departures accepted; two
  more errors of the architect's counted; lane line approved on its checks and applied;
  close now
STATUS: PI ruling, 2026-12-22 UTC, session 12as, on architect recommendation, on the PI's
  words "Close 12as first, then run the package later today" and the 12as-CLOSE final
  report (item 0 43ef614cb3509462af24a07293d5fbce7dad9ee6; closeout
  b5464539de62c4df69424198ada719dc87df91ed). Transcribe at the next item 0 by
  transcribe_ruling.py, in the block after R895's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12as-CLOSE final report, quoted; wrapped lines joined):
    "Item 0: commit 43ef614cb3509462af24a07293d5fbce7dad9ee6, ledger 41f22f2.";
    "It exited 0 with 11 lines: DIFF 0, EXCUSED 0, READING 10."; "Nothing stopped.";
    "inward 1014–1238 s"; "The series is sixteen, seven confounded";
    "SUMMARY checks run 17; differences 0; excused 0; readings changed 0; exit 0";
    "Closeout commit: b5464539de62c4df69424198ada719dc87df91ed (parent 43ef614).";
    "Ledger: 569f9f6."; "The four controls failed as planted.";
    "2a06a7e1ea1d364c629990fc903afe852564ed8a5d3656023b1ad757df295ab3, 11,409 B, 10 lines".
  READ (the architect's clone at origin main b5464539de62c4df69424198ada719dc87df91ed):
    the two commits in a straight chain on 9f2af87; 12as_CLOSE/brief_12as_CLOSE.md and
    12as_open/r895.txt byte-identical to the architect's copies; the plan's sha256
    5a748a31e7ac8beaa47e612a0f8799ef105e64a9fe98c67af7f068290007dcf5, 4791521 bytes, 30000
    lines, last line "The decision log in this file ends at R895."; 12as_close/ holding
    twenty-five files and no lane-line file; its band_computation.txt reading
    "inward 1014–1238 s — matched: True"; the plan's line
    "Expected values at session-12at open, as at this closeout (2026-12-22):" and, under
    "12at's first items, in this order:", the wording batch and then FL7's attended step.
  READ (the PI's messages of this architect session): his words quoted in STATUS.
  INFERRED — BLOCKING (verified before R896(d) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (d)'s
    checks. The architect has not read the file or its lines; it lies in scratch.

R896(a) — The 12as-CLOSE closeout is accepted as committed: item 0 43ef614 (Block 293;
  r895.txt; the brief file), ledger 41f22f2; the closeout b546453 (the closure and the
  12at expected-values block; 12as_close/'s twenty-five files; the band computation; the
  script's run of record, exit 0 and no difference; the rehearsal, exit 0), ledger
  569f9f6. X1 to X5 held but for the two readings of (c). It is the second closeout made
  by sl1_check.py (R885(c)), and it made no recount (R883(b), clause 7).
R896(b) — The band for session 12at is recorded: 1014–1238 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1125.581 s, of the last four standard gates on this host
  state that entered the series with nothing beside them, 1114.38 (R859(c)), 1114.82
  (R861(b)), 1142.38 (R863(c)) and 1130.74 s (R876(a)), rounded inward. The series has
  sixteen members, seven confounded, 1207.10 among them (R893(b)). This ruling records
  the band and does not choose it.
R896(c) — The architect's calls in the closeout brief, made without a ruling, are
  accepted: the closeout written by its form, 12ar_CLOSE/brief_12ar_CLOSE.md, with its
  deltas; the rehearsal ordered again, that closeout's only; no durations file, the
  reference staying 12ap_close/durations_12ap_u42.txt (R892(c));
  ~/scratch/12as-gateread/process_detail.txt listed beside the held files (R893(c)).
  CC's findings are readings and its departures are accepted. On finding 3: the first
  insertion cut the plan short, nothing had been staged, and the plan was put back to
  HEAD's bytes and proved equal before the second; accepted as reported, and no check had
  failed. Two errors of the architect's are added to R895(d)'s three, making five for
  session 12as: the closeout brief's R3 said the "Named by" lines would append ids of R892
  or R895 only, from a view of its dry run that cut the lines short, where R864(a)'s
  line also appends R893's (finding 1); and the 12as-OPEN brief did not order the
  script's run made with both provider key names removed, as the form of every script
  run has it (finding 4). The script sends nothing to a provider, and that run stands.
  Finding 2 is a reading: X2's second mean was worked from two-place figures. The stops
  of session 12as stay two.
R896(d) — The lane line (~/scratch/12as-close/lane_line_12as.txt) is approved as drafted,
  on these checks, each run on the file and printed: its sha256 is
  2a06a7e1ea1d364c629990fc903afe852564ed8a5d3656023b1ad757df295ab3; it has ten lines, five
  that begin with the ASCII hyphen and five that begin "+"; its five hyphen lines, each
  without that first character, equal this lane's five lane lines in
  ~/claude-config/primer.md, found by content as one run, present once (R834(b)); its "+"
  lines hold each of b546453, R895, 12at and "226"; the file is printed whole. Any check
  false = STOP before anything is applied, and report what stands. Otherwise apply it as
  R892(e) applied its own: the five lane lines replaced by the five "+" lines, each
  without its first character, in primer.md, applied from the file; primer.md committed
  with any uncommitted hook row, the staged names printed first; push; level. The clock
  is read by date -u first; inside the day's window (R812(a)), or within 15 minutes of
  its opening, hold and say so.
R896(e) — The next session, 12at, runs the wording batch, the first fast package, the
  eighteen rows of R895(b), from a brief of its own. That brief's item 0 writes this
  ruling as the next block (Block 294) and copies the applied lane-line file into
  12as_close/ with r896.txt beside it; this ruling changes no rules file. claude-config is
  checked there at the commit the wrap leaves, level and clean but for other lanes'
  pending ledger rows, the lane lines found by content.
R896(f) — Session 12as closes now. After R896(d) has landed, run /wrap; this ruling
  authorizes /wrap's own commits and pushes and nothing else. The project primer and the
  global primer record the session as the lane line states it. Lane status: closed clean;
  next, the wording batch in session 12at. Report the lane-line checks, the lane-line
  commit's full hash and its parent's, the lane-line file's sha256 and bytes, the wrap's
  verdict, and the archive command to be run after /exit.
===== END r896.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12at-WB1] — session 12at: the wording batch, the first fast package
  (R869(b), FL1 to FL9), the eighteen rows of R895(b). On main: a short pre-check, item 0
  (R896 as Block 294; r896.txt and the 12as lane-line copy into 12as_close/; this brief
  committed as pasted), and sl1_check.py once. Then on a branch, unattended: one commit a
  row, the program check (FL4), one suite run (FL5), an independent review (FL6), the
  evidence. Nothing is merged. STOP for the architect; the PI rules once (FL7).
PURPOSE: Fix eighteen wording rows in comments, docstrings and documents only, and give
  the first measure of the fast lane. Mixed: docs commits on main; wording commits on a
  branch; one pytest suite run. No working line of code changes. No live write, no
  migration, no model call. No row is marked CLOSED and the lane list is not edited.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12as was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AT-WB1, it arrived
  cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one branch, fast/12at-wb1, made from the item-0 commit and pushed
  to origin under that name, and one transient systemd-run --user unit, gate-12at_wb1,
  launched by launch_gate.sh at step 5. main is not merged into, rebased or reset.
  Touched, on main: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 294 appended by the tool;
  nothing else); 12as_close/ (two new files, r896.txt and lane_line_12as_r896.txt); a new
  directory 12at_WB1/ (brief_12at_WB1.md). On the branch: the files that hold a place of
  an R895(b) row in 12as_WBREAD/rows_12as_wbread.tsv, in their comments, docstrings and
  document text only; docs/inventory/, if step 3c regenerates it; 12at_WB1/ (the evidence
  of step 7). Also ~/scratch/12at-wb1/ (new); the claude-config ledger; git push.
  STOP / DO NOT TOUCH (beyond the global list): any working line of any file under
  engine/, tests/, scripts/, analysis/ or review_specs/; any test; the plan but for item
  0's block; the three rules files and every tool (run, never edited); the lane list and
  12ap_RELANE/ and 12as_WBREAD/ (read and run, never edited); every earlier evidence
  directory's files; data/ and review.db (no write); the held files and the files listed
  beside them (not opened); every home folder and process of another lane;
  ollama.service (no model call). Both provider key names are set in the session's
  shell: no value is read, and the script, every check, the reach program, the pin
  program and the suite's unit are run with both removed from their environment.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped. This
  brief is written in full for its own steps. Read from the rules file before step 0,
  whole: R869(b), R869(d), R883(b), R890(b), R890(c) and R812(a). Read 12as_WBREAD/
  12as_WBREAD.md whole before step 3. Where this brief disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding.
  How the session opens (R896(e)): by the pre-check, item 0 and the script. It runs no
  opening gate: main's engine tree is 300d3b6's, the 12as-OPEN gate on it was green, and
  FL5's suite and FL7's gate follow. This is this brief's own term and states no rule.

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  19:09 America/Los_Angeles (UTC-08:00), which is 03:09 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, inside a day's window or within 150 minutes before one opens:
  STOP, write nothing. No commit is made on main within 15 minutes of an opening. The
  suite's unit must exit before the next opening: if step 5 cannot launch by 35 minutes
  before it, or if at any step the clock is within 20 minutes of an opening, check main
  out, leave the branch as it stands, and STOP with a report; main must be the tree
  checked out whenever a window is open. Every date and opening is read from date -u.
  The block's transcribed date is the item-0 commit's UTC date; its made date is the
  ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12as wrap's report, quoted; wrapped lines joined):
    "The lane-line commit: 9b024e04e6d945886d7a748f5b7a1d9c2315f9d1, parent 569f9f6504c9d1bed9b9691b26178d4335c70788.";
    "sha256 is 2a06a7e1ea1d364c629990fc903afe852564ed8a5d3656023b1ad757df295ab3, equal to the approved hash; 11,409 bytes.";
    and its closeout block gives the wrap's verdict as CLEAN-TO-EXIT.
  MEASURED (the PI's terminal, pasted to the architect after the wrap):
    "archived 78b73744 (78b73744-0bd3-4779-b732-1efba213ff56)"; before it the session's
    own process, pid 680360, was found stopped after exit and was ended by the PI.
  READ (the architect's clone of origin main at b5464539de62c4df69424198ada719dc87df91ed,
    fetched after the PI's message stamp of TIMING; to be re-read on the box):
    R1. Its parent 43ef614cb3509462af24a07293d5fbce7dad9ee6. The plan: sha256
        5a748a31e7ac8beaa47e612a0f8799ef105e64a9fe98c67af7f068290007dcf5, 4791521 bytes,
        30000 lines, last line "The decision log in this file ends at R895.", last block
        293; 293 lines begin "**Block ", 250 begin
        "The decision log in this file ends at R", 37 begin "*Dated " and 218 are six-cell
        rows whose first cell begins "INT-". The rules files and the pinned bytes are as
        R890(b) and the 12as-OPEN brief's R2 have them.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-22,
        the lane-line copy and the brief file stand-ins: the append printed
        "appended Block 294 (R896): +98" and --check-plan
        "Block 294 (R896): byte-identical True; generated 12002 B, plan 12002 B"; the plan
        then had 30098 lines and 4803523 bytes, sha256
        f1d4584f680a3d26cf8d6b95a5c0af5e4dde141d62a048413c30bc2ef481343b (it holds the
        date), and ended "The decision log in this file ends at R896."; git diff --numstat
        read 98 and 0 for the plan. Every term of 1e but (iv) was run on it through
        checklib.py at the pinned bytes and held; the three controls the library answers
        did not hold, as planted. NOT RUN: (iv) and its control; the architect does not
        have the needle list.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs and codebook_spec on that dry run after item 0, with --close-dir 12as_close
        and 2b's values. They exited 0 and printed nine READING lines, all in
        regeneration, and the summary
        "SUMMARY checks run 6; differences 0; excused 0; readings changed 9; exit 0". The
        first is between the markers, without the eight leading spaces; the other eight
        each begin "READING regeneration | was Named by:" and only append ids of rulings
        after R891. The four diff files of 12as_close/ read as equal. The other nineteen
        checks read the box, and the architect did not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 101, Tier B 8, 109 of 2211 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 101, Tier B 8, 109 of 2236 clauses in the log.
        ----- END the predicted Selection line -----
    R4. 12as_close/ holds twenty-five files, no lane_line_*.txt and no r896.txt; there is
        no 12at_WB1/. 12as_close/collected_ids_12as_close.txt is
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50;
        12as_close/pin_tuples_close.json is
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f.
    R5. 12as_WBREAD/: wbread_12as.py is
        94fb0d828b2f052c426646d84f2160082f8c3fec19e96f1be35d548668648e7c and
        rows_12as_wbread.tsv
        4bee531b1a052782123962c390d4b4a5ae280cf27786b11f4e9aaa28d0e09b12. The program
        holds, as data, each place's old text and proposed new text, and three functions
        this brief names: strip_docstrings (a file's syntax tree with every docstring
        taken out), doc_in_use, and astcheck with its control. In the table the eighteen
        rows' places lie in twenty files: five under docs/architecture/, fourteen under
        engine/ and analysis/eval/run_qualgap01.py; engine/agents/extractor.py holds
        four places.
    R6. launch_gate.sh and run_gate.sh, read: neither tests which branch is checked out;
        the launcher refuses an evidence directory that already holds a gate and a unit
        name already loaded, and writes the HEAD and git status --short to
        tree_at_launch.txt. tests/test_inventory.py holds
        "def test_committed_inventory_is_in_sync_with_the_tree():".
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is b5464539de62c4df69424198ada719dc87df91ed on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree,
        no branch named fast/12at-wb1 here or on origin; the plan, the rules files and
        the tools at R1's values; R4's and R5's files at their hashes.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; 9b024e04e6d945886d7a748f5b7a1d9c2315f9d1 is HEAD or
        an ancestor of it; every commit after it removes no ledger row of this lane and
        leaves this lane's lane lines as B3 finds them, each listed with its hash, files
        and lane. No git add of a directory there, at any step.
    B3. ~/scratch/12as-close/lane_line_12as.txt has the sha256
        2a06a7e1ea1d364c629990fc903afe852564ed8a5d3656023b1ad757df295ab3 and ten lines,
        five beginning with the ASCII hyphen and five with "+"; its five "+" lines, each
        without that first character, are one contiguous run in
        ~/claude-config/primer.md, present once; the run of its hyphen lines is not there.
    B4. No survivor of this lane: no process of this user, outside this session's own
        tree, whose arguments name the repository's path or run_gate.sh, no pytest with
        its working directory in the repository, no other claude process whose working
        directory is the repository; no gate-* transient user unit loaded. One found =
        STOP, reported by pid, state and start time, not signalled.
    B5. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each printed beside the box's.
    X2. Each of the eighteen rows is OPEN in the plan, and each place's old text, as the
        program holds it, occurs exactly once in its file at the branch's base.
    X3. The suite on the branch collects 3846 and selects 3829, with 3828 passed, 1
        xfailed and 17 deselected, and ids 0 / 0 against R4's reference.
    X4. The inventory check reports drift once engine docstrings have changed. Whether it
        does is to be measured.

CONTRACT (steps, in order; evidence under ~/scratch/12at-wb1/):

  STEP 0 — Pre-check: date -u against TIMING; pwd and the branch; that this is a fresh
    session; git fetch in both repositories; B1 to B5; the plan's
    "Expected values at session-12at open" block read whole, any line this brief
    contradicts or does not carry reported; ~/scratch/12at-wb1/ absent, then made.

  STEP 1 — Item 0, on main (one evidence-engine commit, one ledger commit).
    1a. 12as_close/r896.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. 12as_close/lane_line_12as_r896.txt, a byte copy of
        ~/scratch/12as-close/lane_line_12as.txt; both hashed after the copy, equal to
        B3's value.
    1c. ~/scratch/12at-wb1/block294.json, in the keys transcribe_ruling.py's docstring
        names: tag R896; transcribed = the commit's UTC date; item
        "item 0 of the 12at-WB1 brief"; made_by PI; made_date 2026-12-22; session 12as;
        sentence form model, followed "12at-WB1 brief"; prev_ends R895; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 294 beside -----
        r896.txt, the lane-line copy and the brief file it orders
        ----- END 294 beside -----
        ----- BEGIN 294 report -----
        the PI's words "Close 12as first, then run the package later today" and the 12as-CLOSE final report (item 0 `43ef614cb3509462af24a07293d5fbce7dad9ee6`; closeout `b5464539de62c4df69424198ada719dc87df91ed`)
        ----- END 294 report -----
        ----- BEGIN 294 report_short -----
        the PI's words "Close 12as first, then run the package later today" and the 12as-CLOSE final report (item 0 43ef614; closeout b546453)
        ----- END 294 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    1d. 12at_WB1/brief_12at_WB1.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AT-WB1 line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)).
    1e. The item-0 check, from the library (R890(c)). Item 0 appends one block to the
        plan and adds three files; it removes nothing.
        (i) O1: the staged set is exactly four: M the plan; A 12as_close/r896.txt; A
            12as_close/lane_line_12as_r896.txt; A 12at_WB1/brief_12at_WB1.md. O2 over
            those four: nothing else, ignored files not examined.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan. O5,
            between the two plans: lines beginning "**Block " change by one; lines
            beginning "The decision log in this file ends at R" by one; lines beginning
            "*Dated " by none; six-cell rows whose first cell begins "INT-" by none. By
            hand: the new block line is for 294 and R896; the last line is
            "The decision log in this file ends at R896."; --check-plan prints
            "byte-identical True" and exits 0; the numstat is read into the evidence
            (R772(c)); the three new files have Section 1's, B3's and 1d's hashes.
        (iii) O3, by files and never by a directory that gains a file: the three rules
            files, and every file docs/session-reports/tools/, 12as_WBREAD/ and
            12as_close/ hold at HEAD, the list taken from git ls-tree at HEAD, have
            HEAD's blob ids.
        (iv) O8, the whole-components rule, with B5's needle list and no other needle,
            over what item 0 adds: the appended bytes, the three new files and the four
            paths. EXPECTED, to be measured: no hit. By hand, for a hit: its whole token
            is sought as a fixed string in the files tracked at HEAD; a token the record
            holds is a reading; one it does not hold = STOP.
        (v) Negative controls on scratch copies: O1 given a fifth path does not hold;
            O4's append given HEAD's plan with one byte changed does not hold; O5 for
            "**Block " given a declared change of two does not hold; (iv)'s read with one
            needle's own text planted reports a hit. One that does not fail = UNPROVEN =
            STOP.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 995fe4483e7f1c027d8a4d4e735e8f3d521f1eaf's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)).

  STEP 2 — The script, once, on main (R883(b), R890(b)).
    2a. sl1_check.py and checklib.py hashed against R890(b)'s two values straight before
        the run; a mismatch = STOP.
    2b. ~/scratch/12at-wb1/sl1_values_12at_wb1.json: expected_head the 1f commit's full
        hash; expected_parent b5464539de62c4df69424198ada719dc87df91ed; ruling path
        docs/session-reports/session-12/12as_close/r896.txt with Section 1's sha256; block
        number 294 with block294.json's object; band low 1014, high 1238, source
        "R896(b)"; exceptions an empty list.
    2c. The run, from the repository root, both key names removed: --repo the
        repository, --close-dir docs/session-reports/session-12/12as_close, --values 2b's
        file, --record ~/scratch/12at-wb1/sl1_record_12at_wb1.txt; stdout to
        ~/scratch/12at-wb1/sl1_printed_12at_wb1.txt; run once. Predicted, each to be
        measured: P1, READING lines in regeneration, R3's Selection line and "Named by"
        lines that only append ids of rulings after R891, eight by R3's count, a reading;
        P2, a READING line in claude_config for each commit after the 12as closeout's
        ledger commit that is another lane's change; P3, a READING line in temp_root
        only if the root's listing has moved; P4, one in host only if the count of
        NV_ERR_NO_MEMORY lines has moved; P5, one in ollama only if a model of another
        lane is resident; P6, the SUMMARY line and exit status 0. Every printed line is
        classed in ~/scratch/12at-wb1/sl1_explained_12at_wb1.txt, in the form of
        12as_close/sl1_explained_12as_close.txt. STOP before step 3 on: a DIFF line; an
        EXCUSED line; a READING line of a kind P1 to P5 do not name; a REFUSED line; exit
        status 1, 2 or 3. Item 0 stands.

  STEP 3 — The rows, on the branch. git switch -c fast/12at-wb1 from the 1f commit.
    3a. The eighteen rows, in R895(b)'s order. For each: read the row's text in the plan
        and every place of it in the table; make the fix at each place, in a comment, a
        docstring or a document's text and nowhere else; one commit for the row, its
        message naming the row id and saying what the wording now states (FL3). A wording
        row has no test. The proposed words of 12as_WBREAD/ are the starting point: they
        are applied as the program holds them unless, read against the code and the
        row, they are wrong or say less than the row asks; a fix that departs from the
        proposal is listed with the row, the place and the reason. HK-ARCH's commit also
        corrects the further stale line of docs/architecture/pipeline.md that the
        read-out's finding 7 names (R895(b)). A row whose fix cannot be made in wording
        alone is left untouched and reported with the place that shows why. A row found
        already met is left untouched and reported with its line. No commit touches a
        file that holds no place of its row.
    3b. A-5, A-9 and I20 are not edited. They go to step 6's reviewer as they stand.
    3c. The inventory: engine/tools/inventory.py's check run once after the last row. If
        it reports that docs/inventory/ is out of step with the tree, the inventory is
        written again by that tool and committed in one commit of its own that names the
        package and no row; if the tool faults, the fault is reported, nothing of
        docs/inventory/ is committed, and step 5 still runs. X4.

  STEP 4 — The program check (FL4), written from the library and from
    12as_WBREAD/wbread_12as.py's functions imported as they are; its text and its output
    are evidence. Over the branch from the 1f commit to its tip:
    4a. Files: every path the branch changes is one of: a .py file that exists at both
        ends; a file under docs/architecture/; a file under docs/inventory/. Nothing is
        added, deleted or renamed outside docs/inventory/. Any other path = the check
        fails for the row whose commit changed it.
    4b. Wording only: for every changed .py file, strip_docstrings of the file at the
        base equals strip_docstrings of it at the tip. Not equal = the check fails for
        each row whose commit changed that file, found by testing the file commit by
        commit.
    4c. No docstring in use: no changed .py file is one doc_in_use marks.
    4d. A row's own files: each row's commit changes only files that hold a place of
        that row in the table (for HK-ARCH, files under docs/architecture/); the
        inventory commit changes only docs/inventory/.
    4e. Reach: the reach program of 12ap_RELANE/ run at the base and at the tip, as its
        own usage says, into scratch; the two tables are equal in every column but the
        line-number columns, which are a reading. A verdict that differs = the check
        fails; the lines that differ are printed.
    4f. The pin: 12l_U04/pin_tuples.py with both arguments at the tip, byte-equal to
        12as_close/pin_tuples_close.json. Not equal = STOP, the branch left as it
        stands; nothing is taken off to reach a match.
    4g. Negative controls on scratch copies, never on the branch: a copy of one changed
        .py file with one working line changed makes 4b read "not equal"; a changed-path
        list with one path under tests/ added makes 4a fail; a reach table with one
        verdict changed makes 4e fail. One that does not fail = UNPROVEN = STOP before
        step 5.
    A row that fails 4a to 4d is taken off the branch by git revert of its commit, one
    revert commit that names the row, and is listed in the report as to be listed slow
    (FL4); the check is then run once more, whole. A second failure = STOP before step
    5. The lane list is not edited.

  STEP 5 — The suite (FL5): one full run on the branch's tip, the tip checked out and the
    tree clean. launch_gate.sh from the repository root: evidence_dir
    ~/scratch/12at-wb1/suite_12at_wb1/, session_name 12at_wb1 (its home is the transient
    user unit gate-12at_wb1, no memory cap; never a CC background task), ref_ids
    docs/session-reports/session-12/12as_close/collected_ids_12as_close.txt,
    ref_durations docs/session-reports/session-12/12ap_close/durations_12ap_u42.txt, no
    selection; what the launcher prints by redirect to
    ~/scratch/12at-wb1/suite_launcher_stdout.txt. One wait on gate_rc.txt, one waiting
    process, its pid reported (R702(b), R704(e)). This run is FL5's and is not a member
    of the gate series: its wall time is a reading, set against no band, and R805(f)'s
    hold is not taken. After the exit: the unit's start line in the user journal; the
    Ollama journal between launch and exit, a load or a generate there reported as a
    finding; the nineteen files by name. Compared test by test with main's last green
    gate, 12as_open/gate_12as_open/, in which every selected test passed but the one
    xfailed: X3. Any test that failed or errored, any id that differs, or an exit code
    other than 0 is a new failure: it blocks the merge (FL5), is reported with its id
    and the first lines of its failure, and is not fixed and not run again. The run
    continues to step 6 either way.

  STEP 6 — The review (FL6). A second agent, started fresh by this session with no part
    of this session's reasoning, is given one file and nothing else:
    ~/scratch/12at-wb1/review_input.md, which holds, for each of the eighteen rows in
    order, the row's id, its text from the plan with its dated notes, and the diff of
    its commit; then the inventory commit's --stat; then, for A-5, A-9 and I20, the
    row's text and the files it names, by path. It does not hold the read-out, the
    proposed words, this brief or any report. The agent may read the repository at the
    branch's tip. It answers, for each of the eighteen rows by name: does the fix
    address the problem the row states (yes, no or partly, with the line that shows
    it); a wording row has no test, so the second question is answered
    "no test (FL3)"; did anything else change in that commit. For each of A-5, A-9 and
    I20: is what the row asks already true at the tip, with the line that shows it. Its
    answer is saved whole, unedited, as review_12at_wb1.md. The session changes nothing
    on the
    review's account; where it disagrees with the review it says so in the report.

  STEP 7 — The evidence, one commit on the branch, then main checked out. Into 12at_WB1/:
    package_12at_wb1.tsv (one line a row: id, commit, files, proposal applied as held or
    departed, 4a to 4d each, the review's three answers; and the three already-met
    rows with the review's answer); the check's program and its output; the reach and
    pin outputs; the suite's nineteen files under suite_12at_wb1/ and the launcher's
    stdout; review_input.md and review_12at_wb1.md; sl1_printed_12at_wb1.txt and
    sl1_explained_12at_wb1.txt. Before the commit every file to be staged is read by
    O8, the whole-components rule, with B5's needle list and no other needle; a file
    with a hit whose whole token the record does not hold is left out, unedited, and
    reported by name and hash; negative control, the same read over a scratch copy of
    one of them with one needle's own text planted must report a hit, else UNPROVEN =
    STOP. The check: O1, the staged set is exactly the files this step names less any
    left out, every one as A; O2; one negative control, O1 given one path more does not
    hold. <check> && <commit>, one line; docs(session-reports) scope (R751(e)). Then git
    push -u origin fast/12at-wb1; then git switch main; main is level with origin and
    clean; the fingerprint compared, IDENTICAL, by the command
    12as_close/fingerprint_close.txt records. The ledger: the rows the hook wrote for
    this session's commits after item 0's, if it wrote any, are committed together in
    one ledger commit, staged names printed first, PROJECT_LEDGER.md alone staged;
    push; level; what the hook did for branch commits is said plainly.

ACCEPTANCE GATES:
  G1. Steps 0 to 2: B1 to B5 held; item 0 committed through 1e in one chain, its four
      controls failed as planted; the script run once, nothing on 2c's stop list.
  G2. Step 3: each of the eighteen rows has one commit that names it, or is reported as
      left untouched with its reason.
  G3. Step 4: 4a to 4f each held or its failing row was taken off; the three controls of
      4g failed as planted.
  G4. Step 5: the suite ran once to an exit code, with X3 held or each new failure
      reported.
  G5. Step 6: the review's answer saved whole, covering every row by name.
  G6. Step 7: the evidence committed on the branch, the branch pushed, main checked out,
      level and clean, fingerprint IDENTICAL.

OUT OF SCOPE: any merge, rebase or cherry-pick into main; marking any row CLOSED; any
  note on a row; any edit to the lane list; the eight rows R895(b) leaves out; any
  working line, test or tool; a second suite run; a gate on main; a recount; any
  rules-file change; deleting or moving anything under ~/scratch; either primer; any
  model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12at-wb1/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails for a row is FL4's
  case and is handled as step 4 says; a check that crashes is a stop, and a corrected
  check runs only under a ruling (R705(d), R763(c)). A count arrived at by eye is said to
  be so. Nothing this session commits names another lane's path, project or unit.

FINAL REPORT FORMAT: plain sentences first: how many of the eighteen rows are fixed on
  the branch, how many were left or taken off and why, whether the program check, the
  suite and the review each came out clean, and what the PI needs to rule. Then steps 0
  to 2 in short (the blocking items; item 0's commit, hashes, check lines and controls;
  the script's exit status, every printed line classed). Then the package table, one
  line a row. Then step 4's result lines and its controls; step 5's collection and
  summary lines, its wall time as a reading, each new failure; step 6's answers in
  short, and each place the review says no or partly, quoted; where the session
  disagrees with the review. Then the branch's tip, its commit count, the evidence
  commit, the ledger commit, main's HEAD and the fingerprint line. Then the time the
  session took from step 0 to STOP, read from date -u. Then findings and CC's own
  departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or the clock inside TIMING's bounds = STOP as
  TIMING says. A 1a mismatch, a refused render or append, or a failing, crashing or
  unproven check at 1e = STOP before the item-0 commit. Anything on 2c's stop list =
  STOP before step 3. A pin that moved (4f), an unproven control (4g) or a second
  failure of the program check = STOP before step 5, main checked out first. A row that
  fails 4a to 4d, a new failure in the suite, a review answer of no or partly, and an
  expectation mismatch (X1 to X4) are reported and the run continues. A spec premise
  that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not merge, and do not mark any row. Await the PI's ruling
  in this session.
  STOP-12AT-WB1

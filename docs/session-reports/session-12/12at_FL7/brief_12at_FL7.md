CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R897; not in the decision log)
================================================================================

R897 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 295.
Below are two marker lines, each a whole line: the first begins "===== BEGIN" and the
second begins "===== END", and each names r897.txt. The lines between them, exclusive of
those two, are the byte content of r897.txt. Write the file by program from those lines
exactly, one trailing newline; never retype it. The architect's independent hash
(R684(e)): sha256 082ac40eb0ea53202c0661c5cf719ee25bcfb113b008b2aa854f9ebd3d7e17e8, 5466
bytes, 64 lines.

===== BEGIN r897.txt =====
RULING [evidence-engine 12at-R897] — the wording batch merges: the 12at-WB1 report
  accepted; main fast-forwarded to the branch; seventeen rows CLOSED on their commits;
  HK-ARCH and A-5 stay OPEN, each with a dated note; A-9 and I20 CLOSED as already met;
  in the PI's words
STATUS: PI ruling, 2026-12-22 UTC, session 12at, on architect recommendation, on the PI's
  words "as recommended" and the 12at-WB1 final report (item 0
  89b874623e31ab13ca8d18b27d14f6744e87d0c3; branch fast/12at-wb1 at
  ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760). Transcribe at item 0 of 12at-FL7 by
  transcribe_ruling.py, in the block after R896's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12at-WB1 final report, quoted; wrapped lines joined):
    "All eighteen rows are fixed on fast/12at-wb1; none were left untouched or taken off.";
    "Script: exit 0, 25 checks, 0 differences, 0 excused.";
    "4e: the reach tables have 2143 rows each, and no verdict differs.";
    "4f: the pin output is byte-equal to the 12as closeout's.";
    "4g: all three controls failed as planted.";
    "3846 collected, 17 deselected, 3829 selected: 3828 passed, 1 xfailed.";
    "There are no new failures."; "Wall time was 1188 s, a reading only.";
    "Branch: tip ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760, 20 commits, pushed.";
    "main: checked out at 89b874623e31ab13ca8d18b27d14f6744e87d0c3, level and clean.";
    "Ledger: b821def, pushed and level."; "Time: 03:15:51 to 03:46:10 UTC, about 30 minutes."
  READ (the architect's clone, origin main at 89b874623e31ab13ca8d18b27d14f6744e87d0c3 and
    origin fast/12at-wb1 at ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760): the branch is twenty
    commits on main's HEAD; outside docs/session-reports/ it changes twenty-two files,
    fifteen .py files, five files of docs/architecture/ and two of docs/inventory/; the
    architect's own run of the tree comparison, docstrings taken out, read equal for each
    of the fifteen, and none holds the name __doc__;
    12at_WB1/review_12at_wb1.md on the branch, its HK-ARCH answer beginning "**Partly.**"
    and its A-5 answer "**Already true at the tip: partly.**".
  READ (the PI's message stamped 2026-12-22 04:22 UTC, and the architect's message it
    answers): his words in STATUS; the decisions and the recommendations as put, in (b).

R897(a) — The 12at-WB1 final report is accepted: item 0 89b8746 on main; the branch
  fast/12at-wb1 at ec4c5e4, eighteen row commits, the inventory commit and the evidence
  commit; the script's run, exit 0 and no difference; FL4's program check passed with its
  controls; FL5's suite with no new failure; FL6's review, yes for seventeen rows and
  partly for HK-ARCH. Nothing stopped, and the brief added no error of the architect's.
  CC's departures 1 to 3 are accepted. Its findings 1 to 4 are readings: they open no row
  here and are carried to the next wording package's read.
R897(b) — The PI's ruling, in his words "as recommended". As put, each on one line:
  ----- BEGIN the decisions and the recommendations as put -----
  Decision 1: merge? I recommend yes. *Confidence: high.* Every control held, and my own check agrees.
  Decision 2: the architecture-docs row (HK-ARCH), which the reviewer rated "partly". 3. **Merge, and keep the row open** with a dated note listing what was fixed and what remains. The leftovers go in the next wording package. 17 rows close today. I recommend 3. *Confidence: moderately high.* It keeps the record honest without a new row or a second run tonight.
  Decision 3: the three rows the package read called "already met". **A-9 and I20:** the reviewer confirmed both. I recommend closing them. **A-5:** the reviewer found it only partly true. One module's docstring does not mention an import the row says is documented, and another now imports a differently named function. I recommend keeping it open for a two-line docstring fix in the next wording package.
  ----- END the decisions and the recommendations as put -----
  The package merges (FL7): main is fast-forwarded to ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760
  and pushed; no merge commit is made. Seventeen rows are CLOSED, each on its own commit
  of the branch, on FL4's check and FL6's review, a wording row having no test (FL3):
  A-4a, A-8, HK-WITHMODEL, INT-g12-3, INT-g12-5, INT-i12-40, INT-i12-78, INT-i12-79,
  INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-85, INT-i12-86, INT-i12-88, INT-i12-89,
  INT-l12-5 and INT-l12-21.
R897(c) — HK-ARCH stays OPEN. Its row gains a dated note: every line its notes name is
  corrected at its commit of the branch; what remains is the three places the review
  names and the stale lines of the report's finding 1, for the next wording package.
R897(d) — A-9 and I20 are CLOSED as already met at ec4c5e4, on the review's answers, with
  no change made for them. A-5 stays OPEN; its row gains a dated note with the review's
  two details, for the next wording package.
R897(e) — FL7's attended step is made by the brief below: the fast-forward, the notes of
  (b) to (d), and one gate on main. How that gate enters the series is the next ruling's
  to state. The recount is made at the session's closeout, the package closing with it
  (R883(b), clause 7). The lane list of record is not edited. FL8: the PI has now seen
  the first fast package's results; whether Class 1 rows enter the fast lane is put to
  him with the next package. This ruling states no standing rule and changes none.
===== END r897.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12at-FL7] — FL7's attended step for the wording batch, on R897 above
  in this block: fast-forward main to the branch; item 0 (R897 as Block 295; the
  twenty-one row notes; this brief committed as pasted); one gate on main; the evidence.
  STOP for the architect.
PURPOSE: Merge the first fast package, mark its rows, and prove main green with the
  wording changes in it. Mixed: one fast-forward, two docs commits, one standard gate. No
  engine, test or tool edit by this brief. No live write, no model call, no recount.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12at-WB1, continuing. If this block as pasted does not end
  with the line STOP-12AT-FL7, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes git merge --ff-only of fast/12at-wb1 into main and its push, and
  one transient systemd-run --user unit, gate-12at_fl7, launched by launch_gate.sh.
  Touched: main's HEAD (the fast-forward); docs/plan/ENGINE_REFACTOR_PLAN.md (twenty-one
  notes, each appended at the end of its row's last cell, and Block 295 appended; nothing
  else); a new directory 12at_FL7/; ~/scratch/12at-fl7/ (new); the claude-config ledger;
  git push on both.
  STOP / DO NOT TOUCH (beyond the global list): any file under engine/, tests/, scripts/,
  analysis/, review_specs/, docs/architecture/ or docs/inventory/ (the fast-forward
  brings the branch's changes; this brief edits none); the three rules files and every
  tool; the lane list; every earlier evidence directory's files, 12at_WB1/ among them;
  the branch fast/12at-wb1, here and on origin (not deleted, not moved); every process
  and home folder of another lane; ollama.service. Both provider key names are removed
  from the environment of every check and of the gate's unit.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped. Read
  from the rules file before step 0, whole: R869(b), R864(a), R805(f), R664(b), R716(b),
  R656(b), R890(c) and R812(a).
  The order is this brief's own: the fast-forward comes before item 0, because it is a
  fast-forward only while main stands at the branch's base, and the record keeps one
  straight chain. Nothing else precedes item 0.

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  20:22 America/Los_Angeles (UTC-08:00), which is 04:22 UTC on Tuesday 2026-12-22; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, inside a day's window or within 90 minutes before one opens: STOP,
  write nothing. The gate must exit before the next opening: if step 3 cannot launch by
  30 minutes before it, its hold included, STOP before step 3; the fast-forward and item
  0 stand. Within 15 minutes of an opening no commit is made. Every date and opening is
  read from date -u. The block's transcribed date and the notes' date are the item-0
  commit's UTC date; the block's made date is the ruling's own, 2026-12-22.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone: origin main at 89b874623e31ab13ca8d18b27d14f6744e87d0c3,
    origin fast/12at-wb1 at ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760):
    R1. The branch is twenty commits on main's HEAD, so the merge is a fast-forward. The
        plan is the same file at both: sha256
        f1d4584f680a3d26cf8d6b95a5c0af5e4dde141d62a048413c30bc2ef481343b, 4803523 bytes,
        30098 lines, last line "The decision log in this file ends at R896.", last block
        294.
    R2. The architect's dry run on a copy: after the fast-forward, with no note written,
        the append printed "appended Block 295 (R897): +75" and --check-plan
        "Block 295 (R897): byte-identical True; generated 9447 B, plan 9447 B", and the
        plan then had 30173 lines. NOT RUN: the notes, 2e's check and its controls; the
        architect composed no note against the plan.
    R3. The row commits, from the branch's log: A-4a 894a34b44bf3783f7c4627a003bd0f988cae7dcc;
        A-8 f508e473e66ed815bdfcc22a99b42172fec575b1; HK-ARCH
        e2f4be2a93f349b2c8fbf705ea00e3f8a2c6b7c2; HK-WITHMODEL
        65bd4c7f8a09245bcc88bde0ed1b294ff37efe1e; INT-g12-3
        671ef19329cdae0215010b552f0ceb9d3c799a00; INT-g12-5
        b4166029a58b038176e42d12122dea8355df759f; INT-i12-40
        252530db702976e51c174894b3e42f3cbfd96830; INT-i12-78
        637e2abb9222b8fe0a32a98b34d723362f12b5ab; INT-i12-79
        5a6239f830e77447ed3930fb4338fc950d01940b; INT-i12-80
        c39cf71124fd0f45e53645a464a564720f068748; INT-i12-81
        b35cb37a927ded5a217d11a99965cd56b1b70d75; INT-i12-82
        76c2a43991fd1599b4de919302ae780b5a6f7a7a; INT-i12-85
        f3730a6ff4c727e7206e1ef37f0e9c272a73e6d7; INT-i12-86
        b77557393dfb926ce1321b3b0744aa3d6d7838d6; INT-i12-88
        6ce640df5f1d2825ac5a404ff5547cb9b3c793a6; INT-i12-89
        146a864e38e1179a1f766bd2e2fe0871ed55dc8d; INT-l12-5
        43cd84eca1cfacb43c97ecef33132a32603a370a; INT-l12-21
        fdfd5817dd7a43ce6c74fd06de362ea3b59c3895.
    R4. The closing note's form of record, as 12ap_U42/notes_12ap_u42.tsv has it: a note
        begins "*Note <date> (<label>):* **CLOSED** on" and is appended in the row's cell
        where its earlier notes stand. A row's id also begins a shorter line in the
        plan's package map, which carries no notes.
        The architect ran B4's rule on the plan at R1's hash for the twenty-one ids: it
        found one row line for each, of six cells but for I20 (four) and HK-ARCH and
        HK-WITHMODEL (five), none holding "**CLOSED**".
    R5. 12as_close/collected_ids_12as_close.txt is
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50. The band for
        12at is 1014–1238 s (R896(b)).
  MEASURED (the 12at-WB1 final report, quoted; wrapped lines joined):
    "HK-ARCH: "Every named line is fixed, but workflow.md:95 and pipeline.md:425 still describe the retired audit's behaviour, and modules.md:263 keeps the ValueError claim corrected in pipeline.md."";
    "A-5: "The docstring of contracts.py does not document its import, and units.py now imports sentence_spans."";
    "Ledger: b821def, pushed and level."
  INFERRED — BLOCKING (verify at step 0; false = STOP, nothing done):
    B1. main is checked out at 89b874623e31ab13ca8d18b27d14f6744e87d0c3, clean and level
        with origin after a fetch; fast/12at-wb1 is at
        ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760 here and on origin; main's HEAD is an
        ancestor of it; each hash proved by git cat-file -e (R783(d)).
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; the commit the short hash b821def names is HEAD or an
        ancestor of it.
    B3. No gate-* transient user unit is loaded, and no pytest runs with its working
        directory in the repository.
    B4. For each of the twenty-one rows of 2b, among the plan's lines that begin with
        its id's cell exactly one has more than two cells; that line is the row's, ends
        with " |" and does not hold "**CLOSED**". A row that fails this is reported with
        its lines = STOP before item 0; the fast-forward stands.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's figures, beside the box's.
    X2. The gate collects 3846 and selects 3829, with 3828 passed, 1 xfailed and 17
        deselected, ids 0 / 0 against R5's reference, its wall time inside 1014–1238 s.
    X3. The hook writes no ledger row for a fast-forward. What it does is to be measured.

CONTRACT (steps, in order; evidence under ~/scratch/12at-fl7/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B3; ~/scratch/12at-fl7/ and 12at_FL7/ absent, the first then made.

  STEP 1 — The fast-forward (R897(b)). git merge --ff-only fast/12at-wb1, on main. By
    hand, each printed: HEAD is ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760; no merge commit
    was made (the HEAD has one parent); the tree is clean; git diff --stat between
    89b8746 and HEAD is printed. A refusal by git = STOP, nothing forced. Then git push
    of main; level. Then B4. The fingerprint compared, IDENTICAL, by the command
    12as_close/fingerprint_close.txt records. X3.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit).
    2a. 12at_FL7/r897.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    2b. The twenty-one notes, composed by a program committed with its output as
        12at_FL7/notes_12at_fl7.py and 12at_FL7/notes_12at_fl7.tsv, made from
        12ap_U42/notes_u42.py where that serves, its diff against it printed. Each note
        is appended at the end of the last cell of the row B4 found, a single space
        before it, the row's closing " |" after it; it holds no "|" (R656(b)). Before the
        plan is written, each note is printed beside its row id, and the most recent
        closed row of the same table is quoted with its note, so that the place and the
        form are the record's (R732(a)); where the record's form differs from this
        step's, the record governs and the difference is a finding. <date> is the
        commit's UTC date; <commit> is the row's commit of R3, in full.
        For each of the seventeen rows R897(b) closes, the note between the markers,
        without the eight leading spaces, on one line:
        ----- BEGIN the closing note of a package row -----
        *Note <date> (12at-FL7 item 0, R897(b)):* **CLOSED** on its commit of the wording batch (`<commit>`), merged to main by fast-forward at `ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760`, by R897(b): FL4's program check and FL6's review (`12at_WB1/`); a wording row has no test (FL3). Class and package unchanged.
        ----- END the closing note of a package row -----
        For A-9 and for I20:
        ----- BEGIN the closing note of an already-met row -----
        *Note <date> (12at-FL7 item 0, R897(d)):* **CLOSED** as already met at `ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760`, by R897(d), on the review's answer (`12at_WB1/review_12at_wb1.md`); no change was made for it. Class and package unchanged.
        ----- END the closing note of an already-met row -----
        For HK-ARCH:
        ----- BEGIN the dated note of HK-ARCH -----
        *Note <date> (12at-FL7 item 0, R897(c)):* every line this row's notes name is corrected at `e2f4be2a93f349b2c8fbf705ea00e3f8a2c6b7c2`, merged to main at `ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760`. The row stays OPEN: the review (`12at_WB1/review_12at_wb1.md`) names three places that remain, in workflow.md, pipeline.md and modules.md, and the 12at-WB1 session found further stale lines in pipeline.md, modules.md and models.md; all are for the next wording package's read. Class and package unchanged.
        ----- END the dated note of HK-ARCH -----
        For A-5:
        ----- BEGIN the dated note of A-5 -----
        *Note <date> (12at-FL7 item 0, R897(d)):* the review (`12at_WB1/review_12at_wb1.md`) finds this row partly met at `ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760`: one module's docstring does not record its import of the segmenter, and another now imports a function of a different name. The row stays OPEN for a docstring fix in the next wording package. Class and package unchanged.
        ----- END the dated note of A-5 -----
        The plan as it stands after the notes is copied to
        ~/scratch/12at-fl7/plan_after_notes.md and hashed.
    2c. ~/scratch/12at-fl7/block295.json: tag R897; transcribed = the commit's UTC date;
        item "item 0 of the 12at-FL7 brief"; made_by PI; made_date 2026-12-22; session
        12at; sentence form model, followed "12at-FL7 brief"; prev_ends R896; and the
        three values between the markers, each without the eight leading spaces:
        ----- BEGIN 295 beside -----
        the notes it orders, r897.txt and the brief file
        ----- END 295 beside -----
        ----- BEGIN 295 report -----
        the PI's words "as recommended" and the 12at-WB1 final report (item 0 `89b874623e31ab13ca8d18b27d14f6744e87d0c3`; branch `fast/12at-wb1` at `ec4c5e44e98d07fee9ad7b6c74bd3cbb073ac760`)
        ----- END 295 report -----
        ----- BEGIN 295 report_short -----
        the PI's words "as recommended" and the 12at-WB1 final report (item 0 89b8746; branch fast/12at-wb1 at ec4c5e4)
        ----- END 295 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    2d. 12at_FL7/brief_12at_FL7.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AT-FL7 line, one trailing newline, written once by program; sha256, bytes
        and lines straight after, reported (R784(g)(v)).
    2e. The item-0 check, from the library where an operation applies (R890(c)).
        (i) O1: the staged set is exactly five: M the plan; A 12at_FL7/r897.txt; A
            12at_FL7/brief_12at_FL7.md; A 12at_FL7/notes_12at_fl7.py; A
            12at_FL7/notes_12at_fl7.tsv. O2: nothing else, ignored files not examined.
        (ii) The notes, by hand, no operation applying: between HEAD's plan and
            plan_after_notes.md exactly twenty-one lines differ, none is added or
            removed, and for each the old line less its closing " |" is the start of the
            new line, what follows being a space, that row's note of 2b and " |" (R664(b)).
            The lines that hold "**CLOSED**" rise by exactly nineteen.
        (iii) O4's append: plan_after_notes.md is the start of the staged plan. O5,
            between HEAD's plan and the staged plan: lines beginning "**Block " change by
            one; lines beginning "The decision log in this file ends at R" by one; lines
            beginning "*Dated " by none; six-cell rows whose first cell begins "INT-" by
            none. By hand: the last line is "The decision log in this file ends at R897.";
            --check-plan prints "byte-identical True" and exits 0; r897.txt has Section
            1's sha256 and the brief file 2d's; the numstat is read into the evidence.
        (iv) O3, by files: the three rules files, every tool, and every file under
            engine/, tests/, scripts/, analysis/, review_specs/, docs/architecture/,
            docs/inventory/ and 12at_WB1/ at HEAD have HEAD's blob ids.
        (v) O8, the whole-components rule, with the needle list
            ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle, over what
            item 0 adds. A hit whose whole token the record does not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a sixth path does not hold;
            O4's append given plan_after_notes.md with one byte changed does not hold; a
            copy of plan_after_notes.md with one note moved to the middle of its line
            fails (ii); a declared rise of twenty in the "**CLOSED**" lines fails (ii);
            (v)'s read with one needle's own text planted reports a hit. One that does
            not fail = UNPROVEN = STOP.
    2f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 142c3a08138e50b1bef824fd6b160a0a815250b7's. Push; level.
        The ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md
        alone staged, subject and trailers (R680(b)), other lanes' rows it carries
        counted and named (R654(d)); push; level. A failing or crashing check = STOP,
        nothing committed (R705(d), R763(c)); the plan is put back to HEAD's bytes by git
        and proved equal, the work kept in scratch.

  STEP 3 — FL7's gate, a standard gate on main at the 2f commit.
    3a. This brief's own read of what runs beside the gate (R887(e); task-only; a read,
        never a signal). Two reads, the first straight before 3b and the second after
        gate_rc.txt is written, each of every process on the host, of every user: pid,
        start time, user, state, CPU seconds since its start, and its kind, which is its
        comm name and nothing else. ~/scratch/12at-fl7/beside_12at_fl7.txt lists, with no
        threshold of age: every process in both reads that used 5 CPU seconds or more
        between them; every process in one read and not the other that had 5 CPU seconds
        or more at its read; each as pid, start time, kind, CPU seconds, and one of
        "this session", "the gate's unit", "this user, another lane", "root" or
        "another user".
        Beside them: the host's CPU split between the reads from /proc/stat; and, from
        the user journal between the gate's launch and exit, the count of units started
        and stopped, those of this lane named and the rest given as a count by kind. No
        command line, path, working directory or unit name of another lane is written.
        A process that started and ended between the reads is not seen, and the file
        says so; the journal's count stands beside that gap. The read proves itself by
        the gate's own unit: its CPU time from the journal's line for it must be above
        zero and is printed; if not, the read is UNPROVEN and said so.
    3b. The hold (R805(f)), its snapshot to ~/scratch/12at-fl7/hold_snapshot.txt in the
        form of 12as_open/hold_snapshot.txt. The clock against TIMING's bound.
    3c. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12at-fl7/gate_12at_fl7/, session_name 12at_fl7 (the transient user
        unit gate-12at_fl7, no memory cap; never a CC background task), ref_ids
        docs/session-reports/session-12/12as_close/collected_ids_12as_close.txt,
        ref_durations docs/session-reports/session-12/12ap_close/durations_12ap_u42.txt,
        no selection; the launcher's stdout by redirect to
        ~/scratch/12at-fl7/gate_launcher_stdout.txt. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3d. After the exit: the unit's start line in the user journal; the Ollama journal
        between launch and exit, a load or a generate there = STOP and a read-only
        request a reading (R696(b)); the temp root's listing as run_gate.sh wrote it
        (R660(c)); the nineteen files by name; then 3a's second read. Required: X2's
        counts, exit code 0 and ids 0 / 0 (R655(b)). To be measured: the wall time
        against 1014–1238 s, and outside it reported with what ran beside it, not adapted
        to and not re-run (R864(a)); durations against the reference, any phase slower
        by more than 10 s named. For the ruling that accepts the gate, the report states
        from 3a's file and the snapshots: whether a full suite of another lane or an
        encode ran in the window; how long other lanes' test runs lasted, together;
        whether the launch was at the bound of a hold; whether J, a job of J's kind, or
        a series of batch units of another lane ran beside it, with the figures. STOP
        before step 4 on: any red; a count or an id that differs; a model load in the
        window; a unit that fails or is killed; no gate_rc.txt at the wait's bound; a
        launcher fault.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    Into 12at_FL7/: the gate's nineteen files under gate_12at_fl7/; gate_launcher_stdout.txt;
    hold_snapshot.txt; beside_12at_fl7.txt. Before the copy each file is read by O8, the
    whole-components rule, with the needle list and no other needle; a file with a hit
    whose whole token the record does not hold is held out, unedited, and reported by
    name and hash; negative control, the same read over a scratch copy of
    hold_snapshot.txt with one needle's own text planted must report a hit, else
    UNPROVEN = STOP. The check: O1, the staged set is exactly those files less any held
    out, every one as A; O2; one negative control, O1 given one path more does not hold.
    <check> && <commit>, one line; docs(session-reports) scope (R751(e)). Push; level;
    the fingerprint compared once more, IDENTICAL. The ledger row as at 2f.

ACCEPTANCE GATES:
  G1. Step 1: main at ec4c5e4 by fast-forward, pushed, level; B4 held.
  G2. Step 2: one commit that passed 2e in one chain, its five controls having failed as
      planted; twenty-one notes, nineteen of them closing; pushed, level; the ledger row.
  G3. Step 3: 3a's file written, proved or said to be unproven; the gate green at X2's
      counts, ids 0 / 0, no load in its window; the facts for the accepting ruling
      stated.
  G4. Step 4: the evidence committed, pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any ruling on how the gate enters the series; the recount; the session's
  closeout; any other row; any edit to the lane list; deleting the branch; any engine,
  test or tool edit; a second gate; any rules-file change; either primer; any model
  call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12at-fl7/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A count
  arrived at by eye is said to be so. Nothing this brief commits names another lane's
  path, project, command line or unit.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then step 0's items; step 1's lines and what the hook did; item 0 (the
  record's row quoted for the form, the twenty-one notes each beside its row id and
  line, the block's header, what the append and --check-plan printed beside R2's, the
  plan's new sha256, bytes and lines, the check's lines by operation and by hand, its
  five controls, the commit, its staged names, its ledger commit); the gate (3a's file
  whole, the hold, the launcher's lines, the collection and summary lines, the wall time
  beside the band, ids, durations, the journal window, the facts for the accepting
  ruling); the evidence commit, its staged names, its ledger commit, the fingerprint
  line. Then findings and CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false, or the clock inside TIMING's bound = STOP, nothing
  done. A refused fast-forward = STOP. B4 false = STOP before item 0. A 2a mismatch, a
  refused render or append, or a failing, crashing or unproven check at 2e = STOP before
  the item-0 commit. The clock at the launch bound = STOP before step 3. A stop
  condition of 3d, or step 4's control reporting no hit = STOP before the evidence
  commit. X1 to X3, a file held out, and 3a's read unproven are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not close the session and do not run /wrap. Await the next
  brief or ruling in this session.
  STOP-12AT-FL7

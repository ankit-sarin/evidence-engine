CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R887; not in the decision log)
================================================================================

R887 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 285. The
lines between the two marker lines "===== BEGIN r887.txt =====" and "===== END r887.txt =====",
exclusive of those two, are its byte content: same characters, same line breaks, one trailing
newline. The architect's independent hash (R684(e)):
  r887.txt: sha256 56e6998707a6effbb75b28e06000fd4daabde77bfff374afb0e35cb79cb75d2d,
            7696 bytes, 91 lines, one trailing newline.
Inside the ruling, the two marker lines that begin with two spaces and "-----", and the long
lines between them, are part of it.

===== BEGIN r887.txt =====
RULING [evidence-engine 12ar-R887] — the 12ar-OPEN and 12ar-GATEREAD final reports accepted;
  the gates of 12aq-OPEN and 12ar-OPEN both enter the series as confounded, in the PI's word
  "1", R881(b)'s entry amended; the band in force for the rest of 12ar recorded, 1014–1238
  s; readings; three errors of the architect's so far in 12ar; no standing rule
STATUS: PI ruling, 2026-12-21 UTC, session 12ar, on architect recommendation, on the PI's
  words "Read first, rule after. A small read-only brief now, then one ruling for both
  gates" and "1", and the 12ar-OPEN and 12ar-GATEREAD final reports (12ar-OPEN item 0
  96ec82e2a0e4051827b1279ae9b464839ff98845, evidence
  e01930c00b686acec1617eaabae8652051243653; 12ar-GATEREAD item 0
  26c5fd1c007479438c1a3ee86a3caf454486c27d, read-out
  a649dedaa14f4e83f3187fe4d7360ca0f46d0476). Transcribe at item 0 of the brief below, in
  the block after R886's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ar-OPEN final report, quoted; wrapped lines joined): "The gate is green
    and inside the band, at 1163.77 s."; "item 0 is
    96ec82e2a0e4051827b1279ae9b464839ff98845 (parent 54f0b00)"; "Its ledger commit is
    45ec2e1336d15b0c5826355f6dbbdcb4b9b83cf5"; "Commits:
    e01930c00b686acec1617eaabae8652051243653 (parent 96ec82e), and its ledger commit
    dab0abdfe6517059288e1a8d25f3bfab94ecc156."
  MEASURED (the 12ar-GATEREAD final report, quoted): "Commit:
    26c5fd1c007479438c1a3ee86a3caf454486c27d (parent e01930c)"; "Ledger commit
    b767b7d48f56dbfe0ded7137238ac08f54939445"; "Commits:
    a649dedaa14f4e83f3187fe4d7360ca0f46d0476 (parent 26c5fd1), with ledger commit
    e6098d5fd2aada58e8c82d1efd204ff30ce1c622."
  READ (the architect's clone at origin main a649dedaa14f4e83f3187fe4d7360ca0f46d0476):
    12ar_open/brief_12ar_OPEN.md, 12ar_open/r886.txt and
    12ar_GATEREAD/brief_12ar_GATEREAD.md byte-identical to the architect's copies; in
    12ar_GATEREAD/12ar_GATEREAD.md, "J is one process, alive from 2026-12-19T21:08:07Z to
    this read, so its start lies before the ends of W1, W2 and W3 and after the end of W0."
    and "The mean of the three is 1085.87 s, and their spread (largest less smallest) is
    11.02 s. W1 is +12.84 s above that mean, and W3 is +25.82 s."; in
    12ap_close/band_computation.txt, "inputs under R864(a) (the last four standard gates on
    this host state that entered the series with nothing beside them, each as the ruling
    that accepted its report entered it; each read from its gate_wall.txt at full
    precision): 1114.38 (R859(c)); 1114.82 (R861(b)); 1142.38 (R863(c)); 1130.74
    (R876(a))", "mean 1125.581 s; x0.9 1013.023; x1.1 1238.139" and "rounded inward:
    1014–1238 s"; in docs/session-reports/tools/sl1_check.py, the check that compares the
    values file's band with the line "rounded inward" of the close directory's
    band_computation.txt.
  READ (the PI's messages stamped 2026-12-20 21:17 UTC and 2026-12-21 01:59 UTC, and the
    architect's messages they answer): his words in STATUS; the three options and the
    recommendation as put, quoted in (b).

R887(a) — The 12ar-OPEN final report is accepted as committed: item 0 96ec82e (Block 283;
  "A R885(c)" with its gloss, the rules file regenerated to 107 clauses; r885.txt and the
  lane-line copy; the brief file), ledger 45ec2e1; the evidence e01930c (the script's one
  run at the pinned bytes, one difference, the one predicted; the gate; twenty-three
  files, none held out), ledger dab0abd. Its finding 1 is an error of the architect's: the
  brief predicted a temp_root line the script prints only when the root has moved. Its
  finding 3 is accepted: the texts a brief carries between markers, and the brief file,
  are written by a program from the session's transcript of the paste, and a brief may
  order it. Findings 4, 5 and 6 are accepted as reported.
R887(b) — The two gates: the PI's ruling, in his word "1". As put, each on one line:
  ----- BEGIN the three options and the recommendation as put -----
  1. **Both confounded.** Each stays in the series with the job named and leaves the mean. The 12aq-OPEN gate's earlier entry as clean (R881(b)) is amended by the new ruling; the old block is not edited. The 12ar band is recomputed on the box without it. By my arithmetic from the plan's series it returns to 1014–1238 s, the figure the 12ap closeout recorded, and both gates are still inside it.
  2. **Only the 12ar-OPEN gate confounded.** R881(b) and the 1022–1248 s band stand. The cost is that the same job beside two gates is treated two ways, on the argument that 12.84 s is within the clean gates' own spread.
  3. **Neither confounded.** The job is recorded beside both and both enter the mean. The cost is that the band's mean then carries a one-way push of 13–26 s.
  I recommend 1. *Confidence: moderately high.* The rule sorts by what ran beside a gate, not by how large the effect was, and the same job ran beside both. Nothing is re-run and no gate fails either band.
  ----- END the three options and the recommendation as put -----
  The gate of 12ar-OPEN, 1163.77 s, is a standard gate and enters this host state's
  series, its fifteenth, as confounded: J, a batch job of another lane that the read-out
  12ar_GATEREAD/12ar_GATEREAD.md describes, ran through its whole window. The gate of
  12aq-OPEN, 1151.70 s, stays the fourteenth and is confounded from this ruling, by the
  same job; R881(b)'s "with nothing beside it" is amended by this clause, and Block 279 is
  not edited (R102). Neither enters a mean. This is a case R864(a)'s lines did not settle,
  ruled for these two gates and for a gate that J, or a job of J's kind, runs through; it
  adds no line to R864(a).
R887(c) — The band in force for the rest of session 12ar is 1014–1238 s. With (b), the
  last four standard gates on this host state that entered the series with nothing beside
  them are the four of 12ap_close/band_computation.txt, and its committed lines, quoted
  above, are the computation under R864(a); nothing is computed again. This clause records
  the band and does not choose it. Both gates of (b) are inside it. R885(b)'s 1022–1248 s
  is superseded as the band in force and stays as recorded: 12aq_close/band_computation.txt
  is not edited, and where sl1_check.py compares a values file's band with that file's
  line, the value to supply is still that line's.
R887(d) — The 12ar-GATEREAD final report is accepted as committed: item 0 26c5fd1 (Block
  284; r886.txt; the brief file), ledger b767b7d; the read-out a649ded, ledger e6098d5.
  Its finding 1 is an error of the architect's: the brief placed the nightly logs under
  ~/logs, and they are in the repository's own ignored logs/ directory. Findings 2 to 5
  are accepted. Finding 6 is a reading: the disk traffic of the 2026-12-20 nightly's
  window and of the 12ar-OPEN gate's is not attributed.
R887(e) — Carried. To the tools list, with the launcher's snapshots: the gate's snapshots
  list a process only where its command line holds one of five words or it is among the
  first lines of top, and J was in neither list before a gate; until that is changed, a
  brief that launches a gate carries its own read of long-running jobs of other lanes.
  For the PI with that change: whether R864(a) names this kind of job, in his words. To
  the cross-lane items and Run 7's confounder statement: a job of J's kind beside a run.
  The 12ar closeout's band_computation.txt lists the series with both gates of (b) as
  confounded. The count for session 12ar so far: one stop (R886(a)); three errors of the
  architect's (R886(c); (a); (d)). This ruling states no standing rule and changes none.
===== END r887.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ar-CHECKLIB] — tools build (R878(b) step 2, R884(c)): eight tested
  check operations added to checklib.py, each with controls in checklib_controls.py that
  fail as planted before it counts as proven. Item 0 first (R887 as Block 285; this brief
  committed as pasted). STOP for the architect.
PURPOSE: Until now every item-0 and tree check has been written by hand, and the census
  12aq_CENSUS/12aq_CENSUS.md lists twenty faults in such checks' own mechanics. This build
  gives a check tested parts to be written from. Code task, tools only: no engine, test,
  script, spec or codebook change; no gate; no model call; no live write. No adoption: no
  standing rule is stated here, and no brief is required to use the library yet.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ar-OPEN and 12ar-GATEREAD, continuing. If this block as pasted
  does not end with the line STOP-12AR-CHECKLIB, it arrived cut off: write nothing and say so.
SKILL: none (repository tools; no deployed service)
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 285 appended by the tool; nothing else);
  12ar_open/r887.txt (new); checklib.py and checklib_controls.py; a new directory
  12ar_CHECKLIB/ (brief_12ar_CHECKLIB.md at item 0; 12ar_CHECKLIB.md,
  controls_before_12ar_checklib.txt and controls_12ar_checklib.txt at step 6);
  ~/scratch/12ar-checklib/ (new; every scratch repository and replay clone lives under it);
  the claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): sl1_check.py, sl1_check_controls.py,
  sl1_values_template.json and every other tool (not one byte); read_diff and everything
  checklib.py holds at HEAD below its docstring (kept byte for byte, as one run); the three
  rules files; every earlier evidence directory; the held files (not opened, not listed by
  ls, not hashed by this brief); every clone under ~/scratch but those this brief makes; no
  pytest run and no file under tests/, engine/, scripts/ or analysis/.

WHAT THIS COMMIT DOES TO THE SCRIPT'S ADOPTION (R883(b), clause 4, quoted): "A change to
  either file suspends adoption until every control has failed as planted on the new bytes
  and a ruling names the new hashes." Step 6's commit changes checklib.py, so from it
  sl1_check.py is not run as an open's or a closeout's check until that is done. This brief
  does not run sl1_check_controls.py and names no new pin. That is the next brief's and a
  ruling's; the report says so in its first lines.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/; a tool is named by its file name under
  docs/session-reports/tools/. The read-out's form is 12aq_SL1FIX/12aq_SL1FIX.md's and the
  controls tables' is 12aq_SL1FIX/checklib_controls_12aq_sl1fix.txt's, with the deltas this
  brief states. Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste (R887(a)); the transcript
  is read only and nothing else under its directory is opened.

TIMING: valid from issue. The issue time is the PI's message stamp, Sunday 2026-12-20 17:59
  America/Los_Angeles (UTC-08:00), which is 01:59 UTC on Monday 2026-12-21; it is that stamp
  and not a reading of the box's clock. Valid outside the day's window (R812(a)). Inside a
  window, or within 30 minutes before one opens, at step 0: STOP, write nothing. Within 15
  minutes of an opening no commit is made, and no step is started that cannot end before it:
  hold with the work on disk and resume after 10:35 UTC. The block's transcribed date is the
  item-0 commit's UTC date, read by date -u straight before the render and rendered again
  if the commit would land on another date; its made date is the ruling's own, 2026-12-21.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ar-GATEREAD final report, quoted): "Commits:
    a649dedaa14f4e83f3187fe4d7360ca0f46d0476 (parent 26c5fd1), with ledger commit
    e6098d5fd2aada58e8c82d1efd204ff30ce1c622. Both are level."
  READ (the architect's clone of origin main at a649dedaa14f4e83f3187fe4d7360ca0f46d0476):
    R1. The plan: sha256 2b8234f86790b0b339c1b2d661eae9af5271f8ed7a6d15efa3926c59924bc046,
        28965 lines, last line "The decision log in this file ends at R886.".
    R2. The tools: checklib.py
        2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; checklib_controls.py
        acaf75f5fc316cabf6dbb1e9f16de9a1538a8784f79377c2c71959e07cfe8ac4; sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162;
        sl1_check_controls.py
        035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c. The list of record
        of the held files: 12aq_close/held_files_close.txt
        ff2783013cec409cbedfbb18d44e529b20e261300d3061a97392fd74b5816d9a.
    R3. checklib.py's docstring, of read_diff: "It runs no command, opens no file, writes
        nothing and imports only the standard library; every per-use value comes from its
        arguments (R742(b))." checklib_controls.py's usage: "checklib_controls.py --work
        <empty directory under ~/scratch>", and "exit 0 only then".
    R4. R884(c), in 12aq_open/r884.txt: "adds the eight operations to
        docs/session-reports/tools/checklib.py, each with a control in checklib_controls.py
        that fails on a known bad input before the operation counts as proven. The scan
        takes the held files' paths from the list of record and opens none of them."
    R5. 12aq_CENSUS/12aq_CENSUS.md, under "Ways that can pass wrongly on a stated input":
        "`ls-files --others --exclude-standard` never sees a git-ignored file."; "`run()`
        without `check=True`, and a shell `-z "$(…)"` test, read a failed git command as
        "nothing changed"."; "Staged names read with `--name-only` do not tell an added file
        from a modified or deleted one."; "A scan's own-lane test by `startswith`, with no
        boundary, counts `evidence-engine-x` or any `scratch/12…` path as this lane's.
        scan_d12 also always exits 0."; "A negative control that is skipped when there is
        nothing to hold out, or a filter self-test that is printed but not asserted, proves
        nothing on that run." Its step-2 table is the list of the faults; this brief names
        a fault by its ruling.
    R6. No file under tests/ names checklib or docs/session-reports/tools (the architect's
        search), which is why no gate is run.
    R7. The architect's dry run of item 0 on a copy of that tree: the append printed
        "appended Block 285 (R887): +102" and --check-plan "Block 285 (R887):
        byte-identical True; generated 13426 B, plan 13426 B"; the plan then had
        29067 lines and 4656309 bytes. Readings; the box's figures govern.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is a649dedaa14f4e83f3187fe4d7360ca0f46d0476, proved by git cat-file -e, the tree
        clean and level with origin after a fetch; the plan at R1's values; the tools and
        the list at R2's.
    B2. claude-config is level with its origin after a fetch and clean but for other lanes'
        pending ledger rows; e6098d5fd2aada58e8c82d1efd204ff30ce1c622 is HEAD or an ancestor
        of it, and each commit after it is another lane's that removes no row of this lane
        and leaves this lane's lane lines as they are (R663(b) read with R834(b)).
    B3. checklib_controls.py, as it stands, run with --work on an empty directory under
        ~/scratch/12ar-checklib/, exits 0 on the library as it stands (step 2's base).
  INFERRED — expectation (report a mismatch, continue):
    X1. R7's figures. X2. git on the box is 2.43.0, the version the controls table of
        12aq-SL1FIX names; another version is a reading.

CONTRACT (steps, in order; evidence under ~/scratch/12ar-checklib/):

  STEP 0 — date -u against TIMING; B1 to B3.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ar_open/r887.txt: the lines between Section 1's markers, taken from this paste by
        program, one write, hashed straight after against Section 1's hash (R738(b)). A
        mismatch = STOP (R739(b)).
    1b. ~/scratch/12ar-checklib/block285.json: tag R887; transcribed = the commit's UTC
        date; item "item 0 of the 12ar-CHECKLIB brief"; beside "the brief file it orders";
        made_by PI; made_date 2026-12-21; session 12ar; sentence form model, followed
        "12ar-CHECKLIB brief"; prev_ends R886; and the two values between the markers, each
        without the eight leading spaces, on one line:
        ----- BEGIN 285 report -----
        the PI's words "Read first, rule after. A small read-only brief now, then one ruling for both gates" and "1", and the 12ar-OPEN and 12ar-GATEREAD final reports (12ar-OPEN item 0 `96ec82e2a0e4051827b1279ae9b464839ff98845`, evidence `e01930c00b686acec1617eaabae8652051243653`; 12ar-GATEREAD item 0 `26c5fd1c007479438c1a3ee86a3caf454486c27d`, read-out `a649dedaa14f4e83f3187fe4d7360ca0f46d0476`)
        ----- END 285 report -----
        ----- BEGIN 285 report_short -----
        the PI's words "Read first, rule after. A small read-only brief now, then one ruling for both gates" and "1", and the 12ar-OPEN and 12ar-GATEREAD final reports (12ar-OPEN item 0 96ec82e, evidence e01930c; 12ar-GATEREAD item 0 26c5fd1, read-out a649ded)
        ----- END 285 report_short -----
        Render to stdout and read the header as one sentence; --append; --check-plan. A
        refusal = STOP, nothing committed.
    1c. 12ar_CHECKLIB/brief_12ar_CHECKLIB.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AR-CHECKLIB line, one trailing newline, written once; sha256,
        bytes and lines straight after (R784(g)(v)).
    1d. The item-0 check, written new by hand from what this item 0 adds and removes (the
        library is not yet built): it appends one block to the plan and adds two files; it
        removes nothing. No filter over a diff's lines; bytes, git's own name-status and
        numstat, and blob ids; values computed; per-commit values from its arguments
        (R742(b)); no held file opened. (i) git diff --cached --name-status lists exactly
        three paths: M the plan; A 12ar_open/r887.txt; A 12ar_CHECKLIB/brief_12ar_CHECKLIB.md;
        git status --porcelain shows those three and nothing else, ignored files not
        examined and said so. (ii) HEAD's plan is, byte for byte, the start of the staged
        plan; in the bytes after it one line begins "**Block ", for 285 and R887; no line
        begins "*Dated " and none is a six-cell "| INT-" row; the last line is "The decision
        log in this file ends at R887."; --check-plan prints "byte-identical True" and exits
        0; the numstat read into the evidence. (iii) r887.txt has Section 1's sha256 and the
        brief file 1c's. (iv) the three rules files, every tool, and every file 12ar_open/
        and 12ar_GATEREAD/ hold at HEAD have HEAD's blob ids. (v) two negative controls on
        scratch copies: (ii)'s start test given HEAD's plan with one byte changed reports
        false; (i)'s set test given a fourth path reports false. One that does not fail =
        UNPROVEN = STOP.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on 26c5fd1c007479438c1a3ee86a3caf454486c27d's. Push; level. The
        ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md alone
        staged, subject and trailers (R680(b)), other lanes' rows it carries counted and
        named (R654(d)); push; level. A failing or crashing check = STOP (R705(d), R763(c)).

  STEP 2 — The cases first, before any line of an operation is written.
    checklib_controls.py is extended, its usage and its seven diff-reader cases and their
    refusals kept as they are. For each operation O1 to O8 of step 3 it builds its cases in
    scratch repositories and files of its own under --work and holds three kinds:
    (g) good inputs, on which the operation must report that the thing holds;
    (b) known bad inputs, on which it must report that it does not hold, or refuse: the
        control that must fail as planted. Step 3 names the least set for each operation;
        CC adds any it finds and says so;
    (w) for each way of record that R5 or the census's fault table names as passing wrongly,
        that way run on a bad input and shown to pass, beside the operation's own answer,
        as the table of 12aq-SL1FIX shows F1, F2 and F3 beside the reader.
    Run on checklib.py as it stands at HEAD: every row of O1 to O8 reads "not built", the
    seven cases and the refusals hold as before, the exit is 1. The table is saved as
    ~/scratch/12ar-checklib/controls_before_12ar_checklib.txt. A row of O1 to O8 that reads
    anything but "not built" here = STOP.

  STEP 3 — The eight operations, in checklib.py. Contract, not code: names, signatures and
    layout are CC's, stated in the read-out.
    Terms for all eight:
    T1. Standard library only. No command runs and nothing is read or written when the
        module is imported; sl1_check.py's import of it is unchanged in effect.
    T2. Every per-use value comes from the operation's arguments (R742(b)). No typed total,
        no position carried from another file, no value taken from an earlier check.
    T3. An operation answers exactly or refuses. What it cannot read exactly it refuses, by
        raising with its reason; it never returns a partial reading and never reads a
        failure as "nothing". A git command that exits other than 0 is a refusal.
    T4. Each answer is a result that says whether the thing holds, what was expected, what
        was found and the difference between them, and prints as lines fit for an evidence
        file.
    T5. Only O1, O2 and O3 run git: reading commands only, each named in the operation's
        docstring, with paths taken NUL-separated and optional locks off. Their controls
        prove, by the bytes of .git/index and a listing of the repository before and after,
        that the operation wrote nothing (R822).
    T6. No operation opens a file it was not given. O8 opens none of the held paths.
    T7. read_diff and everything below the docstring at HEAD stays byte for byte, as one
        run. The module docstring is rewritten to describe all nine operations; its sentence
        on running no command is then true of read_diff, O4, O5, O6 and O7 and is said of
        them.
    O1. The staged set, with each file's status. The staged (status, path) pairs, renames
        not detected, equal a declared list; both differences reported. At every call it
        first proves itself: the declared list with one invented path more must read
        "does not hold", else it refuses. Bad inputs, at least: one path more; one fewer;
        the right path with the wrong status, added for modified; a deleted file; a path
        with a space and one with a character outside ASCII. Way shown wrong: names only,
        on the wrong-status input (R5).
    O2. Nothing else changed. Beyond a declared set of paths, nothing is staged, modified,
        deleted or untracked, every untracked file listed and not only its directory.
        Ignored files are a required argument of two values, examined or not examined, and
        the result says which; under "not examined" it says that ignored files were not
        looked at. Bad inputs, at least: an untracked file in a new directory; a tracked
        file modified and not staged; a declared path staged and then changed again in the
        working tree; a file git ignores, found when examined; a directory that is not a
        repository, refused. Ways shown wrong: the listing that leaves ignored files out,
        on the ignored-file input; a command run without reading its exit status, on the
        not-a-repository input (R5).
    O3. Files unchanged, by blob id. Each declared file, and every file under each declared
        directory, has in the index and in the working tree the blob id and the mode HEAD
        has; a file added under a declared directory, or deleted from it, does not hold.
        git status is not used (it cannot speak for a path git ignores). Bad inputs, at
        least: a change in the working tree only; in the index only; a file added under a
        declared directory; a file deleted; a mode changed. T5's no-write proof carries
        R822.
    O4. Append-only, and insertion, by bytes. (a) The old bytes are the start of the new;
        the appended bytes are returned; an old text that does not end in a newline and is
        continued on its last line does not hold, with that reason. (b) The new text is the
        old with one run of a declared number of whole lines put in, and nothing else
        changed; the lines are returned, and where, by the line before and the line after;
        where equal neighbours make more than one place possible, every place is reported
        and the answer holds, the content being the same. Bad inputs, at least: one byte
        changed inside the old part; two runs put in; a run put in and a line removed; a
        run of the wrong number of lines. Way shown wrong: the appended text measured from
        the old text's length when a line above it changed (R769).
    O5. Lines of a kind, counted before and after. The kind is declared as one of: a
        whole-line start; a whole line; a table row by the start of its first cell and its
        number of cells, where a pipe written "\|" inside a cell is not a cell's end
        (R656(b)). It takes the old text, the new text and the declared change, and holds
        when new less old equals it. Bad inputs, at least: a row with an escaped pipe in a
        cell; a line that begins "*Dated " and is not of the longer declared start (R838);
        a change of two where one was declared. Ways shown wrong: cells counted by a plain
        split on the pipe, on the escaped-pipe row; a typed total, on a text one line
        longer.
    O6. A row found by its content. By its whole first cell, never a start of it (the id
        INT-i12-4 does not find INT-i12-41), and, where declared, by its number of cells
        (R716(b)). Found exactly once, else refused with the number found. It returns the
        row's text; a line number is never how the row is known. Bad inputs, at least: an
        id that is the start of another id; one id on two rows of different cell counts,
        found with the count declared and refused without it; the id absent; the row after
        lines were put in above it. Way shown wrong: the row sought at HEAD's line number
        after an insertion above (R838).
    O7. A labelled value read from a file's text. The label is declared whole and stands at
        a line's start, followed by a declared separator. Exactly one line carries it, else
        refused with the number found (R879). The value is returned as text, less the
        separator and the line's end. Bad inputs, at least: the label absent, where a
        longer or different label is present ("script sha256" for "sl1_check.py sha256");
        the label on two lines; the label only in the middle of a line; an empty value,
        refused. Way shown wrong: a pattern search that takes the first match, on the
        two-line input.
    O8. A scan for literals or paths, with an explicit boundary rule. Needles are sought in
        the texts or the path lists given. The boundary rule is a required argument: none;
        or no letter or digit beside, so that an underscore, a hyphen, a dot, a slash and
        the text's two ends are boundaries (R882); or, for paths, whole components, so
        that evidence-engine does not match evidence-engine-x (R5). Every hit is returned
        with where it is. At every call it first proves itself on a control text with a
        planted needle, which it must find, else it refuses (R5). An empty needle is
        refused. For the held files it takes the path of the list of record, reads the
        list, never a listed file, and uses the listed paths as needles against the staged
        paths and the texts given. Bad inputs, at least: a needle beside an underscore
        (R882); a needle at a text's first and last characters; evidence-engine-x under the
        whole-components rule; a needle inside either kind of quotation mark (R777). Way
        shown wrong: a word-boundary pattern, on the underscore input. Its held-list
        control uses a list of its own in the record's row form, whose listed paths do not
        exist, and proves by a recorder over the opening calls that no listed path was
        opened; the real list is parsed for its rows only, and no path it lists is opened,
        listed or hashed.

  STEP 4 — The controls on the built library. checklib_controls.py, --work a new empty
    directory: every (g) row holds; every (b) row reads "does not hold" or "refused" as
    planted; every (w) row shows its way passing where the operation does not; T5's and
    O8's proofs hold; the seven cases and the refusals hold as before; exit 0. The table is
    saved as ~/scratch/12ar-checklib/controls_12ar_checklib.txt. A (b) row that holds, or a
    self-proof of O1 or O8 that can be skipped = that operation reads UNPROVEN = STOP,
    nothing committed.

  STEP 5 — A trial, read-only and outside the repository. In a clone of the repository made
    under ~/scratch/12ar-checklib/, the tree is set to this brief's item-0 commit's parent
    and that commit's changes are staged again. Step 1d's check is then written a second
    time from the operations alone, wherever one applies, and run there; its answers are
    set beside 1d's own, line by line. Where an assertion of 1d has no operation, it is
    listed as such. A difference between the two is a finding, reported, not a stop. Nothing
    is committed from the clone and the repository is not touched.

  STEP 6 — Commit (one evidence-engine commit, one ledger commit). Five paths: M checklib.py;
    M checklib_controls.py; A 12ar_CHECKLIB/12ar_CHECKLIB.md; A
    12ar_CHECKLIB/controls_before_12ar_checklib.txt; A
    12ar_CHECKLIB/controls_12ar_checklib.txt. The read-out: what each operation takes,
    returns and refuses; its cases by kind with each (b) and (w) row's fault named by its
    ruling; step 5's two columns and the assertions with no operation; what the eight do not
    cover; the new sha256, bytes and lines of both tools; the adoption paragraph above, as a
    fact. The step-6 check, by hand and with the operations beside it where one applies:
    the staged set is exactly the five with those statuses and nothing else is modified or
    untracked, ignored files not examined and said so; every line of HEAD's checklib.py
    below its docstring is in the new file as one run, byte for byte; sl1_check.py,
    sl1_check_controls.py and every other tool have HEAD's blob ids; the two tables are byte
    copies of their scratch sources; no staged file names a path under a home folder of
    another lane or a held file's path, read by O8 with its boundary rule stated; two
    negative controls, the set test given a sixth path and the one-run test given the old
    text with one byte changed, both report false. <check> && <commit>, one line, after one
    dry run. Push; level; the fingerprint compared once, IDENTICAL, by the command
    12aq_close/fingerprint_close.txt records; the ledger row as at 1e.

ACCEPTANCE GATES:
  G1. Item 0: one commit that passed 1d in one chain, both controls having failed as planted;
      r887.txt at the architect's hash; pushed, level; the ledger row.
  G2. Step 2's table: all eight "not built", the earlier cases holding, exit 1.
  G3. Step 4's table: every row as planted, exit 0; no operation UNPROVEN.
  G4. T1 to T7 each shown by a control or by the step-6 check, and said where.
  G5. Step 6: one commit of the five paths that passed its check in one chain; pushed, level;
      fingerprint IDENTICAL; the ledger row.

TESTS REQUIRED: the controls are the tests, written and run before the build (step 2) and
  after it (step 4). No file under tests/ is added: the tools are outside the engine's suite.

OUT OF SCOPE: sl1_check.py and its controls, and any run of them; a new pin or any ruling on
  adoption; the standing-rule line for the library; a full or declared item-0 checker; the
  census's four other operations (a tool run with its printed line read, the rules file's
  line pairs classed, hashes against values, values files); rewriting any check of record;
  any use of the library by another brief; the launcher's snapshots; a gate or any pytest
  run; any rules-file change; any dated line; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ar-checklib/ is the one
  place a helper or a control may write to or delete from (R658(c)). A check or a control
  that fails or crashes is a stop, and a corrected one runs only under a ruling (R705(d),
  R763(c)); a control that fails because its own case is wrongly built is that kind of stop
  too. A count arrived at by eye is said to be so.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand, and the adoption paragraph's fact. Then (0) step 0's lines. (1) item 0: the
  rendered header; r887.txt's and the brief file's sha256, bytes and lines; what the append
  and --check-plan printed beside R7's; the check's outputs and its two controls; the plan's
  new sha256, bytes and lines; the commit, its staged names, its ledger commit. (2) step 2's
  table in full. (3) each operation in four lines or fewer: what it takes, returns and
  refuses, and any term of T1 to T7 or of its own contract that CC read differently from the
  brief or could not meet, with the reason. (4) step 4's table in full, and the count of
  rows by kind. (5) step 5's two columns. (6) the step-6 check's outputs and controls; the
  new sha256, bytes and lines of checklib.py and checklib_controls.py; the commit, its
  staged names, its ledger commit; the fingerprint line. Then findings and CC's own
  departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false = STOP before item 0. A 1a mismatch, a refused render
  or append, or a check that fails, crashes or has an unproven control = STOP before its
  commit. A step-2 row of O1 to O8 that is not "not built", or an operation UNPROVEN at step
  4 = STOP, nothing committed. A term of the contract that cannot be met as written is not
  worked around: STOP before step 6 and report the term and the reason. X1 or X2 false, a
  step-5 difference, and a finding outside these steps are reported and the run continues.
  A spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start any other brief. Await the next brief or ruling in
  this session.
  STOP-12AR-CHECKLIB

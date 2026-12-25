CLAUDE CODE

TASK [evidence-engine 12ax-U2B] — a slow-lane unit under SL3 (R869(c)): U2B (R921(c)).
  verify_downloads stops clearing a paper's quality check and reports the replacement,
  and makes its hash without loading the parser module. Item 0: SL2's dated line for
  the 12ax-U2FIN report; this brief committed as pasted. Then the unit: the read before
  the edit, failing tests on the parent, the census of pins, the fix, the engine
  commit, the gate, the evidence. No row is marked or noted here. STOP for the
  architect.
PURPOSE: Mixed: one docs commit (item 0), one engine commit, one evidence commit. The
  engine change is engine/acquisition/verify_downloads.py and its tests, with the
  regenerated inventory if it drifts. No live write; no model call; no migration;
  verify_downloads is not run on the live review.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ax-OPEN through 12ax-U2FIN, continuing. If this block as
  pasted does not end with the line STOP-12AX-U2B, it arrived cut off: write nothing and
  say so. This block carries no ruling: the report before it is accepted by the dated
  line of step 1 (R872(a), R921(d)).
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ax_u2b, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (one dated line inserted above its last
  line; nothing else); engine/acquisition/verify_downloads.py;
  tests/test_u2_verify_downloads_replaced_pdf.py (its cases that pin the clearing,
  rewritten); a new file tests/test_u2b_verify_downloads_reports_a_replacement.py; any
  other test file the census (2c) finds pinning what this unit changes, each listed
  before its edit; docs/inventory/ (regenerated if it drifts, R725(c)); a new directory
  12ax_U2B/ (the brief file at item 0; the unit's evidence at step 4);
  ~/scratch/12ax-u2b/ (new); the claude-config ledger (one commit per evidence-engine
  commit); git push on both; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every tool (run, never edited); every other file
  under engine/, scripts/ and analysis/; review_specs/ and data/ (nothing read from the
  live database but by the fingerprint instrument; nothing under data/ created, moved,
  renamed or removed); every earlier evidence directory's files; ~/scratch/12ar-ctrl/
  (read, never edited); the held files (not opened); every process of another lane
  (read from /proc at step 3, never signalled); ollama.service (no model call). Both
  provider key names are set in the session's shell: no value is read, and every test,
  check and program of this brief is run with both removed from its environment
  (R896(c)); the gate's unit is given no variable but the one its launcher passes.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)).
  Forms, each a committed file, governed by this brief where they differ: for the gate
  and the hold-out reads, 12ax_open/brief_12ax_OPEN.md's steps 3a to 3d and 4a; for the
  pushes and the evidence commit, 12ax_U2/brief_12ax_U2.md's step 4; for the unit's
  evidence files, 12ax_U2/'s own. Read from the rules file before step 0, whole:
  R872(a) and R696(b). Readings of R864(a) the rules file does not hold, for the facts
  step 3 reports: R917(b) and R919(b), as 12ax_U2/brief_12ax_U2.md states them. A chain
  in which a later command must not run after a failed one is joined with && throughout
  or is one script file under its own bash (R913(c)).
  Other lanes (R922(d)): at every step, a state of claude-config or of the shared
  ledger that another lane's ordinary work has changed is a reading, classed and
  reported, and the work goes on: pending rows of any lane, another lane's commits, and
  a row of this lane's that another lane's commit has carried, which is then this
  lane's ledger commit for it, accepted as found. What stops there is only a ledger
  row of this lane removed or altered, or this lane's lane lines not standing
  (R663(b)). A generate or a model load in the gate's window stays a stop: a standing
  rule orders it (R696(b)), and this brief does not change it.

TIMING: valid from issue. The issue time is the PI's message stamp, Friday 2026-12-25
  11:49 America/Los_Angeles (UTC-08:00), which is 19:49 UTC on Friday 2026-12-25; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 90 minutes before
  one opens, STOP at once, write nothing and say so. The gate must exit before the next
  opening: if step 3 cannot launch by 30 minutes before it, its hold included, STOP
  before step 3 with the engine commit made and not pushed, and report. Inside a
  window, and in the 15 minutes before one opens, no commit or push is made and nothing
  is written in the repository's working tree. Every date and opening is read from
  date -u. The report gives the clock at step 0, at the engine commit, at the gate's
  launch and exit and at the last commit.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ax-U2FIN final report, as resumed, quoted; wrapped lines joined):
    "12ax-U2FIN is finished as resumed and nothing stopped.";
    "Commit: e98d3c29f7fac0a08c5093b58d94ff6278719e90, 30 files, all A.";
    "Ledger: fa5da5f576c77a35cc3403d63cc375085dfd1852. Staged: PROJECT_LEDGER.md, one row of this lane and none of another."
  READ (the architect's clone of origin main at e98d3c29f7fac0a08c5093b58d94ff6278719e90):
    R1. Its parent is 2e47ea18b75b89a49e3c18c01590f4328e9cfee2, whose parent is
        3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609. The plan: sha256
        a43427d13c62c94b463b763648dc17c992ba6d71de4203e663694e94fa7b7099, 5324067 bytes,
        33548 lines, last line "The decision log in this file ends at R922.", last block
        320. In it 320 lines begin "**Block ", 277 begin
        "The decision log in this file ends at R", 37 begin "*Dated " and 5 begin
        "*Dated line, no note (R869(c), SL2), ". There is no 12ax_U2B/.
    R2. The architect's dry run of item 0 on a copy of that tree, the brief file a
        stand-in: the dated line of step 1 went in directly above the plan's last line;
        the plan then had 33549 lines and 5324296 bytes, the whole file with its line
        ends, sha256 b74e430a0db41617eb52e7f000120f8fc8bc77c4a0c9d0c7e847e24aed2fba6b, and
        ended "The decision log in this file ends at R922."; git diff --numstat read 1
        and 0. The terms of step 1's check were run on it through checklib.py at the
        pinned bytes and held: O1 on the two paths; O2; O4's insertion of one line; O5,
        37 to 38 and 5 to 6 for the two dated kinds and no change for "**Block " or the
        "ends at" lines; O3 over the files it names. Its three controls did not hold,
        as planted. NOT RUN as the box will run it: the needle read. Readings.
    R3. At that commit engine/acquisition/verify_downloads.py is
        da11d009a7213a1f71394117c2b50169022ca575ae55e168a1b2a069f908663b and
        tests/test_u2_verify_downloads_replaced_pdf.py
        0e849a497cb33f38d70d36b5d1e1999c5b7baa5ee97f822a7008421b08b077e5. Read by the
        architect, U2's diff of the first whole: the def _compare_with_stored_hashes
        holds "from engine.parsers.pdf_parser import compute_pdf_hash" inside it and
        returns two lists, replaced as (path, paper_id, status, whether the check is to
        be cleared) and unchecked as (path, paper_id, status); verify_downloads builds
        "to_clear = {pid for _, pid, _, cleared in replaced if cleared}" before its
        first write and, under "if pid in to_clear:", runs an UPDATE of papers that
        sets pdf_quality_check_status, pdf_ai_language, pdf_ai_content_type and
        pdf_ai_confidence to NULL; its printed REPLACED lines end in
        "cleared", "would be cleared" or "no confirmation to clear"; its summary's
        "replaced_files" entries have four elements; the module's docstring and the
        def's docstring each say a quality check is cleared. The test file holds
        thirteen ids in twelve defs, among them test_k1, test_k2, test_k3, test_k7,
        test_k8, test_k9, test_k11 and
        test_a_file_that_cannot_be_hashed_clears_nothing. The architect ran no test
        and wrote no code: every red and green below is a prediction from that
        reading.
    R4. 12ax_U2/gate_12ax_u2/collected_ids.txt holds 3869 ids, thirteen of them in
        tests/test_u2_verify_downloads_replaced_pdf.py. The gate of record for counts
        and ids is that gate (R921(b)): collected 3886, selected 3869, 3868 passed, 1
        xfailed, 17 deselected. The band in force is 1041–1271 s (R918(b)). The
        durations a gate is set against are
        12ax_open/gate_12ax_open/durations_12ax_open.txt (R919(b), R921(b)).
  INFERRED — BLOCKING (verify; false = STOP):
    B1. At step 0: HEAD is e98d3c29f7fac0a08c5093b58d94ff6278719e90, proved by git
        cat-file -e (R783(d)), the tree clean and level with origin after a fetch, one
        worktree; the plan at R1's values; the two files of R3 at R3's hashes; the
        needle list ~/scratch/12ar-ctrl/needles_other_homes.txt present with at least
        one line; no gate-* unit loaded; in claude-config, no ledger row of this lane
        removed or altered since fa5da5f576c77a35cc3403d63cc375085dfd1852 and this
        lane's lane lines standing.
    B2. At 2a, before any edit: the contract D1 to D6 can be met by changing only
        engine/acquisition/verify_downloads.py and tests; and R3's reading of that
        file holds. A contract line that cannot be met so, or that contradicts another
        or R921(c), = STOP before any edit, with the lines that show it.
    B3. At 2b: N1 and N2 are red on the parent because the four fields are NULL after
        the run. Either green on the parent = STOP before the edit.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's figures, each printed beside the box's.
    E2. The other cases of 2b are red on the parent as 2b predicts.
    E3. The census finds pins of the clearing only in
        tests/test_u2_verify_downloads_replaced_pdf.py, and no documentation line
        outside the changed file that states a clearing.
    E4. No def the engine commit changes or adds is reached by a seed of
        12ap_RELANE/reach_12ap_relane.py, run at the engine commit into scratch. A
        reached def = STOP before the gate, the engine commit not pushed.
    E5. The gate's wall time is inside 1041–1271 s.
    E6. The inventory is in sync at step 0, and in sync after the edit with or without
        a regeneration.

CONTRACT (steps, in order; evidence under ~/scratch/12ax-u2b/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1;
    claude-config's state read and classed (FORM, "Other lanes"); 12ax_U2B/ and
    ~/scratch/12ax-u2b/ absent, the second then made; inventory --check (E6); the
    fingerprint compared, IDENTICAL.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. The dated line (R872(a)), by program from the marker lines below: the one line
        between them, without its eight leading spaces, inserted directly above the
        plan's last line; one line added and none removed; the plan's last line as
        before.
        ----- BEGIN the dated line -----
        *Dated line, no note (R869(c), SL2), 2026-12-25, session 12ax:* the 12ax-U2FIN final report (item 0 `2e47ea18b75b89a49e3c18c01590f4328e9cfee2`; evidence `e98d3c29f7fac0a08c5093b58d94ff6278719e90`) is accepted; nothing to decide.
        ----- END the dated line -----
    1b. 12ax_U2B/brief_12ax_U2B.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AX-U2B line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported; not edited after (R784(g)(v)).
    1c. The item-0 check, written from the library (R890(c)); it opens no held file.
        O1: the staged set is exactly two, M the plan and A
        12ax_U2B/brief_12ax_U2B.md; O2 over them. O4's insertion: the staged plan is
        HEAD's with one run of one line put in; it is asserted that it holds, not that
        the place is one; by hand, the line put in is 1a's, and the line after it is
        the plan's last. O5, each kind a tuple: lines beginning "*Dated " change by
        one; lines beginning "*Dated line, no note (R869(c), SL2), " by one; lines
        beginning "**Block ", lines beginning
        "The decision log in this file ends at R", six-cell rows whose first cell
        begins "INT-" and the line "## Decision log" by none. O3 by files: the three
        rules files, the tools, 12aa_SETUP/rules_glosses.json and every file 12ax_U2/
        holds at HEAD. O8, the whole-components rule, with B1's needle list and no
        other needle, over the dated line, the brief file and the two paths; a hit
        whose whole token the record does not hold = STOP. Negative controls on
        scratch copies: O1 given a third path does not hold; O4's insertion given
        HEAD's plan with two lines put in does not hold; O5 for the SL2 kind given a
        declared change of two does not hold; the needle read with one needle's own
        text planted reports a hit. One that does not fail = UNPROVEN = STOP.
    1d. <check> && <commit>, one line (R720(c)), after one dry run; the message built
        from the staged set, modelled on the record's last item 0 that carried a dated
        line and no block. Push; level. Then the ledger row the hook wrote, as
        12ax_U2/brief_12ax_U2FIN.md's step 1 words the ledger step.

  STEP 2 — U2B (one engine commit, not pushed until the gate is green).
    The contract, R921(c) made exact. "The four fields", "a checked status" and the
    kinds SAME, REPLACED and UNHASHED are 12ax_U2/brief_12ax_U2.md's.
    D1. No run of verify_downloads, dry or not, writes pdf_quality_check_status,
        pdf_ai_language, pdf_ai_content_type or pdf_ai_confidence of any paper. The
        UPDATE that sets them to NULL, and what feeds only it, are gone.
    D2. An entry of the summary's "replaced_files" is (file name, paper id, the paper's
        status or None): three elements. "replaced", "unchecked" and "unchecked_files"
        are as built, and so is every other key.
    D3. The printed REPLACED line of a paper at a checked status says that the file
        matches no stored hash, and that its status, named, was made of the file it
        replaced and is left as it is. For a REPLACED paper at no checked status it
        says that the file matches no stored hash and that the paper has no quality
        check. The lines are the same in a dry run. The two headings stand.
    D4. The hash is made by a def of verify_downloads.py itself: SHA-256 over the
        file's whole bytes, read in chunks. The file imports nothing from
        engine.parsers, at its top or inside a def. A file that is gone when it is
        hashed raises, as built.
    D5. The module's docstring, the docstring of verify_downloads and any comment of
        the file that states a clearing are corrected to what D1 and D3 say, naming
        R921(c). The sentences on pdf_path and pdf_hash stand as they are.
    D6. Everything else of 3d0bbda stands: what a stored hash is; the three kinds;
        which papers are listed as unchecked; the hashing before the first write; the
        asset rows written as before; the dry run changing no row.
    2a. The read before the edit: engine/acquisition/verify_downloads.py whole;
        tests/test_u2_verify_downloads_replaced_pdf.py whole. B2, each answer's line
        quoted. A STOP here leaves item 0 standing.
    2b. The failing tests, in tests/test_u2b_verify_downloads_reports_a_replacement.py,
        on a database and a folder the test makes under tmp_path, with the helpers of
        the U2 test file imported or copied; each docstring names its contract line
        and R921(c). Cases, with the prediction for the parent:
        N1 (D1): a paper at HUMAN_CONFIRMED with a parsed row for bytes A, whose file
           holds other valid bytes B. After a run its four fields are as before.
           Red: the parent clears them.
        N2 (D1): the same at AI_CHECKED, the three AI fields set. As before. Red.
        N3 (D1; the loop of the 12ax-U2 stop report's finding 1): N1's paper, two
           runs one after the other. After each, its four fields are as before, and
           each run's "replaced_files" names it. Red.
        N4 (D2): N1's run returns one entry in "replaced_files", of three elements,
           the file name, the paper id and HUMAN_CONFIRMED; a REPLACED paper with no
           status gives None as the third. Red: four elements.
        N5 (D3): the printed REPLACED line for N1's paper names HUMAN_CONFIRMED and
           says it is left as it is; no printed line holds the word "cleared". Red.
        N6 (D4): in a fresh interpreter, started by the test with both provider key
           names removed from its environment, a run of verify_downloads over a
           folder with one REPLACED paper ends with engine.parsers.pdf_parser not
           among the loaded modules. Red: the parent imports it inside the def.
        Run on the parent with --basetemp under ~/scratch/12ax-u2b/ (R703(j)): each
        case's result named beside its prediction and saved, in the form of
        12ax_U2/b0_parent_acceptance.txt. B3; E2.
    2c. The census of pins (R722(a), R724(a), R725(b)), before the edit: every test
        under tests/ that asserts the four fields NULL after a run, a fourth element
        of a "replaced_files" entry, or a printed line that states a clearing; and
        every line of docs/architecture/, CLAUDE.md and the changed file that states
        one. Each listed with its line, in the form of 12ax_U2/census_u2.txt. A
        pinned test is rewritten keeping its purpose (R724(a)): its id is kept where
        its name is still true of what it then asserts, and where its name states
        the clearing it is renamed, the old id listed as removed and the new one as
        added. K10 of that file, that the hash compared is the value
        compute_pdf_hash gives, stays and stays green. A false line in the changed
        file is corrected; one elsewhere is reported and not edited.
    2d. The fix, D1 to D6 and nothing more; the census's pins rewritten; inventory
        --check, and docs/inventory/ regenerated in this commit if it drifts, as
        3d0bbdaf0b2ae27b1b8c3bc5155faef0fb808609 did it. Both test files of this unit
        green, and the three older test files of verify_downloads green, run with
        --basetemp under scratch. Then E4. The engine commit, one line
        <tests> && <commit>, its message naming U2B and R921(c), with the numstat;
        not pushed.
    2e. The pin: a statement, from the code, that no element of R539's list changes
        (R608), in the form of 12ax_U2/pin_statement_u2.txt.

  STEP 3 — The gate, on the engine commit, in the form of 12ax_open/brief_12ax_OPEN.md's
    steps 3a to 3d, with these in place of its own: the scratch directory
    ~/scratch/12ax-u2b/; evidence_dir ~/scratch/12ax-u2b/gate_12ax_u2b/, session_name
    12ax_u2b, its unit gate-12ax_u2b; the beside file beside_12ax_u2b.txt, every
    section of 12ax_U2/beside_12ax_u2.txt, each written into the file before the step
    ends, the read of the journal's text for pytest and an encode among them, its
    output kept in scratch; ref_ids
    docs/session-reports/session-12/12ax_U2/gate_12ax_u2/collected_ids.txt and
    ref_durations
    docs/session-reports/session-12/12ax_open/gate_12ax_open/durations_12ax_open.txt.
    Required: exit code 0; no failed and no errored test; 1 xfailed and 17 deselected;
    every id of the reference collected, or accounted for by the census as renamed or
    removed, each such id listed; every id the reference lacks is one of this unit's
    new or renamed ids, each listed; the collected, selected and passed counts equal
    to 3886, 3869 and 3868 moved by exactly those additions and removals, the
    arithmetic shown. A load or a generate in the Ollama journal between launch and
    exit = STOP (R696(b)); the requests in the window are written to
    ollama_window_12ax_u2b.txt in the form of 12ax_U2/ollama_window_12ax_u2.txt
    whether or not it stops. A red is classed as R746(c) orders; any other red =
    STOP. The wall time against 1041–1271 s is measured and, outside it, reported and
    not re-run (R864(a)); the facts for the accepting ruling as that brief's 3d lists
    them, each on a line of its own. On any STOP here the engine commit stays
    unpushed.

  STEP 4 — The pushes and the evidence commit, in the form of 12ax_U2/brief_12ax_U2.md's
    step 4, in 12ax_U2B/ with this unit's names: the parent run; the census; the pin
    statement; the reach read; the gate's nineteen files in gate_12ax_u2b/;
    gate_launcher_stdout.txt; hold_snapshot.txt; beside_12ax_u2b.txt;
    ollama_window_12ax_u2b.txt; and 12ax_U2B.md, the unit's read-out, which states D1
    to D6 each beside the lines that meet it and the case that tests it, and lists
    each test id removed, renamed or added. The two hold-out reads of
    12ax_open/brief_12ax_OPEN.md's 4a over every file this step would stage, with
    ~/scratch/12ax-u2b as the scratch root and that step's four controls; a file held
    out stays in scratch and is reported by name, sha256, bytes and lines. The step-4
    check from the library, as that step has it. Push; level; the fingerprint
    compared, IDENTICAL; the ledger rows.

ACCEPTANCE GATES:
  G1. Step 0: B1 held; inventory in sync; fingerprint IDENTICAL.
  G2. Step 1: one commit that passed its check in one chain, its four controls having
      failed as planted; exactly one new dated line, above the plan's last line;
      pushed, level; the ledger row.
  G3. Step 2: B2 held before the edit; N1 and N2 red on the parent; every case of both
      files green at the engine commit; the census's pins listed and rewritten;
      inventory in sync; no changed def reached; the pin statement written.
  G4. Step 3: the gate green, every id accounted for, the counts' arithmetic shown, no
      load or generate in its window, inside the band or reported outside it; the
      beside file whole.
  G5. Step 4: both hold-out reads' controls behaved; nothing outside Touched changed;
      pushed, level, fingerprint IDENTICAL; the ledger rows.

OUT OF SCOPE: marking, closing or noting INT-j12-8 or any other row; any clearing, or any
  other write to the four fields, by any rule; a column or a migration; any change to
  what a stored hash is, to the three kinds, to which rows the asset UPDATE writes or
  to matching and naming; the parser, verify_hashes, the quality check, its page and
  its importer; download_papers; running verify_downloads on the live review, with or
  without its dry-run flag; the expected-nightly file for the new engine tree, which is
  the closeout's; any documentation line outside the changed file; any ruling on how
  the gate enters the series; any edit to a tool; any rules-file change; any plan line
  but the dated line; deleting or moving anything under ~/scratch; killing or
  signalling any process; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ax-u2b/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)); a measurement that crashes before it computes anything may be run again and
  is reported. A count arrived at by eye is said to be so; a computed one is quoted
  from its output. A line number is a reading; a place is known by its quoted line. A
  proof that files are unchanged never uses git status on a path git ignores. This
  repository's files and the report name no unit, worktree or project of another lane;
  the shared ledger names its lanes by design. TIMING's 90 minutes, D1 to D6, N1 to N6
  and the gate's required lines are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clocks TIMING names. Then (0) B1 as held or not, claude-config's
  state as classed, E6's output. (1) item 0: the dated line as inserted with the lines
  before and after it; the brief file's sha256, bytes and lines; R2's figures each
  beside the box's; the check's result lines, the needle read's count of hits, the
  hand assertions named, the four controls' lines; the commit, its staged names, its
  ledger commit. (2) U2B: B2's answers with their lines; the parent run, each case's
  result beside its prediction; the census, each pin with its line and what was done,
  and each id removed, renamed or added; the diff's numstat and the changed, added and
  removed defs by name; D1 to D6 each with the line that meets it; the tests' results
  at the engine commit; the reach read; the pin statement; the engine commit's full
  hash. (3) the gate: the beside file whole; the hold; what the launcher prints; the
  journal start line; the collection and summary lines; the ids' accounting and the
  counts' arithmetic; the wall time beside the band; durations; the Ollama journal's
  requests in the window by endpoint; the facts for the accepting ruling, each on a
  line of its own. (4) the pushes and the evidence commit: each hold-out read's
  control lines and counts, each held-out file; the staged set; the commit and the
  ledger commits; the last fingerprint line. Then findings and CC's own departures,
  numbered, each with its quoted line, anything in R1 to R4 or E1 to E6 the box
  contradicts among them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: B1
  before item 0; B2 before any edit; B3 before the edit. A check that fails, crashes or
  has an unproven control = STOP before that commit. A reached def (E4), a red the
  census does not class, a count or id the unit does not account for, or a generate or
  model load in the gate's window = STOP with the engine commit unpushed. An
  expectation mismatch (E1 to E3, E5, E6), a file held out, a beside read unproven, a
  state another lane has changed, and a pre-existing finding outside U2B are reported
  and the run continues. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not start another unit, a closeout or any other brief.
  Await the next brief or ruling in this session.
  STOP-12AX-U2B

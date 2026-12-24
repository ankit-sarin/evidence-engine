CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R916; not in the decision log)
================================================================================

R916 accepts the 12aw-U1 final report, carries the PI's rulings on its gate, on its
finding 1 and on four documentation lines, and makes the unit U1B. It is transcribed at
item 0 of the brief below, by transcribe_ruling.py, as Block 314. Below are two marker
lines, each a whole line: the first begins "===== BEGIN" and the second begins
"===== END", and each names r916.txt. The lines between them, exclusive of those two,
are the byte content of r916.txt. Write the file by program from those lines exactly:
same characters, same line breaks, one trailing newline. Never retype it. The architect's
independent hash (R684(e)): r916.txt: sha256
90bef952ab9e37096157d7387b43ef20a431ce6cdfa2941369b3cfea3e9af3ea, 8730 bytes with its
line ends, 111 lines, one trailing newline. The ruling holds four marker lines of its
own, inside R916(b) and R916(c), each beginning with two spaces and five hyphens; they
are lines of the file, and neither of this section's two marker lines is one of them.

===== BEGIN r916.txt =====
RULING [evidence-engine 12aw-R916] — the 12aw-U1 final report accepted; the PI's rulings:
  U1's gate, 1175.99 s, enters the series with nothing beside it; the name match U1
  built is narrowed now, by one follow-up unit, U1B; four documentation lines are
  updated with it; one more error of the architect's
STATUS: PI ruling, 2026-12-24 UTC, session 12aw, on architect recommendation, on the PI's
  words "1A 2A" and "Update them unless they belong to another lane" and the 12aw-U1
  final report (item 0 58e2d24ceed977b64a0585f246bc1fa2629677fe; engine commit
  da7131064344f57942f5a3f18b8aa98e6a3ef03d; evidence
  300fa2d2e982783c06b326d58967a07a508679e5). Transcribe at item 0 of 12aw-U1B by
  transcribe_ruling.py, in the block after R915's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aw-U1 final report, quoted):
    "U1 is built, its gate is green, and everything is pushed.";
    "Engine commit: da7131064344f57942f5a3f18b8aa98e6a3ef03d.";
    "Evidence commit: 300fa2d2e982783c06b326d58967a07a508679e5, pushed and level.";
    "Ledger: c929a6b, 8f39514, eaeaa52, one row each and no foreign rows.";
    "Summary: 3846 passed, 17 deselected, 1 xfailed, 2 warnings in 1174.06s; exit 0.";
    "Ids: only-gate 12, all from the new test file; only-ref 0. The third package's seven are already in the reference.";
    "Wall time (E5 held): 1175.99 s, inside 1029–1257 s.";
    "No full suite and no encode of another lane was seen, and other lanes' other test runs total 0 s as sampled.";
    "Other lanes' 38 short service units began and ended inside the window, 11.1 s together. Three more began in it with no end line by 60 s after the exit.";
    "Ollama journal, launch to exit: no entries, so there are no requests to count by endpoint."
  READ (the architect's clone at origin main 300fa2d2e982783c06b326d58967a07a508679e5): its
    parent da7131064344f57942f5a3f18b8aa98e6a3ef03d, whose parent is
    58e2d24ceed977b64a0585f246bc1fa2629677fe, whose parent is
    2be8bb1997f7cf940049232853461f3c47dc45d5, a straight chain; 12aw_U1/brief_12aw_U1.md
    byte-identical to the architect's copy, sha256
    61e502c9aabad3878d7625365fae8d0a40f9efd8029e3ea734e16f895f3076af;
    12aw_U1/gate_12aw_u1/gate_wall.txt reading "wall: 1175.994336160 s" and its
    collected_ids.txt holding 3847 lines; engine/acquisition/verify_downloads.py, sha256
    5c8d48aa630f5596f288e3ef69edd56ce5f620b6cab87adcb84251ea35d5bb00, holding in
    _match_file_to_paper "id_match = re.match(r"^([0-9]+)_", stem)" and in
    verify_downloads "verified_pids = {pid for _, pid in valid}" and
    "all_covered = verified_pids | already_success_pids"; and the four lines (e) names,
    each present once in its file.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry and to the architect's sentence
    that the fourth of the four lines is in his file.
  INFERRED — BLOCKING (verified at the unit's read, before any edit; false = STOP): that
    (d)'s contract can be met inside _match_file_to_paper and verify_downloads and
    their tests, and that the cases its brief calls red fail on the parent for the
    reason given.

R916(a) — The 12aw-U1 final report is accepted as committed: item 0 58e2d24 (Block 313;
  r915.txt; the brief file), ledger c929a6b; the engine commit da71310, ledger 8f39514;
  the evidence 300fa2d (twenty-seven files), ledger eaeaa52. One file was held out by
  the path read and stays in ~/scratch/12aw-u1/, unedited: b0_parent_acceptance.txt,
  the parent's run, whose own paths pytest had shortened; it joins the held files at
  the next closeout's list and is not opened. Its results stand in the committed
  read-out. The report's five departures are accepted. Its finding 4 is a reading: a
  path stored wrongly before U1 stays until a run finds a valid file for its paper.
  The first paste of the U1 brief stopped at step 0 on TIMING with nothing written;
  it is counted as one stop, upheld. The lane's timing as the report gives it: step 0
  at 19:22:56 UTC, the engine commit at 19:27:00, the gate from 19:27:26 to 19:47:02,
  the last commit at 19:48:20.
R916(b) — The gate: the PI's ruling, in his words "1A 2A", on decision 2 as put, each on
  one line:
  ----- BEGIN decision 2 as put -----
  - **A. Enter it with nothing beside it (recommended).** The next band moves to about 1040–1270 s (my arithmetic; the closeout computes it).
  - **B. Enter it as confounded.** The band stays 1029–1257 s; eleven of twenty-three gates are then set aside.
  *Confidence: moderately high* on A. One caution: the host showed more disk wait than at the morning gate (11.7% against 3.9%), cause unknown.
  ----- END decision 2 as put -----
  In it "my" is the architect. What is ruled: option A. The 12aw-U1 gate, 1175.99 s,
  is a standard gate on main at da71310, 3847 tests selected, green, its ids
  accounted for by the unit's twelve new ones, inside the band in force. No full
  suite and no encode of another lane ran beside it, no test run of another lane was
  seen, and it was not launched at a hold's bound. The 38 short service units of
  other lanes inside its window, 11.1 s together, do not make this gate confounded:
  a ruling on this gate only, which changes no word of R864(a). It enters this host
  state's series, its twenty-third member, with nothing beside it. The series has
  twenty-three members, ten confounded. The band for the next session is the
  closeout's to compute under R864(a). From here the gate of record for counts and
  ids is 12aw_U1/gate_12aw_u1/: 3864 collected, 3847 selected, 3846 passed, 1
  xfailed, 17 deselected.
R916(c) — The name match: an error of the architect's, the seventh of this session, and
  the PI's ruling, in the same words, on decision 1 as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Narrow it now, as one small follow-up unit (recommended).** The id form is accepted only when the whole name equals the canonical name the tool itself builds for that paper (id, author and year). The tool can still read back its own files; a publisher's name no longer matches. It costs one more unit of about half an hour.
  - **B. Leave it for the later unit that compares a PDF with its paper.** No work now, but a known wrong-paper path sits on main until that unit is ruled and built, and it needs three more design decisions first.
  - **C. Revert U1.** This removes the new risk and brings back the two defects U1 fixed.
  *Confidence: high* on A.
  ----- END decision 1 as put -----
  The error: the U1 brief's C2 had the matcher read a name that is digits, then an
  underscore, then anything, as a paper's id, so a file a publisher or a person named
  that way is taken as that paper's, renamed and recorded, where before U1 it was
  unmatched (the report's finding 1). What is ruled: option A. Until U1B has landed,
  verify_downloads is not run on the live review.
R916(d) — U1B, a slow-lane unit under SL3, by the brief below: failing tests first, on
  the parent; then the fix, inside _match_file_to_paper and verify_downloads; then a
  gate. The id form is matched only where the file's whole name is the canonical name
  of the paper its leading number names; every other name of that shape is unmatched.
  With it, two calls of the architect's, not put to the PI. One: a paper is counted
  as having a PDF only where a file is recorded for it in the run or its
  download_status was already success, so a paper with two valid files and none
  recorded is counted as missing (the report's finding 3). Two: "conflicts" counts
  papers and "conflict_files" has one entry a file, as built, and a test now says so
  (finding 2).
R916(e) — The four documentation lines of the report's finding 5, on the PI's words
  "Update them unless they belong to another lane". All four are lines of this
  repository's own files, none another lane's: two in docs/architecture/modules.md,
  one in docs/architecture/pipeline.md and one in CLAUDE.md, the PI's file, for which
  his words are the approval of that one line's change (R859(d)). Each is replaced
  whole in U1B's engine commit by the text the brief carries, written by the
  architect to what the code does after U1B. No other line of those files changes,
  and HK-ARCH's remainders are not touched.
R916(f) — No row is marked by the U1B brief: INT-j12-7's close, the notes on INT-j12-8
  and the lane note on INT-i12-77 (R915(b)) follow its report. No standing rule is
  stated or changed. The count for session 12aw so far: one stop, upheld; seven
  errors of the architect's; two gates, one confounded and one with nothing beside
  it; three rulings of the PI's.
===== END r916.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aw-U1B] — a slow-lane unit under SL3 (R869(c)): U1B (R916(d)),
  which narrows the name match U1 built and corrects one count, with four documentation
  lines (R916(e)). Item 0: R916 as Block 314; r916.txt; this brief committed as pasted.
  Then the read, failing tests on the parent, the census, the fix, the engine commit,
  the gate, the evidence. No row is marked or noted here (R916(f)). STOP for the
  architect.
PURPOSE: Mixed: one docs commit (item 0), one engine commit, one evidence commit. No live
  write; no model call; no migration; verify_downloads is not run on the live review.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12aw-U1, continuing. If this block as pasted does not end
  with the line STOP-12AW-U1B, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12aw_u1b, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 314 appended by the tool; nothing
  else); 12aw_U1/ (one new file, r916.txt; no file already there is changed);
  engine/acquisition/verify_downloads.py; a new file
  tests/test_u1b_verify_downloads_exact_name.py; tests/test_u1_verify_downloads_name_and_path.py
  and tests/test_verify_downloads.py where the census (2c) finds a pin, each listed
  before its edit; docs/architecture/modules.md (two lines), docs/architecture/pipeline.md
  (one line) and CLAUDE.md (one line), as 2e states and no further; docs/inventory/
  (regenerated, R725(c)); a new directory 12aw_U1B/; ~/scratch/12aw-u1b/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both; one
  standard gate.
  STOP / DO NOT TOUCH: as 12aw_U1/brief_12aw_U1.md's list, with ~/scratch/12aw-u1b/ in
  the place of its scratch directory and ~/scratch/12aw-u1/ added to what is read and
  never edited; every line of CLAUDE.md and of the two architecture files but the four
  2e names; the rules files.

FORM: 12aw_U1/brief_12aw_U1.md, whole, a committed file of this session (sha256
  61e502c9aabad3878d7625365fae8d0a40f9efd8029e3ea734e16f895f3076af): its PATHS and FORM
  paragraph, its step 0, its step 1, its steps 2a to 2e, its step 3, its step 4, its
  constraints, its report format and its contradiction handling govern here, each with
  the values this brief gives in place of its own. Where this brief and that one differ,
  this one governs. Names in place of its own throughout: 12aw_U1B/ for 12aw_U1/ as the
  unit's directory; ~/scratch/12aw-u1b/; the unit gate-12aw_u1b, session_name 12aw_u1b,
  evidence_dir ~/scratch/12aw-u1b/gate_12aw_u1b/; beside_12aw_u1b.txt; 12aw_U1B.md.

TIMING: as that brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-24 11:59 America/Los_Angeles (UTC-08:00), which is 19:59 UTC on Thursday
  2026-12-24; the block's made date is the ruling's own, 2026-12-24.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aw-U1 final report, as R916 quotes it in Section 1):
    "Evidence commit: 300fa2d2e982783c06b326d58967a07a508679e5, pushed and level.";
    "Ledger: c929a6b, 8f39514, eaeaa52, one row each and no foreign rows."
  READ (the architect's clone of origin main at 300fa2d2e982783c06b326d58967a07a508679e5):
    R1. The plan: sha256 74b5e2fd06a3fbedce855e36f46b4ebc6c52f0aae81c12c1d9857fae66a1ee5d,
        5179530 bytes, 32579 lines, last line "The decision log in this file ends at R915.",
        last block 313. In it 313 lines begin "**Block ", 270 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12aw_U1/ holds
        twenty-eight files and no r916.txt; there is no 12aw_U1B/.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-24 and
        the brief file a stand-in: r916.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 314 (R916): +122" and
        --check-plan
        "Block 314 (R916): byte-identical True; generated 15134 B, plan 15134 B"; the plan
        then had 32701 lines and 5194664 bytes, the whole file with its line ends, sha256
        a2a4fb0864e305ac5ce1581060505f605a60b78bb9298bcb34194f91795e9f4a (it holds the
        date), and ended "The decision log in this file ends at R916."; git diff --numstat
        read 122 and 0. Every term of the item-0 check was run on it through checklib.py
        at the pinned bytes and held, O3 over forty-three files, and O3 given the
        directory 12aw_U1/ did not hold; the four controls did not hold, as planted. NOT
        RUN as the box will run it: the needle read, run with a stand-in list. Readings.
    R3. engine/acquisition/verify_downloads.py is
        5c8d48aa630f5596f288e3ef69edd56ce5f620b6cab87adcb84251ea35d5bb00. Read by the
        architect: _match_file_to_paper holds "id_match = re.match(r"^([0-9]+)_", stem)"
        and returns the leading number's paper, as "id_prefixed", where that number is a
        selected paper's id; verify_downloads builds paper_index from rows that hold each
        paper's authors and year, names a paper's file with canonical_filename(pid,
        paper["authors"], paper["year"]), and holds
        "verified_pids = {pid for _, pid in valid}" and
        "all_covered = verified_pids | already_success_pids".
        tests/test_u1_verify_downloads_name_and_path.py is
        c90ad0cfd71644f4272f786d7edb900210b7a9e39632c6629ce6f277eec328ac and its K2 calls
        the matcher with a paper index that holds an id alone;
        tests/test_verify_downloads.py is
        a9688a4a6fa721ef7a2a65a34c8f8103e7bb050232a4a4797f955af2cf700020. The architect
        ran no test and wrote no code: every red and green below is a prediction.
    R4. The four lines of 2e, each present once: docs/architecture/modules.md
        (717e8e746be2e94481ebaae4958fae698bebe296f67741c220eca59770acc1c5) holds one line
        with "EE-{nnn}_{Author}_{Year}.pdf" and one line that begins
        "- `verify_downloads(review_name, pdf_dir, dry_run)`";
        docs/architecture/pipeline.md
        (c746e46ce5081dc470f348def7633fd6c4ced6eaa846f9095c62e9ae2123c517) and CLAUDE.md
        (c3683ae849ac18f757858ef2f1f552621d03fcb6fa53c5cbc9fa10a903f1b25a) each hold one
        line with "EE-{nnn}_{Author}_{Year}.pdf". tests/test_architecture_modules_doc.py
        checks modules.md's entries against files and reads none of these lines' text.
    R5. The gate of record (R916(b)): 12aw_U1/gate_12aw_u1/, collected 3864, selected
        3847, 3846 passed, 1 xfailed, 17 deselected; its collected_ids.txt
        (f08d48719dc1545a91d3ea7319c67cb7f1e639d1ad4fb99c37f99daf66340646, 3847 lines) and
        durations_12aw_u1.txt
        (3a44d14cec71223a85d5a0a6bea109479596d0a962a10babf963c44dac6d8ef5) are this
        gate's two references. The band in force is 1029–1257 s.
  INFERRED — BLOCKING (verify; false = STOP):
    B1. At step 0: HEAD is 300fa2d2e982783c06b326d58967a07a508679e5, proved by git
        cat-file -e, the tree clean and level, one worktree; the plan at R1's values; the
        files of R3 and R4 at their hashes; claude-config level and clean but for other
        lanes' pending ledger rows, eaeaa52 HEAD or an ancestor of it, each later commit
        classed; the needle list present; no gate-* unit loaded.
    B2. At 2a, before any edit: N1 to N5 can be met by changing only
        _match_file_to_paper and verify_downloads, with new defs in that file if wanted,
        and their tests; R3's reading holds. A contract line that cannot be met so, or
        that contradicts another or U1's C1 and C3 to C8, = STOP before any edit.
    B3. At 2b: M1 and M4 are red on the parent for the reason given. Either green on the
        parent = STOP before the edit.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's figures, each beside the box's. E2. The other cases of 2b as predicted; one
    that is not is reported with its reason, and the build continues if the case still
    tests its contract line. E3. The census finds K2 of U1's test file and no other
    pin. E4. No def the engine commit changes or adds is reached by a seed of the reach
    program, run at the engine commit; a reached def = STOP before the gate, the engine
    commit not pushed. E5. The gate's wall time is inside 1029–1257 s.

CONTRACT (evidence under ~/scratch/12aw-u1b/):

  STEP 0 — as the form's step 0, with B1.

  STEP 1 — Item 0, as the form's step 1, with these values: the ruling file
    12aw_U1/r916.txt, from Section 1; Block 314, tag R916, prev_ends R915, item
    "item 0 of the 12aw-U1B brief", made_date 2026-12-24, session 12aw, sentence form
    model, followed "12aw-U1B brief", its metadata file ~/scratch/12aw-u1b/block314.json;
    the brief file 12aw_U1B/brief_12aw_U1B.md, through the STOP-12AW-U1B line; the staged
    set exactly three, M the plan, A 12aw_U1/r916.txt, A 12aw_U1B/brief_12aw_U1B.md; O5's
    two changing kinds from 313 and 270, each by one, the last line
    "The decision log in this file ends at R916."; O3 by files over the three rules
    files, the tools, 12aa_SETUP/rules_glosses.json and every file 12aw_U1/ holds at
    HEAD (it gains one, and by directory O3 does not hold); the commit message modelled
    on 58e2d24ceed977b64a0585f246bc1fa2629677fe's. The three values between the markers,
    each without the four leading spaces, on one line:
    ----- BEGIN 314 beside -----
    r916.txt and the brief file it orders
    ----- END 314 beside -----
    ----- BEGIN 314 report -----
    the PI's words "1A 2A" and "Update them unless they belong to another lane" and the 12aw-U1 final report (item 0 `58e2d24ceed977b64a0585f246bc1fa2629677fe`; engine commit `da7131064344f57942f5a3f18b8aa98e6a3ef03d`; evidence `300fa2d2e982783c06b326d58967a07a508679e5`)
    ----- END 314 report -----
    ----- BEGIN 314 report_short -----
    the PI's words "1A 2A" and "Update them unless they belong to another lane" and the 12aw-U1 final report (item 0 58e2d24; engine commit da71310; evidence 300fa2d)
    ----- END 314 report_short -----

  STEP 2 — U1B (one engine commit, not pushed until the gate is green).
    The contract, R916(d) made exact. "The canonical name" is U1's C1.
    N1. The matcher reads the id form only where the file's whole name is the canonical
        name of the paper whose papers.id its leading digits are, built from that
        paper's own authors and year as the run holds them. Its match type stays
        "id_prefixed". Every other name that is digits, an underscore and more is
        unmatched, as it was before U1. A bare number and an "EE-" name are read as now.
    N2. A consequence, stated and tested, not a defect: a file under a canonical name
        whose paper's author or year has since changed is unmatched and reported so; it
        is not renamed, and the paper's rows are left as they were.
    N3. A paper counts toward "total_with_pdf", and is left out of "still_missing" and
        of the printed lines that use them, only where this run records a file for it
        (in a dry run, would record one) or its download_status was success when the
        run began.
    N4. "conflicts" counts papers and "conflict_files" has one entry a file, as built.
    N5. Unchanged: U1's C1 and C3 to C8, and every other file's code.
    2a. The read before the edit: the changed file whole; U1's test file whole;
        12aw_U1/12aw_U1.md. B2, each answer's line quoted.
    2b. The failing tests, in tests/test_u1b_verify_downloads_exact_name.py, on a
        database and a folder under tmp_path, each docstring naming its contract line
        and its clause of R916. Cases, with the prediction for the parent:
        M1 (N1): "464_2019_Article_6893.pdf", with paper 464 selected and its canonical
           name another, is unmatched. Red: at the parent it is paper 464's.
        M2 (N1): a name that is a year, an underscore and a word, with a paper of that
           id selected, is unmatched. Red.
        M3 (N1): a paper's own canonical name is matched to it as "id_prefixed". Green.
        M4 (N1, a whole run): a folder that holds one valid file under a publisher's
           name whose leading number is a selected paper's id. After a run the file
           has its name and bytes, the paper's row is as it was, and the summary lists
           the file as unmatched. Red: at the parent it is renamed and recorded.
        M5 (N1): the folder of U1's K3 after one run: a second run matches both files
           and renames nothing. Green.
        M6 (N2): a file under a paper's canonical name, then the paper's year changed:
           a run leaves the file and the paper's rows as they were and lists the file
           as unmatched. Red.
        M7 (N3): a paper with two valid files of which C5 records none, not at success
           before the run: "still_missing" counts it and "total_with_pdf" does not.
           Red.
        M8 (N4): a paper with two valid files: "conflicts" is 1 and "conflict_files"
           has two entries. Green.
        Run on the parent with --basetemp under ~/scratch/12aw-u1b/; each result beside
        its prediction, saved as b0_parent_acceptance.txt. That file is written so that
        it holds no path beginning "/home/": short tracebacks, and paths given from
        the base directory; a file that the hold-out read still holds out is reported,
        as the form has it. B3; E2.
    2c. The census of pins, before the edit, as the form's 2c, for: a test that calls
        the matcher with an id-form name and a paper index without authors and year, or
        that expects a name of that shape matched which is not its paper's canonical
        name; a test that expects "total_with_pdf" or "still_missing" for a paper with
        nothing recorded; and every comment or docstring of the changed file that states
        the id form's rule or what those two counts hold. A pinned test is rewritten
        keeping its purpose, its id kept where it can be.
    2d. The fix, N1 to N5 and nothing more; the census's pins rewritten; the four
        lines of 2e; docs/inventory/ regenerated in this commit as da71310 did it,
        inventory --check in sync after. The new file's cases, U1's test file and
        tests/test_verify_downloads.py all green, with --basetemp under scratch. Then
        E4. The engine commit, one line <tests> && <commit>, its message naming U1B and
        R916(c), with the numstat; not pushed.
    2e. The four documentation lines (R916(e)), in the engine commit. Each old line is
        found by its content, present once, and replaced whole by the text between its
        markers, without the four leading spaces, on one line, written by program:
        in docs/architecture/modules.md, the one line that holds
        "EE-{nnn}_{Author}_{Year}.pdf":
    ----- BEGIN modules.md line one -----
    - `canonical_filename(paper_id, authors_json, year)` — `{papers.id}_{Author}_{Year}.pdf`; no stored identifier enters the name
    ----- END modules.md line one -----
        in the same file, the one line that begins
        "- `verify_downloads(review_name, pdf_dir, dry_run)`":
    ----- BEGIN modules.md line two -----
    - `verify_downloads(review_name, pdf_dir, dry_run)` — matches a file by a bare id, by its paper's own canonical name, or by a stored `EE-` identifier. Validates %PDF + ≥10 KB + no HTML. Records the path of the file it validated; reports a conflict where the canonical name is taken or a paper has two valid files
    ----- END modules.md line two -----
        in docs/architecture/pipeline.md, the one line that holds
        "EE-{nnn}_{Author}_{Year}.pdf":
    ----- BEGIN pipeline.md line -----
    3. **Verify/rename:** Match downloaded files to papers by a bare id, by the paper's own canonical name, or by a stored `EE-` identifier. Validate: %PDF header, ≥10 KB, no HTML error pages. Rename to canonical `{papers.id}_{Author}_{Year}.pdf`; a file already under its stored `EE-` name is kept, a taken name is never overwritten, and conflicts are reported. Update `papers.pdf_local_path` + `full_text_assets.pdf_path` with the path of the file that was validated
    ----- END pipeline.md line -----
        in CLAUDE.md, the one line that holds "EE-{nnn}_{Author}_{Year}.pdf":
    ----- BEGIN CLAUDE.md line -----
    - PDF verify/import: filename matching, canonical rename to `{papers.id}_{Author}_{Year}.pdf` (a file under its stored `EE-` name is kept), DB update with the validated file's path, conflicts reported
    ----- END CLAUDE.md line -----
        Before the write, each new text is set beside the code as fixed, and a clause
        the code does not bear out = STOP before the engine commit, the clause quoted
        (R903(c)). After it: git diff --numstat reads 2 and 2 for modules.md and 1 and 1
        for each of the other two, and each file but for its replaced lines is
        byte-equal to HEAD's, by a program.
    2f. The pin statement, as the form's 2e.

  STEP 3 — The gate, on the engine commit, as the form's step 3, with R5's two files as
    ref_ids and ref_durations, and these required: exit code 0; no failed and no errored
    test; 1 xfailed and 17 deselected; every id of the reference collected, or
    accounted for by the census as renamed or removed, each listed; every id the
    reference lacks one of this unit's new ids, each listed; the collected, selected and
    passed counts equal to 3864, 3847 and 3846 moved by exactly those, the arithmetic
    shown. On any STOP here the engine commit stays unpushed.

  STEP 4 — The pushes and the evidence commit, as the form's step 4, in 12aw_U1B/, with
    ~/scratch/12aw-u1b as the scratch root of the path read. Its O3 is by files over
    every file under engine/, tests/, scripts/, analysis/ and review_specs/, and
    docs/architecture/modules.md, docs/architecture/pipeline.md and CLAUDE.md, each at
    the engine commit's blob id.

ACCEPTANCE GATES:
  G1. Step 0: B1 held; fingerprint IDENTICAL.
  G2. Step 1: one commit that passed its check in one chain, its four controls having
      failed as planted; r916.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: B2 held before the edit; M1 and M4 red on the parent; every case of the
      three test files green at the engine commit; the pins listed and rewritten; the
      four lines replaced and nothing else of their files changed; inventory in sync;
      no changed def reached; the pin statement written.
  G4. Step 3: the gate green, every id accounted for, the arithmetic shown, no load or
      generate in its window, inside the band or reported outside it.
  G5. Step 4: the hold-out reads' controls behaved; nothing outside Touched changed;
      pushed, level, fingerprint IDENTICAL; the ledger rows.

OUT OF SCOPE: marking, closing or noting any row, and the lane note of R915(b); the
  match of a bare number or of an "EE-" name; any comparison of a PDF's content with its
  paper; parse_all_pdfs and every other reader of a file name; INT-j12-8's other
  findings and every other unit the read proposes; any other line of CLAUDE.md or of
  docs/architecture/, HK-ARCH's remainders among them; running verify_downloads on the
  live review; the expected-nightly file for the new engine tree, which is the
  closeout's; any ruling on how the gate enters the series; any tool, rules-file or
  plan line but item 0's; killing or signalling any process; either primer; any model
  call; /wrap.

FINAL REPORT FORMAT: as the form's, with M1 to M8 in the place of its cases, N1 to N5 in
  the place of its contract lines, and, after the census, the four documentation lines:
  each old line quoted, its file's numstat, and each new text's clauses beside the code
  lines that bear them out. Then STOP.

CONTRADICTION HANDLING: as the form's, with B1 to B3 and E1 to E5 of this brief; a clause
  of 2e's texts that the code does not bear out = STOP before the engine commit.

HANDBACK: Stop and report. Do not start another unit, a row note or any other brief.
  Await the next brief or ruling in this session.
  STOP-12AW-U1B

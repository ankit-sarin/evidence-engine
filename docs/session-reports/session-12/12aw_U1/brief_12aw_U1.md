CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R915; not in the decision log)
================================================================================

R915 accepts the 12aw-KEYREAD final report, carries the PI's four rulings on its read-out
and makes the unit U1. It is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 313. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r915.txt. The
lines between them, exclusive of those two, are the byte content of r915.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r915.txt: sha256
43ec84fb267d68fb213363b8756916ca8e39f4214f31f7526c4a81070f403c51, 9555 bytes with its
line ends, 116 lines, one trailing newline. The ruling holds eight marker lines of its
own, inside R915(b) to R915(e), each beginning with two spaces and five hyphens, and
lines with backticks between them; they are lines of the file, and neither of this
section's two marker lines is one of them.

===== BEGIN r915.txt =====
RULING [evidence-engine 12aw-R915] — the 12aw-KEYREAD final report accepted; the PI's four
  rulings on its read-out: papers.ee_identifier gets no writer; a PDF's canonical name
  is built on the paper's own id; the path recorded is the file that was checked;
  INT-i12-77 moves to the slow lane; one slow-lane unit made, U1; two more errors of
  the architect's
STATUS: PI ruling, 2026-12-24 UTC, session 12aw, on architect recommendation, on the PI's
  words "agree with your recommendations" and the 12aw-KEYREAD final report (item 0
  0876922ab7ed29a81fa55fe8493a09f21ee507c3; read-out
  2be8bb1997f7cf940049232853461f3c47dc45d5). Transcribe at item 0 of 12aw-U1 by
  transcribe_ruling.py, in the block after R914's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aw-KEYREAD final report, quoted; wrapped lines joined):
    "Check: ITEM0-CHECK PASS.";
    "B1, B2, B3 and B4 each held. The claude-config chain from 128525a was empty at step 0.";
    "Fingerprint: "IDENTICAL — schema, every table, and the overall hash all match."";
    "Ledger f887e51f2f9171090af657f18a9f7f2a82c3da53, one row, no foreign rows.";
    "Step-3 check: PASS. O3 covered 43 files, and O1 given one path more "holds False"."
  READ (the architect's clone at origin main 2be8bb1997f7cf940049232853461f3c47dc45d5): its
    parent 0876922ab7ed29a81fa55fe8493a09f21ee507c3, whose parent is
    1ea1bf9fe9611275900bb27f011bc70735de7a3e, a straight chain;
    12aw_KEYREAD/brief_12aw_KEYREAD.md byte-identical to the architect's copy, sha256
    4cfb3cf4f1a6deeacd1a0003d76ec1c93710126a1f91e0fb481bf1eff103cac9;
    12aw_KEYREAD/12aw_KEYREAD.md reading "R596(c)'s trigger: YES 1, NO 27, NOT-ESTABLISHED 1",
    "all papers: canonical names two or more papers would share: 18",
    "pdfs/: form 4 canonical, another EE-: 381", and in its D1
    "(b) `{papers.id}_Author_Year.pdf`, read back on the leading number. `parse_all_pdfs` already looks for `{pid}_*.pdf`. The matcher gains a form; `EE-` names stay on the stored column or are refused.";
    engine/acquisition/verify_downloads.py, sha256
    715e18e1919ae381399f5beb6d7d51194f2b2e39bab920469e31ff9269c2db47, read from its
    canonical_filename to its end, holding "ee_part = ee_identifier or "EE-000"",
    "if new_path.exists() and new_path != old_path:", "actual_path = pdf_dir / canon"
    and "if stem.isdigit():"; and no line under engine/, scripts/ or analysis/ outside
    that file that names canonical_filename or _match_file_to_paper.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the four decisions (b) to (e) carry.
  INFERRED — BLOCKING (verified at the unit's read, before any edit; false = STOP): that
    (f)'s contract can be met inside the three defs it names and their tests, and that
    each test (f) calls red fails on the parent for the reason given.

R915(a) — The 12aw-KEYREAD final report is accepted as committed: item 0 0876922 (Block
  312; r914.txt; the brief file), ledger 33909cd; the read-out 2be8bb1 (12aw_KEYREAD.md,
  its table and three programs), ledger f887e51. Its departures 1 to 3 are accepted.
  Two errors of the architect's in that brief, neither of which changed a result: X4
  expected every place at its old line on a comparison of two files only, and one
  place in a third file had moved; and 2e's words supposed that canonical_filename
  pads a number, which it does not. The read-out's findings in its section 8 are
  readings: no row is opened, noted or changed by this ruling, and each is set beside
  the inventory by the architect before a disposition is proposed. The lane's first
  timing is recorded as the report gives it: step 0 at 08:08:25 UTC and the last
  commit at 08:20:28 UTC, nothing held.
R915(b) — INT-i12-77's class and lane. The architect's call under R596(c), not put to the
  PI: the class is not lowered, one path's trigger being YES. The lane: the PI's
  ruling, in his words quoted in STATUS, on decision 4 as put, each on one line:
  ----- BEGIN decision 4 as put -----
  **4. Does INT-i12-77 move to the slow lane?** The lane list marks it fast and no ruling has moved it.
  - **A. Yes, the whole row (recommended).** Every unit of it waits on a design decision, and one unit shares a fix with the slow `verify_downloads` rows. The lanes become 138 slow and 64 fast.
  - **B. No; its importer units run as a fast package later.** That is faster in sessions, but these are design choices, which the fast lane was not meant to make unattended.
  ----- END decision 4 as put -----
  What is ruled: option A. INT-i12-77 needs slow handling and moves to the slow lane,
  whole (FL1). Its class and package are not changed. The lane list of record is not
  edited; the move is recorded by this clause and by a dated note at the item 0 that
  next writes row notes. The slow rows are then 138 and the fast 64, or 139 and 63
  with C38 counted slow (R901(d)), readings.
R915(c) — papers.ee_identifier: the PI's ruling, in the same words, on decision 1 as put,
  each on one line:
  ----- BEGIN decision 1 as put -----
  **1. Does `papers.ee_identifier` get a writer?** Nothing in the engine writes it; 648 papers have one and 9,391 do not. A new review has none, so every file name there would begin `EE-000`.
  - **a. Add a writer.** Two numberings continue, in every future review.
  - **b. No writer; nothing joins on it (recommended).** It stays a stored label of this review only.
  - **c. Retire it from file names, pages and workbooks.** This is the clean end state, but it changes human-facing pages now.
  ----- END decision 1 as put -----
  What is ruled: option b. No writer is built. No new join is made on the column and
  no new name is built from it. The joins and the pages that read it today are not
  changed by this clause: each is its own unit's.
R915(d) — The canonical name: the PI's ruling, in the same words, on decision 2 as put,
  each on one line:
  ----- BEGIN decision 2 as put -----
  **2. What form of PDF file name holds the paper's own id?** All 381 PDFs on disk carry an `EE-` number from the stored column.
  - **a. `EE-{papers.id}_Author_Year.pdf`.** One numbering for people and engine, but every file now on disk must be renamed first, with its stored path, on live data.
  - **b. `{papers.id}_Author_Year.pdf` (recommended).** No file is renamed, and the parser already looks for this form. Existing `EE-` names keep working through the stored column; the wrong-paper risk above stays open until the later unit that compares a PDF with its paper.
  - **c. Stored value where there is one, id form where there is none.** No rename, but two forms continue in new work.
  - **d. Both numbers in the name.** Longer names, and a file a person saves still has one.
  ----- END decision 2 as put -----
  What is ruled: option b, as put. The canonical name of a paper's PDF is its
  papers.id, an underscore, the first author's name and the year as they are built
  today, and ".pdf"; it is read back on the leading number. The architect's reading
  of "No file is renamed", stated to the PI beside this ruling: a valid file that is
  matched through the stored column and already bears the name HEAD's rule gives its
  paper is left under that name and recorded there, so no file now in the folder is
  renamed by this change. The match of an EE- name through the stored column stays as
  it is until the unit that compares a PDF with its paper.
R915(e) — The path recorded: the PI's ruling, in the same words, on decision 3 as put,
  each on one line:
  ----- BEGIN decision 3 as put -----
  **3. What is recorded when the canonical name is already taken by another file?**
  - **a. The file that was actually checked, under the name it has, with the conflict reported (recommended).** The stored path is always a file that passed; the name is not canonical and the bad file stays on disk.
  - **b. Nothing; the paper is reported as a conflict.** Nothing wrong is stored, but the paper stalls until a person acts, and there is no page for that yet.
  - **c. Move the invalid file aside.** The program then moves files on its own judgement.
  Where both files are valid, I would keep what is already recorded and report the conflict, not pick by file time.
  ----- END decision 3 as put -----
  In it "I" is the architect. What is ruled: option a, with its last sentence. The
  path stored for a paper is always that of a file this run validated, under the name
  the file has when the run ends. A name that is taken is never overwritten and the
  file under it is never moved; the conflict is reported.
R915(f) — U1, a slow-lane unit under SL3, by the brief below, for INT-j12-7 and for the
  first finding of INT-j12-8 (success recorded against a file just judged invalid):
  failing tests first, on the parent; then the fix, inside canonical_filename,
  _match_file_to_paper and verify_downloads of engine/acquisition/verify_downloads.py;
  then a gate. The contract is the brief's, written by the architect to (c), (d) and
  (e); where a paper has two valid files and neither is recorded, the brief's rule is
  the architect's design and not the PI's ruling. No row is marked by that brief: the
  marks follow its report. The other seven units the read proposes are not made, and
  its design choices D3 to D9 and D11 are not ruled.
R915(g) — No standing rule is stated or changed. The count for session 12aw so far: no
  stop; six errors of the architect's (R914(c), (a)); one gate, confounded (R914(b));
  two rulings of the PI's.
===== END r915.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aw-U1] — a slow-lane unit under SL3 (R869(c)): U1 (R915(f)), for
  INT-j12-7 and the first finding of INT-j12-8. Item 0: R915 as Block 313; r915.txt; this
  brief committed as pasted. Then U1: the read before the edit, failing tests on the
  parent, the census of pins, the fix, the engine commit, the gate, the evidence. No row
  is marked or noted here (R915(f)). STOP for the architect.
PURPOSE: Mixed: one docs commit (item 0), one engine commit, one evidence commit. The
  engine change is engine/acquisition/verify_downloads.py and its tests, with what the
  census of pins finds and the regenerated inventory. No live write; no model call; no
  migration; verify_downloads is not run on the live review.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12aw-OPEN and 12aw-KEYREAD, continuing. If this block as
  pasted does not end with the line STOP-12AW-U1, it arrived cut off: write nothing and
  say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12aw_u1, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 313 appended by the tool; nothing
  else); 12aw_KEYREAD/ (one new file, r915.txt; no file already there is changed);
  engine/acquisition/verify_downloads.py; tests/test_verify_downloads.py and a new file
  tests/test_u1_verify_downloads_name_and_path.py; any other test file the census (2c)
  finds pinning the old name form or the old recorded path, each listed before its
  edit; docs/inventory/ (regenerated, R725(c)); a new directory 12aw_U1/ (the brief
  file at item 0; the unit's evidence at step 4); ~/scratch/12aw-u1/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every tool (run, never edited); every other file
  under engine/, scripts/ and analysis/; review_specs/ and data/ (nothing read from the
  live database but by the fingerprint instrument; nothing under data/ created, moved,
  renamed or removed; no PDF of the review opened or renamed); every earlier evidence
  directory's files; ~/scratch/12ar-ctrl/ (read, never edited); the held files and the
  two held-out files of ~/scratch/12aw-open/ (not opened); every process of another
  lane (read from /proc at step 3, never signalled); ollama.service (no model call).
  Both provider key names are set in the session's shell: no value is read, and every
  test, check and program of this brief is run with both removed from its environment
  (R896(c)); the gate's unit is given no variable but the one its launcher passes.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)).
  Forms, each a committed file of this session or of the record, read where its step
  names it and governed by this brief where they differ: for item 0,
  12aw_KEYREAD/brief_12aw_KEYREAD.md's step 1; for the gate and the hold-out reads,
  12aw_open/brief_12aw_OPEN.md's steps 3a to 3d and 4a, as R914(c) reads them; for the
  unit's evidence files, 12ap_U42/'s (b0_parent_acceptance.txt, census_u42.txt,
  pin_statement_u42.txt, 12ap_U42.md). Read from the rules file before step 0, whole:
  R869(c), R864(a), R812(a), R805(f), R696(b) and R890(c); and from the decision log
  R724(a), R725(c), R746(c) and R608. A chain in which a later command must not run
  after a failed one is joined with && throughout or is one script file under its own
  bash (R913(c)).

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  00:25 America/Los_Angeles (UTC-08:00), which is 08:25 UTC on Thursday 2026-12-24; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 90 minutes before
  one opens, STOP at once, write nothing and say so; the 90 minutes are this brief's own
  bound, set so that the build and the gate fit before the opening. The gate must exit
  before the next opening: if step 3 cannot launch by 30 minutes before it, its hold
  included, STOP before step 3 with the engine commit made and not pushed, and report.
  Inside a window, and in the 15 minutes before one opens, no commit is made and
  nothing is written in the repository's working tree. Every date and opening is read
  from date -u. The block's transcribed date is the item-0 commit's UTC date; its made
  date is the ruling's own, 2026-12-24. The report gives the clock at step 0, at the
  engine commit, at the gate's launch and exit and at the last commit (R914(d)).

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aw-KEYREAD final report, as R915 quotes it in Section 1):
    "Ledger f887e51f2f9171090af657f18a9f7f2a82c3da53, one row, no foreign rows.";
    "Fingerprint: "IDENTICAL — schema, every table, and the overall hash all match.""
  READ (the architect's clone of origin main at 2be8bb1997f7cf940049232853461f3c47dc45d5):
    R1. The plan: sha256 ea478a547d5118264c9f35858ab02d8ade8c5a10cd3907d33d7579067681e103,
        5162557 bytes, 32452 lines, last line "The decision log in this file ends at R914.",
        last block 312. In it 312 lines begin "**Block ", 269 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12aw_KEYREAD/ holds
        six files and no r915.txt; there is no 12aw_U1/.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-24 and
        the brief file a stand-in: r915.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 313 (R915): +127" and
        --check-plan
        "Block 313 (R915): byte-identical True; generated 16973 B, plan 16973 B"; the plan
        then had 32579 lines and 5179530 bytes, the whole file with its line ends, sha256
        74b5e2fd06a3fbedce855e36f46b4ebc6c52f0aae81c12c1d9857fae66a1ee5d (it holds the
        date), and ended "The decision log in this file ends at R915."; git diff --numstat
        read 127 and 0. Every term of 1's check was run on it through checklib.py at the
        pinned bytes and held: O1 on the three paths; O2; O4's append, 16973 B and 127
        newlines; O5 on the six kinds, 312 to 313, 269 to 270, 37 to 37, 5 to 5, 219 to
        219 and 1 to 1; O3 over forty-five files, and O3 given the directory
        12aw_KEYREAD/ did not hold; the four controls did not hold, as planted. NOT RUN
        as the box will run it: the needle read, run with a stand-in list. Readings.
    R3. engine/acquisition/verify_downloads.py is
        715e18e1919ae381399f5beb6d7d51194f2b2e39bab920469e31ff9269c2db47 and
        tests/test_verify_downloads.py
        56d1a9c769fc39dda8adf9ff51cf26f9cd1ec0ce55e788323b578c7fdd0faa0a. Read by the
        architect from canonical_filename to the file's end: canonical_filename takes the
        stored identifier, the authors and the year, and holds
        "ee_part = ee_identifier or "EE-000""; _match_file_to_paper reads a bare number
        on papers.id by "if stem.isdigit():" and a name beginning "EE-" and digits on the
        stored column; verify_downloads skips a rename whose target exists, by
        "if new_path.exists() and new_path != old_path:", and then stores
        "actual_path = pdf_dir / canon" for every valid file; its summary's "renamed" is
        the length of the list of renames wanted, made or not. No line under engine/,
        scripts/ or analysis/ outside that file names canonical_filename or
        _match_file_to_paper; tests/test_verify_downloads.py calls canonical_filename
        four times and _match_file_to_paper six times. The architect ran no test and
        wrote no code: every red and green below is a prediction from that reading.
    R4. 12aw_KEYREAD/12aw_KEYREAD.md, its section on U1: the three defs are not reached
        by the reach table's three seeds; it reads
        "opens the live database, writes under data/, loads a model, needs a migration: no, no, no, no";
        the test file holds 42 ids in 12av_close/collected_ids_12av_close.txt. The gate
        of record for counts is
        12aw_open/gate_12aw_open/: collected 3852, selected 3835, 3834 passed, 1
        xfailed, 17 deselected. The band in force is 1029–1257 s (R913(b)).
  INFERRED — BLOCKING (verify; false = STOP):
    B1. At step 0: HEAD is 2be8bb1997f7cf940049232853461f3c47dc45d5, proved by git
        cat-file -e (R783(d)), the tree clean and level with origin after a fetch, one
        worktree; the plan at R1's values; the two files of R3 at R3's hashes;
        claude-config level and clean but for other lanes' pending ledger rows
        (R862(a)), f887e51f2f9171090af657f18a9f7f2a82c3da53 HEAD or an ancestor of it,
        each later commit classed; the needle list
        ~/scratch/12ar-ctrl/needles_other_homes.txt present with at least one line; no
        gate-* unit loaded.
    B2. At 2a, before any edit: the contract C1 to C8 can be met by changing only
        canonical_filename, _match_file_to_paper and verify_downloads, with new defs in
        that file if wanted, and their tests; and R3's reading of the three defs holds.
        A contract line that cannot be met so, or that contradicts another, = STOP
        before any edit, with the lines that show it.
    B3. At 2b: K3 and K4, the two cases that are the rows' own findings, are red on the
        parent for the reason this brief gives. Either green on the parent = STOP
        before the edit.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's figures, each printed beside the box's.
    E2. The other cases of 2b are red or green on the parent as 2b predicts. One that
        is not is reported with its reason, and the build continues if the case still
        tests its contract line.
    E3. The census finds pins in tests/test_verify_downloads.py only.
    E4. No def the engine commit changes or adds is reached by a seed of
        12ap_RELANE/reach_12ap_relane.py, run at the engine commit into scratch. A
        reached def = STOP before the gate, the engine commit not pushed.
    E5. The gate's wall time is inside 1029–1257 s.

CONTRACT (steps, in order; evidence under ~/scratch/12aw-u1/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1;
    12aw_U1/ and ~/scratch/12aw-u1/ absent, the second then made; the fingerprint
    compared, IDENTICAL.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit), in the form of
    12aw_KEYREAD/brief_12aw_KEYREAD.md's step 1, 1a to 1e, with these values in place of
    its own: the ruling file 12aw_KEYREAD/r915.txt, from Section 1; Block 313, tag R915,
    prev_ends R914, item "item 0 of the 12aw-U1 brief", made_date 2026-12-24, session
    12aw, sentence form model, followed "12aw-U1 brief", its metadata file
    ~/scratch/12aw-u1/block313.json; the brief file 12aw_U1/brief_12aw_U1.md, through
    the STOP-12AW-U1 line; the staged set exactly three, M the plan, A
    12aw_KEYREAD/r915.txt, A 12aw_U1/brief_12aw_U1.md; O5's two changing kinds from 312
    and 269, each by one, the last line "The decision log in this file ends at R915.";
    O3 by files over the three rules files, the tools, 12aa_SETUP/rules_glosses.json and
    every file 12aw_KEYREAD/ and 12aw_open/ hold at HEAD (12aw_KEYREAD/ gains one, and
    by directory O3 does not hold); the same four negative controls; the commit message
    modelled on 0876922ab7ed29a81fa55fe8493a09f21ee507c3's. No dated line is added.
    The three values between the markers, each without the four leading spaces, on one
    line:
    ----- BEGIN 313 beside -----
    r915.txt and the brief file it orders
    ----- END 313 beside -----
    ----- BEGIN 313 report -----
    the PI's words "agree with your recommendations" and the 12aw-KEYREAD final report (item 0 `0876922ab7ed29a81fa55fe8493a09f21ee507c3`; read-out `2be8bb1997f7cf940049232853461f3c47dc45d5`)
    ----- END 313 report -----
    ----- BEGIN 313 report_short -----
    the PI's words "agree with your recommendations" and the 12aw-KEYREAD final report (item 0 0876922; read-out 2be8bb1)
    ----- END 313 report_short -----
    A hash mismatch, a refused render or append, or a check that fails, crashes or has
    an unproven control = STOP, nothing committed.

  STEP 2 — U1 (one engine commit, not pushed until the gate is green).
    The contract, R915(c) to (e) made exact. "The folder" is the PDF directory the run
    is given. "The canonical name" of a paper is C1's. "The legacy name" of a paper
    that has a stored ee_identifier is the name HEAD's canonical_filename gives it.
    "A paper's files" are the files of the folder that this run matched to the paper
    and judged valid.
    C1. The canonical name is the paper's papers.id in decimal with no padding, an
        underscore, the first author's name and the year, each built as HEAD builds
        them, and ".pdf". No stored identifier and no "EE-" text enters it, and the
        fallback "EE-000" is gone. Two papers never have the same canonical name.
    C2. The matcher also reads a name that is digits, then an underscore, then anything,
        as the paper whose papers.id those digits are, with a match type of its own,
        "id_prefixed"; digits that are no selected paper's id are unmatched. A bare
        number and an "EE-" name are read as at HEAD (R915(d): the "EE-" match is a
        later unit's).
    C3. A paper with one file. If the file bears the canonical name or the legacy
        name, it is left as it is and counted as already canonical. Otherwise it is
        renamed to the canonical name, unless a file of any kind already has that
        name: then it is not renamed, nothing is overwritten or moved, and a conflict
        is reported.
    C4. The path stored for a paper, in papers.pdf_local_path and wherever HEAD stores
        the same value, is the path of the one file of C3 or C5 as it is named when
        the run ends. It is never a path this run did not validate.
    C5. A paper with two or more files. None is renamed. One is recorded: the file
        whose path equals the paper's stored pdf_local_path, if one does; else the
        file bearing the canonical name; else the file bearing the legacy name; else
        none, and that paper's rows are left as they were. The paper is reported as a
        conflict, with every file's name. (The architect's design, R915(f).)
    C6. The report. The summary dict keeps its keys, and "renamed" counts renames made
        (in a dry run, renames that would be made). It gains "conflicts", a count, and
        "conflict_files", a list of (file name, paper id, reason). The printed report
        gains a CONFLICTS section in the manner of its INVALID FILES section, and its
        "Papers renamed" line counts as "renamed" does.
    C7. A dry run renames nothing and changes no row, as at HEAD, and reports what C3
        to C6 would do.
    C8. Unchanged: _validate_pdf; which papers are selected; which rows of
        full_text_assets a paper's update touches and what else it sets
        (INT-j12-8's other findings are not this unit's); pdf_quality_check_status; the
        command line; every other file.
    2a. The read before the edit: engine/acquisition/verify_downloads.py whole;
        tests/test_verify_downloads.py whole; 12aw_KEYREAD/12aw_KEYREAD.md's sections on
        INT-j12-7, INT-j12-8, D1, D2, D10 and U1. B2, each answer's line quoted. A STOP
        here leaves item 0 standing.
    2b. The failing tests, in tests/test_u1_verify_downloads_name_and_path.py, each on a
        database the test makes under tmp_path and a folder under tmp_path, in the
        manner of tests/test_verify_downloads.py's own fixtures; each docstring names
        its contract line and its clause of R915. Cases, with the prediction for the
        parent:
        K1 (C1): a paper with no stored identifier has the canonical name of its id,
           author and year; two papers that differ only in id have different names.
           Red.
        K2 (C2): "47_Lukas_2020.pdf" is matched to paper 47 as "id_prefixed"; the same
           form with a number that is no paper's is unmatched. The first red, the
           second green.
        K3 (C1, C4; INT-j12-7): two papers with no stored identifier, one surname and
           one year, each with a valid file of its own bytes under its bare number.
           After a run each paper's stored path names a file holding its own bytes,
           and the two paths differ; a second run renames nothing and stores the same
           paths. Red: at HEAD both get one name.
        K4 (C4; INT-j12-8's first finding): a paper with a stored identifier, an HTML
           page under its legacy name and a valid file under its bare number. After a
           run the stored path names a file that _validate_pdf passes. Red: at HEAD
           the rename is skipped and the legacy path is stored.
        K5 (C3, C6): a paper, an HTML page under its canonical name and a valid file
           under its bare number. The stored path is the bare-number file's; the HTML
           page is still there with its bytes; "conflicts" is 1 and "renamed" 0. Red.
        K6 (C3): a paper with a stored identifier and one valid file under its legacy
           name. It is not renamed and is stored under that name. Green: it guards
           R915(d)'s "no file is renamed".
        K7 (C5): a paper with two valid files, in each of C5's four orders of choice.
           None is renamed; the file C5 names is stored, or none; the conflict lists
           both. Red.
        K8 (C7): K5's folder in a dry run: no file renamed, no row changed, the
           conflict reported. Red.
        Run on the parent with --basetemp under ~/scratch/12aw-u1/ (R703(j)): each
        case's result named beside its prediction and saved, in the form of
        12ap_U42/b0_parent_acceptance.txt. B3; E2.
    2c. The census of pins (R722(a), R724(a), R725(b)), before the edit: every test
        under tests/ that asserts the old name form, "EE-000", the old signature of
        canonical_filename, the summary's "renamed" as a list's length, or a stored
        path a rename was skipped for; and every line of docs/architecture/, CLAUDE.md
        and the comments and docstrings of the changed file that states the name form
        or what is recorded. Each listed with its line, in the form of
        12ap_U42/census_u42.txt. A pinned test is rewritten keeping its purpose
        (R724(a)), its id kept where it can be; a false line in the changed file is
        corrected; one elsewhere is reported and not edited.
    2d. The fix, C1 to C8 and nothing more, inside the three defs and any new def of
        that file; the census's pins rewritten; docs/inventory/ regenerated in this
        commit as the record's last engine commit that changed it did, that commit
        named, and inventory --check in sync after. The new file's cases all green
        and tests/test_verify_downloads.py green, run with --basetemp under scratch.
        Then E4. The engine commit, one line <tests> && <commit>, its message naming
        U1, INT-j12-7 and INT-j12-8's first finding, with the numstat; not pushed.
    2e. The pin: a statement, from the code, that no element of R539's list changes
        (R608), in the form of 12ap_U42/pin_statement_u42.txt.

  STEP 3 — The gate, on the engine commit, in the form of 12aw_open/brief_12aw_OPEN.md's
    steps 3a to 3d, with these in place of its own: the scratch directory
    ~/scratch/12aw-u1/; evidence_dir ~/scratch/12aw-u1/gate_12aw_u1/, session_name
    12aw_u1, its unit gate-12aw_u1; the beside file beside_12aw_u1.txt, with the added
    section of 5-second reads that 12aw_open/beside_12aw_open.txt holds, and the class
    "this session" given only to processes of this user; the same two references,
    12av_close/collected_ids_12av_close.txt and 12av_close/durations_12av_open.txt.
    Required: exit code 0; no failed and no errored test; 1 xfailed and 17 deselected;
    every id of the reference collected, or accounted for by the census as renamed or
    removed, each such id listed; every id the reference lacks is one of this unit's
    new ids or one of the seven the third package added, each listed; the collected,
    selected and passed counts equal to 3852, 3835 and 3834 moved by exactly those
    additions and removals, the arithmetic shown. A load or a generate in the Ollama
    journal between launch and exit = STOP (R696(b)). A red is classed as R746(c)
    orders; any other red = STOP. The wall time against 1029–1257 s is measured and,
    outside it, reported and not re-run (R864(a)); the facts for the accepting ruling
    as that brief's 3d lists them. On any STOP here the engine commit stays unpushed.

  STEP 4 — The pushes and the evidence commit. After a green gate: fingerprint compared;
    the engine commit pushed; level; its ledger row. Then, in 12aw_U1/: the parent run
    (2b); the census (2c); the pin statement (2e); the reach read (E4); the gate's
    nineteen files in gate_12aw_u1/, gate_launcher_stdout.txt, hold_snapshot.txt and
    beside_12aw_u1.txt; and 12aw_U1.md, the unit's read-out in the form of
    12ap_U42/12ap_U42.md, which states C1 to C8 each beside the lines that meet it and
    the case that tests it. Before any copy, the two hold-out reads of
    12aw_open/brief_12aw_OPEN.md's 4a over every file this step would stage, with
    ~/scratch/12aw-u1 as the scratch root, and as R914(c) reads them: a name or path
    of another lane that the record already holds does not hold a file out (R898(a));
    and each path control is read over a copy of hold_snapshot.txt from which every
    line with a candidate that does not pass has been taken out. A file held out stays
    in scratch, unedited, and is reported by name, sha256, bytes and lines. The step-4
    check from the library: O1, the staged set exactly the files named less the
    held-out ones, every one as A; O2; O3 by files, every file under engine/, tests/,
    scripts/, analysis/ and review_specs/ has the engine commit's blob id; one
    negative control. <check> && <commit>, docs(session-reports) scope; push; level;
    the fingerprint compared, IDENTICAL; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0: B1 held; fingerprint IDENTICAL.
  G2. Step 1: one commit that passed its check in one chain, its four controls having
      failed as planted; r915.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: B2 held before the edit; K3 and K4 red on the parent; every case green
      at the engine commit; the census's pins listed and rewritten; inventory in sync;
      no changed def reached; the pin statement written.
  G4. Step 3: the gate green, every id accounted for, the counts' arithmetic shown, no
      load or generate in its window, inside the band or reported outside it.
  G5. Step 4: both hold-out reads' controls behaved; nothing outside Touched changed;
      pushed, level, fingerprint IDENTICAL; the ledger rows.

OUT OF SCOPE: marking, closing or noting INT-j12-7, INT-j12-8 or INT-i12-77, and the
  lane note of R915(b); INT-j12-8's other findings and every other unit the read
  proposes; the match of an "EE-" name; any writer of papers.ee_identifier; any page,
  workbook or importer; running verify_downloads on the live review, and any rename of
  a file under data/; any change to _validate_pdf; the expected-nightly file for the
  new engine tree, which is the closeout's; any ruling on how the gate enters the
  series; any tool, rules-file or plan line but item 0's; killing or signalling any
  process; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12aw-u1/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, its own fault included, and a corrected check runs only under a ruling
  (R705(d), R763(c)). A count arrived at by eye is said to be so. This repository's
  files and the report name no unit, worktree or project of another lane that the
  record does not already hold. TIMING's 90 minutes, B3, E2's rule and the forms'
  deltas are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clocks of TIMING. Then (0) B1. (1) item 0: the header; the two
  files' sha256, bytes and lines; R2's figures beside the box's; the check's result
  lines and controls; the commit and its ledger commit. (2) the unit: B2's answers; each
  case K1 to K8 with its prediction and its result on the parent and at the engine
  commit; the census, each pin and what became of it; the diff's numstat by file and
  the names of the defs changed or added; the inventory line; E4; the pin statement;
  the engine commit. (3) the gate: the beside file whole; the hold; the collection and
  summary lines; the ids' accounting and the counts' arithmetic; the wall time beside
  the band; durations; the Ollama journal's requests by endpoint; the facts for the
  accepting ruling. (4) the pushes, the hold-out reads, the staged set, the evidence
  commit, the ledger rows, the last fingerprint line. Then findings and CC's own
  departures, numbered, each with its quoted line, anything in R1 to R4 or E1 to E5
  the box contradicts among them, and any contract line CC judges wrong or
  incomplete, said plainly. Then STOP.

CONTRADICTION HANDLING: B1 false = STOP before item 0. B2 or B3 false = STOP before any
  edit; item 0 stands. A reached def (E4) or a stop of step 3 = STOP with the engine
  commit unpushed. An expectation mismatch otherwise, a file held out, and a
  pre-existing finding outside the three defs are reported and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start another unit, a row note or any other brief.
  Await the next brief or ruling in this session.
  STOP-12AW-U1

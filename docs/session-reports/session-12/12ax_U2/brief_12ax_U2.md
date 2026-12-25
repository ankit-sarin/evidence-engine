CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R920; not in the decision log)
================================================================================

R920 accepts the 12ax-U2READ final report, rules D3 and D4, and is transcribed at item 0
of the brief below, by transcribe_ruling.py, as Block 318. Below are two marker lines,
each a whole line: the first begins "===== BEGIN" and the second begins "===== END", and
each names r920.txt. The lines between them, exclusive of those two, are the byte content
of r920.txt. Write the file by program from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype it. The architect's independent hash
(R684(e)): r920.txt: sha256
0cc2bb79d7b99addee1f0ad31774bb47cae4f2e1da4424a4971172ed6d78e179, 8684 bytes with its
line ends, 93 lines, one trailing newline. The ruling holds four marker lines of its own,
inside R920(b) and R920(c), each beginning with two spaces and five hyphens, and two
lines with backticks, one inside each; they are lines of the file, and neither of this
section's two marker lines is one of them.

===== BEGIN r920.txt =====
RULING [evidence-engine 12ax-R920] — the 12ax-U2READ final report accepted; the PI's two
  rulings on the design choices of U2: D3, the path write of verify_downloads stays
  and a replaced PDF is made detectable; D4, a replaced PDF clears a confirmation
  where a stored hash shows it; next, U2
STATUS: PI ruling, 2026-12-25 UTC, session 12ax, on architect recommendation, on the PI's
  words "1 A 2A" and the 12ax-U2READ final report (item 0
  75b2b9ed31b01c787eb121d964def3ef68b341a0; read-out
  6829a1bd4c18b94de959b85557febc8de346e780). Transcribe at item 0 of 12ax-U2 by
  transcribe_ruling.py, in the block after R919's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ax-U2READ final report, quoted; wrapped lines joined):
    "evidence-engine is at 6829a1bd4c18b94de959b85557febc8de346e780 and claude-config at c7f7fba8825552eb3731c549251abc51d04b1275, both pushed and level.";
    "Commit: 75b2b9ed31b01c787eb121d964def3ef68b341a0: M the plan, A 12ax_open/r919.txt, A 12ax_U2READ/brief_12ax_U2READ.md.";
    "Ledger: ce31bfc503208fee39e6adb4a2ebe1e24954beff, this lane's row and one pending row of another lane, counted and named.";
    "Ledger: c7f7fba8825552eb3731c549251abc51d04b1275, one row, none of another lane."
  READ (the architect's clone at origin main 6829a1bd4c18b94de959b85557febc8de346e780): its
    parent 75b2b9ed31b01c787eb121d964def3ef68b341a0, whose parent is
    99187fc2f5cf25daf65d37b8ca21ce212bf554d0, a straight chain; the plan's sha256
    31accd5c5401cd86f98b292f3e59fd199a0aa4b09e70e6bee62aeb6de3c64ed8, 5284172 bytes, 33248
    lines, last line "The decision log in this file ends at R919.", the dry run's figure
    for the date 2026-12-24; 12ax_U2READ/brief_12ax_U2READ.md byte-identical to the
    architect's copy, sha256
    3d87ab9cc59e6f329e6f0eb7b5ef4bcb2a79856a0dc881437e4619b5475b5b29; 12ax_U2READ/ holding
    six files; its counts_12ax.txt reading "hash not equal to the file's: 0",
    "their rows hold more than one distinct pdf_path: 0",
    "pdf_local_path differing from their newest row's pdf_path: 0",
    "HUMAN_CONFIRMED: of those, every stored hash equal to the file's: 363",
    "HUMAN_CONFIRMED: with no stored hash of either kind: 1" and
    "AI_CHECKED: with no stored hash of either kind: 14"; and 12ax_U2READ.md, its
    sections (3) and (5) read whole: twenty-five readers, of which none takes a row's
    path and that row's hash as a pair; the parser's reader RD1, which takes any row
    that holds the file's hash as an accepted parse; the reader RD19, which takes the
    newest row's parsed text; and the account of each option of D3 and D4.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (c) carry.

R920(a) — The 12ax-U2READ final report is accepted as committed: item 0 75b2b9e (Block
  317; r919.txt; the brief file), ledger ce31bfc; the read-out 6829a1b (five files:
  the read-out, the counts program and its output, and the two programs of the
  search), ledger c7f7fba. The brief's expectation X5 did not hold and is a reading:
  there is a third stored hash, parse_attempts.pdf_hash, which nothing reads. The
  report's four departures are accepted: the live database opened more than once,
  each time read-only and with no row's content printed; the pin tuples run again
  after a wrong file name, a measurement and not a check; the program that assembled
  the read-out not committed, computing no figure; and the two rules clauses read
  earlier in the session. The findings of the read-out's section (10) are not acted
  on: each is set beside the inventory by the architect before a disposition is
  proposed, as R915(a) has the package read's.
R920(b) — D3: the PI's ruling, in his words quoted in STATUS, on decision 1 as put, each
  on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Keep the path write as it is, and make a replacement detectable (recommended; my addition).** `verify_downloads` hashes the file it records. Where the paper has stored hashes and none matches, it reports the paper as replaced and Decision 2 acts on it. The rows' paths go on meaning "where the PDF is now". You get every reader still working after a rename or a replacement, and no new rows. You give up the literal fix: an old row's path will name the new file, and only its hash says it describes the old one. This reads finding F4 differently from R602's note: the fault becomes the silent replacement, not the path write.
  - **B. The read-out's (c): a rename changes every row, a replacement adds a row with an empty hash.** Rows with a hash are never repointed. The cost is on the readers. The added row is the paper's newest, so the full-text adjudication page shows an empty excerpt for that paper, and the quality check sees one more row. Since a re-parse may never come, that state can last.
  - **C. The read-out's (d): no asset row is touched.** This is the simplest code. But after a rename the rows name a file that is gone, and two readers that look at the row first then fail.
  ----- END decision 1 as put -----
  In it "my" is the architect and "you" the PI. What is ruled: option A, an option
  the architect added to the read-out's four. The path of every asset row of a paper
  is where that paper's PDF is now, and verify_downloads goes on writing it to every
  row; a row's pdf_hash, and nothing else, says which bytes that row's parse was made
  from. verify_downloads writes no hash and changes no row's hash, parsed text,
  version, parser or time. It hashes the file it records for a paper, and where the
  paper has stored hashes and none is that file's, the paper is reported as
  replaced. Finding F4 of INT-j12-8 is read so from here: what was wrong is that a
  replacement passed in silence, not that the path was written. This reads R602's
  note on that row otherwise than its words, on what the read measured: no reader
  pairs a row's path with its hash, and no paper's rows hold two paths.
R920(c) — D4: the PI's ruling, in the same words, on decision 2 as put, each on one line:
  ----- BEGIN decision 2 as put -----
  - **A. Yes, when the file's hash matches none of the paper's stored hashes (recommended; the read-out's (a)).** The status and the three AI fields are emptied, so the quality check takes the new file and a person can decide again. A paper with no stored hash cannot be judged, so it is left as it is and listed in the report: 1 of the 364 confirmed papers today. AI_CHECKED is treated the same way: 17 papers, 14 with no hash. The known gap: a file replaced and then parsed before `verify_downloads` runs is not seen. Binding a confirmation to a hash, (d), goes on migration 023's question list and is not built now.
  - **B. No; the paper is only listed for a person, (c).** Nothing is ever cleared by a program. But the importer skips a paper that is already confirmed, so the person's new decision would not be taken.
  - **C. Bind the confirmation to a hash now, (d).** This is the most exact going forward. It needs a column, so a migration, which moves U2 into P6. All 364 existing confirmations would start unbound.
  ----- END decision 2 as put -----
  What is ruled: option A. Where a paper is replaced, as (b) has it, and its
  pdf_quality_check_status is HUMAN_CONFIRMED or AI_CHECKED, verify_downloads sets
  that status and pdf_ai_language, pdf_ai_content_type and pdf_ai_confidence to
  NULL. A paper at either status that has no stored hash is left as it is and listed
  in the report. Made exact by the architect and said to be so: a paper's stored
  hashes are the pdf_hash values of its asset rows that are not NULL, and its
  pdf_content_hash; parse_attempts.pdf_hash is not read. The gap put to the PI
  stands: a file replaced and then parsed before verify_downloads runs matches its
  newest row and is not seen. A column that binds a confirmation to a file's hash
  joins the questions for migration 023.
R920(d) — U2 is worked by the brief below, under SL3: tests that fail on the parent,
  the fix in one engine commit with its inventory regeneration, a full gate, an
  evidence commit. It changes engine/acquisition/verify_downloads.py and tests, and
  no other engine file; it needs no migration and no live write, and no def it
  changes is one Run 7's command reaches. No row is marked or noted by that brief:
  INT-j12-8's note for F4 and F5 is written at a later item 0, on the unit's report,
  and the row stays OPEN for its finding F3.
R920(e) — The count for session 12ax so far: no stop; one error of the architect's
  (R919(c)); one gate, with nothing beside it; three rulings of the PI's, on five
  decisions.
===== END r920.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ax-U2] — a slow-lane unit under SL3 (R869(c)): U2 (R920(d)), for
  findings F4 and F5 of INT-j12-8. Item 0: R920 as Block 318; r920.txt; this brief
  committed as pasted. Then U2: the read before the edit, failing tests on the parent,
  the census of pins, the fix, the engine commit, the gate, the evidence. No row is
  marked or noted here (R920(d)). STOP for the architect.
PURPOSE: Mixed: one docs commit (item 0), one engine commit, one evidence commit. The
  engine change is engine/acquisition/verify_downloads.py and its tests, with what the
  census of pins finds and the regenerated inventory. No live write; no model call; no
  migration; verify_downloads is not run on the live review.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ax-OPEN and 12ax-U2READ, continuing. If this block as
  pasted does not end with the line STOP-12AX-U2, it arrived cut off: write nothing and
  say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ax_u2, launched by
  launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 318 appended by the tool; nothing
  else); 12ax_U2READ/ (one new file, r920.txt; no file already there is changed);
  engine/acquisition/verify_downloads.py; a new file
  tests/test_u2_verify_downloads_replaced_pdf.py; any other test file the census (2c)
  finds pinning what this unit changes, each listed before its edit; docs/inventory/
  (regenerated, R725(c)); a new directory 12ax_U2/ (the brief file at item 0; the
  unit's evidence at step 4); ~/scratch/12ax-u2/ (new); the claude-config ledger (one
  commit per evidence-engine commit); git push on both; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every tool (run, never edited); every other file
  under engine/, scripts/ and analysis/, engine/parsers/pdf_parser.py,
  engine/acquisition/pdf_quality_check.py and engine/acquisition/pdf_quality_import.py
  among them; review_specs/ and data/ (nothing read from the live database but by the
  fingerprint instrument; nothing under data/ created, moved, renamed or removed; no
  PDF of the review opened or renamed); every earlier evidence directory's files;
  ~/scratch/12ar-ctrl/ (read, never edited); the held files (not opened); every
  process of another lane (read from /proc at step 3, never signalled);
  ollama.service (no model call). Both provider key names are set in the session's
  shell: no value is read, and every test, check and program of this brief is run
  with both removed from its environment (R896(c)); the gate's unit is given no
  variable but the one its launcher passes.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)).
  Forms, each a committed file of this session or of the record, read where its step
  names it and governed by this brief where they differ: for item 0,
  12ax_U2READ/brief_12ax_U2READ.md's step 1; for the gate and the hold-out reads,
  12ax_open/brief_12ax_OPEN.md's steps 3a to 3d and 4a; for the unit's evidence files,
  12aw_U1B/'s (b0_parent_acceptance.txt, census_u1b.txt, pin_statement_u1b.txt,
  reach_12aw_u1b.txt, 12aw_U1B.md). Read from the rules file before step 0, whole:
  R869(c), R864(a), R812(a), R805(f), R696(b) and R890(c); and from the decision log
  R724(a), R725(c), R746(c) and R608. Two readings of R864(a) the rules file does not
  hold, for the facts step 3 reports: service units of other lanes that begin and end
  inside a gate's window do not confound it where their run time inside the window,
  summed, is under 60 s and the journal's text of none names pytest or an encode
  (R917(b)); test runs of other lanes inside the window do not confound it where
  their run time, summed, is under 60 s, whether or not any was a full suite
  (R919(b)); anything more goes to the PI. A chain in which a later command must not
  run after a failed one is joined with && throughout or is one script file under its
  own bash (R913(c)).

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  16:15 America/Los_Angeles (UTC-08:00), which is 00:15 UTC on Friday 2026-12-25; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). If the clock at step 0 is inside a day's window, or within 90 minutes before
  one opens, STOP at once, write nothing and say so; the 90 minutes are this brief's own
  bound, set so that the build and the gate fit before the opening. The gate must exit
  before the next opening: if step 3 cannot launch by 30 minutes before it, its hold
  included, STOP before step 3 with the engine commit made and not pushed, and report.
  Inside a window, and in the 15 minutes before one opens, no commit is made and
  nothing is written in the repository's working tree. Every date and opening is read
  from date -u. The block's transcribed date is the item-0 commit's UTC date; its made
  date is the ruling's own, 2026-12-25. The report gives the clock at step 0, at the
  engine commit, at the gate's launch and exit and at the last commit (R919(d)).

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ax-U2READ final report, as R920 quotes it in Section 1):
    "evidence-engine is at 6829a1bd4c18b94de959b85557febc8de346e780 and claude-config at c7f7fba8825552eb3731c549251abc51d04b1275, both pushed and level."
  READ (the architect's clone of origin main at 6829a1bd4c18b94de959b85557febc8de346e780):
    R1. The plan: sha256 31accd5c5401cd86f98b292f3e59fd199a0aa4b09e70e6bee62aeb6de3c64ed8,
        5284172 bytes, 33248 lines, last line "The decision log in this file ends at R919.",
        last block 317. In it 317 lines begin "**Block ", 274 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12ax_U2READ/ holds
        six files and no r920.txt; there is no 12ax_U2/.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-25 and
        the brief file a stand-in: r920.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 318 (R920): +104" and
        --check-plan
        "Block 318 (R920): byte-identical True; generated 15332 B, plan 15332 B"; the plan
        then had 33352 lines and 5299504 bytes, the whole file with its line ends, sha256
        a6b4a2e96eb31325dfcb17d9c088e940bb73847c0b29d3a935d365a4e8d7f68b (it holds the
        date), and ended "The decision log in this file ends at R920."; git diff --numstat
        read 104 and 0. Every term of step 1's check was run on it through checklib.py
        at the pinned bytes and held: O1 on the three paths; O2; O4's append, 15332 B
        and 104 newlines; O5 on the six kinds, 317 to 318, 274 to 275, 37 to 37, 5 to 5,
        219 to 219 and 1 to 1; O3 over forty-seven files, and O3 given the directory
        12ax_U2READ/ did not hold; the four controls did not hold, as planted. NOT RUN
        as the box will run it: the needle read, run with a stand-in list. Readings.
    R3. engine/acquisition/verify_downloads.py is
        61e1df1762bc118c8850aa0063ad680f7c13fd5e8c8003608cf03bffd4808561;
        tests/test_verify_downloads.py
        a9688a4a6fa721ef7a2a65a34c8f8103e7bb050232a4a4797f955af2cf700020;
        tests/test_u1_verify_downloads_name_and_path.py
        2722b2dc402bac1bd964aad379757e77cdbc3acdedd3cdc898c4cc1d94350397;
        tests/test_u1b_verify_downloads_exact_name.py
        09b700956e8528bf54687b65cba93e6cf7eacbdedbdf24beb7568a498b98a2e4. Read by the
        architect, the def verify_downloads whole: it gathers, in a dict named
        recorded, one validated file for each paper it records; under
        "if not dry_run:" it writes, for each, an UPDATE of papers that sets
        download_status, pdf_local_path and acquisition_date, then
        "UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?" where the paper
        has a row, or an INSERT of paper_id and pdf_path where it has none, then one
        commit; it reads no hash and names pdf_quality_check_status nowhere; its
        summary dict holds, among its keys, "conflicts" and "conflict_files", and its
        printed report holds a CONFLICTS section. engine/parsers/pdf_parser.py's
        compute_pdf_hash is "h = hashlib.sha256()" over the whole file in chunks. The
        architect ran no test and wrote no code: every red and green below is a
        prediction from that reading.
    R4. 12ax_U2READ/12ax_U2READ.md: its reach table gives verify_downloads as not
        reached by the three seeds; its section (7) reads that the fix and its test
        open no live database, write nothing under data/, load no model and need no
        migration; no test patches verify_downloads or verify_hashes by name. The
        three test files of R3 hold 42, 12 and 9 ids in
        12aw_close/collected_ids_12aw_close.txt. The gate of record for counts is
        12aw_U1B/gate_12aw_u1b/: collected 3873, selected 3856, 3855 passed, 1 xfailed,
        17 deselected; the 12ax-OPEN gate read the same. The band in force is
        1041–1271 s (R918(b)). The durations a gate is set against are
        12ax_open/gate_12ax_open/durations_12ax_open.txt (R919(b)).
  INFERRED — BLOCKING (verify; false = STOP):
    B1. At step 0: HEAD is 6829a1bd4c18b94de959b85557febc8de346e780, proved by git
        cat-file -e (R783(d)), the tree clean and level with origin after a fetch, one
        worktree; the plan at R1's values; the four files of R3 at R3's hashes;
        claude-config level and clean but for other lanes' pending ledger rows
        (R862(a)), c7f7fba8825552eb3731c549251abc51d04b1275 HEAD or an ancestor of it,
        each later commit classed; the needle list
        ~/scratch/12ar-ctrl/needles_other_homes.txt present with at least one line; no
        gate-* unit loaded.
    B2. At 2a, before any edit: the contract C1 to C9 can be met by changing only the
        def verify_downloads, with new defs in that file if wanted, and tests; and
        R3's reading of that def holds. A contract line that cannot be met so, or that
        contradicts another or a clause of R920, = STOP before any edit, with the
        lines that show it.
    B3. At 2b: K1 and K2, the cases that are finding F5 itself, are red on the parent
        because the status is still there after the run. Either green on the parent =
        STOP before the edit.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's figures, each printed beside the box's.
    E2. The other cases of 2b are red or green on the parent as 2b predicts. One that
        is not is reported with its reason, and the build continues if the case still
        tests its contract line.
    E3. The census finds no test that pins the summary dict's whole set of keys and
        none that pins the status or the AI fields after a run.
    E4. No def the engine commit changes or adds is reached by a seed of
        12ap_RELANE/reach_12ap_relane.py, run at the engine commit into scratch. A
        reached def = STOP before the gate, the engine commit not pushed.
    E5. The gate's wall time is inside 1041–1271 s.
    E6. The inventory is in sync at step 0 and again after the regeneration.

CONTRACT (steps, in order; evidence under ~/scratch/12ax-u2/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1;
    12ax_U2/ and ~/scratch/12ax-u2/ absent, the second then made; inventory --check
    (E6); the fingerprint compared, IDENTICAL.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit), in the form of
    12ax_U2READ/brief_12ax_U2READ.md's step 1, 1a to 1e, with these values in place of
    its own: the ruling file 12ax_U2READ/r920.txt, from Section 1; Block 318, tag R920,
    prev_ends R919, item "item 0 of the 12ax-U2 brief", made_date 2026-12-25, session
    12ax, sentence form model, followed "12ax-U2 brief", its metadata file
    ~/scratch/12ax-u2/block318.json; the brief file 12ax_U2/brief_12ax_U2.md, through
    the STOP-12AX-U2 line; the staged set exactly three, M the plan, A
    12ax_U2READ/r920.txt, A 12ax_U2/brief_12ax_U2.md; O5's two changing kinds from 317
    and 274, each by one, the last line "The decision log in this file ends at R920.";
    O3 by files over the three rules files, the tools, 12aa_SETUP/rules_glosses.json and
    every file 12ax_U2READ/ and 12ax_open/ hold at HEAD (12ax_U2READ/ gains one, and by
    directory O3 does not hold); the same four negative controls; the commit message
    modelled on 58e2d24ceed977b64a0585f246bc1fa2629677fe's. No dated line is added.
    The three values between the markers, each without the four leading spaces, on one
    line:
    ----- BEGIN 318 beside -----
    r920.txt and the brief file it orders
    ----- END 318 beside -----
    ----- BEGIN 318 report -----
    the PI's words "1 A 2A" and the 12ax-U2READ final report (item 0 `75b2b9ed31b01c787eb121d964def3ef68b341a0`; read-out `6829a1bd4c18b94de959b85557febc8de346e780`)
    ----- END 318 report -----
    ----- BEGIN 318 report_short -----
    the PI's words "1 A 2A" and the 12ax-U2READ final report (item 0 75b2b9e; read-out 6829a1b)
    ----- END 318 report_short -----
    A hash mismatch, a refused render or append, or a check that fails, crashes or has
    an unproven control = STOP, nothing committed.

  STEP 2 — U2 (one engine commit, not pushed until the gate is green).
    The contract, R920(b) and (c) made exact. "The recorded file" of a paper is the
    one validated file this run records for it, as HEAD chooses it. "A stored hash" of
    a paper is a pdf_hash of one of its full_text_assets rows that is not NULL, or its
    papers.pdf_content_hash where that is not NULL; parse_attempts is not read.
    "The four fields" are papers.pdf_quality_check_status, pdf_ai_language,
    pdf_ai_content_type and pdf_ai_confidence. "A checked status" is HUMAN_CONFIRMED
    or AI_CHECKED.
    C1. For each paper it records a file for, the run makes the SHA-256 of the
        recorded file's whole bytes, the value compute_pdf_hash gives for that file.
        No other file is hashed.
    C2. Each such paper is of one kind. SAME: it has a stored hash and the recorded
        file's hash is one of its stored hashes. REPLACED: it has a stored hash and
        the recorded file's hash is none of them. UNHASHED: it has no stored hash.
    C3. The asset rows are written as at HEAD for all three kinds: every row of the
        paper gets the recorded file's path, and a paper with no row gets one row
        with that path and nothing else. No row's pdf_hash, parsed_text_path,
        parsed_text_version, parser_used or parsed_at is changed by a run, no row is
        added to a paper that has one, and papers.pdf_content_hash is not written.
    C4. A REPLACED paper at a checked status has its four fields set to NULL, in the
        transaction that writes its path. For every other paper the four fields are
        left as they are: a SAME paper, an UNHASHED paper, and a REPLACED paper whose
        status is not a checked one.
    C5. The summary dict keeps every key it has, with its meaning, and gains four:
        "replaced", the count of REPLACED papers; "replaced_files", a list of (file
        name, paper id, the status before the run or None, whether the four fields
        were cleared, or in a dry run would be); "unchecked", the count of UNHASHED
        papers at a checked status; and "unchecked_files", a list of (file name,
        paper id, status). The printed report gains a REPLACED section and a section
        for the unchecked, each in the manner of its CONFLICTS section and printed
        only when it has an entry; the first says for each paper whether its
        confirmation was cleared, and the second that the file could not be compared
        because the paper has no stored hash.
    C6. A dry run hashes, classes and reports as C1, C2 and C5 have it, and changes no
        row, as at HEAD.
    C7. A paper with two or more valid files is treated by C1 to C5 on the file the
        run records for it; where it records none, the paper is of no kind and none
        of its rows or fields changes.
    C8. Unchanged: which papers are selected; matching, naming, renames and
        conflicts; _validate_pdf; the three columns the papers UPDATE sets and the
        form of the path it writes (INT-ad12-2's); the command line; every other
        file.
    C9. The meaning R920(b) rules is stated once in the changed file, in the
        docstring of verify_downloads or a comment at the asset rows' UPDATE, in
        plain words: a row's pdf_path is where the paper's PDF is now, written to
        every row; a row's pdf_hash says which bytes its parse was made from, and
        this function never writes it.
    2a. The read before the edit: engine/acquisition/verify_downloads.py whole; the
        three test files of R3 whole; 12ax_U2READ/12ax_U2READ.md's sections (3), (5)
        and (7). B2, each answer's line quoted. A STOP here leaves item 0 standing.
    2b. The failing tests, in tests/test_u2_verify_downloads_replaced_pdf.py, each on a
        database the test makes under tmp_path and a folder under tmp_path, in the
        manner of tests/test_u1_verify_downloads_name_and_path.py's own fixtures;
        each docstring names its contract line and its clause of R920. In the cases
        "a parsed row" is an asset row the test inserts with the hash of bytes A, a
        parsed_text_path, a version, a parser and a time. Cases, with the prediction
        for the parent:
        K1 (C2, C4; F5): a paper at HUMAN_CONFIRMED with a parsed row for bytes A,
           whose file in the folder, under the name the row and the paper record,
           holds other valid bytes B. After a run its four fields are NULL. Red: at
           HEAD the status stays.
        K2 (C2, C4; F5): the same at AI_CHECKED, with the three AI fields set. After a
           run the four are NULL. Red, for the same reason.
        K3 (C2, C4): the stored hash is papers.pdf_content_hash alone, of bytes A, the
           paper at HUMAN_CONFIRMED with a row that has no hash; the file holds B.
           The four fields are NULL after. Red.
        K4 (C4): a paper at HUMAN_CONFIRMED whose file's bytes are those its parsed
           row's hash is of. Its four fields are as before. Green: it guards a good
           confirmation.
        K5 (C4, C5): a paper at HUMAN_CONFIRMED whose rows have no hash and which has
           no pdf_content_hash. Its four fields are as before, and it is in
           "unchecked_files". Red, by the key.
        K6 (C3; F4 as R920(b) reads it): K1's paper with a second, older row that has
           no hash, its file replaced under another name so that the recorded path
           changes. After a run both rows hold the recorded path; the parsed row's
           hash, parsed text path, version, parser and time are as before; the paper
           has two rows; pdf_content_hash is as before. Green: a preservation test.
        K7 (C5): K1's run returns "replaced" 1 and one entry in "replaced_files" that
           names the file, the paper, HUMAN_CONFIRMED and True; K4's returns
           "replaced" 0. Red, by the key.
        K8 (C4): a REPLACED paper whose status is NULL: its four fields are as before
           and it is in "replaced_files" with False. Red, by the key.
        K9 (C6): K1's folder in a dry run: no row and no field changes, and the
           summary reports the paper as replaced, with True. Red, by the key.
        K10 (C1): for one file, the hash the run compares is the value
           compute_pdf_hash returns for it: a paper whose parsed row's hash was made
           by compute_pdf_hash from its file is SAME. Red, by the key, or green if
           the case asserts the fields alone; the report says which it asserts.
        K11 (C7): a paper at HUMAN_CONFIRMED with two valid files, the recorded one
           holding bytes its stored hash is not of. Its four fields are NULL after.
           Red.
        Run on the parent with --basetemp under ~/scratch/12ax-u2/ (R703(j)): each
        case's result named beside its prediction and saved, in the form of
        12aw_U1B/b0_parent_acceptance.txt. B3; E2.
    2c. The census of pins (R722(a), R724(a), R725(b)), before the edit: every test
        under tests/ that asserts the summary dict's whole set of keys, the printed
        report's whole text, or the four fields or an asset row's columns after a run
        of verify_downloads; and every line of docs/architecture/, CLAUDE.md and the
        comments and docstrings of the changed file that states what the function
        records or leaves alone. Each listed with its line, in the form of
        12aw_U1B/census_u1b.txt. A pinned test is rewritten keeping its purpose
        (R724(a)), its id kept where it can be; a false line in the changed file is
        corrected; one elsewhere is reported and not edited.
    2d. The fix, C1 to C9 and nothing more, inside verify_downloads and any new def of
        that file; the census's pins rewritten; docs/inventory/ regenerated in this
        commit as 77677a051638188ae3d5f94d684cd3233782d818 did it, and inventory
        --check in sync after. The new file's cases all green and the three test
        files of R3 green, run with --basetemp under scratch. Then E4. The engine
        commit, one line <tests> && <commit>, its message naming U2 and findings F4
        and F5 of INT-j12-8, with the numstat; not pushed.
    2e. The pin: a statement, from the code, that no element of R539's list changes
        (R608), in the form of 12aw_U1B/pin_statement_u1b.txt.

  STEP 3 — The gate, on the engine commit, in the form of 12ax_open/brief_12ax_OPEN.md's
    steps 3a to 3d, with these in place of its own: the scratch directory
    ~/scratch/12ax-u2/; evidence_dir ~/scratch/12ax-u2/gate_12ax_u2/, session_name
    12ax_u2, its unit gate-12ax_u2; the beside file beside_12ax_u2.txt, every section
    of 12ax_open/beside_12ax_open.txt, the one on services that did not both begin and
    end inside the window among them (R919(c)); ref_ids
    docs/session-reports/session-12/12aw_close/collected_ids_12aw_close.txt and
    ref_durations
    docs/session-reports/session-12/12ax_open/gate_12ax_open/durations_12ax_open.txt.
    Required: exit code 0; no failed and no errored test; 1 xfailed and 17 deselected;
    every id of the reference collected, or accounted for by the census as renamed or
    removed, each such id listed; every id the reference lacks is one of this unit's
    new ids, each listed; the collected, selected and passed counts equal to 3873,
    3856 and 3855 moved by exactly those additions and removals, the arithmetic
    shown. A load or a generate in the Ollama journal between launch and exit = STOP
    (R696(b)). A red is classed as R746(c) orders; any other red = STOP. The wall
    time against 1041–1271 s is measured and, outside it, reported and not re-run
    (R864(a)); the phases this unit's new tests add have no counterpart in the
    durations reference and are named as such; the facts for the accepting ruling
    as that brief's 3d lists them, each on a line of its own. On any STOP here the
    engine commit stays unpushed.

  STEP 4 — The pushes and the evidence commit. After a green gate: fingerprint compared;
    the engine commit pushed; level; its ledger row. Then, in 12ax_U2/: the parent run
    (2b); the census (2c); the pin statement (2e); the reach read (E4); the gate's
    nineteen files in gate_12ax_u2/, gate_launcher_stdout.txt, hold_snapshot.txt and
    beside_12ax_u2.txt; and 12ax_U2.md, the unit's read-out in the form of
    12aw_U1B/12aw_U1B.md, which states C1 to C9 each beside the lines that meet it and
    the case that tests it. Before any copy, the two hold-out reads of
    12ax_open/brief_12ax_OPEN.md's 4a over every file this step would stage, with
    ~/scratch/12ax-u2 as the scratch root and that step's four controls. A file held
    out stays in scratch, unedited, and is reported by name, sha256, bytes and lines.
    The step-4 check from the library: O1, the staged set exactly the files named
    less the held-out ones, every one as A; O2; O3 by files, every file under
    engine/, tests/, scripts/, analysis/ and review_specs/ has the engine commit's
    blob id; one negative control. <check> && <commit>, docs(session-reports) scope;
    the message modelled on 210e98128e46262e94a7351c38cc22c6d9e6ac02's; push; level;
    the fingerprint compared, IDENTICAL; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0: B1 held; inventory in sync; fingerprint IDENTICAL.
  G2. Step 1: one commit that passed its check in one chain, its four controls having
      failed as planted; r920.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: B2 held before the edit; K1 and K2 red on the parent; every case green
      at the engine commit; the census's pins listed and rewritten; inventory in sync;
      no changed def reached; the pin statement written.
  G4. Step 3: the gate green, every id accounted for, the counts' arithmetic shown, no
      load or generate in its window, inside the band or reported outside it.
  G5. Step 4: both hold-out reads' controls behaved; nothing outside Touched changed;
      pushed, level, fingerprint IDENTICAL; the ledger rows.

OUT OF SCOPE: marking, closing or noting INT-j12-8 or any other row; finding F3 and
  every other unit the package read proposes; any change to which rows the asset
  UPDATE writes; any write of a hash by verify_downloads; any new asset row for a
  paper that has one; any column or migration; the parser, verify_hashes, the quality
  check, its page and its importer; download_papers; the form of a stored path;
  running verify_downloads on the live review, with or without its dry-run flag, and
  any rename of a file under data/; any change to _validate_pdf, to matching or to
  naming; the expected-nightly file for the new engine tree, which is the closeout's;
  any documentation line outside the changed file; any ruling on how the gate enters
  the series; any edit to a tool; any rules-file change; any plan line but item 0's;
  deleting or moving anything under ~/scratch; killing or signalling any process;
  either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ax-u2/ is the one place
  a helper may write to or delete from (R658(c)). A check that fails or crashes is a stop,
  its own fault included, and a corrected check runs only under a ruling (R705(d),
  R763(c)); a measurement that crashes before it computes anything may be run again and
  is reported. A count arrived at by eye is said to be so; a computed one is quoted
  from its output. A line number is a reading; a place is known by its quoted line. A
  proof that files are unchanged never uses git status on a path git ignores. This
  repository's files and the report name no unit, worktree or project of another lane;
  the shared ledger names its lanes by design. TIMING's 90 minutes, C1 to C9, K1 to K11
  and the gate's required lines are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clocks TIMING names. Then (0) B1 as held or not, the
  claude-config chain from c7f7fba, E6's output. (1) item 0: the rendered header;
  r920.txt's and the brief file's sha256, bytes and lines; what the append and
  --check-plan printed; R2's figures each beside the box's; the check's result lines,
  the needle read's count of hits, the hand assertions named, the four controls' lines;
  the commit, its staged names, its ledger commit. (2) U2: B2's answers with their
  lines; the parent run, each case's result beside its prediction; the census, each
  pin with its line and what was done; the diff's numstat and the changed and added
  defs by name; C1 to C9 each with the line that meets it; the tests' results at the
  engine commit; the reach read; the pin statement; the engine commit's full hash. (3)
  the gate: the beside file whole; the hold; what the launcher prints; the journal
  start line; the collection and summary lines; the ids' accounting and the counts'
  arithmetic; the wall time beside the band; durations; the Ollama journal's requests
  in the window by endpoint; the facts for the accepting ruling, each on a line of
  its own. (4) the pushes and the evidence commit: each hold-out read's control lines
  and counts, each held-out file; the staged set; the commit and the ledger commits;
  the last fingerprint line. Then findings and CC's own departures, numbered, each
  with its quoted line, anything in R1 to R4 or E1 to E6 the box contradicts among
  them, and for each chain that had to halt whether it was joined with && or run as
  a script file. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: B1
  before item 0; B2 before any edit; B3 before the edit. A hash mismatch, a refused
  render or append, or a check that fails, crashes or has an unproven control = STOP
  before that commit. A reached def (E4), a red the census does not class, a count or
  id the unit does not account for, or a model load in the gate's window = STOP with
  the engine commit unpushed. An expectation mismatch (E1 to E3, E5, E6), a file held
  out, a beside read unproven, and a pre-existing finding outside U2 are reported and
  the run continues. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not start another unit, a closeout or any other brief.
  Await the next brief or ruling in this session.
  STOP-12AX-U2

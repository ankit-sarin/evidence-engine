CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R919; not in the decision log)
================================================================================

R919 accepts the 12ax-OPEN final report and is transcribed at item 0 of the brief below,
by transcribe_ruling.py, as Block 317. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r919.txt. The
lines between them, exclusive of those two, are the byte content of r919.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r919.txt: sha256
8f2df77beae39f167780de988380d30648283cd2671d747dd5ff1776cc700e1d, 10492 bytes with its
line ends, 116 lines, one trailing newline. The ruling holds six marker lines of its own,
inside R919(b) and R919(d), each beginning with two spaces and five hyphens, and one
line with backticks, inside R919(d); they are lines of the file, and neither of this
section's two marker lines is one of them.

===== BEGIN r919.txt =====
RULING [evidence-engine 12ax-R919] — the 12ax-OPEN final report accepted; the PI's two
  rulings: the opening gate, 1160.13 s, is green and enters the series with nothing
  beside it, and a reading of R864(a) for short test runs is adopted; next, the slow
  lane's U2, begun by a read-only read for D3 and D4; one error of the architect's
STATUS: PI ruling, 2026-12-24 UTC, session 12ax, on architect recommendation, on the PI's
  words "1 A2A" and "B" and the 12ax-OPEN final report (item 0
  dad394f4ac394ba9e2cce1bd2fa6f656c137ecea; evidence
  99187fc2f5cf25daf65d37b8ca21ce212bf554d0). Transcribe at item 0 of 12ax-U2READ by
  transcribe_ruling.py, in the block after R918's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ax-OPEN final report, quoted; wrapped lines joined):
    "evidence-engine is at 99187fc2f5cf25daf65d37b8ca21ce212bf554d0 and claude-config at 04c9b4cdb123719e87a6c4c236de935a4dc68beb, both pushed and level.";
    "Gate: 3,855 passed / 1 xfailed / 17 deselected in 1160.13 s, inside 1041–1271 s.";
    "Result: exit 0, 18 lines: DIFF 0, EXCUSED 0, READING 17, one summary; stderr empty.";
    "Ids and time: ids 0 / 0. Wall 1160.13 s. No phase slower by more than 10 s. All nineteen files are present.";
    "Ollama journal in the window: no entries, so no requests by any endpoint.";
    "Held out: none. By hand, I saw no unit, worktree or project name the record does not already hold.";
    "Ledger: 867661c0e36e284f83a27a62b6ef1e230f88f0c1, this lane's row and one pending row of another lane, counted and named.";
    "Ledger: 04c9b4cdb123719e87a6c4c236de935a4dc68beb, one row, none of another lane.";
    "This session is pid 3352239, started 2026-12-24T22:43:07Z. Other claude processes in the repository: none."
  READ (the architect's clone at origin main 99187fc2f5cf25daf65d37b8ca21ce212bf554d0): its
    parent dad394f4ac394ba9e2cce1bd2fa6f656c137ecea, whose parent is
    b29aeb6207a406ae3332cbc5ed62fe171fef6799, a straight chain; the plan's sha256
    31fe1c35aa4053829b10e7235f68f3bdc853af5fc26acd9fa9e37c2d7e3a7471, 5265928 bytes, 33121
    lines, last line "The decision log in this file ends at R918.", the dry run's figure
    for the date 2026-12-24; 12ax_open/brief_12ax_OPEN.md byte-identical to the
    architect's copy, sha256
    c5fefd6c37993efc90ec096c514c2ce98169cdd1aee9c0a2c9f6971d999468eb; 12ax_open/ holding
    twenty-five files; its gate_wall.txt reading "wall: 1160.131336447 s"; its
    beside_12ax_open.txt reading "encodes seen: 0",
    "pytest processes seen: 1 | pid 3361747 | start 2026-12-24T22:58:30Z | kind pytest, no file named",
    "all kinds together: 32 units, summed 8.0 s, wall covered 5.2 s of the gate's 1160.1 s; begun in the window with no end line at the read: none"
    and "the journal's text of none of the units names pytest or an encode"; the lines
    for pid 2250785 in the two host snapshots of 12aw_U1/gate_12aw_u1/ and of
    12aw_U1B/gate_12aw_u1b/, the gates R916(b) and R917(b) entered with nothing beside
    them; and the line for pid 2943309 in 12aw_U1B/beside_12aw_u1b.txt.
  READ (the PI's messages of this architect session): his words quoted in STATUS, the
    first given in reply to the two decisions (d) carries, the second in reply to the
    decision (b) carries.
  INFERRED — expectation (nothing below rests on it): that the pytest run of (b) lived
    4.5 to 9.5 s is the report's reading of one sample of a read made every 5 s.

R919(a) — The 12ax-OPEN final report is accepted as committed: item 0 dad394f (Block 316;
  r918.txt; the 12aw lane-line copy; the brief file), ledger 867661c; the evidence
  99187fc (twenty-four files: the script's printed and explained files, the read of
  what ran beside the gate, the launcher's output, the hold snapshot and the gate's
  nineteen files), ledger 04c9b4c. The script's run of record, exit 0 with seventeen
  readings and no difference, stands: it is the open's check (R883(b)). No file was
  held out. The 2026-12-25 nightly had not run at the script's read and stays for the
  closeout's. The report's four departures are accepted: the rules clauses read just
  after the first clock and fetch; one section added to the beside file, on services
  that did not both begin and end inside the window; the 5 s read made by two
  samplers that overlap; and the explaining program a corrected copy, the script
  itself run once.
R919(b) — The gate, and a reading of R864(a): the PI's ruling, in his word "B", on the
  decision as put, each on one line:
  ----- BEGIN the gate decision as put -----
  - **A. With nothing beside it, this gate only.** The next band moves to about 1045–1276 s (my arithmetic; the closeout computes it). I ask you again the next time a short test run appears.
  - **B. The same, and a standing reading so I stop asking (recommended).** Proposed wording: "Under R864(a), test runs of other lanes inside a gate's window do not make the gate confounded where their run time, summed, is under 60 s, whether or not any of them was a full suite. Anything more goes to the PI." Like R917(b), it stands beside the rules file and changes no word of R864(a). The cost is that a short but heavy run under 60 s would enter a mean uncounted; against a band 115 s wide either way, I judge that small.
  - **C. As confounded.** The band stays 1041–1271 s. A gate whose timing shows no disturbance leaves the mean over a seven-second event, and eleven of twenty-five gates are then confounded.
  ----- END the gate decision as put -----
  In it "I" and "my" are the architect and "you" the PI. What is ruled: option B. The
  12ax-OPEN gate, 1160.13 s, is a standard gate on main at dad394f, on an engine tree
  equal to 77677a0's, 3856 tests selected, green at the required counts, its ids 0 / 0
  against 12aw_close/collected_ids_12aw_close.txt, inside the band in force,
  1041–1271 s. No encode was seen beside it; one pytest run of another lane, which
  named no file and lasted under 10 s, was; it was not launched at a hold's bound. It
  enters this host state's series, its twenty-fifth member, with nothing beside it.
  The series has twenty-five members, ten confounded. The reading, in the words put
  and approved, stands from here: under R864(a), test runs of other lanes inside a
  gate's window do not make the gate confounded where their run time, summed, is
  under 60 s, whether or not any of them was a full suite; anything more goes to the
  PI. It is a reading for the rulings that enter gates, made by the architect and
  said to be so; it changes no word of R864(a) and is not entered in the rules file,
  as R917(b) is not; a brief or ruling that needs it cites it. From here the
  durations a gate is set against are 12ax_open/gate_12ax_open/durations_12ax_open.txt
  (R892(c)); the gate of record for counts and ids stays 12aw_U1B/gate_12aw_u1b/.
R919(c) — The architect's calls, not put to the PI, and one error of the architect's.
  Two services of other lanes ran beside the gate and are recorded, not confounding,
  under R864(a)'s line on a service that the snapshots of earlier clean gates also
  name: a system service of the kind uvicorn, pid 2250785, which the host snapshots
  of the 12aw-U1 and 12aw-U1B gates name, and which was restarted inside the window
  as pid 3361658; and a user service that ran from before the launch to after the
  exit, its child pid 2943309, which the 12aw-U1B gate's read names. The second rests
  on that gate's read and not on a snapshot of it, and is the architect's reading,
  said to be so. Neither disturbs the entry of the 12aw-U1B gate or R917(b). The
  report's finding 2 is a tools item: the program that sums other lanes' unit times
  skips a unit that began before the launch and has no end line; until it is
  changed, a brief that launches a gate orders the section Claude Code added here.
  Finding 3 is the architect's error: the plan's block for this open expects
  inventory --check in sync, and the 12ax-OPEN brief did not carry it; the engine
  tree is 77677a0's, where 12aw-U1B ran it, and the brief below runs it at its step
  0. Finding 1 is answered by (b).
R919(d) — What comes next: the PI's ruling, in his words "1 A2A", on decisions 1 and 2
  as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Slow lane: U2 on the paper key (recommended).** U2 fixes what a replaced PDF does to a paper's other records: findings F4 and F5 of INT-j12-8. It keeps the paper-key work moving while the read-out is one day old, and gives a second timing of the slow lane. The cost: U2 alone closes no row. INT-j12-8 closes only with U7, which also needs D6 and D9. It also needs two design rulings from you.
  - **B. Fast lane: a Class 1 package** of about five rows from an area other than acquisition. One ruling from you, after reading each diff. The last such package closed two of five rows.
  - **C. Fast lane: a wording package** (HK-ARCH's and A-5's remainders and the three documentation clauses on `verify_downloads`). This is the least of your time, and it removes three documentation lines that are true in one reading only.
  ----- END decision 1 as put -----
  ----- BEGIN decision 2 as put -----
  - **A. A read-only read first (recommended).** About the size of the KEYREAD's 12 minutes on the box. Then I put D3 and D4 to you with those counts. *Confidence: high.*
  - **B. Rule now.** My lean, unverified: D3 (b), change only the rows whose hash is the file's own; D4 (a), clear the confirmation when the hash differs. D4 (d) is the most exact but needs a migration, which belongs to P6. *Confidence: low* until the read.
  ----- END decision 2 as put -----
  In them "I" and "my" are the architect and "you" the PI. What is ruled: option A of
  each. Session 12ax works in the slow lane (FL2: no fast package runs in it), on U2
  of 12aw_KEYREAD/12aw_KEYREAD.md, the unit for findings F4 and F5 of INT-j12-8. D3
  and D4 are not ruled. The work begins with one read-only read, by the brief below:
  a unit's own Phase A, the package read not having measured what D3 and D4 turn on
  (SL3). It decides nothing and recommends no ruling. D3 and D4 are put to the PI on
  its read-out, and U2's brief follows his ruling on them. Each report from here
  gives its clock at its first step and at its last commit.
R919(e) — The count for session 12ax so far: no stop; one error of the architect's
  ((c)); one gate, with nothing beside it ((b)); two rulings of the PI's, on three
  decisions.
===== END r919.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ax-U2READ] — the slow lane's read for unit U2 (findings F4 and F5
  of INT-j12-8): what design choices D3 and D4 turn on. Item 0 first (R919 as Block 317;
  r919.txt; this brief committed as pasted). Then one read-only read-out. No row is
  fixed, marked, closed, moved or noted. STOP for the architect.
PURPOSE: The PI has not ruled D3 (what happens to a paper's asset rows when its PDF is
  replaced) or D4 (whether a replaced PDF clears a person's confirmation). Both turn on
  the stored hashes of PDFs, and the package read did not measure them. This read puts
  on disk, for the PI's ruling: which hashes are stored, by what and when; which row each
  reader takes; counts from the live database and the PDF folder; and what each option
  of D3 and D4 would change. It measures; it fixes nothing and recommends no ruling.
  Operational: two docs commits and reads. No engine, test, script or tool change. No
  gate, no pytest run, no engine command run, no model call, no live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ax-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AX-U2READ, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 317 appended by the tool; nothing
  else); 12ax_open/ (one new file, r919.txt; no file already there is changed); a new
  directory 12ax_U2READ/ (brief_12ax_U2READ.md at item 0; the read-out and its programs
  at step 3); ~/scratch/12ax-u2read/ (new); the claude-config ledger (one commit per
  evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every file under engine/, tests/, scripts/, analysis/,
  review_specs/ and data/ (read, never edited, and nothing under data/ created, moved,
  renamed or removed); the live database but for 2c's read-only counts; every tool (not
  one byte); every earlier evidence directory's files; 12aw_KEYREAD/ and 12ap_RELANE/
  (read and run, never edited); ~/scratch/12ar-ctrl/ (read, never edited); the held
  files (not opened); ollama.service (no model call). Both provider key names are set
  in the session's shell: no value is read, and every program of this brief is run
  with both removed from its environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)). The
  read-out's form is 12aw_KEYREAD/12aw_KEYREAD.md's, with the sections step 3 names.
  Read from the rules file before step 0, whole: R869(c) and R890(c). Readings the rules
  file does not hold, each from its ruling in the decision log: a scan before a commit
  reads what the commit adds (R891(a)); a file whose hit's whole token the record
  already holds is kept (R898(a)); a chain in which a later command must not run after
  a failed one is joined with && throughout or is one script file under its own bash
  (R913(c)).

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  15:48 America/Los_Angeles (UTC-08:00), which is 23:48 UTC on Thursday 2026-12-24; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Inside a window, and in the 15 minutes before one opens, no commit is made and
  nothing is written in the repository's working tree: hold and resume after 10:35 UTC;
  the reads may go on in scratch. Every date and opening is read from date -u. The
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the render; its made date is the ruling's own, 2026-12-24. The report gives the
  clock at step 0 and at the last commit, and the time held for a window, if any, apart
  (R919(d)).

TERMS (task-only):
  T1. The unit and its choices. U2, D3 and D4 are those of 12aw_KEYREAD/12aw_KEYREAD.md,
      read whole from its sections (3) and (4): U2 under the heading that begins
      "### U2.", D3 and D4 under the lines that begin "**D3." and "**D4.", each with its
      options (a) to (d). F4 and F5 are the findings of INT-j12-8 that file names so.
  T2. A stored hash: a column of the live schema that holds a hash of a PDF's bytes. The
      architect's clone shows two, to be confirmed and any other added:
      full_text_assets.pdf_hash and papers.pdf_content_hash. For each: every statement
      in engine/, scripts/ or analysis/ that writes it, by file, def, line number (a
      reading) and the line quoted, with the file whose bytes it hashes, the function
      and algorithm, and the moment in the paper's passage at which it runs; and every
      statement that reads it, with what it does with the value.
  T3. A reader: every statement in those three directories that reads full_text_assets,
      papers.pdf_local_path or papers.pdf_quality_check_status. For each, from quoted
      lines: which row it takes when a paper has several asset rows, one of NEWEST (by
      id or by another column, named), FIRST-MET (no order that picks one), or EVERY
      (it acts on each row); what it does with the row; and whether its def is REACHED
      in a reach table made at HEAD by 12ap_RELANE/reach_12ap_relane.py, run as its own
      usage says into ~/scratch/12ax-u2read/, its seeds named.
  T4. A writer: every statement there that writes full_text_assets.pdf_path,
      papers.pdf_local_path or papers.pdf_quality_check_status. For each, from quoted
      lines: what makes it run, which rows it changes, and what it records beside the
      value at that moment (a time, a hash, a path, nothing).
  T5. The live database is opened once, by a URI with mode=ro, by a committed program
      that prints counts and no row's content: no title, no path, no hash value. A file
      that an asset row's pdf_path or a paper's pdf_local_path names, where it is on
      disk under the review's own directory, may be opened read-only and hashed, by the
      algorithm T2 finds the writers use; a file elsewhere is counted and not opened.
      Nothing of a file's content is printed and nothing under data/ is written. No
      engine module is imported: where a count needs a rule of the engine's, the rule
      is restated in the program beside the engine's line, quoted in the read-out. A
      count that cannot be made within these limits is not made and is said not to be.
  T6. An option's account. For each option of D3 and of D4, and for any option the read
      adds and says it adds: the defs that would change, each REACHED or not; whether
      it needs a column, and so a migration; which of 2c's counts it would treat
      otherwise than HEAD does, as counts; which reader of T3 its result depends on;
      and what it would leave untrue, in words. Options and facts only: the read does
      not choose, rank or recommend.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ax-OPEN final report, as R919 quotes it in Section 1):
    "evidence-engine is at 99187fc2f5cf25daf65d37b8ca21ce212bf554d0 and claude-config at 04c9b4cdb123719e87a6c4c236de935a4dc68beb, both pushed and level."
  MEASURED (12aw_KEYREAD/12aw_KEYREAD.md, the counts of its section (3), quoted):
    "full_text_assets rows: 794"; "papers with a row: 455";
    "papers with more than one row: 336"; "rows whose pdf_path is not on disk: 74";
    "papers by pdf_quality_check_status: AI_CHECKED 17, HUMAN_CONFIRMED 364, None 9658";
    "the papers verify_downloads selects: papers: 392". Measured on 2026-12-24, before
    U1 and U1B; no live write has been made since.
  READ (the architect's clone of origin main at 99187fc2f5cf25daf65d37b8ca21ce212bf554d0):
    R1. The plan: sha256 31fe1c35aa4053829b10e7235f68f3bdc853af5fc26acd9fa9e37c2d7e3a7471,
        5265928 bytes, 33121 lines, last line "The decision log in this file ends at R918.",
        last block 316. In it 316 lines begin "**Block ", 273 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12ax_open/ holds
        twenty-five files and no r919.txt; there is no 12ax_U2READ/.
    R2. The architect's dry run of item 0 on a copy of that tree, the brief file a
        stand-in, made once with the date 2026-12-24 and once with 2026-12-25: r919.txt
        written from Section 1's text hashed to Section 1's value; the append printed
        "appended Block 317 (R919): +127" and --check-plan
        "Block 317 (R919): byte-identical True; generated 18244 B, plan 18244 B"; the plan
        then had 33248 lines and 5284172 bytes, the whole file with its line ends, and
        ended "The decision log in this file ends at R919."; its sha256, which holds the
        date, was 31accd5c5401cd86f98b292f3e59fd199a0aa4b09e70e6bee62aeb6de3c64ed8 with
        2026-12-24 and 95acb8cdad89c324f2691bcd1e5fd52268655c255c56fb1a35e8abdfe6c9d2c0
        with 2026-12-25; git diff --numstat read 127 and 0 for the plan. Every term of
        1d was run on it through checklib.py at the pinned bytes and held: O1 on the
        three paths; O2; O4's append, 18244 B and 127 newlines; O5 on the six kinds, 316
        to 317, 273 to 274, 37 to 37, 5 to 5, 219 to 219 and 1 to 1; O3 over fifty-seven
        files, and O3 given the directory 12ax_open/ in place of its files did not hold.
        The four controls of 1d(vi) did not hold, as planted. NOT RUN as the box will
        run it: (v), run with a stand-in list of four needles over the appended bytes,
        r919.txt, this brief's text and the three paths, finding nothing; and (iii) for
        the brief file. The architect has neither the needle list nor the brief file as
        pasted. Readings; the box's figures govern.
    R3. 12aw_KEYREAD/12aw_KEYREAD.md is
        d4e9682d0c19e83248708305daae16b72a9ad81efde1fa76adbc939903a6f6f4;
        12aw_KEYREAD/counts_12aw.py
        7b8f88b692fec59ef05afdfee8ca27010cf6fa1a53e50f38e8d4dbbe182b95a3;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12aw_close/pin_tuples_close.json
        aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f; checklib.py
        db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151.
    R4. Lines of the engine at HEAD, read by the architect for this brief's terms and
        for nothing else; what each def does is the read's to measure.
        engine/core/database.py's full_text_assets table holds the columns id, paper_id,
        pdf_path, pdf_hash, parsed_text_path, parsed_text_version, parser_used and
        parsed_at, and the file holds the line
        "ALTER TABLE papers ADD COLUMN pdf_content_hash TEXT". In
        engine/acquisition/verify_downloads.py the def verify_downloads holds
        "UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?" and an UPDATE of
        papers that sets download_status, pdf_local_path and acquisition_date, both
        under "if not dry_run:". engine/parsers/pdf_parser.py holds
        "UPDATE papers SET pdf_content_hash = ? WHERE id = ?" and a def verify_hashes.
        engine/acquisition/pdf_quality_import.py holds
        "UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' WHERE id = ?".
        engine/tools/inventory.py's docstring gives the drift check as
        "python -m engine.tools.inventory --check".
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 99187fc2f5cf25daf65d37b8ca21ce212bf554d0, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values; 12ax_open/ as R1 has it.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 04c9b4cdb123719e87a6c4c236de935a4dc68beb is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its hash, its
        files, its lane and its class.
    B3. The files of R3 have R3's hashes.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's figures, each printed beside the box's.
    X2. The inventory is in sync: .venv/bin/python -m engine.tools.inventory --check
        exits 0 at step 0 (R919(c)). A drift is reported with its output, and the read
        goes on.
    X3. The KEYREAD's counts quoted above are found again by 2c's program. One that
        differs is reported with both values.
    X4. R4's lines are found at HEAD as quoted.
    X5. The two columns T2 names are the only stored hashes of a PDF.
    X6. The reach program runs as its usage says and writes its table into scratch.

CONTRACT (steps, in order; evidence under ~/scratch/12ax-u2read/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; X2's check; 12ax_U2READ/ and ~/scratch/12ax-u2read/ absent, the second then
    made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ax_open/r919.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12ax-u2read/block317.json, in the keys transcribe_ruling.py's docstring
        names: tag R919; transcribed = the commit's UTC date; item
        "item 0 of the 12ax-U2READ brief"; made_by PI; made_date 2026-12-24; session 12ax;
        sentence form model, followed "12ax-U2READ brief"; prev_ends R918; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 317 beside -----
        r919.txt and the brief file it orders
        ----- END 317 beside -----
        ----- BEGIN 317 report -----
        the PI's words "1 A2A" and "B" and the 12ax-OPEN final report (item 0 `dad394f4ac394ba9e2cce1bd2fa6f656c137ecea`; evidence `99187fc2f5cf25daf65d37b8ca21ce212bf554d0`)
        ----- END 317 report -----
        ----- BEGIN 317 report_short -----
        the PI's words "1 A2A" and "B" and the 12ax-OPEN final report (item 0 dad394f; evidence 99187fc)
        ----- END 317 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R2's.
    1c. 12ax_U2READ/brief_12ax_U2READ.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AX-U2READ line, one trailing newline, written once by
        program; sha256, bytes and lines straight after, reported; not edited after
        (R784(g)(v)).
    1d. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan and adds two files; it removes nothing. No dated
        line is added: the report before this brief is accepted by a ruling (R872(a)).
        (i) O1: the staged set is exactly three: M the plan; A 12ax_open/r919.txt; A
            12ax_U2READ/brief_12ax_U2READ.md. O2 over those three: nothing else,
            ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan,
            each kind given as a tuple: lines beginning "**Block " change by one; lines
            beginning "The decision log in this file ends at R" by one; lines beginning
            "*Dated " by none; lines beginning "*Dated line, no note (R869(c), SL2), " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the one new block line is for 317 and
            R919; the staged plan's last line is
            "The decision log in this file ends at R919."; --check-plan prints
            "byte-identical True" and exits 0; the numstat of every staged file is read
            into the evidence (R772(c)).
        (iii) By hand: r919.txt has Section 1's sha256 and the brief file 1c's.
        (iv) O3, by files and never by a directory that gains a file (12ax_open/ gains
            one, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json,
            and every file 12ax_open/, 12aw_KEYREAD/ and 12ap_RELANE/ hold at HEAD, the
            lists taken from git ls-tree at HEAD, have HEAD's blob ids; ignored files
            not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r919.txt, the brief file, and the three paths as a path list.
            EXPECTED, to be measured: no hit. By hand, for a hit: the whole token that
            holds the needle, from one white space to the next, is sought as a fixed
            string in the files tracked at HEAD; a token the record already holds is a
            reading, reported with its needle's position in the list and not its text;
            one the record does not hold = STOP.
        (vi) Negative controls, on scratch copies and never on the repository: O1 given a
            fourth path does not hold; O4's append given HEAD's plan with one byte
            changed does not hold; O5 for "**Block " given a declared change of two does
            not hold; (v)'s read over the appended bytes with one needle's own text
            planted reports a hit. One that does not fail = UNPROVEN = STOP.
        The report lists the hand assertions of (ii), (iii) and (v) as hand-written.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message built from
        the staged set, modelled on 0876922ab7ed29a81fa55fe8493a09f21ee507c3's (a ruling
        with its file and the brief file). Push; level. Then the ledger row the hook
        wrote, in ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone
        staged, the message with its subject and trailers (R680(b)), other lanes' pending
        rows it carries counted and named in that message as the shared ledger names its
        lanes (R654(d)); push; level. A failure or a crash of the check = STOP, nothing
        committed (R705(d), R763(c)); the files are left as they stand on disk and
        reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The unit (T1): U2's entry, D3 and D4, each quoted whole from the KEYREAD; the
        lines of engine/acquisition/verify_downloads.py that U2's entry quotes, found
        again at HEAD by their text, with their line numbers now, U1 and U1B having
        changed that file since. A quoted line that is gone or changed is said to be.
    2b. The stored hashes (T2, X5), the readers (T3) and the writers (T4), each statement
        quoted. For verify_hashes: which row's path it takes for a paper with several,
        and which hash it compares with which file.
    2c. The counts (T5), each on a line of its own with its label:
        (i) Asset rows: in all; with pdf_hash NULL and not NULL; with pdf_path NULL or
            empty; with parsed_text_path NULL and not NULL. Papers with a row; by their
            number of rows, one, two, three or more.
        (ii) Papers with more than one row: those whose rows hold one distinct pdf_path
            and those that hold more; those whose rows' hashes that are not NULL are of
            one value, of more than one value, or all NULL.
        (iii) Rows whose pdf_path names a file that is not on disk: in all; how many are
            their paper's newest row by id; how many belong to a paper with another row
            whose file is on disk; how many have a hash; how many have a
            parsed_text_path; how many lie under the review's own directory by their
            path's text, and how many elsewhere.
        (iv) Rows with a file on disk and a hash: the hash equal to the file's, and not
            equal. Rows with a file on disk and no hash. For papers with more than one
            row and a file on disk: those where the newest row's hash is the file's,
            those where only an older row's is, and those where no row's is.
        (v) Papers: with pdf_content_hash; with pdf_local_path; with pdf_local_path on
            disk; with pdf_local_path equal to their newest asset row's pdf_path,
            differing from it, or with no row; with pdf_content_hash equal to the hash
            of the file at pdf_local_path, not equal, or the file missing; with
            pdf_content_hash equal to their newest row's pdf_hash, not equal, or one of
            the two NULL.
        (vi) The papers at HUMAN_CONFIRMED, and apart from them those at AI_CHECKED:
            in all; with a pdf_content_hash; with a hash on at least one asset row; with
            no stored hash of either kind; with the file at pdf_local_path on disk; of
            those with a file and a stored hash, how many have every stored hash equal
            to the file's, how many some and how many none; with more than one asset
            row; with more than one distinct hash among their rows.
        (vii) The papers verify_downloads selects, by its own selection restated: in
            all; with more than one asset row; with every row's pdf_path equal to
            pdf_local_path, and with at least one row that differs; at HUMAN_CONFIRMED.
        (viii) From the schema, named and not counted: every column of papers and of
            full_text_assets, and any other table, that records when a confirmation
            was made or on which file; or "none".
    2d. The options (T6): D3's four and D4's four, and any the read adds, each with its
        account. For D4 (a) and (b): whether AI_CHECKED is cleared too is stated as a
        sub-choice, with 2c(vi)'s counts beside it.
    2e. verify_downloads' dry-run flag, from its quoted lines: what a run with it reads,
        prints and writes, the files it renames or does not, and the database
        statements it skips. It is not run.
    2f. U2's test under each option, CC's proposal and said to be so: what a test that
        fails at HEAD would assert, in words, and the HEAD line that makes it fail;
        which of the three test files of verify_downloads it would join, with the
        number of ids 12aw_close/collected_ids_12aw_close.txt holds for each; and four
        facts from quoted lines: whether the fix or its test would open the live
        database, write under data/, load a model, or need a migration.
    2g. What U2's gate will stand on, measured now and changed by nothing: the pin tuples
        by 12l_U04/pin_tuples.py with both arguments, byte-equal to
        12aw_close/pin_tuples_close.json or not; the engine tree against
        77677a051638188ae3d5f94d684cd3233782d818 on the five engine paths (engine, tests,
        scripts, analysis, review_specs); and a grep of tests/ for verify_downloads and
        verify_hashes patched by name, each hit quoted.

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12ax_U2READ/:
    12ax_U2READ.md and every program that computed a figure, with the counts program's
    output as a file of its own. The read-out's sections: (1) the blocking answers
    first: the stored hashes, one line each, with how many rows or papers hold each;
    2c(iv)'s and 2c(vi)'s counts; each option of D3 and of D4 on one line with what it
    needs and what it would leave untrue; (2) the unit, 2a; (3) the stored hashes, the
    readers and the writers, 2b; (4) the counts, 2c, whole; (5) the options, 2d; (6) the
    dry-run flag, 2e; (7) the test, 2f; (8) 2g; (9) method; (10) findings, listed and
    not acted on, any other row of the plan that a line read here belongs to among
    them; (11) what could not be established within T5's limits. It recommends nothing
    and decides nothing. It names no other lane's unit, worktree or project, and it
    prints no path under data/, no title and no hash value.
    Before the commit every file to be staged is read by O8, the whole-components rule,
    with B4's needle list and no other needle; a hit whose whole token the record does
    not hold = that file is not staged and the commit waits for a ruling; negative
    control, the same read over a scratch copy of the read-out with one needle's own
    text planted must report a hit, else UNPROVEN = STOP. The step-3 check, from the
    library: O1, the staged set is exactly the files this step names, every one as A;
    O2; O3 by files, every file under engine/, tests/, scripts/, analysis/ and
    review_specs/ that the read-out quotes a line of has HEAD's blob id; one negative
    control, O1 given one path more does not hold. <check> && <commit>, one line, after
    one dry run; docs(session-reports) scope (R751(e)); the message modelled on
    2be8bb1997f7cf940049232853461f3c47dc45d5's. Push; level. The fingerprint compared
    once after the push, by the command this session's 12ax-OPEN step 4c used,
    IDENTICAL. The ledger row as at 1e.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held; X2's exit status printed.
  G2. Step 1: one commit that passed 1d in one chain, its four controls having failed as
      planted; r919.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: every stored hash has its writers and readers; every reader has T3's
      answer and every writer T4's; every count of 2c is printed by a program or said
      not to be made; every option of D3 and D4 has its account; 2e and 2f are answered
      from quoted lines.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths and none under data/ changed; pushed, level, fingerprint
      IDENTICAL; the ledger row.

OUT OF SCOPE: any fix, edit, test or branch; any pytest run; any run of verify_downloads,
  of verify_hashes or of any other engine command, with or without a dry-run flag; any
  row marked, closed, moved, re-laned, re-classed or noted; any ruling, ranking or
  recommendation on D3, D4, U2 or any other choice or unit; U2's brief; any gate; any
  edit to a tool or to the reach program; any rules-file change; any plan line but item
  0's; any write to the live database and any print of a row's content from it; printing
  anything of a PDF's content; anything created, moved, renamed or removed under data/;
  deleting or moving anything under ~/scratch; killing or signalling any process; either
  primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ax-u2read/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, its own fault included, and a corrected check runs only under a ruling
  (R705(d), R763(c)). A count arrived at by eye is said to be so; a computed one is quoted
  from its output. A line number is a reading; a place is known by its quoted line. A
  proof that files are unchanged never uses git status on a path git ignores. This
  repository's files and the report name no unit, worktree or project of another lane;
  the shared ledger names its lanes by design. TIMING's working-tree hold, T1 to T6 and
  T5's limits are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clock at step 0 and at the last commit, and any time held for a
  window. Then (0) B1 to B4 each as held or not, the claude-config chain from 04c9b4c,
  X2's output. (1) item 0: the rendered header; r919.txt's and the brief file's sha256,
  bytes and lines; what the append and --check-plan printed; R2's figures each beside
  the box's; the check's result lines, (v)'s count of hits, the hand assertions named,
  the four controls' lines; the commit, its staged names, its ledger commit. (2) the
  read-out's section (1) whole, quoted from the committed file. (3) 2c's counts whole,
  quoted from the program's output. (4) the readers and writers, one line each. (5) the
  options of D3 and D4, one line each. (6) 2e, 2f and 2g, each in a few lines. (7) the
  read-out commit, its staged names, the O8 read's count of files and hits and its
  control line, the ledger commit, the last fingerprint line. Then findings and CC's
  own departures, numbered, each with its quoted line, anything in R1 to R4 or X1 to X6
  the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an unproven
  control = STOP before that commit. An expectation mismatch (X1 to X6), a quoted line
  that is gone, a count that cannot be made, and a pre-existing finding outside U2 are
  reported and the read continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U2, a fix, a test or any other brief. Await the
  next brief or ruling in this session.
  STOP-12AX-U2READ

CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R914; not in the decision log)
================================================================================

R914 accepts the 12aw-OPEN final report and is transcribed at item 0 of the brief below,
by transcribe_ruling.py, as Block 312. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r914.txt. The
lines between them, exclusive of those two, are the byte content of r914.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r914.txt: sha256
2e2b044d4e6319558dff4d4f88c8de05090959a15872a13500c01efb550a7dd0, 8998 bytes with its
line ends, 110 lines, one trailing newline. The ruling holds four marker lines of its
own, inside R914(b) and R914(d), each beginning with two spaces and five hyphens; they
are lines of the file, and neither of this section's two marker lines is one of them.

===== BEGIN r914.txt =====
RULING [evidence-engine 12aw-R914] — the 12aw-OPEN final report accepted; the PI's two
  rulings: the opening gate, 1189.69 s, is green and enters the series confounded; next,
  one slow-lane unit, begun by a Phase A read of INT-i12-77 with INT-j12-7 and INT-j12-8;
  four errors of the architect's in the open brief
STATUS: PI ruling, 2026-12-24 UTC, session 12aw, on architect recommendation, on the PI's
  words "1 A 2 A" and the 12aw-OPEN final report (item 0
  1918897788500cb2032c253262dad5a51bf0bf59; evidence
  1ea1bf9fe9611275900bb27f011bc70735de7a3e). Transcribe at item 0 of 12aw-KEYREAD by
  transcribe_ruling.py, in the block after R913's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aw-OPEN final report, quoted; wrapped lines joined):
    "Repository: HEAD is 1ea1bf9fe9611275900bb27f011bc70735de7a3e, clean and level with origin.";
    "claude-config: 128525ae2046f64e9fddcf16209a109213bb880e, clean and level.";
    "Commit 1918897788500cb2032c253262dad5a51bf0bf59, parent 2216d99; ledger commit 198e842f9cc4b5476225608c3f2808f41d1ea35a, carrying one row of another lane.";
    "Summary: 3834 passed, 17 deselected, 1 xfailed, 2 warnings, exit code 0, ids 0 / 0.";
    "Wall time: 1189.69 s, inside 1029–1257 s.";
    "Ollama journal in the window: no entries, so no load, generate or request.";
    "Nightly (2d): last read 20261223; logs after it: none.";
    "I5: 251c969acdec57fdaa2c4f43a0b104b984d35d43e5913154e19d83bc30ed1612, 739 B, 23 lines.";
    "Processes: this session is pid 2074882, started 2026-12-24T07:25:33Z, state S."
  READ (the architect's clone at origin main 1ea1bf9fe9611275900bb27f011bc70735de7a3e): its
    parent 1918897788500cb2032c253262dad5a51bf0bf59, whose parent is
    2216d99e6de1b89466f45c699ea9a5201e8c09f5, a straight chain; the plan's sha256
    b2ef933d4093335038e15bf87eaa709a8798c39c203e1da0bd40389d8b404f13, 5147310 bytes, 32331
    lines, last line "The decision log in this file ends at R913.", the dry run's figure;
    12aw_open/brief_12aw_OPEN.md byte-identical to the architect's copy, sha256
    1a24173284e902a804dd1d08b8a06bcbdda44f5a8132ddcffabc933944f86136; 12aw_open/ holding
    twenty-three files, no hold_snapshot.txt and no
    gate_12aw_open/host_snapshot_before_gate.txt; its gate_wall.txt reading
    "wall: 1189.688434508 s"; its beside_12aw_open.txt reading
    "pytest, a selection: 26 processes, summed 850 s, longest 137 s, wall covered 334 s of 1190; first +0 s, last end +384 s; .py arguments per run [1, 3, 4, 5, 6, 48]",
    "encode: 1 processes, summed 4 s, longest 4 s, wall covered 4 s of 1190; first +300 s, last end +304 s; .py arguments per run [0]"
    and, of the ten runs that began 4 s after the run that named 48 files,
    "whether that is a full test suite of that lane is not known from this read";
    gate_12aw_open/host_snapshot.sh the same blob as 12av_open/gate_12av_open/'s; and
    each run of characters in gate_12aw_open/host_snapshot_after_gate.txt that begins
    "/home/" held whole by a file tracked at 1918897788500cb2032c253262dad5a51bf0bf59.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the two decisions (b) and (d) carry.
  INFERRED — expectation (nothing below rests on it): the two held-out files' hashes,
    bytes and lines are the report's, read from a table whose cells were wrapped in the
    paste; the next closeout's held-files list measures them where they lie.

R914(a) — The 12aw-OPEN final report is accepted as committed: item 0 1918897 (Blocks 309,
  310 and 311; r913.txt; the 12av lane-line copy; the brief file), ledger 198e842; the
  evidence 1ea1bf9 (twenty-two files: the script's printed and explained files, the read
  of what ran beside the gate, the launcher's output and eighteen of the gate's nineteen
  files), ledger 128525a. The script's run of record, exit 0 with seventeen readings
  and no difference, stands: it is the open's check (R883(b)). Two files were held out
  by 4a's path read, unedited in ~/scratch/12aw-open/ (R835(b), R908(c)):
  hold_snapshot.txt and gate_12aw_open/host_snapshot_before_gate.txt; they join the
  held files at the next closeout's list, fifteenth and sixteenth, and are not opened.
  The 2026-12-24 nightly had not run at the script's read and stays for the closeout's.
  The report's departures are accepted: 2, one wait of 6 s by pid before the launch,
  which R805(f) did not order and which was not made at a hold's bound; 3, a read of
  other lanes' test runs every 5 s beside the gate, added as a section of the beside
  file; 7, the explaining program corrected and run again, the script itself run once.
R914(b) — The gate: the PI's ruling, in his words quoted in STATUS, on decision 1 as
  put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Enter it as confounded (recommended).** It stays in the series and out of the mean, so the band stays 1029–1257 s. The cost is ten confounded gates of twenty-two.
  - **B. Enter it with nothing beside it.** The mean's four gates become 1152.90, 1144.65, 1144.90 and 1189.69 s, and the next band moves to about 1043–1273 s (my arithmetic; the closeout computes it). This reads all three doubts in the gate's favour, and lets a gate that ran 46 s over the mean widen the band.
  *Confidence: high* on A. I would rule this gate only and leave the wording of R864(a) for the tools change, where that question already waits for you.
  ----- END decision 1 as put -----
  In it "I" and "my" are the architect and "you" the PI. What is ruled: option A. The
  12aw-OPEN gate, 1189.69 s, is a standard gate on main at 1918897, on an engine tree
  equal to e5433d2's, green at the required counts, its ids 0 / 0 against
  12av_close/collected_ids_12av_close.txt, inside the band in force, 1029–1257 s. It
  enters this host state's series, its twenty-second member, confounded, on three
  things R864(a) does not settle: an encode of about 4 s ran in its window; the test
  runs of other lanes that the added read saw lasted 850 s summed, above a third of
  the gate's wall time, and covered 334 s of it, below a third; and ten of those runs,
  side by side, named 48 test files between them, which may or may not have been a
  full suite. It stays in the series and out of the mean. This is a ruling on this
  gate only: no word of R864(a) is changed, and which of the two measures its second
  test means is put to the PI with the tools change. The series has twenty-two
  members, ten confounded. The durations reference stays the 12av-OPEN gate's.
R914(c) — The architect's calls, not put to the PI, and four errors of the architect's
  in the 12aw-OPEN brief, none of which changed a result. One: 4a's by-hand sentence
  would have held out a file that names another lane's project even where the record
  already holds that name, which is narrower than R898(a); Claude Code kept
  gate_12aw_open/host_snapshot.sh and gate_12aw_open/host_snapshot_after_gate.txt on
  R898(a), and that is accepted (the report's finding 5; the READ above). Two: 1f
  ordered other lanes' pending ledger rows named while the constraints said no project
  of another lane is named anywhere; the two ledger messages stand as written, the
  shared ledger naming its lanes by design, and a brief's constraint on names reads
  as one on this repository's files and reports (finding 6). Three: 4a's three path
  controls assumed a hold snapshot with no failing candidate; the controls as Claude
  Code read them, by the planting and again over a copy without the failing lines,
  are accepted (finding 4). Four: 3a's sentence on "this session" took in a
  root-owned service in the chain of parents; a reading of that file, not corrected
  (finding 8). Finding 1 is answered by (b).
R914(d) — What comes next: the PI's ruling, in the same words, on decision 2 as put, each
  on one line:
  ----- BEGIN decision 2 as put -----
  - **A. One slow-lane unit (recommended):** the Phase A for INT-j12-7, INT-j12-8 and INT-i12-77, to time the lane that holds 137 of 202 rows.
  - **B. A Class 1 fast package** from an area other than acquisition.
  - **C. A wording package** (HK-ARCH's and A-5's remainders).
  *Confidence: moderately high* on A.
  ----- END decision 2 as put -----
  What is ruled: option A. Session 12aw works in the slow lane (FL2: no fast package
  runs in it). The work begins with one Phase A read, by the brief below: INT-i12-77's
  Phase A as R596(c) states it, with INT-j12-7 and INT-j12-8, which R906(b) ordered
  worked with that row. It is read-only and decides nothing. The units, their order
  and what each needs from the PI are ruled on that read-out (SL3). The lane's time is
  measured from that brief's step 0, and each report from here gives its clock at its
  first step and at its last commit.
R914(e) — The count for session 12aw so far: no stop; four errors of the architect's
  ((c)); one gate, confounded ((b)); one ruling of the PI's, on two decisions.
===== END r914.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aw-KEYREAD] — the slow lane's Phase A read of three Class 1 rows:
  INT-i12-77 (the paper-key joins, R596(c)) with INT-j12-7 and INT-j12-8 (R906(b)). Item 0
  first (R914 as Block 312; r914.txt; this brief committed as pasted). Then one read-only
  read-out. No row is fixed, marked, closed, moved or noted. STOP for the architect.
PURPOSE: SL3 has a package's Phase A read every row once before any unit is briefed. This
  read puts on disk, for the PI's ruling on the units, every engine path that reads a
  paper key from an external or human-produced file or writes one into an artifact for
  people, which identifier each uses and what it cross-checks (R596(c), R596(d)); where
  the two verify_downloads rows stand at HEAD; the design choices a fix would have to
  make, as options; and a proposed division into units. It measures; it fixes nothing
  and recommends no ruling. Operational: two docs commits and reads. No engine, test,
  script or tool change. No gate, no pytest run, no reproducer run, no model call, no
  live write, no branch.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12aw-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AW-KEYREAD, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 312 appended by the tool; nothing
  else); 12aw_open/ (one new file, r914.txt; no file already there is changed); a new
  directory 12aw_KEYREAD/ (brief_12aw_KEYREAD.md at item 0; the read-out, its table and
  its programs at step 3); ~/scratch/12aw-keyread/ (new); the claude-config ledger (one
  commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD; the
  three rules files and CLAUDE.md; every file under engine/, tests/, scripts/, analysis/,
  review_specs/ and data/ (read, never edited, and nothing under data/ created, moved or
  removed); the live database but for 2e's read-only counts; every tool (not one byte);
  every earlier evidence directory's files; 12ap_RELANE/, 12i_ee/, 12i_review_w1/,
  12j_review_w2/ and 12av_C1READ/ (read and run, never edited); ~/scratch/12ar-ctrl/
  (read, never edited); ~/scratch/12aw-open/ and its two held-out files (not opened);
  the held files (not opened); ollama.service (no model call). Both provider key names
  are set in the session's shell: no value is read, and every program of this brief is
  run with both removed from its environment (R896(c)).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its file name under
  docs/session-reports/tools/. Every repository script is run with .venv/bin/python
  (R656(d)). Every text this brief carries between markers, and the brief file, is written
  by a program from the session's transcript of this paste, never retyped (R887(a)). The
  read-out's form is 12av_C1READ/12av_C1READ.md's (a package read with its table beside
  it), with the deltas TERMS states. Read from the rules file before step 0, whole:
  R869(b), R869(c), R869(d) and R890(c). Readings the rules file does not hold, each from
  its ruling in the decision log: a scan before a commit reads what the commit adds
  (R891(a)); a file whose hit's whole token the record already holds is kept (R898(a));
  a chain in which a later command must not run after a failed one is joined with &&
  throughout or is one script file under its own bash (R913(c)). R596(c) and R596(d)
  are read whole from the decision log, in the row dated 2026-10-10 whose ruling cell
  begins "R596 — Amends R595", and R906(b) from Block 304.

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  00:00 America/Los_Angeles (UTC-08:00), which is 08:00 UTC on Thursday 2026-12-24; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Inside a window, and in the 15 minutes before one opens, no commit is made and
  nothing is written in the repository's working tree: hold and resume after 10:35 UTC;
  the reads may go on in scratch. Every date and opening is read from date -u. The
  block's transcribed date is the item-0 commit's UTC date, read by date -u straight
  before the render; its made date is the ruling's own, 2026-12-24. For the PI's timing
  of the slow lane (R914(d)) the report gives the clock at step 0 and at the last commit,
  and the time held for a window, if any, apart.

TERMS (task-only):
  T1. The rows, three: INT-i12-77, INT-j12-7 and INT-j12-8.
  T2. A path (R596(c)): one place in engine/, scripts/ or analysis/ that reads a paper key
      from an external or human-produced file, or writes one into an artifact for people.
      A file name counts as such a file where a paper is found from it. Each path is given
      by file, def, line number (a reading) and the line quoted, with: its direction, READS
      or WRITES; the kind of file or artifact, in words; the identifier it uses, one of ID
      (a bare papers.id), EE-ID ("EE-" and papers.id), EE-COLUMN (papers.ee_identifier) or
      OTHER, said in words; and what else of the row's or file's content it reads, writes
      or checks beside the key (a title, a DOI, a review, a hash, a time, nothing).
  T3. For a path that READS, two answers, CC's judgement from quoted lines and said to be
      so. The trigger of R596(c): YES (the key is joined to a paper through an identifier
      other than the one the file was keyed with, the two named), NO, or NOT-ESTABLISHED
      (and why). The cross-check of R596(d): PRESENT (what is checked against the paper
      the key names, and what happens on a mismatch) or ABSENT (the key alone is
      trusted). For a path that WRITES: what an importer of that artifact could check
      the key against, from what the artifact carries.
  T4. Where the paths come from. First the start list, each item found again at HEAD by
      its content: the ten targets the lane list of record gives INT-i12-77; the paths
      its plan row and dated notes name (the six import paths, the two pages' export and
      the workbook builder of Wave 2's row 19; the site on INT-g6-2;
      verify_downloads); the paths of 12i_ee_locate.md; and the places of
      12av_C1READ/12av_C1READ.md for the two verify_downloads rows. Then a search of
      engine/, scripts/ and analysis/ by a committed program, its patterns stated in the
      read-out and each pattern's count of hits printed; every hit is classed by the
      program's table as a path, as a path already on the start list, or as not a
      path, with the reason. A path the start list lacks is added and said to be added.
  T5. Whether a row's finding stands at HEAD, one of STANDS, ALREADY-MET or CHANGED, the
      lines that decide it quoted. For INT-j12-7 and for each of INT-j12-8's findings as
      its plan row now counts them (the three its note of 2026-12-23 names, and the one
      R908(b) added), 12av_C1READ's places are found again at HEAD by their quoted lines;
      a place that has moved or changed is said to have. For INT-i12-77 the answer is
      T2 and T3 over every path. No reproducer is run.
  T6. A design choice: a point where a fix cannot be written without choosing between
      behaviours that no ruling and no row text settles. Each is stated as a question,
      with the options CC sees, what each would change in code and on disk in words, the
      rows it bears on and the lines that raise it. The read-out states choices and
      options; it does not choose. To be covered, with any other the read finds: the
      form of a PDF file name that holds the paper's own id, and how
      _match_file_to_paper reads it back; what verify_downloads records when the file
      is one it has just judged invalid; what happens to the full_text_assets rows of a
      paper whose PDF is replaced (R602); whether a replaced PDF clears HUMAN_CONFIRMED
      (R908(b)); what an importer cross-checks, for each kind of file, given what that
      file carries today, and which files carry nothing but a key; and whether
      papers.ee_identifier has a writer (R602's item 12).
  T7. A proposed unit: a set of findings one brief could fix with one failing test or
      set of tests, one fix and one gate (SL3). For each: the rows or findings it would
      close or leave open; its fix files, each with a kind decided by a program from
      its path (TEST, ANALYSIS, ENGINE, DOCUMENT, OTHER) and, for ANALYSIS and ENGINE
      files, each def it would change, or its module level, REACHED or not in a reach
      table made at HEAD by 12ap_RELANE/reach_12ap_relane.py, run as its own usage says
      into ~/scratch/12aw-keyread/, its seeds named; its test shape, one of FAILS-FIRST
      (what it would assert, in words, and the line at HEAD that makes it fail), PIN or
      NO-TEST-SEEN; four facts, each from quoted lines: whether its fix or test would
      open the live database, write under data/, load a model, or need a migration;
      which design choices of T6 it waits on; which units must come before it and why;
      and whether it changes what Run 7's command computes or measures. The division
      is CC's proposal, said to be so; the ruling makes the units.
  T8. Lanes and unit keys, readings: for each of the three rows, from the lane list of
      record, its class, package, state, lane and unit key, and every other row with
      the same unit key, with its lane; and the rulings and dated notes that have moved
      any of them since (R906(b)). The read moves no row and decides no lane.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aw-OPEN final report, as R914 quotes it in Section 1):
    "Repository: HEAD is 1ea1bf9fe9611275900bb27f011bc70735de7a3e, clean and level with origin.";
    "claude-config: 128525ae2046f64e9fddcf16209a109213bb880e, clean and level.";
    "I5: 251c969acdec57fdaa2c4f43a0b104b984d35d43e5913154e19d83bc30ed1612, 739 B, 23 lines."
  READ (the architect's clone of origin main at 1ea1bf9fe9611275900bb27f011bc70735de7a3e):
    R1. The plan: sha256 b2ef933d4093335038e15bf87eaa709a8798c39c203e1da0bd40389d8b404f13,
        5147310 bytes, 32331 lines, last line "The decision log in this file ends at R913.",
        last block 311. In it 311 lines begin "**Block ", 268 begin
        "The decision log in this file ends at R", 37 begin "*Dated ", 5 begin
        "*Dated line, no note (R869(c), SL2), ", 219 are six-cell rows whose first cell
        begins "INT-", and the line "## Decision log" is there once. 12aw_open/ holds
        twenty-three files and no r914.txt; there is no 12aw_KEYREAD/.
    R2. The architect's dry run of item 0 on a copy of that tree, the date 2026-12-24 and
        the brief file a stand-in: r914.txt written from Section 1's text hashed to
        Section 1's value; the append printed "appended Block 312 (R914): +121" and
        --check-plan
        "Block 312 (R914): byte-identical True; generated 15247 B, plan 15247 B"; the plan
        then had 32452 lines and 5162557 bytes, the whole file with its line ends, sha256
        ea478a547d5118264c9f35858ab02d8ade8c5a10cd3907d33d7579067681e103 (it holds the
        date), and ended "The decision log in this file ends at R914."; git diff --numstat
        read 121 and 0 for the plan. Every term of 1d was run on it through checklib.py
        at the pinned bytes and held: O1 on the three paths; O2; O4's append, 15247 B
        and 121 newlines; O5 on the six kinds, 311 to 312, 268 to 269, 37 to 37, 5 to 5,
        219 to 219 and 1 to 1; O3 over fifty-three files, and O3 given the directory
        12aw_open/ in place of its files did not hold. The four controls of 1d(vi) did
        not hold, as planted. NOT RUN as the box will run it: (v), run with a stand-in
        list of four needles, finding nothing; and (iii) for the brief file. The
        architect has neither the needle list nor the brief file as pasted. Readings;
        the box's figures govern.
    R3. 12ap_RELANE/lanes_12ap_relane.tsv is
        e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4;
        12ap_RELANE/reach_12ap_relane.py
        86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224;
        12av_C1READ/12av_C1READ.md
        1c0b27a130a27386180377d49a66cb2061b43d8d7b8997cddfa33780c4872924;
        12i_ee_locate.md, in docs/session-reports/session-12/,
        31771bee6f57949c5ec917d5e77ddae49fe904a546a101e145f1e9f193b7832a. The reader
        files INT-i12-77's row names are there: 12j_review_w2/readers/L09a.md, L09b.md
        and L13.md; and L10.md for the two verify_downloads rows.
    R4. The lane list gives INT-i12-77 as Class 1, P5, OPEN, its lane FAST, its unit key
        "importers-paper-key-cross-check", the only row of that key, with ten targets in
        four files: analysis/paper1/human_import.py,
        engine/adjudication/screening_adjudicator.py,
        engine/adjudication/ft_screening_adjudicator.py and
        engine/acquisition/pdf_quality_import.py. The plan's rows for INT-j12-7 and
        INT-j12-8 each hold a note dated 2026-12-23 that moves the row to the slow lane
        and says it is worked with INT-i12-77; INT-i12-77's own note of that date says
        the two are worked with it and moves it nowhere. Whether FL9 or R906(b) puts
        INT-i12-77 in the slow lane is not ruled; T8 puts the facts on disk.
    R5. engine/acquisition/verify_downloads.py and tests/test_verify_downloads.py do not
        differ between d5137101ce5cde82360736da114bde0d6ebb50f8, the HEAD 12av_C1READ
        read at, and HEAD. The architect read no engine file for this brief: what each
        path does is the read's to measure.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 1ea1bf9fe9611275900bb27f011bc70735de7a3e, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch, one worktree; the
        plan at R1's values; 12aw_open/ as R1 has it.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); 128525ae2046f64e9fddcf16209a109213bb880e is
        HEAD or an ancestor of it, and each commit after it removes no ledger row of this
        lane and leaves this lane's lane lines in place, each listed with its hash, its
        files, its lane and its class.
    B3. The files of R3 have R3's hashes; checklib.py and transcribe_ruling.py have the
        hashes the 12aw-OPEN brief's R2 gives.
    B4. The needle list ~/scratch/12ar-ctrl/needles_other_homes.txt is present and holds
        at least one line. It is never committed, copied into the repository or quoted.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's figures, each printed beside the box's; with the commit on another UTC date
        the byte and line figures hold and the plan's sha256 differs.
    X2. The lane list and the plan give the three rows as R4 has them.
    X3. The reach program runs as its usage says and writes its table into scratch. A
        table that differs from 12ap_RELANE/reach_12ap_relane.tsv is expected, the tree
        having moved since; the count of lines that differ, and whether any verdict of
        a def this read names differs, are reported.
    X4. Every place 12av_C1READ gives for the two verify_downloads rows is found at HEAD
        by its quoted line, at the same line number (R5).

CONTRACT (steps, in order; evidence under ~/scratch/12aw-keyread/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B4; 12aw_KEYREAD/ and ~/scratch/12aw-keyread/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12aw_open/r914.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP; the file is
        not edited to reach a match (R739(b)).
    1b. ~/scratch/12aw-keyread/block312.json, in the keys transcribe_ruling.py's docstring
        names: tag R914; transcribed = the commit's UTC date; item
        "item 0 of the 12aw-KEYREAD brief"; made_by PI; made_date 2026-12-24; session 12aw;
        sentence form model, followed "12aw-KEYREAD brief"; prev_ends R913; and the three
        values between the markers, each without the eight leading spaces, on one line:
        ----- BEGIN 312 beside -----
        r914.txt and the brief file it orders
        ----- END 312 beside -----
        ----- BEGIN 312 report -----
        the PI's words "1 A 2 A" and the 12aw-OPEN final report (item 0 `1918897788500cb2032c253262dad5a51bf0bf59`; evidence `1ea1bf9fe9611275900bb27f011bc70735de7a3e`)
        ----- END 312 report -----
        ----- BEGIN 312 report_short -----
        the PI's words "1 A 2 A" and the 12aw-OPEN final report (item 0 1918897; evidence 1ea1bf9)
        ----- END 312 report_short -----
        Render the block to stdout and read its header as one sentence; then --append;
        then --check-plan. A refusal = STOP, nothing committed, the plan as it then stands
        reported. What the append and the check print is quoted beside R2's.
    1c. 12aw_KEYREAD/brief_12aw_KEYREAD.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AW-KEYREAD line, one trailing newline, written once by
        program; sha256, bytes and lines straight after, reported; not edited after
        (R784(g)(v)).
    1d. The item-0 check, written from the library (R890(c)), its per-commit values from
        its arguments or the files it checks (R742(b)); it opens no held file. Item 0
        appends one block to the plan and adds two files; it removes nothing. No dated
        line is added: the report before this brief is accepted by a ruling (R872(a)).
        (i) O1: the staged set is exactly three: M the plan; A 12aw_open/r914.txt; A
            12aw_KEYREAD/brief_12aw_KEYREAD.md. O2 over those three: nothing else,
            ignored files not examined, and the check says so.
        (ii) O4's append: HEAD's plan, by git show, is the start of the staged plan; the
            appended bytes are kept for (v). O5, between HEAD's plan and the staged plan,
            each kind given as a tuple: lines beginning "**Block " change by one; lines
            beginning "The decision log in this file ends at R" by one; lines beginning
            "*Dated " by none; lines beginning "*Dated line, no note (R869(c), SL2), " by
            none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the one new block line is for 312 and
            R914; the staged plan's last line is
            "The decision log in this file ends at R914."; --check-plan prints
            "byte-identical True" and exits 0; the numstat of every staged file is read
            into the evidence (R772(c)).
        (iii) By hand: r914.txt has Section 1's sha256 and the brief file 1c's.
        (iv) O3, by files and never by a directory that gains a file (12aw_open/ gains
            one, and by directory O3 does not hold): the three rules files, every file
            docs/session-reports/tools/ holds at HEAD, 12aa_SETUP/rules_glosses.json,
            and every file 12aw_open/, 12ap_RELANE/ and 12av_C1READ/ hold at HEAD, the
            lists taken from git ls-tree at HEAD, have HEAD's blob ids; ignored files
            not examined.
        (v) O8, the whole-components rule, with B4's needle list and no other needle, over
            what this item 0 adds and nothing HEAD already holds: the bytes (ii) found
            appended, r914.txt, the brief file, and the three paths as a path list.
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
        the staged set, modelled on 6a2fafc132dfa2695643910c8b9db58648af4bcf's (a ruling
        with its file and the brief file). Push; level. Then the ledger row the hook
        wrote, in ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone
        staged, the message with its subject and trailers (R680(b)), other lanes' pending
        rows it carries counted and named (R654(d)); push; level. A failure or a crash of
        the check = STOP, nothing committed (R705(d), R763(c)); the files are left as they
        stand on disk and reported.

  STEP 2 — The read (read-only). Every count in the read-out is computed by a committed
    program and quoted from its output; a judgement is said to be CC's.
    2a. The rows (X2, T8): for each of the three, from the lane list: class, package,
        state, lane, targets and unit key, and every other row with the same unit key,
        with its lane; from the plan, found by its first cell: the row's text whole, with
        its dated notes; from each reader file its row names: the finding's section, by
        its heading. R596(c), R596(d) and R906(b), each quoted whole from the plan.
    2b. The paths (T2, T4), each quoted at HEAD, with T3's answers. The search program's
        patterns, each pattern's count of hits, and every hit's class.
    2c. The two verify_downloads rows (T5, X4): each place found again; each finding as
        STANDS, ALREADY-MET or CHANGED.
    2d. The design choices (T6), each with its options and the lines that raise it.
    2e. What the choices stand on, measured read-only and changed by nothing. From the
        live database, opened once by a URI with mode=ro, counts and no row's content:
        papers in all; papers whose ee_identifier is NULL; distinct non-NULL
        ee_identifier values; papers whose ee_identifier, where present, is "EE-" and
        their own id zero-padded as canonical_filename pads it, and papers where it is
        not; full_text_assets rows in all, papers with more than one such row, and rows
        whose pdf_path names a file that is not on disk; papers at HUMAN_CONFIRMED. From
        the review's PDF directory, by a listing and no file opened: the number of files
        by name form (the forms canonical_filename and _match_file_to_paper know, each
        counted, and every other form counted together), and the number of canonical
        names that two or more papers would share at HEAD, computed from the database's
        own columns by canonical_filename's rule, restated in the program and not
        imported. A count that cannot be made without opening a file or importing an
        engine module is not made and is said not to be.
    2f. The proposed units (T7), in a proposed order, each with its T7 answers; and
        beside them, for R596(c)'s last sentence, the paths counted by T3's two answers.
        Whether the class may be lowered is the ruling's.
    2g. What a unit's gate will stand on, measured now and changed by nothing: the pin
        tuples by 12l_U04/pin_tuples.py with both arguments, byte-equal to
        12av_close/pin_tuples_close.json or not; the engine tree against
        e5433d2ced2960353798668c12fd60347e4f3f15 on the five engine paths (engine,
        tests, scripts, analysis, review_specs); for each TEST fix file that exists at
        HEAD, the number of ids 12av_close/collected_ids_12av_close.txt holds for it;
        and a grep of tests/ for each ENGINE or ANALYSIS fix file's changed defs patched
        by name, each hit quoted.

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit). In 12aw_KEYREAD/:
    12aw_KEYREAD.md; paths_12aw_keyread.tsv, one line per path, one per place of the two
    verify_downloads rows and one per fix file of a proposed unit (row id, file, def,
    line number, the line, direction, artifact kind, identifier, what else is carried
    or checked, T3's two answers, whether the finding stands, proposed unit, file kind,
    reached or not and by which seeds); and every program that computed a figure. The
    read-out's sections: (1) the blocking answers first: the paths counted by direction,
    by identifier and by T3's two answers, each path on one line; the findings of the
    two verify_downloads rows by whether they stand; the proposed units on one line
    each; (2) each row in turn, its text, its paths or places, and what stands; (3) the
    design choices, 2d with 2e's counts beside the choice each bears on; (4) the
    proposed units, 2f; (5) 2g; (6) lanes and unit keys, T8; (7) method, the search's
    patterns among it; (8) findings: any row found mis-described, already met, or
    holding a path its start list did not see, and any other row of the plan that a
    path found here belongs to, listed and not acted on; (9) what could not be
    established without running a test or opening a file. It recommends nothing as
    decided. It names no other lane's unit, worktree or project.
    Before the commit every file to be staged is read by O8, the whole-components rule,
    with B4's needle list and no other needle; a hit whose whole token the record does
    not hold = that file is not staged and the commit waits for a ruling; negative
    control, the same read over a scratch copy of the read-out with one needle's own
    text planted must report a hit, else UNPROVEN = STOP. The step-3 check, from the
    library: O1, the staged set is exactly the files this step names, every one as A;
    O2; O3 by files, every file under engine/, tests/, scripts/, analysis/ and
    review_specs/ that holds a path or a place or is a fix file at HEAD has HEAD's blob
    id; one negative control, O1 given one path more does not hold. <check> && <commit>,
    one line, after one dry run; docs(session-reports) scope (R751(e)); the message
    modelled on b8feecda8049ed0a87d80ba8a279b4ba2acc3f90's. Push; level. The fingerprint
    compared once after the push, by the command this session's 12aw-OPEN step 4c used,
    IDENTICAL. The ledger row as at 1e.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B4 held.
  G2. Step 1: one commit that passed 1d in one chain, its four controls having failed as
      planted; r914.txt at the architect's hash; pushed, level; the ledger row.
  G3. Step 2: every path of the start list is found or said to be gone; every path has
      its direction, artifact kind, identifier and T3's answers; every finding of the
      two verify_downloads rows has T5's answer; every design choice T6 names is stated
      with options; every proposed unit has its T7 answers; 2e's counts are printed by
      a program or said not to be made.
  G4. Step 3: the O8 control reported its hit; the staged set as named; no file under
      the five engine paths changed; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: any fix, edit, test or branch; any pytest run and any reproducer run; any
  row marked, closed, moved, re-laned, re-classed or noted; any ruling or recommendation
  on a unit, a design choice, a class or a lane; any unit brief; any gate; any edit to a
  tool, to the lane list or to the reach program; any rules-file change; any plan line
  but item 0's; any write to the live database and any read of a row's content from it;
  opening any PDF; anything created, moved or removed under data/; deleting or moving
  anything under ~/scratch; killing or signalling any process; either primer; any model
  call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12aw-keyread/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, its own fault included, and a corrected check runs only under a ruling
  (R705(d), R763(c)). A count arrived at by eye is said to be so; a computed one is quoted
  from its output. A line number is a reading; a place is known by its quoted line. A
  proof that files are unchanged never uses git status on a path git ignores. This
  repository's files and the report name no unit, worktree or project of another lane.
  TIMING's working-tree hold, T1 to T8 and 2e's limits are this brief's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then the clock at step 0 and at the last commit, and any time held for a
  window. Then (0) B1 to B4 each as held or not, the claude-config chain from 128525a.
  (1) item 0: the rendered header; r914.txt's and the brief file's sha256, bytes and
  lines; what the append and --check-plan printed; R2's figures each beside the box's;
  the check's result lines, (v)'s count of hits, the hand assertions named, the four
  controls' lines; the commit, its staged names, its ledger commit. (2) the read-out's
  section (1) whole, quoted from the committed file. (3) the design choices, one line
  each, with the count of options. (4) the proposed units, one line each, with what
  each waits on. (5) 2e's counts and 2g's lines. (6) T8's lines. (7) the read-out
  commit, its staged names, the O8 read's count of files and hits and its control line,
  the ledger commit, the last fingerprint line. Then findings and CC's own departures,
  numbered, each with its quoted line, anything in R1 to R5 or X1 to X4 the box
  contradicts among them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an unproven
  control = STOP before that commit. An expectation mismatch (X1 to X4), a start-list
  path that is gone, a finding that no longer stands, and a pre-existing finding outside
  the three rows are reported and the read continues. A spec premise that does not
  survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start a unit, a fix, a test or any other brief. Await
  the next brief or ruling in this session.
  STOP-12AW-KEYREAD

CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R869, PI ruling 2026-12-18 UTC; not on disk)
================================================================================

R869 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 267).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r869.txt: sha256 36185bb9d2c35a3cb7b23294ce10e39cf0e17bb298685d36172ca1b4f4893bd6,
            9356 bytes, 105 lines, one trailing newline.

===== BEGIN r869.txt =====
RULING [evidence-engine 12ap-R869] — 12ap-RELANE accepted; the lane list of record and the
  reach program of record named; the rule text of both lanes adopted in the PI's words
  "approve FL1 to FL9, SL1 to SL4 and the "One task per handoff" wording as written"
  (R869(b) the fast lane, R869(c) the slow lane, R869(d) the clauses they amend); the two
  split units slow by FL9; three ids into Tier A and the rules file regenerated; next, the
  Phase A for SL1's script
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  words "approve FL1 to FL9, SL1 to SL4 and the "One task per handoff" wording as written"
  and the 12ap-RELANE final report (item 0 82c39f2a7fa39d52fb3a4711fe5a5fe5b482e8a3;
  read-out 7ebe5c421f9c643d103886d18d00fdc9c657998b). Transcribe at item 0 of the
  12ap-OPENSCRIPT-A brief below, by transcribe_ruling.py, in the block after R868's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-RELANE final report, quoted; wrapped lines joined): "With the reach
    rule corrected, the lane list of record is 131 SLOW and 95 FAST of 226 rows."; "Only
    the eighteen rows of the 12ap-TRACE answer 7 changed lane, each from SLOW to FAST, and
    no row that stayed SLOW changed its L."; "Commit:
    82c39f2a7fa39d52fb3a4711fe5a5fe5b482e8a3, parent cd3d523, made by check && commit.";
    "Ledger: 97d2175."; "Commit: 7ebe5c421f9c643d103886d18d00fdc9c657998b, parent 82c39f2;
    pushed, level, clean."; "Ledger: 4d371b4."; "Controls: all eight hold";
    "ollama-preflight-vram-and-env has INT-j12-49 SLOW and INT-n12-1 FAST".
  READ (the architect's clone at origin main 7ebe5c4): the two commits in a straight chain
    on cd3d523; the plan's last line "The decision log in this file ends at R868."; nothing
    changed under engine, tests, scripts, analysis, review_specs, data or the rules files
    since cd3d523; 12ap_RELANE/12ap_RELANE.md 57cf534e…3fab, lanes_12ap_relane.tsv
    e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4 and
    reach_12ap_relane.py 86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224
    at the report's hashes; in lanes_12ap_relane.tsv, two candidate units with rows in both
    lanes: P7 screeners-paper-id-run-calls, INT-g12-8 FAST and C48 SLOW; P7
    ollama-preflight-vram-and-env, INT-j12-49 SLOW and INT-n12-1 FAST; STANDING_RULES.md's
    section for R510, "Each close records pre-tag rows in / out and counts by class."; R508
    and R607 are not among the file's one hundred sections.
  READ (the PI's message stamped 2026-12-18 03:07 UTC, and the architect's two messages it
    answers): his words in STATUS; the rule text as put, quoted in (b), (c) and (e).
  INFERRED: none that a clause below rests on.

R869(a) — The 12ap-RELANE final report is accepted as printed: item 0 82c39f2 (Block 266 by
  the tool; r868.txt and the brief file at the architect's hashes; the rules files
  untouched), ledger 97d2175; the read-out 7ebe5c4, nine files, none held out, ledger
  4d371b4. E1 held. CC's departures, its findings (4) 5 to 9, are accepted as reported;
  none changes a figure. The lane list of record is 12ap_RELANE/lanes_12ap_relane.tsv
  (e7b7f32642a7f9097c3c08b7af5fcdf766d60dec70fc4ef878ecefc88b7c39b4), read with R869(b)'s
  FL9, which makes INT-g12-8 and INT-n12-1 SLOW: 133 SLOW and 93 FAST of 226 rows, a
  reading. The reach program of record, "the official reach program" of FL4, is
  12ap_RELANE/reach_12ap_relane.py
  (86cf600746feb1f22eeb3d70b9071efe4e5a041c9667fa35b8429f00d7f9e224) in its mode of record,
  until a ruling adopts another.
R869(b) — From this ruling the fast lane is the text between the markers, adopted in the
  PI's words as put. In it "I" is the architect and "you" is the PI; "the official lane
  list" is the lane list of record named in (a); a unit is a candidate unit (unit_key)
  until a package's Phase A confirms its units:
  ----- BEGIN the fast lane as adopted -----
  - **FL1. Which rows.** A row is fast only if the official lane list (12ap-RELANE) marks it fast. A fast row found to need slow handling moves to the slow lane. No row moves from slow to fast without a ruling.
  - **FL2. How it runs.** One package per session, unattended, on a branch of the main checkout. The wording batch counts as one package. No live-database write, no migration, no model load. No slow-lane work runs at the same time.
  - **FL3. Each row.** First a test that fails, committed, which proves the problem still exists. Then the fix, in one commit naming the row. A row whose test cannot be made to fail is left alone and reported. A wording row has no test.
  - **FL4. The program check at the end.**
    - The row's test fails before its fix and passes after.
    - No working line changed in code Run 7 can reach, or in an answer-format class, as the official reach program measures it.
    - The pin is unchanged.
    - For a wording row: only comments, docstrings and documents changed.
    A row that fails is taken off the branch and listed slow.
  - **FL5. The suite.** One full test run on the branch, compared test by test with main's last green gate. Any new failure blocks the merge.
  - **FL6. Review.** A second agent gets the diff and the row texts, but not the session's reasoning. For each row by name it answers three things: does the fix address the problem, does the test check it, and did anything else change. I read every Class 1 row's diff.
  - **FL7. One ruling per package:** merge or not, on the report, the review and my reading. After a merge, one attended step marks the rows CLOSED and runs one gate on main.
  - **FL8. Class 1 rows** enter the fast lane only after you have seen the first fast package's results.
  - **FL9.** When a unit has rows in both lanes, the whole unit goes slow.
  ----- END the fast lane as adopted -----
R869(c) — From this ruling the slow lane is the text between the markers, adopted in the
  PI's words as put. In it "you" is the PI. Until the script SL1 names is validated and
  adopted by a ruling, an open is made as the last open was, by the 12ap-OPEN brief's form;
  a clean report's dated line under SL2 takes its form and place from the ruling that first
  uses it:
  ----- BEGIN the slow lane as adopted -----
  - **SL1. Opens and closeouts.** A validated script does the mechanical checks and prints only what differs from expected. The open brief carries the ruling to transcribe and any exceptions. These stay at every open:
    - the fingerprint;
    - the repository's state;
    - leftover processes;
    - the scheduled jobs read against the expected nightly;
    - the gate, with its hold and band.
    The recount and the row count happen at package close only. Earlier briefs are no longer re-read whole at each open.
  - **SL2. Rulings.** A clean report is accepted by one dated line in the plan: the date, the session, the report's hashes, and "accepted; nothing to decide". A full ruling is written for any decision of yours, any stop, and any finding that needs a disposition.
  - **SL3. Units.** The package Phase A reads every row once. Each unit then gets one brief: failing test, fix, gate. A unit gets its own Phase A only where the package read did not cover how it works. Several units run per session, and a session closes at the end of the day or of the package.
  - **SL4. Unchanged:** the live-database rules, the fingerprint, a full gate after every engine commit, the band and hold, the held files, and full process for migrations 023 and 024, the freeze, the tag and Run 7.
  ----- END the slow lane as adopted -----
R869(d) — What (b) and (c) amend. R607's "one Phase A read-out per package covering every
  row in it" stands for both lanes; its "one handoff per fix unit" stands for the slow
  lane, and for the fast lane a package is one handoff. R508's full process for a Class 1
  row, its Phase A per row and its ruling per row, stands for a SLOW row; for a FAST Class
  1 row FL3 to FL8 take its place. In R510, "Each close" reads as each package close, a
  fast package's included; a session close records no row count. R541 and R543 stand. Where
  a clause of the rules file orders a step at every open that SL1 removes, it stands until
  the ruling that adopts SL1's script names it and amends it.
R869(e) — The project instructions are the PI's text. As approved, their line "One task per
  handoff with explicit verification checkpoint; never monolithic multi-task specs" reads,
  in the architect's words as put: "one task per handoff, where a fast-lane package or a
  slow-lane session's set of units counts as one task". The PI makes that edit himself; no
  brief touches it.
R869(f) — At the item 0 that transcribes this ruling, three lines are added to the id
  list's Tier A, "A R869(b)", "A R869(c)" and "A R869(d)", with a gloss for each carried in
  the brief below, and STANDING_RULES.md is regenerated by the command of record. Its
  pre-commit check allows the three header lines, the three new sections and "Named by"
  lines that only append ids, by R766(b); no section leaves the file.
R869(g) — Carried: the Phase A for SL1's script (the brief below); P1's read (R867(e),
  decision 3, A); the wording batch, the first fast package; and R866(h)'s items,
  unchanged. Next: the brief below, read-only after its item 0, which stops for the PI.
===== END r869.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-OPENSCRIPT-A] — Phase A for SL1's script (R869(c)). Item 0: R869
  as the next block; three ids and their glosses; STANDING_RULES.md regenerated; this brief
  committed as pasted. Then a read-only read-out: every step of an open and a closeout, what
  SL1 does with it, what the script would check and how it would be validated. STOP for the PI.
PURPOSE: Put on disk what the ruling that adopts SL1's script needs: the steps, the clauses of
  the rules file each rests on, what session_open_check.py does today, and a contract for the
  script. No tools change, no engine change, no row moved, no gate, no model call, no live
  write. The read-out recommends nothing as decided (R801(g)).
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-RELANE ran in. If this block as pasted does not end with the line
  STOP-12AP-OPENSCRIPT-A, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: the plan (Block 267 by the tool, nothing else); 12ap_open/r869.txt;
  docs/plan/standing_rules_ids.txt (three lines added); docs/plan/standing_rules_glosses.json
  (three keys added); docs/plan/STANDING_RULES.md (regenerated by the command of record); a
  new directory 12ap_OPENSCRIPT_A/; ~/scratch/12ap-openscript-a/ (new); the claude-config
  ledger; git push on both. STOP / DO NOT TOUCH: as the 12ap-TRACE brief's list, with
  ~/scratch/12ap-openscript-a/ in place of ~/scratch/12ap-trace/, and with the three rules
  files touched only as above; docs/session-reports/tools/ not one byte.

FORM: 12ap_open/brief_12ap_OPEN.md (sha256
  3c0d371c3ce760ea36b3a494dd4116a674f46f0749da028fbe5f4ba6b7a3763a, 1102 lines) for its item 0,
  which changed the id list and regenerated the rules file (0352e3e), and for the regeneration
  command of record it names; 12ap_RELANE/brief_12ap_RELANE.md for step 0 and the read-out's
  commit. Read both Sections 2 whole before step 0. This brief governs where they differ.

TIMING: as the 12ap-TRACE brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 19:07 America/Los_Angeles (UTC−08:00), which is 03:07 UTC on Friday 2026-12-18.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-RELANE final report, as R869 quotes it): HEAD
    7ebe5c421f9c643d103886d18d00fdc9c657998b, parent 82c39f2, pushed, level, clean;
    claude-config at the ledger commit 4d371b4 or an accepted descendant.
  READ (the architect's clone at 7ebe5c4; re-read on the box):
    R1. The plan sha256 0a5d3623f9ac7a2bc05b99babb6d8ff623439863b329542fe94b071934182dd0,
        4370773 bytes, 27170 lines, last line "The decision log in this file ends at R868.",
        223 "ends at" lines. STANDING_RULES.md
        02120cd6e3e896130f5166a07e4b347ca90a394856c926ddc474f460da81aed5; the id list
        71413ed9beadc1d32d65b08201bdfaabea6f10a57456298ea8a83e1770c8c396, its line "A R864(a)"
        the last of Tier A; standing_rules_glosses.json
        7c52d5e24d8de62031389121111f59fa4eea1404c2018b8009a11a81ced067c7, 49 keys, which
        json.dumps(…, indent=1, ensure_ascii=False) plus one newline reproduces byte for byte;
        12aa_SETUP/rules_glosses.json
        2a4e785c7edb0eb9552a9a1c753dae396592ace990171f1a2c4e5f07153e9dfe; extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2;
        session_open_check.py 49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4,
        181 lines; 12ao_CLOSE/brief_12ao_CLOSE.md
        c2d7f658a67dd20cc0a9a43b8df44032c41cacb98d4402f665d6f283cb3f0bc1, 844 lines;
        12ap_SORT/steps_12ap_sort.tsv
        19bba7297fcb80b8912aeb8b6de69ca916c7a2eccdc33d8aca1dd7980025efc4.
    R2. The architect's dry run in a scratch clone of 7ebe5c4, with Section 1's r869.txt and
        the glosses below: Block 267 by transcribe_ruling.py, item "item 0 of the
        12ap-OPENSCRIPT-A brief", beside "the brief file it orders", sentence model, followed
        "12ap-OPENSCRIPT-A brief", prev_ends R868: --append "+116", nothing removed; the plan
        27286 lines, last line "The decision log in this file ends at R869."; --check-plan
        "byte-identical True". Then the three id lines after "A R864(a)", the three keys, and
        the command of record: it printed "wrote docs/plan/STANDING_RULES.md: 103 clauses of
        2112"; numstat STANDING_RULES.md "91 13", the id list "3 0", the glosses "4 1"; the 13
        removed lines are the three header lines and ten "Named by" lines, each of whose
        replacements only appends ids; three new sections, R869(b), R869(c) and R869(d); no
        section removed; Selection "Tier A 95, Tier B 8, 103 of 2112 clauses in the log".
        Readings; the box's own run governs.
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config at 4d371b4 or a descendant, as the 12ap-TRACE brief's I1.
    I2. --append only appends: the plan's "−" count read and matched to zero.
    I3. The regeneration's changed lines are only those R766(b) allows and R869(f) names: the
        three header lines, the three new sections, and "Named by" lines whose new text is the
        old text with ids appended. Any other changed line, or a section removed, = STOP.
  INFERRED — expectation (report a mismatch, continue):
    E1. R2's counts.

CONTRACT (evidence under ~/scratch/12ap-openscript-a/):
  STEP 0 — Pre-check, as the 12ap-RELANE brief's step 0 with R1 and I1 above. A mismatch in
    anything but a health reading = STOP before item 0.
  STEP 1 — Item 0, one commit, with 0352e3e as the model for its check:
    1a. 12ap_open/r869.txt from Section 1, hashed straight after against Section 1's hash.
    1b. block267.json with R2's values, transcribed the commit's UTC date, made_date
        2026-12-18, report "the PI's words "approve FL1 to FL9, SL1 to SL4 and the "One task
        per handoff" wording as written" and the 12ap-RELANE final report (item 0
        `82c39f2a7fa39d52fb3a4711fe5a5fe5b482e8a3`; read-out
        `7ebe5c421f9c643d103886d18d00fdc9c657998b`)", report_short with short hashes and no
        backticks; render, compare with Block 266's order, --append.
    1c. The id list: the three lines "A R869(b)", "A R869(c)", "A R869(d)" inserted after the
        line "A R864(a)", nothing else changed.
    1d. The glosses: the three keys between the markers below added to
        docs/plan/standing_rules_glosses.json, which is then written as json.dumps(…,
        indent=1, ensure_ascii=False) plus one newline (the round trip of R1 checked first).
        ----- BEGIN the three glosses -----
 "R869(b)": "The fast lane, FL1 to FL9: only rows the lane list of record marks fast; one package per unattended session on a branch; a failing test first, then the fix, one commit a row; a program check, one suite run, a second agent's review and one ruling a package; Class 1 rows only after the first fast package's results; a unit with rows in both lanes goes slow.",
 "R869(c)": "The slow lane, SL1 to SL4: a validated script does an open's mechanical checks while the fingerprint, the repository's state, leftover processes, the jobs read and the gate stay; a clean report is accepted by one dated line; one Phase A a package, then one brief a unit; the live-database rules, the gate, the band and hold, the held files, the migrations, the freeze, the tag and Run 7 unchanged.",
 "R869(d)": "R607(c)'s one handoff a unit holds for the slow lane and a fast package is one handoff; R508's per-row process holds for slow Class 1 rows and FL3 to FL8 replace it for fast ones; R510's close is a package close; an open's step SL1 removes stands until the ruling adopting SL1's script amends it."
        ----- END the three glosses -----
    1e. STANDING_RULES.md regenerated by the command of record (the form's), stdout to an
        evidence file.
    1f. The brief file 12ap_OPENSCRIPT_A/brief_12ap_OPENSCRIPT_A.md, this whole block, written
        once and hashed.
    1g. The check, made from 0352e3e's by replacement, its diff printed whole: Block 267
        byte-identical; the plan's "−" zero and the plan HEAD's plus Block 267 and nothing
        else; "ends at" 223 to 224; last line "…ends at R869." once; six-cell INT- rows 218
        and 218; "*Dated " 31 and 31; the id list HEAD's with 1c's three lines and nothing
        else; the glosses HEAD's keys plus 1d's three, values equal; I3, every changed line
        classed; the staged set exactly six paths (the plan, 12ap_open/r869.txt, the id list,
        the glosses, STANDING_RULES.md, the brief file). Then check && commit; fingerprint
        --compare before and after the push; level; the ledger row.
  STEP 2 — The read (read-only), into ~/scratch/12ap-openscript-a/.
    2a. Steps. From steps_12ap_sort.tsv and the two form briefs (the last open, the last
        closeout), one line per step in steps_12ap_openscript.tsv: what it does; the clauses of
        STANDING_RULES.md (at the 1g commit) that order it, by id, each with its quoted line;
        and SL1's disposition, one of KEEP (one of SL1's five kept checks), SCRIPT (mechanical,
        moves into the script), PACKAGE (the recount and the row count, to package close), or
        DROP (a re-read SL1 ends), with the words of SL1 or R869(d) it rests on; UNSURE where
        the text does not settle it, never guessed.
    2b. The clauses. Every clause of STANDING_RULES.md that orders or shapes a step at an open
        or a closeout, listed with the steps of 2a it governs and whether SL1, by its words,
        leaves it standing, moves it into the script, or would need amending when the script
        is adopted (R869(d)). Computed from 2a's table.
    2c. session_open_check.py, read whole: each check it makes, its input, its output, and
        which step of 2a it covers; what it does not cover among the SCRIPT steps.
    2d. Expected values. Each value an open checks against: where it comes from today (a
        report, the expected-values block, a file on disk, a command), and whether a script
        could compute it from committed files and the box without a person or a brief
        supplying it. Each listed; none assumed.
    2e. The contract proposed for the script, as text and not code: its inputs; each check,
        with its expected value's source; what "differs from expected" means for each and
        what it prints; its exit codes; its negative controls (each check made to fail on a
        fixture or a copy); what it must never do (no write under data/, no connection to
        live, no model load, no git write, no file of another lane opened, no held file
        opened); and how it is validated before adoption: the proposal of record is that it
        runs beside the next open made by the 12ap-OPEN form and the two results are compared
        line by line. Options where the record leaves room, each with what it costs, none
        chosen.
    2f. The read-out, 12ap_OPENSCRIPT_A.md: the blocking answers first (steps by disposition;
        the clauses that would need amending, by id; what the existing tool covers; the
        expected values a script cannot compute); then 2a to 2e; then findings, and what could
        not be established read-only.
  STEP 3 — Commit 12ap_OPENSCRIPT_A/: the read-out, steps_12ap_openscript.tsv and any helper
    that computed a figure, with its output. Staged set exactly those (asserted); nothing
    under engine/, tests/, scripts/, analysis/, review_specs/, data/, docs/plan/ or
    docs/session-reports/tools/. The hold-out scan and its negative control as the 12ap-TRACE
    brief's step 3. Fingerprint IDENTICAL before and after the push; level; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1g, I3 held; ledger. G3.
  Every step of the two form briefs has one line in 2a's table with a disposition or UNSURE
  and its quoted basis. G4. Every figure in the read-out computed with its command. G5. Nothing
  changed but item 0's six paths and the new directory; no tool changed; fingerprint
  IDENTICAL; ledger.

OUT OF SCOPE: building or changing the script or any tool; any rule text beyond R869; any
  change to how the next open is made; P1; any fast-lane or slow-lane work; any gate; /wrap.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool refuses
  or that does not read, I2 false, I3 false, or a check failure or crash at 1g (R763(c)) =
  STOP before the item-0 commit. E1's mismatch is reported and the work continues. A step
  whose disposition the text does not settle is UNSURE, never guessed. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not build the script. Await the next brief or ruling in this
  session.
  STOP-12AP-OPENSCRIPT-A

CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R873, PI ruling 2026-12-18 UTC; not on disk)
================================================================================

R873 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 271).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r873.txt: sha256 938eab4bd10c48b3d4bdc742aad00bd909906e22fffd6ac345895821235681aa,
            7626 bytes, 98 lines, one trailing newline.

===== BEGIN r873.txt =====
RULING [evidence-engine 12ap-R873] — 12ap-P1READ accepted; P1's close ruled in the PI's
  words "as recommended" (1 to 5 as put): 25 rows CLOSED on their tests, A-7 CLOSED with
  its rest in C56, the six owed rows CLOSED by R514 with their rests carried, INT-h12-2
  CLOSED as refuted; INT-l12-12 one slow-lane unit, U42; P1 closes when U42 lands; no
  standing rule
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  words "as recommended" and the 12ap-P1READ final report (item 0
  0192e88a6e9da18f9c1e7616c05679228c914a82; read-out
  b4b3c17e5202650704c572d9af5e74665adbc526). Transcribe at item 0 of the 12ap-U42 brief
  below, by transcribe_ruling.py, in the block after R872's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-P1READ final report, quoted; wrapped lines joined): "Item 0 is 0192e88
    (ledger 02cd56d)."; "The read-out is b4b3c17 (ledger c303b77)."; "The two reads agree
    on 32 of the 33. E2's reading held exactly."; "STILL-OPEN (1): INT-l12-12. U14 landed,
    but the glued-period rule at engine/core/locator.py:67 is unchanged, and no collected
    test covers it."; "DIFFER (1): A-7, CLOSABLE in one read and UNSURE in the other.";
    "Five findings hold at HEAD. INT-h12-2's does not: its mechanism is refuted, and its
    comparison rehearsal, U13, already ran and closed."; "Six OPEN rows are already
    recorded closed elsewhere in the plan, but their cells carry no closing mark: A-1,
    A-1N, INT-g12-7, INT-l12-14, INT-m12-1 and INT-m12-4 (plan:3332, 3346, 8830).".
  READ (the architect's clone at origin main b4b3c17): the two commits in a straight chain
    on 63eebce; verdicts_12ap_p1read.tsv
    (f7ef273a5317e592da5068ca9a6942b13fe45f8d243b87b3f3d182bec101fe86), 39 ids, whose
    verdict_of_record is CLOSABLE for A-1, A-1N, A-10, A-11, C34, E-TEST, E-UNITMAP,
    INT-g12-4, INT-g12-7, INT-g6-1, INT-i12-1, INT-i12-2, INT-i12-3, INT-i12-38, INT-i12-4,
    INT-i12-6, INT-i12-9, INT-l12-1, INT-l12-14, INT-l12-18, INT-l12-20, INT-l12-25,
    INT-m12-1, INT-m12-4 and INT-p12-2; plan:721, INT-l12-12, Class 3, "P1, closing with
    unit U14", "locator-1 can report a raw-exact snippet as `fuzzy`";
    engine/core/locator.py (c4cde150…7392) :47 "LOCATOR_VERSION = "locator-1.1"", :54
    "_PUNCT_GLUED_RE = re.compile(r"(?<=\w)\.(?=\w)")", :92 "if norm_snippet in
    norm_text:", and :31, "`LOCATOR_VERSION` names this algorithm. Changing the
    normalisation, the window"; plan:3849, "U14's Phase A — INT-i12-7 and INT-i12-8 (R590:
    the `LOCATOR_VERSION` bump, audit-side, outside the pin)"; plan:3871, ""locator-1.1"
    (R675(f))".
  READ (the PI's message stamped 2026-12-18 05:27 UTC, and the architect's message it
    answers): his words in STATUS; the five decisions as put, quoted in (b).
  INFERRED: none that a clause below rests on.

R873(a) — The 12ap-P1READ final report is accepted as printed: item 0 0192e88 (SL2's first
  dated line; Block 270; "A R872(a)" and the rules file regenerated, 104 clauses; the brief
  file), ledger 02cd56d; the read-out b4b3c17, seventeen files, none held out, ledger
  c303b77. CC's departures 1 to 4 are accepted; none changes a verdict.
R873(b) — P1's close, in the PI's words "as recommended". As put, each item and table line
  on one line:
  ----- BEGIN decisions 1 to 5 as put -----
  1. **Mark the 25 closable rows CLOSED,** each with a note naming its test, at the next item 0. *Confidence: high.* Two readers, a program check of every quote and test, and a gate of record stand behind each.
  2. **Close A-7** with a note that its remaining half is C56 in P7. *Confidence: high.* The same problem is already on the list.
  3. **The six owed rows.**
     - **A.** P1 stays open until each is done. Some wait on P6's migration 023, the first live run, or the Anthropic comparison arm, so P1 would stay open for months.
     - **B.** P1 closes now. Each row's remaining item moves, with a note, to where it is already owed:
  | Row | Still owed | Goes to |
  | --- | --- | --- |
  | B-F17 | the pyproject read | P7 |
  | INT-i12-5 | attempt 1's path | after the rehearsal |
  | INT-i12-69 | its recorded form | P6 with migration 023 |
  | INT-m12-2 | its check | the first live-tier run |
  | INT-w12-1 | its arm | the cloud work after the tag |
  | INT-g12-1 | a decision of yours | listed below |
     I recommend B. *Confidence: moderately high.* Nothing owed is lost, and P1 stops blocking the counts.
  4. **INT-l12-12.** One slow-lane unit: the locator is on Run 7's path. It gets a failing test, the fix and a gate. P1 closes when it lands. *Confidence: high.*
  5. **The pin rows.**
     - Close INT-h12-2 by note: both readers agree its mechanism is refuted.
     - The other five stay slow. They must land before the freeze smoke (R539).
     - Whether the comparison rehearsal runs again is decided once, after the last of them lands, not row by row.
     *Confidence: moderate.* It turns five rehearsal decisions into one.
  ----- END decisions 1 to 5 as put -----
R873(c) — The marks, at the item 0 of the brief below, each a note in the closing form of
  record (the note on INT-i12-10, f9f455e), appended to the row's last cell, nothing else
  in the row changed: the 25 CLOSABLE rows of (READ) CLOSED by R514 on the unit that landed
  them, with the collected tests both reads name; A-7 CLOSED by R514 on its unit, its
  swallow at scripts/run_pipeline.py:181 C56's in P7; B-F17, INT-g12-1, INT-i12-5,
  INT-i12-69, INT-m12-2 and INT-w12-1 CLOSED by R514 ("capability beyond that test stays in
  its owning state"), each note naming its remainder and where it goes as decision 3's
  table does; INT-h12-2 CLOSED, its mechanism refuted at HEAD by both reads, U13 having run
  and closed. Thirty-three rows in all, each counted until P1 closes (R753(d)(ii)). The
  remainders are carried items from here: the pyproject read in P7; attempt 1's path after
  the rehearsal; INT-i12-69's recorded form with P6's Phase A and migration 023;
  INT-m12-2's check at the first live-tier run; INT-w12-1's arm with the cloud work after
  the tag; INT-g12-1's decision, the PI's.
R873(d) — U42, a slow-lane unit under SL3, for INT-l12-12 (Class 3, P1), under the brief
  below: a failing test first, on the parent; then the fix: locate() reports EXACT, score
  1.0, when the snippet as supplied, stripped of leading and trailing whitespace, occurs
  verbatim in the parsed text, before any normalised comparison; nothing else in
  normalize() or the fuzzy path changes; LOCATOR_VERSION becomes "locator-1.2", as
  locator.py:31 asks of a change to how a snippet is located and as R675(f) set
  "locator-1.1"; audit-side and outside the pin, as R590 records for U14's bump. This
  design is the architect's; the unit's read confirms it against the code before the edit
  and stops on a contradiction. Then the gate, and the evidence.
R873(e) — P1 closes when U42 has landed: at the next item 0 after U42's report, INT-l12-12
  is marked CLOSED on U42 and P1's close is recorded, with R510's counts by the recount
  chain (R869(d)); its form is that ruling's. The five pin rows of P7 that hold
  (INT-i12-41, INT-i12-42, INT-l12-4, INT-l12-13, INT-l12-17) are slow and land before the
  freeze smoke (R539); whether the comparison rehearsal runs again is decided once, after
  the last of them lands.
R873(f) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by
  content. Next: the brief below, which stops for the PI after U42's evidence.
===== END r873.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-U42] — the first slow-lane unit under SL3 (R869(c)): U42 for
  INT-l12-12 (R873(d)). Item 0: R873 as the next block; the thirty-three closing notes of
  R873(c); this brief committed as pasted. Then U42: a failing test on the parent, the fix, the
  engine commit, the gate, the evidence. INT-l12-12 is not marked here (R873(e)). STOP.
PURPOSE: Mixed: one docs commit (item 0), one engine commit, one evidence commit. The engine
  change is engine/core/locator.py and its tests, and what the census of pins finds (R724(a)).
  No live write; no model call; no migration.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-P1READ ran in. If this block as pasted does not end with the line
  STOP-12AP-U42, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: the plan (Block 271 by the tool; the thirty-three notes of R873(c); nothing else);
  12ap_open/r873.txt; engine/core/locator.py; tests/ (U42's new test file, and any test the
  census finds pinning "locator-1.1" or the changed behaviour, each listed before the edit);
  docs/inventory/ (R725(c)); a new directory 12ap_U42/ with its gate evidence; ~/scratch/12ap-u42/
  (new); the claude-config ledger; git push on both. STOP / DO NOT TOUCH: as the 12ap-P1READ
  brief's list, with ~/scratch/12ap-u42/ in its place; every other file under engine/ and
  scripts/; the rules files; docs/session-reports/tools/.

FORM: 12ao_U36B/brief_12ao_U36B.md (sha256
  030964efe6bd1dc21184cd158ebffffb00960f1206df2bd99a2db4b0b7b16dd9) for a unit's build: the
  parent's acceptance run, the census of pins, the engine commit, the hold, the gate as a
  transient unit by launch_gate.sh, its evidence and the evidence commit; and
  12ao_CLOSE/brief_12ao_CLOSE.md's 1c for a closing note's form. Read the U36B brief's Section 2
  whole, and the CLOSE brief's 1c, before step 0. This brief governs where they differ;
  R873(d) governs the fix.

TIMING: as the 12ap-TRACE brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 21:27 America/Los_Angeles (UTC−08:00), which is 05:27 UTC on Friday 2026-12-18.
  The gate exits before the day's window opens (R812(a)): if the clock at the hold's start is
  later than 08:15 UTC, the work holds with the engine commit made and unpushed, and the hold,
  the gate and the pushes resume after 10:35 UTC; say so.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-P1READ final report): HEAD b4b3c17e5202650704c572d9af5e74665adbc526,
    parent 0192e88, pushed, level, clean; claude-config at the ledger commit c303b77 or an
    accepted descendant.
  READ (the architect's clone at b4b3c17; re-read on the box):
    R1. The plan sha256 fbd802f7d17accaccd4d83d8813797c8bfc38d15acd5fc85ff99815d493aafc0,
        4412937 bytes, 27485 lines, last line "The decision log in this file ends at R872.",
        227 "ends at" lines, 32 lines beginning "*Dated ". STANDING_RULES.md
        e6e985f48ef6a6bad303e1b2e6bdb306822e0ea59f2dbc65ee1dd38e58ec6fb3; the id list
        dc5a8cfeac329cec864f0cf0fc750fd57ef0671521106059e2011141f59d9a16; the glosses
        4fb78ffe7ae8831fb10f20ee0612fd19b5a5d02e32ebc4f7f5009cdb383c6c89.
        verdicts_12ap_p1read.tsv
        f7ef273a5317e592da5068ca9a6942b13fe45f8d243b87b3f3d182bec101fe86.
        engine/core/locator.py c4cde1508fdffe9670faee46c0d84f483f3bfd7bd9de25d1744290ef1c307392,
        with :31, :47, :54 and :92 as R873 quotes them; "LOCATOR_VERSION" is named in
        engine/agents/audit_events.py, tests/test_locator.py and tests/test_audit_events.py.
        The band for this session's gates is 1000–1221 s (R865(b)), a reading.
    R2. The architect's dry run in a scratch clone of b4b3c17: Section 1's r873.txt as Block
        271, item "item 0 of the 12ap-U42 brief", beside "the brief file and the thirty-three
        closing notes it orders", sentence model, followed "12ap-U42 brief", prev_ends R872:
        --append "+109", nothing removed; the plan 27594 lines, last line "The decision log
        in this file ends at R873."; --check-plan "byte-identical True". The notes were not
        dry-run.
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config at c303b77 or a descendant, as the 12ap-TRACE brief's I1.
    I2. The item-0 plan diff is Block 271 appended and thirty-three row lines each changed only
        by a note appended to its last cell: "−" equal to 33, each removed line a row of
        R873(c)'s ids, each added row line equal to the removed one with the note appended.
    I3. R873(d)'s design holds against the code: a snippet cut inside a glued token (the row's
        own example, "tanner.a." cut from "tanner.a.watts@…") occurring verbatim in a parsed
        text is reported FUZZY by locate() at b4b3c17; adding a verbatim check first changes
        no result for a snippet the normalised path already reports EXACT; and nothing in the
        record places LOCATOR_VERSION inside the pin. False = STOP before the edit.
  INFERRED — expectation (report a mismatch, continue):
    E1. The census finds "locator-1.1" pinned in tests/test_locator.py and/or
        tests/test_audit_events.py; each pin is rewritten keeping its purpose (R724(a)).
    E2. The gate's wall time in 1000–1221 s, a reading under R864(a).

CONTRACT (evidence under ~/scratch/12ap-u42/):
  STEP 0 — Pre-check, as the 12ap-P1READ brief's step 0 with R1 and I1 above.
  STEP 1 — Item 0, one commit; its check made from 0192e88's by replacement, its diff printed
    whole:
    1a. 12ap_open/r873.txt from Section 1, hashed against Section 1's hash; block271.json with
        R2's values, transcribed the commit's UTC date, made_date 2026-12-18, report "the PI's
        words "as recommended" and the 12ap-P1READ final report (item 0
        `0192e88a6e9da18f9c1e7616c05679228c914a82`; read-out
        `b4b3c17e5202650704c572d9af5e74665adbc526`)", report_short with short hashes and no
        backticks; render, compare with Block 270's order, --append.
    1b. The thirty-three notes (R873(c)), each found by its row's id in its six-cell or
        four-cell row (the row with an Evidence cell, R716(b)), each in the closing note's form
        of record labelled "12ap-U42 item 0, R873(c)" (R735(c)), composed by a committed
        program from verdicts_12ap_p1read.tsv and 12ap_SORT/rows_p1_12ap_sort.tsv: for a
        CLOSABLE row, **CLOSED** on its unit and the unit's landing commit (full hash, from
        the sort's unit_landed_at), by R514, with the collected test ids both reads name (where
        they differ, both sets, each labelled by read); for A-7 and the six owed rows, the same
        with the remainder R873(c) names; for INT-h12-2, **CLOSED** by R873(c), its mechanism
        refuted at HEAD. Each note printed beside its row id before the plan is written.
    1c. The brief file 12ap_U42/brief_12ap_U42.md, this whole block, written once, hashed.
    1d. The check: Block 271 byte-identical; I2; the rows carrying the closing mark, counted as
        the 12ap-SORT brief's 2c counted them, rising by exactly 33 and no other row changed;
        "ends at" 227 to 228, last line "…ends at R873." once; six-cell INT- rows 218 and 218;
        "*Dated " 32 and 32; the rules files byte-equal and unstaged; staged exactly the plan,
        12ap_open/r873.txt, the brief file and the notes program with its output in 12ap_U42/.
        Then check && commit; fingerprint --compare before and after the push; level; the
        ledger row.
  STEP 2 — U42, as the form's build steps, with these task terms:
    2a. The read before the edit: locator.py whole; every test that names LOCATOR_VERSION,
        "locator-1.1", normalize or locate; the record's lines on U14's bump (plan:3849,
        :3871 and R675(f)'s text). I3, with each answer's line quoted. A STOP here leaves item
        0 standing.
    2b. The failing test, tests/test_u42_locator_raw_exact.py: a snippet cut inside a glued
        token, verbatim in the text, is EXACT with score 1.0; a snippet the normalised path
        already reports EXACT stays EXACT; a snippet that is not verbatim but matches after
        normalisation is still found as before; LOCATOR_VERSION is "locator-1.2". Run on the
        parent with --basetemp under scratch (R703(j)): the new behaviour's cases red, the
        unchanged cases green, each named; saved.
    2c. The census of pins (R722(a), R724(a), R725(b)) over tests/ for "locator-1.1" and for any
        expectation a raw-exact check could change; each listed with its line before the edit.
    2d. The fix, R873(d) and nothing more: the verbatim check first in locate(); the version
        string; the census's pins rewritten keeping their purpose; docs/inventory/ regenerated
        as the form does. The engine commit, its message naming U42 and INT-l12-12.
    2e. The hold (R805(f)) and the gate (launch_gate.sh, a transient systemd-run --user unit),
        as the form; its counts against the gate of record line for line with U42's new ids
        accounted; ids 0 / 0 against the collected ids after accounting; its wall time a
        reading (E2, R864(a)).
    2f. The pin: a statement, from the code, that no element of R539's list changes (R608);
        quoted.
    2g. The evidence commit, 12ap_U42/: the parent run, the census, the gate's directory, the
        pin statement, and 12ap_U42.md, the report's form as the form's evidence read-out.
  STEP 3 — Pushes of the engine and evidence commits after the gate is green; fingerprint
    --compare before and after each; level; the ledger rows. The hold-out scan and its negative
    control as the 12ap-TRACE brief's step 3, over the evidence commit.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1d; I2 held. G3. I3 held
  before the edit. G4. The new cases red on the parent and green at the engine commit; the
  census's pins listed and rewritten. G5. The gate green, ids 0 / 0 after accounting. G6.
  Nothing outside Touched changed; fingerprint IDENTICAL; ledger.

OUT OF SCOPE: marking INT-l12-12 or recording P1's close (R873(e)); any other row; the five
  pin rows; the comparison rehearsal; any change to normalize() or the fuzzy path beyond
  R873(d); any tool change; /wrap.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, r873.txt's hash mismatched, a render the
  tool refuses, I2 false or a check failure at 1d (R763(c)) = STOP before the item-0 commit. I3
  false = STOP before the edit. A red at the gate is classed as R746(c) orders; any other red =
  STOP. E1 and E2 are reported. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Await the next brief or ruling in this session.
  STOP-12AP-U42

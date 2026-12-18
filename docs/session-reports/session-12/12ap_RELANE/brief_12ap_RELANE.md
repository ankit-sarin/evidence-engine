CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R868, PI ruling 2026-12-18 UTC; not on disk)
================================================================================

R868 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 266).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r868.txt: sha256 b4c0f573b2383e57e1069f8065c4ce62114ba37998ffea2b1d3a7b18831baa58,
            7781 bytes, 96 lines, one trailing newline.

===== BEGIN r868.txt =====
RULING [evidence-engine 12ap-R868] — 12ap-TRACE accepted; the reach rule corrected (B); the
  slow lane's three decisions ruled B (S1 opens and closeouts scripted, S2 a dated line for
  a clean report, S3 one Phase A per package); the rule text of both lanes put to the PI
  and not adopted; the corrected lane list next; no standing rule
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  words "B on the reach rule, and B on S1, S2 and S3" and the 12ap-TRACE final report (item
  0 b767af1b2a72a5c28acf1d3631d64a19f06eebcf; read-out
  cd3d52332188b24446ad4ce736c799ee5546b010). Transcribe at item 0 of the 12ap-RELANE brief
  below, by transcribe_ruling.py, in the block after R867's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-TRACE final report, quoted; wrapped lines joined): "The lane of record
    under T5 is 149 SLOW and 77 FAST of 226 rows."; "18 of the 46 rest only on reach
    through other files' __main__ blocks and on matching the name main across files.
    Neither runs when Run 7's command imports a module."; "Commit:
    b767af1b2a72a5c28acf1d3631d64a19f06eebcf, parent e6f2d82"; "RESULT: PASS"; "Commit:
    cd3d52332188b24446ad4ce736c799ee5546b010, parent b767af1; pushed, level, clean.";
    "Reach then falls from 923 to 861 defs, and MEASURE from 789 to 495."; "I3: held.";
    "E1: held."; "All 12 outputs validated with 0 problems and no unresolved target.";
    "They agree on the lane for 195 of 202 rows."; "Ledger: 5c7a336" and "Ledger: 2350a9d".
  READ (the architect's clone at origin main cd3d523): the two commits in a straight chain
    on e6f2d82; the plan sha256
    5a5161321bc43e4921193d2205b2ad4ec5af8f901c1976f473a9a714be88f795, 4357120 bytes, 27063
    lines, last line "The decision log in this file ends at R867.";
    12ap_TRACE/brief_12ap_TRACE.md equal to the architect's copy (8ee21203…80e6);
    12ap_TRACE/12ap_TRACE.md d5c9779a…b866, lanes_12ap_trace.tsv 426221db…5491 and
    reach_12ap_trace.py f848f0c8…207f at the report's hashes; reach_12ap_trace.py's
    guard=True reading, "a non-seed file's `if __name__ == "__main__":` block is not
    followed, and the name main resolves within its own file"; the architect's recount from
    lanes_12ap_trace.tsv with the report's eighteen rows moved to FAST: 131 SLOW (41 / 18 /
    72) and 95 FAST (28 / 15 / 52), by package P2 15 / 5, P3 7 / 7, P4 13 / 22, P5 15 / 9,
    P6 12 / 0, P7 69 / 52.
  READ (the PI's message stamped 2026-12-18 01:35 UTC, and the architect's two messages it
    answers): his words in STATUS; the decisions as put, quoted in (b) and (c).
  INFERRED: none that a clause below rests on.

R868(a) — The 12ap-TRACE final report is accepted as printed: item 0 b767af1 (Block 265 by
  the tool; r867.txt and the brief file at the architect's hashes; the 12ap_SORT.md
  addendum, two lines; the rules files untouched), ledger 5c7a336; the read-out cd3d523,
  nine files, none held out, ledger 2350a9d. CC's departures, its findings (4) 1 to 9, are
  accepted as reported; none changes a lane. The count so far in 12ap: no stop; no pause;
  two architect's errors (R866(f), finding 3; and this clause: the 12ap-TRACE brief's T2
  followed every file's module level, its `if __name__ == "__main__":` block included, and
  matched the name main across files, neither of which runs when a module is imported); two
  departures of CC's (R866(f), finding 2; R867(b)).
R868(b) — The reach rule, in the PI's word "B". As put:
  ----- BEGIN the reach rule as put -----
  - **A. Keep it as measured:** 149 slow. Safe but wrong: 18 rows wait in the slow lane for code Run 7 cannot reach that way.
  - **B. Correct it:** other files' `__main__` blocks are not followed, and `main` matches only within its own file. The result is 131 slow. The reach program is changed to match, since the fast lane's diff check would use it.
  I recommend B. *Confidence: high.* It is a fault in my definition, which Claude Code measured directly.
  ----- END the reach rule as put -----
  Ruled: the 12ap-TRACE brief's T2 holds with those two changes, and the lane list of
  record is the one the brief below writes from the committed targets with that reach. 131
  and 95 are the architect's reading; the brief's computed table governs.
R868(c) — The slow lane, in the PI's words "B on S1, S2 and S3". As put, blank lines
  dropped:
  ----- BEGIN S1 to S3 as put -----
  **S1. Opens and closeouts.**
  - **A. Keep as now.** Open briefs run 600 to 1,100 lines and take 40 to 60 minutes plus the gate.
  - **B. Script the mechanical checks and keep the engine checks.** The kept checks:
    - the repository's state;
    - the fingerprint;
    - leftover processes;
    - the scheduled jobs read against the expected nightly;
    - the gate, with its hold and band.
    These would no longer happen at every open:
    - reading the twelve earlier briefs (7,029 lines);
    - the recount and the row count, which move to package close;
    - the between-session host readings, done by the script, which reports only differences.
    It costs one tools change, validated first. It also gives up the second set of eyes on whatever the script checks.
  I recommend B. *Confidence: moderately high.*
  **S2. Rulings.**
  - **A. Keep as now.** Every report is accepted by a ruling of about 200 lines, transcribed as a block.
  - **B. A short dated line for a clean report.** It names the report's hashes and says it was accepted with nothing to decide. A full ruling is kept for any decision of yours, any stop, and any finding that needs a disposition. It costs a thinner decision log on clean days. Nothing you decide is lost.
  I recommend B. *Confidence: moderate.* It changes how decisions are recorded, so you approve its exact words.
  **S3. Units and sessions.**
  - **A. Keep as now:** a read-only Phase A brief and a build brief for every unit, and a separate session for each.
  - **B. Phase A once per package.** The package read-out (R607) stays. Each unit gets one brief: failing test first, then the fix, then the gate. A unit gets its own Phase A only if the package read left its mechanism unread. Several units run per session, and a session closes at the end of the day or the package. It costs fewer checkpoints for you, and a wrong brief can do more before a stop. The gate after every engine commit limits that.
  I recommend B. *Confidence: moderate.*
  **What stays in every option:** the live-database rules, the fingerprint, a full gate per engine commit, the band and hold, the held files, and full process for migrations 023 and 024, the freeze, the tag and Run 7.
  ----- END S1 to S3 as put -----
  Ruled: S1, S2 and S3 as B, in principle. "7,029 lines" is the architect's figure and a
  reading.
R868(d) — The rule text of both lanes, by R866(g) and R867(e) the PI's to approve word for
  word, is put to him in the message that carries this ruling, and is not adopted here.
  Until he approves it every standing rule reads as it does, R508, R597(e) and R607 among
  them, and no fast-lane brief and no brief that works the slow lane by S1 to S3 is
  written. The ruling that adopts the text names each clause it amends by id, from a read
  of STANDING_RULES.md.
R868(e) — Carried, and not ruled here: the rule text (d); the tools change S1 needs,
  validated by its own brief; P1's read (R867(e), decision 3, A); the wording batch, first
  of the fast lane once the text is adopted; and R866(h)'s items, unchanged.
R868(f) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by
  content. Next: the corrected lane list (the brief below), read-only, which stops for the
  PI.
===== END r868.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-RELANE] — the lane list of record with the reach rule corrected
  (R868(b)). Item 0: R868 as the next block; this brief committed as pasted; no row moved; no
  standing rule. Then the corrected reach and lanes, computed from the committed targets with
  no new read, committed. Read-only on engine/, scripts/, analysis/ and tests/; no gate; STOP.
PURPOSE: One program change and one recomputation. No reader, no model call, no live write,
  no test run, no row, class, package, unit, note or dated line moved.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-TRACE ran in. If this block as pasted does not end with the line
  STOP-12AP-RELANE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: the plan (Block 266 appended by the tool, nothing else); 12ap_open/r868.txt; a new
  directory 12ap_RELANE/; ~/scratch/12ap-relane/ (new); the claude-config ledger; git push on
  both. STOP / DO NOT TOUCH: as the 12ap-TRACE brief's list, with ~/scratch/12ap-relane/ in
  place of ~/scratch/12ap-trace/, and every committed file of 12ap_TRACE/ unedited.

FORM: 12ap_TRACE/brief_12ap_TRACE.md (sha256
  8ee21203279e6137641b12870d3601afc2d01d6238f17bdd6c3ebbce587b80e6, 528 lines) for step 0,
  item 0, T1 to T5 and the read-out's commit; read its Section 2 whole before step 0. This
  brief governs where they differ.

TIMING: as the 12ap-TRACE brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 17:35 America/Los_Angeles (UTC−08:00), which is 01:35 UTC on Friday 2026-12-18.

TERMS (task-only): T1 to T5 as the 12ap-TRACE brief words them, with T2 changed by R868(b):
  (i) the `if __name__ == "__main__":` block of a file that is not a seed file is not
  followed; (ii) the name main marks only the def of that name in the naming file. Nothing
  else in T2 changes.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-TRACE final report, as R868 quotes it): HEAD
    cd3d52332188b24446ad4ce736c799ee5546b010, parent b767af1, pushed, level, clean;
    claude-config at the ledger commit 2350a9d or an accepted descendant.
  READ (the architect's clone at cd3d523; re-read on the box):
    R1. The plan sha256 5a5161321bc43e4921193d2205b2ad4ec5af8f901c1976f473a9a714be88f795,
        4357120 bytes, 27063 lines; last line "The decision log in this file ends at R867.";
        222 "ends at" lines; 31 "*Dated " lines; 218 six-cell INT- rows. The three rules files
        at the 12ap-SORT brief's hashes. 12ap_TRACE/ holds ten files, among them
        reach_12ap_trace.py (f848f0c80b3210be845e2e36f1ae3ea8d24f30537941cfc00bf2a0044b9c207f,
        284 lines), whose guard=True mode is the sensitivity reading the report's answer 7
        prints, and lanes_12ap_trace.tsv
        (426221db993ccee622f8d25dee439148263831814d4fa0723048af434bab5491).
    R2. The architect's dry run in a scratch clone of cd3d523: Section 1's r868.txt as Block
        266, item "item 0 of the 12ap-RELANE brief", beside "the brief file it orders",
        sentence model, followed "12ap-RELANE brief", prev_ends R867: --append "+107",
        nothing removed; the plan 27170 lines, last line "The decision log in this file ends
        at R868."; --check-plan "byte-identical True".
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config at 2350a9d or a descendant, as the 12ap-TRACE brief's I1.
    I2. --append only appends: the plan's "−" count read and matched to zero.
    I3. The corrected program, run in the mode of record, reproduces byte for byte the
        reach the committed reach_12ap_trace.py prints in its guard=True mode (the same defs
        REACHED per seed), and keeps I3 and E1 of the 12ap-TRACE brief.
  INFERRED — expectation (report a mismatch, continue):
    E1. The lane list of record is 131 SLOW (41 / 18 / 72) and 95 FAST (28 / 15 / 52), and
        exactly the eighteen rows the 12ap-TRACE report names in its answer 7 change lane,
        each SLOW to FAST.

CONTRACT (evidence under ~/scratch/12ap-relane/):
  STEP 0 — Pre-check, as the 12ap-TRACE brief's step 0 with R1 and I1 above. A mismatch in
    anything but a health reading = STOP before item 0.
  STEP 1 — Item 0, as the 12ap-TRACE item 0 (b767af1) with no addendum: 1a r868.txt from
    Section 1, hashed straight after against Section 1's hash; 1b block266.json with R2's
    values, transcribed the commit's UTC date, made_date 2026-12-18, report "the PI's words "B
    on the reach rule, and B on S1, S2 and S3" and the 12ap-TRACE final report (item 0
    `b767af1b2a72a5c28acf1d3631d64a19f06eebcf`; read-out
    `cd3d52332188b24446ad4ce736c799ee5546b010`)", report_short with short hashes and no
    backticks; render, compare with Block 265's order, --append; 1c the brief file
    12ap_RELANE/brief_12ap_RELANE.md, this whole block, written once and hashed; 1d the
    check, made from b767af1's by replacement, its diff printed whole: Block 266
    byte-identical, the plan's "−" zero, the plan HEAD's plus Block 266 and nothing else,
    "ends at" 222 to 223, last line "…ends at R868." once, six-cell INT- rows 218 and 218,
    "*Dated " 31 and 31, the rules files byte-equal and unstaged, the staged set exactly
    three paths (the plan, 12ap_open/r868.txt, the brief file); 1e check && commit; fingerprint
    --compare before and after the push; level; the ledger row.
  STEP 2 — The recomputation.
    2a. reach_12ap_relane.py, made from reach_12ap_trace.py by replacement: its mode of record
        is T2 as changed; its diff against reach_12ap_trace.py printed whole. Controls first,
        on fixture files, each held or = STOP: the six of the 12ap-TRACE brief's 2b, and two
        more: a def named only inside a non-seed file's `if __name__ == "__main__":` block is
        not REACHED; a def named main in file X is not REACHED by a seed that names only its
        own main. Then I3 above. Outputs reach_12ap_relane.tsv and .txt.
    2b. lanes_12ap_relane.py, made from lanes_12ap_trace.py by replacement, its diff printed
        whole: T5 over the committed targets_first_12ap_trace.tsv and
        targets_second_12ap_trace.tsv and rows_12ap_sort.tsv, with reach_12ap_relane.tsv in
        place of reach_12ap_trace.tsv; no target is re-read or edited. Its refusals as the
        12ap-TRACE brief's 2d. Output lanes_12ap_relane.tsv with a column for the 12ap-TRACE
        lane. A refusal = STOP before 2c.
    2c. 12ap_RELANE.md, short: the lanes by package and class; every row whose lane differs
        from lanes_12ap_trace.tsv, with both lanes and its L; the FAST Class 1 rows by package;
        the wording batch and its WORDING-ON-PATH rows; E1's reading; the controls; findings.
        Computed figures only, each with its command.
  STEP 3 — Commit 12ap_RELANE/: 12ap_RELANE.md, the two programs, their .tsv and .txt
    outputs, and their two diffs against the 12ap_TRACE programs. Staged set exactly those
    (asserted); nothing under engine/, tests/, scripts/, analysis/, review_specs/, data/ or
    docs/plan/. The hold-out scan and its negative control as the 12ap-TRACE brief's step 3.
    Fingerprint IDENTICAL before and after the push; level; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed 1d; ledger. G3. 2a's eight
  controls and I3 held. G4. lanes_12ap_relane.tsv written by its program after its refusals
  passed; every figure in 12ap_RELANE.md computed with its command. G5. Nothing changed but
  Block 266, r868.txt and the new directory; fingerprint IDENTICAL; ledger.

OUT OF SCOPE: any rule text; any target re-read; P1; any fix; the tools change for S1; any
  adoption of either program as a tool; /wrap.

CONTRADICTION HANDLING: as the 12ap-TRACE brief's, with 2a's controls and I3 in place of its
  2b and I3. An expectation mismatch (E1) is reported and the work continues.

HANDBACK: Stop and report. No lane is ruled by this brief. Await the next brief or ruling in
  this session.
  STOP-12AP-RELANE

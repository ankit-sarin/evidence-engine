CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R867, PI ruling 2026-12-17 UTC; not on disk)
================================================================================

R867 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 265).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r867.txt: sha256 986fa5d10a0386928eb514cb91317daf6707e874bd6652e13de346696234a904,
            19859 bytes, 233 lines, one trailing newline.
Inside r867.txt, the lines between "----- BEGIN the five decisions as put -----" and its END
line, and between "----- BEGIN the four calls as put -----" and its END line, markers
included, are part of the ruling.

===== BEGIN r867.txt =====
RULING [evidence-engine 12ap-R867] — 12ap-SORT accepted; the PI's lanes ruling recorded in
  his words, "agree with your recommendations and yes slow lane next", with the five
  decisions as they were put: the line drawn by code (1, C); the Class 1 rows that sort
  fast go fast under three controls (2, C); P1 is read before it is marked (3, A); no row
  moves after the tag (4); the fast lane's mechanics in principle (5); the slow-lane
  proposal next; one sentence of the sort's read-out corrected by a dated addendum; the
  lane table of record is the brief's below; no standing rule
STATUS: PI ruling, 2026-12-17 UTC, session 12ap, on architect recommendation, on the PI's
  words "agree with your recommendations and yes slow lane next" and the 12ap-SORT final
  report (item 0 92aa889e4beb3d70b0bb9330232dfcc2e7cdb88b; read-out
  e6f2d82c987d604364817e65b1fbb2df58f926f6). Transcribe at item 0 of the 12ap-TRACE brief
  below, by transcribe_ruling.py, in the block after R866's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-SORT final report, quoted; wrapped lines joined): "The sort is
    committed and pushed at e6f2d82, and I have stopped for your lanes ruling. No lane is
    ruled, no row moved, and P1's close and all fixes are untouched. Both fingerprint
    compares around each push read IDENTICAL."; "One correction to the committed read-out.
    §0 says one sentence of the readers' instructions was mine and not the brief's. There
    were three:"; "Both readers had all three, and second_reader_prompt.txt shows them. The
    second one is why many Class 3 rows are FAST. I have not amended the read-out."; of the
    pre-check, "held: 59d28ce, level; one pending ledger row of another lane
    (surgical-cv-wd-b2 59665b1)", "one run at primer.md line 43; 753 rows of this lane",
    "fingerprint IDENTICAL" and "none had run, so none was read"; "Commit:
    92aa889e4beb3d70b0bb9330232dfcc2e7cdb88b, parent
    79b26778dfb1ef3226e6c87a5d03b443e4eccc11, pushed and level."; "Brief file:
    7d7b1d0fe3b2f2140a4adb5731731c80d745f0f99e9bceb1c879dfaa64f72ca9, 56,823 B, 742
    lines."; "Plan now: bf208ee4f8aa15511ccdcb9c9ec0f183ac0f8dffcfea78ff02f8e7b0fc193560,
    4,323,977 B, 26,819 lines."; "Numstat: plan +234 / −0; brief +742; r866.txt +223."; the
    item-0 check's last line, "RESULT: PASS"; the two ledger commits as the report prints
    them, a0524fa, "Carries 1 foreign pending row(s): surgical-cv-wd-b2 59665b1
    (2026-12-17T20:18:44Z).", and 69adcfa, "Carries no foreign pending rows"; "P1 holds 64
    rows: 31 CLOSED by their mark and 33 OPEN (class 13 / 10 / 10), although all forty fix
    units have landed."; "For 30 of the 33, the gate of record collected the acceptance
    test named for the row or its unit."; "For 3, the named test is not collected under
    that name: A-11, INT-l12-12, INT-l12-18."; "Six OPEN rows say something is still owed:
    B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2, INT-w12-1."; "No clause of the record
    says what declares a package closed."; "Of the 228 rows outside P1, one is CLOSED
    (INT-j12-51) and one is set aside because its only named file is gone (INT-n12-2). The
    other 226 were read twice."; the last row of its lane table, 226 rows read, "63
    (28/4/31)" SLOW and "163 (41/29/93)" FAST under the narrow reading, "91 (38/12/41)" and
    "135 (31/21/83)" under the wide one, 17 marked DIFFER; "Six rows outside P1 would move
    the pin, all in P7, with both reads agreeing: INT-h12-2, INT-i12-41, INT-i12-42,
    INT-l12-4, INT-l12-13, INT-l12-17."; "A failing test can exist for 124 of the 163 FAST
    rows (narrow) and 96 of the 135 (wide). It cannot for 39 in either reading, 37 of them
    P7's. One read answered this."; "2a, the list: the recount chain exited 0 with 292 ids,
    and its JSON is byte-equal to the committed one (I3 held)."; "2d, the import census:
    202 files, and all three negative controls held."; "Commit:
    e6f2d82c987d604364817e65b1fbb2df58f926f6, parent 92aa889; pushed, level, clean.";
    "Hold-out scan: the negative control found all five made-up paths, covering the four
    kinds. The eleven files hold none, so no file is held out.".
  READ (CC's): the report's three added instructions as it lists them; its section (4),
    findings 1 to 10; its §7 and §9 as printed.
  READ (the architect's clone at origin main e6f2d82c987d604364817e65b1fbb2df58f926f6): the
    two hashes in STATUS in a straight chain on 79b2677; 12ap_SORT/brief_12ap_SORT.md and
    12ap_open/r866.txt equal to the architect's copies by cmp; the plan's sha256
    bf208ee4f8aa15511ccdcb9c9ec0f183ac0f8dffcfea78ff02f8e7b0fc193560, 4323977 bytes, 26819
    lines, last line "The decision log in this file ends at R866."; Block 264's header, one
    sentence, at :26587; git diff --shortstat 79b2677 e6f2d82, "14 files changed, 3408
    insertions(+)", no path of it under engine, tests, scripts, analysis, review_specs or
    data, and the three rules files at their hashes of before; the eleven files of
    12ap_SORT/ beside the brief at the report's hashes, 12ap_SORT.md
    b5d7d3615970a08a8cf00df7ebfc420404abf0df9a9a224c46cbf295e0d4b1a3, 82299 bytes, 506
    lines, its line 69, "One sentence of the readers' instructions is this session's and
    not the brief's"; second_reader_prompt.txt, "Every commit changes the commit hash a run
    manifest records; that alone is not a yes. A change only to a comment, a docstring, a
    document or a test is a no." and "code that would write differently in some later run
    is s2's question, not s1's"; rows_12ap_sort.tsv
    (f75badfc663af12ea784322dda7fcad5f0f7a6dfb49b10e309125fa1b5b3291a), 292 ids each once,
    recounted by the architect: the lane table equal to the report's in every cell, 17
    DIFFER, the six pin rows, 89 and 72 rows for option C, 57 and 143 and 81 and 120
    candidate units; of the 163 rows FAST under the narrow reading, 81 whose named code the
    first read has Run 7 neither execute nor its measurement read, 24 that name no code,
    and 58 on code it has Run 7 execute or its measurement read, 34 of the 58 with a
    failing test possible and 24 without; rows_second_12ap_sort.tsv, whose columns are s1
    to s4 and pin and no other answer; engine/core/effective_config.py:272, "def
    _format(stage: str, spec) -> dict | None:", whose returns at :275 to :289 are
    "ScreeningDecision.model_json_schema()", "FTScreeningDecision.model_json_schema()",
    "FTVerificationDecision.model_json_schema()", "AuditVerdict.model_json_schema()" and
    "ExtractionOutput.model_json_schema()"; engine/core/run_manifest.py:678, ""codebook":
    {"semantic_hash": codebook.semantic_hash, "sha256": codebook.sha256},"; the row
    INT-i12-51 at plan:580, "Codebook.sha256 hashes decoded text, not the file bytes;
    differs on a CRLF file."; the rows INT-i12-29 (plan:558), C50 (plan:281) and INT-ao12-1
    (plan:1014); steps_12ap_sort.tsv, 47 steps.
  READ (the PI's message to the architect stamped 2026-12-17 21:10 UTC, and the architect's
    message it answers): his words in STATUS; the five decisions, the four calls and the
    closing question as the architect put them, quoted in (e) and (f).
  INFERRED: none that a clause below rests on.

R867(a) — The 12ap-SORT final report is accepted as printed. Item 0 92aa889 (Block 264 by
  the tool; r866.txt and the brief file equal to the architect's copies; the plan +234 /
  −0; the rules files untouched), ledger a0524fa as the report prints it, which carried one
  pending row of another lane, named in its message (R654(d)). The read-out commit e6f2d82
  (eleven files beside the brief; none held out), ledger 69adcfa as the report prints it,
  no foreign row. I1, I2 and I3 held; no job had run. The sort moved no row, class,
  package, unit, note or dated line and changed nothing under engine/, tests/, scripts/,
  analysis/, review_specs/ or data/. The count so far in 12ap: no stop; no pause; one
  architect's error (R866(f), finding 3); two departures of CC's (R866(f), finding 2; and
  (b) below).
R867(b) — A correction of record. The read-out's §0 says "One sentence of the readers'
  instructions is this session's and not the brief's". Three were, as the report says and
  second_reader_prompt.txt shows. Adding them without a stop is a departure of CC's,
  disclosed in its report. The sentence is corrected by a dated addendum to
  12ap_SORT/12ap_SORT.md at the item 0 that transcribes this ruling, its text carried in
  the brief below, in the form of the addendum at the end of 12ab_U21A/12ab_U21A.md
  (07bea9c); the lines above it are not edited. The first and the third instruction are
  accepted as the sort's terms. The second, "A change only to a comment, a docstring, a
  document or a test is a no", is accepted as the sort's and is not safe as a rule: the
  format schema a stage sends is the model_json_schema() of a class
  (engine/core/effective_config.py, _format), so a docstring or a field's description on
  one of those classes is part of what is sent. No lane rests on it from here: by decision
  5 as put, a program and not a reader shows that a wording row changed no executable line
  and left the pin unchanged.
R867(c) — The sort's figures are readings for the ruling in (e), and none puts a row in a
  lane. 226 rows outside P1 were read twice: 63 SLOW and 163 FAST under the narrow reading,
  91 and 135 under the wide one, 17 marked DIFFER. The architect's recount from the
  committed table agrees with the report's lane table in every cell. Two things the
  architect read from that table which the report does not state. First: of the 163 rows
  FAST under the narrow reading, 58 are on code the first read has Run 7 execute or its
  measurement read, and 34 of the 58 have behaviour to test. Both reads called those 34
  FAST because, on today's files and settings, a correct fix would leave what Run 7 stores
  unchanged: INT-i12-51 (the codebook's sha256, which every run manifest records,
  run_manifest.py:678), INT-i12-29 (open_run's commit), C50 (the event writer's rollback)
  and INT-ao12-1 (build_extraction_prompt's default) are four of them. Second: whether Run
  7 executes or reads a row's code had one read, by the sort brief's own order (its 2e and
  2f). That is a limit of the architect's brief, a reading and not an error of CC's, and it
  is why the line the PI ruled is measured before it is used.
R867(d) — P1, as the sort read it, a reading: 64 rows, 31 CLOSED by their mark and 33 OPEN
  though all forty fix units have landed; for 30 of the 33 the gate of record collected the
  test named for the row or its unit; for A-11, INT-l12-12 and INT-l12-18 it did not under
  that name; B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2 and INT-w12-1 say in their own
  words that something is owed; and no clause of the record says what declares a package
  closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41,
  INT-i12-42, INT-l12-4, INT-l12-13 and INT-l12-17. No row is marked, closed, moved or
  noted by this ruling.
R867(e) — The PI's lanes ruling, in his words: "agree with your recommendations and yes
  slow lane next", given on 2026-12-17 UTC (his message stamp 21:10 UTC), in answer to the
  five decisions the architect put with the sort's read-out and to its closing question,
  "Which do you rule on 1 to 5, and do you want the slow-lane proposal put to you next?".
  The decisions as the architect put them, whole, are the text between the markers, each
  paragraph, list item and table line on one line; "the 34 rows above" in decision 1 are
  the 34 of (c):
  ----- BEGIN the five decisions as put -----
  **1. Where the line sits.**
  - **A. As sorted, narrow:** 63 slow, 163 fast. Fastest. It leaves the 34 rows above in the unattended lane.
  - **B. As sorted, wide:** 91 slow, 135 fast. It adds export, judge and cloud rows to the slow lane and still leaves 24 of the 34.
  - **C. By code:** 104 slow, 122 fast, by my count from the sort's table. Slow is:
    - the live database;
    - all of P6, including two migration-runner rows that sorted fast;
    - any change to an executable line of code that Run 7's command runs or its concordance reads;
    - the full-text re-screen's code;
    - the freeze, tag and launch.
    Cloud, export and judge rows are fast: they run after the tag and can be re-run. It costs 41 more slow rows than A, and one read-only brief to measure which code Run 7 runs.
  I recommend C. *Confidence: moderately high.* A lighter process is safe where a mistake cannot reach Run 7 or the live data. C draws the line there, and a program can check it. One older line of the record says full-text screening is not re-run; I read R516, the later ruling, as governing.
  | Package | A: slow / fast | C: slow / fast |
  | --- | --- | --- |
  | P2 durable state | 10 / 10 | 14 / 6 |
  | P3 search and reporting | 3 / 11 | 3 / 11 |
  | P4 screening and acquisition | 4 / 31 | 12 / 23 |
  | P5 exports and human importer | 7 / 17 | 15 / 9 |
  | P6 migrations | 10 / 2 | 12 / 0 |
  | P7 Class 3 batch | 29 / 92 | 48 / 73 |
  | All | 63 / 163 | 104 / 122 |
  **2. Class 1 rows in the fast lane.** Under 1C there are 30: search 8, screening and acquisition 15, exports and the human importer 4, durable state 3.
  - **A. Fast like any other row.** This drops R508's full process for them with nothing in its place.
  - **B. All slow:** 134 slow, 92 fast.
  - **C. Fast with three controls.** It gives up R508's Phase A and per-row ruling.
    - A program proves each test failed before its fix and passes after.
    - The reviewing agent answers for each row by name, and I read every one of their diffs.
    - None enters until you have seen the first fast package's results.
  I recommend C. *Confidence: moderate.* The first package's bounce rate is the evidence this decision lacks today.
  **3. P1's close.**
  - **A. Read, then mark.** P1 stays open. One read-only brief reads each of the 33 open rows against its test. It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out.
  - **B. Mark the 33 now, unread.** Quicker; it risks a wrong CLOSED.
  - **C. Close P1 on its units, rows unmarked.** It costs the meaning of the mark.
  I recommend A. *Confidence: high.*
  **4. Moving off-path rows after the tag (the earlier option C).** I recommend no. *Confidence: high.* You ruled three times that the engine, not Run 7, is the product (R460, R512, R513). Most of those rows are fast anyway. Taking it would tag a state with about 30 known Class 1 rows open.
  **5. The fast lane's mechanics, in principle.** The rule text follows your answers.
  - **One package, one unattended session, on a branch in the same checkout.** The lanes take turns: 76 test files name the live review's directory, which a second copy would lack.
  - **Per row:** the failing test first, which also checks the finding is still true; then the fix; one commit. A row whose test cannot be made to fail is left alone and reported.
  - **A program checks each row at the end:** the test failed before and passes after; no executable line changed in code Run 7 runs; the pin is unchanged. A row that fails comes off the branch and goes slow.
  - **One full suite run on the branch,** compared test by test with main.
  - **Review, then one ruling.** A second agent that has not seen the work reviews row by row, I read the branch, and you rule once: merge or not.
  - **After your ruling,** the merge, the CLOSED marks and one gate on main are a short attended step.
  ----- END the five decisions as put -----
  What is ruled, by his agreement with each recommendation: on 1, C, the line by code; on
  2, C, the Class 1 rows that sort fast go fast under the three controls, and none enters
  before he has seen the first fast package's results; on 3, A, P1 stays open and its rows
  are read before any is marked; on 4, no row moves after the tag, and R460, R512, R513 and
  R540 stand; on 5, the fast lane's mechanics as put, in principle. And the slow-lane
  proposal is put to him next. What stands until he approves rule text: every standing rule
  as it reads, R508 and R607 among the rulings that govern, and "One task per handoff" in
  the project instructions, his text; no fast-lane brief is written before that approval,
  and a standing rule changes only on his approval of its words. Readings, not rulings: the
  counts inside the decisions (104 and 122; 30; 134 and 92; 41) are the architect's from
  the sort's table, made before anything measured what Run 7's command runs; the lane table
  of record is the one the brief below computes, and its counts may differ. In decision 1's
  C, "code that Run 7's command runs" is read by the brief below as code that command can
  reach, not code that some run did execute, since which branches Run 7 takes depends on
  what the model returns: the architect's reading, put to the PI with that brief's
  read-out.
R867(f) — The architect's calls, made at high confidence and put to the PI in the same
  message under "Calls I made, high confidence", are recorded as the architect's; his
  message takes no exception to them. As put, each on one line:
  ----- BEGIN the four calls as put -----
  - I accept the report. The read-out's wrong sentence gets a dated addendum at the next item 0.
  - Class 3 rows that sort slow stay slow, worked as R508's one batched pass.
  - The 39 rows with nothing to test become one wording batch. A program shows that only comments, docstrings and documents changed and that the pin is unchanged. I would run it first, because nothing in it can change behaviour.
  - No row is closed on the sort's word that it is already fixed.
  ----- END the four calls as put -----
R867(g) — Readings from the report's findings, no row, none acted on. INT-n12-2,
  INT-i12-75, INT-l12-11 and INT-i12-67 read as gone or fixed already, INT-j12-21 as closed
  in effect, eight rows as half fixed and four as mis-described at HEAD, and two more,
  INT-ae12-1 and C10, on which the readers do not settle: each is confirmed at HEAD by the
  package that owns it (R607(a)), and none is closed, moved or noted on the sort's word.
  Finding 5, two scripts under analysis/eval/ that import a name the extractor no longer
  defines, goes with HK-12C's notes as the read-out places it. Finding 6 (INT-i12-76 and
  I21 are P7's rows, while plan:1737 dates the same retirement to the freeze) and finding 9
  (the live spec reads "elicitation: false") are readings for the freeze's brief. Finding
  8, the record's two lines on the full-text re-screen: R516 is the later ruling and
  governs, as decision 1 says and the PI has agreed. Finding 10 is CC's own account and is
  accepted. The architect's reading of the sort's table of steps, a reading: the example
  quoted for each of its 32 steps with a catch is an error in a brief, a ruling, a check or
  the shared ledger, or an observation of the host, and none is a defect of the engine or a
  fault in the live data; it is put to the PI with the slow-lane proposal.
R867(h) — Carried, and not ruled here: the slow-lane proposal, and the rule text of both
  lanes, put to the PI as text; the read of P1's 33 OPEN rows and the six pin-affecting
  rows (decision 3, A), under its own brief; the first fast package, the wording batch,
  after the rule text is approved; and R866(h)'s items, unchanged.
R867(i) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by
  content. Next, on the PI's words: the measurement and the lane table of record (the brief
  below), read-only, which stops for him.
===== END r867.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-TRACE] — the lane table of record under R867(e): which code Run 7's
  command, the full-text re-screen and Run 7's measurement can reach, function by function, and
  each row's lane by that reach. Item 0: R867 as the next block; this brief committed as pasted;
  the dated addendum to 12ap_SORT/12ap_SORT.md; no row moved; no standing rule. Then one
  read-out with its instrument, its tables and its reads, committed. Read-only on engine/,
  scripts/, analysis/ and tests/; no gate; STOP for the PI.
PURPOSE: Put on disk, before any rule text is approved, the line the PI ruled (decision 1, C)
  as a program can draw it, and each row's lane by it. The reach instrument this brief builds
  is the one the fast lane's diff check would use (decision 5); it is a reading here and is
  adopted by nothing in this brief. Mixed: one docs commit (item 0), one docs commit (the
  read-out). No engine, test, script, spec, codebook, rules-file or tools change. No row,
  class, package, unit, note or dated line moved. No live write. No model call by the engine.
  No gate. No test run.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-SORT ran in. If this block as pasted does not end with the line
  STOP-12AP-TRACE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 265 appended by the tool, nothing else);
  12ap_open/r867.txt; 12ap_SORT/12ap_SORT.md (the addendum's two lines appended, nothing
  else); a new directory 12ap_TRACE/ (brief_12ap_TRACE.md at item 0; the read-out, its
  instrument, its tables and its reads at step 3); 12ao_close/ (job-read files of step 0, only
  if a job has run); ~/scratch/12ap-trace/ (new); the claude-config ledger; git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the 12ap-SORT brief's list
  (12ap_SORT/brief_12ap_SORT.md, PERMISSIONS), with ~/scratch/12ap-trace/ in place of
  ~/scratch/12ap-sort/, and every file of 12ap_SORT/ but 12ap_SORT.md's appended lines. The
  instrument and the readers import and execute no file under engine/, scripts/ or analysis/:
  syntax trees and text only. It may import 12ap_SORT/census_run7_12ap_sort.py.

PATHS: as the 12ap-SORT brief's PATHS.

FORM (R784(g)(iv)): 12ap_SORT/brief_12ap_SORT.md (sha256
  7d7b1d0fe3b2f2140a4adb5731731c80d745f0f99e9bceb1c879dfaa64f72ca9, 742 lines) is this brief's
  form for step 0, item 0, the second reader's independence and the read-out's commit; its
  12ap_SORT.md is the read-out's form for its order. Verify the hash and read that brief's
  Section 2 whole before step 0 (R835(d)). Where the form and this brief disagree, this brief
  governs; where either disagrees with the code or the record, they govern and the difference
  is a finding (R732(a)).

TIMING: as the 12ap-SORT brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 13:10 America/Los_Angeles (UTC−08:00), which is 21:10 UTC on Thursday 2026-12-17.

TERMS (task-only; the architect's reading of R867(e), for the PI to rule on with the read-out):
  T1. Seeds. PATH: scripts/run_pipeline.py's module level, main() and run_pipeline(), with the
      calls of _stage_search, _stage_screen, _stage_parse and _stage_export not followed
      (Run 7 is "--skip-to extract" and ends at the audit-review gate, plan:7609).
      RESCREEN: engine/agents/ft_screener.py's module level and main() (R516, R546).
      MEASURE: engine/analysis/concordance.py's module level and main(). Neither the cloud
      runner, the exporters nor the judge pass is a seed (decision 1, C).
  T2. Reach, by name and conservative. The files are each seed file's import closure as
      census_run7_12ap_sort.py computes it. A def (function, method or class, nested ones
      included) is REACHED when it is in a seed, or when an identifier equal to its name (a
      Name read or an Attribute's attr) occurs in the body of a REACHED def or at the module
      level of a file of the closure. A REACHED class reaches all its methods. Every
      module-level statement of a file of the closure is REACHED. Each place the instrument
      cannot follow (getattr with a non-literal name, importlib, __import__, exec, eval, a
      string naming a callable) is listed with its path and line, and every def of a module
      such a place could load is REACHED.
  T3. SCHEMA classes: the classes whose model_json_schema() engine/core/effective_config.py's
      _format returns, and every class reachable from their field annotations. In a SCHEMA
      class every line counts as executable, its docstring and each Field description
      included, because the schema is sent.
  T4. A row's targets: the defs a minimal fix changes (the row's own stated fix where it states
      one), each as path::qualname with a kind, BEHAVIOUR (any executable line) or WORDING (a
      comment or a docstring only), each with the line it rests on; or NONE where the fix
      changes only tests or documents; or UNKNOWN.
  T5. The lane of record. A row is SLOW when any of: (L1) its package is P6; (L2) either read
      of the sort (rows_12ap_sort.tsv) answered yes or unknown to s1 or s4; (L3) a BEHAVIOUR
      target is REACHED from any seed; (L4) any target lies in a SCHEMA class; (L5) a target
      does not resolve to a def in the reach table and lies under engine/, scripts/ or
      analysis/; (L6) either read of this brief answers UNKNOWN. Otherwise FAST. A FAST row
      with a WORDING target that is REACHED is marked WORDING-ON-PATH.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-SORT final report, as R867 quotes it in Section 1): HEAD
    e6f2d82c987d604364817e65b1fbb2df58f926f6, parent 92aa889, pushed, level, clean;
    claude-config at the ledger commit 69adcfa or an accepted descendant (R663(b) as R834(b)
    reads it); 226 rows read twice outside P1.
  READ (the architect's clone at e6f2d82, made after the PI's message stamp; re-read on the
    box, not trusted):
    R1. The plan: sha256 bf208ee4f8aa15511ccdcb9c9ec0f183ac0f8dffcfea78ff02f8e7b0fc193560,
        4323977 bytes, 26819 lines; last line "The decision log in this file ends at R866.";
        no "**Block 265.**"; 221 "ends at" lines; 218 six-cell "| INT-" rows; 31 lines begin
        "*Dated ". The three rules files at the hashes the 12ap-SORT brief's R1 gives.
        12ap_SORT/12ap_SORT.md sha256
        b5d7d3615970a08a8cf00df7ebfc420404abf0df9a9a224c46cbf295e0d4b1a3, 82299 bytes, 506
        lines; rows_12ap_sort.tsv f75badfc663af12ea784322dda7fcad5f0f7a6dfb49b10e309125fa1b5b3291a,
        293 lines with its header; census_run7_12ap_sort.py
        32c168c27eb9522d20e4eb3ac3e7339d55544c1ee29de472a28b901bb310231b. No 12ap_TRACE/.
    R2. The architect's dry run in a scratch clone of e6f2d82: Section 1's r867.txt rendered by
        transcribe_ruling.py as Block 265 with item "item 0 of the 12ap-TRACE brief", beside
        "the brief file and the read-out addendum it orders", sentence model, followed
        "12ap-TRACE brief", prev_ends R866: render exit 0; --append "+244", nothing removed;
        the plan 27063 lines, last line "The decision log in this file ends at R867.", 222
        "ends at" lines, 31 "*Dated " lines, 218 six-cell INT- rows; --check-plan
        "byte-identical True". The addendum's two lines appended to 12ap_SORT.md: numstat
        "2 0", 508 lines. Readings; the box's numstat governs.
    R3. scripts/run_pipeline.py:55 "STAGES = ("search", "screen", "parse", "extract", "audit",
        "export")"; its stage branches at :136, :140, :165, :169, :175, :185 and :206; the
        export call at :206 follows the audit-review gate at :185.
        engine/core/effective_config.py:272 "def _format(stage: str, spec) -> dict | None:",
        returning model_json_schema() of ScreeningDecision, FTScreeningDecision,
        FTVerificationDecision, AuditVerdict and ExtractionOutput (:275 to :289).
        engine/agents/ft_screener.py:642 and engine/analysis/concordance.py:355 define main().
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. claude-config as the 12ap-SORT brief's I1 states it, at 69adcfa or a descendant.
    I2. transcribe_ruling.py --append only appends: the plan's "−" count read and matched to
        zero.
    I3. The reach instrument passes its controls (2b) and puts each of
        engine/agents/extractor.py's run_extraction, engine/elicitation/pipeline.py's
        extract_paper_elicited, engine/agents/audit_events.py's audit_run and
        engine/core/run_manifest.py's open_run in PATH's reach, and
        engine/analysis/concordance.py's run_concordance in MEASURE's. False = STOP before 2c.
  INFERRED — expectation (report a mismatch, continue with the measured value):
    E1. _stage_search, _stage_screen and _stage_parse of scripts/run_pipeline.py are not in
        PATH's reach. If one is, the name that reached it is reported.
    E2. Name-based reach marks most defs of the closure REACHED; the counts are reported, and a
        reach near every def is a finding for §9, not a stop.
    E3. The architect's estimate of 104 SLOW and 122 FAST (R867(e)) is near the table of
        record; every row whose lane differs from that estimate's rule is listed.
    E4. This session can start the readers of 2c (the form's T4). If it cannot, 2c's second
        read is not made by the first reader in its place, and §9 says so first.

CONTRACT (steps, in order; evidence under ~/scratch/12ap-trace/):

  STEP 0 — Pre-check, as the 12ap-SORT brief's step 0, with R1 above in place of its R1 and
    I1 above in place of its I1, and the jobs read as R866(e) and R867(a) leave them. A
    mismatch in anything but a health reading = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for this
    brief, R794(i)). One model: the 12ap-SORT item 0, 92aa889 (block metadata keys, report
    clause, check, ledger message), and for the addendum 07bea9c's (the 12ab_U21A addendum at
    an item 0). A check made from 92aa889's by replacement is read whole before its dry run,
    its diff against the model printed whole, every literal listed beside its source here
    (R852(c)).
    1a. 12ap_open/r867.txt from Section 1, one write, hashed straight after (R738(b)) against
        Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12ap-trace/block265.json: tag R867; transcribed the commit's UTC date; item
        "item 0 of the 12ap-TRACE brief"; beside "the brief file and the read-out addendum it
        orders"; made_by PI; made_date 2026-12-17; session 12ap; report "the PI's words "agree
        with your recommendations and yes slow lane next" and the 12ap-SORT final report (item
        0 `92aa889e4beb3d70b0bb9330232dfcc2e7cdb88b`; read-out
        `e6f2d82c987d604364817e65b1fbb2df58f926f6`)"; report_short the same with short
        hashes and no backticks; sentence model, followed "12ap-TRACE brief"; prev_ends R866.
        Render to stdout, compare its element order with Block 264's, then --append. A refusal
        or a header that does not read as one sentence = STOP before --append.
    1c. 12ap_TRACE/brief_12ap_TRACE.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AP-TRACE line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after.
    1d. The addendum: the two lines between the markers below appended to
        12ap_SORT/12ap_SORT.md, the first empty, nothing else changed; the lines above them
        byte-equal to HEAD's (computed).
        ----- BEGIN addendum lines -----

*Addendum 2026-12-17 (12ap-TRACE item 0, R867(b)):* §0 says "One sentence of the readers' instructions is this session's and not the brief's". Three were, as `second_reader_prompt.txt` shows: "Every commit changes the commit hash a run manifest records; that alone is not a yes.", which §0 quotes; "A change only to a comment, a docstring, a document or a test is a no."; and "code that would write differently in some later run is s2's question, not s1's". Both readers had all three. The lines above are not edited.
        ----- END addendum lines -----
    1e. The item-0 check (R772(c)): --check-plan byte-identical for Block 265; the plan's "−"
        zero (I2), R2's 244 beside its "+" as a reading; the plan equal to HEAD's with Block
        265 appended and nothing else (computed); "ends at" lines 221 before and one more
        after, every earlier one kept; the last line "The decision log in this file ends at
        R867." once; r867.txt equal to 1a's; 12ap_SORT.md equal to HEAD's with 1d's two lines
        appended (computed), its numstat "2 0"; the three rules files byte-equal to HEAD's and
        unstaged (R777(b)); six-cell INT- rows 218 and 218; "*Dated " lines 31 and 31; the
        staged set exactly four paths: the plan, 12ap_open/r867.txt,
        12ap_SORT/12ap_SORT.md and 12ap_TRACE/brief_12ap_TRACE.md. Evidence by a redirect
        inside the check; quote the check.
    1f. <check> && <commit>, one line; docs scope. Fingerprint --compare before the push; push;
        level; --compare after (IDENTICAL). The ledger row as the 12ap-SORT brief's 1e.

  STEP 2 — The trace (read-only). Every answer is written to a file under ~/scratch/12ap-trace/
    as it is made and is taken from those files afterwards, never from memory of them.
    2a. reach_12ap_trace.py, by T1 to T3, syntax trees only. Output reach_12ap_trace.tsv, one
        line per def under the three roots: path, qualname, first and last line, and
        PATH, RESCREEN, MEASURE and SCHEMA each yes or no; then reach_12ap_trace.txt: the
        counts of defs and of lines by set, the unfollowed places (T2) each with path, line
        and what it loads, and the E1 reading.
    2b. Controls first, on fixture files under the scratch root, each of which must hold or =
        STOP before 2c: a def nothing names is not REACHED; a def named only as an argument
        (a callback) is REACHED; a def named only inside a call that T1 does not follow is not
        REACHED; a method of a REACHED class is REACHED; a def in a module the closure does not
        hold is not REACHED; a class named in a SCHEMA class's field annotation is SCHEMA.
        Then I3.
    2c. The targets (T4), two reads by two readers (the form's T4 and its 2f's independence),
        each given only: the row's id and its text from the plan, its Evidence entry by name,
        T4 as this brief words it, and the repository; neither is given the reach table, the
        sort's answers or the other's answers. Rows read: every row of rows_12ap_sort.tsv
        whose lane_narrow is FAST or SLOW, except the rows L1 or L2 already make SLOW, which
        are listed with their reason and not read. Each read is checked by a program as the
        sort's were: every quoted line present at its source, every path::qualname resolved
        against reach_12ap_trace.tsv or listed as unresolved. The words each reader is given
        are saved whole as reader_prompt_12ap_trace.txt.
    2d. The join (lanes_12ap_trace.py; computed), into lanes_12ap_trace.tsv, one line per row
        of rows_12ap_sort.tsv under one header line: id, class, package, state; for rows read,
        both reads' targets; the lane of record by T5 and every L that made it SLOW;
        WORDING-ON-PATH; the sort's lane_narrow and lane_wide; and the lane by the estimate's
        rule (SLOW if the sort's narrow lane is SLOW, or its package is P6, or its first read
        has run7_executes_narrow or run7_reads_narrow other than "no", "NO-BY-CENSUS" or "NO
        CODE" and test_possible "yes", or it is one of A-6, A14, B-F13, C48, INT-i12-20,
        INT-i12-22, INT-i12-35, INT-i12-48, INT-j12-29, INT-j12-30, J8), with that rule's
        count printed and matched to 104 SLOW as a reading. The program refuses to write the
        file if an id is missing or repeated, a required cell is empty, or its counts by
        package and class differ from rows_12ap_sort.tsv's. Its refusal = STOP before 2e.
    2e. The read-out, 12ap_TRACE.md, in the form's order. "The blocking answers" first,
        computed figures only: rows by package, class and lane of record, with the SLOW rows
        by L; the FAST rows that are Class 1, listed by package; the rows whose lane of record
        differs from the estimate's rule, listed with both lanes and the L or its absence; the
        FAST rows whose targets are all WORDING or NONE (the wording batch), counted and
        listed, WORDING-ON-PATH marked; the rows on which the two reads' targets differ in a
        way that changes the lane; the rows SLOW only by L6. Then §0 the terms as this brief
        words them; §1 the inputs quoted; §2 the reach (counts, controls, unfollowed places,
        E1, E2); §3 the targets and the join; §4 the lanes by package, with the candidate
        units of rows_12ap_sort.tsv by lane of record; §5 findings, among them every row a
        reader found gone, fixed or mis-described, listed and not acted on (R509); §6 what
        could not be established read-only, the limits of name-based reach first among them.
        No option is recommended as decided (R801(g)).

  STEP 3 — Commit the read-out: 12ap_TRACE/12ap_TRACE.md; reach_12ap_trace.py with its .tsv
    and .txt; lanes_12ap_trace.py and lanes_12ap_trace.tsv; targets_first_12ap_trace.tsv and
    targets_second_12ap_trace.tsv; reader_prompt_12ap_trace.txt; and step 0's job-read files,
    if any, into 12ao_close/. The staged set exactly those, nothing under engine/, tests/,
    scripts/, analysis/, review_specs/, data/ or docs/plan/ (asserted). The hold-out scan and
    its negative control as the 12ap-SORT brief's step 3 states them. Fingerprint IDENTICAL
    before and after the push; level; the ledger row. Record hashes.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; any job that had run was read.
  G2. Item 0 one commit that passed 1e in one chain: r867.txt at the architect's hash; Block
      265 by the tool; the addendum two lines and nothing else; the rules files untouched by
      content; the brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. 2b's six controls held and I3 held; the unfollowed places are listed.
  G4. Every row of 2c has two reads by two readers, or is marked "second read not made" with
      E4 reported; the reader's words are committed; every target has its quoted line.
  G5. lanes_12ap_trace.tsv holds each id once, written by its program after its refusals
      passed; every figure in "The blocking answers" is computed from a committed file by a
      committed program, with its command.
  G6. No row, class, package, unit, dated line or note changed in the plan beyond Block 265; no
      file under engine/, tests/, scripts/, analysis/, review_specs/ or data/ changed; no model
      loaded; no connection to live; pushed, level, fingerprint IDENTICAL; ledger.

OUT OF SCOPE: any ruling on a lane or a rule, and any draft of rule text; P1's rows and P1's
  close (R867(e), decision 3); any fast-lane or slow-lane work; whether a row's finding is still
  true at HEAD, beyond what a reader notices; any run of a test, the pipeline or a gate; any
  adoption of reach_12ap_trace.py as a tool; the tools items; the held files; R866(h)'s items;
  /wrap.

CONSTRAINTS (task-only): as the 12ap-SORT brief's CONSTRAINTS, with ~/scratch/12ap-trace/ the
  one place a helper may write to or delete from (R658(c)). T1 to T5 are this brief's only and
  expire with it.

FINAL REPORT FORMAT: plain sentences first, tables after. (0) the pre-check table; (1) item 0
  as the 12ap-SORT report's (1), with the addendum's numstat; (2) "The blocking answers" whole,
  then 2a's counts, 2b's controls, I3, E1, E2, the unfollowed places, how the rows were divided
  among readers, the rows whose two reads change the lane, and §5 and §6 as committed; (3) the
  read-out commit, its staged names, hashes and any file held out; (4) contradictions and
  findings, numbered, each with its quoted line, CC's own departures among them; (5) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool refuses
  or that does not read (1b), I2 false, or a check failure or crash at 1e (R763(c)) = STOP
  before the item-0 commit. A control of 2b that fails, or I3 false = STOP before 2c; item 0
  stands. The program's refusal at 2d = STOP before 2e, quoted; the table is not written by
  hand. Step 3's negative control missing a path = STOP before the commit. An expectation
  mismatch (E1 to E4) is reported and the work continues. An instruction a reader is given
  that this brief does not state is a departure, reported before the read it governs. A row
  whose targets cannot be named from the record and the code is UNKNOWN, never guessed. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. No lane is ruled by this brief. Do not start P1's read, any package
  or any fix. Await the next brief or ruling in this session.
  STOP-12AP-TRACE

CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R870, PI ruling 2026-12-18 UTC; not on disk)
================================================================================

R870 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 268).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r870.txt: sha256 457b336b3ba70f4335cff109a57aff0aece8466b3988835a142fcecf4662bf91,
            6410 bytes, 61 lines, one trailing newline.

===== BEGIN r870.txt =====
RULING [evidence-engine 12ap-R870] — 12ap-OPENSCRIPT-A accepted; SL1's four gaps and the
  script's contract ruled in the PI's words "Ruled as recommended" (A to J as put); the
  script built and controlled under the brief below, not adopted; no standing rule
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  words "Ruled as recommended" and the 12ap-OPENSCRIPT-A final report (item 0
  791cccae6e3d37ea10aba253309098fc8629024d; read-out
  3b150d22cfefccf877c11e74d62b71b4e7b96b21). Transcribe at item 0 of the 12ap-OPENSCRIPT-B
  brief below, by transcribe_ruling.py, in the block after R869's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-OPENSCRIPT-A final report, quoted; wrapped lines joined): "Item 0 is
    791ccca (ledger 1cb77b8)."; "The read-out is 3b150d2 (ledger 083e861)."; "KEEP 10,
    SCRIPT 25, PACKAGE 3 (open 3c and 3d, closeout 2c), DROP 1 (the open's re-read of the
    form briefs), UNSURE 35."; "Clauses needing amendment at adoption. One: R747(b)."; "It
    runs git fetch -q inside repos() (line 41), which is a git write. Its fingerprint and
    dbchecks sections both connect to review.db mode=ro."; "Regeneration: "103 clauses of
    2112"."; "RESULT: PASS (I3: 3 header lines, 10 "Named by" lines that only append ids, 3
    new sections of 78 lines, nothing else).".
  READ (the architect's clone at origin main 3b150d2): the two commits in a straight chain
    on 7ebe5c4; STANDING_RULES.md 32f56580e04a708d…, 103 sections;
    12ap_OPENSCRIPT_A/12ap_OPENSCRIPT_A.md 56548930b930…, its §2e "The contract proposed
    for the script", with its options for the fetch, the connection to live, where the kept
    five run, the full record, a crash's exit code and validation;
    steps_12ap_openscript.tsv, whose 35 UNSURE lines are the open's 0d, 1a, 2a to 2f(i) and
    4, the closeout's FORM, 0(ii), 1a to 1k and 2d to 2h, and seven wrap lines.
  READ (the PI's message stamped 2026-12-18 04:00 UTC, and the architect's message it
    answers): his words in STATUS; A to J as put, quoted in (b).
  INFERRED: none that a clause below rests on.

R870(a) — The 12ap-OPENSCRIPT-A final report is accepted as printed: item 0 791ccca (Block
  267 by the tool; three Tier A lines and their glosses; STANDING_RULES.md regenerated, 103
  clauses; the brief file), ledger 1cb77b8; the read-out 3b150d2, eight files, none held
  out, ledger 083e861. CC's departures, its findings 4 to 6, are accepted; none changes a
  count. Finding 1 is a reading: Block 267's header names the brief file only, as the
  architect's R2 gave it, though the commit also carries the rules-file change.
R870(b) — A to J, in the PI's words "Ruled as recommended". As put, each on one line, the
  sub-items of D and I joined to their item:
  ----- BEGIN A to J as put -----
  - **A. Item 0 and commits.** Transcribing the ruling, committing the brief file, check-and-commit, push and ledger stay in the brief, unchanged. They record the session's work; they are not checks. *Confidence: high.*
  - **B. "The repository's state" includes claude-config.** The script reads both repositories, including the classing of claude-config's commits and the lane lines, read-only. *Confidence: high.*
  - **C. The scheduled jobs.** The script reads both the health job and the nightly. Health is read against the day's mode: a light check Monday to Saturday, the full one on Sunday. The closeout keeps writing the expected-nightly file, as it does today. *Confidence: high.*
  - **D. Closeouts and the wrap.** A closeout's mechanical checks move into the script. Its record steps stay in the brief: the closure paragraph, the primer, the expected-values file and the band. `/wrap` is unchanged. It is claude-config's tool and serves every lane. *Confidence: moderately high.*
  - **E. The git fetch.** The brief runs the fetch, and the script only reads. The script then makes no git writes. *Confidence: high.*
  - **F. The live database.** The script runs both read-only instruments of record, the fingerprint and the database checks. Opens already run both today, so nothing changes in practice. I would word the "never" rule as: no connection to the live database except those two instruments, read-only. *Confidence: moderately high.*
  - **G. Where the kept checks run.** The mechanical ones run inside the script: the fingerprint, repository state, leftover processes and jobs. The gate stays beside it as its own step, with its hold and band. *Confidence: high.*
  - **H. The full record.** Each run writes its complete output to the session's scratch folder, uncommitted. Only the differences and the summary line go into the committed evidence. This keeps other lanes' process paths out of a public repository. *Confidence: moderately high.*
  - **I. Exit codes and inputs.** Exit 3 for a crash, separate from "differences found". The last close directory is named on the command line, not guessed. The brief supplies the five values above in one small file. *Confidence: high.*
  - **J. Validation before you adopt it.** The script runs beside the next ordinary open and beside the next closeout, and both are compared line by line. Every negative control must fail before either run. Then a ruling adopts the script and amends R747(b). *Confidence: moderate.* Opens and closeouts both fall under SL1, so both need proving. That costs one extra closeout run twice.
  ----- END A to J as put -----
  In I, "the five values above" are the read-out's values a script cannot compute: the
  ruling file's hash, the HEAD the open expects, the block's metadata, the open's
  exceptions and the band of record. Ruled as contract terms for the script; none is a
  standing rule until the ruling that adopts the script (J) states it.
R870(c) — The script is built under the brief below as a new tool beside
  session_open_check.py, which stays in force and unchanged (R747(b)); the open and the
  closeout are made by their forms until the adopting ruling. The script's controls run
  before its first use; its first runs on the box are readings and validate nothing.
R870(d) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by
  content. Next: the build (the brief below), which stops for the PI; then P1's read; then
  the wording batch.
===== END r870.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-OPENSCRIPT-B] — build SL1's script, sl1_check.py, to the contract of
  12ap_OPENSCRIPT_A/12ap_OPENSCRIPT_A.md §2e as R870(b) rules it; prove every check with its
  negative control; one reading run on the box. Item 0: R870 as the next block; this brief
  committed as pasted. No adoption; no standing rule. STOP for the PI.
PURPOSE: A tools change outside engine/, scripts/, analysis/ and tests/: one new script, its
  controls and a values-file template, in docs/session-reports/tools/. Nothing existing in that
  directory changes. No engine change, so no gate (R869(c), SL4: a gate follows an engine
  commit). No model load, no live write, no row moved.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-OPENSCRIPT-A ran in. If this block as pasted does not end with the line
  STOP-12AP-OPENSCRIPT-B, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: the plan (Block 268 by the tool, nothing else); 12ap_open/r870.txt; three new files
  in docs/session-reports/tools/: sl1_check.py, sl1_check_controls.py and
  sl1_values_template.json; a new directory 12ap_OPENSCRIPT_B/; ~/scratch/12ap-openscript-b/
  (new); the claude-config ledger; git push on both. STOP / DO NOT TOUCH: as the
  12ap-OPENSCRIPT-A brief's list, with ~/scratch/12ap-openscript-b/ in its place; every file
  that exists today in docs/session-reports/tools/ (README.md, session_open_check.py and the
  rest) not one byte; the three rules files not one byte.

FORM: 12ap_OPENSCRIPT_A/brief_12ap_OPENSCRIPT_A.md (sha256
  8f563c527dab0124af6f45237de2bc246d696949c74c6b3c8408d5e3310866dc, 289 lines) for step 0, item
  0 (without its rules-file part) and the commit of a read-out; and its read-out, §2a to §2e,
  for what the script checks. Read the brief's Section 2 and the read-out's §2a to §2e whole
  before step 0. This brief governs where they differ; R870(b) governs both.

TIMING: as the 12ap-TRACE brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 20:00 America/Los_Angeles (UTC−08:00), which is 04:00 UTC on Friday 2026-12-18.
  Step 3's reading run is outside the day's window as well.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-OPENSCRIPT-A final report, as R870 quotes it): HEAD
    3b150d22cfefccf877c11e74d62b71b4e7b96b21, parent 791ccca, pushed, level, clean;
    claude-config at the ledger commit 083e861 or an accepted descendant.
  READ (the architect's clone at 3b150d2; re-read on the box):
    R1. The plan sha256 127da2d8bfd0f6c4deb42952c76ccbf490ce675262e374da0aa7e89138434e22,
        4387574 bytes, 27286 lines, last line "The decision log in this file ends at R869.",
        224 "ends at" lines. STANDING_RULES.md
        32f56580e04a708d009c19399ebc332586e1d6eb8b5c35cebc739834a516b185, 103 sections; the id
        list ba38af046970252308f403073046ac4cd8c7637d25dbda099c48679c6eda9f06; the glosses
        f7807a133db81be54040bf6dabf11871b9f4bf725499b94a1b9dc189788d7a3e.
        docs/session-reports/tools/ holds README.md, extract_rules.py, launch_gate.sh,
        run_gate.sh, session_open_check.py and transcribe_ruling.py, and no file named sl1_*.
        12ao_close/ is the last close directory and holds, among others,
        expected_nightly_20261217.md, collected_ids_12ao_close.txt, fingerprint_close.txt,
        dbchecks_close.txt, pin_tuples_close.json, retention_close.txt, host_state_close.txt,
        ollama_reads.txt and temp_root_close.txt.
    R2. The architect's dry run in a scratch clone of 3b150d2: Section 1's r870.txt as Block
        268, item "item 0 of the 12ap-OPENSCRIPT-B brief", beside "the brief file it orders",
        sentence model, followed "12ap-OPENSCRIPT-B brief", prev_ends R869: --append "+72",
        nothing removed; the plan 27358 lines, last line "The decision log in this file ends
        at R870."; --check-plan "byte-identical True".
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config at 083e861 or a descendant, as the 12ap-TRACE brief's I1.
    I2. --append only appends: the plan's "−" count read and matched to zero.
    I3. Every negative control of step 2b fails as it must on the script as committed; a
        control that does not fail is UNPROVEN and = STOP before step 3.
  INFERRED — expectation (report a mismatch, continue):
    E1. Step 3's reading run exits 1 (differences found) and every difference it prints is
        explained by work committed since 12ao_close/ (HEAD, the plan, the rules files, new
        directories) or by the day's jobs; none is a fault.

CONTRACT (evidence under ~/scratch/12ap-openscript-b/):
  STEP 0 — Pre-check, as the 12ap-OPENSCRIPT-A brief's step 0 with R1 and I1 above. A
    mismatch in anything but a health reading = STOP before item 0.
  STEP 1 — Item 0, as the 12ap-RELANE item 0 (82c39f2): r870.txt from Section 1 hashed
    against Section 1's hash; block268.json with R2's values, transcribed the commit's UTC
    date, made_date 2026-12-18, report "the PI's words "Ruled as recommended" and the
    12ap-OPENSCRIPT-A final report (item 0 `791cccae6e3d37ea10aba253309098fc8629024d`;
    read-out `3b150d22cfefccf877c11e74d62b71b4e7b96b21`)", report_short with short hashes and
    no backticks; render, compare with Block 267's order, --append; the brief file
    12ap_OPENSCRIPT_B/brief_12ap_OPENSCRIPT_B.md written once and hashed; the check made from
    82c39f2's by replacement, its diff printed whole (Block 268 byte-identical; "−" zero;
    the plan HEAD's plus Block 268 only; "ends at" 224 to 225; last line once; six-cell INT-
    rows 218 and 218; "*Dated " 31 and 31; the rules files byte-equal and unstaged; staged
    exactly the plan, 12ap_open/r870.txt and the brief file); check && commit; fingerprint
    --compare before and after the push; level; the ledger row.
  STEP 2 — The build.
    2a. sl1_check.py. Contract, as §2e with R870(b):
        - Inputs: --repo (the checkout), --close-dir (the last close directory, by path; never
          found by guessing, I), --values (the brief's values file, I), --record (the path of
          the full record, under the session's scratch, H). sl1_values_template.json shows the
          values file's keys: expected HEAD and parent; the ruling file's path and hash; the
          block's metadata as the open brief gives it; the band of record; the exceptions,
          each a check name with the reason it is excused. Every other expected value is read
          from a committed file §2d names (R742(b)).
        - Checks: every step 2a's table marks SCRIPT, and the kept mechanical checks (G): the
          fingerprint (--compare against the record the close directory names), the
          repository state of both repositories read-only (B: HEAD, parent, clean, level
          against origin/main as already fetched, one worktree; claude-config's commits since
          the last close classed by lane; this lane's lane lines found by content), leftover
          processes and units of this lane, the nightly and the health job (C: health against
          the day's mode by UTC day), and the database checks of record (F). The gate is not
          run (G).
        - Never (§2e's list as R870(b) words it): no git write of any kind (E); no connection
          to the live database but the fingerprint instrument and the database checks of
          record, both read-only (F); no model load and no Ollama request but GET
          /api/version, /api/tags and /api/ps; no write outside the --record path and
          ~/scratch; no delete; no file of another lane opened; no held file opened (hashed
          where it lies, its content never read into output); no lock taken; no sudo; no
          systemctl but show.
        - Output: one line per difference (check, expected, its source, found), then one
          summary line (checks run, differences, readings changed). Readings are printed only
          when they change from the close directory's, with both values. The full record goes
          to --record and nowhere else (H).
        - Exit: 0 nothing differs; 1 differences; 2 an input missing or refused before any
          check; 3 a crash (I), the traceback written to the record and the summary line saying
          so.
    2b. sl1_check_controls.py: each negative control §2e lists, and one for each check 2a adds,
        made on fixtures or copies under ~/scratch/12ap-openscript-b/: each control runs the
        script and asserts the check reports the planted difference by name; plus one control
        each for exit 2 (a missing --values) and exit 3 (a planted crash by an environment
        flag the script honours only under the controls); plus a "never" control: the script's
        own source scanned for git write verbs, sqlite connections other than the two
        instruments, Ollama POST, unlink/rmtree, and subprocess calls to sudo or systemctl
        verbs other than show; any hit names its line. The fingerprint control uses a copy of
        the record with one table hash changed and writes no database. The process control
        starts one process in scratch whose argv names the repository and stops it by its pid
        after the run (R697(b)). Every control is run on the script as committed: I3.
    2c. A table, controls_12ap_openscript_b.txt: each check, its control, the planted
        difference, the line the script printed, PASS or UNPROVEN.
  STEP 3 — One reading run on the box, outside the window: the brief fetches both repositories
    first (E); then sl1_check.py with --close-dir 12ao_close, a values file built for today
    (the expected HEAD the box's own HEAD at that moment, the rest from R870 and this brief,
    written to scratch), --record under scratch. Its printed lines and exit code are saved;
    the record stays in scratch (H). Each difference is classed against E1. This run validates
    nothing (R870(c)).
  STEP 4 — Commit: the three tools files; 12ap_OPENSCRIPT_B/12ap_OPENSCRIPT_B.md (what was
    built, the controls table whole, step 3's printed lines and exit code and their classing,
    findings, departures); controls_12ap_openscript_b.txt; step 3's printed lines as
    sl1_reading_12ap_openscript_b.txt. The staged set exactly those (asserted); nothing under
    engine/, tests/, scripts/, analysis/, review_specs/, data/ or docs/plan/, and no existing
    file of docs/session-reports/tools/ changed. The hold-out scan and its negative control as
    the 12ap-TRACE brief's step 3, over every staged file, the printed lines included. Ad-hoc
    pytest is not run; if a control uses pytest it passes --basetemp under scratch (R703(j)).
    Fingerprint IDENTICAL before and after the push; level; the ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed its check; ledger. G3. Every
  check has a control and every control failed as it must (I3); the "never" scan found no hit.
  G4. Step 3 ran once, outside the window, its differences classed. G5. Nothing changed but
  item 0's three paths, the three new tools files and the new directory; fingerprint
  IDENTICAL; ledger.

OUT OF SCOPE: adopting the script or making any open or closeout with it; any change to
  session_open_check.py, README.md or any other existing tool; the validation of J; any rule
  text; P1; any lane work; any gate; /wrap.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a mismatch of r870.txt's hash, a render
  the tool refuses, I2 false or a check failure at item 0 (R763(c)) = STOP before the item-0
  commit. I3 false = STOP before step 3; item 0 stands. A "never" hit = STOP before step 3. A
  contract term §2e or R870(b) leaves open is chosen by the narrowest reading, reported as a
  departure before the step that uses it. E1's mismatch is reported and the work continues; a
  difference step 3 prints that looks like a fault is reported, never repaired here.

HANDBACK: Stop and report. Do not use the script for an open. Await the next brief or ruling
  in this session.
  STOP-12AP-OPENSCRIPT-B

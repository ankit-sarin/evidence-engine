CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R884; not in the decision log)
================================================================================

R884 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log (Block
282). The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same line
breaks, one trailing newline. Never retype a ruling. Inside it, the two marker lines whose text
begins "-----" and the five long lines between them are part of the ruling. The architect's
independent hash:
  r884.txt: sha256 a1dd87d98e9b799f7172aff9f49771b1942251f6d6537a9e9f4f632a1e5da049,
            7221 bytes, 77 lines, one trailing newline.

===== BEGIN r884.txt =====
RULING [evidence-engine 12aq-R884] — the 12aq-CENSUS report accepted; its faults table the
  list of record; the check library finished in one tools brief of eight operations, in the
  PI's words "1 eight-operation scope"; a full checker not built now; what the census found
  of held files; session 12aq closed by the brief below; no standing rule
STATUS: PI ruling, 2026-12-20 UTC, session 12aq, on architect recommendation, on the PI's
  words "1 eight-operation scope" and "12aq closeout brief now, with R884 in its item 0"
  and the 12aq-CENSUS final report (item 0 ba8436ba000519f4af26fea0bd55ad29bf8b47db;
  read-out e89c761fa44e7a9ecbafaa752441b2b2a3b5e85e). Transcribe at item 0 of the brief
  below by transcribe_ruling.py, in the block after R883's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-CENSUS final report, quoted; wrapped lines joined): "No check of
    record was run, repaired or moved. No held file was opened"; "All fourteen E1 ids are
    confirmed from their rulings' own text"; "R838 holds two faults, so on this reading
    there are 20 faults in 19 rulings."; "Files: 295 in 105 directories, 11 committed and
    284 in scratch, with 265 distinct contents."; "Negative controls: 223 files have none,
    21 have one inside the file, and 51 in another file."; "98 item-0 commits from 12aa to
    today fall into 42 combinations."; "five reader agents and a faults reader filled the
    rows. I checked their structure and the step-2 quotes, not every cell."; "Reader 1
    wrote a helper and batch files in the session's /tmp scratchpad, outside
    ~/scratch/12aq-census/.".
  READ (the architect's clone at origin main e89c761fa44e7a9ecbafaa752441b2b2a3b5e85e):
    that commit is the child of ba8436ba000519f4af26fea0bd55ad29bf8b47db, whose parent is
    9713322; 12aq_CENSUS/brief_12aq_CENSUS.md is the brief as pasted;
    12aq_CENSUS/12aq_CENSUS.md, 481 lines, read in its faults table, its table of ways, its
    reading and its findings: "19 rows. Of the fourteen E1 rulings, 14 are confirmed from
    their own text and 0 corrected."; its table of ways gives 71 files that read a diff's
    removed lines by the filter R878's ASSUMPTIONS name and one that uses checklib's
    reader, and 180 files whose test for untracked files leaves ignored files unseen; its
    finding 4 begins "Some checks of record opened held files to build their search
    strings."; its finding 5 names four file names in ~/scratch/12aq-open/.
  READ (the PI's messages stamped 2026-12-20 05:42 UTC and 05:43 UTC, and the architect's
    message the first answers): his words in STATUS; the three options, the recommendation
    and the scope as put, quoted in (c).
  INFERRED: none that a clause below rests on. The counts of the census's table of ways are
    its readers' readings, as the report says, and no clause rests on one of them as exact.

R884(a) — The 12aq-CENSUS final report is accepted as committed: item 0 ba8436b, ledger
  1c0101e; the read-out e89c761, ledger 8eed0cb. CC's departures are accepted as reported.
  That a reader wrote its helper files outside ~/scratch/12aq-census/ is a reading against
  R658(c); the files are left where they are.
R884(b) — The faults. The table of 12aq_CENSUS/12aq_CENSUS.md, twenty faults in nineteen
  rulings, is the list of record from here for a fault in a check's own mechanics. The
  ordinals written in R881(d)(6), R882(c)(vi) and R883(e) were the architect's count and
  stay as written (R102).
R884(c) — The PI's ruling, in his words "1 eight-operation scope". As put, each on one
  line, the eight operations joined to the line that names them:
  ----- BEGIN the three options, the recommendation and the scope as put -----
  1. **Finish the library, and decide on a full checker later.** One tools brief adds the operations that carried faults, each with a control that must fail. Each brief's check is still written by hand, but only from tested parts. The full-checker question comes back to you after about ten item 0s have used the library.
  2. **Finish the library and build the declared item-0 checker now.** The brief would declare what its item 0 adds, and a fixed tool would check it. This removes hand-written item-0 checks. It needs a second build and two side-by-side validation runs, and it would rest on counts nobody has verified cell by cell.
  3. **Build nothing more.** Keep the stricter check terms I used this session as practice only. The 71 fail-open checks stay as the models that future checks get copied from.
  I recommend 1. *Confidence: high for 1 over 3; moderate for 1 over 2.* The census makes the full checker look more feasible than I expected, because ten element kinds is a small vocabulary. It would be built from the library's parts anyway, so option 1 is on the path to it.
  **Scope I would propose for option 1.** Eight operations, not the twelve Claude Code listed: the staged set, with each file's status; nothing else changed, with ignored files a stated choice; files unchanged, by blob id; append-only and one-line insertion, by bytes; lines of a kind counted before and after; a row found by its content; a labelled value read from a file; a path or literal scan with an explicit boundary rule. The other four are rarer and can wait.
  ----- END the three options, the recommendation and the scope as put -----
  In it "I" is the architect and "you" is the PI. What it orders: one tools brief, the
  first task of 12ar after its open, adds the eight operations to
  docs/session-reports/tools/checklib.py, each with a control in checklib_controls.py that
  fails on a known bad input before the operation counts as proven. The scan takes the held
  files' paths from the list of record and opens none of them. A full checker is not built;
  the question is put to the PI again when about ten item 0s have used the library. This is
  step 2 of R878(b), its build; the standing-rule line follows the build and is put to the
  PI in words.
R884(d) — Held files, from the census's findings 4 and 5, told to the PI beside this
  ruling. On the readers' reading, four checks of record, the 12ak closeout's and two unit
  checks of 12ak among them, opened held files to build their search strings. Nothing in
  the census shows a held file's content committed; the architect has not verified that.
  R847(e) and R863(g) stand, and no check opens a held file. The files of
  ~/scratch/12aq-open/ that carry held files' names and are not committed are listed beside
  the held-files list at this closeout, hashed where they lie and not opened; those of that
  name that 12aq-OPEN committed are public and are not held.
R884(e) — Session 12aq is closed by the brief below, made by the 12ap closeout's form with
  SL1's script beside it at the pinned bytes (R883(b), clause 6). The count for the
  session: two stops, R879's and R882's, each on a check of CC's own, and no pause; five
  errors of the architect's (R879(c)(i), two; R880(d); R882(a); R883(c)); three faults in a
  check's own mechanics, CC's (R879, R881(d)(6), R882); no engine change, no unit landed,
  no row moved. This ruling states no standing rule and changes none. The wrap ruling
  follows the closeout's report.
===== END r884.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aq-CLOSE] — Close session 12aq: item 0 (R884 as Block 282; this brief
  committed as pasted), then the closeout commit (the closure paragraph, the "Expected values at
  session-12ar open" block, 12aq_close/'s measurements, the jobs, the band computed under
  R864(a), retention, the held files listed from disk, SL1's script run beside and compared, the
  lane line drafted and not applied). Docs only. No engine edit, no live write, no model call,
  no gate.
PURPOSE: Leave the record in the state session 12ar opens on, by the script (R883(b)), and put
  on disk the closeout run of sl1_check.py at the pinned bytes that R883(b)'s clause 6 asks for.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12aq-CENSUS ran in. If this block as pasted does not end with the line
  STOP-12AQ-CLOSE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: the plan (at item 0: Block 282; then the closeout block and the 12ar expected-values
  block); 12aq_open/r884.txt; a new directory 12aq_close/; a new directory 12aq_CLOSE/ (the
  brief file, at item 0); ~/scratch/12aq-close/ (new); the claude-config ledger; git push on
  both.
  STOP / DO NOT TOUCH: the 12ap closeout's list (12ap_CLOSE/brief_12ap_CLOSE.md, PERMISSIONS),
  read with 12aq for 12ap and 12ap for 12ao; the three rules files not one byte; every tool,
  sl1_check.py and checklib.py among them, not one byte; every directory of 12aq but 12aq_open/
  (one file added) read, never rewritten; every file of 12ap_close/. No row is edited and none
  is opened. The thirteen held files and the files beside them are hashed where they lie and not
  opened (R884(d)). Both provider key names are set in this shell: no value is read (R855(f)),
  and the script is run with both removed from its environment.

FORM (R784(g)(iv), R883(b) clause 6): 12ap_CLOSE/brief_12ap_CLOSE.md (sha256
  ea63d97c4896748b4f3b0c75a1e6201ded0ded04a567d3ef283303a8a9763d07, 298 lines), Section 2, and
  through it its own form, 12ao_CLOSE/brief_12ao_CLOSE.md (sha256
  c2d7f658a67dd20cc0a9a43b8df44032c41cacb98d4402f665d6f283cb3f0bc1, 844 lines), Section 2; the
  12ap closeout they produced (item 0 82820289960eba65568288e6e83d29f46c0a746e; closeout
  9a66262b3f3d057789c2560583fead87a2f3bdfd; 12ap_close/) is the worked example. Read both
  Section 2s whole before anything is composed; what is not read whole is said before step 0
  (R835(d)). Each step below is the 12ap brief's step of the same number with 12aq's sources;
  where they differ this brief governs; a form's step with no 12aq source is reported as not
  done, with its reason. Where either disagrees with a tool or the record, they govern and the
  difference is a finding (R732(a)). The deltas:
  D1. Item 0: one block, R884 from Section 1 in the model form. No closing note, no dated units
      line, no dated line of any kind, no row opened or closed, no standing rule, no rules file:
      the form's 1c and 1d have no counterpart. The check is written new on the terms of the
      12aq-OPEN brief's D14, as this session's 12aq-CTRL item 0 was (its brief's 1d), and not
      made from a model's; so the form's D3 has no counterpart.
  D2. Units: unchanged. P1's fix units 41, done 41; P1 closed (R876(c)). No unit landed in 12aq
      and no engine path changed: the engine tree is 300d3b6's.
  D4. Two stops in 12aq, at 12aq-SL1FIX and at 12aq-CTRL, both resumed on rulings (R879, R882),
      both transcribed (Blocks 277 and 280).
  D5. The reference gate is 12aq-OPEN's: collected_ids_12aq_close.txt a copy of
      12aq_open/gate_12aq_open/collected_ids.txt, set against
      12ap_close/collected_ids_12ap_close.txt, EXPECTED only-gate 0, only-ref 0; and
      durations_12aq_open.txt a copy of that gate's durations file; each cmp equal to its
      source.
  D6. The band (R864(a)): the series on this host state is fourteen, the thirteen of
      12ap_close/band_computation.txt, then 1151.70 (12aq-OPEN, nothing beside it but the one
      service its snapshots name, R881(b)).
  D7. The recount: no new script, since no ruling of 12aq opened or closed a row (R678(f)), and
      no r510 file, since a session close records no row count (R869(d)). One reading in its
      place: 12ap_close/recount_12ap_close.py, run in a clone made under ~/scratch/12aq-close/
      and used for nothing else, with the sixteen arguments its docstring names, the sixteenth
      the plan at the item-0 commit. EXPECTED: exit 0 and a JSON byte-equal to
      12ap_close/recount_12ap_close.json (226 rows, 69 / 33 / 124; 41 of 41). Another result =
      STOP before the closeout commit: a row moved that no ruling moved.
  D8. The jobs: every health run and nightly after 2026-12-19's, which 12aq-OPEN read; the first
      is Sunday 2026-12-20's pair, a sweep day by date. Read as the form's 2b. Every nightly ran
      on 300d3b6's engine tree and is governed by 12ap_close/expected_nightly_20261218.md and
      12ap_close/collected_ids_12ap_close.txt. The sweep day's model is
      12am_close/health_job_20261213.txt.
  D9. SL1's script, beside (R883(b) clause 6; R870(b) J): after 2a and 2b, sl1_check.py and
      checklib.py are hashed, each against R1's pinned value; then sl1_check.py is run once from
      the repository root with --close-dir docs/session-reports/session-12/12ap_close, a values
      file written to scratch for this run (expected_head the item-0 commit, expected_parent
      R1's HEAD; ruling 12aq_open/r884.txt with Section 1's hash; block 282 with block282.json's
      metadata; band 1014 and 1238, source "R877(b)"; exceptions an empty list), and --record
      under ~/scratch/12aq-close/. Then the comparison, line by line: every difference step 0,
      2a and 2b found, the script printed; every line the script printed is a difference one of
      those steps found or a reading explained by this session's committed work. The printed
      lines, sl1_printed_12aq_close.txt, and the comparison, sl1_compare_12aq_close.txt, in the
      form of 12aq_open/'s two, its header naming the two hashes, the exit status and the counts
      of DIFF, EXCUSED and READING lines, are committed in 12aq_close/; the record stays in
      scratch. A hash that is not the pinned one: the script is not run, and that is a finding.
      A difference the script missed, a line nothing explains, exit 2 or exit 3 is a finding,
      not a stop: the closeout's own steps govern. The script is not edited and is run once.
  D10. New. No new expected-nightly file is written from a gate: the engine tree has not
      changed, and 12ap_close/expected_nightly_20261218.md still governs. But 12ar-OPEN's script
      takes its references from the close directory it is given (R3), so 12aq_close/ holds a
      file of every kind R3 names but the lane-line file, which 12ar-OPEN's item 0 supplies as
      12aq-OPEN supplied 12ap_close/'s. Its expected-nightly file is a byte copy of
      12ap_close/expected_nightly_20261218.md under the same name, cmp equal, the nightly
      reader's lookups applied to it by a helper before staging as the form's 2e has them; the
      jobs paragraph says it is a copy and why.
  D11. The diff files, with 9a66262, the 12ap closeout, as the session's base:
      diff_engine_since_9a66262.txt (EXPECTED: its header line and no file line, the engine tree
      being unchanged), the form's two longer diffs from the same bases as 12ap_close/'s, and
      diff_tools_since_9a66262.txt (EXPECTED four files: checklib.py and checklib_controls.py
      added, sl1_check.py and sl1_check_controls.py changed).
  D12. The held files: the thirteen of 12ap_close/held_files_close.txt, each found where it
      lies; any file a ruling or report of 12aq names as held out (the architect knows of none:
      12aq-OPEN's and 12aq-CENSUS's scans held nothing out); and, beside the list, the eight of
      12ap_close/'s list and the files of ~/scratch/12aq-open/ that carry a held file's name and
      are not committed, lane_models_read.txt among them (R884(d)). Each by path, sha256, bytes
      and lines; nothing of a file's content.

TIMING: the PI's message stamp, Saturday 2026-12-19 21:43 America/Los_Angeles (UTC−08:00), which
  is 05:43 UTC on Sunday 2026-12-20. The day's window (R812(a)) is read from date -u; inside it,
  or within 30 minutes before it opens, nothing is started at step 0, and inside it nothing is
  committed. Paste after 10:35 UTC on 2026-12-20 so that D8's 09:00 nightly has run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aq-CENSUS final report, as R884 quotes it): HEAD e89c761, parent ba8436b,
    pushed, level, clean; claude-config at the ledger commit 8eed0cb or an accepted descendant.
  READ (the architect's clone at e89c761fa44e7a9ecbafaa752441b2b2a3b5e85e; re-read on the box):
    R1. HEAD e89c761fa44e7a9ecbafaa752441b2b2a3b5e85e, its parent
        ba8436ba000519f4af26fea0bd55ad29bf8b47db. The plan: sha256
        e45893e9dbeba5c123c0870f5798e237e458c879835f64192603563543eccc54, 4576218 bytes, 28539
        lines, last line "The decision log in this file ends at R883.", 238 "ends at" lines, 34
        lines beginning "*Dated "; the 12ap block begins "Session 12ap closed 2026-12-18 UTC"
        and "Expected values at session-12aq open" follows it, each found by its words.
        STANDING_RULES.md bedf999717c875ee5bd0aa3a224e67b8f8f4f9f54e2d406697747e35e2f3a4a0 (106
        clauses); the id list 2cd87752188c228be3603cdf0f1fd4d027f330afbc9135e43aeb66cceb885fbb;
        the glosses 9c5ea8a50ce4bb25bf2932b0f5ea3aa80952ccb6e7c2ebb7f272b6bef158320a. The pinned
        bytes (R883(c)): sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py
        2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1. recount_12ap_close.py
        8a4b38fd8515a70ab7acffe63c3f1558696d0bd7674c52903714bf5094082baf;
        recount_12ap_close.json
        19a05384d332037f3ffb67a88e8d14963127ed1e37e5c33548402167ff2a1e42.
        12aq_open/gate_12aq_open/gate_wall.txt "wall: 1151.700773357 s". git diff --stat 9a66262
        HEAD is empty on engine tests scripts analysis review_specs, and on
        docs/session-reports/tools reads "4 files changed, 837 insertions(+), 173 deletions(-)".
    R2. The architect's dry run on a copy of the tree, Section 1's r884.txt and 1b's
        block282.json, the date a stand-in: the render one sentence; --append "+88", none
        removed; 28627 lines; the last line "The decision log in this file ends at R884.";
        HEAD's plan the start of the new one, byte for byte; --check-plan "byte-identical True".
    R3. sl1_check.py's list of what a close directory must hold, quoted: "band_computation.txt",
        "diff_engine_since_*.txt", "codebook_spec_sha256.txt", "fingerprint_close.txt",
        "dbchecks_close.txt", "pin_tuples_close.json", "retention_close.txt",
        "held_files_close.txt", "host_state_close.txt", "ollama_reads.txt",
        "temp_root_close.txt", "expected_nightly_*.md", "collected_ids_*.txt", "nightly_2*.txt",
        "health_job_*.txt", "lane_line_*.txt".
    R4. 12ap_close/ holds 36 files; seven of them came at or after 12aq-OPEN (r877.txt, the
        lane-line copy, and the 2026-12-19 job files). The other twenty-nine are the closeout's
        own and are the counterpart names for 12aq_close/, with D7's three (the recount script,
        its JSON and the r510 file) not written and D10's and D11's as stated.
  INFERRED — BLOCKING (verify; false = STOP): I1. claude-config at 8eed0cb or a descendant, as
    the form's step 0 states it. I2. Every nightly read at 2b ran on a HEAD whose engine tree is
    300d3b6's.
  INFERRED — expectation (report a mismatch, continue):
    E1. The band under R864(a): inputs 1114.82 (R861(b)), 1142.38 (R863(c)), 1130.74 (R876(a))
        and 1151.70 (R881(b)), each from its gate_wall.txt at full precision; mean 1134.910;
        ×0.9 1021.419; ×1.1 1248.401; inward 1022–1248 s.
    E2. D7's recount as stated.
    E3. D5's 0 and 0.
    E4. The script exits 1 on one DIFF under "diffs", the tools diff since 84339c2, which 12aq's
        two tools commits explain; it prints READING lines under "regeneration". Its other lines
        are not predicted.

CONTRACT (the form's steps, with these 12aq terms; evidence under ~/scratch/12aq-close/):
  STEP 0 — Pre-check, as the form's, with R1, I1. No gate-* unit loaded. Fingerprint --compare
    IDENTICAL. Mismatch = STOP.
  STEP 1 — Item 0:
    1a. 12aq_open/r884.txt from Section 1, one write, hashed straight after against Section 1's
        hash. A mismatch = STOP.
    1b. ~/scratch/12aq-close/block282.json: tag R884; transcribed the commit's UTC date; item
        "item 0 of the 12aq-CLOSE brief"; made_by PI; made_date 2026-12-20; session 12aq;
        prev_ends R883; sentence form model, followed "12aq-CLOSE brief"; and the three values
        between the markers, each the text between its markers without the eight leading spaces,
        on one line.
        ----- BEGIN 282 beside -----
        the brief file it orders
        ----- END 282 beside -----
        ----- BEGIN 282 report -----
        the PI's words "1 eight-operation scope" and "12aq closeout brief now, with R884 in its item 0" and the 12aq-CENSUS final report (item 0 `ba8436ba000519f4af26fea0bd55ad29bf8b47db`; read-out `e89c761fa44e7a9ecbafaa752441b2b2a3b5e85e`)
        ----- END 282 report -----
        ----- BEGIN 282 report_short -----
        the PI's words "1 eight-operation scope" and "12aq closeout brief now, with R884 in its item 0" and the 12aq-CENSUS final report (item 0 ba8436b; read-out e89c761)
        ----- END 282 report_short -----
        Render, read the header as one sentence, --append, --check-plan. A refusal = STOP,
        nothing committed.
    1c and 1d. No counterpart (D1).
    1e. The brief file 12aq_CLOSE/brief_12aq_CLOSE.md, this whole block, "CLAUDE CODE" through
        the STOP-12AQ-CLOSE line, one trailing newline, written once, hashed, not edited after.
    1f. The item-0 check (D1). What this item 0 adds and removes: the plan gains Block 282 and
        nothing else; two files are added; nothing is removed. So: the staged set is exactly
        three paths, the plan as M, 12aq_open/r884.txt and 12aq_CLOSE/brief_12aq_CLOSE.md as A,
        and nothing else is modified or untracked; HEAD's plan is, byte for byte, the start of
        the staged plan; after that start one line begins "**Block ", for 282 and R884, no line
        begins "*Dated " and none is a six-cell "| INT-" row; the last line is "The decision log
        in this file ends at R884."; --check-plan is "byte-identical True"; r884.txt has Section
        1's sha256 and the brief file 1e's; the three rules files and every file of
        docs/session-reports/tools/ have HEAD's blob ids. Two negative controls on copies in
        scratch: the start test given HEAD's plan with one byte changed reports false; the set
        test given a fourth path reports false. One that does not fail = UNPROVEN = STOP. Then
        <check> && <commit>, one line, after one dry run; fingerprint, push, level, the ledger
        row as the form's.
  STEP 2 — The closeout commit, every element in the form's order, its files under 12aq_close/
    in 12ap_close/'s counterpart names (R4):
    2a. Measurements as the form's 2a, with D5, D10, D11 and D12. retention_close.txt in
        12ap_close/'s form, the reader's rule applied before staging: twenty-three lines, three
        tokens each; another count = STOP before the closeout commit.
    2b. The jobs, D8, I2. A nightly that does not match its governing file = STOP before the
        closeout commit, both values reported.
    2c. D7's reading. No r510 file.
    2d. band_computation.txt, D6 and E1, the series fourteen, the band for 12ar "computed under
        R864(a); the wrap ruling records it; the band in force for 12aq was 1014–1238 s
        (R877(b))". A band input no ruling entered as clean = STOP before the closeout commit.
    2e. D10: no new file from a gate; the copy and its reader's lookups.
    2e2. D9: the script, once, and the comparison.
    2f. The lane line, ~/scratch/12aq-close/lane_line_12aq.txt, as the form's, its five "−"
        lines this lane's five lane lines as ~/claude-config/primer.md holds them, found by
        content, and its "+" lines 12aq's summary: no unit landed and no engine change; SL1's
        script fixed (each nightly read against the reference of its engine tree; the diff
        reader, checklib.py), its fifty controls re-based and all held, and it is adopted for
        opens at pinned bytes (R883(b), (c)), not yet for closeouts; the rules file at 106
        clauses; the census, twenty faults in nineteen rulings (R884(b)); the check library's
        eight operations ordered as 12ar's first task after its open (R884(c)); two stops and
        the counts of R884(e); one gate, 1151.70 s, and the band 2d computed; fix units 41, done
        41; P1 closed; 226 rows; pins unchanged; no live write; the held files as 2a lists them,
        in no backup; next — 12ar-OPEN by the script, then the library build, then the wording
        batch. Not applied.
    2g. The closeout block and "Expected values at session-12ar open", after the 12aq
        expected-values block's last line, in the 12ap block's element order with 12aq's
        content: the closure; the briefs in order (12aq-SL1FIX with its resume, -OPEN, -CTRL
        with its resume, -ADOPT, -CENSUS, -CLOSE), each with its ruling and file hash; the
        commits with their ledger commits; R877 to R884 one line each, R877 as 12ap's wrap
        ruling transcribed here; the unit paragraph saying none landed; the rows (none moved;
        D7's reading); the standing rules stated (R883(b), R883(c)) with the regeneration's
        counts; the stops, errors, departures and check faults as R884(e) counts them; the tools
        paragraph (sl1_check.py fixed and adopted for opens; checklib.py and its controls new;
        the controls file re-based; the two runs beside, at the open and at this closeout, with
        their comparisons; the census); the lanes paragraph; the open; the host; held files;
        "Carried forward": the library build (R884(c)) and the standing rule after it, the
        full-checker question, a ruling on the script for closeouts, the wording batch, the five
        pin rows and the rehearsal decision, INT-g12-1's decision, R873(c)'s remainders,
        R866(h)'s items, the held files' backup; the gates table; band; jobs; the recount
        reading; retention; ledger; counterpart files, each written or listed as not written
        with its reason; live; "Session 12aq closed. Next: session 12ar, fresh." Then the 12ar
        expected-values block in the 12aq block's form, from 12aq_close/'s files, the engine
        tree 300d3b6's, the references 12aq-OPEN's gate's, the decision log ending at R884 with
        the wrap ruling at 12ar-OPEN's item 0; and stating, for R883(b): that the open is made
        by sl1_check.py with --close-dir 12aq_close at R1's two pinned hashes, that 12aq_close/
        gains its lane-line file at that item 0, and which five values the open brief supplies.
    2h. The closeout check and commit as the form's 2h (the last line "…ends at R884." once; the
        staged set the plan and 12aq_close/; the hold-out scan with its negative control, over
        sl1_printed_12aq_close.txt and sl1_compare_12aq_close.txt too). Then 2f's lane line
        completed and pasted whole in the report.

ACCEPTANCE GATES: the form's, with: item 0 one commit that passed 1f, its two controls having
  failed as planted; the closeout commit with every element in order or listed as not written
  with its reason; 12aq_close/ holding a file of every kind R3 names but the lane-line file;
  D7's reading byte-equal or stopped; the band as D6 from gates their rulings entered as clean;
  each nightly matched or stopped; D9 run once at the pinned bytes and compared; both commits
  pushed, level, fingerprint IDENTICAL, each with its ledger row; the lane line drafted, pasted,
  not applied.

OUT OF SCOPE: applying the lane line; /wrap; 12ar; any row; any rules file; any tool; adopting
  sl1_check.py for closeouts; the library build; the wording batch; the pin rows; any gate; any
  model call.

CONTRADICTION HANDLING: the form's. A step-0 mismatch, I1 false, a 1a mismatch, a render the
  tool refuses, or a check that fails, crashes or is unproven at 1f (R763(c)) = STOP before the
  item-0 commit. I2 false, a nightly that does not match, D7's stop, 2a's retention count, 2d's
  stop condition, or a reader's lookup that finds nothing = STOP before the closeout commit;
  item 0 stands. E1 to E4 are reported. D9's findings are findings, not stops.

HANDBACK: Stop and report, with D9's comparison in the report: the exit status, the counts,
  every printed line with its class, each difference the script missed and each line nothing
  explains. Do not apply the lane line, do not run /wrap. Await the wrap ruling in this session.
  STOP-12AQ-CLOSE

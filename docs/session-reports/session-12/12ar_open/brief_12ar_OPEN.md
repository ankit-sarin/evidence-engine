CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R885; not in the decision log)
================================================================================

R885, the 12aq wrap ruling, is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as Block 283. The lines between the two marker
lines "===== BEGIN r885.txt =====" and "===== END r885.txt =====", exclusive of those two, are
the byte content of r885.txt. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype it. The architect's independent hash (R684(e)):
  r885.txt: sha256 2a9a71c48f55f9fef23deffe47d1cd9720cdf84fe116b8e216f9d7155a4ef673,
            8834 bytes, 106 lines, one trailing newline.
Inside the ruling, the four marker lines that begin with two spaces and "-----", and the long
lines between each pair, are part of it. The block pasted at the 12aq wrap carried a "CLAUDE
CODE" header, marker lines and a HANDBACK around the ruling; none of those is part of r885.txt.

===== BEGIN r885.txt =====
RULING [evidence-engine 12aq-R885] — wrap ruling: closeout accepted; the band for 12ar
  recorded, 1022–1248 s, as the closeout computed it under R864(a); SL1's script adopted as
  a closeout's check, in the PI's words "Adopt it as the closeout's check.", a standing
  rule; no stop in the closeout; readings; lane line approved on its checks and applied;
  close now
STATUS: PI ruling, 2026-12-20 UTC, session 12aq, on architect recommendation, on the PI's
  words "Adopt it as the closeout's check. Write wrap" and the 12aq-CLOSE final report
  (item 0 f6ab0d4f5a2115224a0d017f0e4959c73ffd830b; closeout
  54f0b002cc7671d7fadfe5187093d080aa837568). Transcribe at item 0 of 12ar-OPEN by
  transcribe_ruling.py, in the block after R884's, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aq-CLOSE final report, quoted; wrapped lines joined): "Session 12aq is
    closed. Item 0 is f6ab0d4 and the closeout is 54f0b00, both pushed and level, with
    ledgers 9dd5714 and 4d3fd99."; "Every blocking check held and every expectation (E1–E4)
    matched."; "exit 0, and the JSON is byte-equal to recount_12ap_close.json"; "inward
    1022–1248 s. E1 holds."; "Exit 1; DIFF 1, EXCUSED 0, READING 8; 10 lines. E4 holds.";
    "The script missed no difference the closeout's steps found, and no line is
    unexplained."; "Lane line, ~/scratch/12aq-close/lane_line_12aq.txt (981957f5…5aa2,
    11,541 B, 10 lines).".
  READ (the architect's clone at origin main 54f0b002cc7671d7fadfe5187093d080aa837568): the
    two commits in a straight chain on e89c761; 12aq_CLOSE/brief_12aq_CLOSE.md and
    12aq_open/r884.txt byte-identical to the architect's copies; the plan's sha256
    749acbe4c7f827452785f5881d476800825b2b1aaa759f0c8216fe9f03e976e4, 28786 lines, last
    line "The decision log in this file ends at R884."; 12aq_close/ holding twenty-six
    files, one of every kind sl1_check.py asks of a close directory but the lane-line file;
    its band_computation.txt reading "rounded inward: 1022–1248 s"; its
    sl1_compare_12aq_close.txt ending "lines printed 10; unexplained 0; differences the
    closeout found that the script did not print: 0; lines nothing explains: 0; exit 1, on
    E4's one DIFF alone, as expected"; sl1_check.py and checklib.py at the hashes R883(c)
    pins; no engine path changed since 300d3b6.
  READ (the PI's message stamped 2026-12-20 17:50 UTC, and the architect's message it
    answers): his words in STATUS; the three options, the recommendation and the clause as
    put, quoted in (c).
  INFERRED — BLOCKING (verified before R885(e) is carried out; false = STOP, nothing
    applied): the lane-line file is the one the closeout drafted, and its text meets (e)'s
    checks. The architect has read its "+" lines as the report prints them and has not read
    the file; it lies in scratch.

R885(a) — The 12aq-CLOSE closeout is accepted as committed: item 0 f6ab0d4 (Block 282; the
  brief file), ledger 9dd5714; the closeout 54f0b00 (the closure and the 12ar
  expected-values block; 12aq_close/'s twenty-six files; the band computation; the recount
  read again, byte-equal, no row moved; SL1's script run beside and compared), ledger
  4d3fd99. E1 to E4 held. CC's departures 3 to 5 are accepted. The count for session 12aq
  stands as R884(e) has it; the closeout added no stop, no pause and no architect's error.
R885(b) — The band for session 12ar is recorded: 1022–1248 s, as the closeout computed it
  under R864(a): ±10% of the mean, 1134.910 s, of the last four standard gates on this host
  state that entered the series with nothing beside them, 1114.82 (R861(b)), 1142.38
  (R863(c)), 1130.74 (R876(a)) and 1151.70 s (R881(b)), rounded inward. This ruling records
  the band and does not choose it.
R885(c) — The script at closeouts: the PI's ruling, in his words "Adopt it as the
  closeout's check.". As put, each on one line:
  ----- BEGIN the three options and the recommendation as put -----
  1. **Adopt it as the closeout's check.** The script replaces the closeout's pre-check and its comparisons against the last close. The brief still orders everything that is written. Closeout briefs get somewhat shorter.
  2. **Do not adopt it for closeouts.** Closeouts stay on the long form and the script is not run.
  3. **Decide after one more side-by-side run**, at the 12ar closeout.
  I recommend 1. *Confidence: moderately high.* It has now run beside two closeouts and missed nothing either time. Only this second run was on the pinned bytes.
  ----- END the three options and the recommendation as put -----
  From this ruling the text between the markers below is a standing rule, as put and
  approved, on one line. It is the eighth clause of the rule R883(b) states; "the pinned
  bytes" are R883(c)'s; with it R883(b)'s clause 6 is met and no longer orders a run
  beside.
  ----- BEGIN clause 8 as approved -----
  **8. Adopted for closeouts, for what it checks.** From the 12ar closeout, a closeout's pre-check and its comparisons against the last close directory are made by `sl1_check.py` at the pinned bytes, run once after item 0. The closeout brief still orders everything that is written: the new close directory's files, the band, the closure and expected-values blocks, and the lane line. Clauses 3, 4 and 5 apply to this run as to an open's.
  ----- END clause 8 as approved -----
  At the item 0 that transcribes this ruling, "A R885(c)" is added to the id list's Tier A
  after "A R883(c)", with a gloss carried in that brief, and STANDING_RULES.md is
  regenerated by the command of record, its check allowing R766(b)'s three kinds of changed
  line and no other. No other standing rule changes.
R885(d) — Readings, and what is carried to 12ar and the plan. Readings: a fourth
  NV_ERR_NO_MEMORY line this boot, at 2026-12-20 07:04:24 UTC in the Sunday sweep's window;
  the 2026-12-20 nightly a line-for-line match at 1327.61 s, the longest on this host
  state, with no load in its window. Carried: 12ar-OPEN by the script (R883(b)); then the
  check library's eight operations (R884(c)) and the standing-rule line after them; the
  full-checker question after about ten item 0s; the wording batch, the first fast package;
  the five pin rows and the one rehearsal decision after them; INT-g12-1's decision, the
  PI's; R873(c)'s remainders; R866(h)'s items; the held files' backup, the dgx-infra lane's
  change or the PI's; the nightlies from 2026-12-21 on against
  12aq_close/expected_nightly_20261218.md while the engine tree is 300d3b6's.
R885(e) — The lane line (~/scratch/12aq-close/lane_line_12aq.txt) is approved as drafted,
  on these checks, each run on the file and printed: its sha256 begins 981957f5 and equals
  the one the closeout recorded; it has ten lines, five that begin "−" and five that begin
  "+"; its five "−" lines equal this lane's five lane lines in ~/claude-config/primer.md,
  found by content as one run (R834(b)); its "+" lines hold each of 54f0b00, R884, "41",
  "P1", "226", 1022–1248, 12ar-OPEN and 6a361bbf; the file is printed whole. Any check
  false = STOP before anything is applied, and report what stands. Otherwise apply it as
  R877(e) applied its own: the five "−" lines replaced by the five "+" lines in primer.md,
  applied from the file; primer.md committed with any uncommitted hook row, the staged
  names printed first (R846(b)); push; level. The line was drafted before (c) and says the
  script is not yet adopted for closeouts and carries a ruling on it; it is applied as
  drafted, and (c) governs. The clock is read by date -u first; inside the day's window
  (R812(a)), hold and say so.
R885(f) — 12ar-OPEN checks claude-config at the commit the wrap leaves, level and clean as
  R862(a) reads "clean", the lane lines found by content. Its item 0 writes this ruling as
  the next block (Block 283), makes (c)'s change to the rules files, and copies the applied
  lane-line file into 12aq_close/ with r885.txt beside it. It is made by sl1_check.py at
  the pinned bytes with --close-dir 12aq_close (R883(b)), against "Expected values at
  session-12ar open", its band line read with (b); its brief is written in full for its own
  steps (R883(e)).
R885(g) — Session 12aq closes now. After R885(e) has landed, run /wrap; this ruling
  authorizes /wrap's own commits and pushes and nothing else. The project primer and the
  global primer record the session as the lane line states it, and the project primer's
  12aq section adds one sentence: by R885(c) the script is also a closeout's check from the
  12ar closeout. Lane status: closed clean; next, 12ar-OPEN. Report the lane-line checks,
  the lane-line commit's full hash and its parent's, the lane-line file's sha256 and bytes,
  the wrap's verdict, and the archive command to be run after /exit.
===== END r885.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ar-OPEN] — session 12ar open, the first made by SL1's script
  (R883(b)): a short pre-check; item 0 (R885 as Block 283; "A R885(c)" into the standing-rules
  list with its gloss; STANDING_RULES.md regenerated; r885.txt and the 12aq lane-line copy into
  12aq_close/; this brief committed as pasted); sl1_check.py once at the pinned bytes; the gate
  as a unit against 1022–1248 s; the evidence in a commit of its own. STOP for the architect.
PURPOSE: Open refactor session 12ar on origin main and leave a verified base for the check
  library's tools brief (R884(c)). Mixed: two docs commits, git, one standard pytest gate. No
  engine, test, script, spec, codebook or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session: session 12aq was wrapped and archived, and no step rests on session
  memory. If this block as pasted does not end with the line STOP-12AR-OPEN, it arrived cut
  off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ar_open, launched by
  docs/session-reports/tools/launch_gate.sh at step 3, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 283 appended by the tool; nothing else);
  docs/plan/standing_rules_ids.txt (one line added); docs/plan/standing_rules_glosses.json (one
  key added); docs/plan/STANDING_RULES.md (regenerated by the command of record);
  12aq_close/ (two new files, r885.txt and lane_line_12aq_r885.txt; no file already there is
  changed); a new directory 12ar_open/ (at item 0 brief_12ar_OPEN.md; at step 4
  gate_12ar_open/, gate_launcher_stdout.txt, hold_snapshot.txt, sl1_printed_12ar_open.txt and
  sl1_explained_12ar_open.txt, each unless step 4 holds it out); ~/scratch/12ar-open/ (new);
  the claude-config ledger (one commit per evidence-engine commit); git push on both; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every line the plan holds at HEAD (none is
  edited or removed; no dated line is added); every file already in 12aq_close/ and every
  earlier close or open directory; every file under docs/session-reports/tools/ (run, never
  edited, not one byte); 12aa_SETUP/rules_glosses.json and CLAUDE.md; every line of the three
  rules files other than those step 1 names; ~/scratch/12aq-close/ (read and copied from,
  never edited); every clone under ~/scratch (not entered, and no git command run inside one);
  every other entry of ~/scratch (nothing deleted, moved or cleaned); the thirteen held files
  of 12aq_close/held_files_close.txt and the files listed beside them (hashed where they lie
  by the script; not opened, not copied, not quoted, not committed, by any step or check of
  this brief); every home folder of another lane (not read, and not named in any file this
  open commits); the health job, its script and its schedule; ollama.service (read only; no
  restart, no pull, no model call). Both provider key names are set in the session's shell: no
  value is read, and the gate's unit is given no variable but the one its launcher passes.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/, and
  a tool is named by its file name under docs/session-reports/tools/. ~/scratch names are
  written whole. Every repository script is run with .venv/bin/python (R656(d)).

FORM (R883(e), R784(g)(iv)): this brief is written in full for its own steps and names no
  earlier open brief as its form; none is re-read (R883(b), clause 1). Each deliverable's form
  is named where its step names it, by the path of a committed file. Where this brief
  disagrees with a tool or the record, the tool and the record govern and the difference is a
  finding. Read from the rules file before step 0, whole: R883(b), R883(c), R869(c), R864(a),
  R812(a), R805(f), R766(b), R834(b), R663(b) and R654(d). Read the plan in R751(c)'s scope,
  the "Expected values at session-12ar open" block whole (0c).

TIMING: valid from issue. The issue time is the PI's message stamp, Sunday 2026-12-20 11:19
  America/Los_Angeles (UTC-08:00), which is 19:19 UTC on Sunday 2026-12-20; it is that stamp
  and not a reading of the box's clock. Valid outside the day's window (R812(a)). If the clock
  at step 0 is inside a day's window, or within 30 minutes before one opens, STOP at once,
  write nothing and say so. The gate must exit before the next opening of a day's window: if
  step 3 cannot launch by 30 minutes before that opening, its hold included, STOP before step
  3 and report; item 0 and step 2 stand. Within 15 minutes of an opening no commit is made:
  hold with the work on disk and resume after 10:35 UTC. Every date, weekday and opening is
  read from date -u, never from this paragraph. The block's transcribed date is the item-0
  commit's UTC date, read by date -u straight before the render; if the commit would land on
  another UTC date, the metadata is rewritten and the block rendered again before the append.
  Its made date is the ruling's own, 2026-12-20.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12aq-CLOSE final report, as R885 quotes it in Section 1): the closeout is
    54f0b00, its parent item 0 f6ab0d4; their ledger commits in claude-config, 4d3fd99 and
    9dd5714; the band 1022–1248 s; the lane-line file ~/scratch/12aq-close/lane_line_12aq.txt
    (981957f5…5aa2, 11,541 B, 10 lines).
  READ (the architect's clone of origin at 54f0b002cc7671d7fadfe5187093d080aa837568, made
    after the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. HEAD 54f0b002cc7671d7fadfe5187093d080aa837568, its parent
        f6ab0d4f5a2115224a0d017f0e4959c73ffd830b. The plan: sha256
        749acbe4c7f827452785f5881d476800825b2b1aaa759f0c8216fe9f03e976e4, 4620613 bytes, 28786
        lines, last line "The decision log in this file ends at R884.", last block 282.
    R2. The rules files at HEAD: docs/plan/STANDING_RULES.md
        bedf999717c875ee5bd0aa3a224e67b8f8f4f9f54e2d406697747e35e2f3a4a0, its Selection line
        "- Selection: the id list: Tier A 98, Tier B 8, 106 of 2178 clauses in the log.";
        docs/plan/standing_rules_ids.txt
        2cd87752188c228be3603cdf0f1fd4d027f330afbc9135e43aeb66cceb885fbb, in which "A R883(c)"
        is the last line of Tier A, a blank line after it; docs/plan/standing_rules_glosses.json
        9c5ea8a50ce4bb25bf2932b0f5ea3aa80952ccb6e7c2ebb7f272b6bef158320a, 55 keys, the last
        "R883(c)".
    R3. The tools at HEAD: sl1_check.py
        6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162 and checklib.py
        2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1, the two hashes
        R883(c) pins; extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2; transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151; launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327.
    R4. 12aq_close/ holds twenty-six files, no lane_line_*.txt and no r885.txt. Its
        band_computation.txt holds "rounded inward: 1022–1248 s". Its
        diff_engine_since_9a66262.txt is two lines: the header, "# git diff --stat 9a66262 HEAD
        -- engine tests scripts analysis review_specs, at 2026-12-20T17:37:27Z, HEAD
        f6ab0d4f5a2115224a0d017f0e4959c73ffd830b", and the line "(empty)". Its gate references:
        collected_ids_12aq_close.txt
        1f10acf2763dfa670005da5a4355591d79d33c1b8fe6820ec0deba3e0255ad50 and
        durations_12aq_open.txt
        d2a3b9d117245c27b20290637cccd0c48f5d867b72ec4b5394830dd800f66c2d.
    R5. sl1_check.py's reader of the diff files (c_diffs) compares the lines after the header,
        blank ones dropped, with the lines git diff --stat prints now. For
        diff_engine_since_9a66262.txt that is the one line "(empty)" against no line at all.
        The architect ran the script's checks values, plan, rules_files, regeneration, diffs
        and codebook_spec on a copy of the tree after a dry run of item 0, and it printed one
        line for them and nothing else, the line between the markers without the eight
        leading spaces:
        ----- BEGIN the predicted DIFF line -----
        DIFF diffs | expected git diff --stat 9a66262 HEAD (paths, counts, summary; graph bars aside) ['(empty)'] | source 12aq_close/diff_engine_since_9a66262.txt | found []
        ----- END the predicted DIFF line -----
        The fault is the reference file's form against its reader, not the engine tree. The
        script is not edited and no exception is given (R883(b), clauses 4 and 5): the line is
        predicted here (P1) and proved beside at 2c.
    R6. The architect's dry run of item 0 on a copy of the tree, the date a stand-in and the
        lane-line copy and the brief file stand-ins: the append printed "appended Block 283
        (R885): +117" and --check-plan "Block 283 (R885): byte-identical True; generated 15659
        B, plan 15659 B"; the plan then has 28903 lines and 4636272 bytes and ends "The
        decision log in this file ends at R885."; the id list is then
        7541f6655949c83ef89a0972873df590b079f511c66f9a57d64dedf010988320; the tool printed
        "wrote docs/plan/STANDING_RULES.md: 107 clauses of 2190"; the Selection line read "-
        Selection: the id list: Tier A 99, Tier B 8, 107 of 2190 clauses in the log."; the
        regenerated file gained "## R885(c)" directly after R883(c)'s section and no other
        heading; its other differing lines were the three header lines and eight "Named by"
        lines that only append ids; git diff --numstat read 117 and 0 for the plan, 41 and 11
        for the rules file, 1 and 0 for the id list, 2 and 1 for the glosses file. Readings;
        the box's figures govern.
    R7. The plan's "Expected values at session-12ar open" block, its gate bullets: "**3,828
        passed / 1 xfailed / 17 deselected**, collected **3,846**, selected **3,829**"; the
        gate log of record, 12aq_open/gate_12aq_open/gate.log, "collected 3846 items / 17
        deselected / 3829 selected"; 12aq_open/gate_12aq_open/ holds nineteen files.
  INFERRED — BLOCKING (verify before the next step; false = STOP):
    I1. The base (0b to 0e): HEAD and parent R1's, each proved by git cat-file -e (R783(d));
        the tree clean, level with origin after a fetch, one worktree; the engine paths
        unchanged since 300d3b65389cb2666f1e79bef74252ee060ac809; the plan, the rules files and
        the tools at R1's, R2's and R3's values; 12aq_close/ as R4 has it.
    I2. claude-config (0f): level with its origin after a fetch; clean, where "clean" means
        clean but for other lanes' pending ledger rows (an uncommitted change to
        PROJECT_LEDGER.md that only adds rows); the short hash 4d3fd99, which R885 quotes as
        the closeout's ledger commit, names one commit and it is an ancestor of HEAD; every
        commit after it up to HEAD removes no ledger row of this lane and leaves this lane's
        lane lines as 0g finds them (R663(b) read with R834(b)), each listed with its hash,
        its files, its lane and its class. No git add of a directory there, at any step.
    I3. The lane-line file (0g) is the one R885(e) approved and the wrap applied: its sha256
        begins 981957f5 and ends 5aa2; it has ten lines, five beginning with the ASCII hyphen
        and five with "+"; its five "+" lines, each without that first character, are one
        contiguous run in ~/claude-config/primer.md, in order, byte-equal, present once; the
        run of its five hyphen lines is not there.
    I4. No survivor of this lane (0h): no process of this user, outside this session's own
        process tree, whose arguments name the repository's path or run_gate.sh, no pytest
        with its working directory in the repository, and no other claude process whose
        working directory is the repository; no gate-* transient user unit loaded. One found =
        STOP, reported with its pid, state and start time, not signalled and not killed.
    I5. The fingerprint of record compares IDENTICAL (0i), by the command
        12aq_close/fingerprint_close.txt records, against the record that file names.
    I6. The command of record, run at HEAD before any edit into a file under
        ~/scratch/12ar-open/ (0j), exits 0, and its output differs from HEAD's
        STANDING_RULES.md only in the Plan blob and Selection header lines and in "Named by"
        lines that only append ids. Any other differing line = STOP before the first edit,
        the lines quoted.
    I7. After 1d and 1e the rules file differs from HEAD's only as R885(c) allows: R766(b)'s
        three kinds, checked at 1g. Any other changed line = STOP, nothing committed.
    I8. The scratch clone the plan's block names in its Scratch bullet,
        ~/scratch/12aq-close/recount_clone, is present (the script's clones check tests its
        .git from outside).
  INFERRED — expectation (report a mismatch, continue):
    E1. Carried from the 12aq wrap's report through the unified plan, not set beside a line
        the architect read: claude-config's HEAD is
        e56ad879591aad98231526e9a090c35ae186504c, the lane-line commit, its parent
        4d3fd992fa8b35fc63362d605943c266ef8ebeec; the lane-line file's sha256 is
        981957f5a88b318990838b1a73039aaa3a81fdbb06a8a05c027a4a74feaa5aa2, 11541 bytes; the CC
        session 8c083263-801f-47d3-954e-d27239e24fa0 has no live process. A later HEAD in
        claude-config is settled by I2, not by this item.
    E2. R6's figures, each printed beside the box's.
    E3. 0j's differing lines are the Plan blob line, the Selection line ("106 of 2183") and
        four "Named by" lines, as the script printed them beside the 12aq closeout
        (12aq_close/sl1_printed_12aq_close.txt).
    E4. The script prints P1 and exits 1 on it alone (step 2). What stops is 2c's list, not
        this item.
    E5. The gate's wall time is inside 1022–1248 s, and no phase is slower than its reference
        by more than 10 s. What stops is 3c's list, not this item.

CONTRACT (steps, in order; evidence under ~/scratch/12ar-open/):

  STEP 0 — Pre-check (read-only but for the two fetches and the new scratch directory).
    0a. date -u; pwd and the branch; say that this is a fresh session. The clock against
        TIMING.
    0b. evidence-engine: git fetch; I1's repository items.
    0c. The plan: sha256, bytes, lines, last line, last block; no line begins "**Block 283.".
        Read the "Expected values at session-12ar open" block whole and report any line of it
        that this brief contradicts or does not carry; such a line is a finding, and a stop
        only where a blocking item rests on it.
    0d. The three rules files (R2) and the six tools (R3), each by sha256.
    0e. 12aq_close/'s listing against R4; 12ar_open/ and ~/scratch/12ar-open/ absent, the
        second then made.
    0f. claude-config: git fetch; I2; E1's first sentence beside the box's values.
    0g. The lane-line file: sha256, bytes and lines printed; I3, each test's result printed.
        The file is printed whole.
    0h. I4, by the process table, systemctl --user and tmux ls; E1's session id searched for
        in the process table's arguments.
    0i. I5.
    0j. I6; E3.
    A mismatch in a blocking item = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12aq_close/r885.txt from Section 1, one write, hashed straight after (R738(b)) against
        Section 1's hash. A mismatch = STOP; the file is not edited to reach a match (R739(b)).
    1b. 12aq_close/lane_line_12aq_r885.txt, a byte copy of
        ~/scratch/12aq-close/lane_line_12aq.txt (the name's form is
        12ap_close/lane_line_12ap_r877.txt's); both hashed after the copy, equal.
    1c. ~/scratch/12ar-open/block283.json, in the keys transcribe_ruling.py's docstring names:
        tag R885; transcribed = the commit's UTC date (TIMING); item "item 0 of the 12ar-OPEN
        brief"; made_by PI; made_date 2026-12-20; session 12aq; sentence form model, followed
        "12ar-OPEN brief"; prev_ends R884; and the three values between the markers, each the
        text between its markers without the eight leading spaces, on one line:
        ----- BEGIN 283 beside -----
        the id and gloss, the regenerated rules file, the lane-line copy and the brief file it orders
        ----- END 283 beside -----
        ----- BEGIN 283 report -----
        the PI's words "Adopt it as the closeout's check. Write wrap" and the 12aq-CLOSE final report (item 0 `f6ab0d4f5a2115224a0d017f0e4959c73ffd830b`; closeout `54f0b002cc7671d7fadfe5187093d080aa837568`)
        ----- END 283 report -----
        ----- BEGIN 283 report_short -----
        the PI's words "Adopt it as the closeout's check. Write wrap" and the 12aq-CLOSE final report (item 0 f6ab0d4; closeout 54f0b00)
        ----- END 283 report_short -----
        Render the block to stdout and read its header as one sentence; then --append, then
        --check-plan. A refusal = STOP, nothing committed, the plan as it then stands reported.
        What the append prints is quoted beside R6's.
    1d. The id list: the one line "A R885(c)" put in directly after the line "A R883(c)",
        found by its content; its diff printed whole. The glosses file: one key, "R885(c)",
        added after the last, written as the file writes its other entries, its value the
        text between the markers without the eight leading spaces, on one line:
        ----- BEGIN the gloss of R885(c) -----
        SL1's script is adopted for closeouts from the 12ar closeout, as the eighth clause of the rule R883(b) states: a closeout's pre-check and its comparisons against the last close directory are made by sl1_check.py at the bytes R883(c) pins, run once after item 0; the closeout brief still orders everything that is written (the new close directory's files, the band, the closure and expected-values blocks, the lane line); clauses 3, 4 and 5 of R883(b) apply to that run as to an open's; R883(b)'s clause 6 is met and no longer orders a run beside.
        ----- END the gloss of R885(c) -----
    1e. STANDING_RULES.md regenerated by the command of record (the one 0j ran, its --out the
        file itself), after 1c and 1d, when the plan and the id list have the bytes this
        commit will carry; the tool's printed line quoted; run again if either changes. A
        refusal or a nonzero exit = STOP, nothing committed.
    1f. 12ar_open/brief_12ar_OPEN.md from this whole pasted block, "CLAUDE CODE" through the
        STOP-12AR-OPEN line, one trailing newline, written once; sha256, bytes and lines
        straight after, reported; not edited after (R784(g)(v)).
    1g. The item-0 check, written new for this brief from what this item 0 adds and removes,
        and not by replacement from an earlier check. Task terms: no filter over the lines of
        a diff's text (if it must read a diff's lines it reads them through checklib.py's
        read_diff and nothing else); bytes, git's own name-status and numstat output, and blob
        ids; a value computed, not read out of another file's line by a pattern; per-commit
        values from its arguments or the files it checks (R742(b)); it opens no held file.
        Item 0 appends one block to the plan, adds one line to the id list and one key to the
        glosses file, regenerates the rules file, and adds three files; it removes nothing.
        (i) git diff --cached --name-status lists exactly seven paths: as M the plan,
            docs/plan/STANDING_RULES.md, docs/plan/standing_rules_ids.txt and
            docs/plan/standing_rules_glosses.json; as A 12aq_close/r885.txt,
            12aq_close/lane_line_12aq_r885.txt and 12ar_open/brief_12ar_OPEN.md. git status
            --porcelain shows those seven and nothing else, tracked or untracked; files git
            ignores are not examined, and the check says so.
        (ii) HEAD's plan is, byte for byte, the start of the staged plan. In the bytes after
            that start one line begins "**Block ", for 283 and R885; no line begins "*Dated "
            and none is a six-cell "| INT-" row. The staged plan's last line is "The decision
            log in this file ends at R885.". --check-plan prints "byte-identical True" and
            exits 0. The numstat for the plan is read into the evidence.
        (iii) r885.txt has Section 1's sha256; the lane-line copy has the sha256 of its
            scratch source as the check hashes it; the brief file has 1f's.
        (iv) the id list's lines are HEAD's lines with the one new line directly after "A
            R883(c)", all of them and in order.
        (v) the glosses file, parsed, is HEAD's parsed with the one key added last, its value
            equal to 1d's text; every earlier key and value is HEAD's, in HEAD's order.
        (vi) the rules file: its "## " headings are HEAD's, in HEAD's order, with "## R885(c)"
            directly after "## R883(c)" and no other new one. With that one section taken out
            (from its heading to the line before the next line that begins "## " or "# "), it
            has as many lines as HEAD's file, and every pair of lines that differ, taken in
            order, is a header line (the Plan blob, Id list or Selection line) or a "Named by"
            line of which the new one only appends ids to the old, "Named by: none." counting
            as an empty list. The Plan blob line carries the sha256 of the staged plan and the
            Id list line that of the staged id list, each computed. Within R885(c)'s section
            the one line between the markers of "clause 8 as approved" is byte-equal to the
            same line of r885.txt. Each differing pair is written with its kind to an evidence
            file.
        (vii) every file of docs/session-reports/tools/, 12aa_SETUP/rules_glosses.json and
            every file 12aq_close/ holds at HEAD have HEAD's blob ids.
        (viii) three negative controls, on copies under ~/scratch/12ar-open/ and never on the
            repository: (ii)'s start test given HEAD's plan with one byte changed reports
            false; (i)'s set test given an eighth path reports false; (vi)'s "Named by" test
            given a pair whose new line lacks an id of the old reports false. One that does
            not fail = UNPROVEN = STOP.
    1h. <check> && <commit>, one line (R720(c)), after one dry run; the message built from the
        staged set, modelled on 9713322ba90528aa243c48a94ed97a9c00a08af5's (an id, its gloss
        and the regenerated rules file) and 9275dc7cf341a1de76f772905c6b852e2a7c5aff's (a wrap
        ruling with its lane-line copy). Push; level. Then the ledger row the hook wrote, in
        ~/claude-config: the staged names printed first, PROJECT_LEDGER.md alone staged, the
        message with its subject and trailers (R680(b)), other lanes' pending rows it carries
        counted and named (R654(d)); push; level. A failure or a crash of the check = STOP,
        nothing committed (R705(d), R763(c)); the tracked files are left as they stand on disk
        and reported.

  STEP 2 — The script, once (R883(b), R883(c)).
    2a. git fetch in both repositories. sl1_check.py and checklib.py hashed against R3's two
        pinned values straight before the run; a mismatch = STOP.
    2b. ~/scratch/12ar-open/sl1_values_12ar_open.json, in sl1_values_template.json's keys:
        expected_head the 1h commit's full hash; expected_parent
        54f0b002cc7671d7fadfe5187093d080aa837568; ruling path
        docs/session-reports/session-12/12aq_close/r885.txt with Section 1's sha256; block
        number 283 with block283.json's object as 1c composed it; band low 1022, high 1248,
        source "R885(b)"; exceptions an empty list; no paths key. Quote the file.
    2c. The run, from the repository root, as the script's usage line has it: --repo the
        repository, --close-dir docs/session-reports/session-12/12aq_close, --values 2b's
        file, --record ~/scratch/12ar-open/sl1_record_12ar_open.txt, no --only and no
        --nightly-ref; stdout by redirect to ~/scratch/12ar-open/sl1_printed_12ar_open.txt;
        the exit status recorded. It is run once and not edited. Predicted, each to be
        measured:
        P1. The one DIFF line of R5, in the check diffs. Proved beside, by this step and not
            by the script: git diff --stat 9a66262b3f3d057789c2560583fead87a2f3bdfd HEAD --
            engine tests scripts analysis review_specs prints zero bytes, and git diff --quiet
            300d3b65389cb2666f1e79bef74252ee060ac809 HEAD on the same five paths exits 0. If
            either does not hold = STOP. If the script does not print P1, that is E4's
            mismatch, reported, and the run continues.
        P2. READING lines in claude_config, one for each commit after the closeout's ledger
            commit that changes primer.md outside this lane's lane lines or changes another
            file: each is another lane's committed change, classed at 0f under I2, or
            classed here by I2's test if it landed after 0f.
        P3. One READING line in temp_root (R647(c)): the temp root is recorded, never
            matched.
        P4. A READING line in host for the count of NV_ERR_NO_MEMORY lines this boot, only if
            it has moved from the 4 that 12aq_close/host_state_close.txt records.
        P5. A READING line in ollama naming models resident at the read, another lane's.
        P6. The SUMMARY line.
        Every line the script prints is classed in
        ~/scratch/12ar-open/sl1_explained_12ar_open.txt, in the form of section (1) of
        12aq_close/sl1_compare_12aq_close.txt: the line, then what explains it. Its header
        names the two hashes as hashed at 2a, the command as run, the exit status and the
        counts of DIFF, EXCUSED and READING lines.
        STOP before the gate on any of these: a DIFF line other than P1; an EXCUSED line; a
        READING line of a kind P2 to P5 do not name (a changed boot id, a changed Ollama
        service start or MainPID, and a missing lane model are of that kind); a REFUSED line;
        exit status 2 or 3; exit status 1 with no DIFF line. Item 0 stands and is reported.
    2d. From the record, into the report and into no committed file: the nightly and health
        sections' lines (the dates read after 2026-12-20, each one's reference directory and
        the HEAD it ran on, or "none after 2026-12-20"), the fingerprint line, the leftovers
        section, and the claude_config section's class of each commit. The record and the
        values file stay in scratch.

  STEP 3 — The gate, as the plan's block states it (R7), a standard gate on an engine tree
    equal to 300d3b6's.
    3a. The hold (R805(f)): the snapshot written to ~/scratch/12ar-open/hold_snapshot.txt in
        the form of 12aq_open/hold_snapshot.txt, its last line saying whether the hold was
        needed. The clock against TIMING's launch bound.
    3b. launch_gate.sh from the repository root: evidence_dir
        ~/scratch/12ar-open/gate_12ar_open/, session_name 12ar_open (its home is the
        transient user unit gate-12ar_open, no memory cap; never a CC background task),
        ref_ids docs/session-reports/session-12/12aq_close/collected_ids_12aq_close.txt,
        ref_durations docs/session-reports/session-12/12aq_close/durations_12aq_open.txt, no
        selection. What the launcher prints goes by redirect to
        ~/scratch/12ar-open/gate_launcher_stdout.txt and is reported at launch: the launch
        line, the unit's status and the Linger line. One wait on gate_rc.txt, one waiting
        process, its pid reported (R702(b), R704(e)).
    3c. After the exit: the unit's start line in the user journal (required; a stop line is
        reported if one appears); the Ollama journal between the launch and the exit, a load
        or a generate there = STOP and a read-only request a reading (R696(b)); the temp
        root's listing as run_gate.sh wrote it (R660(c)); the nineteen files present by name
        against 12aq_open/gate_12aq_open/'s, the durations file's name apart. Required: R7's
        collection line and counts, exit code 0, and ids 0 / 0 against the reference
        (R655(b)). To be measured against E5: the wall time against 1022–1248 s, and outside
        it reported with the concurrent jobs named and the number of tests selected, not
        adapted to and not re-run (R864(a)); durations against the reference, any phase
        slower by more than 10 s named.
        For R864(a)'s three tests the report states, from the hold snapshot, the two host
        snapshots and the temp root's listing: whether a full suite of another lane or an
        encode ran between launch and exit; how long other lanes' other test runs lasted,
        together; whether the launch was made at the bound of a hold. How the gate enters the
        series is the next ruling's to state.
        STOP before step 4 on: any red (the tree is unchanged, so R746(c)'s census miss
        cannot apply); a count or an id that differs from R7's and the reference's; a model
        load in the window; a unit that fails or is killed; no gate_rc.txt at the wait's
        bound; a launcher fault, reported as the launcher's. The unit's status and journal
        are reported.

  STEP 4 — The evidence commit (R731(c); one evidence-engine commit, one ledger commit).
    4a. The hold-out read, task-only, over every file this step would stage, before any copy.
        A file that names a path under a home folder or worktree of another lane which no
        file tracked at HEAD holds as a fixed string is held out: it stays in
        ~/scratch/12ar-open/ unedited, is not staged, and is reported by name with its
        sha256, bytes and lines and nothing of its content. "Another lane's" means a project
        lane other than this one: its project directory, a worktree of it, or a scratch or
        data directory of its own. ~/logs is the host's shared log directory and
        ~/claude-config is shared by the lanes; neither is another lane's place. A path this
        definition does not class is not guessed at: its file is held out and the count of
        such paths, not their text, is reported. Negative control: the same read over a file
        this step writes under ~/scratch/12ar-open/, holding one invented path of an invented
        lane that no tracked file holds, must find it; if it finds none the read is UNPROVEN =
        STOP before the commit. The control file is not committed. No held file is opened.
    4b. cp, each file unless 4a holds it out: the gate's nineteen files into
        12ar_open/gate_12ar_open/; gate_launcher_stdout.txt, hold_snapshot.txt,
        sl1_printed_12ar_open.txt and sl1_explained_12ar_open.txt into 12ar_open/. Every
        sha256 equal after; scratch untouched.
    4c. The step-4 check, on 1g's task terms: the staged set is exactly 4b's files less the
        held-out ones, every one as A; nothing else is modified or untracked; no staged path
        is the script's record, its values file, block283.json, the item-0 check or its
        evidence, or 4a's control file; its numstat read into the evidence (R772(c)); one
        negative control, the set test given one path more reports false. <check> && <commit>,
        one line, after one dry run; docs(session-reports) scope (R751(e)); the message from
        the staged set. Push; level. The fingerprint compared once more after the push,
        IDENTICAL. The ledger row as at 1h.

ACCEPTANCE GATES (each step's stated values are its gate; in summary):
  G1. Step 0: I1 to I6 and I8 held, every full hash proved; E1 and E3 printed beside the box's
      values.
  G2. Step 1: one commit that passed 1g in one chain, its three controls having failed as
      planted; r885.txt at the architect's hash; I7 held; pushed, level; the ledger row.
  G3. Step 2: the script run once at the pinned bytes; every printed line classed; no stop
      condition of 2c met; P1 proved beside.
  G4. Step 3: the gate green at R7's counts, ids 0 / 0, no load in its window, inside the band
      or reported outside it; the hold reported as taken or not needed; R864(a)'s three facts
      stated.
  G5. Step 4: 4a's control found its path; every copy sha256-equal to its source; each
      held-out file reported and not staged; pushed, level, fingerprint IDENTICAL; the ledger
      row.

OUT OF SCOPE: the check library's eight operations (R884(c)) and every later brief; any ruling
  on a finding of this open; any edit to sl1_check.py, checklib.py, their controls or any
  other tool, the "(empty)" line of R5 included; a second run of the script; an exception in
  the values file; session_open_check.py, the recount and the row count (R883(b), clauses 1
  and 7); job-read files written into 12aq_close/; any dated line or other plan line; any unit
  or row moved; any change to the band; any other id or gloss, and any edit to a clause
  already in the rules file; the held files' backup or publication; deleting, moving or
  cleaning anything under ~/scratch or the pytest temp root; killing or cleaning any process,
  unit, tmux session or worktree; any file of another lane; either primer; any model call or
  Ollama restart; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ar-open/ is the one place a
  helper may write to or delete from (R658(c)). A check that fails or crashes is a stop, its
  own fault included, and a corrected check runs only under a ruling (R705(d), R763(c)). A
  count arrived at by eye is said to be so; a computed one is quoted from its output. A proof
  that files are unchanged never uses git status on a path git ignores. 2c's stop list, 4a's
  definition and 1g's task terms are this open's only.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, where
  things stand. Then (0) the pre-check: 0a's clock; I1 to I6 and I8 each as held or not; the
  claude-config chain from 4d3fd99 with each commit's hash, files, lane and class, and git
  status --porcelain there whole; E1's values beside the box's; I3's tests; 0h's findings;
  0c's lines of the plan's block this brief contradicts or does not carry; 0j's differing
  lines by kind. (1) item 0: the rendered header; the sha256, bytes and lines of r885.txt,
  the lane-line copy and the brief file; what the append and --check-plan printed; the id
  list's diff; the gloss as written; the tool's printed line and the Selection line before
  and after; R6's figures each beside the box's; the check's text, both its outputs, its
  count of differing pairs by kind and its three controls' lines; the new sha256, bytes and
  lines of the plan and of the three rules files; the commit, its staged names, its ledger
  commit. (2) the script: the two hashes; the values file; the command as run; the exit
  status; the counts of DIFF, EXCUSED and READING lines; every printed line with what
  explains it; P1's two proofs; 2d's lines. (3) the gate: what the launcher printed; the
  journal start line; the hold; the collection and summary lines, the wall time beside the
  band, ids, durations; the journal window; R864(a)'s three facts. (4) the evidence commit:
  4a's control line, the count of files read, each held-out file by name with its sha256,
  bytes and lines; the staged set; the commit and its ledger commit; the last fingerprint
  line. Then findings and CC's own departures, numbered, each with its quoted line, anything
  in R1 to R7 or E1 to E5 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: a blocking item that reads false = STOP before the next step: I1 to
  I6 or I8 before item 0; a 1a mismatch, a refused render, append or regeneration, I7 false,
  or a check that fails, crashes or has an unproven control before the item-0 commit; 2a's
  hash mismatch before the run; a stop condition of 2c or P1's proof failing before the gate;
  the clock at the launch bound before step 3; a stop condition of 3c or 4a's control finding
  nothing before the evidence commit. An expectation mismatch (E1 to E5), a file held out at
  4a, and a pre-existing finding outside these steps are reported and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the check library's brief or any other. Await the
  next brief or ruling in this session.
  STOP-12AR-OPEN

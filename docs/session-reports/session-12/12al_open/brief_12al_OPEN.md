CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R841, PI ruling 2026-11-30 UTC; not on disk)
================================================================================

R841 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 239). The lines between the two marker lines, exclusive of the markers, are the
byte content of r841.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r841.txt: sha256 fb9fb3d7e414c70fe34152f025c9e1468c962e4a9e620261d6a214e573ebcecf,
            9589 bytes, 118 lines, one trailing newline.

===== BEGIN r841.txt =====
RULING [evidence-engine 12ak-R841] — wrap ruling: closeout accepted; the PI's words on the band:
  the clean gate alone, 900–1099 s, for 12al only, R677(f) set aside once; three stops, no
  pause, eight architect's errors; readings on the closeout's findings; no standing rule;
  lane line approved on one condition and applied; close now
STATUS: PI ruling, 2026-11-30 UTC, session 12ak, on architect recommendation, on the PI's
  words "The clean gate alone, 900–1099 s, for 12al only and approve for lane" and the
  12ak-CLOSE closeout report (item 0 7265c08d6f920186df69a1318a519987c5a232a6; closeout
  820b451bb6687f9574817a0ad0d4866729c4fb68). Transcribe as item 0 of 12al-OPEN by
  transcribe_ruling.py, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the closeout report, quoted; wrapped lines joined): "r840.txt 5797497f…9d6b
    (5,716 B, 74 lines), at your hash."; "Brief file
    6694d8708a1e00ee728f3459ef81e1f5cd697bc022cecad87fc2c76e2fafbab6, 37,287 B, 504 lines.";
    "INT-j12-19 is CLOSED on 911be78, and the dated units line is written at :944."; "The
    check passed 24 of 24, dry and in the chain. Plan +88 / −1."; "Ledger
    9ddcf003540b54604fe6903e654027adbd728fc9, no foreign rows."; "24 files, +7,406 / −0.
    Pushed, 0 0, with the fingerprint IDENTICAL before and after. Ledger
    15a09f9c4190121ddbd93331e43bfb13fb8ec210, no foreign rows; this lane's rows are now
    715."; "Plan: a5def4b9287beaa9b83eda21938d93faaa4599dd00afe32f8600dc61bcf02a82,
    3,753,034 B, 22,888 lines, ends R840."; "291 rows (95 / 59 / 137, 0), 39 / 37,
    expected_holds true; R510 215 → 217, in 2, out 0"; "23 MATCH / 0 MISMATCH; the reader
    takes 23 lines of three tokens and no other"; "9 of 9 found"; "mean 1092.663 s; x0.9
    983.397; x1.1 1201.930"; "the same computation on the one gate with nothing beside it,
    999.15: … inward 900–1099 s"; "2026-11-28 972.05 s; 2026-11-29 971.75 s"; the lane line
    "804034f7a4b359b6e9b2db3916c2d0d41b4b36affe4a2f9f3a36e4d6b23f65ec, 8,404 B, 10 lines.
    Its five "−" lines were taken from primer.md by content, at 43–47."
  READ (CC's): the four choices of section (3) and findings 1–8.
  READ (the architect's clone at origin main 820b451): the two hashes in STATUS in a
    straight chain on 86df087; 12ak_CLOSE/brief_12ak_CLOSE.md and 12ak_open/r840.txt equal
    to the architect's copies by cmp; the plan's sha256
    a5def4b9287beaa9b83eda21938d93faaa4599dd00afe32f8600dc61bcf02a82, 22888 lines, last line
    "The decision log in this file ends at R840."; twenty-two files in 12ak_close/;
    band_computation.txt's "mean 1092.663 s; x0.9 983.397; x1.1 1201.930", "rounded
    inward: 984–1201 s" and "inward 900–1099 s"; "Expected values at session-12al open"
    at plan :6423, its items read in part; git diff --stat 86df087 HEAD on engine tests
    scripts analysis review_specs, empty.
  INFERRED — BLOCKING (verified before R841(f) is carried out; false = STOP, nothing
    applied): the lane-line file's fifth "+" line, read from the file, is the line the
    report quotes, word for word.

R841(a) — The 12ak-CLOSE closeout is accepted as committed: item 0 7265c08 (Block 238; r840.txt
  and the brief file equal to the architect's copies; INT-j12-19 CLOSED on 911be78; the
  dated units line; the rules files untouched), the closeout 820b451 (the closure and the
  12al expected-values block; 12ak_close/'s files; the new recount script at 291 with 39 /
  37; the retention file and the expected-nightly file each read by its reader; the held
  files listed from disk, nine; the census script of R840(c)), ledgers 9ddcf00 and 15a09f9.
  E1–E8 held, E7 as expected.
R841(b) — The PI's ruling, in his words: "The clean gate alone, 900–1099 s, for 12al only". The
  band for session 12al is 900–1099 s: ±10% of the one standard gate on this host state
  with nothing beside it, the U32B gate's 999.15 s, rounded inward. This sets aside
  R677(f) once, for 12al only, and on the PI's word: the two confounded gates (1134.03 and
  1144.81 s) do not enter the figure. R677(f) is not amended and stands for every later
  cut. The reason, as a reading: the three-gate figure, 984–1201 s, would read a clean gate
  at the suite's speed on this host state as outside, while both nightlies on the new
  library (972.05 and 971.75 s, pytest's own seconds) fall inside 900–1099 s. A 12al gate
  outside the band is reported with its concurrent jobs, not adapted to. The 12al closeout
  computes its figure under R677(f) as written, from the standard gates this host state
  then has, with the clean gates' figure beside it as a reading, and its wrap ruling sets
  the band.
R841(c) — The stops, counted from the rulings: three. R834(a), the architect's; R835(a), on
  the brief's own line; R838(a), CC's. Pauses: none. The architect's errors this session,
  eight, as R840(f) counts them; three of them are of the kind R833(c) names, a statement
  about a file or a mechanism not worked through, and four are two lines of one brief or
  ruling that did not agree. The session's measured point for the estimate: one CC
  session, from the open's step 0 at 04:34 UTC on 2026-11-29 to this wrap; two fix units
  landed, U31 and U32; two Phase A read-outs and two design rulings in 12aj and 12ak; three
  gates; one standing rule; three stops, no pause.
R841(d) — Readings, no row. The closeout's four choices are accepted as made. Finding 1 is
  CC's: the forms were not read as whole as the FORM clause asked, and the departure was
  reported after the work and not before (R835(d)); the closeout's element order was
  checked against the 12aj block by the architect's read of the 12al block, read in part,
  and is accepted this once. Finding 2, the closeout's scan testing only for worktree paths,
  joins the tools item of R837(e). Finding 4, CC's slip in its own scratch clone, is a
  reading: the repository was not touched. Finding 6 is answered by (b). Finding 7, the
  model change and the two attribution trailers, is a reading: a brief does not dictate
  attribution lines. Findings 3, 5 and 8 are readings.
R841(e) — Carried to 12al and the plan, from the closure's "Carried forward": U33's Phase A,
  then U34–U36; INT-ak12-2 (Class 3, P7); INT-ai12-2 (Class 2, P4); INT-ae12-2 with
  R839(d)'s reading; the read-out R819(k) orders before the freeze; the tools items, the
  snapshot's and the scan's among them; R807(d)'s first and third items; the nine held
  files, their publication the PI's; the cross-lane readings for dgx-infra and what is owed
  between lanes; the 2026-11-30 and later nightlies against
  12ak_close/expected_nightly_20261130.md while the engine tree is 911be78's. This ruling
  states no standing rule: the id list, the glosses file and STANDING_RULES.md are
  untouched at 12al-OPEN's item 0, asserted by content.
R841(f) — The PI's ruling, in his word: "approve". The lane line (sha256
  804034f7a4b359b6e9b2db3916c2d0d41b4b36affe4a2f9f3a36e4d6b23f65ec, 8,404 bytes, 10 lines,
  ~/scratch/12ak-close/lane_line_12ak.txt) is approved on the condition above, its fifth
  line's closing mark kept as the form has it. First verify the file's sha256 and quote its
  fifth "+" line whole from the file, its code marks shown. If it is the line the closeout
  report quotes — its "next:" clause running from 12al-OPEN through U33's Phase A and
  U34–U36 to the freeze, the tag and Run 7 with no words missing — apply it: in
  ~/claude-config/primer.md, find this lane's five lane lines by content as one run
  (R834(b)), which must equal the file's five "−" lines, and replace them with its five
  "+" lines, applied from the file, not from a paste; commit primer.md with any
  uncommitted hook row ("ledger" form, trailers, the row's exact timestamp, foreign rows
  counted from the diff and named by hash); push; level. If the line differs in the file,
  or the five "−" lines are not one run in primer.md, STOP before anything is applied and
  report what stands; the architect then rules.
R841(g) — 12al-OPEN checks claude-config at the commit the wrap leaves (the lane-line commit,
  or a child carrying only hook rows, reported), level and clean but for other lanes' hook
  rows, the lane lines found by content (R834(b)). Its item 0 writes this ruling with
  transcribe_ruling.py as the next block (Block 239) and copies lane_line_12ak.txt into
  docs/session-reports/session-12/12ak_close/, with r841.txt beside it; no standing rule,
  the three rules files untouched by content. It runs session_open_check.py and the steps
  R747(b) keeps explicit against the "Expected values at session-12al open" block; the
  recount by 12ak_close/recount_12ak_close.py (291; 39 done 37); reads the 2026-11-30 and
  every later job run before it against 12ak_close/expected_nightly_20261130.md; the gate
  by the wrapper as a unit, against 900–1099 s (R841(b)), its references
  12ak_close/collected_ids_12ak_close.txt and durations_12ak_u32b.txt. Its brief is
  committed at its item 0 as brief_12al_OPEN.md (R784(g)(v)), in
  12ak_open/brief_12ak_OPEN.md's form. Then U33's Phase A.
R841(h) — Session 12ak closes now. After R841(f) has landed, run /wrap; this ruling authorizes
  /wrap's own commits and pushes and nothing else. The project primer and the global primer
  record the session as the lane line states it. Lane status: closed clean; next,
  12al-OPEN. Report the lane-line commit's hash and parent, the fifth "+" line as quoted
  from the file, the wrap's verdict, and the archive command to be run after /exit.
===== END r841.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12al-OPEN] — session 12al open: pre-check (the 12ak close and wrap
  claims against disk; the between-session readings), the scheduled-job reads from the
  2026-11-30 pair on, item 0 (R841 as the next block by transcribe_ruling.py; the 12ak
  lane-line copy; no standing rule; this brief committed as pasted), the reference files
  read against the open check's readers, session_open_check.py plus the explicit steps,
  the gate as a unit against 900–1099 s, the evidence in a commit of its own.
PURPOSE: Open refactor session 12al on origin main and leave a verified base for U33's
  Phase A. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, rules-file or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12al_open, launched
  by docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 239 appended by the tool, nothing
  else); docs/session-reports/session-12/12ak_close/ (r841.txt and lane_line_12ak.txt at
  item 0; the job-read files at step 4); a new directory
  docs/session-reports/session-12/12al_open/ (brief_12al_OPEN.md at item 0; at step 4
  gate_12al_open/, gate_launcher_stdout.txt, hold_snapshot.txt and
  between_sessions_read.txt, each file of these unless D12 holds it out);
  ~/scratch/12al-open/ (new); the claude-config ledger (one commit per evidence-engine
  commit); git push on both repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12ak for 12aj
  and 12al for 12ak (so: every file already in 12ak_close/ and every earlier close or
  open directory; ~/scratch/12ak-*/ read and copied from, never edited); the three rules
  files; CLAUDE.md; the eleven clones of V6 (named and tested from outside; not entered,
  and no git command run inside one, R822(e)) and every other entry of ~/scratch
  (nothing deleted, moved or cleaned; none entered except where a step names it); the
  nine held files of V7 and ~/scratch/12ak-open/lane_models_read.txt (hashed where they
  lie; not copied, not quoted, not committed); every home folder of another lane (not
  read, and not named in any file this open commits); the health job, its script, its
  schedule and every file of the lane that owns it (read, never edited);
  ollama.service (read by systemctl show; no restart, no stop, no pull, no model call).

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R841(g)): 12ak_open/brief_12ak_OPEN.md (sha256
  740fec8553f4759328f73591c3bc543e30c5be969ae7c64b2ed7a09fd786a4d0, 714 lines) is this
  brief's form, read with the two resumes that changed it, 12ak_open/brief_12ak_OPEN_R1.md
  (sha256 14ac7fcf4d75ffa25df6ef3440fddd8fd398be07fbae7de83052de543124e799, 164 lines)
  and 12ak_open/brief_12ak_OPEN_R2.md (sha256
  00c2edfb0ca65b6b2205a62811453418ac01c97607133cc8046bf3024f2cd884, 159 lines). It is
  written on 12aj_open/brief_12aj_OPEN.md (sha256
  9ee21bdad33f6602f2488f36b66925c2e284ae21e047e057184a0df1fa08295a, 603 lines), that on
  12ai_open/brief_12ai_OPEN.md (sha256
  f7e8501a259e7b4f9d3cb7e06e0236216707ee65ab9f3d9e9430de111d929302, 557 lines), that on
  12ah_open/brief_12ah_OPEN.md (sha256
  3ed2db46ae90ece0d63f4081670bfa49a02c4994149b65ea25111daded860bd8, 603 lines), that on
  12ag_open/brief_12ag_OPEN.md (sha256
  6cb11d640e5eacbcfaafaab176b8a44b285f7c77efdf41e7567f51365b6df573, 422 lines), and that
  on 12af_open/brief_12af_OPEN.md (sha256
  d6f66cff023f65eb1e59944a06c9c51e3cf72490ccb2237818e07307b6ea6d5f, 430 lines), which
  holds the steps' full text. Verify the eight hashes and read the six briefs' Section
  2s and the two resumes' Section 2s whole before step 0. If any of the eight is not
  read whole, say so before step 0 and not after the work (R835(d), R841(d)). Each step
  below is the step of the same number, 12af's text read through 12ag's deltas, then
  12ah's, 12ai's, 12aj's and 12ak's, with this brief's values in place of theirs; this
  brief states only what differs. Quote the step before running its counterpart. The
  record of the 12ak open is the model for each file this open writes: item 0
  9bd5f2c6a1461e489c98ec181541d0c8cd33fb41, evidence
  1fb1929ac301cb5bdddf93fac946f05c98c796af, and ~/scratch/12ak-open/. Where a form and
  this brief disagree, this brief governs; where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). The
  deltas from 12ak's brief:
  D1. One ruling, R841, and no standing rule, as 12ak's D1. The three rules files are
      asserted untouched (2e).
  D2. One earlier CC session is read at 0f (V3). The architect knows of no CC session of
      this lane between the 12ak wrap and this open.
  D3. Job reads: the 2026-11-30 pair, then every pair after it. Each date gets its own
      files, health and nightly both: 12ak_close/ holds no health or nightly file for
      any date (R4). The weekday of each date is read from the log and from date,
      never from this brief; a Sunday by UTC is a sweep day and every other day a
      light-check day (R813(b)). No line of any log is predicted here.
  D4. 0h keeps 12ak's (i), (ii), (iii), (v), (vi) and (vii), each with this brief's
      values. (iv) is the eleven clones of V6, from outside. (vii) is written to
      ~/scratch/12al-open/lane_models_read.txt and to no other file, never committed,
      with the 12ak file of the same name hashed beside it (V8). (viii) is the nine
      held files, hashed where they lie against 12ak_close/held_files_close.txt.
  D5. The job-read files and r841.txt go to 12ak_close/, as 12ak's went to 12aj_close/.
  D6. I1 is restated by R834(b): this lane's lane lines in ~/claude-config/primer.md
      are found by content, by 12ak-OPEN-R1's R1 method, and the line numbers they sit
      at are a reading. "Clean" for claude-config means clean but for other lanes'
      uncommitted hook rows (R654(d), R841(g)). No step of this brief gives
      claude-config's HEAD as a fixed value after step 0: it is the commit named or a
      descendant, every commit past it classed (0d), and a value measured at a step is
      reported before the check that uses it is run (R835(d)).
  D7. The engine tree changed twice in 12ak, at
      9cf683d3947077a5c4f8c2040418b306eaccc28e and at
      911be7809e45f22e49c8fddc0c32a8927cbbd749. Every comparison 12ak's brief made
      against 30b7f16's tree is made here against 911be78's (R8), and the nightly's
      expected file is 12ak_close/expected_nightly_20261130.md (R10).
  D8. 12ak's D8, taken up again as written, task-only for this open (3a, 3b): the
      health key by the latest date read in step 1, one SKIPPED line expected on a
      light-check latest date.
  D9. 12ak's D9 and step 3a2, taken up again as written, task-only for this open, with
      the probe-scratch index added as a parsed file (R13(d)).
  D10. The retention reference is 12ak_close/retention_close.txt (R13(a)). No earlier
      close's retention file is a reference for anything.
  D11. From R834(a): a blocking item that reads false stops the run before the next
      step, whatever that step is. This brief's ledger and its CONTRADICTION HANDLING
      say the same thing; where a form's line says otherwise, this line governs.
  D12. Step 4's hold-out rule, task-only, from R835(b) and the 12al block's
      evidence-set line. Before any copy at step 4, every file step 4 would stage is
      read for a path under a home folder or worktree of another lane which no file
      tracked at HEAD holds as a fixed string. A file that holds one is held out: not
      copied, not staged, left in scratch unedited, its sha256, bytes and lines
      reported, and neither the path nor its last component written into the report or
      into any file this open commits. The rest of step 4 goes on; this is not a stop.
      The model is 12ak-OPEN-R2's R1 and the scan the 12ak open ran under it (E1).
      Negative control: the same read over ~/scratch/12ak-open/hold_snapshot.txt, a
      file held under R835(b), must find a path; if it finds none the read is unproven
      and = STOP before the evidence commit. A held-out file is added to no list by
      this open; its publication is the PI's.

TIMING: valid from issue. The issue time is the PI's message stamp, Tuesday 2026-12-08
  21:53 America/Los_Angeles (UTC−08:00), which is 05:53 UTC on Wednesday 2026-12-09; it
  is that stamp and not a reading of the box's clock (R838(c)). Valid outside the
  day's window (R812(a)): 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on
  Sunday, by UTC day. If the clock at step 0 is inside a day's window, or within 30
  minutes before one opens, STOP at once, write nothing and say so. The gate must exit
  before the next opening of a day's window: if step 3e cannot launch by 30 minutes
  before that opening, the hold included, STOP before 3e and report; item 0 stands.
  (Run on 2026-12-09 before 08:30 UTC, that opening is 09:00 UTC that day and the
  launch bound is 08:30 UTC. Run after 10:35 UTC on 2026-12-09, the opening is 09:00
  UTC on Thursday 2026-12-10 and the bound 08:30 UTC that day.) If the clock reaches 15
  minutes before an opening with a commit pending, hold with the work on disk
  uncommitted and resume after 10:35 UTC, as the form's TIMING. Every date, weekday
  and opening is read from date -u and the logs, never from this paragraph. Block
  239's transcribed date is the item-0 commit's UTC date, read at commit time beside
  the day boundary (R775(a), (d)); its made date is the ruling's own, 2026-11-30.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12ak-CLOSE closeout report and the wrap, as R841 quotes them in Section 1):
    the closeout is 820b451, its parent item 0 7265c08; the plan a5def4b9…2a82,
    3,753,034 B, 22,888 lines; 291 rows (95 / 59 / 137, 0 unclassed), dated lines 39
    with 37 done; six-cell INT- rows 215 → 217, in 2, out 0; the band 900–1099 s
    (R841(b)); the lane line's sha256, bytes and lines (V2).
  READ (the architect's clone of origin at 820b451bb6687f9574817a0ad0d4866729c4fb68,
    made after the PI's message stamp of TIMING; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        a5def4b9287beaa9b83eda21938d93faaa4599dd00afe32f8600dc61bcf02a82, 3753034 bytes,
        22888 lines; last line "The decision log in this file ends at R840."; last block
        238 (its header at :22805); no "**Block 239.**"; 195 lines begin "The decision
        log in this file ends at R" (counted by grep on that prefix at line start).
    R2. "Expected values at session-12al open" starts at plan line 6423 and its list of
        first items ends at 6461. It is the expected-values source for this open; read
        it whole at 0c. This brief repeats a value from it only where the value gates a
        stop.
    R3. Rules files: docs/plan/STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        docs/plan/standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        docs/plan/standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e (48 entries).
    R4. 12ak_close/ holds 22 files. None is named r841.txt or lane_line_12ak.txt. It
        holds no health_job_, health_journal_, nightly_ or nightly_ids_ file for any
        date; its two dated names are the closeout's nvrm_this_boot_20261130.txt and
        earlyoom_grep_20261130.txt. The names of record: for a light-check day,
        12aj_close/health_job_20261128.txt and health_journal_20261128.txt; for a sweep
        day, 12aj_close/health_job_20261129.txt and health_journal_20261129.txt; for a
        nightly, 12aj_close/nightly_20261129.txt and nightly_ids_20261129.txt; for the
        open's one NVRM read, 12aj_close/nvrm_this_boot_20261129_read.txt.
        12ak_open/gate_12ak_open/ holds 19 files, with gate_launcher_stdout.txt beside
        it and no hold_snapshot.txt (held, R835(b)). No 12al_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12ak_close/r510_12ak.txt reads "478dc25:
        215; 7265c08: 217; rows in 2 ['INT-ak12-1', 'INT-ak12-2']; rows out 0 []", its
        method line "lines starting '| INT-' with six ' | '-separated cells, as
        12aj_close/r510_12aj.txt's method line". The architect's count by that method
        at 820b451: 217.
    R6. Block 231's header (R833, one wrap ruling with its lane-line copy; plan :22111)
        reads "in its own commit with the lane-line copy and the brief file it orders"
        and names its report "on the PI's words "Wrap after this evidence commit"
        (R832(b)) and the 12aj-CLOSE closeout report (item 0 <full hash>; closeout
        <full hash>)", each hash in backticks. R841's STATUS has the same shape: "on
        the PI's words "The clean gate alone, 900–1099 s, for 12al only and approve for
        lane" and the 12ak-CLOSE closeout report (item 0 …; closeout …)". Block 231 is
        the model for that clause (2b). transcribe_ruling.py puts the report value
        into the header as given; on --append it refuses on three things only, the
        plan's last line against prev_ends, a block number that does not follow the
        plan's last, and an unknown sentence form, as its sentence, block and main
        functions read.
    R7. 12ak_close/recount_12ak_close.py (sha256
        b07312651a49d851f126ca96a85737afeb4e58056b52551d3e25021dedd7d62f) gives its usage
        in its docstring: eleven arguments, ten plans at the ten commits it names and
        then docs/plan/ENGINE_REFACTOR_PLAN.md; "Writes recount_12ak_close.json beside
        itself and prints it."; "run this script in a scratch clone before a commit
        (R673(b))". It runs 12ai_close/recount_12ai_close.py inside itself and asserts
        that script's committed JSON. Its own committed JSON is
        ab92b3e16b817adc181075698ba5c5712610276f9a8b5d8f996c57ba3ae96066, its "now"
        rows 291, class_1 95, class_2 59, class_3 137, without_class 0, its
        fix_units_dated_lines units 39, done 37, expected_holds true.
    R8. On engine tests scripts analysis review_specs: git diff --stat 911be78 HEAD is
        empty; from 478dc25, "5 files changed, 778 insertions(+), 27 deletions(-)";
        from 977c499, "25 files changed, 2066 insertions(+), 389 deletions(-)"; from
        f4a5586, "106 files changed, 8645 insertions(+), 704 deletions(-)". 12ak_close/
        holds diff_engine_since_478dc25.txt, diff_since_977c499.txt and
        diff_since_f4a5586.txt; the first line of each begins "#" and carries the time
        and HEAD of its read, so a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151;
        session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4. Each equals
        the value 12ak's brief gave at its R9, so 12ak's R11 and R14 (the open check's
        usage, its SKIPPED branch, its fourteen sections, its health reader) stand as
        quoted there. launch_gate.sh's usage line: "launch_gate.sh <evidence_dir>
        <session_name> <ref_ids|-> <ref_durations|-> [selection...]   (from the
        repository root)".
    R10. 12ak_close/expected_nightly_20261130.md is
        45c3543a273d87a7438bb8565655cd70060ae5367ba4f61dbf171f6f4c146327;
        12ak_close/collected_ids_12ak_close.txt holds 3,629 lines
        (4d48f6ba567f40fa8e4444066e0ee0cb1bf8c1d5e7c23b3383260a36365eddcf);
        12ak_close/durations_12ak_u32b.txt is
        429d0f4e731ae26953c7ccf004c0bc34af0984ff47cb8232fa23629711e276d8. The gate of
        record on this tree, 12ak_U32B/gate_u32b/gate.log: "collected 3646 items / 17
        deselected / 3629 selected" and "3628 passed, 17 deselected, 1 xfailed, 2
        warnings in 997.00s"; its gate_wall.txt "wall: 999.145667205 s". git ls-files
        lists 63 files named brief_*.md.
    R12. 12ak_close/host_state_close.txt. Lines 2–5, the four band values: "uname -r:
        6.17.0-1032-nvidia"; "python: Python 3.12.3"; "libsqlite3-0: ii
        libsqlite3-0:arm64 3.45.1-1ubuntu2.11 arm64 SQLite 3 shared library"; "nvidia
        driver: 580.173.02". Line 9 gives the boot id. Line 14: "# kernel
        NV_ERR_NO_MEMORY lines this boot: 57", the last listed (line 71)
        2026-11-29T07:04:40+00:00. Line 75: "ollama.service
        ExecMainStartTimestamp=Mon 2026-11-16 00:06:51 UTC; MainPID=3633749;
        NRestarts=0; RestartUSec=10s; OLLAMA_KEEP_ALIVE=30m". Line 76 is the health
        job's crontab line and line 77 its script's sha256,
        42c11f18ba8d3411b79196cc7c39c893ed67331669fc9cc7fa1ae058cd7de50b; both are read
        from that file, not from this brief.
    R13. The reference files a section of the tool parses, each read against its reader
        by the architect, the reader's rule run on the committed file:
        (a) retention: the reader skips a line when "l.startswith("#") or " MATCH" not
            in l", then runs "s, p, _ = l.split()", and takes p as it stands when it
            begins "/" or "data/" and otherwise joins it to the config's root.
            12ak_close/retention_close.txt (sha256
            d3a5b67f24aa8d4dd198cf350273b0fbd875ee507130584ef337b0d3c192a658, 29 lines):
            the rule takes lines 2–24 and no other, twenty-three lines, each of three
            tokens; eight paths are relative, ten begin "/", five begin "data/". Line 25
            is "# total: 23 MATCH / 0 MISMATCH"; lines 27–28 are "requests: 10 of 10
            equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
        (b) nightly: the reader's pattern and lookups as 12ak's R13(b) quotes them. Run
            on 12ak_close/expected_nightly_20261130.md they yield "collected 3646 items
            / 17 deselected / 3629 selected"; "3628 passed, 17 deselected, 1 xfailed, 2
            warnings"; "pytest exit code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's
            output: 12ak_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12ak_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763). The
            stage section takes its values from the config and reads no close file.
        (d) probe_scratch: the reader runs json.load on the config's requests_index and
            reads, for each key, the value's "full_request_file_sha256".
            12v_U37R/requests_index.json (sha256
            ab9f5c3e9471e58fe58658c79fbede4eb8f42d23de55ab83d0e452d382fde805) loads,
            holds ten keys, and every value holds that field.
    R15. 12ak_close/held_files_close.txt: nine rows at lines 3–11, each "ruling | path
        | sha256 | bytes | lines"; line 12 "# count: 9 of 9 found where the rulings
        name them"; line 13 a comment beginning "# beside the list, not a held
        file"; line 14 the row it introduces, for
        ~/scratch/12ak-open/lane_models_read.txt
        (cb9050b1fa12159c7ccdf6bcec31091b4074480ed83ead3448c5f566aab85609, 948 B, 14
        lines). The nine sha256 values equal the nine in the 12al block (plan :6456).
  READINGS FROM OUTSIDE THE CLONE (unified plan v109 and R841; INFERRED by source; each
    is the value an item below is checked against):
    V1. claude-config after the 12ak wrap: 3c090fd009479608b2bb07a4602d96d8f9c4354e (the
        12ak lane-line commit), parent 15a09f9c4190121ddbd93331e43bfb13fb8ec210.
    V2. ~/scratch/12ak-close/lane_line_12ak.txt: sha256
        804034f7a4b359b6e9b2db3916c2d0d41b4b36affe4a2f9f3a36e4d6b23f65ec, 8,404 B, 10
        lines. Since the wrap applied it, its five "+" lines are in
        ~/claude-config/primer.md as one run; they sat at 43–47 at the wrap, a reading.
    V3. CC session c7ce3bf1-ae02-49cb-8049-87146df55ec4 (12ak; opened 2026-11-29 04:34
        UTC; wrapped CLEAN-TO-EXIT, exited, archived). Its first and last entry and its
        archive state are read from the record, never from this line.
    V4. The last jobs read before this open: the 2026-11-29 pair, at 12ak-U31B. Neither
        job of 2026-11-30 had run at the 12ak closeout.
    V5. ollama.service as R12's line 75 gives it; Ollama 0.21.0; nothing resident at
        the closeout.
    V6. ~/scratch: the five 12ak directories (12ak-open/, 12ak-u31b/, 12ak-u32a/,
        12ak-u32b/, 12ak-close/) beside those present at the 12ak open and retained/;
        the eleven clones 12ai-open/recount, 12ai-u41b/clone, 12ai-u30b/clone,
        12ai-clna/clone, 12ai-close/recount_clone, 12aj-open/recount, 12aj-u31r/clone,
        12aj-close/recount_clone, 12ak-open/recount, 12ak-u32a/clone and
        12ak-close/recount_clone.
    V7. The nine held files, not published, at R15's nine rows.
    V8. At the 12ak open the lane-model list did not hold deepseek-r1:32b in the
        Evidence Engine block and was unchanged since
        b5af93d854060402a33bdf767adfa0ff286d8dbe (R834(e)). Whether that has changed is
        not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before the next step, whatever it is; false = STOP, D11):
    I1. claude-config HEAD is V1's commit, or a descendant acceptable under R663(b) as
        R834(b) reads it and R841(g): level, clean but for other lanes' uncommitted
        hook rows, no row of this lane missing, and the lane-line file's five "+" lines
        present in primer.md as one contiguous run, in order, byte-equal, the run
        present once (D6).
    I2. The CC session of V3 is exited with no running process, nothing of this lane
        survives it, and no CC session of this lane has a record entry between that
        session's last entry and this open's first. A session found in that interval is
        reported with its id, first and last entry, and = STOP.
    I3. Every nightly from 2026-11-30's on ran on a HEAD whose engine tree (R8's five
        paths) equals 911be78's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends: the plan's "−" count is read from the
        numstat and matched to zero, never assumed (R766(c)).
    I5. The health job still loads models on Sunday by UTC only, from 07:00 UTC, as
        R813(b) measured: read at 0h from its schedule and script. False if models are
        loaded on any other day, or a sweep can start outside 07:00–10:35 UTC. A changed
        script hash or crontab line with I5 still true is a finding, not a stop.
    I6. evidence-engine HEAD is the 12ak closeout commit, clean and level, and no ref of
        the repository moved between the closeout's push and this open.
    I7. Read on the box by each reader's rule (3a2), the parsed reference files give
        what R13(a), R13(b) and R13(d) state.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12ak-open/ still holds the config its passing open check ran on,
        block231.json, the item-0 and step-4 checks and the step-4 scan. If one is
        gone, the committed evidence and the tools' docstrings govern, and what was
        missing is named in the report.
    E2. The recount's JSON is byte-equal to the committed one (R7).
    E3. Each health job on a day that is not a Sunday ran as a light check: three GET
        requests, no load, "Mode: light" in its log. Each Sunday's job ran the full
        sweep, held no FAIL and did not stand down on the lock. New NV_ERR_NO_MEMORY
        lines, if any, fall inside a sweep's window (57 this boot before them, the last
        2026-11-29 07:04:40 UTC; a new boot id restarts the count and is reported). A
        light check that reports a lane model missing is quoted whole.
    E4. The gate lands inside 900–1099 s with no full suite and no encode beside it and
        no hold.
    E5. The host's four band values equal R12's lines 2–5. If one differs the band
        series restarts: report it before the gate and do not match the wall time.
    E6. The eleven clones of V6 are present.
    E7. ollama.service reads as V5 states it, and the five digests equal the 12al
        block's.
    E8. No file of this open's steps is read from a clone of evidence-engine under
        ~/scratch other than the one this open makes at 3c.
    E9. The nine held files read at R15's values, and 12ak's lane_models_read.txt at
        R15's line 14.

CONTRACT (steps, in order; evidence under ~/scratch/12al-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h, with:
    0a. Every 07:00 health run and every 09:00 nightly from 2026-11-30's on (V4).
        EXPECTED: a day's pair exists once the clock is past 10:35 UTC that day, and
        not before. (Run on 2026-12-09 before that day's window: the nine pairs of
        2026-11-30 to 2026-12-08.) A nightly that should exist and cannot be found =
        STOP. A health run that is not where the earlier ones were is a finding.
    0b. HEAD 820b451bb6687f9574817a0ad0d4866729c4fb68 and its parent
        7265c08d6f920186df69a1318a519987c5a232a6, each proved by cat-file -e; clean;
        fetch; 0 0; one worktree (I6). git diff --stat 911be78 HEAD on R8's paths empty.
        Before this step's own fetch, 0h(v) is read. A commit on the closeout, or any
        other mismatch = STOP.
    0c. R1–R10, R12, R13 and R15. The directory listings are read and printed, not
        asserted. A name step 1, 2 or 4 will write that already exists = STOP (nothing
        is overwritten).
    0d. claude-config (I1, V1): the form's reads, with both hashes of V1 proved by
        cat-file -e and git log 3c090fd..HEAD, every commit named by hash and lane and
        classed: this lane's or another's ledger rows only; another lane's committed
        change under R663(b); anything else, which = STOP. This lane's ledger-row count
        is printed, as a reading. No dated note is written to the plan by this open;
        the classed list is reported for the ruling that follows.
    0e. The lane line (V2, I1): the file's sha256, bytes and lines; then 12ak-OPEN-R1's
        R1 method on its five "+" lines. EXPECTED: one match; the position printed, a
        reading. Then the run's fifth line printed whole with its code marks visible.
    0f. Leftovers (I2, V3): as 12ak's 0f, with V3's session.
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is
        a finding, and another lane's entry is counted, not named); ~/scratch/12ak-open/'s
        and 12ak-close/'s listings (E1); the temp root; the project primer's 12ak block.
    0h. The between-session readings (read-only), written with each command and its
        timestamp to ~/scratch/12al-open/between_sessions_read.txt, in the form of
        12ak_open/between_sessions_read.txt, (vii) and (viii) apart (D4):
        (i) The health job (I5): as 12ak's 0h(i), against R12's lines 76–77.
        (ii) The snapshot timer, as the form's. A reading.
        (iii) ollama.service (E7), as the form's, against R12's line 75.
        (iv) The clones (E6, V6), from outside only, as 12ak's 0h(iv), for the eleven.
        (v) The refs (I6), read before 0b's fetch, as 12ak's 0h(v), with 820b451 for
            478dc25.
        (vi) How this open's config is supplied: as 12ak's 0h(vi), the shape model the
            config E1 names, with its sha256. This open builds its own file at 3a.
        (vii) The lane-model list (V8), a reading, no stop, as 12ak's 0h(vii), to
            ~/scratch/12al-open/lane_models_read.txt only; beside it the sha256, bytes
            and lines of ~/scratch/12ak-open/lane_models_read.txt against R15's line 14.
        (viii) The nine held files (V7, E9): for each row of R15, sha256, bytes and
            lines by sha256sum and wc where the file lies, compared with the row.
            Nothing of their content is printed. A value that differs is reported with
            both values.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12al-open/ in R4's names with that date; one
    nvrm_this_boot_<read date>_read.txt for the whole open. Models: R4's, by the day's
    kind. Quote each model's header first.
    1a. Health (readings): as 12ak's 1a, the NV_ERR_NO_MEMORY count against 57, and
        model loads outside the health windows counted from the 12ak session's last
        entry as read at 0f. For a sweep day also the log's own mode line, quoted, the
        number of models tested beside the twenty of 2026-11-29, and each new
        NV_ERR_NO_MEMORY line with the load beside it.
    1b. Nightly (governed): line for line against 12ak_close/expected_nightly_20261130.md
        (R10), that date in the log and durations names; ids as a set against
        12ak_close/collected_ids_12ak_close.txt, 0 / 0 (R655(b)); the HEAD each ran on,
        named, and its engine tree compared with 911be78's (I3).
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both
    values and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). The form's 2a–2f as 12ak ran them. One model for all of it,
    quoted before each counterpart is composed: the 12ak open's item 0,
    9bd5f2c6a1461e489c98ec181541d0c8cd33fb41 (Block 231: one wrap ruling, its lane-line
    copy, the brief file, the check, the ledger message).
    2a. 12ak_close/r841.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP.
    2b. ~/scratch/12al-open/block239.json in block231.json's key set (E1): transcribed =
        the commit's UTC date; item "item 0 of the 12al-OPEN brief"; made_by PI;
        made_date 2026-11-30; session 12ak; report as R841's STATUS names it, whole —
        the PI's words "The clean gate alone, 900–1099 s, for 12al only and approve for
        lane" and the 12ak-CLOSE closeout report (item 0 <full hash>; closeout <full
        hash>) — the hashes in backticks in Block 231's form (R6); report_short the
        same with short hashes; sentence model, followed "12al-OPEN brief"; prev_ends
        R840; "beside" in Block 231's words (R6), read from block231.json or from
        Block 231's header, not from this line. Render the block to stdout and compare
        its header's element order with Block 231's. If the tool refuses, or the
        rendered header does not read as one sentence, STOP before --append and report
        the render. Otherwise --append.
    2c. cp ~/scratch/12ak-close/lane_line_12ak.txt into 12ak_close/; sha256 equal to
        0e's.
    2d. 12al_open/brief_12al_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AL-OPEN line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    2e. The item-0 check, as the form's, with: the last line "The decision log in this
        file ends at R841." once; the "ends at" lines counted before (R1's method, 195)
        and after, every earlier one kept; the plan's line count the prior count plus N,
        N read from the numstat; r841.txt equal to 2a's; the three rules files of R3
        byte-equal to HEAD's (R777(b), R841(e)); six-cell INT- rows counted by R5's
        method before and after, 217 and 217; the staged set exactly the plan,
        12ak_close/r841.txt, 12ak_close/lane_line_12ak.txt and
        12al_open/brief_12al_OPEN.md.
    2f. As the form's. The ledger message is built from the diff (R801(f)); other lanes'
        pending hook rows it carries are counted from the diff and named (R654(d)).

  STEP 3 — The session-open check, the explicit steps and the gate.
    3a. ~/scratch/12al-open/expected_12al.json in the shape of the config E1 names:
        evidence-engine at the 2f commit and its parent; claude-config at its HEAD and
        parent as measured when this file is written (D6), reported before 3b; the
        post-item-0 plan values and the three rules files at R3's hashes; every
        reference file 12ak_close/'s, as the 12al block names them, the retention
        reference 12ak_close/retention_close.txt with a match count of 23 (D10) and the
        root the model file gives; nightly at the latest date read in step 1; health by
        D8; the Ollama service start as read at 0h; cc_sessions with the id of V3 and
        its window as read at 0f. Every value from the 12al block, a 12ak_close/ file
        or this run's own measurements. Quote the file, and print its diff of keys
        against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run, as
        12ak's 3a2. EXPECTED: R13(a), R13(b) and R13(d) as stated. A line a reader
        would fail on, a retention line count other than twenty-three, or a lookup
        that finds nothing = STOP before 3b, the line quoted. A file the tool parses
        that R13 does not name is read the same way and reported; a line its reader
        would fail on = STOP before 3b.
    3b. As the form's, whole, on expected_12al.json, its output by redirect to a file.
        EXPECTED: exit 0, RESULT: PASS, and no SKIPPED line but D8's one on a
        light-check latest date. A crash in any section = STOP, the traceback and the
        line it failed on reported (R763(c)). A failed section other than health stops
        as the form's; health by D8.
    3c. Recount (R7), in a clone made by this step at ~/scratch/12al-open/recount and
        used for nothing else, with the eleven arguments its docstring names, the
        eleventh the plan at the 2f commit. EXPECTED: rows 291, 95 / 59 / 137, 0; 39
        with 37 done; expected_holds true; E2. Rows other than 291, or dated lines
        other than 39 / 37, = STOP before the gate.
    3d. R510 at this open: the six-cell INT- rows at 820b451 and at the 2f commit by
        R5's method. EXPECTED 217 and 217, in 0, out 0, no class or package move;
        written to ~/scratch/12al-open/r510_12al_open.txt. Another value = STOP before
        the gate.
    3e. The gate, as the 12al block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root (R9's usage
        line): evidence_dir ~/scratch/12al-open/gate_12al_open/, session_name 12al_open
        (its home is the transient user unit gate-12al_open, no memory cap; never a CC
        background task), ref_ids 12ak_close/collected_ids_12ak_close.txt, ref_durations
        12ak_close/durations_12ak_u32b.txt, no selection. The model is the 12ak open's
        step 3e and its record, 12ak_open/gate_12ak_open/ with gate_launcher_stdout.txt
        beside it. One wait on gate_rc.txt, its pid reported. Report at launch what the
        launcher prints. EXPECTED: the 12al block's counts line for line (3,628 passed
        / 1 xfailed / 17 deselected, collected 3,646, selected 3,629; R10's two gate
        lines, the seconds apart); exit 0; ids 0 / 0; the unit's start line in the user
        journal; no model load in the gate's journal window; wall time inside 900–1099
        s — outside it, reported with the concurrent jobs named, not adapted to and not
        re-run (R841(b)); by E5, not matched at all if a band value changed; the
        nineteen files by name against gate_12ak_open/'s, the durations file's name
        apart; durations against the reference, any phase slower by more than 10 s
        named. A red, a model load in the window, a unit that fails or is killed, or no
        gate_rc.txt at the wait's bound = STOP before 3f, the unit's status and journal
        reported.
    3f. As the form's, with the 12al block's collection figure (3,646), every other
        count of the form's 3f taken from the 12ak open's record and not from an older
        brief, and R8's diffs against 12ak_close/'s three diff files, their lines after
        the first compared by content.

  STEP 4 — The evidence commit (R731(c); model 1fb1929ac301cb5bdddf93fac946f05c98c796af).
    First D12's read and its negative control, over every file named in this step.
    Then cp the gate's files into 12al_open/gate_12al_open/, gate_launcher_stdout.txt
    and hold_snapshot.txt beside it, step 1's files into 12ak_close/ under their
    step-1 names, and between_sessions_read.txt into 12al_open/, each file unless D12
    holds it out; every sha256 equal after; scratch untouched. The step-4 check's
    staged set is exactly those files less the held-out ones, and no path named
    lane_models_read.txt, expected_12al.json or r510_12al_open.txt. The chain, the
    pushes, the fingerprint compares and the ledger row as the form's step 4.

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5 and I6 verified; 0h's
      two files written; no git command run inside a clone of V6; the nine held files
      hashed and not copied.
  G2. Step 1: each nightly a line-for-line match on a tree equal to 911be78's, ids 0 / 0,
      its window empty; each health job reported as readings with its form named; the
      files written per date.
  G3. Step 2: one item-0 commit that passed 2e in one chain, one block, the rules files
      untouched; pushed, level, fingerprint IDENTICAL; the ledger row with trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's
      one SKIPPED line or none; the recount at 291 with 39 / 37; R510 217 / 217; the
      gate at the 12al block's counts, inside the band or reported outside it, the hold
      reported as taken or not needed; 3f matched.
  G5. Step 4: D12's negative control found its path; every copy sha256-equal to its
      source; each held-out file reported and not staged; pushed, level, fingerprint
      IDENTICAL; its ledger row.

OUT OF SCOPE: U33's Phase A and every later unit. Any ruling on a finding of this open: it
  follows this open's report. The publication of any held file, the PI's. A dated note
  to the plan on claude-config's commits or on anything else. Deleting, moving or
  cleaning any clone, record, log or database under ~/scratch, the clones of V6, the
  test databases and the pytest temp root included. The tools items, the snapshot's,
  the scan's, the health section's and the retention reader's among them. The stale
  restart text in docs/architecture/ and analysis/ (the HK-ARCH line's). Any file of
  another lane, and any message to another lane. Any edit to the expected nightly
  file, either primer, the retention file, a recount script, or a committed read-out
  or brief. Killing or cleaning any process, unit, tmux session or worktree. Any model
  call or Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12al-open/ as the one place a helper
  may write to or delete from (R658(c)). D8, D9, D11 and D12 are this open's only and
  expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), as 12ak's FINAL REPORT FORMAT words
  them, with: first, one line per form file of FORM saying it was read whole; in (0)
  the claude-config chain since 3c090fd, each commit with its hash, lane and class, 0e's
  match count and position, and 0h(viii)'s nine rows beside R15's; in (1) one row per
  date; in (2) Block 239's metadata as composed with the model quoted, the rendered
  header, and the sha256, bytes and lines of r841.txt and the brief file; in (3) 3a2's
  printed lines, the claude-config values 3a used, then the open check's output; in (4)
  what the launcher printed, the unit's journal start line, the hold, and the four
  band values beside R12's; in the step-4 section D12's negative control, the count of
  files read, and each held-out file by name with its sha256, bytes and lines and
  nothing of its content. Then the list of scratch paths read (E8). Then findings,
  numbered, each with its quoted line, including anything in R1–R15, V1–V8 or the FORM
  section the box contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values. A blocking item that
  reads false = STOP before the next step, whatever it is (D11): a step-0 mismatch, a
  hash cat-file -e does not prove, or I1, I2, I5 or I6 false stops before step 1; a
  nightly mismatch or I3 false stops before step 2. A 2a mismatch, a render the tool
  refuses or that does not read (2b), I4 false, a changed byte in a rules file, or a
  check that fails or crashes (R763(c)) = STOP before the item-0 commit. I7 false = STOP
  before 3b; item 0 stands. The clock at the launch bound before 3e launches (a hold
  included) = STOP before the gate; item 0 stands. D12's negative control finding
  nothing = STOP before the evidence commit. An expectation mismatch (E1–E9), every
  health reading, 0h(vii)'s and 0h(viii)'s readings, a file held out under D12, and
  every difference from V1–V8 that no blocking item names are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not
  an obstacle.

HANDBACK: Stop and report. Do not start U33's Phase A. Await the next brief or ruling in
  this session.
  STOP-12AL-OPEN

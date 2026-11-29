CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R833, PI ruling 2026-11-23 UTC; not on disk)
================================================================================

R833 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 231). The lines between the two marker lines, exclusive of the markers, are the
byte content of r833.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r833.txt: sha256 48c0befab982097186ea541e52af2c3f22a838d584ff381c25a4fd3387e37d69,
            9704 bytes, 116 lines, one trailing newline.

===== BEGIN r833.txt =====
RULING [evidence-engine 12aj-R833] — wrap ruling: closeout accepted; the band set 886–1081 s;
  four stops this session and one pause; four architect's errors; readings on the closeout's
  findings and choices; no standing rule; lane line approved on one condition and applied;
  close now
STATUS: PI ruling, 2026-11-23 UTC, session 12aj, on architect recommendation, on the PI's
  words "Wrap after this evidence commit" (R832(b)) and the 12aj-CLOSE closeout report (item 0
  bc42a1fb58d623ef59149eb75f364f9de23dfb1e; closeout
  478dc256bc9a932e67d1f0dad59d17859cd80fc8). Transcribe as item 0 of 12ak-OPEN by
  transcribe_ruling.py, not now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the closeout report, quoted; wrapped lines joined): "Commit:
    bc42a1fb58d623ef59149eb75f364f9de23dfb1e, parent e5a844e…; fingerprint IDENTICAL before
    and after."; "Plan +264 / −0; "ends at" 183 → 187; INT- rows 215 / 215; rules files
    untouched."; "Ledger: f13fba1ea10e4d68ab0b87dbd548c10296cbf897, no foreign rows."; "sha256
    8faf13e4c8f20c4e56f471229ee52fd8c93150f510fca96c2be55718402ca937, 32,147 B, 444 lines."
    (the architect's copy: the same); "Commit: 478dc256bc9a932e67d1f0dad59d17859cd80fc8,
    parent bc42a1f…; pushed, 0 0; fingerprint IDENTICAL before and after."; "Ledger:
    b42a81f5681b685a368b73dcaa23f2386095b3ff, parent f13fba1…, no foreign rows."; "the plan
    equals HEAD's with the block inserted, +178 / −0"; "Plan now:
    e8e5cc45c185ec7ffb8e21bd9631e1cc396a061063fa95fefcdee545099c3686, 3,617,249 B, 21,911
    lines."; "289 rows, 94 / 59 / 136, 0 unclassed; dated lines 39 with 35 done;
    expected_holds true; JSON byte-equal to the committed one."; "dccc546: 215; bc42a1f: 215;
    rows in 0; rows out 0."; "23 MATCH / 0 MISMATCH, in the 12ah form. The reader's rule takes
    23 lines of three tokens each and no other."; "mean 983.400 s; x0.9 885.060; x1.1
    1081.740"; "rounded inward: 886–1081 s"; "NVRM 57 lines, 55 NV_ERR_NO_MEMORY, none new";
    "one since the 2026-11-22 pair, the 2026-11-23 health job, a light check"; "The
    2026-11-23 nightly had not run at the read (07:18 UTC)"; the lane line
    "68c454f9f46e9261e9ba6a63ec86308a5d211e4aae3284b29985513e16d19227, 8,510 B, 10 lines";
    "Its five "−" lines equal primer.md 41–45, taken from the file."; "The closeout paused
    once between 2b and 2c (after 07:18 UTC) and resumed at 07:30 on a clean, level tree."
  READ (CC's): the six choices of section (3) and findings 1–5; "the fifth keeps one unpaired
    ** at its end, as the form's does."
  READ (the architect's clone at 478dc25): the two full hashes in STATUS in a straight chain
    on e5a844e; 12aj_CLOSE/brief_12aj_CLOSE.md and 12aj_open/r829.txt to r832.txt equal to
    the architect's copies by cmp; the plan's sha256
    e8e5cc45c185ec7ffb8e21bd9631e1cc396a061063fa95fefcdee545099c3686, 3617249 bytes, 21911
    lines, last line "The decision log in this file ends at R832."; "Expected values at
    session-12ak open" at plan :6225–:6263, read whole; the closure at :6087–:6223, its
    first and last lines and its "Carried forward" heading read, the rest not read line by
    line; 12aj_close/'s twenty-two files listed; band_computation.txt "mean 983.400 s; x0.9
    885.060; x1.1 1081.740" and "rounded inward: 886–1081 s"; git diff --stat 30b7f16 HEAD
    on engine tests scripts analysis review_specs, empty.
  INFERRED — BLOCKING (verified before R833(f) is carried out; false = STOP, nothing applied):
    the lane-line file's fifth "+" line, read from the file, is the line the report quotes,
    word for word.

R833(a) — The 12aj-CLOSE closeout is accepted as committed: item 0 bc42a1f (Blocks 227–230;
  the four ruling files at the architect's hashes; the brief file equal to the architect's
  copy; the rules files untouched), the closeout 478dc25 (the closure and the 12ak
  expected-values block, +178 / −0 at the matched position; 12aj_close/'s twenty-two files;
  the recount; the band computation; the new expected-nightly file; the retention file in
  the form the open check reads, shown by the reader's own rule), ledgers f13fba1 and
  b42a81f. I1 and I2 held. E1–E7 held. Eight committed brief and resume files this session,
  eight equal to the architect's copies.
R833(b) — The band for 12ak is 886–1081 s: ±10% of 983.400 s, the mean of the last four
  standard gates on this host state (963.33, 977.54, 1017.85, 974.88), rounded inward. All
  four were launched as units; the third is the confounded member carried under R677(f) with
  its confounder named (R827(b)). The four ran different test counts (3,594, 3,608, 3,608,
  3,601 selected), a reading beside the figure. The series stands at forty-eight. A 12ak
  gate outside the band is reported with its concurrent jobs, not adapted to.
R833(c) — The stops, counted from the rulings: four. R826(a), the open check's crash on the
  12ai retention file's form, CC's file and the architect's acceptance of it unread; R829(a),
  the architect's; R830(a), CC's; R831(a), the architect's. Pauses: one, the closeout's
  interruption between its steps 2b and 2c, nothing committed across it. The architect's
  errors this session, four, as R831(a) counts them: a file named as a reference without
  being read against its reader; a count of branches; a check's method not worked through;
  a stop condition wider than its reason. Three of the four are one kind, the kind 12ai's
  ruling named: a statement about a file or a mechanism that no one had worked through. The
  session's measured point for the estimate: one CC session (the open at 03:46 UTC on
  2026-11-23 to this wrap); no fix unit landed; one Phase A read-out, one design ruling and
  one retirement, with two gates; no standing rule; four stops, one pause.
R833(d) — Readings, no row. The closeout's six choices are accepted as made. Choice 1: CC read
  the 12ai-CLOSE brief's Section 2 whole and took the 12ai closure as its model where the
  brief named older forms to be read whole; accepted, the result checked against the 12ai
  block's element order by the architect's read of the 12ak block. Finding 1 is the pause
  of (c). Finding 4, the temp root's rotation, joins the cross-lane readings.
R833(e) — Carried to 12ak and the plan, from the closure's "Carried forward": U31's build
  under R828, with INT-l12-2's close and the row of R828(h) at its item 0; then U32–U36;
  INT-ai12-2 (Class 2, P4); the read-out R819(k) orders before the freeze; the stale restart
  text, HK-ARCH's (R820(e)); R807(d)'s first and third items; the tools items, the retention
  reader's filter among them (R832(e)); CLAUDE.md's two lines on the retired backfill script
  and the three held files, each open with the PI (R832(f)); the kept clones; the
  cross-lane readings for dgx-infra and what is owed between lanes; the 2026-11-23 and
  later nightlies against 12aj_close/expected_nightly_20261123.md. This ruling states no
  standing rule: the id list, the glosses file and STANDING_RULES.md are untouched at
  12ak-OPEN's item 0, asserted by content.
R833(f) — The lane line (sha256 68c454f9f46e9261e9ba6a63ec86308a5d211e4aae3284b29985513e16d19227,
  8,510 bytes, 10 lines, ~/scratch/12aj-close/lane_line_12aj.txt) is approved on the condition
  above, its fifth line's closing mark kept as the form has it. First verify the file's
  sha256 and quote its fifth "+" line whole from the file, its code marks shown. If it is the
  line the closeout report quotes — its "next:" clause running from 12ak-OPEN through U31's
  build under R828 and U32–U36 to the freeze, the tag and Run 7 with no words missing — apply
  it: replace lines 41–45 of ~/claude-config/primer.md (which must equal its five "−" lines,
  taken from primer.md itself) with its five "+" lines, applied from the file, not from a
  paste; commit primer.md with any uncommitted hook row ("ledger" form, trailers, the row's
  exact timestamp, foreign rows counted from the diff and named by hash); push; level. If the
  line differs in the file, STOP before anything is applied and report the line as it
  stands; the architect then rules its text.
R833(g) — 12ak-OPEN checks claude-config at the commit the wrap leaves (the lane-line commit, or
  a child carrying only hook rows, reported), level and clean but for other lanes' hook rows.
  Its item 0 writes this ruling with transcribe_ruling.py as the next block (Block 231) and
  copies lane_line_12aj.txt into docs/session-reports/session-12/12aj_close/, with r833.txt
  beside it; no standing rule, the three rules files untouched by content. It runs
  session_open_check.py and the steps R747(b) keeps explicit, a light-check day's health read
  among them, against the "Expected values at session-12ak open" block, the recount by
  12ai_close/recount_12ai_close.py (289; 39 done 35); reads the 2026-11-23 and every later
  job run before it against 12aj_close/expected_nightly_20261123.md; the gate by the wrapper
  as a unit, against 886–1081 s, its references 12aj_close/collected_ids_12aj_close.txt and
  durations_12aj_u31r.txt. Its brief is committed at its item 0 as brief_12ak_OPEN.md
  (R784(g)(v)), in 12aj_open/brief_12aj_OPEN.md's form. Then U31's build.
R833(h) — Session 12aj closes now. After R833(f) has landed, run /wrap; this ruling authorizes
  /wrap's own commits and pushes and nothing else. The project primer and the global primer
  record the session as the lane line states it. Lane status: closed clean; next, 12ak-OPEN.
  Report the lane-line commit's hash and parent, the fifth "+" line as quoted from the file,
  the wrap's verdict, and the archive command to be run after /exit.
===== END r833.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ak-OPEN] — session 12ak open: pre-check (the 12aj close and wrap
  claims against disk; the between-session readings: the health job's schedule, the
  service, the eight kept scratch clones, the three held files, the lane-model list),
  the scheduled-job reads from the 2026-11-23 nightly on, item 0 (R833 as the next block
  by transcribe_ruling.py; the 12aj lane-line copy; no standing rule; this brief
  committed as pasted), the reference files read against the open check's readers,
  session_open_check.py plus the explicit steps, the gate as a unit against 886–1081 s,
  the evidence in a commit of its own.
PURPOSE: Open refactor session 12ak on origin main and leave a verified base for U31's
  build. Mixed: two docs commits, git, one standard pytest gate. No engine, test,
  script, spec, codebook, rules-file or tools edit. No live write. No model call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  A fresh CC session.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ak_open, launched
  by docs/session-reports/tools/launch_gate.sh at step 3e, and nothing else of systemd.
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 231 appended by the tool, nothing
  else); docs/session-reports/session-12/12aj_close/ (r833.txt and lane_line_12aj.txt at
  item 0; the job-read files at step 4); a new directory docs/session-reports/session-12/
  12ak_open/ (brief_12ak_OPEN.md at item 0; gate_12ak_open/, its two side files and
  between_sessions_read.txt at step 4); ~/scratch/12ak-open/ (new); the claude-config
  ledger (one commit per evidence-engine commit); git push on both repos; one standard
  gate.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12aj for 12ai
  and 12ak for 12aj (so: every file already in 12aj_close/ and every earlier close or
  open directory; ~/scratch/12aj-*/ read and copied from, never edited); the three rules
  files; CLAUDE.md, its lines 613–614 included (open with the PI, R832(f)); the eight
  kept clones of V6 (named and tested from outside; not entered, and no git command run
  inside one, R822(e)) and every other entry of ~/scratch (nothing deleted, moved or
  cleaned; none entered except where a step names it); the three held files of V7
  (hashed where they lie; not copied, not quoted, not committed); every home folder of
  another lane (not read, and not named in this brief or in any file this open
  commits); the health job, its script, its schedule and every file of dgx-infra (read,
  never edited); ollama.service (read by systemctl show; no restart, no stop, no pull,
  no model call).

PATHS: in this brief a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/, and a tool is named by its full path under
  docs/session-reports/tools/. ~/scratch names are written whole.

FORM (R784(g)(iv), R833(g)): docs/session-reports/session-12/12aj_open/brief_12aj_OPEN.md
  (sha256 9ee21bdad33f6602f2488f36b66925c2e284ae21e047e057184a0df1fa08295a, 603 lines) is
  this brief's form. It is written on 12ai_open/brief_12ai_OPEN.md (sha256
  f7e8501a259e7b4f9d3cb7e06e0236216707ee65ab9f3d9e9430de111d929302, 557 lines), that on
  12ah_open/brief_12ah_OPEN.md (sha256
  3ed2db46ae90ece0d63f4081670bfa49a02c4994149b65ea25111daded860bd8, 603 lines), that on
  12ag_open/brief_12ag_OPEN.md (sha256
  6cb11d640e5eacbcfaafaab176b8a44b285f7c77efdf41e7567f51365b6df573, 422 lines), and that
  on 12af_open/brief_12af_OPEN.md (sha256
  d6f66cff023f65eb1e59944a06c9c51e3cf72490ccb2237818e07307b6ea6d5f, 430 lines), which
  holds the steps' full text. Verify the five hashes and read the five Section 2s whole
  before step 0. Each step below is the step of the same number, 12af's text read through
  12ag's deltas, then 12ah's, 12ai's and 12aj's, with this brief's values in place of
  theirs; this brief states only what differs. Quote the step before running its
  counterpart. The record of the 12aj open is the model for each file this open writes:
  item 0 46339bebf2a63e981fd9a94c2dc2fbc374e46661, its resume
  12aj_open/brief_12aj_OPEN_R1.md (sha256
  e169195ce7a76830b48f15ec59b0b0049add464d98d96a114cf2d5e85d469fe9), evidence
  cd6f9a895cae052bd89d7d871bbcd759014dbd97, and ~/scratch/12aj-open/. Where a form and
  this brief disagree, this brief governs; where either disagrees with a tool or the
  record, the tool and the record govern and the difference is a finding (R732(a)). The
  deltas from 12aj's brief:
  D1. One ruling, R833, and no standing rule, as 12aj's D1. The three rules files are
      asserted untouched (2e).
  D2. One earlier CC session is read at 0f (V3). The architect knows of no CC session of
      this lane between the 12aj wrap and this open.
  D3. Job reads: the 2026-11-23 nightly, then every pair after it. Each date gets its
      own files. 12aj_close/ already holds 2026-11-23's two health files (read at the
      closeout); they are not written again, and for that date step 1 writes the two
      nightly files only. 2026-11-24 to 2026-11-28 are Tuesday to Saturday (a light
      check is expected each day); 2026-11-29 is a Sunday (a full sweep). No line of any
      log is predicted here.
  D4. 0h keeps 12aj's (i), (ii), (iii), (v) and (vi), each with this brief's values.
      (iv) is the eight kept clones, from outside; 12aj's read of the fifty-three
      removed paths falls away (measured at the 12aj open, R826(d)). (vii) is narrowed
      and written to a file of its own that is never committed. (viii) is added: the
      three held files, hashed where they lie.
  D5. The job-read files and r833.txt go to 12aj_close/, as 12aj's went to 12ai_close/.
  D6. I1 as 12aj's D6: "clean" for claude-config means clean but for other lanes'
      uncommitted hook rows (R654(d), R833(g)).
  D7. The engine tree changed in 12aj, once, at
      30b7f16ed676cbd204ac3a3dc11b1551e89484cf. Every comparison 12aj's brief made
      against 7fad72a's tree is made here against 30b7f16's (R8), and the nightly's
      expected file is 12aj_close/expected_nightly_20261123.md (R10).
  D8. Task-only, for this open (3a, 3b). Health is a reading at every step of the form,
      and step 1a is the read. If the latest date read in step 1 is a light-check day,
      the config of 3a holds no "health" key: the tool then prints its SKIPPED line for
      that section and nothing else of it (R11), and that one SKIPPED line is expected
      and reported. Reason (R14): the section counts lines beginning "Testing ", and a
      light check writes none, so on such a day it would read an older sweep's lines.
      If the latest date is a sweep day, the config holds the key as 12aj's did, and a
      failure of the health section alone does not stop the run: it is reported with
      its output and the run continues on step 1a's read.
  D9. New step 3a2, from the 12aj open's stop (R826(a)) and its resume's R1: each
      reference file the config names is read against the tool's reader for it before
      the tool is run.
  D10. The retention reference is 12aj_close/retention_close.txt (R13), not the 12ah
      file the 12aj resume used. 12ai_close/retention_close.txt is not a reference for
      anything.

TIMING: valid from issue. At issue the architect's clock read 04:23 UTC on Sunday
  2026-11-29, before that day's window. Valid outside the day's window (R812(a)):
  09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC on Sunday, by UTC day. If the
  clock at step 0 is inside a day's window, or within 30 minutes before one opens, STOP
  at once, write nothing and say so. The gate must exit before the next opening of a
  day's window: if step 3e cannot launch by 30 minutes before that opening, the hold
  included, STOP before 3e and report; item 0 stands. (Run on 2026-11-29 before 06:30
  UTC, that opening is 07:00 UTC that day and the launch bound is 06:30 UTC. Run after
  10:35 UTC on 2026-11-29, the opening is 09:00 UTC on Monday 2026-11-30 and the bound
  08:30 UTC that day.) If the clock reaches 15 minutes before an opening with a commit
  pending, hold with the work on disk uncommitted and resume after 10:35 UTC, as the
  form's TIMING. The dates of D3 are read from the logs, never from this paragraph.
  Block 231's transcribed date is the item-0 commit's UTC date, read at commit time
  beside the day boundary (R775(a), (d)); its made date is the ruling's own, 2026-11-23.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12aj-CLOSE closeout report and the wrap, as R833 quotes them in Section 1):
    the closeout is 478dc25, its parent item 0 bc42a1f; the plan e8e5cc45…3686, 3,617,249
    B, 21,911 lines; 289 rows (94 / 59 / 136, 0 unclassed), dated lines 39 with 35 done;
    six-cell INT- rows 215 / 215, in 0, out 0; the band 886–1081 s; the lane line's
    sha256, bytes and lines (V2).
  READ (the architect's clone of origin at 478dc256bc9a932e67d1f0dad59d17859cd80fc8,
    2026-11-29 04:25 UTC; to be re-read on the box, not trusted):
    R1. docs/plan/ENGINE_REFACTOR_PLAN.md: sha256
        e8e5cc45c185ec7ffb8e21bd9631e1cc396a061063fa95fefcdee545099c3686, 3617249 bytes,
        21911 lines; last line "The decision log in this file ends at R832."; last block
        230 (its header at :21839); no "**Block 231.**"; 187 lines begin "The decision
        log in this file ends at R" (counted by grep on that prefix at line start).
    R2. "Expected values at session-12ak open" starts at plan line 6225 and its list of
        first items ends at 6263. It is the expected-values source for this open; read
        it whole at 0c. This brief repeats a value from it only where the value gates a
        stop.
    R3. Rules files: docs/plan/STANDING_RULES.md
        d56dbdaeafb3659527cb77e1e81744eb01dadbe871fd96944104bb9e01b7e3ff;
        docs/plan/standing_rules_ids.txt
        a28da0611e1a4d62cbc8185ff89df22d2df7a2a37340da0eb164dec678e75257;
        docs/plan/standing_rules_glosses.json
        7f7374b25f7efd2c1df97cfbe3fb9b828c7fec5bce4e948d751cec08a4fa72ed (47 entries).
    R4. 12aj_close/ holds 22 files. None is named r833.txt or lane_line_12aj.txt. Its
        dated job-read names are 2026-11-23's: health_job_20261123.txt,
        health_journal_20261123.txt, nvrm_this_boot_20261123.txt,
        nvrm_this_boot_20261123_read.txt and earlyoom_grep_20261123.txt. It holds no
        nightly_ or nightly_ids_ file for any date. The names of record for a nightly's
        two files are 12ai_close/nightly_20261122.txt and nightly_ids_20261122.txt.
        12aj_open/gate_12aj_open/ holds 19 files, with gate_launcher_stdout.txt and
        hold_snapshot.txt beside it. No 12ak_open/ exists.
    R5. Six-cell "| INT-" rows in the plan: 12aj_close/r510_12aj.txt reads "dccc546:
        215; bc42a1f: 215; rows in 0 []; rows out 0 []", its method line "lines starting
        '| INT-' with six ' | '-separated cells, as 12ai_close/r510_12ai.txt's method
        line". The architect's count by that method at 478dc25: 215.
    R6. Block 223's header (R825, one wrap ruling with its lane-line copy; plan :21272)
        reads "in its own commit with the lane-line copy and the brief file it orders"
        and names its report "on the PI's word "wrap" (R824(c)) and the 12ai-CLOSE
        closeout report (item 0 `<full hash>`; closeout `<full hash>`)". R833's STATUS
        has the same shape with a longer first clause: "on the PI's words "Wrap after
        this evidence commit" (R832(b)) and the 12aj-CLOSE closeout report (item 0 …;
        closeout …)". Block 223 is the model for that clause (2b).
    R7. 12ai_close/recount_12ai_close.py (sha256
        6f8595520de10e9df3988f3fbad30a248bb89d1ba5a74bcf6684b35401d5d3a0) gives its usage
        in its docstring: ten plan arguments, "the first nine files are `git show
        <commit>:…` of the plan", the tenth docs/plan/ENGINE_REFACTOR_PLAN.md; "Writes
        recount_12ai_close.json beside itself and prints it." Its committed JSON is
        7f1de39c4b6e1f09c60e904db1c66336d9a5efdcca34f92fc5d86b775f8f0f00.
    R8. On engine tests scripts analysis review_specs: git diff --stat 30b7f16 HEAD is
        empty; from dccc546, "3 files changed, 6 insertions(+), 241 deletions(-)"; from
        977c499, "21 files changed, 1288 insertions(+), 362 deletions(-)"; from f4a5586,
        "104 files changed, 7867 insertions(+), 677 deletions(-)". 12aj_close/ holds
        diff_engine_since_dccc546.txt, diff_since_977c499.txt and diff_since_f4a5586.txt;
        the first line of each begins "#" and carries the time and HEAD of its read, so
        a comparison is of the lines after it.
    R9. The tools at HEAD, each under docs/session-reports/tools/: launch_gate.sh
        a1d771d88d684504193c1d4d52950988dccebc2b2a06ef13df38e1d1fb2ad2c9; run_gate.sh
        be60c31fff5edc3997b00211e517a93d31f2f0f6b47b3ca44f2e3fb1a24f9327;
        transcribe_ruling.py
        18f69e20f143c48215f80285fa81369d8d67c4c453a69d8e8002e40366457151;
        session_open_check.py
        49acf8aad11dfcf4195bfbc05dae7a0836c17e22c3d132f04580fe685ac8b5e4. Each equals
        the value 12aj's brief gave at its R9. launch_gate.sh's usage line:
        "launch_gate.sh <evidence_dir> <session_name> <ref_ids|-> <ref_durations|->
        [selection...]   (from the repository root)".
    R10. 12aj_close/expected_nightly_20261123.md is
        b5be8313c0de1daf642db44c8c46a8a6f0af4613a0748401004b442712fa4344;
        12aj_close/collected_ids_12aj_close.txt holds 3,601 lines
        (60bd687a3dbb847c4b2fac55d992bc83e1f7839b29a82bfc6b93314b1757be79);
        12aj_close/durations_12aj_u31r.txt is
        f92db7368112066dba4c6ea98eca11fe5a0c98a552322ca884ccf168c71802a3. The gate of
        record on this tree, 12aj_U31R/gate_u31r/gate.log: "3600 passed, 17 deselected,
        1 xfailed, 2 warnings in 972.46s"; its gate_wall.txt "wall: 974.876594091 s".
        git ls-files lists 55 files named brief_*.md.
    R11. session_open_check.py's docstring: "usage, from the repository root:
        session_open_check.py <expected.json>" and "a section the file omits is not run
        and is printed as SKIPPED". Its loop: "if s in E:" runs the section, "else:
        print(f"SKIPPED   {s}: not in the expected file")", and the SKIPPED branch does
        not touch the mismatch count. It names fourteen sections. No file named
        expected_12*.json is committed; one committed expected-values config exists,
        12aa_SETUP/open_expected_validation.json (R817(g)), and no value of this open
        comes from it.
    R12. 12aj_close/host_state_close.txt:73–75. Line 73: "ollama.service
        ExecMainStartTimestamp=Mon 2026-11-16 00:06:51 UTC; MainPID=3633749;
        NRestarts=0; RestartUSec=10s; OLLAMA_KEEP_ALIVE=30m". Line 74, the health job's
        crontab line: "0 7 * * * /bin/bash /home/ankitsarin/scripts/ollama_health_check.sh
        >> /home/ankitsarin/logs/ollama_health_cron.log 2>&1". Line 75, its script's
        sha256 42c11f18ba8d3411b79196cc7c39c893ed67331669fc9cc7fa1ae058cd7de50b.
    R13. The reference files a section of the tool parses, each read against its reader
        by the architect, the reader's rule run on the committed file:
        (a) retention: the reader skips a line when "l.startswith("#") or " MATCH" not
            in l", then runs "s, p, _ = l.split()", and takes p as it stands when it
            begins "/" or "data/" and otherwise joins it to the config's root.
            12aj_close/retention_close.txt (sha256
            5a010fa7ca3512b453c49430122ae87d4b364ec5a26153e35ca4be9fe4ea2a95, 29 lines):
            the rule takes lines 2–24 and no other, twenty-three lines, each of three
            tokens; eight paths are relative, ten begin "/", five begin "data/". Line 25
            is "# total: 23 MATCH / 0 MISMATCH"; lines 27–28 are "requests: 10 of 10
            equal" and "responses: 53 files; name-equal 53/53; committed-equal 53/53".
            Its lines 2–24 equal 12ah_close/retention_close.txt's lines 2–24 by diff,
            the file the tool read without a fault at the 12aj open (R827(a)).
        (b) nightly: the reader takes the expected file's table rows by the pattern
            "^\| ([^|]+?) \| (.+?) \| [^|]* \|$", then the first back-ticked text of
            the cells keyed "Collection line", "Summary line" and "Exit-code line", a
            key beginning "Ollama journal" holding two HH:MM times joined by an en dash,
            and a key holding "lock file" whose cell holds a date and time. Run on
            12aj_close/expected_nightly_20261123.md it yields "collected 3618 items / 17
            deselected / 3601 selected"; "3600 passed, 17 deselected, 1 xfailed, 2
            warnings"; "pytest exit code: 0"; 09:00 and 09:25; "2026-07-27 23:22:08".
        (c) pins and dbchecks compare their reference whole, as text, with the script's
            output: 12aj_close/pin_tuples_close.json
            (aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f) and
            12aj_close/dbchecks_close.txt
            (3115799c58ba229e5cc78c08088064ca99827650769494d97ec8464966ec6763). The
            probe_scratch and stage sections take their values from the config and
            read neither close file.
    R14. The health reader: "tests = [l for l in open(p, …) if l.startswith("Testing
        ")][-v["models"]:]", then a count of those holding " OK ". The light check's
        dated log, quoted whole in 12aj_close/health_job_20261123.txt, holds no line
        beginning "Testing ". The sweep's lines are in the cron log of R12's line 74:
        12ai_close/health_job_20261122.txt reads "From
        /home/ankitsarin/logs/ollama_health_cron.log" and "models tested: 20". The
        light/full script's lines are as 12aj's R13 quotes them.
    R15. The three held files, as the 12aj closure states them (plan :6149):
        between_sessions_read.txt
        7fd1a1724e3aa88b8cf341fba87a40f1f33de742849a1ffca44a0987d62d462b, 22,029 B, 311
        lines; crontab_l.txt
        2dad51473c9562ec38ecee8333cc22b75ab33cdbf37f0d87271abe47ca02fdca, 827 B, 8
        lines; timers.txt
        5924d33a780362a7c08d430d3cea96d8a96cf40bfcc7d445b83b7c2727f2126e, 4,788 B, 39
        lines. Block 229 (R831, plan :21798) gives the same timers.txt hash. The 12ak
        block (plan :6258) abbreviates it "5924d33a…813d", which does not agree with
        the other two places.
  READINGS FROM OUTSIDE THE CLONE (unified plan v108 and R833; INFERRED by source; each
    is the value an item below is checked against):
    V1. claude-config after the 12aj wrap: 6497c1dbbe3354afab33ff20c52a8faa55206abf (the
        12aj lane-line commit), parent b42a81f5681b685a368b73dcaa23f2386095b3ff.
    V2. ~/scratch/12aj-close/lane_line_12aj.txt: sha256
        68c454f9f46e9261e9ba6a63ec86308a5d211e4aae3284b29985513e16d19227, 8,510 B, 10
        lines. Since the wrap applied it, its five "+" lines equal
        ~/claude-config/primer.md 41–45.
    V3. CC session 527b4e1f-2af1-4800-923c-95d27e1f35a2 (12aj; opened 2026-11-23 03:46
        UTC; wrapped CLEAN-TO-EXIT, exited, archived). Its first and last entry and its
        archive state are read from the record, never from this line.
    V4. The last jobs read before this open: the 2026-11-22 pair at the 12aj open, and
        the 2026-11-23 health job at the 12aj closeout. The 2026-11-23 nightly had not
        run at that read.
    V5. ollama.service as R12's line 73 gives it; Ollama 0.21.0; nothing resident at
        the closeout.
    V6. ~/scratch: the four 12aj directories (12aj-open/, 12aj-u31a/, 12aj-u31r/,
        12aj-close/) beside those present at the 12aj open and retained/; the eight
        kept clones 12ai-open/recount, 12ai-u41b/clone, 12ai-u30b/clone,
        12ai-clna/clone, 12ai-close/recount_clone, 12aj-open/recount, 12aj-u31r/clone
        and 12aj-close/recount_clone.
    V7. The three held files, not published: ~/scratch/12aj-open/between_sessions_read.txt,
        ~/scratch/12aj-u31r/crontab_l.txt and ~/scratch/12aj-u31r/timers.txt, at R15's
        values.
    V8. At the 12aj open, deepseek-r1:32b was not in the Evidence Engine block of
        dgx-infra's scripts/ollama_lane_models.txt, the file unchanged since
        b5af93d854060402a33bdf767adfa0ff286d8dbe (R826(d)). Whether that has changed is
        not known to the architect; 0h(vii) reads it.
  INFERRED — BLOCKING (verify before anything downstream; false = STOP):
    I1. claude-config HEAD is V1's commit, or a descendant acceptable under R663(b) and
        R833(g): level, clean but for other lanes' uncommitted hook rows, no row of this
        lane missing, and primer.md lines 41–45 equal to the lane line's five "+" lines.
    I2. The CC session of V3 is exited with no running process, nothing of this lane
        survives it, and no CC session of this lane has a record entry between that
        session's last entry and this open's first. A session found in that interval is
        reported with its id, first and last entry, and = STOP before step 1.
    I3. Every nightly from 2026-11-23's on ran on a HEAD whose engine tree (R8's five
        paths) equals 30b7f16's (reflog method with the lock line, R779(c)).
    I4. transcribe_ruling.py --append only appends: the plan's "−" count is read from the
        numstat and matched to zero, never assumed (R766(c)).
    I5. The health job still loads models on Sunday by UTC only, from 07:00 UTC, as
        R813(b) measured: read at 0h from its schedule and script. False if models are
        loaded on any other day, or a sweep can start outside 07:00–10:35 UTC. A changed
        script hash or crontab line with I5 still true is a finding, not a stop.
    I6. evidence-engine HEAD is the 12aj closeout commit, clean and level, and no ref of
        the repository moved between the closeout's push and this open.
    I7. Read on the box by each reader's rule (3a2), the two parsed reference files give
        what R13(a) and R13(b) state.
  INFERRED — expectation (report a mismatch, continue):
    E1. ~/scratch/12aj-open/ still holds expected_12aj.json, expected_12aj_r1.json,
        block223.json and the item-0 and step-4 checks. If one is gone, the committed
        evidence and the tools' docstrings govern, and what was missing is named in the
        report.
    E2. The recount's JSON is byte-equal to the committed one (R7).
    E3. Each health job of 2026-11-24 to 2026-11-28 ran as a light check: three GET
        requests, no load, "Mode: light" in its log. If the 2026-11-29 job has run, it
        ran the full sweep, held no FAIL and did not stand down on the lock. New
        NV_ERR_NO_MEMORY lines, if any, fall inside a sweep's window (55 this boot
        before them, the last 2026-11-15 07:03:19 UTC). A light check that reports a
        lane model missing is quoted whole.
    E4. The gate lands inside the band beside surgical-cv's uvicorn only, with no hold.
    E5. The host's four band values (kernel, Python, libsqlite3-0, NVIDIA driver) equal
        12aj_close/host_state_close.txt's. If one differs the band series restarts:
        report it before the gate and do not match.
    E6. The eight kept clones of V6 are present.
    E7. ollama.service reads as V5 states it, and the five digests equal the 12ak
        block's.
    E8. No file of this open's steps is read from a clone of evidence-engine under
        ~/scratch other than the one this open makes at 3c.
    E9. The three held files read at R15's values, timers.txt at the hash ending 126e.

CONTRACT (steps, in order; evidence under ~/scratch/12ak-open/):

  STEP 0 — Pre-check (read-only). The form's 0a–0h, with:
    0a. Every 09:00 nightly from 2026-11-23's on, and every 07:00 health run after
        2026-11-23's (V4). EXPECTED on 2026-11-29 before that day's window: the
        2026-11-23 nightly and the 2026-11-24 to 2026-11-28 pairs; the 2026-11-29 pair
        only past 10:35 UTC that day, and a later day's only past 10:35 UTC that day. A
        nightly that should exist and cannot be found = STOP. A health run that is not
        where the earlier ones were is a finding.
    0b. HEAD 478dc256bc9a932e67d1f0dad59d17859cd80fc8 and its parent
        bc42a1fb58d623ef59149eb75f364f9de23dfb1e, each proved by cat-file -e; clean;
        fetch; 0 0; one worktree (I6). git diff --stat 30b7f16 HEAD on R8's paths empty.
        Before this step's own fetch, 0h(v) is read. A commit on the closeout, or any
        other mismatch = STOP.
    0c. R1–R5, R7–R12, R14 and R15's three plan lines. The directory listings are read
        and printed, not asserted. A name step 1, 2 or 4 will write that already exists
        = STOP (nothing is overwritten); by D3 this open writes no health file for
        2026-11-23.
    0d. claude-config (I1, V1): the form's reads, with both hashes of V1 proved by
        cat-file -e and git log 6497c1d..HEAD, every commit named by hash and lane and
        classed: this lane's or another's ledger rows only; another lane's committed
        change under R663(b); anything else. This lane's ledger-row count is printed, as
        a reading.
    0e. The lane line (V2): the file's sha256, bytes and lines, and its five "+" lines
        against ~/claude-config/primer.md 41–45, taken from primer.md itself. Then
        primer.md line 45 printed whole with its code marks visible.
    0f. Leftovers (I2, V3): the session, with its first and last entry and archive
        state from the record; the record searched for any session of this lane after
        its last entry. No user unit named gate-* is loaded. A running process of that
        session, a loaded gate-* unit, a session I2 does not allow, or a survivor of
        this lane = STOP, reported, not killed. Other lanes' are readings.
    0g. ~/scratch's top-level listing, printed (V6; an entry V6 does not account for is
        a finding); ~/scratch/12aj-open/'s and 12aj-close/'s listings (E1); the temp
        root; the project primer's 12aj block.
    0h. The between-session readings (read-only), written with each command and its
        timestamp to ~/scratch/12ak-open/between_sessions_read.txt, in the form of
        12ai_open/between_sessions_read.txt, (vii) and (viii) apart:
        (i) The health job (I5): as 12aj's 0h(i), against R12's lines 74–75.
        (ii) The snapshot timer, as the form's. A reading.
        (iii) ollama.service (E7), as the form's, against R12's line 73.
        (iv) The clones (E6, V6), from outside only: for each of the eight kept clones,
            that its path exists and is a directory, by a test and stat, nothing listed
            beneath it and no git command with it as working directory or -C target.
            Printed: how many of the eight are present, and any that is not, named.
        (v) The refs (I6), read before 0b's fetch: in ~/projects/evidence-engine,
            .git/FETCH_HEAD's mtime and content; the reflogs of HEAD, main and
            origin/main with dates; origin/main equal to HEAD. A ref not at 478dc25, or
            a reflog entry later than the closeout's push that moves a ref = STOP. A
            later entry that moves nothing is quoted as a reading.
        (vi) How this open's config is supplied (R11): quote session_open_check.py's
            usage line; state whether ~/scratch/12aj-open/expected_12aj_r1.json exists,
            with its sha256. This open builds its own file at 3a and passes it by
            path; the 12aj file is read as a shape model only, and no value of this
            open comes from 12aa_SETUP/open_expected_validation.json.
        (vii) The lane-model list (V8), a reading, no stop, written to
            ~/scratch/12ak-open/lane_models_read.txt and to no other file: the sha256
            of dgx-infra's scripts/ollama_lane_models.txt; the lines of its Evidence
            Engine block and of no other block; whether deepseek-r1:32b is among them;
            the last commit of dgx-infra that touched the file (full hash, commit date)
            and whether the working copy of that file differs from it. This file is
            not copied or committed at step 4.
        (viii) The three held files (V7, E9): for each, sha256, bytes and lines, by
            sha256sum and wc where it lies. Nothing of their content is printed. A
            value that differs from R15's is reported with both values. No note is
            written to the plan by this open.

  STEP 1 — The scheduled-job reads (read-only). The form's 1a–1b for each date 0a found,
    earliest first, written under ~/scratch/12ak-open/ in R4's names (D3: for 2026-11-23
    the two nightly files only); one nvrm_this_boot_<read date>_read.txt for the whole
    open. Models: for a light-check day, 12aj_close/health_job_20261123.txt and
    health_journal_20261123.txt; for a sweep day, 12ai_close/health_job_20261122.txt and
    health_journal_20261122.txt; for a nightly, R4's two. Quote each model's header
    first.
    1a. Health (readings): as the form's, the NV_ERR_NO_MEMORY count against 55, and
        model loads outside the health windows counted from the 12aj session's last
        entry as read at 0f. The file's header says which form ran (E3). For a sweep
        day also: the log's own mode line, quoted; the number of models tested, beside
        the twenty of 2026-11-22; each new NV_ERR_NO_MEMORY line with the load beside
        it. The log holds no lock line (R693(d)); none is looked for.
    1b. Nightly (governed): line for line against 12aj_close/expected_nightly_20261123.md
        (R10), that date in the log and durations names; ids as a set against
        12aj_close/collected_ids_12aj_close.txt, 0 / 0 (R655(b)); the HEAD each ran on,
        named, and its engine tree compared with 30b7f16's (I3).
    A nightly mismatch on any date, or I3 false for any date, = STOP before step 2, both
    values and the date reported. Do not adapt.

  STEP 2 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). The form's 2a–2f as 12aj ran them. One model for all of it,
    quoted before each counterpart is composed: the 12aj open's item 0,
    46339bebf2a63e981fd9a94c2dc2fbc374e46661 (Block 223: one wrap ruling, its lane-line
    copy, the brief file, the check, the ledger message).
    2a. 12aj_close/r833.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP.
    2b. ~/scratch/12ak-open/block231.json in block223.json's key set (E1): transcribed =
        the commit's UTC date; item "item 0 of the 12ak-OPEN brief"; made_by PI;
        made_date 2026-11-23; session 12aj; report as R833's STATUS names it, whole —
        the PI's words "Wrap after this evidence commit" (R832(b)) and the 12aj-CLOSE
        closeout report (item 0 <full hash>; closeout <full hash>) — the hashes in
        backticks in Block 223's form (R6); report_short the same with short hashes;
        sentence model, followed "12ak-OPEN brief"; prev_ends R832; "beside" in Block
        223's words (R6), read from block223.json or from Block 223's header, not from
        this line. Render the block to stdout and compare its header's element order
        with Block 223's. If the tool refuses the report clause, or the rendered header
        does not read as one sentence, STOP before --append and report the render.
        Otherwise --append.
    2c. cp ~/scratch/12aj-close/lane_line_12aj.txt into 12aj_close/; sha256 equal to
        0e's.
    2d. 12ak_open/brief_12ak_OPEN.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AK-OPEN line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported.
    2e. The item-0 check, as the form's, with: the last line "The decision log in this
        file ends at R833." once; the "ends at" lines counted before (R1's method) and
        after, every earlier one kept; the plan's line count the prior count plus N, N
        read from the numstat; r833.txt equal to 2a's; the three rules files of R3
        byte-equal to HEAD's (R777(b), R833(e)); six-cell INT- rows counted by R5's
        method before and after, 215 and 215; the staged set exactly the plan,
        r833.txt, lane_line_12aj.txt and brief_12ak_OPEN.md.
    2f. As the form's. The ledger message is built from the diff (R801(f)).

  STEP 3 — The session-open check, the explicit steps and the gate.
    3a. ~/scratch/12ak-open/expected_12ak.json in expected_12aj_r1.json's shape (E1,
        0h(vi)): repos at the 2f commits and their parents; the post-item-0 plan values
        and the three rules files at R3's hashes; every reference file 12aj_close/'s, as
        the 12ak block names them, the retention reference 12aj_close/retention_close.txt
        with a match count of 23 (D10) and the root the model file gives; nightly at
        the latest date read in step 1; health by D8 (no key on a light-check latest
        date; on a sweep latest date, the key with "models" the number that date's log
        tested, as read at 1a); the Ollama service start as read at 0h; cc_sessions
        with the id of V3 and its window as read at 0f. Every value from the 12ak
        block, a 12aj_close/ file or this run's own measurements. Quote the file, and
        print its diff of keys against the model's.
    3a2. The references against their readers (D9, I7), before the tool is run. For
        each file path the config names, state from the tool's code whether a section
        compares it whole or parses it. For the retention reference, apply the
        reader's two lines of R13(a) and print each line taken with its line number
        and token count. For the expected-nightly file, apply the reader's pattern and
        lookups of R13(b) and print the five values. EXPECTED: R13(a) and R13(b) as
        stated. A line the reader would fail on, a line count other than twenty-three,
        or a lookup that finds nothing = STOP before 3b, the line quoted. A file the
        tool parses that R13 does not name is read the same way and reported; a line
        its reader would fail on = STOP before 3b.
    3b. As the form's, whole, on expected_12ak.json, its output by redirect to a file.
        EXPECTED: exit 0, RESULT: PASS, and no SKIPPED line but D8's one on a
        light-check latest date. A crash in any section = STOP, the traceback and the
        line it failed on reported (R763(c)). A failed section other than health stops
        as the form's; health by D8.
    3c. Recount (R7), in a scratch clone made by this step under ~/scratch/12ak-open/,
        with the ten arguments its docstring names, the tenth the plan at the 2f
        commit. EXPECTED: rows 289, 94 / 59 / 136, 0; 39 with 35 done; expected_holds
        true; E2. Rows other than 289, or dated lines other than 39 / 35, = STOP before
        the gate.
    3d. R510 at this open: the six-cell INT- rows at 478dc25 and at the 2f commit by
        R5's method. EXPECTED 215 and 215, in 0, out 0, no class or package move;
        written to ~/scratch/12ak-open/r510_12ak_open.txt. Another value = STOP before
        the gate.
    3e. The gate, as the 12ak block's gate bullets state it, by
        docs/session-reports/tools/launch_gate.sh from the repository root (R9's usage
        line): evidence_dir ~/scratch/12ak-open/gate_12ak_open/, session_name 12ak_open
        (its home is the transient user unit gate-12ak_open, no memory cap; never a CC
        background task), ref_ids 12aj_close/collected_ids_12aj_close.txt, ref_durations
        12aj_close/durations_12aj_u31r.txt, no selection. The model is the 12aj open's
        step 3e and its record, 12aj_open/gate_12aj_open/ with gate_launcher_stdout.txt
        and hold_snapshot.txt beside it. One wait on gate_rc.txt, its pid reported.
        Report at launch what the launcher prints. EXPECTED: the 12ak block's counts
        line for line (3,600 passed / 1 xfailed / 17 deselected, collected 3,618,
        selected 3,601; R10's gate line); exit 0; ids 0 / 0; the unit's start line in
        the user journal; no model load in the gate's journal window; wall time inside
        886–1081 s — outside it, reported with the concurrent jobs named, not adapted
        to and not re-run (R833(b)); the nineteen files by name against
        gate_12aj_open/'s, the durations file's name apart; durations against the
        reference, any phase slower by more than 10 s named. A red, a model load in the
        window, a unit that fails or is killed, or no gate_rc.txt at the wait's bound =
        STOP before 3f, the unit's status and journal reported.
    3f. As the form's, with the 12ak block's collection figure (3,618), every other
        count of the form's 3f taken from the 12aj open's record and not from an older
        brief, and R8's diffs against 12aj_close/'s three diff files, their lines after
        the first compared by content.

  STEP 4 — The evidence commit (R731(c); model cd6f9a895cae052bd89d7d871bbcd759014dbd97).
    cp the gate's files into 12ak_open/gate_12ak_open/, the launcher's stdout and the
    hold snapshot beside it under the model's names, step 1's files into 12aj_close/
    under their step-1 names, and between_sessions_read.txt into 12ak_open/; every
    sha256 equal after; scratch untouched. lane_models_read.txt is not copied and not
    staged (0h(vii)); its sha256, bytes and lines are printed. Before the copy of
    between_sessions_read.txt, read it once for a line that names a folder or file of
    another lane which 12ai_open/between_sessions_read.txt does not already name: if
    there is one, that file alone is held out of the commit, left in scratch unedited,
    its sha256, bytes and lines reported, and the rest of step 4 goes on. The check,
    the chain, the pushes, the fingerprint compares and the ledger row as the form's
    step 4.

ACCEPTANCE GATES (each step's EXPECTED values are its gate; in summary):
  G1. Step 0 matched or stopped; every full hash proved; I1, I2, I5 and I6 verified; 0h's
      two files written; no git command run inside a kept clone; the three held files
      hashed and not copied.
  G2. Step 1: each nightly a line-for-line match on a tree equal to 30b7f16's, ids 0 / 0,
      its window empty; each health job reported as readings with its form named; the
      files written per date, none for 2026-11-23's health.
  G3. Step 2: one item-0 commit that passed 2e in one chain, one block, the rules files
      untouched; pushed, level, fingerprint IDENTICAL; the ledger row with trailers.
  G4. Step 3: I7 verified at 3a2 before the tool ran; the open check clean, with D8's
      one SKIPPED line or none; the recount at 289 with 39 / 35; R510 215 / 215; the
      gate at the 12ak block's counts, inside the band or reported outside it, the hold
      reported as taken or not needed; 3f matched.
  G5. Step 4: every copy sha256-equal to its source; pushed, level, fingerprint
      IDENTICAL; its ledger row.

OUT OF SCOPE: U31's build and every later unit. Any ruling on a finding of this open: it
  follows this open's report. CLAUDE.md's lines 613–614 and the publication of the held
  files, both the PI's. A dated note on the timers.txt hash of R15. Deleting, moving or
  cleaning any clone, record, log or database under ~/scratch, the kept clones, the test
  databases and the pytest temp root included. The tools items, the health section's
  and the retention reader's among them. The stale restart text in docs/architecture/
  and analysis/ (the HK-ARCH line's). Any file of dgx-infra, and any message to another
  lane. Any edit to the expected nightly file, either primer, the retention file, a
  recount script, or a committed read-out or brief. Killing or cleaning any process,
  unit, tmux session or worktree. Any model call or Ollama restart. /wrap.

CONSTRAINTS (task-only): the form's, with ~/scratch/12ak-open/ as the one place a helper
  may write to or delete from (R658(c)). D8, D9 and step 4's hold-out line are this
  open's only and expire with it.

FINAL REPORT FORMAT: the form's sections (0)–(8), with: in (0) the claude-config chain
  since 6497c1d, each commit with its hash, lane and class; the CC session's first and
  last entry and archive state, and the result of the search for a later session;
  primer.md line 45 with its marks; ~/scratch's top-level listing; and 0h in full — the
  health job's schedule and script hash beside R12's, the snapshot timer,
  ollama.service's values, the clone count of (iv), the FETCH_HEAD and reflog lines of
  (v) quoted, the config reading of (vi), (vii) as present or absent with the file's
  sha256 and the commit that last touched it, and (viii)'s three rows beside R15's; in
  (1) one row per date, each naming the health form that ran, a sweep's model count and
  its new NV_ERR_NO_MEMORY lines; in (2) Block 231's metadata as composed with the model
  quoted, the rendered header, and the sha256, bytes and lines of r833.txt and the brief
  file; in (3) 3a2's printed lines, then the open check's output with the health
  section's result or its SKIPPED line named under D8; in (4) what the launcher printed,
  the unit's journal start line, and the hold — the snapshot before it, the job and pid
  waited on, the wait's start and end, or "not needed" with the snapshot. Then one list:
  every path under ~/scratch that a step of this open read, with the step, and for each
  whether it lies inside a clone of evidence-engine (E8). Then findings, numbered, each
  with its quoted line, including anything in R1–R15, V1–V8 or the FORM section the box
  contradicts. Then STOP.

CONTRADICTION HANDLING: the form's, with these read for its values: a step-0 mismatch, a
  hash cat-file -e does not prove, I1, I2, I5 or I6 false, or a nightly mismatch or I3
  false under step 1 = STOP before any commit. A 2a mismatch, a render the tool refuses
  or that does not read (2b), a changed byte in a rules file, or a check that fails or
  crashes (R763(c)) = STOP before the item-0 commit. I7 false = STOP before 3b; item 0
  stands. The clock at the launch bound before 3e launches (a hold included) = STOP
  before the gate; item 0 stands. An expectation mismatch (E1–E9), every health
  reading, 0h(vii)'s and 0h(viii)'s readings and every difference from V1–V8 that no
  blocking item names are reported and the run continues. A spec premise that does not
  survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U31's build. Await the next brief or ruling in
  this session.
  STOP-12AK-OPEN

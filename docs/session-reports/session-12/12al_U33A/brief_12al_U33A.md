CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R842, PI ruling 2026-12-09 UTC; not on disk)
================================================================================

R842 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 240). The lines between the two marker lines, exclusive of the markers, are the
byte content of r842.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r842.txt: sha256 0f0cfbf5ff7fd5956cbbb74cec79795a2cfe3228364c7c3e434a414ff0fd20c5,
            8388 bytes, 102 lines, one trailing newline.

===== BEGIN r842.txt =====
RULING [evidence-engine 12al-R842] — 12al-OPEN accepted; session 12al is open; the gate's
  1000.13 s inside the band and the fourth member of the series; the host's reboot a reading;
  the shared log directory is not another lane's place; the record of claude-config's foreign
  commits; readings; the PI's words: "after its report, U33's Phase A (12al-U33A)"; no
  standing rule
STATUS: PI ruling, 2026-12-09 UTC, session 12al, on architect recommendation, on the PI's
  words "after its report, U33's Phase A (12al-U33A)" and the 12al-OPEN final report (item 0
  44695ed9df242cae40dcb7241b589ab579216f19; evidence
  51b907ae8970ff9cdba6d80a0bea8259527d4962). Transcribe at item 0 of the 12al-U33A brief
  below, by transcribe_ruling.py, in the block after R841's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12al-OPEN final report, quoted; wrapped lines joined): "Nothing stopped and
    no file was held out."; "All nine nightlies match
    12ak_close/expected_nightly_20261130.md line for line, each run on 820b451 (engine tree
    equal to 911be78's), ids 3,629 with 0/0, journal window empty, lock mtime unchanged.";
    "NVRM: 1 NV_ERR_NO_MEMORY line this boot, 2026-12-06T07:03:15Z, inside the sweep's
    window, the load beside it llama3.3:70b."; "Check: PASS, dry and in the chain, outputs
    equal. Plan +129 / −0; "ends at" lines 195 → 196; rules files byte-equal to HEAD's; INT-
    rows 217 / 217; staged set exactly the four files."; "Plan now:
    4540eb7925a0c2fa5fc38b940e8aab76d4d32dd52a2a4c374bda964db33448a2, 3,769,946 B, 23,017
    lines, ends R841."; "Ledger cf90a1d3a25f231a6a4694904ce1c0ff869339d5, parent 920f85b, row
    2026-12-09T06:24:33Z; carries three foreign rows"; "Open check: exit 0, RESULT: PASS (0
    mismatches), 40 MATCH lines."; "Recount: 291 rows (95 / 59 / 137, 0 unclassed); dated
    lines 39 with 37 done; expected_holds true"; "R510: 217 at 820b451, 217 at 44695ed; in
    0, out 0; no class or package move."; "Hold: not needed. The snapshot at 06:26:24 named
    one process, surgical-cv's uvicorn."; "3628 passed, 17 deselected, 1 xfailed, 2 warnings
    in 997.58s"; "ids 0 / 0; no phase slower by more than 10 s."; "Wall time: 1000.13 s,
    inside 900–1099 s."; "Journal window: no model load"; "all equal to the close record (E5
    holds)"; "D12's read: 59 files read, 29 home paths found, none an untracked path of
    another lane; no file held out. Negative control over
    ~/scratch/12ak-open/hold_snapshot.txt found its path."; "59 new files, +16,458; every
    copy sha256-equal to its source; scratch untouched."; "Ledger
    9ea72104859f1a14d4655e2c8d773a2bc1e23d4f, parent cf90a1d, row 2026-12-09T06:44:22Z, no
    foreign rows."; "ollama.service stopped at 2026-11-30T00:55:47Z, the system came up at
    00:59:33, and the service started at 01:01:23 (MainPID 2743). Boot id is now
    28c259b3-9066-4919-9662-d53ab21975ee"; "nine ~/logs/ollama_health_<date>.log names are
    in no tracked file."; "40 POST /api/show, 5 GET /api/tags, 1 each of /api/ps and
    /api/version, all 200, no load."
  READ (CC's): the step-0 table and its I1, I2, I5 and I6 rows; the classing of the four
    claude-config commits, with the hashes as the report gives them; findings 1–8.
  READ (the architect's clone at origin main 51b907ae8970ff9cdba6d80a0bea8259527d4962): the
    two hashes in STATUS in a straight chain on 820b451; 12al_open/brief_12al_OPEN.md and
    12ak_close/r841.txt equal to the architect's copies by cmp; the plan's sha256
    4540eb7925a0c2fa5fc38b940e8aab76d4d32dd52a2a4c374bda964db33448a2, 3769946 bytes, 23017
    lines, last line "The decision log in this file ends at R841."; git diff --numstat
    820b451 44695ed listing four files, the plan "129 0"; git diff --stat 44695ed 51b907a,
    "59 files changed, 16458 insertions(+)"; nineteen files in 12al_open/gate_12al_open/, its
    gate_wall.txt "wall: 1000.130982133 s"; git diff --stat 911be78 HEAD on engine tests
    scripts analysis review_specs, empty; 12ad_close/health_job_20261102.txt holding the name
    "logs/ollama_health_20261102.log".
  INFERRED: none that a clause below rests on.

R842(a) — The 12al-OPEN final report is accepted as printed. Item 0 44695ed (Block 239 by the
  tool, its header one sentence in Block 231's order; r841.txt and the brief file equal to
  the architect's copies; the 12ak lane-line copy; the plan +129 / −0; the rules files
  untouched), ledger cf90a1d carrying three rows of another lane, named. The evidence commit
  51b907a (the gate's nineteen files, the launcher's stdout and the hold snapshot; the job
  reads of 2026-11-30 to 2026-12-08; the between-session read), ledger 9ea7210. I1 to I7
  held. E3 and E7 did not hold where the reboot of (c) changed them, and E3 did not hold for
  2026-11-30's light check, a reading in (f). Session 12al is open on a verified base. The
  count so far in 12al: no stop; no pause; one architect's error, in (d).
R842(b) — The gate is accepted as green: the 12al block's counts line for line, ids 0 / 0, no
  model load in its window, launched as a unit, no hold, nothing beside it but surgical-cv's
  uvicorn. Its wall time, 1000.13 s, is inside 900–1099 s (R841(b)) and is the fourth
  member of the series on this host state: 1134.03 and 1144.81, both confounded, 999.15 and
  1000.13. The four band values are unchanged across the reboot of (c), so the series does
  not restart. The 12al closeout cuts its figure as R841(b) orders.
R842(c) — The host was rebooted between the sessions, a reading: the service stopped at
  2026-11-30 00:55:47 UTC, after the 12ak session's last entry, and started at 01:01:23 UTC
  with MainPID 2743; the boot id is 28c259b3-9066-4919-9662-d53ab21975ee. These replace the
  12al block's service start, MainPID and boot id as the values a later step reads against.
  The count of NV_ERR_NO_MEMORY lines restarted with the boot and stands at one, inside the
  2026-12-06 sweep's window. The 12al closeout's host state records the reboot, and it joins
  Run 7's confounder statement beside the library change of 2026-11-28.
R842(d) — Finding 5 is the architect's, the first error of 12al and of the kind R833(c)
  names: D12 of the 12al-OPEN brief spoke of "a home folder or worktree of another lane" and
  did not say what the host's shared log directory is. CC's choice is accepted: ~/logs is
  the host's shared log directory and not another lane's place, and a dated health-log name
  under it is of a form the record already holds (12ad_close/health_job_20261102.txt). The
  nine health_job_ files stand as pushed. A later brief's scan of this session reads ~/logs
  so and says so itself; this is a reading for 12al's briefs and not a standing rule.
R842(e) — claude-config's commits by other lanes since the 12ak lane-line commit 3c090fd are
  accepted under R663(b) as R834(b) reads it, and this clause is the dated note R663(b)
  orders; no note is written into the plan. Committed changes: 8f9b5114 and 30ed74ab
  (dgx-infra). Ledger rows only: 42eb4dc6 and 920f85b4. Each left this lane's ledger rows,
  715 and none missing, and its five lane lines intact, one run. A later one is classed and
  reported by the step 0 that finds it.
R842(f) — Readings, no row. Finding 3: two model loads on 2026-11-30, at 05:40:55 and 07:40:42
  UTC, the same blob, not the health job's and not this lane's, their senders not
  established, outside every sweep window and outside every nightly's journal window; they
  join the cross-lane readings for dgx-infra. Finding 4: the 2026-11-30 light-check window
  holds 47 read-only requests and no load. Finding 6: CC's opening of another lane's session
  record far enough to class it is accepted; I2 holds. Findings 7 and 8 are readings. The
  lane-model list is unchanged since b5af93d, which the PI carries to the workbench. Nine
  files stay held in scratch and no file was added to them; whether any is published stays
  the PI's. The 2026-12-09 pair and each later one is read by the first brief after it runs
  (R749(b)), against 12ak_close/expected_nightly_20261130.md while the engine tree is
  911be78's.
R842(g) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next, on the PI's words: U33's Phase A (the brief below), read-only.
===== END r842.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12al-U33A] — U33's Phase A read-out ("--max-cost counts every paid
  attempt"; INT-j12-31). Item 0: R842 as the next block; this brief committed as pasted;
  no row closed; no standing rule. Read-only on engine/, scripts/ and tests/; STOP before
  any edit.
PURPOSE: Put on disk, before any design, how a cloud run arrives at the figure it tests
  against --max-cost, what each paid call contributes to it, and whether the row's
  finding is still true at HEAD: the row was written before the cloud path gained its
  citation guard (U28), its call records (U29), its interrupt handling (U30), its claim
  events (U40) and the parser and transport changes (U31, U32). Mixed: one docs commit
  (item 0), one docs commit (the read-out). No engine, test, script, spec or codebook
  change. No live write. No model call. No provider call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12al-OPEN ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 240 appended by the tool, nothing
  else); 12al_open/r842.txt; a new directory 12al_U33A/ (brief_12al_U33A.md at item 0;
  the read-out, census and probe with outputs at step 2); 12ak_close/ (the job-read
  files of step 0, only if a pair has run); ~/scratch/12al-u33a/ (new); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), the codebook, docs/architecture/, CLAUDE.md, docs/inventory/, the
  tools; the id list, the glosses file and STANDING_RULES.md (not one byte); review.db
  (the fingerprint instrument only; no query on live); any .env or API key; the nine
  held files and the eleven clones (no git command inside one, R822(e)); any scratch
  directory other than ~/scratch/12al-u33a/, except where a step names a file to read
  as a model. The probe constructs no real SDK client and opens no socket.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/.

FORM (R784(g)(iv)): 12ak_U32A/brief_12ak_U32A.md (sha256
  5b6d031665f4ffcba017d41f9e38412442fba38529984eeea4f91538080823f8, 436 lines) is this
  brief's form, and 12ak_U32A/12ak_U32A.md (sha256
  acbbcff1223772427b027151adf8ec7aba715be1a3b1fd61d111c0712d9838da) the read-out's: "The
  blocking answer" first, then §0 scope, §1 inputs quoted, the questions, §4 census, §5
  probe, §7 options, §8 findings, §9 what could not be established read-only.
  12ak_U32A/census_u32a.py (sha256
  69089906432142126f95a938b8248171cd679f09655679f451aef6f9c1dc641d) and
  fake_probe_u32a.py (sha256
  717df451c55ac536028250a6baa622015d964c37e64fe8d3a9174a54ee2ce274) are the instruments'
  forms. Verify the four hashes and read the form's Section 2 whole before step 0; if it
  is not read whole, say so before step 0 and not after the work (R835(d)). This brief
  is written in full and does not rest on the form for any step's text. Where the form
  and this brief disagree, this brief governs; where either disagrees with the code or
  the record, the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). The issue time is the PI's
  message stamp, Tuesday 2026-12-08 22:56 America/Los_Angeles (UTC−08:00), which is 06:56
  UTC on Wednesday 2026-12-09; it is that stamp and not a reading of the box's clock
  (R838(c)). The day's window is 09:00–10:35 UTC Monday to Saturday and 07:00–10:35 UTC
  on Sunday; every opening is read from date -u, never from this paragraph. If the clock
  at step 0 is inside a day's window, STOP at once and say so. If the clock reaches 15
  minutes before an opening with a commit pending, hold with the work on disk
  uncommitted and resume in this brief after 10:35 UTC (R789(a)); say so. No gate is
  run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12al-OPEN final report, as R842 quotes it in Section 1): HEAD
    51b907ae8970ff9cdba6d80a0bea8259527d4962, parent
    44695ed9df242cae40dcb7241b589ab579216f19, clean, level; claude-config at
    9ea72104859f1a14d4655e2c8d773a2bc1e23d4f or an accepted descendant (R663(b) as
    R834(b) reads it); six-cell INT- rows 217; fix units 39, done 37.
  READ (the architect's clone of origin at 51b907a, made after the PI's message stamp of
    TIMING; re-read on the box, not trusted):
    R1. The plan at HEAD: sha256
        4540eb7925a0c2fa5fc38b940e8aab76d4d32dd52a2a4c374bda964db33448a2, 3769946 bytes,
        23017 lines; last line "The decision log in this file ends at R841."; last block
        239 (its header at :22890); no "**Block 240.**"; 196 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12ak_close/r510_12ak.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. The model for item 0, an item 0 that carries one block, its ruling file and the
        brief file and nothing else: 0c6a7b78e7ca89a10296abb2d072168ab3b164d0 (12aj-U31R
        item 0; three files, the plan, 12aj_open/r828.txt and the brief file). The model
        for a block whose report clause is the PI's words and a final report with its
        hashes: Block 235 (plan :22529), "on the PI's words "Continue with U32's Phase
        A" and the 12ak-U31B final report (item 0 <hash>; engine <hash>; evidence
        <hash>)", each hash in backticks. 12al_open/ holds no r842.txt; no 12al_U33A/
        exists. The model's own block, Block 226 (plan :21755), reads "in its own
        commit with the brief file it orders".
    R3. U33's entry, 12l_P1A/12l_P1A.md:467–474: rows INT-j12-31; pin effect not
        affecting; files engine/cloud/base.py, engine/cloud/openai_extractor.py and
        engine/cloud/anthropic_extractor.py; depends on nothing; acceptance test
        "`test_max_cost_counts_every_paid_attempt` — With a fake client returning
        incomplete responses at a fixed cost, the run stops once paid cost passes the
        ceiling and the reported total equals the sum over every call made."; its note
        "Cloud." Its row in the same file at :553: "A cloud run with --max-cost in which
        responses are incomplete, fail to parse, or fail to store: spend is real and
        uncounted, and the ceiling never trips." Its confirmation at :3192 onward, which
        also says "cloud_extractions.cost_usd and --progress's '$ spent'
        (SUM(cost_usd)) understate by the same amount", "treats 0 as no ceiling", "the
        test runs after the paper that crossed it" and "No test exercises max_cost_usd";
        it quotes the two run() bodies at line numbers that have since moved. The design
        note N51 at :3400: "the two run() bodies are near-verbatim copies (retry loop,
        store, ceiling, gate); every fix in this lot has to be made twice or the loop
        hoisted into CloudExtractorBase."
    R4. Row INT-j12-31, plan :665 (six cells; :1482 is a two-cell row, not the target):
        "`--max-cost` counts only the final attempt of papers that were stored", Class 2,
        P1, R599, no dated note. Its source: 12j_review_w2.md row 46 (:185, L12-C7),
        which names OpenAIExtractor.run, AnthropicExtractor.run,
        CloudExtractorBase.extract_with_completeness and get_progress.
    R5. The code at HEAD, the same in both transports but for line numbers. Each
        extract_paper computes cost_usd from the response's usage and the arm's two
        prices (engine/cloud/openai_extractor.py:121–124; anthropic_extractor.py:126–129)
        and returns it in its result (:139; :144). Each run() starts "stats =
        {"extracted": 0, "failed": 0, "total_cost": 0.0}" (:161; :166), adds
        "stats["total_cost"] += result["cost_usd"]" once per paper, after store_result
        has returned (:254; :264), and then tests "if max_cost_usd and
        stats["total_cost"] > max_cost_usd:" (:257; :267), printing a line that begins
        "Cost ceiling" and breaking. No other line of either file writes total_cost.
    R6. engine/cloud/base.py at HEAD. The two prices come from the spec's cloud.prices
        for the arm, with no default (:99–105). extract_with_completeness (:573–643)
        calls extract_paper up to max_attempts times, returns a result only when
        "check.complete", and otherwise raises the last IncompleteExtractionError; each
        attempt's telemetry row (engine/core/extraction_telemetry.py's record_call,
        called at :599) is given the three token counts and no cost. send (:167–226)
        writes one run_calls row per call inside a run and is given no usage and no
        cost. store_result writes cost_usd into cloud_extractions (:506–515).
        get_progress reads "SELECT COALESCE(SUM(cost_usd), 0) FROM cloud_extractions
        WHERE arm = ?" (:657–660).
    R7. scripts/run_cloud_extraction.py at HEAD: "--max-cost" (:179), help "Maximum cost
        ceiling in USD"; main calls run_arm once per arm in a loop, each with
        args.max_cost (:231–232); run_arm calls "extractor.run(max_papers=max_papers,
        max_cost_usd=max_cost)" (:121); the progress line prints
        "${progress['total_cost_usd']:.2f} spent" (:81).
    R8. engine/migrations/020_run_manifest.py:189–199, run_calls as created: call_id,
        run_id, stage, paper_id, request_hash, response_digest, started_at, ended_at;
        no token column and no cost column. What later migrations added is Q4's to read.
    R9. Tests and docs. No file under tests/ holds "max_cost". "total_cost" appears
        under tests/ only as the progress key total_cost_usd
        (tests/test_cloud_extraction.py:419; tests/test_corpus_authority.py:37 and
        :210). --max-cost is named in CLAUDE.md:606, docs/architecture/modules.md:438
        and docs/architecture/pipeline.md:253 and :257.
  INFERRED — BLOCKING: I1. The engine tree is unchanged since 911be78 (git diff --stat
    911be78 HEAD on engine tests scripts analysis review_specs, empty).
  INFERRED — expectation (report a mismatch, continue):
    E1. The row's finding is still true at HEAD on both transports: the figure tested
        against the ceiling holds one cost per stored paper, its final attempt's, and
        nothing for an incomplete attempt, a call that raised, or a paper that was not
        stored.
    E2. The ceiling is applied per arm: a second arm in one invocation, and a second
        invocation on the same arm, each start their figure at zero.
    E3. Six-cell INT- rows are 217 before and after item 0, and the plan's "−" count at
        item 0 is zero.
    E4. Nothing is predicted about Q3, Q4 or Q6. The architect has not read either
        extract_paper above its cost lines, either transport's _create or
        read_response, extraction_telemetry.py, run_manifest.record_call, any migration
        after 020, how a truncated or refused response leaves extract_paper, or what
        the pinned SDKs expose of usage on a call that raises.

CONTRACT (steps, in order; evidence under ~/scratch/12al-u33a/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values and R2's
    last sentence. claude-config as MEASURED or a descendant, every commit past 9ea7210
    classed, the five lane lines one run (R834(b)), this lane's rows none missing; a
    pending foreign row carried and named (R654(d)). I1. Fingerprint --compare
    IDENTICAL. Then the jobs (R842(f)): if a 07:00 health run or a 09:00 nightly of
    2026-12-09 or later has run, each is read as the 12al open's step 1 read one, the
    nightly governed against 12ak_close/expected_nightly_20261130.md with its ids 0 / 0
    against 12ak_close/collected_ids_12ak_close.txt and the HEAD it ran on, the health
    run a reading, and its files are written under ~/scratch/12al-u33a/ in the names the
    12al open used for 2026-12-08. A mismatch in anything but a health reading = STOP
    before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's 0c6a7b7 (the block's metadata keys, the check,
    the ledger message). For the block's report clause: Block 235 (R2).
    1a. 12al_open/r842.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12al-u33a/block240.json in the model's key set: tag R842; transcribed
        = the commit's UTC date (R775(a)); item "item 0 of the 12al-U33A brief"; made_by
        PI; made_date 2026-12-09; session 12al; report as R842's STATUS names it, whole
        — the PI's words and the 12al-OPEN final report with its two hashes, in
        backticks; report_short the same with short hashes; sentence model, followed
        "12al-U33A brief"; prev_ends R841; "beside" in the model's words for a commit
        that carries the block and the brief file, read from the model's block header.
        Render to stdout, compare the element order with Block 235's, then --append. If
        the tool refuses, or the header does not read as one sentence, STOP before
        --append and report the render.
    1c. 12al_U33A/brief_12al_U33A.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AL-U33A line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    1d. The item-0 check (R772(c)): --check-plan byte-identical for Block 240; the
        plan's numstat read, its "−" count zero (E3); the plan equal to HEAD's with
        Block 240 appended and nothing else (computed); the "ends at" lines counted
        before (R1, 196) and after, every earlier one kept; the last line "The decision
        log in this file ends at R842." once; r842.txt equal to 1a's; the three rules
        files byte-equal to HEAD's and unstaged (R777(b)); six-cell INT- rows counted
        before and after by R1's method, 217 and 217; the staged set exactly the plan,
        12al_open/r842.txt and 12al_U33A/brief_12al_U33A.md. Evidence by a redirect
        inside the check; quote the check.
    1e. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)); push; level. Record hashes and parents.

  STEP 2 — The read-out (read-only; no server; no provider; no live database). Every
    code claim beside a quoted line with its path and line at HEAD, labelled CODE ORDER
    or FAKE.
    2a. §1 Inputs quoted: U33's entry, its row at :553, its confirmation at :3192 whole
        and N51 (R3); row INT-j12-31 whole (R4); 12j_review_w2.md row 46 and the L12
        reader's passage L12-C7; R599 and R71 as the decision log states them; the
        clauses of R800 that rule what a cloud call's record holds (U29); R768(c) (what
        run_calls may gain at 023); the plan's INT-ae12-2 row (the retry budget), which
        is beside this unit and not in it.
    2b. Q1 — WHERE THE FIGURE COMES FROM. For each transport, one table in code order
        from the provider's returned object to the end of run(): where usage is read,
        where a cost is computed and from which prices, where it is carried, where it
        is added to the run's figure, where the figure is tested against the ceiling,
        where a cost is written to a table or a file, and where one is printed or
        returned. Then every exit from one paper's turn of the loop (stored; incomplete
        to exhaustion; a call that raises, by each except clause; a truncated or refused
        response; a response that does not parse; a refusal at the store; a missing
        parsed-text file; a run fault; an interrupt), each with whether a provider call
        was made before it, how many, and what that exit adds to the figure. Then a
        list of every difference between the two transports in any of this.
    2c. Q2 — THE BLOCKING ANSWER: IS THE ROW TRUE AT HEAD. Through both transports and
        run() on a scratch database, with a fake client whose every response carries a
        fixed usage and a scratch spec with fixed prices, so each call's cost is known
        (FAKE). The scenarios, each with a ceiling the paid total passes and the
        counted total may not: S1 every paper complete at its first attempt and stored;
        S2 every attempt incomplete, to exhaustion; S3 incomplete, then complete; S4 a
        call that raises a generic error, then a complete response; S5 a rate-limit
        error with no retry-after, the sleep replaced so nothing waits, then a complete
        response; S6 a truncated response, and a refused one, as each provider marks
        them; S7 a response that is not JSON; S8 a complete response the store refuses
        (an empty value); S9 a ceiling of 0; S10 two papers where the first alone
        passes the ceiling, to show when the test runs; S11 one arm run twice on one
        database, and two arms in one invocation through the script's run_arm, to show
        what the figure starts from. For each scenario and transport: the calls made
        (the fake's own count, and the run_calls rows), the sum of cost over every
        call made, stats["total_cost"] at return, SUM(cost_usd) in cloud_extractions,
        whether and after which paper the run stopped, and what was printed. Then one
        table: scenario by transport, paid, counted, stored, stopped or not. State in
        one sentence, first, whether the row's finding is true at HEAD, and for which
        scenarios; if it is not true for any, the commit that changed it.
    2d. Q3 — WHAT "PAID" CAN MEAN HERE. Listed, not designed: for each exit of Q1, whether
        the engine holds a usage figure for the call at that point (a returned response
        of each finish; an exception object of each class the loops catch, read from
        the pinned SDK's types and not from a call); what the cost formula leaves out
        that a provider's usage object carries (reasoning tokens, cached or
        cache-creation tokens), read from the two extract_paper bodies and the pinned
        SDK's types; and what the entry's test statement, "the sum over every call
        made", would and would not cover. No price is looked up and no provider's
        billing rule is asserted.
    2e. Q4 — WHERE A COST IS KEPT AND WHO READS IT. Every table column and file field
        that holds a cost or a token count for a cloud call at HEAD (cloud_extractions,
        run_calls as the latest migration leaves it, the telemetry file, the run
        manifest), with what writes it and when; every reader of each, across engine/,
        scripts/, analysis/ and tests/ (census); what --progress reports and from what;
        whether any stored figure at HEAD is the sum over every call made. What 023 is
        already ruled or listed to change in these (R768(c) and the plan's P6 rows),
        quoted.
    2f. Q5 — THE PIN. Whether a change confined to cost accounting in the two run()
        bodies, in extract_with_completeness or in send after the request is built can
        move either local pin or a cloud arm's own prompt or request hash, argued from
        quoted lines (the U32 read-out's Q5 is the starting point; re-read at HEAD).
        The instrument is not run.
    2g. Q6 — WHAT THE ROW DOES NOT NAME. From Q1 and Q2, stated once each, with whether
        the entry's acceptance test as worded would see it: the ceiling of 0; the test
        after the paper and not before the call; the ceiling per arm and per
        invocation; the understatement in cloud_extractions.cost_usd and in --progress;
        the stale or incomplete lines among R9's four doc lines. Listed, not designed.
    2h. §4 Census: census_u33a.py in census_u32a.py's form (AST, with plain text lines
        where a string is the subject; declared completeness stated): every read and
        write of cost_usd, total_cost, total_cost_usd, max_cost and max_cost_usd, of the
        two price attributes, and of the usage fields each transport reads; every call
        of each transport's run, extract_paper and extract_with_completeness, of send
        and of both record_call functions; every SQL text that names a cost or token
        column, with the columns it reads; every test that asserts on a cost.
    2i. §5 The probe (FAKE, fake_probe_u33a.py → .txt, on fake_probe_u32a.py's scratch
        setup and fake SDK classes, read and quoted first): Q2's scenarios through both
        transports; the acceptance test's two statements, "the run stops once paid
        cost passes the ceiling" and "the reported total equals the sum over every
        call made", each evaluated at HEAD for S2. The output records that no real SDK
        client was constructed, no socket opened and no httpx request sent, for both
        providers, that nothing slept, and appends the Ollama journal for its window.
    2j. §7 Options for the ruling, each with what it records and what it costs, none
        recommended as decided. If the row is still true: where the paid figure could
        be accumulated (at each call, in base; in each run(); by hoisting the loop, as
        N51 notes), what each would count for each exit of Q1, and what it would leave
        uncounted and why; whether the test moves before the call or stays after the
        paper; what a ceiling of 0 does; whether the figure stays per arm; what, if
        anything, is stored per call, and whether that is U33's or 023's. If the row is
        no longer true for some scenario: what is left of the entry. In either case:
        every file touched; the acceptance test's shape and seams (both transports, a
        fake client, no real client, not in tests/test_cloud_extraction.py, whose
        fixture is gitignored, B14); where the change sits against the pin; what U33
        does not fix and whose it is (Q6's list, INT-ae12-2). §8 findings; §9 what
        could not be established read-only.
    2k. Commit the read-out (12al_U33A/12al_U33A.md), census_u33a.py/.txt and
        fake_probe_u33a.py/.txt, and step 0's job-read files, if any, into 12ak_close/
        under their names: the staged set exactly those, nothing under engine/, tests/,
        scripts/ or data/ (asserted); no file staged that holds a path under a home
        folder or worktree of another lane which no file tracked at HEAD holds, ~/logs
        not being such a place (R842(d)); a file that holds one is held out and
        reported, the path not written into any committed file. Fingerprint IDENTICAL
        before and after the push; level; the ledger row as 1e states. Record hashes.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; any job that had run was read.
  G2. Item 0 one commit that passed 1d in one chain: r842.txt at the architect's hash;
      Block 240 by the tool; no row changed; the rules files untouched by content; the
      brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. Q2's one sentence stated from the probe before §7 is written; Q1–Q6 each answered
      from quoted code; both transports driven through every scenario; the census and
      probe committed with their declared completeness; no SDK client constructed, no
      socket opened and nothing slept; no query on live; the journal window empty; no
      file outside 12al_U33A/ in the commit but step 0's job-read files; pushed, level,
      fingerprint IDENTICAL; ledger.

OUT OF SCOPE: U33's design and build; any edit under engine/, tests/, scripts/,
  analysis/, docs/architecture/, docs/inventory/ or CLAUDE.md; any schema change; U34
  and later units; the retry budget and the repeated identical request (INT-ae12-2);
  whether live holds a cost figure (no query on live); what a provider bills (no price
  looked up); the tools items; the held files; the closeout, the band and the recount;
  /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request, no restart, no live write, no query on live. A count arrived at by eye is
  INFERRED; a computed value is reported with its command. The read-out states options
  and what each costs; it recommends nothing as decided — the decision is the PI's
  after it (R801(g)). A departure from a value this brief gives is reported before the
  check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) pre-check table, with any job read; (1) item 0 — the block file
  with its model quoted, the render comparison, r842.txt's hash, the brief file's
  sha256, bytes and lines, the check verbatim, chain, hashes, numstat, the plan's new
  sha256, bytes and lines, fingerprint, the ledger message; (2) Q2's one sentence first,
  then Q2's table whole, then the answers to Q1 and Q3–Q6 in plain sentences, then the
  read-out's §7–§9 as committed and the probe's outputs quoted; (3) contradictions and
  findings, numbered, each with its quoted line; (4) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool
  refuses or that does not read (1b), or a check failure or crash at 1d (R763(c)) = STOP
  before the item-0 commit. An expectation mismatch (E1–E4) is reported and the work
  continues. A code or record line not found as R2–R9 quote it is a finding; the code
  and the record govern and the read-out proceeds from them. A scenario of Q2 that
  cannot be driven without a real client or a real wait is not driven: it is named in
  §9 with the line that prevents it. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U33's design or build. Await the next brief or
  ruling in this session.
  STOP-12AL-U33A

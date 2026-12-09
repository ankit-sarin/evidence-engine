CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R843, PI ruling 2026-12-09 UTC; not on disk)
================================================================================

R843 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 241). The lines between the two marker lines, exclusive of the markers, are the
byte content of r843.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r843.txt: sha256 c637533807c657239b76b33e477ab987aca79f64c47a093c065ae8c51556eb4f,
            10312 bytes, 126 lines, one trailing newline.

===== BEGIN r843.txt =====
RULING [evidence-engine 12al-R843] — 12al-U33A accepted; U33's row is true at HEAD; the PI's
  words on its design: "Agree with your recommendation on all"; U33's design: every returned
  call is counted, no call is made once the paid figure has passed the ceiling, raised calls
  are counted beside it, a ceiling not above zero is refused, the figure is per arm and
  reported; readings; no standing rule
STATUS: PI ruling, 2026-12-09 UTC, session 12al, on architect recommendation, on the PI's
  words "Agree with your recommendation on all" and the 12al-U33A final report (item 0
  7cb7065be5c85e2a14d0cb7d5d9738b12d7cbabf; read-out
  357dcaf6569ca9d6f7b2bc86e192d56a35980e05). Transcribe at item 0 of the 12al-U33B brief
  below, by transcribe_ruling.py, in the block after R842's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12al-U33A final report, quoted; wrapped lines joined): "The row INT-j12-31 is
    still true at HEAD on both transports. No stop, no file held out, no engine, test or
    script file touched."; "Staged set exactly three files; plan +113 / −0; "ends at" 196 →
    197"; "Plan now: 6d064a70eff04720b76e14b24d0f3d00f7cef13333cdff125dbe7df81d4a862f,
    3,783,380 B, 23,130 lines."; "Ledger f86e08599688537e6fbaf4aae7908d61b31e0044, parent
    9ea7210"; "the 2026-12-09 07:00 health run had run; its nightly had not."; "a light
    check, 0 fail lines, three GETs (/api/ps, /api/tags, /api/version), no load"; "calls
    returned 61 and raised 4 per provider; httpx sends 0; socket connects 0"; "the real SDK
    classes never constructed"; "seven files, +1,486"; "Ledger
    2128c38f44b45a8d2f11083ec29e6e201f3479b0, parent f86e085, row 2026-12-09T07:21:09Z, no
    foreign rows."
  READ (the committed read-out, 12al_U33A/12al_U33A.md, sha256
    d210a150c0099f0f9b3e863eee420e35b3d393ec4504e285c052925e9170e621; its blocking answer,
    §2, Q6 and §5 to §9 read whole; quoted, wrapped lines joined): "The figure a cloud run
    tests against `--max-cost` holds one cost per stored paper, that paper's final
    attempt's, and nothing else."; "each incomplete attempt's `result`, its `cost_usd` in
    it, goes out of scope; only the complete attempt's result leaves the function"; "nine
    sends, of which at most one is counted"; "Nothing differs in where the cost is computed,
    carried, added, tested, stored or printed."; §7.1(a), "It counts every returned call of
    any finish: incomplete, truncated, refused, not JSON, and the one later refused at the
    store. It leaves raised calls uncounted, because no usage exists for them. One edit
    serves both transports."; §7.3, "after each attempt, inside the loops (overshoot of one
    call; a paper is then abandoned part-way, which needs a stated outcome for it — failed,
    or left pending)"; finding 4, "Nothing prints or keeps the figure the ceiling is tested
    against."; finding 5, "`run()` does not return on an `AuthenticationError`, a run fault
    or an interrupt"; Q6 item 6, "`docs/architecture/pipeline.md:253` "Batch runs accept
    `--max-cost` to cap total spend" says more than the code does at HEAD"; §5 PART 3, both
    of the entry's statements False on both transports for S2.
  READ (the architect's clone at origin main 357dcaf6569ca9d6f7b2bc86e192d56a35980e05): the
    two hashes in STATUS in a straight chain on 51b907a; 12al_U33A/brief_12al_U33A.md and
    12al_open/r842.txt equal to the architect's copies by cmp; the plan's sha256
    6d064a70eff04720b76e14b24d0f3d00f7cef13333cdff125dbe7df81d4a862f, 3783380 bytes, 23130
    lines, last line "The decision log in this file ends at R842."; git diff --stat 7cb7065
    357dcaf, "7 files changed, 1486 insertions(+)"; git diff --stat 911be78 HEAD on engine
    tests scripts analysis review_specs, empty; engine/cloud/base.py:573–643,
    openai_extractor.py:144–268 and anthropic_extractor.py:148–278, read whole;
    engine/core/extraction_telemetry.py:74–75, "`outcome` is one of: 'stored',
    'incomplete_retry', 'incomplete_exhausted', 'contract_retry', 'contract_exhausted',
    'error'."; scripts/run_cloud_extraction.py:81 and :179–183; row INT-j12-53 at plan :687,
    "Reasoning fields read attributes the pinned SDK types do not have".
  INFERRED — BLOCKING (verified by the brief's step 2a before any edit; false = STOP): no
    reader of a telemetry row's outcome, in engine/, scripts/, analysis/ or tests/, fails or
    misreads a row on an outcome token it does not know; and the telemetry module states no
    rule a new outcome token would break.

R843(a) — The 12al-U33A final report is accepted as printed. Item 0 7cb7065 (Block 240; the
  ruling file and the brief file equal to the architect's copies; the plan +113 / −0; the
  rules files untouched), ledger f86e085. The read-out 357dcaf, with its census and its
  probe on both transports, and the 2026-12-09 health read, ledger 2128c38. E1 to E3 held.
  The row's finding is true at HEAD on both transports and no commit since it was written
  has changed it. The count so far in 12al: no stop; no pause; one architect's error.
R843(b) — The PI's ruling, in his words: "Agree with your recommendation on all", on the four
  questions the architect put and the four choices the architect had made beside them.
  U33's design, in eight parts.
  (1) The paid figure. A run keeps a paid figure, started at zero by each run() call, and a
  count of the calls that returned. Each time extract_paper returns inside
  extract_with_completeness, that attempt's cost_usd is added and the count goes up by one,
  whatever the response's finish and whatever becomes of it after: incomplete, truncated,
  refused, not JSON, or refused at the store (the read-out's §7.1(a)). One edit in the base
  class serves both transports. The run loops are not hoisted into the base class.
  (2) Raised calls. A provider call that raises adds nothing to the paid figure: no usage
  exists for it. The run counts such calls, an interrupted one included, and reports the
  count beside the paid figure. No price is declared for one.
  (3) When the ceiling is tested. No provider call is made once the paid figure is greater
  than the ceiling. A complete result in hand when the figure passes it is taken to the
  store as now, stored or refused, and the run then stops. An incomplete attempt whose
  paper has attempts left is not re-asked: the paper is left pending, nothing is stored for
  it, it is not counted failed, and the run stops. A paper whose attempts are exhausted on
  the call that passes the ceiling fails as now, and the run stops. The comparison stays
  "greater than". The line "Cost ceiling $… exceeded — stopping" is printed once on every
  such stop. The retry loops and their budgets are unchanged (INT-ae12-2's).
  (4) The telemetry row of the attempt that stops a run with attempts left carries a new
  outcome token, incomplete_ceiling, in place of incomplete_retry, since no retry follows
  it; the token joins the module's list of outcomes. This part is the architect's, at
  moderate-high confidence, and rests on the blocking item above.
  (5) A ceiling that is not greater than zero is refused: run() raises before any provider
  call for zero, a negative value or a NaN, and the script refuses the argument before it
  opens a database or a run. No ceiling is None, as now.
  (6) The figure is per arm and per invocation, as now, and the argument's help text says
  so.
  (7) Reporting. run() returns the paid figure, the count of returned calls and the count
  of raised calls beside its present keys; total_cost keeps its meaning, the stored
  extractions' cost. One line stating the three and the stored cost is printed when run()
  ends, on every exit, the ones that raise included.
  (8) Nothing new is stored: no schema change and no cost key in the telemetry row, whose
  token counts stand. cloud_extractions.cost_usd keeps its meaning. The --progress line no
  longer says "spent": it names its figure as the cost of the stored extractions and says
  it is not the total spend. docs/architecture/pipeline.md:253 is brought to the fact.
R843(c) — The entry's acceptance test, test_max_cost_counts_every_paid_attempt, is written
  for both transports and is fail-first: with every response incomplete at a fixed cost,
  the run stops at the first call that takes the paid figure past the ceiling, the calls
  made are counted by the fake, and the returned paid figure equals the sum over every call
  made. One engine commit, confined to engine/cloud/base.py, the two transports' run()
  bodies, the telemetry module's outcome list, the script's argument, help and progress
  line, their tests and that text; the pins unmoved. INT-j12-31 gains a dated note at the
  item 0 that transcribes this ruling and closes, Class 2 unchanged, at the item 0 after
  the engine commit lands.
R843(d) — Not taken, and whose each is. A token or cost column on run_calls: 023's, a question
  for that migration's design and no row now. The cost of a raised call, the cache figures
  the formula leaves out and the single price pair: the spec's shape, not this row's. One
  figure across the arms of an invocation, and a figure seeded from the database: not
  taken (6). The run's close status after a ceiling stop stays completed, a reading.
R843(e) — Readings, no row. Finding 8, the Anthropic transport's reasoning tokens always
  zero on the pinned SDK, is row INT-j12-53's (Class 3, P7); no note is written on it.
  Finding 9, "--arm both" at docs/architecture/pipeline.md:257, is the HK-ARCH line's.
  Finding 6, nine sends for one paper, is INT-ae12-2's. Finding 7, an incomplete response a
  completed row in run_calls, is as R800 rules a call's record. Finding 3, the two
  generated inventory lines, and finding 10, CC's slip caught before its commit, are
  readings. Finding 11 is as R842(d) reads it. From the engine commit of U33 the nightly
  runs on a new tree: until the closeout writes that tree's expected file, a nightly on it
  is read against the U33 gate's own counts and its collected ids.
R843(f) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next: U33's build, the brief below.
===== END r843.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12al-U33B] — Land U33 as R843(b) and (c) rule it: a cloud run counts
  the cost of every provider call that returned, makes no call once that figure has
  passed --max-cost, counts the calls that raised, refuses a ceiling not above zero, and
  reports what it paid; the entry's acceptance test for both transports, fail-first. One
  engine commit with its gate; evidence in its own commit. Item 0: R843 as the next
  block; one dated note on INT-j12-31; this brief committed as pasted; no standing rule.
PURPOSE: Make the cost ceiling of a cloud run bound what the run pays for, and make the
  run say what it paid. Behind R71 on live. Code task. No live write. No model call. No
  provider call. No network request. No API key read.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12al-U33A ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12al_u33b, launched
  by docs/session-reports/tools/launch_gate.sh at step 2h, and nothing else of systemd.
  Touched: engine/cloud/base.py (the paid figure, the two counts, the ceiling's stop and
  what serves them; extract_with_completeness; the place a provider call raises);
  engine/cloud/openai_extractor.py and engine/cloud/anthropic_extractor.py (run() only);
  engine/core/extraction_telemetry.py (the outcome list's text, and whatever its own rule
  requires for a new token, read at 2a); scripts/run_cloud_extraction.py (the --max-cost
  argument's help and refusal, and the progress line's text); tests/test_u33_cloud_max_cost.py
  (new); a coupled test the census or the runs find (R725(b));
  docs/architecture/pipeline.md (the one sentence of 2d); docs/inventory/ (R725(c));
  docs/plan/ENGINE_REFACTOR_PLAN.md (Block 241; the note of 1c); 12al_open/r843.txt; a
  new directory 12al_U33B/; 12ak_close/ (a job read, if step 0 makes one);
  ~/scratch/12al-u33b/ (new); the claude-config ledger; git push on both repos; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every other file under engine/; in the
  two transports every line outside run(), extract_paper and its cost formula included;
  in base.py the parser, store_result, get_progress, the request payload and its hash,
  and every line of send that builds, hashes, records or returns (U29's record is not
  changed: R800); the retry loops' budgets and waits (INT-ae12-2); the schema and every
  migration; analysis/; review_specs/ (R71); the codebook; CLAUDE.md; the tools; the
  three rules files (not one byte); review.db (mode=ro instruments only; no new query on
  live); any .env or API key; every scratch directory other than ~/scratch/12al-u33b/,
  except where a step names a file to read as a model; the nine held files and the
  eleven clones. No test constructs a real SDK client, opens a socket or waits: one that
  would is a STOP.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path.

FORM: 12ak_U32B/brief_12ak_U32B.md (sha256
  48837b97cda34b3b1c32f5250d31616d8b6edb3d77957d144d5da299c0b23a81, 499 lines) is this
  brief's form for a build, as session 12ak ran it. Read its Section 2 whole before step
  0; if it is not read whole, say so before step 0 and not after the work (R835(d)).
  This brief is written in full and does not rest on the form for any step's text. Where
  the form and this brief disagree, this brief governs; where either disagrees with a
  tool, the code or the record, those govern and the difference is a finding (R732(a)).
  The design is R843(b) and (c), in Section 1; its read-out is 12al_U33A/12al_U33A.md
  (sha256 d210a150c0099f0f9b3e863eee420e35b3d393ec4504e285c052925e9170e621), whose
  scenario names S1–S11 this brief uses.

TIMING: the PI's message carrying his decision is stamped Tuesday 2026-12-08 23:30
  America/Los_Angeles (UTC−08:00), which is 07:30 UTC on Wednesday 2026-12-09; this
  brief was written after it, and that time is the stamp, not a reading of the box's
  clock (R838(c)). Valid outside the day's window (R812(a)): 09:00–10:35 UTC Monday to
  Saturday, 07:00–10:35 UTC on Sunday; every opening is read from date -u. No edit in
  the working tree inside a day's window. The gate must exit before a window opens:
  launch by 30 minutes before it, the hold included, or after 10:35 UTC. If the clock
  reaches that bound before the engine commit is gated, hold with the commit unpushed
  and resume in this brief after 10:35 UTC (R789(a)); say so in the report. If the clock
  at step 0 is inside a window or within 15 minutes before one opens, STOP at once and
  write nothing.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12al-U33A final report, as R843 quotes it): HEAD
    357dcaf6569ca9d6f7b2bc86e192d56a35980e05, parent
    7cb7065be5c85e2a14d0cb7d5d9738b12d7cbabf, clean, level; claude-config at
    2128c38f44b45a8d2f11083ec29e6e201f3479b0 or an accepted descendant (R663(b) as
    R834(b) reads it); rows 291; fix units 39, done 37. The gate of record on this
    engine tree: 12al_open/gate_12al_open/ (3,628 passed / 1 xfailed / 17 deselected on
    3,646 / 3,629; 1000.13 s, R842(b)).
  READ (the architect's clone of origin at 357dcaf, made after the PI's message stamp of
    TIMING; to be re-read on the box):
    R1. The plan: sha256
        6d064a70eff04720b76e14b24d0f3d00f7cef13333cdff125dbe7df81d4a862f, 3783380 bytes,
        23130 lines; last line "The decision log in this file ends at R842."; last block
        240 (its header at :23019); no "**Block 241.**"; 197 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12ak_close/r510_12ak.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. Row INT-j12-31 is plan line 665, the six-cell row with an Evidence cell
        (R716(b)); it holds no dated note; "| INT-j12-31 " also begins :1482, a two-cell
        row, not the target. The record's most recent item 0 that wrote a dated note on
        a row is 3e53da6736d3ecd35c989efc0fa4bb13c49c73d3 (12ak-U32B item 0; it also
        carries a second block and a new row, which this item 0 does not). The model
        for a block whose report clause is the PI's words and a final report with an
        item-0 hash and a read-out hash: Block 237 (plan :22707), "on the PI's words
        "…" and "…", and the 12ak-U32A-R1 final report (item 0 <hash>; read-out
        <hash>)", each hash in backticks.
    R3. The files the build edits, at HEAD: engine/cloud/base.py sha256
        46a8ab2f464e26b96ab7dfdf603aa858a14c253c15f791ddd62186f4e92f5d81;
        engine/cloud/openai_extractor.py
        74df767c0d50d799077822eafbd54e99627fac591dd1511243a1f09bfe077c27;
        engine/cloud/anthropic_extractor.py
        9f71aad1e1bb4789d13e2a7cb3ab6d38c18f73f21b4f0fdf94c356c7b1c21129;
        scripts/run_cloud_extraction.py
        bbafec0a84906c368b92ed711b260f03f77dbfff3594a8f1d2d58e9ca3ae54fb;
        engine/core/extraction_telemetry.py
        ae82e9c23771d70a82803a628e4f4ae300d3370162693f6390412167d7e26c97.
    R4. base.py: extract_with_completeness is :573–643; its loop calls extract_paper at
        :594, writes the attempt's telemetry row at :599–617 with the outcome ""stored"
        if check.complete else ("incomplete_retry" if attempt < max_attempts else
        "incomplete_exhausted")" (:604–606), returns the result when "check.complete"
        (:619–625) and raises the last IncompleteExtractionError at :643. send is
        :167–226; the provider call is "response = self._create(**payload)" (:202), and
        its two except clauses (:203–210) record and re-raise.
    R5. The two run() bodies (openai_extractor.py:144–268; anthropic_extractor.py:148–278),
        the same but for line numbers: "stats = {"extracted": 0, "failed": 0,
        "total_cost": 0.0}" (:161; :166); the outer loop "for attempt in range(3):"
        (:178; :183) with its except clauses in this order: IncompleteExtractionError,
        the SDK's AuthenticationError, its RateLimitError, then "except Exception";
        the store's "except Exception" (:243; :253); "stats["total_cost"] +=
        result["cost_usd"]" (:254; :264); the test "if max_cost_usd and
        stats["total_cost"] > max_cost_usd:" (:257; :267) and its print (:258; :268);
        "return stats" (:268; :278).
    R6. scripts/run_cloud_extraction.py: the argument "--max-cost" (:179–183), "type=float",
        "default=None", help "Maximum cost ceiling in USD"; the progress line's last
        part "f"${progress['total_cost_usd']:.2f} spent"" (:81); "args =
        parser.parse_args()" precedes every database and run open in main.
    R7. engine/core/extraction_telemetry.py:74–75: "`outcome` is one of: 'stored',
        'incomplete_retry', 'incomplete_exhausted', 'contract_retry',
        'contract_exhausted', 'error'."; :31 "SCHEMA_VERSION = "extraction-telemetry-4"".
        The architect has not read the rest of the module.
    R8. docs/architecture/pipeline.md:253 ends "Batch runs accept `--max-cost` to cap
        total spend".
    R9. The test and probe forms: tests/test_u32_cloud_transports_agree.py (run_arm on a
        scratch review; the real transport with a placeholder key; a fake SDK class
        returning the SDK's own response type; refusing recorders for httpx and
        socket); 12al_U33A/fake_probe_u33a.py (sha256
        e9213e22f1bbc8b596330709fe825de2c592882767c18d6b4e32fb5932e54904: several papers
        a case, a pattern of behaviours over the calls, fixed usage and two rewritten
        price lines, the SDK's own error classes built on a response that is never
        sent, time.sleep replaced by a recorder).
    R10. References for the gate: 12ak_close/collected_ids_12ak_close.txt (3,629 ids)
        and 12ak_close/durations_12ak_u32b.txt. Pins: 12ak_close/pin_tuples_close.json.
        The band: 900–1099 s (R841(b)).
  INFERRED — BLOCKING (read at the step named; false = STOP before the next step):
    I1. (step 0) The engine tree is unchanged since 911be78 (git diff --stat 911be78
        HEAD on engine tests scripts analysis review_specs, empty).
    I2. (2a) R4, R5 and R6 read at HEAD as quoted.
    I3. (2a) R843's blocking item: no reader of a telemetry row's outcome, in engine/,
        scripts/, analysis/ or tests/, fails or misreads a row on a token it does not
        know, and extraction_telemetry.py states no rule a new outcome token would
        break. Each reader is listed with its line and what it does with an unknown
        token. What the module's own rule requires for a new token (its version
        string, its docstring) is quoted and followed.
    I4. (2a) No caller of extract_with_completeness outside the two run() bodies
        depends on a re-ask always following an incomplete attempt that has attempts
        left (census, each call site classed).
  INFERRED — expectation (report a mismatch, continue):
    E1. On the parent, cases 8 and 9 of 2c are green (pins, R736(c)) and every other
        case is red. This is an acceptance criterion for cases 1 to 7 and 10: one of
        them green on the parent = STOP.
    E2. No test outside the new file goes red but a coupled one of 2f's kind (c).
    E3. The gate collects 3,646 + N and selects 3,629 + N, with 3,628 + N passed, N the
        new file's collected ids, read from the collection.
    E4. docs/inventory/ is regenerated and kept where a recorded line number moved; a
        stamp-only diff is reverted (R793(e)).
    E5. Six-cell "| INT-" rows read 217 before and after item 0.
    E6. The gate's wall time is inside 900–1099 s with no full suite beside it.

CONTRACT (steps, in order; evidence under ~/scratch/12al-u33b/):

  STEP 0 — Pre-check (read-only). date -u; HEAD and parent as MEASURED, each by git
    cat-file -e <hash>^{commit}; clean; fetch; 0 0; one worktree; R1; R3's five hashes;
    I1; claude-config as MEASURED or a descendant, every commit past 2128c38 classed,
    the five lane lines one run (R834(b)), this lane's rows none missing; no gate-*
    unit loaded; fingerprint --compare IDENTICAL; no 12al_U33B/; no r843.txt in
    12al_open/. Mismatch = STOP.
    0j. The scheduled jobs (R749(b), R842(f)): the 2026-12-09 nightly and any later
        health run or nightly that has run is read as 12al-U33A's step 0 read its own,
        a nightly governed against 12ak_close/expected_nightly_20261130.md and
        12ak_close/collected_ids_12ak_close.txt (0 / 0) on a HEAD whose engine tree
        equals 911be78's, a health run a reading; its files written under
        ~/scratch/12al-u33b/ in the names of record and committed at step 3 into
        12ak_close/. 12ak_close/ already holds 2026-12-09's two health files; they are
        not written again. A nightly mismatch = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model, found in the log and quoted before each
    counterpart is composed: R2's 3e53da6 (the block's metadata keys; the dated note on
    a row; the check; the ledger message). For the block's report clause: Block 237.
    1a. 12al_open/r843.txt from Section 1, one write, hashed straight after against
        Section 1's hash, with its bytes and lines. A mismatch = STOP (R738(b),
        R739(b)).
    1b. ~/scratch/12al-u33b/block241.json in the model's key set: tag R843; made_by PI;
        made_date 2026-12-09; session 12al; item "item 0 of the 12al-U33B brief";
        sentence model, followed "12al-U33B brief"; transcribed = the commit's UTC
        date (R775(a)); report as R843's STATUS names it, whole, the hashes in
        backticks, in Block 237's form; report_short the same with short hashes;
        prev_ends R842; "beside" composed by CC in the model's words for a commit that
        carries the block, the INT-j12-31 note and the brief file. Quote the composed
        values. Render, compare the element order with Block 237's, then --append. If
        the tool refuses, or the header does not read as one sentence, STOP before
        --append and report the render.
    1c. INT-j12-31 (R843(c)): one dated note on the row of R2 (plan :665, six cells),
        in the model's note form, labelled in the record's form with this item 0 and
        R843(c) named (R735(c)), its text between the markers; class and package
        unchanged:
        ----- BEGIN note on INT-j12-31 -----
        The row's finding is true at HEAD on both transports and no commit since it was written has changed it (`12al_U33A/12al_U33A.md`, Q2): the figure tested against `--max-cost` holds one cost per stored paper, its final attempt's, and nothing for an incomplete attempt, a call that raised or a paper that was not stored. U33's design is ruled (R843(b)): each returned call's cost is added to a paid figure in the base class; no provider call is made once that figure is greater than the ceiling, a complete result in hand being stored first and an unfinished paper left pending; calls that raise are counted and not priced; a ceiling not above zero is refused; the figure is per arm and per invocation; `run()` returns and prints what was paid; nothing new is stored, and the `--progress` line names its figure as the stored extractions' cost. The entry's acceptance test is written for both transports, fail-first. This row closes at the item 0 after U33's engine commit lands.
        ----- END note on INT-j12-31 -----
        No dated units line is written: no unit landed or entered.
    1d. The brief file (R784(g)(v)): 12al_U33B/brief_12al_U33B.md from this whole pasted
        block, "CLAUDE CODE" through the STOP-12AL-U33B line, one trailing newline,
        written once; sha256, bytes and lines straight after the write, reported.
    1e. The item-0 check (R772(c)), with: --check-plan byte-identical for Block 241; the
        plan's numstat read, its "−" lines one per noted row, one row named
        (INT-j12-31's), computed and matched to that row and to nothing else; the plan
        equal to HEAD's with that row replaced and the block appended, nothing else
        (computed, each place found from HEAD's lines and the staged diff's hunks, no
        line number written as a literal, R742(b)); every earlier "ends at" line kept
        (R1's count before); the last line "…ends at R843." once; six-cell INT- rows
        counted before and after by R1's method (E5); r843.txt equal to 1a's; the three
        rules files byte-equal to HEAD's and unstaged (R777(b)); the staged set exactly
        the plan, 12al_open/r843.txt and 12al_U33B/brief_12al_U33B.md. Evidence by a
        redirect inside the check; quote the check. Both the dry run's and the chain's
        output are kept.
    1f. <check> && <commit>, one line (R720(c)); the message from the staged set, docs
        scope. Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, any pending rows of other lanes
        carried and named (R654(d), R801(f)); push; level.

  STEP 2 — The build (one engine commit).
    2a. Re-read at HEAD and quote, before any edit: extract_with_completeness whole and
        send's provider call with its except clauses (R4); both run() bodies whole
        (R5); the script's argument, progress line and main up to its first database
        or run open (R6); extraction_telemetry.py whole, with its rule for a new
        outcome token or the statement that it has none (I3); every reader of a
        telemetry row's outcome in the four trees, each with what it does on an
        unknown token (I3); every call of extract_with_completeness, each classed
        (I4); every line in docs/architecture/ and in tests' comments and docstrings
        that states what --max-cost counts or that the progress figure is what was
        spent (found by text, listed, each marked true or false after R843(b)).
        CLAUDE.md is read for the same and not edited: a false line there is reported.
        I2, I3 or I4 false, or a difference from the read-out that changes the design,
        = STOP.
    2b. Census (12al_U33A/census_u33a.py, re-run at HEAD before the edit; committed
        with the evidence): its sections as the read-out ran them, with every test
        that asserts on run()'s returned keys, on the ceiling's printed line, on the
        progress line's text, or on a telemetry outcome token added if a section does
        not already list them.
    2c. Write tests/test_u33_cloud_max_cost.py, fail-first where a case can be. Both
        transports, each through its own run() on a scratch review in the manner of
        R9's two files: the real transport with a placeholder key, a fake SDK class
        returning the SDK's own response type with a fixed usage, a spec copy with
        fixed prices so every returned call costs the same known amount, time.sleep
        replaced so nothing waits; no real client constructed, no socket opened and no
        httpx request sent, asserted for both providers. The fake counts the calls
        made and the calls it raised. Each docstring states its case and its clause
        of R843. "Paid" below is the returned key R843(b)(7) orders.
         1. The entry's test, test_max_cost_counts_every_paid_attempt, both
            transports: every response incomplete (S2), three papers, a ceiling
            between one call's cost and two. The run makes two calls and no third;
            paid equals the sum over every call made; the ceiling line is printed
            once; the first paper has nothing stored, is still pending and is not
            counted failed; the second and third papers are not reached; the last
            telemetry row's outcome is incomplete_ceiling (R843(b)(1), (3), (4)).
         2. A complete result that passes the ceiling is stored, then the run stops:
            incomplete then complete (S3's pattern), a ceiling between one call's
            cost and two. Two calls; the first paper stored; paid is two calls' cost
            and total_cost one call's; no third call (R843(b)(3), (7)).
         3. A refusal at the store counts and stops (S8's pattern): a ceiling between
            one call's cost and two. Two calls; two papers failed; nothing stored;
            paid is two calls' cost; no third call (R843(b)(1), (3)).
         4. A truncated response, a refused one and one that is not JSON (S6a, S6b,
            S7), parametrised: each counts as case 1's responses do, with the same
            two calls and stop (R843(b)(1)).
         5. Raised calls (S4's and S5's patterns: a generic error then a complete
            response; the SDK's own rate-limit error then a complete response): the
            count of raised calls equals the fake's; paid equals the returned calls'
            cost and holds nothing for a raised one; with a ceiling between one
            call's cost and two the run stops after the second stored paper
            (R843(b)(2)).
         6. A ceiling not above zero: run() given 0, a negative value and a NaN raises
            before any call, the fake's count zero and nothing stored; the script
            given --max-cost 0 exits 2 before any database or run is opened
            (R843(b)(5)).
         7. The report: the line R843(b)(7) orders is printed with the three figures
            and the stored cost when run() returns, and also when it does not return:
            on the SDK's own authentication error and on an interrupt, each raised by
            the fake after one returned call, the exception still propagating
            unchanged (R843(b)(7)).
         8. A pin: with no ceiling (None) every paper is reached and stored as on the
            parent, and extracted, failed and total_cost are what the parent returns
            (S1's pattern). The new keys are not read in this case.
         9. A pin: per arm. Two arms in one invocation through the script's run_arm,
            each complete at first attempt with a ceiling between one call's cost and
            two: each arm makes two calls (S11b; R843(b)(6)). The new keys are not
            read in this case.
        10. The progress line: show_progress prints the text of 2d and does not print
            "spent" (R843(b)(8)).
        Run on the parent: EXPECTED E1; the red and green ids listed; output to
        b0_parent_acceptance.txt. A case E1 names red that is green on the parent =
        STOP. A scenario that cannot be driven without a real client or a real wait
        is not driven: STOP and report the line that prevents it.
    2d. Edit, R843(b) exactly, and nothing else. What must hold:
        — The paid figure, the count of returned calls and the count of raised calls
          live on the extractor and are set to zero by each run() call. In
          extract_with_completeness each returned extract_paper result adds its
          cost_usd and one to the count, before that attempt's telemetry row is
          written. The raised count goes up by one where the provider call raises,
          the interrupt's clause included, inside a run or outside one; no line of
          send that builds, hashes, records or returns changes, and its record of
          the call is byte-for-byte what it was.
        — No provider call is made once the paid figure is greater than the ceiling.
          After an incomplete attempt that has attempts left, with the figure past
          the ceiling, extract_with_completeness writes that attempt's telemetry row
          with outcome incomplete_ceiling and raises an exception of a new class,
          defined in engine/cloud/base.py and named by CC. It is not an
          IncompleteExtractionError, not a run fault, and is not retried: each run()
          catches it in a clause of its own placed before "except Exception", leaves
          the paper pending and uncounted, prints the ceiling line once and ends the
          loop over papers. A complete result is returned as now; run() takes it to
          the store as now and then tests the paid figure, on a stored paper and on
          one the store refused alike. A paper exhausted on the call that passes the
          ceiling fails as now and the run then stops. With no ceiling nothing of
          this is reached. The signature of extract_with_completeness and of run()
          do not change.
        — run() raises ValueError before any provider call when max_cost_usd is not
          None and is not greater than zero (a NaN included). The script refuses the
          same values at its argument, exit code 2, before any database or run is
          opened.
        — run() returns its present keys with their present meaning and three more:
          paid_cost, calls_returned and calls_raised. When run() ends, by return or
          by an exception, it prints one line in this form, the values the run's own:
          ----- BEGIN report line -----
          <arm>: paid $<paid_cost, two decimals> over <calls_returned> returned call(s); <calls_raised> call(s) raised, cost not known; stored extractions' cost $<total_cost, two decimals>
          ----- END report line -----
          The print does not replace or wrap the exception that ended the run.
        — The two transports' run() bodies change in the same way and in nothing
          else; what they share is placed in the base class where that keeps each
          body's change small.
        — extraction_telemetry.py: incomplete_ceiling joins the outcome list in the
          docstring, with what I3's read found the module's rule requires and nothing
          else.
        — The script's help for --max-cost becomes the text between the markers:
          ----- BEGIN help text -----
          Cost ceiling in USD, greater than 0, for each arm of this invocation: no provider call is made once the cost of the calls that returned has passed it
          ----- END help text -----
          and the progress line's last part becomes the stored figure followed by the
          text between the markers:
          ----- BEGIN progress text -----
          cost of stored extractions (not total spend)
          ----- END progress text -----
        — docs/architecture/pipeline.md: the sentence of R8 is replaced by the text
          between the markers, and no other line of the file changes:
          ----- BEGIN pipeline sentence -----
          A run accepts `--max-cost`, a ceiling for each arm of one invocation on the cost of every provider call that returned: no call is made once that figure has passed it, a call that raises is counted and not priced, and a ceiling not above zero is refused (U33, R843(b)).
          ----- END pipeline sentence -----
          Every other line 2a marked false is reported and left: the HK-ARCH line's.
        — Tests: a coupled test (2f) is rewritten to the fact R843(b) states, its
          docstring naming the clause, every other assertion of it kept.
        git diff --stat EXPECTED: base.py, the two transports, extraction_telemetry.py,
        the script, the new test file, pipeline.md, a coupled test if any, and
        docs/inventory/ under E4. Each transport's diff quoted whole and shown to lie
        inside run(). An edit found to be needed in extract_paper, the parser,
        store_result, the schema or a migration is not made: STOP and report it with
        the lines.
    2e. Pins: 12l_U04/pin_tuples.py with both arguments, byte-identical to
        12ak_close/pin_tuples_close.json; the audit prompt_hash unchanged. A moved
        value = STOP.
    2f. Selected runs green (R703(j)): the new file; tests/test_cloud_extraction.py,
        tests/test_cloud_package_init.py, tests/test_completeness_guard.py,
        tests/test_u27_cloud_run_faults.py, tests/test_u28_cloud_gate_and_boundary.py,
        tests/test_u29_cloud_call_record.py, tests/test_u30_cloud_interrupt.py,
        tests/test_u31_cloud_response_repair.py,
        tests/test_u32_cloud_transports_agree.py and
        tests/test_u40_cloud_claim_events.py whole; every other file the 2b census
        lists. Whether tests/test_cloud_extraction.py's tests ran or were skipped for
        a missing fixture is reported (B14). A red is classified before anything
        else. (c) coupled: a test that pins the old ceiling test after the paper on
        the stored figure, a ceiling of 0 as no ceiling, the exact set of run()'s
        returned keys, the word "spent" in the progress line, the old help text, or
        the closed list of telemetry outcomes — rewritten under 2d's rule. (r) a
        regression: a test of the completeness budget or of a re-ask with no
        ceiling, of send's record, of the citation guard's refusals, of U31's and
        U32's behaviour, of the claims a cloud store writes, of a run fault or an
        interrupt's close, or a pin — = STOP. A red that fits both descriptions:
        STOP and report it with the clause.
        Commit the engine change (fix scope; the message names U33, INT-j12-31 and
        R843(b), what the run now counts and when it stops, the new outcome token,
        the refusal, the report line, the script's two texts, the new test file, the
        pipeline sentence, any rewritten test and the inventory if regenerated), from
        the staged set, the tree check and the commit one chain (R706(e)). Do not
        push before the gate.
    2g. No tree change is made while a test run is going.
    2h. The standard gate, launched as the unit gate-12al_u33b by
        docs/session-reports/tools/launch_gate.sh as the 12al open's step 3e launched
        its own: evidence_dir ~/scratch/12al-u33b/gate_u33b/, session_name 12al_u33b,
        ref_ids and ref_durations R10's two, no selection; never a CC background
        task. One wait on gate_rc.txt, its pid reported. EXPECTED E3; 1 xfailed; 17
        deselected; exit 0; ids differing from the reference by the new file's N and
        by no other; no model load in the gate's journal window (R696(b)); the unit's
        start line; the nineteen files; wall time against 900–1099 s (E6) — outside
        it, reported with the concurrent jobs named, not adapted to and not re-run;
        the four band values read before the launch against
        12ak_close/host_state_close.txt lines 2–5, and if one differs the wall time
        is not matched. A red: class (c) per R746(c), fixed under 2d's rule and the
        gate re-run once; any other red = STOP, the engine commit standing.
    2i. Fingerprint --compare; push; level; --compare after (IDENTICAL). Ledger row;
        push; level.

  STEP 3 — Evidence commit (R731(c)). 12al_U33B/: b0_parent_acceptance.txt, the 2b
    census output, 2a's list of telemetry readers and call sites, gate_u33b/ (the
    nineteen files) with the launcher's stdout and the hold snapshot beside it,
    pin_tuples_u33b.json, and the item-0 check's two outputs of 1e. Into 12ak_close/:
    0j's files, if any. Before staging, every file to be staged is read for a path
    under a home folder or worktree of another lane which no file tracked at HEAD
    holds as a fixed string, ~/logs not being such a place (R842(d)), with the
    negative control the 12al open's step 4 ran: a file that holds one is held out,
    left in scratch unedited, its sha256, bytes and lines reported, and the rest goes
    on (R835(b)); the path is written into no file that is committed. The staged set
    exactly the rest, every sha256 equal to its scratch source; chained check &&
    commit; fingerprint IDENTICAL before and after the push; level; ledger.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; 0j's nightly matched or none had run.
  G2. Item 0 one commit that passed 1e in one chain: r843.txt at the architect's hash;
      Block 241 by the tool; the note on INT-j12-31; the rules files untouched by
      content; the brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. I2, I3 and I4 held, each beside its quoted lines. Cases 1 to 7 and 10 red on the
      parent and green in the gate; cases 8 and 9 green on both. Each transport's diff
      inside run(); extract_paper, the parser, store_result, send's record and every
      migration untouched; pins and the audit prompt_hash unchanged; no SDK client
      constructed, no socket opened and nothing waited in any test; the gate at E3's
      counts, no load, nineteen files or the held-out ones named; pushed, level,
      fingerprint IDENTICAL; ledger.
  G4. The evidence commit as step 3 states.

OUT OF SCOPE: closing INT-j12-31 and the dated units line (the next item 0, R843(c));
  hoisting the run loops into the base class; the retry budget and the repeated
  identical request (INT-ae12-2); a token or cost column on run_calls, a cost key in
  the telemetry row and any schema change (023's, R843(d)); the price of a raised
  call, the cache figures and the price pair's shape; one ceiling across arms or
  invocations; a run's close status after a ceiling stop; the reasoning fields
  (INT-j12-53); CLAUDE.md and every doc line but the one sentence of 2d (HK-ARCH's);
  whether live holds a cost (no query on live); the new recount script, the band and
  the expected-nightly file (the closeout's); U34; the held files; the tools items;
  R71; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no network request, no API key
  read, no live write, no new query on live; no edit in the working tree inside a
  day's window; ~/scratch/12al-u33b/ the one place a helper may write to or delete
  from (R658(c)). A count arrived at by eye is INFERRED; a computed value is reported
  with its command. A departure from a value this brief gives is reported before the
  check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) the pre-check, claude-config's commits past 2128c38 classed,
  and 0j's row if any; (1) item 0 — the block file with the model quoted, the note as
  written, r843.txt's hash, the brief file's sha256, bytes and lines, the check,
  hashes, numstat, the plan's new sha256, bytes and lines, fingerprint, ledger; (2)
  the build — I2, I3 and I4 each with its quoted lines, the telemetry module's rule
  as found; 2a's list of text lines, each marked; the census; the new tests as
  written; b0_parent_acceptance.txt verbatim; the diff of base.py, of each
  transport, of the telemetry module and of the script, whole; the new exception's
  name; the pipeline sentence before and after; any (c) test before and after; the
  inventory diff; the pin recompute; the selected runs, with ran or skipped for
  tests/test_cloud_extraction.py; the engine commit's full hash and parent; (3) the
  gate, with its wall time, the band values and the concurrent jobs; (4) the evidence
  commit, with any file held out; (5) contradictions and findings, numbered, each
  with its quoted line; (6) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, a 0j nightly mismatch, a 1a mismatch, a
  render the tool refuses or that does not read (1b), or a check failure or crash at
  1e (R763(c)) = STOP before the item-0 commit. I2, I3 or I4 false, a difference from
  the read-out at 2a that changes the design, a case E1 names red that is green on
  the parent, a scenario that cannot be driven without a real client or a real wait,
  an (r) red, a red that fits both (c) and (r), an edit needed in a file or a
  function this brief does not name, a test that would construct a real SDK client,
  open a socket or wait, or a moved pin = STOP before the engine commit. A non-(c)
  red in the gate = STOP, the engine commit standing and reported. An expectation
  mismatch (E1's green side, E2–E6) is reported and the work continues. A spec
  premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not close INT-j12-31 and do not start U34. Await the next
  brief or ruling in this session.
  STOP-12AL-U33B

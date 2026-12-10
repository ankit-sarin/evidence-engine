CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R850, PI ruling 2026-12-10 UTC; not on disk)
================================================================================

R850 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 248). The lines between the two marker lines, exclusive of the markers, are the
byte content of r850.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r850.txt: sha256 1c09def53d0630934f4891dde148ba157f93141772063915e444c19728cdeb14,
            10104 bytes, 124 lines, one trailing newline.

===== BEGIN r850.txt =====
RULING [evidence-engine 12am-R850] — 12am-U34A accepted; U34's row is true at HEAD and wider
  than it says; the PI's words on its design: "U34 as recommended"; U34's design: a
  retry-after the engine cannot use falls back to the backoff, a usable one is a whole
  number of seconds from 1 to 60, the rule lives once in the base class, the conversion
  never raises, the log line says where the wait came from; readings; no standing rule
STATUS: PI ruling, 2026-12-10 UTC, session 12am, on architect recommendation, on the PI's
  words "U34 as recommended" and the 12am-U34A final report (item 0
  07275906b1a96f94eaec85e2738047c58ca3684d; read-out
  934c9871d8e994136418bd823fe41045253f443b). Transcribe at item 0 of the 12am-U34B brief
  below, by transcribe_ruling.py, in the block after R849's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12am-U34A final report, quoted; wrapped lines joined): "12am-U34A is complete
    with no stop: the row is still true at HEAD on both transports, and the read-out, census
    and probe are committed and pushed."; "Plan: +124 / −0, "ends at" lines 203 → 204, INT-
    rows 217 / 217; now 34efe10a57507fc993d15e84ccada34e06d243b1181fd508d717e3d07d16f058,
    3,910,591 B, 24,019 lines."; "Ledger: 380eadc, parent d4c6fcf, row 2026-12-10T23:02:04Z,
    no foreign rows."; "Jobs: no health run or nightly of 2026-12-11 had run, at step 0 or
    at the end (23:12 UTC), so no job-read file is carried."; "the row's finding is true at
    HEAD on both transports for 1.5 and for an HTTP date in each of the three forms the
    SDKs' parser accepts, on the first attempt and on the third, and no commit since the
    row was written changed it."; "Every case that raised also raised out of run_arm, left
    only error rows in run_calls, stored nothing, and still printed U33's report line.";
    "no real SDK client constructed, 0 httpx sends, 0 socket connects; time.sleep asked 47
    times and waited for none; the real time.sleep was called only with -1, twice, and
    raised at once."; "The four commits of this brief carry Co-Authored-By only; the session
    line was dropped under the harness's current attribution guidance."; "Second ledger
    commit: 0473c20, parent 380eadc, row 2026-12-10T23:12:07Z, carrying three rows of
    surgical-cv-doc-1, named."
  READ (the committed read-out, 12am_U34A/12am_U34A.md, sha256
    bdde41ccb19c6da4ca389beba1eb94ec2af0abb0a9fd66b4f6b9c2153072c356; its list of the
    transports' differences and its §5 and §7 to §9 read whole; quoted, wrapped lines
    joined): "A:213 carries a comment, `# 429: use retry-after header or exponential backoff
    (30s, 60s, 120s)`; O has none. The 120 is never waited"; "a value `int()` refuses is
    treated as no header: `30 * (2 ** attempt)`"; "used only when `0 < value <= 60`, else
    the handler's backoff"; "a provider that asks for more than 60 s is retried early, at 30
    then 60 s; the figure 60 is the SDK's, not this engine's, and would be a declared
    constant here"; "The entry's acceptance test does not require any bound: it would be
    green under (a) with 7.1(a)."; "a third file on the entry's list"; "red at HEAD for
    both values on both transports"; the three date forms its Q2 table drove, "Wed, 21 Oct
    2026 07:28:00 GMT", "Wednesday, 21-Oct-26 07:28:00 GMT" and "Wed Oct 21 07:28:00 2026".
  READ (the architect's clone at origin main 934c9871d8e994136418bd823fe41045253f443b): the
    two hashes in STATUS in a straight chain on 7a0b77a; 12am_U34A/brief_12am_U34A.md and
    12am_open/r849.txt equal to the architect's copies by cmp; the plan's sha256
    34efe10a57507fc993d15e84ccada34e06d243b1181fd508d717e3d07d16f058, 3910591 bytes, 24019
    lines, last line "The decision log in this file ends at R849."; git diff --stat 0727590
    934c987, "5 files changed, 1656 insertions(+)"; git diff --stat 43c1810 HEAD on engine
    tests scripts analysis review_specs, empty; docs/plan/STANDING_RULES.md holds no line
    with "Co-Authored" or "Claude-Session".
  INFERRED — BLOCKING (verified at the build's step 2a; false = STOP before any edit): no
    test or caller outside the two rate-limit clauses depends on a retry-after of zero
    being an immediate retry, or on an integer above 60 being waited for as sent.

R850(a) — The 12am-U34A final report is accepted as printed. Item 0 0727590 (Block 247 by the
  tool; r849.txt and the brief file equal to the architect's copies; the plan +124 / −0; the
  rules files untouched), ledger 380eadc. The read-out 934c987 (the read-out, the census
  and the probe, each with its output; no job-read file, none being due), ledger 0473c20
  carrying three rows of another lane, named. Row INT-j12-32 is true at HEAD on both
  transports. E1 held and is wider than stated: any value int() refuses aborts the run,
  and a negative integer does so through time.sleep. E2 held: with both clients built
  max_retries=0, the row's condition "that survives the SDK's own retries" no longer
  narrows it. The count so far in 12am: no stop; no pause; no architect's error.
R850(b) — The PI's ruling, in his words: "U34 as recommended", on the five decisions the
  architect put with the read-out's §7, each with its recommendation. U34's design:
  (1) [§7.1(a)] A retry-after the engine cannot use is treated as no header, and the wait
      is the handler's own backoff, 30 * (2 ** attempt) seconds. No fraction, no date and
      no retry-after-ms is parsed, and no header other than retry-after is read.
  (2) [§7.2(c)] A retry-after is usable when its text, with surrounding white space
      removed, is one or more of the ASCII digits 0 to 9 and its value is from 1 to 60
      inclusive. Everything else falls to the backoff of (1): zero, a negative value, a
      value above 60, a fraction, a date, a word, an empty value, no header, and an
      exception that carries no response. The figure 60 is the pinned SDKs' own bound and
      is a declared constant in engine/cloud/base.py. The conversion raises for no header
      text. Two consequences the PI has accepted with this choice: a header of 0 is no
      longer an immediate retry, and a provider that asks for more than 60 s is retried at
      30 s, then 60 s.
  (3) [§7.3(b)] The rule lives once, in a helper of CloudExtractorBase in
      engine/cloud/base.py, named by CC, which is given the exception and the attempt and
      returns the wait in whole seconds and where it came from. It does not sleep, log or
      count. Both transports' rate-limit clauses call it and keep no conversion of their
      own. engine/cloud/base.py joins the entry's list of files. The run loops are not
      hoisted.
  (4) [§7.4(a)] The helper is called on every attempt, the third included, where no wait
      follows, as the conversion is now.
  (5) [§7.5(b)] The rate-limit log line also says where the wait came from: the header;
      the backoff because no header was sent; or the backoff because the header was not
      usable, with the header's text as received, its first 40 characters at most. The
      line's words are carried in the build brief.
  Nothing else of the two loops changes: the three attempts, the wait taken on the first
  two only, the third attempt's failure of the paper, and the sibling clause.
R850(c) — The entry's acceptance test, test_a_non_integer_retry_after_falls_back_to_backoff,
  is written for both transports and is fail-first: a rate-limit error of the pinned SDK's
  own class, built around a response that carries the header, with the value 1.5 and with
  each of the three date forms the read-out drove; the run does not raise, the wait asked
  for is the backoff, the paper is extracted on the next call and the run goes on to the
  next paper. One engine commit, confined to the helper and its constant in
  engine/cloud/base.py, the rate-limit clause of each transport's run(), their tests and
  the inventory; the pins unmoved. The comment in the Anthropic transport that states a
  120 s wait never taken is inside that clause and is replaced in the same commit.
  INT-j12-32 gains a dated note at the item 0 that transcribes this ruling and closes,
  Class 2 unchanged, at the item 0 after the engine commit lands.
R850(d) — Not taken, and whose each is. Parsing a fraction, a date or retry-after-ms as the
  SDKs do (§7.1(b)): not taken. x-should-retry: no row names it, and none is written. A
  retry-after on a 503 or a 529 reaching the sibling clause's 2 s and 4 s waits, and the
  retry budget: INT-ae12-2's. The two lines of docs/architecture/models.md that state
  "(30s/60s/120s)": the HK-ARCH line's. The existing tests' dict headers and their file's
  fixture: B14's, under F15. Whether either provider sends a non-integer value stays the
  row's condition, not established. Whether 60 s is the right ceiling for a live provider
  cannot be measured while R71 keeps the cloud arms off; it is a reading to revisit when
  an arm is enabled.
R850(e) — Readings, no row. Finding 3, the handlers' guard for a response of None, which the
  pinned constructor refuses: the helper keeps that case safe and nothing more is made of
  it. Finding 6, 22 read-only requests of another sender inside the probe's window, no
  load: as R849(e) reads such requests. Finding 7, the probe run three times with the
  committed output the third's, is CC's and is a reading. Finding 8: the commits of 12am-U34A
  carry one attribution line where the 12am open's carry two; no clause of
  STANDING_RULES.md orders either, and a brief does not dictate them (the architect's rule
  4), so it is a reading. The read-out's §9 stands as what was not established. From the
  engine commit of U34 the nightly runs on a new tree: until the closeout writes that
  tree's expected file, a nightly on it is read against the U34 gate's own counts and its
  collected ids.
R850(f) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next: U34's build, the brief below.
===== END r850.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12am-U34B] — Land U34 as R850(b) and (c) rule it: a rate-limit
  error's retry-after header never aborts a cloud run; a usable one is a whole number of
  seconds from 1 to 60 and anything else falls back to the backoff; the rule lives once
  in the base class; the log line says where the wait came from; the entry's acceptance
  test for both transports, fail-first. One engine commit with its gate; evidence in its
  own commit. Item 0: R850 as the next block; one dated note on INT-j12-32; this brief
  committed as pasted; no standing rule.
PURPOSE: Make a provider's wait header unable to end a cloud run or to hold it for longer
  than a minute at a time. Behind R71 on live. Code task. No live write. No model call.
  No provider call. No network request. No API key read.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12am-U34A ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12am_u34b, launched
  by docs/session-reports/tools/launch_gate.sh at step 2h, and nothing else of systemd.
  Touched: engine/cloud/base.py (one new constant and one new helper, nothing else);
  engine/cloud/openai_extractor.py and engine/cloud/anthropic_extractor.py (the
  rate-limit clause of run() only); tests/test_u34_cloud_retry_after.py (new); a coupled
  test the census or the runs find (R725(b)); docs/inventory/ (R725(c));
  docs/plan/ENGINE_REFACTOR_PLAN.md (Block 248; the note of 1c); 12am_open/r850.txt; a
  new directory 12am_U34B/; 12al_close/ (a job read, if step 0 makes one);
  ~/scratch/12am-u34b/ (new); the claude-config ledger; git push on both repos; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): every other file under engine/; in the
  two transports every line outside the rate-limit clause of run(), the sibling "except
  Exception" clause and its waits included; in base.py every existing line (the new
  constant and helper are added; nothing there is changed); the three attempts and the
  rule that only the first two wait (INT-ae12-2); scripts/; the schema and every
  migration; analysis/; review_specs/ (R71); the codebook; docs/architecture/ (its two
  stale lines are the HK-ARCH line's, R850(d)); CLAUDE.md; requirements.txt and the
  installed SDK packages; the tools; the three rules files (not one byte); review.db
  (mode=ro instruments only; no new query on live); any .env or API key; the nine held
  files; every clone under ~/scratch (no git command inside one, R822(e));
  ~/claude-config/skills/.trash/ (R846(b), R849(d)); every scratch directory other than
  ~/scratch/12am-u34b/, except where a step names a file to read as a model. No test
  constructs a real SDK client, opens a socket or waits: one that would is a STOP.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path.

FORM: 12al_U33B/brief_12al_U33B.md (sha256
  ef891d3dbb721910fa91e9a73854eba742dd2f4b79563d379ef26e532bb3879b, 632 lines) is this
  brief's form for a build, as session 12al ran it. Read its Section 2 whole before step
  0; if it is not read whole, say so before step 0 and not after the work (R835(d)).
  This brief is written in full and does not rest on the form for any step's text. Where
  the form and this brief disagree, this brief governs; where either disagrees with a
  tool, the code or the record, those govern and the difference is a finding (R732(a)).
  The design is R850(b) and (c), in Section 1; its read-out is 12am_U34A/12am_U34A.md
  (sha256 bdde41ccb19c6da4ca389beba1eb94ec2af0abb0a9fd66b4f6b9c2153072c356), whose
  header names H1–H12 this brief uses.

TIMING: the PI's message carrying his decision is stamped Thursday 2026-12-10 15:18
  America/Los_Angeles (UTC−08:00), which is 23:18 UTC on Thursday 2026-12-10; this brief
  was written after it, and that time is the stamp, not a reading of the box's clock
  (R838(c)). Valid outside the day's window (R812(a)): 09:00–10:35 UTC Monday to
  Saturday, 07:00–10:35 UTC on Sunday; every opening is read from date -u. No edit in
  the working tree inside a day's window. The gate must exit before a window opens:
  launch by 30 minutes before it, the hold included, or after 10:35 UTC. If the clock
  reaches that bound before the engine commit is gated, hold with the commit unpushed
  and resume in this brief after 10:35 UTC (R789(a)); say so in the report. If the clock
  at step 0 is inside a window or within 15 minutes before one opens, STOP at once and
  write nothing.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12am-U34A final report, as R850 quotes it): HEAD
    934c9871d8e994136418bd823fe41045253f443b, parent
    07275906b1a96f94eaec85e2738047c58ca3684d, clean, level; claude-config at the ledger
    commit 0473c20 (parent 380eadc) or an accepted descendant (R663(b) as R834(b) reads
    it); six-cell INT- rows 217; fix units 39, done 38. The gate of record on this
    engine tree: 12am_open/gate_12am_open/ (3,667 passed / 1 xfailed / 17 deselected on
    3,685 / 3,668; 1053.46 s, R849(b)).
  READ (the architect's clone of origin at 934c987, made after the PI's message stamp of
    TIMING; to be re-read on the box):
    R1. The plan: sha256
        34efe10a57507fc993d15e84ccada34e06d243b1181fd508d717e3d07d16f058, 3910591 bytes,
        24019 lines; last line "The decision log in this file ends at R849."; last block
        247 (its header at :23897); no "**Block 248.**"; 204 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12al_close/r510_12al.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. Row INT-j12-32 is plan line 666, the six-cell row with an Evidence cell
        (R716(b)); it holds no dated note; "| INT-j12-32 " also begins :1485, a two-cell
        row, not the target. The model for this item 0, one block, one dated note on a
        row, the ruling file and the brief file: 6729814313e3cec2828558a8eb2a9230576307e3
        (12al-U33B item 0). Its block, Block 241 (plan :23307), reads "in its own commit
        with the INT-j12-31 note and the brief file it orders" and names its report "on
        the PI's words "Agree with your recommendation on all" and the 12al-U33A final
        report (item 0 <hash>; read-out <hash>)", each hash in backticks. 12am_open/
        holds no r850.txt; no 12am_U34B/ exists.
    R3. The files the build edits, at HEAD: engine/cloud/base.py sha256
        81444a521f380be7d0a093381d7526a0ac60cca29b1d3b82527c93463ac7db39;
        engine/cloud/openai_extractor.py
        9c939238c5303f0186bf5bf53b035cb101bdb0b764a41097abfae720f3bb3228;
        engine/cloud/anthropic_extractor.py
        de7185572412830f968fe9d89b7c1beefc24e3464240e0c54facab9b06530a95. No file
        tests/test_u34_cloud_retry_after.py exists.
    R4. base.py holds U33's three methods of CloudExtractorBase that both run() bodies
        call, cost_ceiling_passed, stop_at_cost_ceiling (:201) and
        finish_cost_accounting, above request_payload; no line of the file holds
        "retry-after" or "retry_after".
    R5. The two rate-limit clauses. engine/cloud/openai_extractor.py: "except
        openai.RateLimitError as exc:" (:208); "retry_after = None"; "if hasattr(exc,
        "response") and exc.response is not None:" / "retry_after =
        exc.response.headers.get("retry-after")" (:210–211); "wait = int(retry_after) if
        retry_after else 30 * (2 ** attempt)" (:212); "if attempt < 2:"; the log call
        with the format "Paper %d: rate limited (attempt %d/3) — waiting %ds" (:215)
        and the arguments pid, attempt + 1, wait; "time.sleep(wait)" (:218); the else
        branch logs "Paper %d failed after 3 rate-limited attempts: %s" and adds one to
        stats["failed"]. engine/cloud/anthropic_extractor.py: "except
        anthropic.RateLimitError as exc:" (:212); the comment "# 429: use retry-after
        header or exponential backoff (30s, 60s, 120s)" (:213); the same read of the
        header (:215–216); "if retry_after:" / "wait = int(retry_after)" / "else:" /
        "wait = 30 * (2 ** attempt)" (:217–220); the same log format (:223);
        "time.sleep(wait)" (:226); the same else branch. The read-out's list of the
        two transports' differences names the expression's shape, that comment, one
        log call in the sibling clause and the SDK class names, and nothing else.
    R6. Tests. tests/test_cloud_extraction.py holds two tests named
        test_429_uses_retry_after_header (:805 and :1049), each with headers given as
        the dict {"retry-after": "45"} and, at :844, "assert sleep_calls[0] == 45".
        Under tests/, "retry-after" and "rate limited" appear in no other file.
    R9. The test and probe forms: tests/test_u33_cloud_max_cost.py (its module
        docstring states its seams: run_arm on a fresh scratch review; the real
        transport with a placeholder key; a fake SDK class returning the SDK's own
        response type or raising the SDK's own error classes "built on an
        `httpx.Response` that is never sent"; "`time.sleep` is a recorder, so nothing
        waits"; "`httpx.Client.send` and `socket.connect` are refusing recorders");
        12am_U34A/fake_probe_u34a.py (sha256
        93cf0b059429140e74585a96f7f94797beb6ffd43df24caf3da5c417570cfa15), which builds
        the rate-limit error around a response that carries the header under test and
        scripts a list of exceptions for a paper's calls.
    R10. References for the gate: 12al_close/collected_ids_12al_close.txt (3,668 ids)
        and 12al_close/durations_12al_u33b.txt. Pins: 12al_close/pin_tuples_close.json
        (sha256 aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f). The
        band: 908–1108 s (R847(b)). The host's four band values:
        12al_close/host_state_close.txt, found by their words.
  INFERRED — BLOCKING (read at the step named; false = STOP before the next step):
    I1. (step 0) The engine tree is unchanged since 43c1810 (git diff --stat 43c1810
        HEAD on engine tests scripts analysis review_specs, empty).
    I2. (2a) R4 and R5 read at HEAD as quoted.
    I3. (2a) R850's blocking item: no test and no caller outside the two rate-limit
        clauses depends on a retry-after of zero being an immediate retry, or on an
        integer above 60 being waited for as sent (census; each test that fakes a
        rate-limit error or a headers object listed with the header value it sends
        and the wait it asserts).
  INFERRED — expectation (report a mismatch, continue):
    E1. On the parent, case 4 of 2c is green (pins, R736(c)) and cases 1, 2, 3 and 5
        are red. This is an acceptance criterion for cases 1, 2, 3 and 5: one of them
        green on the parent = STOP.
    E2. No test outside the new file goes red but a coupled one of 2f's kind (c). The
        two tests of R6 stay green where their fixture lets them run.
    E3. The gate collects 3,685 + N and selects 3,668 + N, with 3,667 + N passed, N the
        new file's collected ids, read from the collection.
    E4. docs/inventory/ is regenerated and kept where a recorded line number moved; a
        stamp-only diff is reverted (R793(e)).
    E5. Six-cell "| INT-" rows read 217 before and after item 0.
    E6. The gate's wall time is inside 908–1108 s with no full suite beside it.

CONTRACT (steps, in order; evidence under ~/scratch/12am-u34b/):

  STEP 0 — Pre-check (read-only). date -u; HEAD and parent as MEASURED, each by git
    cat-file -e <hash>^{commit}; clean; fetch; 0 0; one worktree; R1; R3's three hashes
    and its last sentence; I1; claude-config as MEASURED or a descendant, every commit
    past 0473c20 classed, the five lane lines one run (R834(b)), this lane's rows none
    missing; git status --porcelain there printed whole, "clean" meaning clean but for
    other lanes' pending ledger rows and the one untracked directory skills/.trash/,
    while it is the only such entry (R849(d)); no git add of a directory there, and
    each ledger commit's staged names printed first; no gate-* unit loaded; fingerprint
    --compare IDENTICAL; no 12am_U34B/; no r850.txt in 12am_open/. Mismatch = STOP.
    0j. The scheduled jobs (R749(b), R849(f)): a health run or nightly of 2026-12-11 or
        later that has run is read as the 12am open's step 1 read its own, a nightly
        governed against 12al_close/expected_nightly_20261210.md and
        12al_close/collected_ids_12al_close.txt (0 / 0) on a HEAD whose engine tree
        equals 43c1810's, a health run a reading; its files written under
        ~/scratch/12am-u34b/ in the names the 12am open used for 2026-12-10 and
        committed at step 3 into 12al_close/. A nightly mismatch = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model, found in the log and quoted before each
    counterpart is composed: R2's 6729814 (the block's metadata keys and report
    clause; the dated note on a row; the check; the ledger message).
    1a. 12am_open/r850.txt from Section 1, one write, hashed straight after against
        Section 1's hash, with its bytes and lines. A mismatch = STOP (R738(b),
        R739(b)).
    1b. ~/scratch/12am-u34b/block248.json in the model's key set: tag R850; made_by PI;
        made_date 2026-12-10; session 12am; item "item 0 of the 12am-U34B brief";
        sentence model, followed "12am-U34B brief"; transcribed = the commit's UTC
        date (R775(a)); report as R850's STATUS names it, whole, the hashes in
        backticks, in Block 241's form; report_short the same with short hashes;
        prev_ends R849; "beside" in Block 241's words with this row's name, for a
        commit that carries the block, the INT-j12-32 note and the brief file. Quote
        the composed values. Render, compare the element order with Block 241's, then
        --append. If the tool refuses, or the header does not read as one sentence,
        STOP before --append and report the render.
    1c. INT-j12-32 (R850(c)): one dated note on the row of R2 (plan :666, six cells),
        in the model's note form, labelled in the record's form with this item 0 and
        R850(c) named (R735(c)), its text between the markers; class and package
        unchanged:
        ----- BEGIN note on INT-j12-32 -----
        The row's finding is true at HEAD on both transports and no commit since it was written has changed it (`12am_U34A/12am_U34A.md`, Q2): a rate-limit error whose `retry-after` is `1.5` or an HTTP date raises `ValueError` out of `run()`, on the first attempt and on the third, and `run_arm` closes the run `failed`. It is wider than the row states: any value `int()` refuses does the same, a negative integer reaches the same end through `time.sleep`, nothing bounds the wait, and since both clients are built with `max_retries=0` (U29) no retry of the SDK's own stands before the handler. U34's design is ruled (R850(b)): a `retry-after` is used only when it is a whole number of seconds from 1 to 60, and anything else falls back to the handler's backoff; the rule lives once, in a helper of the base class that never raises on a header's text; it is applied on every attempt; the log line says where the wait came from. The entry's acceptance test is written for both transports, fail-first. This row closes at the item 0 after U34's engine commit lands.
        ----- END note on INT-j12-32 -----
        No dated units line is written: no unit landed or entered.
    1d. The brief file (R784(g)(v)): 12am_U34B/brief_12am_U34B.md from this whole pasted
        block, "CLAUDE CODE" through the STOP-12AM-U34B line, one trailing newline,
        written once; sha256, bytes and lines straight after the write, reported.
    1e. The item-0 check (R772(c)), with: --check-plan byte-identical for Block 248; the
        plan's numstat read, its "−" lines one per noted row, one row named
        (INT-j12-32's), computed and matched to that row and to nothing else; the plan
        equal to HEAD's with that row replaced and the block appended, nothing else
        (computed, each place found from HEAD's lines and the staged diff's hunks, no
        line number written as a literal, R742(b)); every earlier "ends at" line kept
        (R1's count before, 204); the last line "…ends at R850." once; six-cell INT-
        rows counted before and after by R1's method (E5); r850.txt equal to 1a's; the
        three rules files byte-equal to HEAD's and unstaged (R777(b)); the staged set
        exactly three paths: the plan, 12am_open/r850.txt and
        12am_U34B/brief_12am_U34B.md. Evidence by a redirect inside the check; quote
        the check. Both the dry run's and the chain's output are kept.
    1f. <check> && <commit>, one line (R720(c)); the message from the staged set, docs
        scope. Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, any pending rows of other lanes
        carried and named (R654(d), R801(f)); push; level.

  STEP 2 — The build (one engine commit).
    2a. Re-read at HEAD and quote, before any edit: both rate-limit clauses whole, with
        the try they belong to and the sibling clause after each (R5); U33's three
        methods in base.py and the lines around them where the helper will sit (R4);
        every test that fakes a rate-limit error or a headers object, each with the
        header value it sends and the wait it asserts (I3); every test that asserts
        the rate-limit log line's text; every line in docs/architecture/ and in tests'
        comments and docstrings that states what a rate-limit wait is (found by text,
        listed, each marked true or false after R850(b)). CLAUDE.md is read for the
        same and not edited: a false line there is reported. I2 or I3 false, or a
        difference from the read-out that changes the design, = STOP.
    2b. Census (12am_U34A/census_u34a.py, re-run at HEAD before the edit; committed
        with the evidence): its sections as the read-out ran them.
    2c. Write tests/test_u34_cloud_retry_after.py, fail-first where a case can be. Both
        transports, each through its own run() by the script's run_arm on a scratch
        review, in the manner of R9's two files: the real transport with a placeholder
        key; a fake SDK class whose create returns the SDK's own response type or
        raises the pinned SDK's own RateLimitError, built as the read-out's probe
        builds it around an httpx.Response that carries the headers under test and is
        never sent; three papers; time.sleep in the transport module a recorder, so
        nothing waits and every value asked for is kept; no real client constructed,
        no socket opened and no httpx request sent, asserted for both providers. Each
        docstring states its case and its clause of R850. "First attempt" below means
        the first paper's first call raises and every later call returns complete;
        "third attempt" means the first paper's three calls all raise.
         1. The entry's test, test_a_non_integer_retry_after_falls_back_to_backoff,
            both transports, parametrised over the header values "1.5" (H2) and the
            three date forms of H3, "Wed, 21 Oct 2026 07:28:00 GMT", "Wednesday,
            21-Oct-26 07:28:00 GMT" and "Wed Oct 21 07:28:00 2026", first attempt: the
            run does not raise; the waits asked for are [30]; the first paper is
            extracted on the next call; all three papers are stored; run()'s
            calls_raised equals the fake's count of raised calls (R850(b)(1), (c)).
         2. The same four values on the third attempt: the run does not raise; the
            waits asked for are [30, 60]; the first paper is counted failed with
            nothing stored; the second and third papers are stored (R850(b)(4)).
         3. Values that are not usable, first attempt, parametrised: "soon" (H7), "-1"
            (H5), "0" (H4), "61" and "9999999999" (H8): the run does not raise and
            the waits asked for are [30] (R850(b)(2)).
         4. Pins, green on the parent and after: "45" gives [45] (H1); "1" gives [1];
            "60" gives [60]; the header sent under the name "Retry-After" with "45"
            gives [45] (H10); an empty value (H6), no retry-after header (H9), a
            response that carries only "retry-after-ms: 1500" (H11) and an error
            object whose response is None, built outside the constructor as the
            probe built it (H12), each give [30]; headers given as a plain dict
            {"retry-after": "45"} on such an object give [45]; no header on the third
            attempt gives [30, 60] with the first paper failed. In every one the run
            returns and the other papers are stored.
         5. The log line: for "45", for no header and for "soon", first attempt, the
            rate-limit line is logged once and is the line 2d states for that
            source, the last with the text 'soon' in it (R850(b)(5)).
        Run on the parent: EXPECTED E1; the red and green ids listed; output to
        b0_parent_acceptance.txt. A case E1 names red that is green on the parent =
        STOP. A case that cannot be driven without a real client or a real wait is
        not driven: STOP and report the line that prevents it.
    2d. Edit, R850(b) exactly, and nothing else. What must hold:
        — engine/cloud/base.py gains one module constant, named by CC, with the value
          60 and a comment that names R850(b)(2) and says the figure is the pinned
          SDKs' own bound; and one helper of CloudExtractorBase, named by CC, placed
          beside U33's three methods. The helper is given the exception and the
          attempt index run()'s loop uses (0, 1, 2) and returns the wait in whole
          seconds, an int, and the source of that wait. It reads the header by the
          name "retry-after" from the exception's response when the exception has a
          response that is not None, as the clauses do now, so a case-insensitive
          headers object and a plain dict both work. The header is usable when its
          text, with surrounding white space removed, is one or more of the ASCII
          digits 0 to 9 and its value is from 1 to the constant inclusive; the wait
          is then that value. In every other case the wait is 30 * (2 ** attempt).
          The helper raises for no header text of any content or length, does not
          sleep, does not log and changes no count. No existing line of base.py
          changes.
        — In each transport's rate-limit clause the header read and the conversion
          are replaced by one call of the helper, made on every attempt, above the
          "if attempt < 2:" test, as the conversion is now. The test, the sleep on
          the first two attempts only, the third attempt's log line and its count of
          the paper as failed stay as they are. The clause holds no int() call.
        — The rate-limit log line keeps its format and its three arguments and gains
          one, the source, so that the line ends with the source in brackets. The
          three sources are the texts between the markers, one a line; in the third,
          <text> is the repr of the header's text as received, cut to its first 40
          characters before the repr is taken:
          ----- BEGIN sources -----
          retry-after header
          backoff: no retry-after header
          backoff: retry-after header not usable: <text>
          ----- END sources -----
          A logged line then reads, for example: Paper 7: rate limited (attempt 1/3)
          — waiting 30s (backoff: no retry-after header). An exception with no
          response, a response of None and an empty header value are the second
          source.
        — In engine/cloud/anthropic_extractor.py the comment of R5 (:213) is replaced
          by the text between the markers, at the old comment's indentation, and the
          OpenAI transport gains no comment:
          ----- BEGIN comment -----
          # 429: a retry-after header of 1 to 60 whole seconds is used; otherwise 30 s, then 60 s (U34, R850(b))
          ----- END comment -----
        — The two transports' clauses change in the same way and in nothing else.
        — Tests: a coupled test (2f) is rewritten to the fact R850(b) states, its
          docstring naming the clause, every other assertion of it kept.
        git diff --stat EXPECTED: base.py, the two transports, the new test file, a
        coupled test if any, and docs/inventory/ under E4. Each transport's diff
        quoted whole and shown to lie inside its rate-limit clause; an import line
        outside it is allowed only if the edit cannot be made without it, and is
        reported with its reason. base.py's diff quoted whole and shown to hold only
        added lines. An edit found to be needed anywhere else under engine/ or
        scripts/ is not made: STOP and report it with the lines.
    2e. Pins: 12l_U04/pin_tuples.py with both arguments, byte-identical to
        12al_close/pin_tuples_close.json; the audit prompt_hash unchanged. A moved
        value = STOP.
    2f. Selected runs green (R703(j)): the new file; tests/test_cloud_extraction.py,
        tests/test_cloud_package_init.py, tests/test_completeness_guard.py,
        tests/test_u27_cloud_run_faults.py, tests/test_u28_cloud_gate_and_boundary.py,
        tests/test_u29_cloud_call_record.py, tests/test_u30_cloud_interrupt.py,
        tests/test_u31_cloud_response_repair.py,
        tests/test_u32_cloud_transports_agree.py, tests/test_u33_cloud_max_cost.py and
        tests/test_u40_cloud_claim_events.py whole; every other file the 2b census
        lists. Whether tests/test_cloud_extraction.py's tests ran or were skipped for
        a missing fixture is reported (B14). A red is classified before anything
        else. (c) coupled: a test that pins the old log line's exact text, or a
        header of zero or above 60 waited for as sent — rewritten under 2d's rule.
        (r) a regression: the two tests of R6 with their wait of 45, a test of the
        backoff with no header, of the three attempts or the third attempt's failure,
        of U33's counts or report line, of send's record, of a run fault or an
        interrupt's close, or a pin — = STOP. A red that fits both descriptions: STOP
        and report it with the clause.
        Commit the engine change (fix scope; the message names U34, INT-j12-32 and
        R850(b), what a usable header is and what every other value does, the helper
        and its constant by name, the log line's sources, the replaced comment, the
        new test file, any rewritten test and the inventory if regenerated), from the
        staged set, the tree check and the commit one chain (R706(e)). Do not push
        before the gate.
    2g. No tree change is made while a test run is going.
    2h. The standard gate, launched as the unit gate-12am_u34b by
        docs/session-reports/tools/launch_gate.sh as the 12am open's step 3e launched
        its own: evidence_dir ~/scratch/12am-u34b/gate_u34b/, session_name 12am_u34b,
        ref_ids and ref_durations R10's two, no selection; never a CC background
        task. One wait on gate_rc.txt, its pid reported. EXPECTED E3; 1 xfailed; 17
        deselected; exit 0; ids differing from the reference by the new file's N and
        by no other; no model load in the gate's journal window (R696(b)); the unit's
        start line; the nineteen files; wall time against 908–1108 s (E6) — outside
        it, reported with the concurrent jobs named, not adapted to and not re-run;
        the four band values read before the launch against R10's file, and if one
        differs the wall time is not matched. Every job of another lane that runs
        beside the gate or inside its window is reported, from the snapshots and
        from the temp root's listing after it. A red: class (c) per R746(c), fixed
        under 2d's rule and the gate re-run once; any other red = STOP, the engine
        commit standing.
    2i. Fingerprint --compare; push; level; --compare after (IDENTICAL). Ledger row;
        push; level.

  STEP 3 — Evidence commit (R731(c)). 12am_U34B/: b0_parent_acceptance.txt, the 2b
    census output, 2a's lists, gate_u34b/ (the nineteen files) with the launcher's
    stdout and the hold snapshot beside it, pin_tuples_u34b.json, and the item-0
    check's two outputs of 1e. Into 12al_close/: 0j's files, if any. Before staging,
    every file to be staged is read for a path under a home folder or worktree of
    another lane which no file tracked at HEAD holds as a fixed string, with the
    negative control the 12am open's step 4 ran. For that read: such a place is
    another lane's project directory, a worktree of it, or a scratch or data
    directory of its own; ~/logs is the host's shared log directory and is not one
    (R842(d)); a path under site-packages of this project's own environment is not
    one. A file that holds one is held out, left in scratch unedited, its sha256,
    bytes and lines reported, and the rest goes on (R835(b)); the path is written
    into no file that is committed. The staged set exactly the rest, every sha256
    equal to its scratch source; chained check && commit; fingerprint IDENTICAL
    before and after the push; level; ledger.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; 0j's nightly matched or none had run.
  G2. Item 0 one commit that passed 1e in one chain: r850.txt at the architect's hash;
      Block 248 by the tool; the note on INT-j12-32; the rules files untouched by
      content; the brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. I2 and I3 held, each beside its quoted lines. Cases 1, 2, 3 and 5 red on the
      parent and green in the gate; case 4 green on both. Each transport's diff inside
      its rate-limit clause and no int() call left in it; base.py's diff added lines
      only; the sibling clause, the attempts, scripts/ and every migration untouched;
      pins and the audit prompt_hash unchanged; no SDK client constructed, no socket
      opened and nothing waited in any test; the gate at E3's counts, no load,
      nineteen files or the held-out ones named; pushed, level, fingerprint
      IDENTICAL; ledger.
  G4. The evidence commit as step 3 states.

OUT OF SCOPE: closing INT-j12-32 and the dated units line (the next item 0, R850(c));
  parsing a fraction, a date or retry-after-ms; x-should-retry; a retry-after on any
  error but the rate-limit error; the retry budget and the sibling clause's waits
  (INT-ae12-2); hoisting the run loops into the base class; the two lines of
  docs/architecture/models.md and every other doc line (HK-ARCH's); the existing
  tests' dict headers and their fixture (B14); CLAUDE.md; any SDK pin; a ceiling other
  than 60; whether a provider sends such a header; the recount script, the band and
  the expected-nightly file (the closeout's); U35; the held files; the untracked
  directory in claude-config; the tools items; R71; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no network request, no API key
  read, no live write, no new query on live, no real wait; no edit in the working tree
  inside a day's window; ~/scratch/12am-u34b/ the one place a helper script may write
  to or delete from (R658(c)). A count arrived at by eye is INFERRED; a computed value
  is reported with its command. A departure from a value this brief gives is reported
  before the check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) the pre-check, claude-config's commits past 0473c20 classed,
  and 0j's row if any; (1) item 0 — the block file with the model quoted, the note as
  written, r850.txt's hash, the brief file's sha256, bytes and lines, the check,
  hashes, numstat, the plan's new sha256, bytes and lines, fingerprint, ledger; (2)
  the build — I2 and I3 each with its quoted lines; 2a's lists, each line marked; the
  census; the new tests as written; b0_parent_acceptance.txt verbatim; the diff of
  base.py and of each transport, whole; the helper's and the constant's names; any
  (c) test before and after; the inventory diff; the pin recompute; the selected
  runs, with ran or skipped for tests/test_cloud_extraction.py; the engine commit's
  full hash and parent; (3) the gate, with its wall time, the band values, the hold
  and every job of another lane beside it or inside its window; (4) the evidence
  commit, with any file held out; (5) contradictions and findings, numbered, each
  with its quoted line; (6) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, a 0j nightly mismatch, a 1a mismatch, a
  render the tool refuses or that does not read (1b), or a check failure or crash at
  1e (R763(c)) = STOP before the item-0 commit. I2 or I3 false, a difference from the
  read-out at 2a that changes the design, a case E1 names red that is green on the
  parent, a case that cannot be driven without a real client or a real wait, an (r)
  red, a red that fits both (c) and (r), an edit needed in a file or a place this
  brief does not name, a test that would construct a real SDK client, open a socket
  or wait, or a moved pin = STOP before the engine commit. A non-(c) red in the gate
  = STOP, the engine commit standing and reported. An expectation mismatch (E1's
  green side, E2–E6) is reported and the work continues. A spec premise that does not
  survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not close INT-j12-32 and do not start U35. Await the next
  brief or ruling in this session.
  STOP-12AM-U34B

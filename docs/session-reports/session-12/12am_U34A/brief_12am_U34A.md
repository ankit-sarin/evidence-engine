CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R849, PI ruling 2026-12-10 UTC; not on disk)
================================================================================

R849 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 247). The lines between the two marker lines, exclusive of the markers, are the
byte content of r849.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r849.txt: sha256 4b5909d4b8e1b6e7df7472ab8532f16d7b45a21e9a88e5d2f878330e4b659639,
            9266 bytes, 113 lines, one trailing newline.

===== BEGIN r849.txt =====
RULING [evidence-engine 12am-R849] — 12am-OPEN accepted; session 12am is open; the gate's
  1053.46 s inside the band and, on the PI's words, a clean member of the series; the
  architect's rule 8 adopted; the untracked directory in claude-config left as it lies; the
  model loads a reading on the PI's statement; readings; the PI's words: "after its report,
  U34's Phase A (12am-U34A)"; no standing rule
STATUS: PI ruling, 2026-12-10 UTC, session 12am, on architect recommendation, on the PI's
  words "Gate Clean", "1 adopt", "2 leave it" and "after its report, U34's Phase A
  (12am-U34A)", and the 12am-OPEN final report (item 0
  0b67dbd7d3a92a2fcf324225abddae99191fb78f; evidence
  7a0b77ad5aad2b8eaa05fe225e6fe11900081c46). Transcribe at item 0 of the 12am-U34A brief
  below, by transcribe_ruling.py, in the block after R848's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12am-OPEN final report, quoted; wrapped lines joined): "12am-OPEN is complete
    with no stop: every blocking item held and all five acceptance gates are met."; "HEAD
    dee75ee (V1 itself), parent 2d25a2c, grandparent 0103f8e; zero commits past it."; "The
    pending rows were nine of hello-ai-v2's; this lane's rows 724, none missing."; "Light
    check, 13 of 13 lane models present, no load, no FAIL"; "3667 passed / 17 deselected / 1
    xfailed, exit 0 last, ids 0/0, journal 09:00–09:25 empty, ran on 1004e81 (tree =
    43c1810's)"; "Blocks 244, 245, 246 appended in order: plan +274 / −0, "ends at" lines 200
    → 203, INT- rows 217 / 217. Plan is now
    43a904612f593431831452014afd3be433a9cc0b1346efba15ab93ddb151d35c, 3,895,673 B, 23,895
    lines."; "Band file: 17 lines, 5,308 B, ce2f38a8…a1a5; its first fifteen lines alone
    still hash to d592f751…c541"; "Ledger: 285d563, parent dee75ee, row
    2026-12-10T20:06:31Z, carrying the nine hello-ai-v2 rows, named."; "Open check: exit 0,
    RESULT: PASS, 0 mismatches, one SKIPPED line (health, D8: a light-check day)."; "Recount:
    291 rows (95 / 59 / 137, 0 unclassed), 39 with 38 done, expected_holds true, JSON
    byte-equal to the committed one."; "R510: 217 and 217, in 0, out 0, no class or package
    move."; "Hold taken (R805(f)): the pre-launch snapshot named hello-ai-v2's full test
    suite (pid 3839583). One wait by pid, 20:08:04 → 20:10:44 (160 s), ended by the job's own
    exit; nothing signalled."; "Wall time: 1053.46 s, inside 908–1108 s."; "Window: no model
    load; ten read-only request groups at 20:11, 20:13 and 20:17, a reading."; "27 files,
    every copy sha256-equal to its source."; "D12's read over 27 files found no trigger; its
    negative control found its path; no file held out."; "Ledger: d4c6fcf, parent 285d563,
    row 2026-12-10T20:29:35Z, carrying three hello-ai-v2 rows, named."; "The 06:59–07:12
    window on 2026-12-10 holds 113 requests, not three: the light check's three GETs at
    07:00:01, plus GET /api/tags ×10 and POST /api/show ×100 in five bursts. All returned 200
    with no load; sender not established."; "Two loads of qwen3.6:35b-a3b since the 12al
    session's last entry, at 07:30:20 and 17:28:06 UTC on 2026-12-10, each with POST
    /api/chat requests."; "A second, short pytest run of another lane began in the shared
    temp root at 20:11:02, five seconds after launch, and ended by 20:15:30. Neither gate
    snapshot shows it; temp_root_after.txt does."
  READ (CC's): the step-0 section and its I1, I2, I5, I6 and I8 lines; findings 1–8.
  READ (the architect's clone at origin main 7a0b77ad5aad2b8eaa05fe225e6fe11900081c46): the
    two hashes in STATUS in a straight chain on 1004e81; 12am_open/brief_12am_OPEN.md,
    12al_close/r846.txt, r847.txt and r848.txt equal to the architect's copies by cmp; the
    plan's sha256 43a904612f593431831452014afd3be433a9cc0b1346efba15ab93ddb151d35c, 3895673
    bytes, 23895 lines, last line "The decision log in this file ends at R848."; git diff
    --numstat 1004e81 0b67dbd listing seven files, the plan "274 0" and
    12al_close/band_computation.txt "2 0"; git diff --stat 0b67dbd 7a0b77a, "27 files
    changed, 13540 insertions(+)"; 12am_open/gate_12am_open/gate_wall.txt, "wall:
    1053.455751762 s"; that directory's temp_root_after.txt, an entry pytest-184 last
    changed at 20:15:30 and the link pytest-current pointed to it at 20:11:02; git diff
    --stat 43c1810 HEAD on engine tests scripts analysis review_specs, empty.
  INFERRED: none that a clause below rests on.

R849(a) — The 12am-OPEN final report is accepted as printed. Item 0 0b67dbd (Blocks 244 to 246
  by the tool, each header one sentence in its model's order; r846.txt, r847.txt, r848.txt
  and the brief file equal to the architect's copies; the 12al lane-line copy; the two
  addendum lines on 12al_close/band_computation.txt, its fifteen earlier lines unchanged;
  the plan +274 / −0; the rules files untouched), ledger 285d563 carrying nine rows of
  another lane, named. The evidence commit 7a0b77a (the gate's nineteen files, the
  launcher's stdout and the hold snapshot; the job reads of 2026-12-10; the between-session
  read), ledger d4c6fcf carrying three rows of another lane, named. I1 to I8 held. E3 did
  not hold for the light-check window of 2026-12-10, and E10 found two loads; both are
  readings in (e). Session 12am is open on a verified base. The count so far in 12am: no
  stop; no pause; no architect's error.
R849(b) — The gate is accepted as green: the 12am block's counts line for line, ids 0 / 0, no
  model load in its window, launched as a unit. Its wall time, 1053.46 s, is inside
  908–1108 s (R847(b)). The PI's ruling on how it enters the series, in his words: "Gate
  Clean". It enters as a standard gate with nothing beside it, and that is the PI's call
  against the architect's recommendation to record it as confounded. The facts stay
  recorded beside it: a hold of 160 s before the launch, on another lane's full test suite,
  ended by that job's own exit; and another lane's short pytest run in the shared temp
  root from 20:11:02 to 20:15:30 UTC, inside the gate's window. The series on this host
  state is now six: 1134.03 and 1144.81, both confounded, then 999.15, 1000.13, 1025.09
  and 1053.46. The 12am closeout cuts its figures as R847(b) orders, R677(f)'s from the
  last four standard gates this host state then has, and its wrap ruling sets the band.
R849(c) — The PI's ruling, in his words: "1 adopt". The architect's rule put to him as
  section 8, rule 8 of the unified plan is adopted there: before a brief or a ruling says
  what a standing rule orders, or where a passage sits in a file, the architect reads the
  rule's own text or the file; a report's layout and a memory of the rule are neither. It
  is an architect's rule and not a clause of STANDING_RULES.md.
R849(d) — The PI's ruling, in his words: "2 leave it". The untracked directory skills/.trash/
  in claude-config is left as it lies: not ignored, not removed, not listed by this lane or
  on its account. R846(b)'s reading therefore continues for every brief of 12am and for the
  next open's brief, each stating it itself: "clean" for claude-config means clean but for
  other lanes' pending ledger rows and that one untracked directory, while it is the only
  such entry. This is a reading for those briefs and not a standing rule. The open check's
  config key that records it, added by CC at the 12am open, is accepted.
R849(e) — Readings, no row. Asked about the model loads the record could not attribute,
  with their times, the PI answered: "Im sure I was also working on other lanes at the
  time". On that
  statement the three loads of qwen3:32b on 2026-12-09 (R847(f)) and the two loads of
  qwen3.6:35b-a3b on 2026-12-10 (finding 2) are read as the PI's own work in other lanes.
  No sender is established from the box and no read-out is ordered. They stay among the
  cross-lane readings for Run 7's confounder statement, which needs a quiet box whoever
  the sender is (R693(c), R694(b)). Finding 1, 110 read-only requests beside the light
  check's three in its window on 2026-12-10, no load, is a reading, its sender not
  established.
R849(f) — Readings, no row. Finding 3 is answered by (b). Finding 4, the nightly's basetemp
  rotated out of the shared temp root by other lanes' runs, is a reading. Finding 5, three
  top-level scratch entries the brief's list did not account for, counted and not named,
  is a reading. Findings 6 and 7 are CC's and are readings: the rewritten file is
  uncommitted scratch, and the commit message's count is the correct one. Finding 8, the
  two primers read in part at startup, is accepted. claude-config held no commit past
  dee75ee at step 0, so no dated note is owed. The lane-model list is unchanged since
  b5af93d, which the PI carries to the workbench. The 2026-12-11 pair and each later one
  is read by the first brief after it runs (R749(b)), against
  12al_close/expected_nightly_20261210.md while the engine tree is 43c1810's.
R849(g) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next, on the PI's words: U34's Phase A (the brief below), read-only.
===== END r849.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12am-U34A] — U34's Phase A read-out ("A non-integer `retry-after`
  does not abort the run"; INT-j12-32). Item 0: R849 as the next block; this brief
  committed as pasted; no row closed; no standing rule. Read-only on engine/, scripts/
  and tests/; STOP before any edit.
PURPOSE: Put on disk, before any design, what each cloud transport does with a
  rate-limit error's retry-after header, which forms of that header the pinned SDKs
  themselves read, and whether the row's finding is still true at HEAD: the row was
  written before the cloud path gained its call records and SDK clients built with no
  retries of their own (U29), its interrupt handling (U30) and its cost ceiling (U33).
  Mixed: one docs commit (item 0), one docs commit (the read-out). No engine, test,
  script, spec or codebook change. No live write. No model call. No provider call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12am-OPEN ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 247 appended by the tool, nothing
  else); 12am_open/r849.txt; a new directory 12am_U34A/ (brief_12am_U34A.md at item 0;
  the read-out, census and probe with outputs at step 2); 12al_close/ (the job-read
  files of step 0, only if a pair has run); ~/scratch/12am-u34a/ (new); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), the codebook, docs/architecture/, CLAUDE.md, docs/inventory/, the
  tools; the id list, the glosses file and STANDING_RULES.md (not one byte); review.db
  (the fingerprint instrument only; no query on live); any .env or API key; the nine
  held files; every clone under ~/scratch (no git command inside one, R822(e));
  ~/claude-config/skills/.trash/ (not opened, listed, moved, removed, ignored or
  staged, R846(b), R849(d)); any scratch directory other than ~/scratch/12am-u34a/,
  except where a step names a file to read as a model. The installed SDK packages are
  read as files and imported; nothing in them is edited. The probe constructs no real
  SDK client, opens no socket and sleeps for nothing.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/.

FORM (R784(g)(iv)): 12al_U33A/brief_12al_U33A.md (sha256
  8f9912b17b768d12fb11d05fcfac5aade154b2e8ba6e612625bbff4100c9f788, 476 lines) is this
  brief's form, and 12al_U33A/12al_U33A.md (sha256
  d210a150c0099f0f9b3e863eee420e35b3d393ec4504e285c052925e9170e621, 542 lines) the
  read-out's: "The blocking answer" first, then §0 scope, §1 inputs quoted, the
  questions, §4 census, §5 probe, §7 options, §8 findings, §9 what could not be
  established read-only. 12al_U33A/census_u33a.py (sha256
  0493ac438c851f26531c5f81c0c9c9667ac23c98980022fd2f456079e335029f) and
  fake_probe_u33a.py (sha256
  e9213e22f1bbc8b596330709fe825de2c592882767c18d6b4e32fb5932e54904) are the instruments'
  forms. Verify the four hashes and read the form's Section 2 whole before step 0; if it
  is not read whole, say so before step 0 and not after the work (R835(d)). This brief
  is written in full and does not rest on the form for any step's text. Where the form
  and this brief disagree, this brief governs; where either disagrees with the code or
  the record, the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). The issue time is the PI's
  message stamp, Thursday 2026-12-10 12:52 America/Los_Angeles (UTC−08:00), which is
  20:52 UTC on Thursday 2026-12-10; it is that stamp and not a reading of the box's
  clock (R838(c)). The day's window is 09:00–10:35 UTC Monday to Saturday and
  07:00–10:35 UTC on Sunday; every opening is read from date -u, never from this
  paragraph. If the clock at step 0 is inside a day's window, STOP at once and say so.
  If the clock reaches 15 minutes before an opening with a commit pending, hold with
  the work on disk uncommitted and resume in this brief after 10:35 UTC (R789(a)); say
  so. No gate is run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12am-OPEN final report, as R849 quotes it in Section 1): HEAD
    7a0b77ad5aad2b8eaa05fe225e6fe11900081c46, parent
    0b67dbd7d3a92a2fcf324225abddae99191fb78f, clean, level; claude-config at the ledger
    commit d4c6fcf (parent 285d563) or an accepted descendant (R663(b) as R834(b) reads
    it); six-cell INT- rows 217; fix units 39, done 38.
  READ (the architect's clone of origin at 7a0b77a, made after the PI's message stamp of
    TIMING; re-read on the box, not trusted):
    R1. The plan at HEAD: sha256
        43a904612f593431831452014afd3be433a9cc0b1346efba15ab93ddb151d35c, 3895673 bytes,
        23895 lines; last line "The decision log in this file ends at R848."; last block
        246 (its header at :23841); no "**Block 247.**"; 203 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12al_close/r510_12al.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. The model for item 0, an item 0 that carries one block, its ruling file and the
        brief file and nothing else: 7cb7065be5c85e2a14d0cb7d5d9738b12d7cbabf (12al-U33A
        item 0; three files, the plan, 12al_open/r842.txt and the brief file). Its
        block, Block 240 (plan :23194), reads "in its own commit with the brief file it
        orders" and names its report "on the PI's words "after its report, U33's Phase
        A (12al-U33A)" and the 12al-OPEN final report (item 0 <hash>; evidence
        <hash>)", each hash in backticks. 12am_open/ holds no r849.txt; no 12am_U34A/
        exists.
    R3. U34's entry, 12l_P1A/12l_P1A.md:476–483, in that file's section "## 3. Unit
        plan, in order" (:168): rows INT-j12-32; pin effect not affecting; files
        engine/cloud/openai_extractor.py and engine/cloud/anthropic_extractor.py;
        depends on nothing; acceptance test
        "`test_a_non_integer_retry_after_falls_back_to_backoff` — A rate-limit error
        whose header is `1.5`, or an HTTP date, does not raise out of the run; the
        header forms are taken from the pinned SDKs' own parsers, not invented."; its
        note "Cloud." Its row in the same file at :554: "A 429 that survives the SDK's
        own retries and carries a fractional-seconds or HTTP-date retry-after header,
        during a cloud run." Its confirmation at :3242 onward, which says "An exception
        raised inside an except clause is not caught by a sibling `except Exception` of
        the same try", "run_arm then closes the manifest 'failed' and the remaining
        papers are not attempted, and the distribution gate does not run", "The
        existing fakes send only "45"" and "Whether either provider actually sends a
        non-integer retry-after is not established (the condition of the row)"; it
        quotes the two handlers at line numbers that have since moved.
    R4. Row INT-j12-32, plan :666 (six cells; :1485 is a two-cell row, not the target):
        "A non-integer `retry-after` header aborts the whole run", Class 2, P1, R599, no
        dated note. Its source: 12j_review_w2.md row 47 (:186, L12-C8), and the reader's
        passage at 12j_review_w2/readers/L12.md:105–114, which says under "Refutation
        tried": "both SDKs parse this header themselves as float and as a date, which
        is why the condition is plausible; the SDK's own two retries usually absorb a
        429 first."
    R5. The code at HEAD. engine/cloud/openai_extractor.py: the client is built
        "openai.OpenAI(api_key=key, max_retries=0)" (:47); in run(), inside "for attempt
        in range(3):", the handler "except openai.RateLimitError as exc:" (:208) sets
        retry_after to None, reads "exc.response.headers.get("retry-after")" when the
        exception has a response that is not None (:210–211), and computes "wait =
        int(retry_after) if retry_after else 30 * (2 ** attempt)" (:212) before it
        tests "if attempt < 2:"; it sleeps "time.sleep(wait)" (:218) only under that
        test, and otherwise logs and counts the paper failed. A sibling "except
        Exception as exc:" follows, which re-raises a run fault and otherwise waits "2
        ** (attempt + 1)" on the first two attempts, its sleep at :234. engine/cloud/
        anthropic_extractor.py: "anthropic.Anthropic(api_key=key, max_retries=0)"
        (:48); "except anthropic.RateLimitError as exc:" (:212); the same read of the
        header (:215–216); "if retry_after:" / "wait = int(retry_after)" / "else:" /
        "wait = 30 * (2 ** attempt)" (:217–220); "time.sleep(wait)" (:226); the sibling
        handler's sleep at :242. In both, the try's body is one call,
        "self.extract_with_completeness(pid, parsed_text)". No other line under engine/
        or scripts/ holds "retry-after" or "retry_after".
    R6. Tests and docs. Under tests/, "retry-after" appears only in
        tests/test_cloud_extraction.py: two tests named test_429_uses_retry_after_header
        (:805 and :1049), each with a mock response whose headers are the dict
        {"retry-after": "45"} (:814; :1056). That file's module fixture depends on a
        gitignored database (the plan's row B14, :210). docs/architecture/models.md:102
        and :116 read "Rate limit backoff | retry-after header or 30s × 2^attempt
        (30s/60s/120s)".
    R7. The pins, requirements.txt: "openai==2.24.0  # R75" (:12), "anthropic==0.84.0  #
        R75" (:13), "httpx==0.28.1" (:17).
    R8. engine/cloud/base.py: send (:231) records a call that raises as an error and
        re-raises it unchanged, as its docstring states; stop_at_cost_ceiling is at
        :201 and extract_with_completeness at :640. is_run_fault is defined at
        engine/core/extraction_events.py:478.
  INFERRED — BLOCKING: I1. The engine tree is unchanged since 43c1810 (git diff --stat
    43c1810 HEAD on engine tests scripts analysis review_specs, empty).
  INFERRED — expectation (report a mismatch, continue):
    E1. The row's finding is still true at HEAD on both transports: a rate-limit error
        whose retry-after value int() does not accept raises ValueError out of run(),
        on any of the three attempts, the third included, where no wait is taken.
    E2. Since both clients are built with max_retries=0, no retry of the SDK's own
        stands between a provider's 429 and the handler, so the row's condition "that
        survives the SDK's own retries" no longer narrows it.
    E3. Six-cell INT- rows are 217 before and after item 0, and the plan's "−" count at
        item 0 is zero.
    E4. Nothing is predicted about Q3, Q4 or Q6. The architect has not read either
        pinned SDK: which headers its retry logic reads, which forms it parses, what
        bounds it applies, how it builds RateLimitError, or what type exc.response and
        its headers are. Nor has the architect read extract_paper, either _create or
        read_response, extract_with_completeness's body, run_arm, how U33's report
        line and U30's interrupt handling meet an exception leaving run(), or what
        time.sleep does with a negative or a very large value on this Python.

CONTRACT (steps, in order; evidence under ~/scratch/12am-u34a/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values and R2's
    last sentence. claude-config as MEASURED or a descendant, every commit past d4c6fcf
    classed, the five lane lines one run (R834(b)), this lane's rows none missing; a
    pending foreign row carried and named (R654(d)); git status --porcelain there
    printed whole, "clean" meaning clean but for other lanes' pending ledger rows and
    the one untracked directory skills/.trash/, while it is the only such entry
    (R849(d)); no git add of a directory there, and each ledger commit's staged names
    printed first. I1. Fingerprint --compare IDENTICAL. Then the jobs (R849(f)): if a
    07:00 health run or a 09:00 nightly of 2026-12-11 or later has run, each is read as
    the 12am open's step 1 read one, the nightly governed against
    12al_close/expected_nightly_20261210.md with its ids 0 / 0 against
    12al_close/collected_ids_12al_close.txt and the HEAD it ran on, the health run a
    reading, and its files are written under ~/scratch/12am-u34a/ in the names the
    12am open used for 2026-12-10. A mismatch in anything but a health reading = STOP
    before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's 7cb7065 (the block's metadata keys, the report
    clause, the check, the ledger message).
    1a. 12am_open/r849.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12am-u34a/block247.json in the model's key set: tag R849; transcribed
        = the commit's UTC date (R775(a)); item "item 0 of the 12am-U34A brief"; made_by
        PI; made_date 2026-12-10; session 12am; report as R849's STATUS names it, whole
        — the PI's words and the 12am-OPEN final report with its two hashes, in
        backticks; report_short the same with short hashes; sentence model, followed
        "12am-U34A brief"; prev_ends R848; "beside" in the model's words for a commit
        that carries the block and the brief file, read from Block 240's header.
        Render to stdout, compare the element order with Block 240's, then --append. If
        the tool refuses, or the header does not read as one sentence, STOP before
        --append and report the render.
    1c. 12am_U34A/brief_12am_U34A.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AM-U34A line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    1d. The item-0 check (R772(c)): --check-plan byte-identical for Block 247; the
        plan's numstat read, its "−" count zero (E3); the plan equal to HEAD's with
        Block 247 appended and nothing else (computed); the "ends at" lines counted
        before (R1, 203) and after, every earlier one kept; the last line "The decision
        log in this file ends at R849." once; r849.txt equal to 1a's; the three rules
        files byte-equal to HEAD's and unstaged (R777(b)); six-cell INT- rows counted
        before and after by R1's method, 217 and 217; the staged set exactly three
        paths: the plan, 12am_open/r849.txt and 12am_U34A/brief_12am_U34A.md. Evidence
        by a redirect inside the check; quote the check.
    1e. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)), its subject naming this lane's row (R845(e)); push; level. Record
        hashes and parents.

  STEP 2 — The read-out (read-only; no server; no provider; no live database). Every
    code claim beside a quoted line with its path and line at HEAD, labelled CODE ORDER
    or FAKE. A line quoted from an installed SDK package carries the package, its
    installed version as importlib.metadata reports it, the file's path under
    site-packages and the line.
    2a. §1 Inputs quoted: U34's entry, its row at :554 and its confirmation at :3242
        whole (R3); row INT-j12-32 whole (R4); 12j_review_w2.md row 47 and the L12
        reader's passage L12-C8 whole; R599, R71 and R75 as the decision log states
        them; the clauses of R800 that rule what a raised cloud call's record holds and
        that the SDK clients make no retry of their own (U29); the clauses of R805 on
        an interrupted cloud run (U30); R843(b) and R844 where they rule what a raised
        call adds to the paid figure and what run() prints on every exit (U33); the
        plan's INT-ae12-2 row (the retry budget), which is beside this unit and not in
        it.
    2b. Q1 — THE PATH A RATE-LIMIT ERROR TAKES. For each transport, one table in code
        order from the provider call to the end of one paper's turn of run()'s loop:
        where the provider call is made, what stands between it and run()'s try
        (send, extract_paper, extract_with_completeness, each with whether it catches,
        records, re-raises or retries), which except clause of run() receives each
        class of exception, what each clause computes before it decides to wait, what
        it passes to time.sleep and on which attempts, and what it logs. Then, for an
        exception raised inside an except clause of that try: where it goes, stated
        from the code and from Python's rule, through run(), run_arm and the script's
        main, with what each does on the way out (the manifest's close and its status,
        U30's rollback and signal handling, U33's report line, the distribution gate,
        the papers not attempted). Then a list of every difference between the two
        transports in any of this.
    2c. Q2 — THE BLOCKING ANSWER: IS THE ROW TRUE AT HEAD. Through both transports and
        run() on a scratch database with a scratch spec (FAKE), a fake client whose
        call raises the pinned SDK's own RateLimitError class, built the way that SDK's
        own code builds it as Q3 finds, around a response object that carries the
        header under test; time.sleep replaced so nothing waits and every value it is
        given is recorded. The header values, each on the first attempt with a complete
        response after it, and the two that the row names also on the third attempt of
        three: H1 "45"; H2 "1.5"; H3 an HTTP date in each form Q3 finds the SDKs
        parse; H4 "0"; H5 "-1"; H6 an empty string; H7 a word that is not a number or
        a date; H8 an integer of ten digits; H9 no retry-after header; H10 the header
        under a name of other letter case, if the response's headers type as the SDK
        builds it is case-insensitive, and stated as not applicable if it is not; H11
        each other header Q3 finds the pinned SDKs' retry logic reads, with a value in
        its own form, retry-after absent; H12 a RateLimitError whose response is None,
        if the SDK's class can be built so. For each value and transport: whether
        run() returned or raised, and what; the values time.sleep was given; the
        papers attempted of three; how run_arm closed the run, driven through the
        script's run_arm where the scratch setup of the form's probe allows it; the
        run_calls rows; and run()'s paid_cost, calls_returned and calls_raised where
        it returned. Then one table: header value by transport, returned or raised,
        waits requested, papers attempted. State in one sentence, first, whether the
        row's finding is true at HEAD, and for which header values; if it is not true
        for one the row names, the commit that changed it.
    2d. Q3 — THE HEADER FORMS, FROM THE PINNED SDKS. Read from the installed packages
        at the pinned versions (R7), as files, each claim beside a quoted line; no
        call is made to learn any of it. For each SDK: which response headers its own
        retry logic reads to decide a wait, in what order; which forms of each it
        parses and how (the function quoted whole if it is short); what bounds or caps
        it applies and what it does with a value outside them; whether that logic runs
        at all when the client is built with max_retries=0; how its RateLimitError is
        constructed and what its response attribute is; and what type that response's
        headers are, with whether a lookup by "retry-after" is case-insensitive. Then
        the installed version of each of the three packages beside its pin. No
        provider's documentation is cited and no provider's behaviour is asserted:
        whether either provider sends a non-integer value stays the row's condition,
        and §9 says so.
    2e. Q4 — WHAT THE WAIT DOES. From Q1 and Q2, stated from quoted lines and the
        probe: the value each handler would sleep for, by attempt, for H1 to H12; that
        the conversion runs on the third attempt, where no wait follows; whether any
        line bounds the wait an integer header can ask for; what a zero and a negative
        value do; what the log line's format does with each value it could be given;
        and what an interrupt during a wait meets (U30), from the code, not driven.
        Listed, not designed.
    2f. Q5 — THE PIN. Whether a change confined to the two rate-limit handlers, or to a
        helper they would call, can move either local pin or a cloud arm's own prompt
        or request hash, argued from quoted lines (the U33 read-out's Q5 is the
        starting point; re-read at HEAD). The instrument is not run.
    2g. Q6 — WHAT THE ROW DOES NOT NAME. From Q1 to Q4, stated once each, with whether
        the entry's acceptance test as worded would see it: what max_retries=0 does to
        the row's condition (E2); a wait with no upper bound; a zero or negative
        value; a header the SDKs read and these handlers do not; any other exception
        class of the pinned SDKs that carries a retry-after and reaches the sibling
        "except Exception" clause with its 2 s and 4 s waits; the two existing tests'
        one header form and their file's fixture (R6); R6's two doc lines. Listed, not
        designed.
    2h. §4 Census: census_u34a.py in census_u33a.py's form (AST, with plain text lines
        where a string is the subject; declared completeness stated), over engine/,
        scripts/, analysis/ and tests/: every read of a response's or an exception's
        headers; every string "retry-after" or "retry_after"; every time.sleep call
        with what it is given; every except clause of the two run() loops with the
        class it names and whether its body can raise before it finishes; every place
        a pinned SDK's exception class is named; every test that builds or fakes a
        RateLimitError or a headers object.
    2i. §5 The probe (FAKE, fake_probe_u34a.py → .txt, on fake_probe_u33a.py's scratch
        setup and fake SDK classes, read and quoted first): Q2's values through both
        transports; the acceptance test's statement, "does not raise out of the run",
        evaluated at HEAD for H2 and for H3. The output records that no real SDK
        client was constructed, no socket opened and no httpx request sent, for both
        providers, that nothing slept, with every value time.sleep was given, and
        appends the Ollama journal for its window. A response object built in memory
        to carry a header is not a client and is not a request.
    2j. §7 Options for the ruling, each with what it records and what it costs, none
        recommended as decided. If the row is still true: what a handler does with a
        value it cannot use (fall back to its backoff, as the entry's test name says;
        or parse the forms Q3 found, as the SDKs do), with what each would wait for H1
        to H12; whether the wait is bounded and at what; where the conversion sits
        (in each handler, which the entry's two files cover; or one helper in
        engine/cloud/base.py, which adds a third file to the entry's list); whether
        the conversion still runs on an attempt that will not wait; what is logged. If
        the row is no longer true for a value it names: what is left of the entry. In
        either case: every file touched; the acceptance test's shape and seams (both
        transports, a fake client raising the SDK's own class, the header forms from
        Q3, no real client, no real wait, not in tests/test_cloud_extraction.py, B14);
        where the change sits against the pin; what U34 does not fix and whose it is
        (Q6's list, INT-ae12-2). §8 findings; §9 what could not be established
        read-only.
    2k. Commit the read-out (12am_U34A/12am_U34A.md), census_u34a.py/.txt and
        fake_probe_u34a.py/.txt, and step 0's job-read files, if any, into 12al_close/
        under their names: the staged set exactly those, nothing under engine/, tests/,
        scripts/ or data/ (asserted); no file staged that holds a path under a home
        folder or worktree of another lane which no file tracked at HEAD holds. For
        that read: such a place is another lane's project directory, a worktree of
        it, or a scratch or data directory of its own; ~/logs is the host's shared log
        directory and is not one (R842(d)); a path under site-packages of this
        project's own environment is not one. A file that holds one is held out and
        reported, the path not written into any committed file. Fingerprint IDENTICAL
        before and after the push; level; the ledger row as 1e states. Record hashes.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; any job that had run was read.
  G2. Item 0 one commit that passed 1d in one chain: r849.txt at the architect's hash;
      Block 247 by the tool; no row changed; the rules files untouched by content; the
      brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. Q2's one sentence stated from the probe before §7 is written; Q1–Q6 each answered
      from quoted code; Q3 answered from the installed packages' own lines, with their
      versions beside the pins; both transports driven through every header value, or
      the value named in §9 with the line that prevents it; the census and probe
      committed with their declared completeness; no SDK client constructed, no socket
      opened and nothing slept; no query on live; the journal window empty of loads; no
      file outside 12am_U34A/ in the commit but step 0's job-read files; pushed, level,
      fingerprint IDENTICAL; ledger.

OUT OF SCOPE: U34's design and build; any edit under engine/, tests/, scripts/,
  analysis/, docs/architecture/, docs/inventory/ or CLAUDE.md; any schema change; U35
  and later units; the retry budget and the repeated identical request (INT-ae12-2);
  whether either provider sends a non-integer retry-after (no call, no documentation);
  any change of an SDK pin; the tools items; the held files; the untracked directory
  in claude-config; who sent any model load; the closeout, the band and the recount;
  /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request, no restart, no live write, no query on live, no real wait. A count arrived
  at by eye is INFERRED; a computed value is reported with its command. The read-out
  states options and what each costs; it recommends nothing as decided — the decision
  is the PI's after it (R801(g)). A departure from a value this brief gives is
  reported before the check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) pre-check table, with any job read; (1) item 0 — the block file
  with its model quoted, the render comparison, r849.txt's hash, the brief file's
  sha256, bytes and lines, the check verbatim, chain, hashes, numstat, the plan's new
  sha256, bytes and lines, fingerprint, the ledger message; (2) Q2's one sentence first,
  then Q2's table whole, then Q3's answer with its quoted SDK lines, then the answers
  to Q1 and Q4–Q6 in plain sentences, then the read-out's §7–§9 as committed and the
  probe's outputs quoted; (3) contradictions and findings, numbered, each with its
  quoted line; (4) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool
  refuses or that does not read (1b), or a check failure or crash at 1d (R763(c)) = STOP
  before the item-0 commit. An expectation mismatch (E1–E4) is reported and the work
  continues. A code or record line not found as R2–R8 quote it is a finding; the code
  and the record govern and the read-out proceeds from them. An installed SDK version
  that differs from its pin is a finding: Q3 is answered from what is installed, the
  difference stated first, and the work continues. A header value of Q2 that cannot be
  driven without a real client or a real wait is not driven: it is named in §9 with
  the line that prevents it. A spec premise that does not survive contact with disk is
  a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U34's design or build. Await the next brief or
  ruling in this session.
  STOP-12AM-U34A

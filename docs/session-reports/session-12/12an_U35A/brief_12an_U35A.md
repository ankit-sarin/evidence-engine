CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R854, PI ruling 2026-12-12 UTC; not on disk)
================================================================================

R854 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 252). The lines between the two marker lines, exclusive of the markers, are the
byte content of r854.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r854.txt: sha256 c968e6a04c49574fd0a1be91856cbf54671cc9dc3ee789b50b20422a3f645ec9,
            8681 bytes, 105 lines, one trailing newline.

===== BEGIN r854.txt =====
RULING [evidence-engine 12an-R854] — 12an-OPEN accepted; session 12an is open; the gate's
  1069.78 s inside the band and a clean member of the series; the units line written and
  the recount's exit as expected; readings; the PI's words: "after its report, U35's Phase
  A (12an-U35A)"; no standing rule
STATUS: PI ruling, 2026-12-12 UTC, session 12an, on architect recommendation, on the PI's
  words "after its report, U35's Phase A (12an-U35A)" and the 12an-OPEN final report (item
  0 4e9e2697335a436ace01460d976b82e6d34c88ba; evidence
  ec0553fef9d8acd46d20b6c99b62568efcf5ef1f). Transcribe at item 0 of the 12an-U35A brief
  below, by transcribe_ruling.py, in the block after R853's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12an-OPEN final report, quoted; wrapped lines joined): "12an-OPEN ran through
    without a stop: item 0 and the evidence are committed and pushed in both repositories,
    the gate is green inside the band, and the live database fingerprint was IDENTICAL at
    every check."; "HEAD at the open was 41165042f89088f1ca4e454f5fec4869c4bfb355, a child
    of 22371d5."; "Class: another lane's ledger rows only — seven rows of
    surgical-cv-surf-b, committed 2026-12-11T17:49:20Z."; "Level; this lane's rows 733 at
    both commits."; "One match, at primer.md lines 43–47 (a reading); none of its "−" lines
    is present."; "match on 90e4f98 (tree = c653598's), 3,725 passed in 1213.06 s, ids 0/0";
    "match on 90e4f98, 3,725 passed in 1069.59 s, ids 0/0"; "E10: no model load since the
    12am session's last entry."; "Ledger commit 8f2838f27c7ead4b880b5e362ce505d28605731b,
    parent 4116504, row 2026-12-12T19:22:33Z, no foreign rows, staged name PROJECT_LEDGER.md
    only."; "Both equal the architect's hashes on the first write."; "Plan: numstat +220 /
    −0; now b195bd5fd9fc7d540af1642baeaa1000e567a19780e22535ee1e3e2351373de1, 4,010,362 B,
    24,656 lines. "Ends at" lines 206 → 208; INT- rows 217 / 217; rules files byte-equal to
    HEAD's."; "Dated lines 28 → 29; the recount's pattern gives ('40', '38') as its last
    match."; "Open check: exit 0, RESULT: PASS (0 mismatches), one SKIPPED line"; "Recount:
    exit status 1, as expected. Rows 291, 95 / 59 / 137, 0 unclassed; dated lines 40 / 38;
    expected_holds false. Its JSON differs from the committed one in exactly the three
    lines R7 names (E2)."; "R510: 217 at 90e4f98, 217 at 4e9e269; in 0, out 0, no class or
    package move."; "Wall: 1069.78 s, inside 918–1121 s (E4 held)."; "Hold: not needed. The
    snapshots before and after name surgical-cv's uvicorn service only."; "Journal window:
    no model load; the only requests are the gate's own three after-reads."; "Commit
    ec0553fef9d8acd46d20b6c99b62568efcf5ef1f, parent 4e9e269; 31 files, +13,705. Ledger
    commit fbc01b52c689ee3d9f24e0cca968536ee1e80d0f, parent 8f2838f, row
    2026-12-12T19:43:44Z, no foreign rows, staged name PROJECT_LEDGER.md only."; "The read
    over the 31 files found no path of another lane that the record does not hold; no file
    held out."; "The temp root was 1,899,223,899 B before the gate and 3,422,071,338 B after
    (the gate's pytest-214 added); nothing emptied."; "I printed the first 40 characters of
    three header lines of ~/scratch/12am-open/lane_models_read.txt, a file the brief says
    is hashed and not quoted. Nothing of it was written to any file or commit."
  READ (CC's): the step-0 section and its I1, I2, I5, I6 and I8 lines; the D14 list;
    findings 1 to 7.
  READ (the architect's clone at origin main ec0553fef9d8acd46d20b6c99b62568efcf5ef1f): the
    two hashes in STATUS in a straight chain on 90e4f98; 12an_open/brief_12an_OPEN.md,
    12am_close/r852.txt and 12am_close/r853.txt equal to the architect's copies by cmp; the
    plan's sha256 b195bd5fd9fc7d540af1642baeaa1000e567a19780e22535ee1e3e2351373de1, 4010362
    bytes, 24656 lines, last line "The decision log in this file ends at R853."; git diff
    --numstat 90e4f98 4e9e269 listing five files, the plan "220 0"; git diff --stat 4e9e269
    ec0553f, "31 files changed, 13705 insertions(+)"; 12an_open/gate_12an_open/gate_wall.txt,
    "wall: 1069.784644888 s"; that directory's host_snapshot_before_gate.txt and
    host_snapshot_after_gate.txt, each naming one concurrent job, a uvicorn process of
    another lane started 2026-12-11 17:42:46; the same uvicorn command line once in the
    host_snapshot_before_gate.txt of 12al_open/gate_12al_open/, 12al_U33B/gate_u33b/ and
    12am_open/gate_12am_open/; the 12an gate's temp_root_after.txt, whose entries are
    pytest-211 and pytest-212 (last changed 2026-12-11 17:17:25 and 17:30:29), pytest-213
    (2026-12-12 09:17:52) and pytest-214 (2026-12-12 19:42:09), the link pytest-current
    pointing to pytest-214 from 19:24:24; git diff --stat c653598 HEAD on engine tests
    scripts analysis review_specs, empty.
  INFERRED: none that a clause below rests on.

R854(a) — The 12an-OPEN final report is accepted as printed. Item 0 4e9e269 (Blocks 250 and
  251 by the tool, each header one sentence in its model's order; r852.txt, r853.txt and
  the brief file equal to the architect's copies; the 12am lane-line copy; the one dated
  units line with its empty line, no plan line removed; the plan +220 / −0; the rules
  files untouched), ledger 8f2838f, no foreign rows. The evidence commit ec0553f (the
  gate's nineteen files, the launcher's stdout and the hold snapshot; the job reads of
  2026-12-11 and 2026-12-12; the between-session read), ledger fbc01b5, no foreign rows.
  I1 to I8 held, and the report names no expectation as missed. Session 12an is open on a
  verified base. The count so far in 12an: no stop; no pause; no architect's error.
R854(b) — The gate is accepted as green: the 12an block's counts line for line, ids 0 / 0, no
  model load in its window, launched as a unit. Its wall time, 1069.78 s, is inside
  918–1121 s (R853(b)). It enters the series as a standard gate with nothing beside it: no
  hold was needed; its snapshots name one job, another lane's uvicorn service, which the
  before-gate snapshots of three gates already read as clean also name; and the temp
  root's listing after it shows no test run of another lane inside its window. The series
  on this host state is now eight: 1134.03 and 1144.81, both confounded; 999.15, 1000.13,
  1025.09 and 1053.46; 1211.44, confounded; and 1069.78. The 12an closeout cuts its
  figures as R853(b) orders, and its wrap ruling sets the band.
R854(c) — The dated units line is on disk as R853(c) ordered, and the recount's exit status
  1 with dated lines 40 / 38 is the expected result of it (R853(h)), not a fault. From
  here 12am_close/recount_12am_close.py's own expectation no longer holds on the current
  plan; the 12an closeout writes the next recount script, whose expectation starts from 40
  fix units, and until then a recount by the 12am script is read by its rows and classes.
R854(d) — Readings, no row. Finding 1: claude-config was one commit past the wrap's, 4116504,
  carrying seven ledger rows of another lane and nothing else; it is accepted, and this
  clause is its record. Finding 2, two top-level scratch entries the brief's list did not
  account for, counted and not named, and one other entry's changed time, is a reading.
  Finding 3, the 2026-12-11 nightly's 1213.06 s beside 1069.59 s the next day, both
  matching, is a reading; what ran beside it is not established and no read-out is
  ordered. Finding 4 is CC's and is a reading: forty characters of three header lines of
  a file the brief said to hash and not quote were printed to the session and written to
  no file and no commit; the brief below restates the bound for its own steps. Finding 5,
  the refs file written after the fetch from a read made before it, is accepted as
  reported. Finding 6, two attribution lines on this session's
  commits, is a reading. Finding 7, the open check's output naming three processes of
  another lane, in scratch only, joins the tools items. The shared temp root at 3.4 GB
  after the gate joins the cross-lane readings for dgx-infra. The lane-model list is
  unchanged since b5af93d, which the PI carries to the workbench.
R854(e) — The 2026-12-13 pair and each later one is read by the first brief after it runs
  (R749(b)), the nightly against 12am_close/expected_nightly_20261211.md while the engine
  tree is c653598's.
R854(f) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next, on the PI's words: U35's Phase A (the brief below), read-only.
===== END r854.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12an-U35A] — U35's Phase A read-out ("Opt-in and the manifest
  enforced by the extractor classes"; INT-j12-33). Item 0: R854 as the next block; this
  brief committed as pasted; no row closed; no standing rule. Read-only on engine/,
  scripts/ and tests/; STOP before any edit.
PURPOSE: Put on disk, before any design, where a cloud arm's opt-in and its run manifest
  are enforced at HEAD, what an extractor class does when it is used outside an open run
  of an enabled arm, what the "no API calls" paths of the cloud script do to a database,
  and whether the row's finding is still true: the row was written before the cloud
  path gained its call records (U29), its interrupt handling (U30), its claim events
  (U40), its cost ceiling (U33) and its rate-limit helper (U34). Mixed: one docs commit
  (item 0), one docs commit (the read-out). No engine, test, script, spec or codebook
  change. No live write. No model call. No provider call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12an-OPEN ran in. If this block as pasted does not end with the line
  STOP-12AN-U35A, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 252 appended by the tool, nothing
  else); 12an_open/r854.txt; a new directory 12an_U35A/ (brief_12an_U35A.md at item 0;
  the read-out, census and probe with outputs at step 2); 12am_close/ (the job-read
  files of step 0, only if a pair has run); ~/scratch/12an-u35a/ (new); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), the codebook, docs/architecture/, CLAUDE.md, docs/inventory/, the
  tools; the id list, the glosses file and STANDING_RULES.md (not one byte); review.db
  (the fingerprint instrument only; no query on live, no connection to it of any mode
  by the probe or the census, and scripts/run_cloud_extraction.py is never run against
  it or against data/surgical_autonomy/, with any flag); any .env or API key; the ten
  held files and the lane_models_read.txt files under ~/scratch (not opened for any
  purpose by this brief, R854(d)); every clone under ~/scratch (no git command inside
  one, R822(e)); ~/claude-config/skills/.trash/ (not opened, listed, moved, removed,
  ignored or staged, R849(d)); any scratch directory other than ~/scratch/12an-u35a/,
  except where a step names a file to read as a model. The probe constructs no real
  SDK client, opens no socket, reads no provider key from the environment and writes
  no file outside ~/scratch/12an-u35a/.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/.

FORM (R784(g)(iv)): 12am_U34A/brief_12am_U34A.md (sha256
  abd491e6b9eaba1e6b9968220ae53a31739a8b203f8bfe6920d903e8b3374ddb, 524 lines) is this
  brief's form, and 12am_U34A/12am_U34A.md (sha256
  bdde41ccb19c6da4ca389beba1eb94ec2af0abb0a9fd66b4f6b9c2153072c356, 710 lines) the
  read-out's: "The blocking answer" first, then §0 scope, §1 inputs quoted, the
  questions, §4 census, §5 probe, §7 options, §8 findings, §9 what could not be
  established read-only. 12am_U34A/census_u34a.py (sha256
  08477b44b00a7801ada7760724b6006e08624e51e078af9cc06211a204ceb2d6) and
  fake_probe_u34a.py (sha256
  93cf0b059429140e74585a96f7f94797beb6ffd43df24caf3da5c417570cfa15) are the instruments'
  forms. Verify the four hashes and read the form's Section 2 whole before step 0; if it
  is not read whole, say so before step 0 and not after the work (R835(d)). This brief
  is written in full and does not rest on the form for any step's text. Where the form
  and this brief disagree, this brief governs; where either disagrees with the code or
  the record, the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). The issue time is the PI's
  message stamp, Saturday 2026-12-12 12:53 America/Los_Angeles (UTC−08:00), which is
  20:53 UTC on Saturday 2026-12-12; it is that stamp and not a reading of the box's
  clock (R838(c)). The day's window is 09:00–10:35 UTC Monday to Saturday and
  07:00–10:35 UTC on Sunday; every opening is read from date -u, never from this
  paragraph. If the clock at step 0 is inside a day's window, STOP at once and say so.
  If the clock reaches 15 minutes before an opening with a commit pending, hold with
  the work on disk uncommitted and resume in this brief after 10:35 UTC (R789(a)); say
  so. No gate is run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12an-OPEN final report, as R854 quotes it in Section 1): HEAD
    ec0553fef9d8acd46d20b6c99b62568efcf5ef1f, parent
    4e9e2697335a436ace01460d976b82e6d34c88ba, clean, level; claude-config at the ledger
    commit fbc01b52c689ee3d9f24e0cca968536ee1e80d0f (parent 8f2838f) or an accepted
    descendant (R663(b) as R834(b) reads it); six-cell INT- rows 217; fix units 40, done
    38 (R853(c)).
  READ (the architect's clone of origin at ec0553f, made after the PI's message stamp of
    TIMING; re-read on the box, not trusted):
    R1. The plan at HEAD: sha256
        b195bd5fd9fc7d540af1642baeaa1000e567a19780e22535ee1e3e2351373de1, 4010362 bytes,
        24656 lines; last line "The decision log in this file ends at R853."; last block
        251 (its header at :24508); no "**Block 252.**"; 208 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12am_close/r510_12am.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. The model for item 0, an item 0 that carries one block, its ruling file and the
        brief file and nothing else: 07275906b1a96f94eaec85e2738047c58ca3684d (12am-U34A
        item 0; three files, the plan, 12am_open/r849.txt and the brief file). Its
        block, Block 247 (plan :24077), reads "in its own commit with the brief file it
        orders" and names its report "on the PI's words "…" and "after its report,
        U34's Phase A (12am-U34A)", and the 12am-OPEN final report (item 0 <hash>;
        evidence <hash>)", each hash in backticks. 12an_open/ holds no r854.txt; no
        12an_U35A/ exists.
    R3. U35's entry, 12l_P1A/12l_P1A.md:485–492, in that file's section "## 3. Unit
        plan, in order" (:168): rows INT-j12-33; pin effect not affecting; files
        engine/cloud/base.py, engine/cloud/schema.py and scripts/run_cloud_extraction.py;
        depends on nothing; acceptance test
        "`test_an_extractor_refuses_to_send_outside_an_open_run_of_an_enabled_arm` — An
        extractor with no run raises before any send; `--progress` and `--dry-run`
        against a missing path create no file and against an existing database leave
        its fingerprint unchanged; `run_arm` on a dirty tree refuses before an
        extractor exists. Fails on the unmodified tree."; its note "Cloud. Adjacent
        item 14's `--progress` path is the one part reachable on live today: a
        write-capable open of live `review.db` that runs DDL, outside the receipted
        runner and unchecked against the 07:00–10:35 UTC window." Its row in the same
        file at :555, which names two conditions, "any caller of
        OpenAIExtractor/AnthropicExtractor.run other than run_arm (none at HEAD), or a
        --spec override file with the same review_id and a non-empty enabled_arms", and
        says "`--progress` precedes the refusal and reaches init_cloud_tables on live".
        Its confirmation at :3282 onward, which says "The opt-in check is
        select_cloud_arms in the script and CloudArmNotEnabled in open_run; only
        run_arm sets run_id" and, of adjacent item 14, "Three parts, all present"; it
        quotes code at line numbers that have since moved. Two findings the same file
        places "with U35": N52 (:3401), "R71 is held by one file's content, not by
        code", and N53 (:3402), on show_progress building CloudExtractorBase with
        PROVIDER '' and a read-write connection.
    R4. Row INT-j12-33, plan :667 (six cells; :1490 is a two-cell row, not the target):
        "Opt-in and the manifest are enforced by one caller, not by the classes", Class
        2, P1, R599; R602, with a note of 2026-10-11 placing Wave 2's adjacent item 14
        on the row: "`init_cloud_tables` runs first on the "no API calls" paths (DDL,
        and row 29's rebuild), a mistyped `--db` creates a new database file, and
        `run_arm` constructs the extractor before `open_run` can refuse". Its source:
        12j_review_w2.md row 48 (:187, L12-C12), and the reader's passage at
        12j_review_w2/readers/L12.md:148–158, which proposes "make `run()` refuse
        without a run id" and says under "Tests": "n/a — the tests are the callers that
        show the path exists."
    R5. The code at HEAD. engine/cloud/base.py: __init__ (:122) loads the spec (:124),
        resolves the arm and its price under "if self.PROVIDER:" (:126), sets
        "self.run_id: int | None = None" (:140), loads the codebook (:150), calls
        "init_cloud_tables(db_path)" (:164) and opens "sqlite3.connect(db_path)"
        (:167). send (:269) records a call only under "if self.run_id is not None:"
        (:307, :312) and, after the provider call returns, has "if self.run_id is
        None:" / "return response" (:315–316). No line of engine/cloud/ holds
        "enabled_arms". engine/cloud/schema.py: init_cloud_tables (:44) opens "conn =
        sqlite3.connect(db_path)" (:46), runs "conn.executescript(_CLOUD_SCHEMA)" (:47),
        two conditional ALTERs (:51, :60), a rebuild that renames and drops a table
        (:73–92) and "conn.commit()" (:95). The two transports read their key in
        __init__, "os.environ.get("OPENAI_API_KEY")" (openai_extractor.py:40) and
        "os.environ.get("ANTHROPIC_API_KEY")" (anthropic_extractor.py:41), and build
        their client there (:47; :48); run is at :144 and :149.
        scripts/run_cloud_extraction.py: select_cloud_arms (:43) raises
        CloudArmNotEnabled for an arm outside "spec.cloud.enabled_arms";
        _cloud_arm_names (:59) opens "file:{db_path}?mode=ro" (:62); show_progress (:70)
        and dry_run (:86) each call "init_cloud_tables(db_path)" (:72; :88) and then
        build "CloudExtractorBase(db_path, spec_path)" (:74; :89); run_arm (:98) builds
        "EXTRACTORS[provider](db_path, spec_path, arm_name=arm_name)" (:112) before
        "rm.open_run(" (:115) and sets "extractor.run_id = handle.run_id" (:118). In
        main: "spec = load_spec_for(review, args.spec)" (:214); "db_path = args.db or
        str(data_root_for(review) / "review.db")" (:215); maybe_background (:219); "if
        args.progress:" (:221) before "arms = select_cloud_arms(spec, args.arm)" (:226);
        "if args.dry_run:" (:235) after it; run_arm called at :246.
        engine/core/run_manifest.py: open_run (:487) raises DirtyTree (:564) and
        CloudArmNotEnabled (:577). Under engine/, scripts/ and analysis/ the only
        constructions of the classes are the three in the script (:74, :89, :112), and
        the only calls of init_cloud_tables are base.py:164, the script's two and
        engine/migrations/014_cloud_tables.py:44.
    R6. Tests. A grep under tests/ for a call of one of the three class names lists six
        files: test_cloud_extraction.py, test_request_capture.py, test_run_manifest.py,
        test_u30_cloud_interrupt.py, test_u31_cloud_response_repair.py and
        test_u32_cloud_transports_agree.py. A class built another way (a subclass, a
        fixture) is not in that list, and the census (2h) is the count of record.
        tests/test_run_manifest.py holds
        test_a_dirty_tree_is_refused (:171),
        test_the_cli_refuses_an_arm_outside_enabled_arms_before_any_request (:342),
        test_no_arm_and_nothing_enabled_proceeds_and_sends_nothing (:356) and
        test_an_enabled_arm_named_on_the_cli_is_selected (:367).
        tests/test_cloud_extraction.py holds test_progress_no_api_calls (:612) and
        test_dry_run_no_api_calls (:618). tests/test_u29_cloud_call_record.py:299,
        test_outside_a_run_nothing_is_recorded_and_the_exception_passes, sets "i.run_id
        = None" and its docstring reads "preservation: with no run on the instance, a
        raising provider call writes no row and its exception passes."
    R7. review_specs/surgical_autonomy.yaml:95 reads "  enabled_arms: []".
  INFERRED — BLOCKING: I1. The engine tree is unchanged since c653598 (git diff --stat
    c653598 HEAD on engine tests scripts analysis review_specs, empty).
  INFERRED — expectation (report a mismatch, continue):
    E1. The row's main finding is still true at HEAD on both transports: an extractor
        built for an arm the spec does not enable, with no run opened, makes its
        provider call when run() or extract_paper is called, and that call is recorded
        nowhere.
    E2. Adjacent item 14's three parts are still present: --progress and --dry-run run
        DDL through init_cloud_tables; a --db path that does not exist is created as a
        file; run_arm builds the extractor, and with it the client, before open_run
        can refuse.
    E3. Six-cell INT- rows are 217 before and after item 0, and the plan's "−" count at
        item 0 is zero.
    E4. Nothing is predicted about Q3 to Q7. The architect has not read: the two
        transports' run() or extract_paper beyond the lines R5 quotes; store_result or
        what U40's event writer does with run_id None; open_run beyond its two
        refusals; load_spec_for beyond its review_id test; the body of
        init_cloud_tables's rebuild condition; migration 014; any test file beyond the
        names and lines of R6; or what the committed fingerprint record holds of a
        column's NOT NULL.

CONTRACT (steps, in order; evidence under ~/scratch/12an-u35a/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values and R2's
    last sentence. claude-config as MEASURED or a descendant, every commit past fbc01b5
    classed, the five lane lines one run (R834(b)), this lane's rows none missing; a
    pending foreign row carried and named (R654(d)); git status --porcelain there
    printed whole, "clean" meaning clean but for other lanes' pending ledger rows and
    the one untracked directory skills/.trash/, while it is the only such entry
    (R849(d)); no git add of a directory there, and each ledger commit's staged names
    printed first. I1. Fingerprint --compare IDENTICAL. Then the jobs (R854(e)): if a
    07:00 health run or a 09:00 nightly of 2026-12-13 or later has run, each is read as
    the 12an open's step 1 read one, the nightly governed against
    12am_close/expected_nightly_20261211.md with its ids 0 / 0 against
    12am_close/collected_ids_12am_close.txt and the HEAD it ran on, the health run a
    reading in the form of its day's kind (2026-12-13 is a sweep day if date -u and the
    log say so), and its files are written under ~/scratch/12an-u35a/ in the names the
    12an open used for 2026-12-12. A mismatch in anything but a health reading = STOP
    before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's 0727590 (the block's metadata keys, the report
    clause, the check, the ledger message). If the check is made from that item 0's
    check by replacement, it is read whole before its dry run: its diff against the
    model printed whole and every literal that names a ruling, a block, a row, a
    commit, a hash, a path or a count listed beside its source in this brief
    (task-only, restated from R852(c)).
    1a. 12an_open/r854.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12an-u35a/block252.json in the model's key set: tag R854; transcribed
        = the commit's UTC date (R775(a)); item "item 0 of the 12an-U35A brief"; made_by
        PI; made_date 2026-12-12; session 12an; report as R854's STATUS names it, whole
        — the PI's words and the 12an-OPEN final report with its two hashes, in
        backticks; report_short the same with short hashes; sentence model, followed
        "12an-U35A brief"; prev_ends R853; "beside" in the model's words for a commit
        that carries the block and the brief file, read from Block 247's header.
        Render to stdout, compare the element order with Block 247's, then --append. If
        the tool refuses, or the header does not read as one sentence, STOP before
        --append and report the render.
    1c. 12an_U35A/brief_12an_U35A.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AN-U35A line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    1d. The item-0 check (R772(c)): --check-plan byte-identical for Block 252; the
        plan's numstat read, its "−" count zero (E3); the plan equal to HEAD's with
        Block 252 appended and nothing else (computed); the "ends at" lines counted
        before (R1, 208) and after, every earlier one kept; the last line "The decision
        log in this file ends at R854." once; r854.txt equal to 1a's; the three rules
        files byte-equal to HEAD's and unstaged (R777(b)); six-cell INT- rows counted
        before and after by R1's method, 217 and 217; the staged set exactly three
        paths: the plan, 12an_open/r854.txt and 12an_U35A/brief_12an_U35A.md. Evidence
        by a redirect inside the check; quote the check.
    1e. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)), its subject naming this lane's row (R845(e)); push; level. Record
        hashes and parents.

  STEP 2 — The read-out (read-only; no server; no provider; no live database). Every
    code claim beside a quoted line with its path and line at HEAD, labelled CODE ORDER
    or FAKE. Every database the probe touches is a scratch file it made under
    ~/scratch/12an-u35a/, built by the engine's own migrations as the form's probe
    builds one; "fingerprint" below means the fingerprint instrument's overall hash of
    such a scratch file, taken before and after.
    2a. §1 Inputs quoted: U35's entry, its row at :555 and its confirmation at :3282
        whole, with N52 and N53 (R3); row INT-j12-33 whole with its note (R4);
        12j_review_w2.md row 48 and the L12 reader's passage L12-C12 whole, and the
        read-out's "New adjacent items" entry 14 whole; R599, R602 and R71 as the
        decision log states them; the plan's rows C10 and INT-i12-10 (U36's, beside
        this unit and not in it); the clauses of R800 that rule what is recorded
        outside a run (U29), of R798 on what the cloud store writes and what it needs
        from a run (U40), of R805 on run_arm's close (U30), and of R843 and R844 on
        what run() counts and prints (U33); the standing rule on the day's window,
        R812(a), as STANDING_RULES.md states it.
    2b. Q1 — WHERE OPT-IN AND THE MANIFEST ARE ENFORCED. One table in code order for
        each entry into the cloud path — the script's main with --progress, with
        --dry-run, with --arm; run_arm; each class's __init__; run(); extract_paper;
        extract_with_completeness; send; store_result — giving for each: whether it
        reads spec.cloud.enabled_arms, and where; whether it requires a run id, and
        what it does without one; what it has already done by the time the first
        refusal that could fire does fire (spec loaded, codebook loaded, key read from
        the environment, client built, init_cloud_tables run, a read-write connection
        opened, a manifest row written). Then the order of main's steps before each of
        its three paths' first database open, the identity gate and maybe_background
        among them. Then a list of every difference between the two transports in any
        of this.
    2c. Q2 — THE BLOCKING ANSWER: IS THE ROW TRUE AT HEAD. Four parts, each driven on
        scratch (FAKE), each answered in one sentence first.
        (i) The classes. For each transport, with a fake client in place of the SDK's
            and a scratch spec: an extractor built for an arm that is declared and
            priced and is not in enabled_arms, no run opened; then run() and, apart,
            extract_paper on one paper. Reported: whether the constructor refused;
            whether the fake client was called and with what; the run_calls,
            run_manifests, cloud_extractions, cloud_evidence_spans and event rows
            before and after; what run() returned or raised. The same with the arm
            enabled and no run opened. The same through run_arm with the arm enabled,
            as the reference.
        (ii) The spec override (N52). The script's main, in process, with --spec naming
            a scratch copy of a spec whose review_id equals the scratch review's and
            whose enabled_arms names an arm, and --arm naming it: whether anything
            refuses, what the manifest records as the spec's path and hash, and what
            in the code ties "the review's spec" to the file under review_specs/.
            Stated from quoted lines and driven only against the scratch review.
        (iii) The "no API calls" paths (adjacent item 14). show_progress and dry_run,
            each (a) against a path that does not exist in an existing scratch
            directory, (b) against a scratch database fresh from the migrations, (c)
            against a scratch database from which the two cloud tables have been
            dropped, and (d) against a scratch database whose cloud_evidence_spans is
            in the older shape the rebuild branch of init_cloud_tables tests for, if
            that shape can be built from that branch's own condition as quoted.
            Reported for each: whether a file was created and what it holds; the
            statements run, by a trace on the connection or from the code; the
            fingerprint before and after; whether the rebuild branch ran; what
            connection modes were opened. Whether live would take any of those
            branches is answered only from committed files (the fingerprint record,
            the migrations, the plan's row C10), never from live; if they do not
            settle it, §9 says so.
        (iv) run_arm on a dirty tree. With git_state faked dirty, or in a scratch
            clone made dirty for the purpose under ~/scratch/12an-u35a/ and used for
            nothing else: what exists when open_run refuses (the extractor, the
            client, the key read, the DDL, the connection), what is left on disk
            after, and what main prints and returns. The same for an arm the spec
            does not enable that reaches run_arm without passing select_cloud_arms.
        Then one table: path by condition — sent or not, recorded or not, database
        changed or not, file created or not. State in one sentence, first, whether
        the row's finding and each part of its note are true at HEAD; if one is not,
        the commit that changed it.
    2d. Q3 — WHAT AN EXTRACTOR WITHOUT A RUN CAN WRITE. From quoted lines and (i): with
        run_id None, what store_result writes to the legacy tables and to the event
        store, what U40's writer does without a run, what U33's counts and report
        line do, what U30's rollback and close meet, and what the distribution check
        reads. Listed, not designed.
    2e. Q4 — WHO BUILDS AN EXTRACTOR, AND HOW. Every construction of the three classes
        and every call of run(), extract_paper, extract_with_completeness and send,
        under engine/, scripts/, analysis/ and tests/, by file, with for each test
        construction: whether a run is opened on the instance, whether run_id is set
        by hand, whether the arm it names is in its spec's enabled_arms, and whether
        it reaches send. Then the count of test functions that would raise under each
        of three readings of the entry's first sentence — a refusal in send without a
        run id; a refusal in run(); a refusal in the constructor — computed from the
        census, with the tests whose stated purpose is the behaviour outside a run
        named (R6's last). Counts by the census script, none by eye.
    2f. Q5 — THE PIN. Whether a change confined to the entry's three files, or to the
        two transports' constructors, can move either local pin or a cloud arm's own
        prompt or request hash, argued from quoted lines (the U34 read-out's Q5 is the
        starting point; re-read at HEAD). The instrument is not run.
    2g. Q6 — THE WINDOW, THE LOCK AND THE RUNNER. From quoted lines only: whether any
        path of the cloud script takes the experiment lock or reads the clock against
        the day's window before it opens a database; what "the receipted runner" of
        the entry's note is at HEAD and whether the cloud script goes through it; what
        maybe_background does before --progress returns. Listed, not designed; whether
        the script should take the lock is the ruling's.
    2h. §4 Census: census_u35a.py in census_u34a.py's form (AST, with plain text lines
        where a string is the subject; declared completeness stated), over engine/,
        scripts/, analysis/ and tests/: Q4's constructions and calls; every read or
        write of run_id; every read of enabled_arms; every call of init_cloud_tables;
        every sqlite3.connect on a cloud-path file with its mode; every open_run call
        with its cloud_arms argument; every place CloudArmNotEnabled or DirtyTree is
        raised or caught.
    2i. §5 The probe (FAKE, fake_probe_u35a.py → .txt, on fake_probe_u34a.py's scratch
        setup and fake SDK classes, read and quoted first): Q2's four parts; the
        acceptance test's three statements, evaluated at HEAD one by one — "An
        extractor with no run raises before any send"; "`--progress` and `--dry-run`
        against a missing path create no file and against an existing database leave
        its fingerprint unchanged"; "`run_arm` on a dirty tree refuses before an
        extractor exists" — each as holds or fails with the line that decides it. The
        output records that no real SDK client was constructed, no socket opened, no
        httpx request sent and no provider key read, for both providers, that every
        database path it opened lies under ~/scratch/12an-u35a/, and appends the
        Ollama journal for its window.
    2j. §7 Options for the ruling, each with what it records and what it costs, none
        recommended as decided. If the row is still true: where the refusal sits (in
        send; in run(); in the constructor; in more than one), with Q4's count of
        tests each would turn red and what each leaves reachable; how an extractor
        comes to hold a run (set by hand as now; passed to the constructor; opened by
        the class), and what that does to the order of open_run and construction in
        run_arm, given that open_run takes the extractor's connection today; whether
        the class checks enabled_arms itself or trusts the run's manifest; what the
        "no API calls" paths open (a read-only connection and no DDL; what they do
        when the cloud tables are absent; what they do with a path that does not
        exist) and whether they still build a class at all (N53); whether
        init_cloud_tables stays in the constructor; what the spec override may do
        (N52: refuse an override whose enabled_arms differs from the review's own
        spec; record it and allow it; leave it); what existing tests that pin the
        behaviour outside a run become. If a part of the row or its note is no longer
        true: what is left of the entry. In either case: every file touched, set
        beside the entry's three; the acceptance test's shape and seams (both
        transports, a fake client, scratch databases, no real client, not in
        tests/test_cloud_extraction.py, B14); where the change sits against the pin;
        what U35 does not fix and whose it is (U36's row; C10's rebuild on live; Q6's
        list). §8 findings; §9 what could not be established read-only.
    2k. Commit the read-out (12an_U35A/12an_U35A.md), census_u35a.py/.txt and
        fake_probe_u35a.py/.txt, and step 0's job-read files, if any, into 12am_close/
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
  G2. Item 0 one commit that passed 1d in one chain: r854.txt at the architect's hash;
      Block 252 by the tool; no row changed; the rules files untouched by content; the
      brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. Q2's sentences stated from the probe before §7 is written; Q1–Q6 each answered
      from quoted code; both transports driven through Q2(i); every count of Q4 from
      the census; the census and probe committed with their declared completeness; no
      SDK client constructed, no socket opened, no provider key read; no connection to
      live and the cloud script never run against it; every scratch database under
      ~/scratch/12an-u35a/; the journal window empty of loads; no file outside
      12an_U35A/ in the commit but step 0's job-read files; pushed, level, fingerprint
      IDENTICAL; ledger.

OUT OF SCOPE: U35's design and build; any edit under engine/, tests/, scripts/,
  analysis/, docs/architecture/, docs/inventory/ or CLAUDE.md; any schema change; running
  migration 014 or init_cloud_tables against live, or any read of live's schema; U36
  and later units (INT-i12-10); C10; the retry budget (INT-ae12-2); enabling a cloud
  arm, or any change to a spec under review_specs/ (R71); the tools items; the held
  files; the untracked directory in claude-config; who sent any model load; the
  closeout, the band and the recount; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request, no restart, no live write, no query on live, no connection to live. A count
  arrived at by eye is INFERRED; a computed value is reported with its command. The
  read-out states options and what each costs; it recommends nothing as decided — the
  decision is the PI's after it (R801(g)). A departure from a value this brief gives is
  reported before the check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) pre-check table, with any job read; (1) item 0 — the block file
  with its model quoted, the render comparison, r854.txt's hash, the brief file's
  sha256, bytes and lines, the check verbatim, chain, hashes, numstat, the plan's new
  sha256, bytes and lines, fingerprint, the ledger message; (2) Q2's sentences first,
  then Q2's table whole, then Q4's three counts with the census command, then the
  answers to Q1, Q3, Q5 and Q6 in plain sentences, then the read-out's §7–§9 as
  committed and the probe's outputs quoted; (3) contradictions and findings, numbered,
  each with its quoted line; (4) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool
  refuses or that does not read (1b), or a check failure or crash at 1d (R763(c)) = STOP
  before the item-0 commit. An expectation mismatch (E1–E4) is reported and the work
  continues. A code or record line not found as R2–R7 quote it is a finding; the code
  and the record govern and the read-out proceeds from them. A part of Q2 that cannot
  be driven without a real client, a provider key, a connection to live or a write
  outside ~/scratch/12an-u35a/ is not driven: it is named in §9 with the line that
  prevents it. A spec premise that does not survive contact with disk is a finding,
  not an obstacle.

HANDBACK: Stop and report. Do not start U35's design or build. Await the next brief or
  ruling in this session.
  STOP-12AN-U35A

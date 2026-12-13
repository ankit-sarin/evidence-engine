CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R855, PI ruling 2026-12-13 UTC; not on disk)
================================================================================

R855 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 253). The lines between the two marker lines, exclusive of the markers, are the
byte content of r855.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r855.txt: sha256 f5c59a7e2b0e9955a58bfbd727359943284a0360eb8c893cb118f48a12833f27,
            12738 bytes, 158 lines, one trailing newline.

===== BEGIN r855.txt =====
RULING [evidence-engine 12an-R855] — 12an-U35A accepted; U35's row and its note are true at
  HEAD on both transports; the PI's words on its design: "1 A 2 A 3 A 4 A5 A" and "amend
  R800(b)"; U35's design: send refuses outside an open run that names the arm, read from
  the run's own manifest row; run_arm refuses before an extractor exists, by the refusals
  open_run itself uses; the "no API calls" paths read only and build no class; the
  constructor creates no table and no file; a cloud run's manifest records its spec file;
  R800(b)'s sentence on calls outside a run amended; readings; no standing rule
STATUS: PI ruling, 2026-12-13 UTC, session 12an, on architect recommendation, on the PI's
  words "1 A 2 A 3 A 4 A5 A" and "amend R800(b)" and the 12an-U35A final report (item 0
  8d632cfad16fd062b222467fafd640758aa2c5e9; read-out
  c3b564061f136590814cb2d44048906d6627b0fa). Transcribe at item 0 of the 12an-U35B brief
  below, by transcribe_ruling.py, in the block after R854's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12an-U35A final report, quoted; wrapped lines joined): "Item 0 and the
    read-out are both committed and pushed, the fingerprint was IDENTICAL at every compare,
    and nothing stopped. The blocking answer: the row's finding and all three parts of its
    note are still true at HEAD, on both transports."; "Commit:
    8d632cfad16fd062b222467fafd640758aa2c5e9, parent ec0553f; three files, +795 / −0 (plan
    +116, brief +574, r854.txt +105)."; "Plan now:
    f48bdd9df50d3c6b1fc7f8c17a66abff80170a45bf46b7ebb21e2a0bd08d3aef, 4,023,590 B, 24,772
    lines."; "Commit c3b564061f136590814cb2d44048906d6627b0fa, parent 8d632cf; five files
    under 12an_U35A/, +2,683. Ledger adf8accedb802424c0e9f7dec76dc7fea1757e23, parent
    4f47afd, row 2026-12-12T22:15:07Z, no foreign rows."; "none of 2026-12-13 had run; no
    job-read file written"; "The classes: true. A transport built for a declared, priced
    arm that is not in enabled_arms, with no run, constructs without refusal and run()
    makes its provider call with the paper's text. No run_calls row and no manifest is
    written."; "DirtyTree is raised after the extractor, the DDL, the key ask and the
    client."; "fake SDK client constructions: {'openai': 12, 'anthropic': 10}; provider
    calls made to the fake: 18; httpx sends 0; socket connects 0"; "So main was driven in
    process with --review surgical_autonomy --spec <scratch> --db <scratch>. Every database
    opened was a scratch file, and the probe refuses any other path."; "The form read-out
    was not read whole."
  READ (the committed read-out, 12an_U35A/12an_U35A.md, sha256
    60fdb22fe10da16b274fbd433b7d002386516da8f5566cd7667696eb7eb5b1c9; its §2 and its Q3 to
    Q6 and §7 to §9 read whole; quoted, wrapped lines joined): "READING 1, a refusal in send
    without a run id: 17 test id(s), 16 test function(s), in 4 file(s)"; "a test of `run_id
    is None` is passed by any integer set by hand (13 assignments under `tests/`)"; "whose
    refusals fire in this order: host not loopback, host not the local service,
    `CodebookReviewMismatch`, `DirtyTree` (`:564`), `AmbiguousEngineState`,
    `CloudArmNotEnabled` (`:577`)"; "`get_progress` (`B:768`) and `get_pending_papers`
    (`B:333`) need a connection, the corpus predicate and, for the arm names, the spec;
    they need no codebook, no price, no DDL and no write."; "A database fresh from the
    migrations already holds both (FAKE PART 0), and so does a database equal to the
    committed record."; "how many do was not measured (§9.3)"; "Recording the spec's path
    in the manifest (7.6(b)) changes `manifest_json`, not a pin."; "The manifest's
    `spec_hash` is the override's"; "a telemetry row with the response's text is written
    beside the database for every returned call".
  READ (the architect's clone at origin main c3b564061f136590814cb2d44048906d6627b0fa): the
    two hashes in STATUS in a straight chain on ec0553f; 12an_U35A/brief_12an_U35A.md and
    12an_open/r854.txt equal to the architect's copies by cmp; the plan's sha256
    f48bdd9df50d3c6b1fc7f8c17a66abff80170a45bf46b7ebb21e2a0bd08d3aef, 4023590 bytes, 24772
    lines, last line "The decision log in this file ends at R854."; git diff --stat c653598
    HEAD on engine tests scripts analysis review_specs, empty;
    engine/core/run_manifest.py:527–580, open_run's first six refusals in the order the
    read-out gives, none of them reading the connection, and :666–667, "if ollama_restarts
    is not None:" / "manifest["ollama_restarts"] = dict(ollama_restarts)"; the same file's
    is_closed (:938), which reads "SELECT ended_at FROM run_manifests WHERE run_id = ?";
    engine/core/extraction_events.py, whose run-fault classes hold "RunRefused";
    engine/cloud/openai_extractor.py:222–223, "except Exception as exc:" / "if
    is_run_fault(exc):"; docs/plan/STANDING_RULES.md, which holds a heading "## R71" and no
    heading that begins "## R800"; the plan at :19703, R800(b)'s sentence "Outside a run
    nothing is recorded, as today."
  INFERRED — BLOCKING (verified at the build's steps 2a and 2b; false = STOP before any
    edit): in both transports' run(), a run fault raised by send ends run() at once, with
    no retry and no paper counted failed; and the tests and fixtures the design reaches
    are within the bounds R855(c) sets.

R855(a) — The 12an-U35A final report is accepted as printed. Item 0 8d632cf (Block 252 by the
  tool; r854.txt and the brief file equal to the architect's copies; the plan +116 / −0;
  the rules files untouched), ledger 4f47afd. The read-out c3b5640 (the read-out, the
  census and the probe, each with its output; no job-read file, none being due), ledger
  adf8acc, no foreign rows. Row INT-j12-33 and the three parts of its note are true at HEAD
  on both transports. Its departures are accepted as reported: the three counts of tests
  measured by running the existing tests under an observer; and the script driven under
  the tracked review id with a scratch spec and a scratch database, which no check of
  this session shows to have touched live, and which is U36's row seen from the test
  bench. The count so far in 12an: no stop; no pause; no architect's error.
R855(b) — The PI's ruling, in his words: "1 A 2 A 3 A 4 A5 A", the first option of each of
  the five decisions the architect put with the read-out's §7. U35's design:
  (1) [§7.1(a); §7.3(b); §7.2(a)] send refuses before anything else it does, on every call,
      unless the instance holds a run id whose row in run_manifests exists, is not closed,
      and names the instance's arm among its cloud arms. The run id is still set by the
      caller, as now. The refusal is one new class beside CloudArmNotEnabled, a RunRefused
      and so a run fault; its message says which of the conditions failed and that nothing
      was sent. A refused call makes no provider call, builds no payload, keeps no request
      hash, writes no run_calls row, and is not among the calls U33 counts. Nothing else
      of send changes.
  (2) [§7.2, its last paragraph] run_arm refuses before an extractor exists. The refusals
      of open_run that precede its first read of the connection, the six the read-out
      names, live once, in one function of engine/core/run_manifest.py that open_run
      calls where they stand, in their order, with their words; run_arm calls the same
      function before it constructs the extractor. open_run refuses exactly what it
      refuses now, in the same order.
  (3) [§7.4] --progress and --dry-run open the database read-only, run no DDL, and build
      no extractor class. A path that does not exist, and a database without the two cloud
      tables, each end in one line on stderr and exit status 2, with nothing created and
      nothing changed. The two queries each path needs have one body each, shared with
      the class's own methods.
  (4) [§7.5] The base constructor no longer calls init_cloud_tables, and opens its
      connection so that it cannot create a file. A database without the two cloud tables
      is refused by the constructor in words that name them and migration 014.
      init_cloud_tables itself is unchanged; migration 014 is its one caller under
      engine/.
  (5) [§7.6(b)] A cloud run's manifest records the spec file it ran on: one optional
      manifest key, written only when open_run is given it, as ollama_restarts is, holding
      the file's resolved path and whether it is other than the review's own spec file.
      run_arm gives it. Nothing is refused by it. A run that is not given it carries no
      such key.
R855(c) — The entry's acceptance test,
  test_an_extractor_refuses_to_send_outside_an_open_run_of_an_enabled_arm, is written for
  both transports and is fail-first, with the cases the build brief lists, under the
  tracked review id as the read-out's §7.8 found it must be. One engine commit: the three
  files of the entry less engine/cloud/schema.py, which is not edited, and
  engine/core/run_manifest.py; its tests; the inventory; the pins unmoved. Tests the
  change reaches are rewritten under R725(b), every assertion kept: a test that reaches
  send without such a run is given one, opened as run_arm opens it; a fixture that relied
  on the constructor to create the cloud tables creates them itself. Two bounds, task-only,
  measured before any edit: more than 40 test functions of the first kind, or more than 8
  fixtures or setup sites of the second, is a STOP with the list. INT-j12-33 gains a dated
  note at the item 0 that transcribes this ruling and closes, Class 2 unchanged, at the
  item 0 after the engine commit lands.
R855(d) — R800(b) is amended, on the PI's words "amend R800(b)". Its sentence "Outside a run
  nothing is recorded, as today." is replaced, from the engine commit of U35, by: outside
  an open run that names the arm, no provider call is made, so there is nothing to
  record; send refuses before the call (R855(b)(1)). The rest of R800(b) stands. The test
  that pinned the old sentence, tests/test_u29_cloud_call_record.py's
  test_outside_a_run_nothing_is_recorded_and_the_exception_passes, is rewritten to assert
  the refusal, the fake not called and no row written, its docstring naming this clause.
  R800 is not a standing rule; no rules file changes.
R855(e) — Not taken, and whose each is. A refusal in run() or in a constructor, a run handed
  to the constructor or opened by the class, a class that reads enabled_arms itself, a
  refused spec override: not taken. R71 stays held, for the live review, by the content of
  its one spec file; (b)(5) makes a departure from it readable afterwards and prevents
  none. The codebook path of the cloud prompt: INT-i12-10, U36's. The rebuild branch of
  init_cloud_tables and row C10, whose text at plan :238 is behind the record: C10's, a
  correction for the closeout to carry. The key read after the constructor's opens, and
  the connection a refusing transport constructor leaves open: with (b)(4) neither
  creates a file or runs DDL, and neither is changed. The telemetry row written beside
  the database, and its outcome token written before the store: no row names them, and
  none is written here; with (b)(1) no telemetry row is written for a refused call. That
  the cloud script takes no experiment lock and reads no clock against the day's window:
  the architect's search of the plan's rows found none that names it for this script; it
  is carried to the closeout as a candidate under R509, the PI's to class. The dead
  maybe_background call: the tools items. The stale lines of docs/architecture/ and of
  CLAUDE.md's cloud bullets: the HK-ARCH line's and the PI's. tests/test_cloud_extraction.py's
  fixture: B14's.
R855(f) — Readings, no row. Finding 1, the form read-out read in outline and said after the
  work, is CC's. Finding 2, the check's text not pasted, and finding 3, five scratch files
  read as models where the brief named one, are readings. Finding 8, both provider key
  names set in the session's shell, is a reading the PI has: no value was read, and every
  test and probe of this lane runs with both names removed from its environment. The
  read-out's §9 stands as what was not established. From the engine commit of U35 the
  nightly runs on a new tree: until the closeout writes that tree's expected file, a
  nightly on it is read against the U35 gate's own counts and its collected ids.
R855(g) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next: U35's build, the brief below.
===== END r855.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12an-U35B] — Land U35 as R855(b), (c) and (d) rule it: send refuses
  outside an open run that names the arm; run_arm refuses before an extractor exists; the
  "no API calls" paths read only; the constructor creates no table and no file; a cloud
  run's manifest records its spec file; the entry's acceptance test for both transports,
  fail-first. One engine commit with its gate; evidence in its own commit. Item 0: R855
  as the next block; one dated note on INT-j12-33; this brief committed as pasted; no
  standing rule.
PURPOSE: Make it impossible for an extractor class to send paper text outside a recorded
  run of an arm the spec enables, and for the cloud script's read paths to write. Behind
  R71 on live. Code task. No live write. No model call. No provider call. No network
  request. No API key read.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12an-U35A ran in. If this block as pasted does not end with the line
  STOP-12AN-U35B, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12an_u35b, launched
  by docs/session-reports/tools/launch_gate.sh at step 2h, and nothing else of systemd.
  Touched: engine/cloud/base.py (send's refusal; the constructor's two changes; the two
  shared query bodies); engine/core/run_manifest.py (one new refusal class; the one
  function that holds open_run's first six refusals; one optional parameter and
  manifest key); scripts/run_cloud_extraction.py (show_progress, dry_run, run_arm, the
  lines of main that call them, and the docstrings that say what they open);
  tests/test_u35_cloud_opt_in.py (new); the coupled tests and fixtures 2b and the runs
  find (R725(b)); docs/inventory/ (R725(c));
  docs/plan/ENGINE_REFACTOR_PLAN.md (Block 253; the note of 1c); 12an_open/r855.txt; a
  new directory 12an_U35B/; 12am_close/ (a job read, if step 0 makes one);
  ~/scratch/12an-u35b/ (new); the claude-config ledger; git push on both repos; one
  standard gate.
  STOP / DO NOT TOUCH (beyond the global list): engine/cloud/schema.py,
  engine/cloud/openai_extractor.py and engine/cloud/anthropic_extractor.py (not one
  byte); every other file under engine/; in base.py SYSTEM_MESSAGE, outbound_messages,
  request_payload and every line this brief does not name; in run_manifest.py every
  line outside the three changes named, and in open_run the words and the order of
  every refusal; every migration and the schema; analysis/; review_specs/ (R71); the
  codebook; docs/architecture/ and CLAUDE.md (a line there made false is reported,
  R855(e)); requirements.txt and the installed SDK packages; the tools; the three rules
  files (not one byte); review.db (the fingerprint instrument only; no query on live,
  no connection to it, and scripts/run_cloud_extraction.py is never run against it
  with any flag); any .env or API key; the ten held files and the lane_models_read.txt
  files under ~/scratch (not opened); every clone under ~/scratch (no git command
  inside one, R822(e)); ~/claude-config/skills/.trash/ (R849(d)); every scratch
  directory other than ~/scratch/12an-u35b/, except where a step names a file to read
  as a model. No test constructs a real SDK client, opens a socket or reads a provider
  key: one that would is a STOP. Every pytest run of this brief outside the gate runs
  with both provider key names removed from its environment.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path. B, C and M below are engine/cloud/base.py,
  scripts/run_cloud_extraction.py and engine/core/run_manifest.py.

FORM: 12am_U34B/brief_12am_U34B.md (sha256
  9c73b182c8068a4a1465d239462d3942a2f18d70eeb3f00c2dcc2c337e7cee74, 598 lines) is this
  brief's form for a build, as session 12am ran it. Read its Section 2 whole before step
  0; if it is not read whole, say so before step 0 and not after the work (R835(d)).
  This brief is written in full and does not rest on the form for any step's text. Where
  the form and this brief disagree, this brief governs; where either disagrees with a
  tool, the code or the record, those govern and the difference is a finding (R732(a)).
  The design is R855(b), (c) and (d), in Section 1; its read-out is
  12an_U35A/12an_U35A.md (sha256
  60fdb22fe10da16b274fbd433b7d002386516da8f5566cd7667696eb7eb5b1c9), read whole before
  step 2, with its probe 12an_U35A/fake_probe_u35a.py (sha256
  941cdebc43b648ed2103af9b28c4b1a2b82dd94ef3d373d0a466cb31466a987e) and census
  12an_U35A/census_u35a.py (sha256
  1f14562e092a79dbd8b429ad4e4a9ad6371a3dea1b666599ff18971050965a2f).

TIMING: the PI's message carrying his decision is stamped Saturday 2026-12-12 17:55
  America/Los_Angeles (UTC−08:00), which is 01:55 UTC on Sunday 2026-12-13; this brief
  was written after it, and that time is the stamp, not a reading of the box's clock
  (R838(c)). Valid outside the day's window (R812(a)): 09:00–10:35 UTC Monday to
  Saturday, 07:00–10:35 UTC on Sunday; every opening is read from date -u. No edit in
  the working tree inside a day's window. The gate must exit before a window opens:
  launch by 30 minutes before it, the hold included, or after 10:35 UTC. Task-only: if
  at the start of 2c fewer than two hours remain before that launch bound, hold before
  2c with the tree clean and item 0 standing, and resume in this brief after 10:35
  UTC; on resume read the day's jobs as 0j states before 2c. If the clock reaches the
  launch bound with the engine commit made and not gated, hold with the commit
  unpushed and resume after 10:35 UTC (R789(a)); say so in the report. If the clock at
  step 0 is inside a window or within 15 minutes before one opens, STOP at once and
  write nothing.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12an-U35A final report, as R855 quotes it): HEAD
    c3b564061f136590814cb2d44048906d6627b0fa, parent
    8d632cfad16fd062b222467fafd640758aa2c5e9, clean, level; claude-config at the ledger
    commit adf8accedb802424c0e9f7dec76dc7fea1757e23 (parent 4f47afd) or an accepted
    descendant (R663(b) as R834(b) reads it); six-cell INT- rows 217; fix units 40, done
    38. The gate of record on this engine tree: 12an_open/gate_12an_open/ (3,725 passed
    / 1 xfailed / 17 deselected on 3,743 / 3,726; 1069.78 s, R854(b)).
  READ (the architect's clone of origin at c3b5640, made after the PI's message stamp of
    TIMING; to be re-read on the box):
    R1. The plan: sha256
        f48bdd9df50d3c6b1fc7f8c17a66abff80170a45bf46b7ebb21e2a0bd08d3aef, 4023590 bytes,
        24772 lines; last line "The decision log in this file ends at R854."; last block
        252 (its header at :24658); no "**Block 253.**"; 209 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12am_close/r510_12am.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. Row INT-j12-33 is plan line 667, the six-cell row with an Evidence cell; "|
        INT-j12-33 " also begins :1490, a two-cell row, not the target. The model for
        this item 0, one block, one dated note on a row, the ruling file and the brief
        file: 3d6c63e22b6f914909b98ed448f0177a1b194423 (12am-U34B item 0). Its block,
        Block 248 (plan :24201), reads "in its own commit with the INT-j12-32 note and
        the brief file it orders" and names its report "on the PI's words "U34 as
        recommended" and the 12am-U34A final report (item 0 <hash>; read-out <hash>)",
        each hash in backticks. 12an_open/ holds no r855.txt; no 12an_U35B/ exists.
    R3. The files the build edits, at HEAD: B sha256
        52a357ad3b489e800340db64fe1f16fe0f09b05692688732dde65d147fdde4bc; C
        02a19bf28dc2f6d1d15681d07712374f92d1166acfc14ad510e870d3127aded8; M
        3f7acb521fbf7eb0c3e446e68260dbb71b36d4818d4af7dad34ecefa98b36032. The three it
        must not edit: engine/cloud/schema.py
        616847fe09a00ffdc2d2d0d08485ff5c871ffccc3294cafef7076bda656a56ce;
        engine/cloud/openai_extractor.py
        c5dd985658bc249dbe7c47deb23c09f22d0f2b5c678984fea1e021f8244f2cb2;
        engine/cloud/anthropic_extractor.py
        a593648213cdd72d2b6fe8fbf4aae649c5771dfead0d4772f5c5ddcd898bd678. No file
        tests/test_u35_cloud_opt_in.py exists; no line under engine/, scripts/ or tests/
        holds "spec_source".
    R4. B: send (:269) builds its payload at "payload = self.request_payload(prompt)"
        and makes the call at "response = self._create(**payload)"; the constructor
        calls "init_cloud_tables(db_path)" (:164) and opens "self._conn =
        sqlite3.connect(db_path)" (:167); get_pending_papers (:333) and get_progress
        (:768) each read through self._conn with corpus_id_sql and nothing else of the
        instance.
    R5. M: open_run (:487) begins its refusals at :527 and raises, in this order and
        before any read of conn, OllamaHostNotLoopback, OllamaHostNotLocalService,
        CodebookReviewMismatch, DirtyTree (:564), AmbiguousEngineState and
        CloudArmNotEnabled (:577), the last ending at :580; "g = git or git_state()"
        and "engine_state = …" are set among them and used after them. The class
        CloudArmNotEnabled is at :166, a RunRefused. is_closed (:938) reads "SELECT
        ended_at FROM run_manifests WHERE run_id = ?". The optional manifest keys are
        added at :657–667, the last "if ollama_restarts is not None:" /
        "manifest["ollama_restarts"] = dict(ollama_restarts)"; the INSERT that follows
        writes cloud_arms_json as "canonical_json(cloud_list)".
        engine/core/extraction_events.py's run-fault classes hold "RunRefused".
    R6. C: show_progress (:70), dry_run (:86), run_arm (:98) as the read-out's §2 quotes
        them; run_arm loads the codebook (:114) after it builds the extractor (:112);
        main returns after show_progress with no value (:221–223) and after dry_run
        (:235–237), and exits 2 on CloudArmNotEnabled (:227–229).
    R7. Each transport's run() has, after its named clauses, "except Exception as exc:"
        / "if is_run_fault(exc):" (openai_extractor.py:222–223; the Anthropic
        transport's counterpart is read at 2a).
    R8. Tests. tests/test_u29_cloud_call_record.py (sha256
        0886269f67513a93c75b7ec009a3db00529c3be59bb7eac3c8dacbad36577ccc): its fixture
        world (:108) opens the cloud run by "rm.open_run(" (:140) with the tree patched
        clean, and :299 is the test R855(d) names. tests/test_cloud_extraction.py's
        helper _cloud_run (:151) opens a run "as `scripts/run_cloud_extraction.run_arm`
        opens it". The read-out's PART 6 ran 26 test files, 549 ids, and counted 16
        functions in 4 files that enter send with run_id None.
    R10. References for the gate: 12am_close/collected_ids_12am_close.txt (3,726 ids)
        and 12am_close/durations_12am_u34b.txt. Pins: 12am_close/pin_tuples_close.json
        (sha256 aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f). The
        band: 918–1121 s (R853(b)). The host's four band values:
        12am_close/host_state_close.txt, found by their words.
  INFERRED — BLOCKING (read at the step named; false = STOP before the next step):
    I1. (step 0) The engine tree is unchanged since c653598 (git diff --stat c653598
        HEAD on engine tests scripts analysis review_specs, empty).
    I2. (2a) R4 to R7 read at HEAD as quoted, and in both transports' run() a run fault
        raised out of extract_with_completeness reaches a clause that asks
        is_run_fault and re-raises it before any wait, retry or count of the paper.
    I3. (2a) open_run's first six refusals read nothing from conn and write nothing,
        and nothing between :527 and :580 but the six, "g" and "engine_state" is
        needed by the lines after them.
    I4. (2b) The bounds of R855(c): at most 40 test functions reach send without an
        open run that names their arm; at most 8 fixtures or setup sites build a
        database that an extractor class is then constructed on without both cloud
        tables. Either bound passed = STOP before any edit, with the list.
  INFERRED — expectation (report a mismatch, continue):
    E1. On the parent, the cases 2c marks "pin" are green and every other case is red.
        This is an acceptance criterion for the red ones: one of them green on the
        parent = STOP.
    E2. No test outside the new file goes red but a coupled one of 2f's kind (c).
    E3. The gate collects 3,743 + N and selects 3,726 + N, with 3,725 + N passed, N the
        new file's collected ids, read from the collection; no existing id is removed
        or renamed.
    E4. docs/inventory/ is regenerated and kept where a recorded line or entry moved; a
        stamp-only diff is reverted (R793(e)).
    E5. Six-cell "| INT-" rows read 217 before and after item 0.
    E6. The gate's wall time is inside 918–1121 s with no full suite beside it.
    E7. 2b finds at least the 16 functions of R8 among those that reach send without
        such a run.

CONTRACT (steps, in order; evidence under ~/scratch/12an-u35b/):

  STEP 0 — Pre-check (read-only). date -u; HEAD and parent as MEASURED, each by git
    cat-file -e <hash>^{commit}; clean; fetch; 0 0; one worktree; R1; R3's six hashes
    and its last sentence; I1; claude-config as MEASURED or a descendant, every commit
    past adf8acc classed, the five lane lines one run (R834(b)), this lane's rows none
    missing; git status --porcelain there printed whole, "clean" meaning clean but for
    other lanes' pending ledger rows and the one untracked directory skills/.trash/,
    while it is the only such entry (R849(d)); no git add of a directory there, and
    each ledger commit's staged names printed first; no gate-* unit loaded; fingerprint
    --compare IDENTICAL; no 12an_U35B/; no r855.txt in 12an_open/. Mismatch = STOP.
    0j. The scheduled jobs (R854(e)): a health run or nightly of 2026-12-13 or later
        that has run is read as the 12an open's step 1 read its own, a nightly governed
        against 12am_close/expected_nightly_20261211.md and
        12am_close/collected_ids_12am_close.txt (0 / 0) on a HEAD whose engine tree
        equals c653598's, a health run a reading in the form of its day's kind
        (2026-12-13 is a sweep day if date -u and the log say so); its files written
        under ~/scratch/12an-u35b/ in the names the 12an open used for 2026-12-12 and
        committed at step 3 into 12am_close/. A nightly mismatch = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model, found in the log and quoted before each
    counterpart is composed: R2's 3d6c63e (the block's metadata keys and report clause;
    the dated note on a row; the check; the ledger message). If the check is made from
    that item 0's check by replacement, it is read whole before its dry run, its diff
    against the model printed whole and every literal that names a ruling, a block, a
    row, a commit, a hash, a path or a count listed beside its source in this brief
    (task-only, restated from R852(c)). The check's text is quoted in the report.
    1a. 12an_open/r855.txt from Section 1, one write, hashed straight after against
        Section 1's hash, with its bytes and lines. A mismatch = STOP (R738(b),
        R739(b)).
    1b. ~/scratch/12an-u35b/block253.json in the model's key set: tag R855; made_by PI;
        made_date 2026-12-13; session 12an; item "item 0 of the 12an-U35B brief";
        sentence model, followed "12an-U35B brief"; transcribed = the commit's UTC date
        (R775(a)); report as R855's STATUS names it, whole, the hashes in backticks, in
        Block 248's form; report_short the same with short hashes; prev_ends R854;
        "beside" in Block 248's words with this row's name, for a commit that carries
        the block, the INT-j12-33 note and the brief file. Quote the composed values.
        Render, compare the element order with Block 248's, then --append. If the tool
        refuses, or the header does not read as one sentence, STOP before --append and
        report the render.
    1c. INT-j12-33 (R855(c)): one dated note on the row of R2 (plan :667, six cells),
        in the model's note form, labelled in the record's form with this item 0 and
        R855(c) named (R735(c)), its text between the markers; class and package
        unchanged:
        ----- BEGIN note on INT-j12-33 -----
        The row's finding and the three parts of its note are true at HEAD on both transports and no commit since it was written has changed them (`12an_U35A/12an_U35A.md`, Q2): an extractor built for an arm the spec does not enable, with no run, makes its provider call with the paper's text and no `run_calls` row or manifest is written; `--progress` and `--dry-run` open the database read-write and run `init_cloud_tables`, and a path that does not exist becomes a new file; `run_arm` builds the extractor, reads the key and builds the client before `open_run` can refuse. Since U40 a `run()` with no run ends at the first paper that reaches the store, with nothing stored. U35's design is ruled (R855(b)): `send` refuses unless the instance's run is open and names its arm, read from the run's manifest row; `run_arm` refuses before an extractor exists, by the refusals `open_run` itself uses; the two read paths open read-only, run no DDL and build no class; the constructor creates no table and no file; a cloud run's manifest records its spec file. R800(b)'s sentence on calls outside a run is amended (R855(d)). The entry's acceptance test is written for both transports, fail-first. This row closes at the item 0 after U35's engine commit lands.
        ----- END note on INT-j12-33 -----
        No dated units line is written: no unit landed or entered.
    1d. The brief file (R784(g)(v)): 12an_U35B/brief_12an_U35B.md from this whole pasted
        block, "CLAUDE CODE" through the STOP-12AN-U35B line, one trailing newline,
        written once; sha256, bytes and lines straight after the write, reported.
    1e. The item-0 check (R772(c)), with: --check-plan byte-identical for Block 253; the
        plan's numstat read, its "−" lines one per noted row, one row named
        (INT-j12-33's), computed and matched to that row and to nothing else; the plan
        equal to HEAD's with that row replaced and the block appended, nothing else
        (computed, each place found from HEAD's lines and the staged diff's hunks, no
        line number written as a literal, R742(b)); every earlier "ends at" line kept
        (R1's count before, 209); the last line "…ends at R855." once; six-cell INT-
        rows counted before and after by R1's method (E5); r855.txt equal to 1a's; the
        three rules files byte-equal to HEAD's and unstaged (R777(b)); the staged set
        exactly three paths: the plan, 12an_open/r855.txt and
        12an_U35B/brief_12an_U35B.md. Evidence by a redirect inside the check. Both the
        dry run's and the chain's output are kept.
    1f. <check> && <commit>, one line (R720(c)); the message from the staged set, docs
        scope. Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, any pending rows of other lanes
        carried and named (R654(d), R801(f)); push; level.

  STEP 2 — The build (one engine commit).
    2a. Re-read at HEAD and quote, before any edit: send whole; the base constructor
        whole and each transport's constructor; get_pending_papers and get_progress;
        each transport's run() from its per-paper try to its last except clause (I2);
        open_run from its signature to the INSERT of the manifest row, with the six
        refusals marked and every name set among them that a later line uses (I3);
        is_closed; show_progress, dry_run, run_arm and main whole; the fixture world
        and the helper _cloud_run of R8; every line in docs/architecture/, in
        CLAUDE.md and in tests' comments and docstrings that states where a cloud
        arm's opt-in is enforced, what --progress or --dry-run opens, or what happens
        to a call outside a run (found by text, listed, each marked true or false
        after R855(b)). I2 or I3 false, or a difference from the read-out that changes
        the design, = STOP.
    2b. Measure, on the unmodified tree, before any edit (I4, E7): the 26 test files the
        read-out's PART 6 ran, named from 12an_U35A/fake_probe_u35a.txt, run in a child
        pytest under an observer in that part's manner, with --basetemp under
        ~/scratch/12an-u35b/ and both provider key names removed from the child's
        environment. Recorded per test: (m1) whether send is entered while the
        instance's run id is None, or names no row of run_manifests, or a closed row,
        or a row whose cloud arms do not hold the instance's arm, each as read on the
        instance's own connection at that moment, so that a run opened on another
        connection and not yet committed counts as no row; (m2) whether a
        constructor of one of the three classes is entered on a database that at that
        moment lacks either cloud table, with the fixture or setup site that built
        that database; (m3) whether show_progress or dry_run is entered, and on what.
        Output: the three lists, by file and function, with their counts by command;
        the 2a census (12an_U35A/census_u35a.py re-run at HEAD) beside them. I4 passed
        = STOP before any edit, the lists reported.
    2c. Write tests/test_u35_cloud_opt_in.py, fail-first where a case can be. Seams: those
        of tests/test_u29_cloud_call_record.py and of the read-out's probe — scratch
        databases built in the test by the engine's own migrations, the tracked review
        id with a spec copy beside the database (the read-out's §7.8), the real
        transport classes with a placeholder key handed in, a fake in place of each
        SDK class whose constructions and calls are counted, the tree patched clean
        except where a case says dirty; no real client constructed, no socket opened,
        no httpx request sent and no provider key read from the environment, asserted
        for both providers. Each docstring states its case and its clause of R855.
        "Refused" below means the new refusal class of 2d is raised and the fake's
        call count is 0.
         1. The entry's test,
            test_an_extractor_refuses_to_send_outside_an_open_run_of_an_enabled_arm,
            both transports: an extractor for an arm that is declared and priced and
            not in enabled_arms, no run set — run(), extract_paper and
            extract_with_completeness are each refused; no run_calls row, no manifest
            row, no row of either cloud table, no event row and no telemetry file
            after (R855(b)(1)).
         2. The same three calls with the arm enabled and no run set: refused.
         3. A run id set by hand, both transports, each refused with its condition
            named in the message: an integer that is no row of run_manifests; a run
            opened as run_arm opens it and then closed; an open run whose cloud arms
            name the other transport's arm and not this one's; an open run of a local
            kind with no cloud arm.
         4. Inside run(): the refusal ends run() at once — it propagates, no wait is
            asked for, no paper is counted failed, and U33's report line still prints
            with 0 returned calls.
         5. Pin: through run_arm with the arm enabled, two papers — two provider
            calls, two run_calls rows completed, one manifest completed, both papers
            stored; the same figures the read-out's reference row gives.
         6. run_arm with the tree dirty (git_state patched dirty), both transports:
            DirtyTree is raised; no transport constructor is entered; the key is not
            asked for; no manifest row; the database's fingerprint unchanged
            (R855(b)(2)). The same for an arm not in enabled_arms that reaches
            run_arm directly: CloudArmNotEnabled, the same four facts.
         7. Pin: open_run called directly refuses a dirty tree and a cloud arm that is
            not enabled with the same class and the same message text as on the
            parent, the message captured on the parent and compared.
         8. show_progress and dry_run, each, and main with --progress and with
            --dry-run --arm: against a path that does not exist in an existing
            directory — no file after, the first line of 2d on stderr, status 2;
            against a database without the two cloud tables, and against one in the
            older shape of the read-out's Q2(iii)(d) — fingerprint unchanged, no
            table created, no rebuild; the first of these two ends with the second
            line of 2d and status 2 (R855(b)(3)).
         9. Pin: against a database fresh from the migrations, show_progress and
            dry_run print what they print on the parent, captured there and
            compared, with the fingerprint unchanged and status 0.
        10. Both read paths open no read-write connection and enter no constructor
            of the three classes (R855(b)(3)).
        11. The constructors, base and both transports: on a path that does not
            exist — an exception, and no file after; on a database without the two
            cloud tables — the refusal of 2d, the fingerprint unchanged; with no key
            given and none in the environment, on a path that does not exist — no
            file after (R855(b)(4)).
        12. Pin: a constructor on a database fresh from the migrations succeeds and
            leaves its fingerprint unchanged.
        13. The spec record: with spec_path_for patched to return a scratch spec
            file, run_arm given that file writes the key of 2d with override false;
            run_arm given another file writes it with override true and that file's
            resolved path; main with --spec naming an override that enables the arm
            runs as on the parent and its manifest carries the key (R855(b)(5)).
        14. Pin: open_run without the new parameter writes a manifest with no such
            key, and its manifest's keys are those the parent writes.
        Run on the parent: EXPECTED E1 (the pins are cases 5, 7, 9, 12 and 14); the
        red and green ids listed; output to b0_parent_acceptance.txt. A case E1 names
        red that is green on the parent = STOP. A case that cannot be driven without
        a real client, a provider key, a connection to live or a write outside the
        test's own temporary directory is not driven: STOP and report the line that
        prevents it.
    2d. Edit, R855(b) and (d) exactly, and nothing else. What must hold:
        — M gains one refusal class, named by CC, a RunRefused, placed beside
          CloudArmNotEnabled, with a docstring that names R855(b)(1).
        — B, send: before the payload is built, on every call, the instance's run is
          checked on the instance's own connection: the run id is not None; a row of
          run_manifests has it; that row is not closed, by the fact is_closed reads;
          the row's cloud arms hold the instance's arm. If any is false the new
          class is raised, its message naming the arm, the run id or its absence,
          which condition failed, and that nothing was sent. A refused call builds
          no payload, sets no request hash, extends no chain, changes none of U33's
          three counts and writes nothing. After the check send is as it is now,
          except that its three tests of "self.run_id is None" / "is not None" may
          stay or go as CC finds cleanest, reported either way; send's docstring
          states the rule and names R855(b)(1) and (d). The check is a method of the
          class or a function of M, named by CC; the read of the row is one query.
        — M, open_run: its first six refusals, with the two names a later line needs,
          move as they are into one function of M, named by CC, that takes what they
          read (the spec, the codebook, the cloud arms, an optional GitState) and
          takes no connection; open_run calls it where they stood. Their order, their
          classes and their message texts do not change by one character, and
          open_run's behaviour for every caller is what it is now.
        — C, run_arm: loads the spec and the codebook, calls that function with the
          one arm, and only then constructs the extractor; open_run is then called
          as now. The rest of run_arm, its closes and rollbacks among them, is
          unchanged.
        — M, open_run: one optional keyword parameter, named by CC and documented in
          the docstring as ollama_restarts is; when given, the manifest carries the
          key spec_source, a mapping with exactly the two keys path (a string) and
          override (a boolean), added where the other optional keys are added;
          absent, no such key. C, run_arm gives it: path is the spec file's resolved
          path; override is true when that path is not the resolved path of the
          review's own spec file, as spec_path_for gives it for the spec's review
          id.
        — B, the constructor: the call of init_cloud_tables is removed, with its
          import if nothing else in B uses it; the connection is opened so that it
          cannot create a file; a database that lacks either cloud table is refused
          there, before the constructor returns, by an exception named by CC whose
          message names both tables and migration 014 and says nothing was changed.
          Nothing else of the constructor changes; the transports' constructors are
          not edited.
        — B: the queries of get_pending_papers and of get_progress each have one
          body that takes a connection, used by the method and by the script; the
          methods keep their names, arguments and results.
        — C, show_progress and dry_run: each opens one connection, read-only, calls
          no init_cloud_tables and constructs none of the three classes; each loads
          the spec for the arm names as now; what each prints on a database that
          holds the cloud tables is what it prints now. A path that does not exist,
          and a database that lacks either cloud table, each print one line to
          stderr and give status 2, and main returns that status; the lines are the
          texts between the markers, <path> the path as given:
          ----- BEGIN lines -----
          refused: no database at <path>. Nothing was created.
          refused: <path> holds no cloud tables (cloud_extractions, cloud_evidence_spans); migration 014 creates them. Nothing was changed.
          ----- END lines -----
          On success main's status for these two paths is what it is now. The
          script's docstring and the two functions' docstrings say what they open.
        — Tests (R855(c), (d)): each function of 2b's list (m1) is given a run opened
          as run_arm opens it, by its file's existing helper or fixture where one
          exists, with every assertion kept; each site of (m2) creates the cloud
          tables itself, by the migrations or by one call of init_cloud_tables, with
          nothing else of the fixture changed; the test R855(d) names is rewritten
          to assert the refusal, the fake not called and no row written, its
          docstring naming R855(d). No test is removed, renamed, skipped or
          weakened.
        git diff --stat EXPECTED: B, C, M, the new test file, the coupled tests and
        fixtures of 2b's lists, and docs/inventory/ under E4. The diffs of B, C and M
        quoted whole. For M: shown that every refusal message in open_run's first
        six is byte-equal before and after (computed). The three files of R3's
        second list shown unchanged by sha256. An edit found to be needed anywhere
        else under engine/ or scripts/ is not made: STOP and report it with the
        lines.
    2e. Pins: 12l_U04/pin_tuples.py with both arguments, byte-identical to
        12am_close/pin_tuples_close.json; the audit prompt_hash unchanged. A moved
        value = STOP.
    2f. Selected runs green, each with --basetemp under ~/scratch/12an-u35b/ (R703(j)):
        the new file; the 26 files of 2b whole; every file under tests/ that holds
        "open_run"; every other file the census lists. Whether
        tests/test_cloud_extraction.py's tests ran or were skipped for a missing
        fixture is reported (B14). A red is classified before anything else. (c)
        coupled: a test that reaches send without an open run that names its arm; a
        fixture that relied on the constructor to create the cloud tables; a test
        that pins what show_progress or dry_run opened or built — rewritten under
        2d's rule. (r) a regression: a test of open_run's refusals, their order or
        their words; of a manifest's keys for a run not given the new parameter; of
        send's record inside a run, U33's counts or report line, a run fault or an
        interrupt's close, the store or its events; or a pin — = STOP. A red that
        fits both descriptions: STOP and report it with the clause. A (c) test not
        on 2b's lists is added to them and reported; if that takes a list past its
        bound of I4 = STOP.
        Commit the engine change (fix scope; the message names U35, INT-j12-33 and
        R855(b) and (d), what send now refuses and the new class by name, the
        function that holds open_run's first refusals by name, what the two read
        paths open and their two lines, what the constructor no longer does, the
        manifest key, the new test file, the count of rewritten tests and fixtures,
        and the inventory if regenerated), from the staged set, the tree check and
        the commit one chain (R706(e)). Do not push before the gate.
    2g. No tree change is made while a test run is going.
    2h. The standard gate, launched as the unit gate-12an_u35b by
        docs/session-reports/tools/launch_gate.sh as the 12an open's step 3e launched
        its own: evidence_dir ~/scratch/12an-u35b/gate_u35b/, session_name 12an_u35b,
        ref_ids and ref_durations R10's two, no selection; never a CC background
        task. One wait on gate_rc.txt, its pid reported. EXPECTED E3; 1 xfailed; 17
        deselected; exit 0; ids differing from the reference by the new file's N and
        by no other; no model load in the gate's journal window (R696(b)); the unit's
        start line; the nineteen files; wall time against 918–1121 s (E6) — outside
        it, reported with the concurrent jobs named, not adapted to and not re-run;
        the four band values read before the launch against R10's file, and if one
        differs the wall time is not matched. Every job of another lane that runs
        beside the gate or inside its window is reported, from the snapshots and
        from the temp root's listing after it. A red: class (c) per R746(c), fixed
        under 2d's rule and the gate re-run once; any other red = STOP, the engine
        commit standing.
    2i. Fingerprint --compare; push; level; --compare after (IDENTICAL). Ledger row;
        push; level.

  STEP 3 — Evidence commit (R731(c)). 12an_U35B/: b0_parent_acceptance.txt, 2b's three
    lists and its census output, 2a's lists, gate_u35b/ (the nineteen files) with the
    launcher's stdout and the hold snapshot beside it, pin_tuples_u35b.json, and the
    item-0 check's two outputs of 1e. Into 12am_close/: 0j's files, if any. Before
    staging, every file to be staged is read for a path under a home folder or
    worktree of another lane which no file tracked at HEAD holds as a fixed string,
    with the negative control the 12an open's step 4 ran. For that read: such a place
    is another lane's project directory, a worktree of it, or a scratch or data
    directory of its own; ~/logs is the host's shared log directory and is not one
    (R842(d)); a path under site-packages of this project's own environment is not
    one. A file that holds one is held out, left in scratch unedited, its sha256,
    bytes and lines reported, and the rest goes on (R835(b)); the path is written
    into no file that is committed. The staged set exactly the rest, every sha256
    equal to its scratch source; chained check && commit; fingerprint IDENTICAL
    before and after the push; level; ledger.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; 0j's nightly matched or none had run.
  G2. Item 0 one commit that passed 1e in one chain: r855.txt at the architect's hash;
      Block 253 by the tool; the note on INT-j12-33; the rules files untouched by
      content; the brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. I2, I3 and I4 held, each beside its quoted lines or its lists. Every case of 2c
      not marked pin red on the parent and green in the gate; every pin green on
      both. open_run's first six refusal messages byte-equal before and after; the
      schema file and both transports unchanged by sha256; no test removed, renamed,
      skipped or weakened; pins and the audit prompt_hash unchanged; no SDK client
      constructed, no socket opened and no provider key read in any test; the gate
      at E3's counts, no load, nineteen files or the held-out ones named; pushed,
      level, fingerprint IDENTICAL; ledger.
  G4. The evidence commit as step 3 states.

OUT OF SCOPE: closing INT-j12-33 and the dated units line (the next item 0, R855(c));
  everything R855(e) lists as not taken or as another row's; a refusal in run() or in a
  constructor for want of a run; refusing a spec override; any change to
  init_cloud_tables, to a migration or to the schema; the transports' constructors
  and their key read; the telemetry file; the experiment lock and the window for the
  cloud script; maybe_background; docs/architecture/ and CLAUDE.md; U36; enabling a
  cloud arm (R71); the recount script, the band and the expected-nightly file (the
  closeout's); the held files; the untracked directory in claude-config; the tools
  items; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no network request, no API key
  read, no live write, no query on live, no connection to live; no edit in the working
  tree inside a day's window; ~/scratch/12an-u35b/ the one place a helper script may
  write to or delete from (R658(c)). A count arrived at by eye is INFERRED; a computed
  value is reported with its command. A departure from a value this brief gives is
  reported before the check that uses it is run (R835(d)). The two bounds of I4 and
  the two-hour rule of TIMING are this brief's only and expire with it.

FINAL REPORT FORMAT: (0) the pre-check, claude-config's commits past adf8acc classed,
  and 0j's row if any; (1) item 0 — the block file with the model quoted, the note as
  written, r855.txt's hash, the brief file's sha256, bytes and lines, the check
  verbatim, hashes, numstat, the plan's new sha256, bytes and lines, fingerprint,
  ledger; (2) the build — I2 and I3 each with its quoted lines; 2a's lists, each line
  marked; 2b's three lists with their counts and I4's two figures; the new tests as
  written; b0_parent_acceptance.txt verbatim; the diffs of B, C and M, whole; every
  name CC chose (the refusal class, the check, the function of the six refusals, the
  parameter, the constructor's exception, the two query bodies); each (c) test and
  fixture before and after; the inventory diff; the pin recompute; the selected
  runs, with ran or skipped for tests/test_cloud_extraction.py; the engine commit's
  full hash and parent; (3) the gate, with its wall time, the band values, the hold
  and every job of another lane beside it or inside its window; (4) the evidence
  commit, with any file held out; (5) contradictions and findings, numbered, each
  with its quoted line, among them every doc line 2a marked false; (6) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, a 0j nightly mismatch, a 1a mismatch, a
  render the tool refuses or that does not read (1b), or a check failure or crash at
  1e (R763(c)) = STOP before the item-0 commit. I2 or I3 false, I4 passed, a
  difference from the read-out at 2a that changes the design, a case E1 names red
  that is green on the parent, a case that cannot be driven within 2c's seams, an (r)
  red, a red that fits both (c) and (r), an edit needed in a file or a place this
  brief does not name, a refusal message of open_run that would change, a test that
  would construct a real SDK client, open a socket or read a provider key, or a moved
  pin = STOP before the engine commit. A non-(c) red in the gate = STOP, the engine
  commit standing and reported. An expectation mismatch (E1's green side, E2–E7) is
  reported and the work continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not close INT-j12-33 and do not start U36. Await the next
  brief or ruling in this session.
  STOP-12AN-U35B

CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R862, PI ruling 2026-12-16 UTC; not on disk)
================================================================================

R862 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 260). The lines between the two marker lines, exclusive of the markers, are the
byte content of r862.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r862.txt: sha256 8eb50a45be57dc7c569a8c4e0c704fe847dec21cc838c6570f7e9823dad0812a,
            17163 bytes, 213 lines, one trailing newline.

===== BEGIN r862.txt =====
RULING [evidence-engine 12ao-R862] — 12ao-U36A accepted; row INT-i12-10 is true at HEAD on
  both transports; the PI's words on U36's design: "1 A 2 A 3 A 4 A"; U36's design:
  build_prompt passes the path beside the database; nothing else compares or refuses at
  run time; build_extraction_prompt's default left as it is, with one row for it; the two
  read paths refuse a database with no codebook of its review beside it; a database
  copied under a new review id is R235's layout and is not refused; the PI's words on the
  three carried items: "Agree with your recommendations"; the amendment of R677(f)
  approved, to be stated at the 12ao closeout; one architect's error; no standing rule
STATUS: PI ruling, 2026-12-16 UTC, session 12ao, on architect recommendation, on the PI's
  words "1 A 2 A 3 A 4 A" and "Agree with your recommendations" and the 12ao-U36A final
  report (item 0 deb68e377c3892ff9885f2cfa3f858e0c12e9ad6; read-out
  452302385f7bb3773dbf245533141451b498d009). Transcribe at item 0 of the 12ao-U36B brief
  below, by transcribe_ruling.py, in the block after R861's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ao-U36A final report, quoted; wrapped lines joined): "U36's Phase A
    read-out is committed at 4523023, after item 0 at deb68e3. Both repositories are
    pushed and level, and the database fingerprint was IDENTICAL before and after each
    push. INT-i12-10 is still true on both transports, and both statements of the entry's
    acceptance test fail at HEAD."; "HEAD 6e3f10e, one commit past 7459423 (see below).
    Lane lines are one run, at line 43. This lane's rows went 744 → 745, none missing. git
    status --porcelain printed nothing"; "It is the PI's TRASH-1 ruling, applied by another
    Claude session: .gitignore gains skills/.trash/ (+2 lines)."; "2026-12-16 health job:
    light check, three GET requests, no load, NV_ERR_NO_MEMORY still 3 lines. Its nightly
    was not yet due"; "r861.txt. sha256 08713e71…4948, 10,212 B, 124 lines, equal to the
    architect's hash."; "The brief file.
    e4d04b93a4fdbeff50e23abd413e7b05c7e990da23d97385b32a25ce0c7c126b, 49,900 B, 653 lines.";
    "plan numstat +135 / −0, beside R2's 135"; "The plan is now f9d4f4c1…6985, 4,168,830 B,
    25,796 lines."; "Ledger 07aa261, parent 081dac5."; "The prompt actually sent is built
    from data/<review_id>/'s codebook, because engine/cloud/base.py:422 passes no path.";
    "Nothing refuses."; "69 test functions (183 ids) reach build_prompt. Every one uses a
    database outside its review's data root, and every one has a codebook beside it
    byte-equal to the tracked one. None tests a split."; "On a defaulted --db the prompt,
    the payload and the request hash would be byte-identical (one file, one cached
    object), and the resolver's prompt hash already uses the beside path (M:649).";
    "--progress and --dry-run check nothing."; "ACCEPT 2, "--db for a different review is
    refused": FAILS. run_arm refuses only v(a). The read paths and v(b) are not refused.";
    "The CodebookError is tried three times as a paper fault (O:222 / A:227), and the run
    closes completed."; "I widened the redirect to catch the root by value, and case i
    then ran."; "40 database opens, all under the scratch root; 1 refused, the negative
    control."; "Evidence commit. 4523023, parent deb68e3: seven files, all new (+2,093).";
    "Ledger 5113721, parent 07aa261, no foreign rows."; "Its lines after the header are
    identical to that file's, so it stays in scratch and nothing is overwritten."; "git
    status --porcelain on data/ cannot show a change, because data/ is gitignored.";
    "081dac5 is the same other session as 6e3f10e: primer.md +14 / −0, lane lines intact.";
    "This brief forbids opening the held files, so the hold-out read's negative control
    used a synthetic file, not 12ak-open/hold_snapshot.txt."
  READ (the committed read-out, 12ao_U36A/12ao_U36A.md, sha256
    2bec7bf31f27676539b04516ae707b8f870ba43239ac857af7990141954cf975; its blocking answer,
    its Q5 and Q6 and its §7 to §9 read whole; quoted, wrapped lines joined): "the prompt
    asked for all twenty, the class expected nineteen, the twentieth answer was dropped at
    the store"; "three identical sends, nothing stored"; "the send side loses
    `load_codebook_for`'s review check (K:455), which `run_arm` has already made (M:530)";
    "On a defaulted `--db` the path beside the database and `data_root_for(review_id)`'s
    are one file and `load_codebook` returns one cached object (K:424; FAKE i)"; "Under
    7.1(a)/(b) their prompts are byte-identical (the same text, loaded from a different
    path) and none changes result"; "neither reads a codebook (C:98–102; C:121)"; "a
    database another review's run wrote to, with this review's codebook beside it, took a
    manifest for this review"; "Fail-first at HEAD: statement 1 fails (case ii); statement
    2 fails on v(b) and on the read paths, holds on v(a) for `run_arm`."
  READ (the architect's clone at origin main 452302385f7bb3773dbf245533141451b498d009;
    quotations with wrapped lines joined): the two hashes in STATUS in a straight chain
    on b6c76ba; 12ao_U36A/brief_12ao_U36A.md and
    12ao_open/r861.txt equal to the architect's copies by cmp; the plan's sha256
    f9d4f4c171d290eb5b0de44372ecb689eed798463f57e774d578bae6fe046985, 4168830 bytes, 25796
    lines, last line "The decision log in this file ends at R861."; git diff --stat 43c0fa3
    HEAD on engine tests scripts analysis review_specs, empty; engine/cloud/base.py:199,
    "self._codebook = load_codebook(self._review_dir / CODEBOOK_FILENAME)", and :422,
    "return build_extraction_prompt(parsed_text, self.spec)";
    scripts/run_cloud_extraction.py's _open_read_only (:72), which tests
    "Path(db_path).is_file()" before its one connect, with show_progress (:91) and dry_run
    (:115) each opening through it and loading no codebook; engine/core/codebook.py's
    load_codebook_for (:443), "Raises `CodebookIdentityError` if the document names a
    different review, override or not", that class a CodebookError (:93), and load_codebook
    (:416), "Cached by resolved path"; tests/test_api_parity.py, whose
    test_engine_import_resolves takes one parameter for each name a script imports from
    engine; tests/test_u35_cloud_opt_in.py's case of a path that does not exist, whose
    directory holds no codebook and whose expected stderr is U35's first line; the
    decision log's R235 (plan :7280), "runs on a **throwaway copy of the review** — a
    verified `auto_backup` under a new review id, the spec and codebook copied under
    `data/<id>/` with `review_id` / `review:` changed and nothing else";
    12an_U35A/12an_U35A.md's Q6, "R812(a)'s window is a rule for sessions and briefs" and
    the lock's stated scope, "that can reach a local model call or an Ollama restart";
    engine/migrations/014_cloud_tables.py:44, the one call of init_cloud_tables under
    engine/ and scripts/; docs/plan/STANDING_RULES.md's R677(f), "cut from the last four
    standard gates on this host state".
  INFERRED — BLOCKING (verified at the build's steps 2a and 2b; false = STOP before any
    edit): within one process load_codebook returns, for the path beside the database,
    the object the constructor holds; and the tests the design reaches are within the
    bound R862(c) sets.

R862(a) — The 12ao-U36A final report is accepted as printed. Item 0 deb68e3 (Block 259 by the
  tool; r861.txt and the brief file equal to the architect's copies; the plan +135 / −0;
  the rules files untouched), ledger 07aa261. The read-out 4523023 (the read-out, the
  census and the probe, each with its output; the 2026-12-16 health read), ledger
  5113721, no foreign rows. Row INT-i12-10 is true at HEAD on both transports. Its
  departures are accepted as reported: the redirect of the data root widened to catch it
  by value; the proof that nothing under data/ changed taken from the codebook's sha256,
  the directory's entries and its modification time ((g)); the hold-out read's control
  run on a synthetic file; the second NVRM read of one UTC date left in scratch. The two
  commits another session made in claude-config, 6e3f10e and 081dac5, are accepted under
  R663(b), and this clause is their record; since 6e3f10e that repository ignores
  skills/.trash/, so "clean" there means clean but for other lanes' pending ledger rows.
  The count so far in 12ao: no stop; no pause; one architect's error ((g)).
R862(b) — The PI's ruling, in his words: "1 A 2 A 3 A 4 A", the first option of each of the
  four decisions the architect put with the read-out's §7. U36's design:
  (1) [§7.1(a)] build_prompt passes build_extraction_prompt the path beside the database,
      the path the constructor loads the class's own codebook from. Nothing else of the
      class changes. The review check load_codebook_for made on the send side is not
      replaced there: a run's codebook is checked when the run opens, and send refuses
      outside an open run (R855(b)(1)).
  (2) [§7.2(a)] Nothing compares the two files, and nothing new refuses at run time. The
      entry's acceptance test is the guard against the split's return.
  (3) [§7.3] build_extraction_prompt is not edited: given no path it reads
      data/<review_id>/'s codebook, as now. The five callers under analysis/eval/ and the
      four test lines that pass no path are not touched by U36. One row is opened for
      that default and those callers, Class 3, P7, at the 12ao closeout's item 0, its
      text carried in that brief.
  (4) [§7.4, its first option, on all three paths] "--db for a different review" is read
      as: the codebook beside the database declares another review, or there is none. A
      run already refuses both before an extractor exists, and that is unchanged.
      --progress and --dry-run make the same test before the database is opened, and
      after the test that the path is a file: a database with no codebook beside it,
      and one whose codebook declares another review, each end in one line on stderr and
      exit status 2, with the database not opened and nothing changed. Nothing is read
      from the database to decide it. A database that another review's run wrote to,
      with this review's codebook beside it (the probe's case v(b)), is the layout R235
      orders for every smoke and is not refused; no row is opened for it.
R862(c) — The entry's acceptance test,
  test_cloud_prompt_is_built_from_the_codebook_the_manifest_hashed, is written for both
  transports and is fail-first, with the cases the build brief lists, in a file of its
  own. One engine commit: the entry's two files; its tests; the inventory; the pins
  unmoved. engine/agents/extractor.py, engine/core/codebook.py,
  engine/core/run_manifest.py, engine/core/effective_config.py and the two transports
  are not edited. A test the change reaches is rewritten under R725(b), every assertion
  kept: a test that enters a read path on a database with no codebook of its review
  beside it is given one. One bound, task-only, measured before any edit: more than 8
  such test functions is a STOP with the list. A comment or docstring in the entry's two
  files or under tests/ that (b) makes false is corrected in that commit, its words
  only. INT-i12-10 gains a dated note at the item 0 that transcribes this ruling and
  closes, its class unchanged, at the item 0 after the engine commit lands.
R862(d) — Not taken, and whose each is. A prompt rendered from the constructor's object, or
  a constructor handed run_arm's object; a refusal when the two files differ; a run-time
  check of the sent prompt against the stage row; a path required by
  build_extraction_prompt; a mark in the database, or a test of its directory's name:
  not taken. That a CodebookError inside run() is tried three times as a paper fault and
  the run closes completed: after (b)(1) a missing data/<review_id>/ no longer raises
  it, and the general case joins INT-ae12-2's readings. That load_codebook's cache is
  keyed by path: a reading, and the reason (b)(1) gives one object in one process. That
  the cloud stage's prompt hash is a rendering and the request hash the record of what
  was sent: a reading for the methods note. The lines of docs/architecture/ that (b)
  makes false or leaves stale: the HK-ARCH line's.
R862(e) — The PI's words on the three items R861(f) carried: "Agree with your
  recommendations".
  (1) The amendment of R677(f) is approved in those words, with the second test's bound
      at a third of the gate's wall time. It becomes a standing rule by its own ruling,
      which carries the text below and no other and which the 12ao closeout's item 0
      transcribes, with the id list, a gloss and STANDING_RULES.md regenerated there.
      Until that item 0, R677(f) stands as the rules file states it. The text approved,
      between the markers, its three paragraphs beginning at "The band is cut", "How a
      gate enters" and "The closeout computes":
  ----- BEGIN approved text -----
  The band is cut from the last four standard gates on this host state that entered the
  series with nothing beside them: ±10% of their mean, rounded inward as R683(c) rounded.
  While this host state has fewer than four such gates, the band is cut from those it
  has and is a reading until there are four (R657(d)). A confounded gate stays in the
  series with its confounder recorded and does not enter the mean.
  How a gate enters the series is stated once, by the ruling that accepts the gate's
  report, from its hold snapshot, its two host snapshots and the temp root's listing
  after it. A gate has nothing beside it when, between its launch and its exit: (1) no
  full test suite of another lane and no encode ran; (2) the test runs of other lanes
  that were not full suites lasted, together, less than a third of the gate's wall time;
  and (3) it was not launched at the bound of its hold (R805(f)). These are recorded
  beside a gate and do not confound it: a hold that ended before the launch; a service
  of another lane that the snapshots of earlier clean gates also name; another lane's
  commit; a read-only request to Ollama. A case these lines do not settle is put to the
  PI with the gate's report.
  The closeout computes the band under this clause and writes beside it, as a reading,
  the figure from the last four standard gates of every kind. The wrap ruling records
  the band and does not choose it. A gate outside the band is reported with its
  concurrent jobs, and with the number of tests it selected beside the numbers the gates
  of the mean selected; it is not adapted to.
  ----- END approved text -----
  (2) The older shape of a cloud table (R858(e)): no row. A dated note on row C10, written
      at the 12ao closeout's item 0, its text carried in that brief: what U35 changed for
      the row, the failure that remains (a cloud table in an older shape fails at the
      first store, after one provider call, as a run fault), and a constructor that
      refuses a cloud table lacking a declared column as part of what C10's fix must
      hold, decided with 023.
  (3) The cloud script's want of the experiment lock and of a window check (R855(e)): no
      row for either. R528's "model-calling entry point" is read as an entry point that
      can reach a local model call or an Ollama restart, which the cloud script cannot.
      The day's window is a rule for sessions and briefs on this host, and no engine
      code reads it. A dated note that says so is written at the 12ao closeout's item
      0, its place and its text carried in that brief.
  (4) Whether ~/scratch is backed up: a read-only reading at the build's step 0, on the
      PI's word: what the 10:30 UTC snapshot job copies, read from its unit and from the
      script it runs, which are files of the dgx-infra lane, read and not edited; and
      whether the directories of the ten held files lie inside it.
R862(f) — Readings, no row. The census's data-root list missing the name DATA_DIR in
  migrations 004 and 005, and the row's quoted line numbers having moved, are readings.
  The 2026-12-16 nightly and each later job is read by the first brief after it runs
  (R861(e)). After U36's engine commit the nightly runs on a new tree: until the closeout
  writes that tree's expected file, a nightly on it is read against the U36 gate's own
  counts and its collected ids.
R862(g) — An architect's error, the first of 12ao. The 12ao-U36A brief's step 2i named git
  status --porcelain on data/ as its proof that nothing there changed, and git ignores
  data/, which the architect had not read. CC proved it another way, and that is
  accepted ((a)). No file and no result is touched by it.
R862(h) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  The amendment (e)(1) approves becomes one at the closeout's item 0 and not before.
  Next: U36's build, the brief below.
===== END r862.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ao-U36B] — Land U36 as R862(b) and (c) rule it: build_prompt passes
  the path beside the database, so a cloud arm's prompt is built from the codebook its
  run's manifest hashed; --progress and --dry-run refuse a database with no codebook of
  its review beside it, before the database is opened; the entry's acceptance test for
  both transports, fail-first. One engine commit with its gate; evidence in its own
  commit. Item 0: R862 as the next block; one dated note on INT-i12-10; this brief
  committed as pasted; no standing rule.
PURPOSE: Make the prompt a cloud arm sends come from the one codebook file that its run's
  manifest, its prompt hash and its pin were taken over, and make the cloud script's two
  read paths refuse a database that is not the named review's. Behind R71 on live. Code
  task. No live write. No model call. No provider call. No network request. No API key
  read.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ao-U36A ran in. If this block as pasted does not end with the line
  STOP-12AO-U36B, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  This brief authorizes one transient systemd-run --user unit, gate-12ao_u36b, launched
  by docs/session-reports/tools/launch_gate.sh at step 2h, and nothing else of systemd.
  Touched: engine/cloud/base.py (build_prompt: its one call and its docstring);
  scripts/run_cloud_extraction.py (show_progress, dry_run, the helper they open through
  or one beside it, the module docstring's lines on them, and the place of an import
  line if 2d's id rule needs it moved); tests/test_u36_cloud_prompt_codebook.py (new);
  the coupled tests 2b and the runs find (R725(b)); a comment or docstring under tests/
  that 2a marks false; docs/inventory/ (R725(c)); docs/plan/ENGINE_REFACTOR_PLAN.md
  (Block 260; the note of 1c); 12ao_open/r862.txt; a new directory 12ao_U36B/;
  12an_close/ (a job read, if step 0 makes one); ~/scratch/12ao-u36b/ (new); the
  claude-config ledger; git push on both repos; one standard gate.
  STOP / DO NOT TOUCH (beyond the global list): engine/agents/extractor.py,
  engine/core/codebook.py, engine/core/run_manifest.py, engine/core/effective_config.py,
  engine/cloud/openai_extractor.py, engine/cloud/anthropic_extractor.py and
  engine/cloud/schema.py (not one byte); every other file under engine/; in base.py
  every line but build_prompt's docstring and its one call, the constructor among them;
  in the script run_arm's behaviour, main's order, select_cloud_arms, and the words,
  order and statuses of the two lines U35 wrote; every migration and the schema;
  analysis/ (the five callers that pass no path are R862(b)(3)'s row, not this
  build's); review_specs/ (R71); data/ (nothing created, written or removed under it;
  the tracked codebook is read by tests as now and never written, R26);
  docs/architecture/ and CLAUDE.md (a line there made false is reported, R862(d));
  requirements.txt and the installed SDK packages; the tools; the three rules files
  (not one byte); review.db (the fingerprint instrument only; no query on live, no
  connection to it, and scripts/run_cloud_extraction.py is never run against
  data/surgical_autonomy/ with any flag, nor without an explicit scratch database
  path); any .env or API key; the ten held files and the lane_models_read.txt files
  under ~/scratch (not opened, but for step 3's negative control, which reads the one
  held file it names and prints nothing of it); every clone under ~/scratch (no git
  command inside one, R822(e)); the snapshot job's unit and the script it runs (read at
  0k, never edited, no sudo); every scratch directory other than ~/scratch/12ao-u36b/,
  except where a step names a file to read as a model. No test constructs a real SDK
  client, opens a socket or reads a provider key: one that would is a STOP. Every
  pytest run of this brief outside the gate runs with both provider key names removed
  from its environment.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path. B, C, X, K, M and E below are engine/cloud/base.py,
  scripts/run_cloud_extraction.py, engine/agents/extractor.py, engine/core/codebook.py,
  engine/core/run_manifest.py and engine/core/effective_config.py.

FORM: 12an_U35B/brief_12an_U35B.md (sha256
  4d53385d503da34e158fafbfee25c1eab78e956026ad2208a09a199f8a17a631, 729 lines) is this
  brief's form for a build, as session 12an ran it. Read its Section 2 whole before step
  0; if it is not read whole, say so before step 0 and not after the work (R835(d)).
  This brief is written in full and does not rest on the form for any step's text. Where
  the form and this brief disagree, this brief governs; where either disagrees with a
  tool, the code or the record, those govern and the difference is a finding (R732(a)).
  The design is R862(b) and (c), in Section 1; its read-out is 12ao_U36A/12ao_U36A.md
  (sha256 2bec7bf31f27676539b04516ae707b8f870ba43239ac857af7990141954cf975), read whole
  before step 2, with its probe 12ao_U36A/fake_probe_u36a.py (sha256
  71221457ff7ec5b9ffb0048ab893a6810f299aa7e3347c65a0a1da1d4f584593), the probe's output
  12ao_U36A/fake_probe_u36a.txt (sha256
  97c0f68fdb47dc86482b3fc299952d13c0114a76572b451ec19de6decd2774c7) and its census
  12ao_U36A/census_u36a.py (sha256
  e231db5067f6b8436e1c6510c36a8b4e52394915350523a267537f8d3874e76d).

TIMING: the PI's message carrying his decision is stamped Wednesday 2026-12-16 00:15
  America/Los_Angeles (UTC−08:00), which is 08:15 UTC on Wednesday 2026-12-16; this brief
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
  MEASURED (12ao-U36A final report, as R862 quotes it): HEAD
    452302385f7bb3773dbf245533141451b498d009, parent
    deb68e377c3892ff9885f2cfa3f858e0c12e9ad6, clean, level; claude-config at the ledger
    commit 5113721 (parent 07aa261), the report's short hashes, or an accepted descendant
    (R663(b) as R834(b) reads it); six-cell INT- rows 217. The gate of record on this
    engine tree: 12ao_open/gate_12ao_open/ (3,788 passed / 1 xfailed / 17 deselected on
    3,806 / 3,789; 1114.82 s, R861(b)).
  READ (the architect's clone of origin at 4523023, made after the 12ao-U36A report; to
    be re-read on the box):
    R1. The plan: sha256
        f9d4f4c171d290eb5b0de44372ecb689eed798463f57e774d578bae6fe046985, 4168830 bytes,
        25796 lines; last line "The decision log in this file ends at R861."; last block
        259 (its header at :25663); no "**Block 260.**"; 216 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12an_close/r510_12an.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. Row INT-i12-10 is plan line 539, the six-cell row; "| INT-i12-10 " also begins
        :1380, a two-cell row, not the target. The model for this item 0, one block, one
        dated note on a row, the ruling file and the brief file:
        7abb9208941d87e477dd6e5c9d7d1843166e6e86 (12an-U35B item 0). Its block, Block
        253 (plan :24959), reads "in its own commit with the INT-j12-33 note and the
        brief file it orders" and names its report "on the PI's words "1 A 2 A 3 A 4 A5
        A" and "amend R800(b)" and the 12an-U35A final report (item 0 <hash>; read-out
        <hash>)", each hash in backticks; its note on INT-j12-33 (plan :667) begins
        "*Note 2026-12-13 (12an-U35B item 0, R855(c)):*". 12ao_open/ holds no r862.txt;
        no 12ao_U36B/ exists. The architect's dry run of Block 260 from Section 1's
        file, by the tool, on a clone at 4523023: +224 / −0 for the block alone, and
        217 "ends at" lines after it.
    R3. The two files the build edits, at HEAD: B sha256
        0babfa621dc0f63b155a4a4a2f2933ebddee4ce96dca2ff5edf23b5ebc46ae9a; C
        cb41cf65eae868a2ab78eaf34b16d930cd604123e85b9b3feae4af9b51c477f1. The seven it
        must not edit: X
        ce1edbebdea43c333cceef5864742325a7985f94733e646751ddd8a4a39b549b; K
        8f4e78924d317bdd9cd84b88c57a292a4b702a4bc78e7e43b56a90259efdbbc7; M
        b32033375765edbea3710cbfe38df8a245fdfb0b9751422cef3e3d4fd03b5a35; E
        ab70948e0e8d2989ade4cfb8b11e6b337799684a85bb5ae088df7d1b95fc4dec;
        engine/cloud/openai_extractor.py
        c5dd985658bc249dbe7c47deb23c09f22d0f2b5c678984fea1e021f8244f2cb2;
        engine/cloud/anthropic_extractor.py
        a593648213cdd72d2b6fe8fbf4aae649c5771dfead0d4772f5c5ddcd898bd678;
        engine/cloud/schema.py
        616847fe09a00ffdc2d2d0d08485ff5c871ffccc3294cafef7076bda656a56ce. No file
        tests/test_u36_cloud_prompt_codebook.py exists; no line under engine/, scripts/
        or tests/ holds "U36".
    R4. B: the constructor sets "self._review_dir = Path(db_path).parent" (:174), loads
        "self._codebook = load_codebook(self._review_dir / CODEBOOK_FILENAME)" (:199)
        and takes its expected fields from the same path (:205–206); build_prompt
        (:420–422) is a docstring, "Build the extraction prompt — identical to the local
        extractor.", and one line, "return build_extraction_prompt(parsed_text,
        self.spec)". Each transport reaches the prompt by "prompt =
        self.build_prompt(parsed_text)" (openai_extractor.py:83,
        anthropic_extractor.py:81) and by nothing else.
    R5. X: build_extraction_prompt(paper_text, spec, codebook_path=None) (:127) loads
        "cb = (load_codebook(codebook_path) if codebook_path" / "else
        load_codebook_for(spec.review_id))" (:146–147); its docstring says of the path
        "an override must declare the same review", which the first branch does not
        test. K: load_codebook (:416) is "Cached by resolved path" in _CACHE (:413) and
        makes "No identity check"; load_codebook_for (:443) raises CodebookIdentityError
        (:93, a CodebookError, :89) at "if cb.review != review_id:" (:455); a missing
        file raises CodebookError, "Codebook not found at {path}. Every review carries
        one at " (:470); clear_cache (:509) is "For tests that rewrite a codebook in
        place", and no line under engine/ or scripts/ calls it. M: opening_refusals
        (:494) compares "declared = str(getattr(codebook, "review", "") or
        "").strip()" (:529) by "if declared != spec.review_id:" (:530) and raises
        CodebookReviewMismatch (:177). E:
        render_messages' cloud branch returns
        "outbound_messages(build_extraction_prompt(SENTINEL_TEXT, spec, codebook_path))"
        (:464), which prompt_hash (:468) hashes for resolve_run (:497).
    R6. C: _open_read_only (:72) tests "if not Path(db_path).is_file():" (:76) and prints
        U35's first line, then makes the path's one connect (:79) and prints U35's
        second line when a cloud table is missing; show_progress (:91) opens through it
        and then loads the spec (:102); dry_run (:115) opens through it and loads no
        spec; run_arm (:134) loads "codebook = load_codebook(Path(db_path).parent /
        CODEBOOK_FILENAME)" (:154), calls "rm.opening_refusals(spec, codebook,
        [arm_name])" (:155) and only then builds the extractor (:159); main loads the
        spec by load_spec_for (:261), returns show_progress's status (:268–269) before
        any arm is selected and dry_run's (:281–282) after. Its engine imports are at
        :31–35 at module level, and below it at :97, :148–151, :265, :287 and :303.
    R7. tests/test_api_parity.py builds one parameter of test_engine_import_resolves for
        each name of each "from engine… import" a script holds, at any depth
        (:33–39), with the id f"{s}::{m}.{n}" (:57); pytest suffixes an id that repeats.
        12an_close/collected_ids_12an_close.txt holds 17 such ids for
        run_cloud_extraction.py, among them "…engine.core.codebook.CODEBOOK_FILENAME]"
        and "…engine.core.codebook.load_codebook]", unsuffixed, and
        "…engine.core.review_spec.load_review_spec0]" and "…load_review_spec1]". An
        engine name the script imports a second time renames the first import's id.
    R8. Tests. tests/test_u35_cloud_opt_in.py (sha256
        3ba1180704b1395b5317fc721e26763266b21a5366f457d6bb35e6f47a9ded6e): its
        Bench.review (:247) builds each scratch review under the tracked review id and
        writes the tracked codebook's text beside the database (:263); its read-path
        cases (:523, :538, :552, :576, :592) each start from Bench.review; the case on a
        path that does not exist (:523) names a directory that holds no codebook and
        expects U35's first line and no other; its docstring holds, at :4, "(the
        prompt's codebook is read from data/<review_id>/, the". Outside that file a
        read path is entered at tests/test_cloud_extraction.py:625 and :631 and at
        tests/test_u33_cloud_max_cost.py:490. The read-out's PART 6 ran 27 files, 609
        passed, and counted 69 functions (183 ids) that reach build_prompt, each with a
        codebook beside its database byte-equal to the tracked one.
        tests/test_u39_runtime_equals_hash.py compares a stage's runtime messages with
        E's rendering, and the probe's cases i and ii hash "prompt sent #1, rebuilt on
        the sentinel text and hashed by prompt_hash" against "the manifest's cloud
        stage prompt hash".
    R9. References for the gate: 12an_close/collected_ids_12an_close.txt (3,789 ids,
        sha256 e2f488d3e13471962d2a30e418f921a54220eeeb01f41ceb6b435761b1cb656e) and
        12an_close/durations_12an_u35b.txt. Pins: 12an_close/pin_tuples_close.json
        (sha256 aea193540e52487550ddb0121f5491c4cffae2272ecd248c80839f5d262bf24f). The
        band: 960–1172 s (R860(b)). The host's four band values:
        12an_close/host_state_close.txt, found by their words.
  INFERRED — BLOCKING (read at the step named; false = STOP before the next step):
    I1. (step 0) The engine tree is unchanged since 43c0fa3 (git diff --stat 43c0fa3
        HEAD on engine tests scripts analysis review_specs, empty).
    I2. (2a) R4 to R6 read at HEAD as quoted; a prompt for a cloud send is built
        nowhere under engine/ or scripts/ but through B's build_prompt; and, in one
        process, load_codebook for the path the constructor loaded returns the object
        the constructor holds (read at 2a from K's cache; shown at 2c by case 4(b) on
        the parent).
    I3. (2b) The bound of R862(c): at most 8 test functions enter show_progress or
        dry_run, directly or through main, on a database file that exists and has
        beside it no extraction_codebook.yaml, or one that declares a review other than
        the review id of the spec the call was given. The bound passed = STOP before
        any edit, with the list.
  INFERRED — expectation (report a mismatch, continue):
    E1. On the parent, the cases 2c marks "pin" are green and every other case is red.
        This is an acceptance criterion for the red ones: one of them green on the
        parent = STOP.
    E2. 2b's list for I3 is empty, and no test outside the new file goes red.
    E3. The gate collects 3,806 + N and selects 3,789 + N, with 3,788 + N passed, N the
        new file's collected ids and the ids test_engine_import_resolves gains for
        run_cloud_extraction.py from an engine name the build newly imports, each read
        from the collection; no existing id is removed or renamed.
    E4. docs/inventory/ is regenerated and kept where a recorded line or entry moved; a
        stamp-only diff is reverted (R793(e)).
    E5. Six-cell "| INT-" rows read 217 before and after item 0; the plan's numstat at
        item 0 is R2's figure and one more "+", with one "−", the row's.
    E6. The gate's wall time is inside 960–1172 s with no full suite beside it.
    E7. The 69 functions of R8 stay green unedited, their prompts byte-identical.
    E8. The 09:00 UTC nightly of 2026-12-16 has run on a HEAD whose engine tree equals
        43c0fa3's and matches 12an_close/expected_nightly_20261215.md.

CONTRACT (steps, in order; evidence under ~/scratch/12ao-u36b/):

  STEP 0 — Pre-check (read-only). date -u; HEAD and parent as MEASURED, each by git
    cat-file -e <hash>^{commit}; clean; fetch; 0 0; one worktree; R1; R3's nine hashes
    and its last sentence; I1; claude-config as MEASURED or a descendant, every commit
    past 5113721 classed, the five lane lines one run (R834(b)), this lane's rows none
    missing and their count reported; git status --porcelain there printed whole,
    "clean" meaning clean but for other lanes' pending ledger rows (the repository
    ignores skills/.trash/ since 6e3f10e, R862(a)); no git add of a directory there,
    and each ledger commit's staged names printed first; no gate-* unit loaded;
    fingerprint --compare IDENTICAL; no 12ao_U36B/; no r862.txt in 12ao_open/.
    Mismatch = STOP.
    0j. The scheduled jobs (R861(e), E8): the nightly of 2026-12-16 and every health
        run or nightly after it that has run, earliest first, each read as the 12ao
        open's step 1 read its own. A nightly is governed against
        12an_close/expected_nightly_20261215.md, with its ids 0 / 0 against
        12an_close/collected_ids_12an_close.txt, on the HEAD it ran on, whose engine
        tree must equal 43c0fa3's. A health run is a reading in the form of its day's
        kind; its read file quotes the dated log as it stands (R861(d)). The files are
        written under ~/scratch/12ao-u36b/ in the names the 12ao open used for
        2026-12-15 and committed at step 3 into 12an_close/. Task-only, for the NVRM
        read: if 12an_close/ already holds nvrm_this_boot_<read date>_read.txt, the new
        read is compared with it; lines after the header identical, it is reported
        and no file is written; otherwise it is written as
        nvrm_this_boot_<read date>_read_u36b.txt and the new lines are quoted. A
        nightly mismatch = STOP before item 0.
    0k. Whether ~/scratch is backed up (R862(e)(4); a reading, read-only, no sudo, no
        stop). systemctl cat for the snapshot timer the 12ao open's 0h(ii) read
        (dgx-snapshot-user.timer) and for the service it starts; the script that
        service runs, read whole if this user can read it without sudo; the timer's
        last trigger and the service's last result, by systemctl show. Written, each
        command with its timestamp, to ~/scratch/12ao-u36b/scratch_backup_read.txt.
        That file quotes files of another lane and is kept in scratch, committed by no
        step of this brief, its sha256, bytes and lines reported (as the
        lane_models_read.txt files are kept, R836(f)); it is no held file and joins no
        list. The report says, in words and with no path of another lane that the
        public record does not hold: whether what the job copies holds ~/scratch or a
        directory above it, and whether it excludes it, quoting only a line that names
        ~/scratch, the home folder itself or a path of this lane; where the copy goes,
        by kind (another disk of this host, the NAS, elsewhere); how often it runs,
        when it last ran and how that run ended; and so whether the six directories of
        the ten held files (12aj-open, 12aj-u31r, 12ak-open, 12ak-u31b, 12ak-u32b and
        12am-u34b under ~/scratch) are inside a backup. A thing that cannot be read
        without sudo is named as not read.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model, found in the log and quoted before each
    counterpart is composed: R2's 7abb920 (the block's metadata keys and report clause;
    the dated note on a row; the check; the ledger message). If the check is made from
    that item 0's check by replacement, it is read whole before its dry run, its diff
    against the model printed whole and every literal that names a ruling, a block, a
    row, a commit, a hash, a path or a count listed beside its source in this brief
    (task-only, restated from R852(c)). The check's text is quoted in the report.
    1a. 12ao_open/r862.txt from Section 1, one write, hashed straight after against
        Section 1's hash, with its bytes and lines. A mismatch = STOP (R738(b),
        R739(b)).
    1b. ~/scratch/12ao-u36b/block260.json in the model's key set: tag R862; made_by PI;
        made_date 2026-12-16; session 12ao; item "item 0 of the 12ao-U36B brief";
        sentence model, followed "12ao-U36B brief"; transcribed = the commit's UTC date
        (R775(a)); report as R862's STATUS names it, whole, the hashes in backticks, in
        Block 253's form; report_short the same with short hashes; prev_ends R861;
        "beside" in Block 253's words with this row's name, for a commit that carries
        the block, the INT-i12-10 note and the brief file. Quote the composed values.
        Render, compare the element order with Block 253's, then --append. If the tool
        refuses, or the header does not read as one sentence, STOP before --append and
        report the render.
    1c. INT-i12-10 (R862(c)): one dated note on the row of R2 (plan :539, six cells),
        in the model's note form, labelled in the record's form with this item 0 and
        R862(c) named (R735(c)), its text between the markers; class and package
        unchanged:
        ----- BEGIN note on INT-i12-10 -----
        The row is true at HEAD on both transports and no commit since it was written has changed it (`12ao_U36A/12ao_U36A.md`, the blocking answer and Q2): a cloud arm's prompts are built by `build_prompt` with no path, from `data/<review_id>/`'s codebook, while the run's manifest, its cloud stage's prompt hash, the arm's pin and the hashes stored with each extraction are taken over the codebook beside the database. With `--db` outside `data/<review_id>/` and the two files different, the prompt sent is not the prompt hashed and nothing refuses; where their field sets differ, an answer is dropped at the store, or a paper is sent three times and nothing is stored. On a defaulted `--db` the two paths are one file. A run refuses a codebook beside the database that declares another review (INT-i12-9), since U35 before an extractor exists; `--progress` and `--dry-run` check nothing. U36's design is ruled (R862(b)): `build_prompt` passes the path beside the database; nothing else compares or refuses at run time, and the entry's acceptance test is the guard; `build_extraction_prompt`'s default is left as it is, with a row of its own for it and its five callers under `analysis/eval/`; `--progress` and `--dry-run` refuse a database with no codebook of its review beside it, before the database is opened. A database copied under a new review id with its codebook's `review:` changed is R235's layout and is not refused. The entry's acceptance test is written for both transports, fail-first. This row closes at the item 0 after U36's engine commit lands.
        ----- END note on INT-i12-10 -----
        No dated units line is written: no unit landed or entered.
    1d. The brief file (R784(g)(v)): 12ao_U36B/brief_12ao_U36B.md from this whole pasted
        block, "CLAUDE CODE" through the STOP-12AO-U36B line, one trailing newline,
        written once; sha256, bytes and lines straight after the write, reported.
    1e. The item-0 check (R772(c)), with: --check-plan byte-identical for Block 260; the
        plan's numstat read, its "−" lines one per noted row, one row named
        (INT-i12-10's), computed and matched to that row and to nothing else; the plan
        equal to HEAD's with that row replaced and the block appended, nothing else
        (computed, each place found from HEAD's lines and the staged diff's hunks, no
        line number written as a literal, R742(b)); every earlier "ends at" line kept
        (R1's count before, 216); the last line "…ends at R862." once; six-cell INT-
        rows counted before and after by R1's method (E5); r862.txt equal to 1a's; the
        three rules files byte-equal to HEAD's and unstaged (R777(b)); the staged set
        exactly three paths: the plan, 12ao_open/r862.txt and
        12ao_U36B/brief_12ao_U36B.md. Evidence by a redirect inside the check. Both the
        dry run's and the chain's output are kept.
    1f. <check> && <commit>, one line (R720(c)); the message from the staged set, docs
        scope. Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, any pending rows of other lanes
        carried and named (R654(d), R801(f)); push; level.

  STEP 2 — The build (one engine commit).
    2a. Re-read at HEAD and quote, before any edit: B's constructor from the line that
        sets the review directory to the line that sets the expected fields, and
        build_prompt whole; each transport's call of build_prompt; X's
        build_extraction_prompt from its signature to the line that loads the
        codebook; K's load_codebook, load_codebook_for, the two error classes and
        clear_cache, with every line under engine/ and scripts/ that calls clear_cache
        or writes _CACHE (found by text); M's lines R5 quotes; E's cloud branch of
        render_messages; C's _open_read_only, show_progress and dry_run whole, run_arm
        to the line that builds the extractor, and main whole; the census
        (12ao_U36A/census_u36a.py) re-run at HEAD, its counts beside the read-out's;
        every line in docs/architecture/, in CLAUDE.md and in the comments and
        docstrings of B, C, X and tests/ that states which codebook a cloud prompt is
        built from, or what --progress or --dry-run check or open (found by text,
        listed, each marked true or false after R862(b), and each false one marked
        "corrected at 2d" if it lies in B, C or tests/ and "reported" otherwise; X's
        docstring line of R5 is one of the reported). I2 false, or a difference from
        the read-out that changes the design, = STOP.
    2b. Measure, on the unmodified tree, before any edit (I3, E2, E7): the 27 test
        files the read-out's PART 6 ran, named from 12ao_U36A/fake_probe_u36a.txt, run
        in a child pytest under an observer in that part's manner, with --basetemp
        under ~/scratch/12ao-u36b/ and both provider key names removed from the
        child's environment. Recorded per test: (m1) each entry of show_progress or
        dry_run, with the database path it was given, whether that path is a file,
        whether extraction_codebook.yaml lies beside it and, if it does, the review it
        declares beside the review id of the spec the call was given; (m2) each entry
        of build_prompt, with whether the codebook beside the instance's database is
        byte-equal to the file data_root_for gives for its spec's review id. Output:
        the two lists, by file and function, with their counts by command; (m1)'s
        entries that I3 describes listed apart; (m2)'s entries whose two files are not
        byte-equal listed apart, each with what its test asserts of the prompt. I3's
        bound passed = STOP before any edit, the lists reported.
    2c. Write tests/test_u36_cloud_prompt_codebook.py, fail-first where a case can be.
        Seams: those of tests/test_u35_cloud_opt_in.py's bench and of the read-out's
        probe — scratch databases built in the test by the engine's own migrations
        under tmp_path, a spec copy and a codebook beside each, the real transport
        classes with a placeholder key handed in, a fake in place of each SDK class
        whose constructions and calls are counted and whose received messages are
        kept, the tree patched clean; no real client constructed, no socket opened, no
        httpx request sent and no provider key read from the environment, asserted for
        both providers; nothing created or written under data/, and the tracked
        codebook read and never written. Not in tests/test_cloud_extraction.py (B14).
        Each docstring states its case and its clause of R862. "The four read entries"
        are show_progress and dry_run called directly, and main with --progress and
        with --dry-run --arm. "Line 1" and "line 2" are the lines of 2d.
        1. The entry's test,
           test_cloud_prompt_is_built_from_the_codebook_the_manifest_hashed, both
           transports: a scratch review under the tracked review id, beside its
           database a marked copy of the tracked codebook with the same field set (the
           probe's case ii); through run_arm with the arm enabled, two papers. Every
           prompt the fake received carries the mark, equals build_extraction_prompt's
           prompt for that paper's text from the file beside the database, and differs
           from its prompt from the tracked file; the prompt stored with each
           extraction carries the mark; the messages the instance builds for E's
           sentinel text, hashed as the probe's case ii hashed them, give the prompt
           hash the run's manifest records for the arm's stage; the manifest's
           codebook hashes and the hashes stored with each extraction are the beside
           file's (R862(b)(1), (c)).
        2. Field sets, both transports, through run_arm: beside the database a copy
           that lacks one field of the tracked codebook, and apart a copy with one
           field more (the probe's case iii). Each prompt the fake received names
           every field of the file beside the database and no field that file lacks.
           For the copy that lacks a field, the fake answering one span for each
           field of that copy, each paper is sent once and stored with nothing
           dropped (R862(b)(1)).
        3. A review under its own id, both transports: a spec copy and a codebook copy
           whose review id is one that has no directory under data/, before or after
           (R235's layout, under tmp_path); through run_arm, two papers — two provider
           calls, both papers stored, the manifest completed (R862(b)(1); the probe's
           case iv on the parent: no call, no paper stored).
        4. Pins, both transports. (a) Through run_arm with a byte-equal copy of the
           tracked codebook beside the database, the prompt for the sentinel text and
           for each paper's text is byte-equal to build_extraction_prompt's from the
           tracked file, and the sentinel messages hash to the manifest's stage prompt
           hash. (b) load_codebook for the path beside the database returns, by
           identity, the object the constructor holds, after construction and after
           a run.
        5. Another review's codebook (R862(b)(4)): a database with beside it a codebook
           that declares a review other than the spec's. The four read entries: line
           2 and no other line on stderr, status 2, no sqlite3 connection opened, the
           database's fingerprint unchanged. Pin: run_arm on it raises
           CodebookReviewMismatch with no transport constructor entered, no key asked
           for and no manifest row written.
        6. No codebook beside a database that exists (R862(b)(4)). The four read
           entries: line 1 and no other line on stderr, status 2, no sqlite3
           connection opened, the fingerprint unchanged; the same when that database
           also lacks the cloud tables, line 1 and not U35's second line. Pin: run_arm
           on it raises the loader's CodebookError with no transport constructor
           entered and no manifest row written.
        7. A codebook the loader refuses (one required top-level key removed) beside
           the database: show_progress and dry_run, called directly, each raise the
           loader's CodebookError, and no sqlite3 connection is opened (R862(b)(4)).
        8. Pin: R235's layout is not refused. A database that holds another review's
           completed cloud run and its stored extraction, with this review's spec and
           codebook beside it (the probe's case v(b)): the four read entries end with
           the status and the lines they give on the parent, captured there and
           compared, the fingerprint unchanged.
        Run on the parent: EXPECTED E1 (the pins are case 4, the run_arm halves of
        cases 5 and 6, and case 8); the red and green ids listed; output to
        b0_parent_acceptance.txt. A case E1 names red that is green on the parent =
        STOP. Case 4(b) red on the parent is I2 false = STOP. A case that cannot be
        driven without a real client, a provider key, a connection to live or a write
        outside the test's own temporary directory is not driven: STOP and report the
        line that prevents it.
    2d. Edit, R862(b) and (c) exactly, and nothing else. What must hold:
        — B, build_prompt: its one call passes build_extraction_prompt, as the
          codebook's path, the path the constructor loads the class's codebook from,
          by the expression the constructor uses; its docstring says which file the
          prompt is built from and names U36 and R862(b)(1). No other line of B
          changes, and no line of the constructor.
        — C, show_progress and dry_run: each, after U35's test that the path is a
          file and before any connection is opened, asks for extraction_codebook.yaml
          beside the database path. If there is no such file: line 1 on stderr,
          status 2. If there is, it is loaded by K's loader and the review it declares
          is compared with the review id of the spec file the function was given, as
          opening_refusals compares them (R5); if they differ: line 2 on stderr,
          status 2. Then U35's read-only open and its test of the cloud tables, as
          they are. Each function loads the spec it was given before that comparison;
          nothing is read from the database to decide either refusal, and after one
          nothing has been opened. Any other error the loader raises for that file
          is not caught. On a database whose codebook declares the spec's review each
          prints what it prints now and returns what it returns now; main returns
          their status as now; their names and arguments do not change. U35's two
          lines, their order and their statuses do not change by one character, and a
          path that does not exist still ends in U35's first line whatever lies
          beside it. The lines are the texts between the markers, <path> the database
          path as given, <declared> the review the codebook declares and <review>
          the spec's review id, each bare:
          ----- BEGIN lines -----
          refused: no codebook beside <path> (extraction_codebook.yaml). The database was not opened.
          refused: the codebook beside <path> declares review <declared>, not <review>. The database was not opened.
          ----- END lines -----
          Where the test lives (in _open_read_only with one more argument, or in a
          function beside it) and its name are CC's, reported. The script's docstring
          and the two functions' docstrings say what they refuse and name U36 and
          R862(b)(4). run_arm's behaviour does not change: its lines stand, but an
          import line of it may be moved if the id rule below needs that.
        — The id rule (task-only; R7): the build removes and renames no collected test
          id. An engine name the script imports once is imported in one place after
          the build. Proved before the commit by collecting tests/test_api_parity.py
          on the parent and on the edited tree, the two id lists compared: additions
          only, each listed with the import line that makes it.
        — Tests and comments (R862(c)): each function of 2b's list for I3 is given a
          codebook of its review beside its database, by its file's own fixture or
          helper where one exists, with every assertion kept. Each comment or
          docstring 2a marked "corrected at 2d" is corrected, its words only: no code
          line of a test file changes for it, shown by that file's collected ids and
          its diff. No test is removed, renamed, skipped or weakened.
        git diff --stat EXPECTED: B, C, the new test file, the test files of 2b's
        list and of the corrected comments, and docs/inventory/ under E4. The diffs
        of B and C quoted whole. The seven files of R3's second list shown unchanged
        by sha256. An edit found to be needed anywhere else under engine/ or scripts/
        is not made: STOP and report it with the lines.
    2e. Pins: 12l_U04/pin_tuples.py with both arguments, byte-identical to
        12an_close/pin_tuples_close.json; the audit prompt_hash unchanged. A moved
        value = STOP.
    2f. Selected runs green, each with --basetemp under ~/scratch/12ao-u36b/ (R703(j)):
        the new file; the 27 files of 2b whole; tests/test_api_parity.py;
        tests/test_u39_runtime_equals_hash.py; every other file under tests/ that
        holds "build_prompt", "build_extraction_prompt" or "run_cloud_extraction".
        Whether tests/test_cloud_extraction.py's tests ran or were skipped for a
        missing fixture is reported (B14). A red is classified before anything else.
        (c) coupled: a test that enters a read path on a database with no codebook of
        its review beside it — given one under 2d's rule. (r) a regression: a test of
        a prompt's bytes or hash where the codebook beside the database is byte-equal
        to the tracked one; of U35's read-path lines, their order or their statuses;
        of what a read path prints on a database of its review; of
        opening_refusals' or open_run's words; of send's record inside a run, the
        store or its events; or a pin — = STOP. A red that fits both descriptions:
        STOP and report it with the clause. A (c) test not on 2b's list is added to
        it and reported; if that takes the list past I3's bound = STOP.
        Commit the engine change (fix scope; the message names U36, INT-i12-10 and
        R862(b) and (c), which file build_prompt now builds from, what the two read
        paths refuse and their two lines, the new test file, the count of rewritten
        tests and of corrected comments, and the inventory if regenerated), from the
        staged set, the tree check and the commit one chain (R706(e)). Do not push
        before the gate.
    2g. No tree change is made while a test run is going.
    2h. The standard gate, launched as the unit gate-12ao_u36b by
        docs/session-reports/tools/launch_gate.sh as the 12ao open's step 3e launched
        its own: evidence_dir ~/scratch/12ao-u36b/gate_u36b/, session_name 12ao_u36b,
        ref_ids and ref_durations R9's two, no selection; never a CC background
        task. One wait on gate_rc.txt, its pid reported. EXPECTED E3; 1 xfailed; 17
        deselected; exit 0; ids differing from the reference by E3's N and by no
        other; no model load in the gate's journal window (R696(b)); the unit's start
        line; the nineteen files; wall time against 960–1172 s (E6) — outside it,
        reported with the concurrent jobs named and with the number of tests it
        selected beside the reference's, not adapted to and not re-run; the four band
        values read before the launch against R9's file, and if one differs the wall
        time is not matched. Every job of another lane that runs beside the gate or
        inside its window is reported, from the snapshots and from the temp root's
        listing after it. A red: class (c) per R746(c), fixed under 2d's rule and the
        gate re-run once; any other red = STOP, the engine commit standing.
    2i. Fingerprint --compare; push; level; --compare after (IDENTICAL). Ledger row;
        push; level.

  STEP 3 — Evidence commit (R731(c)). 12ao_U36B/: b0_parent_acceptance.txt, 2b's two
    lists, the census output and 2a's list of lines, the two id lists of 2d's id rule
    with their comparison, gate_u36b/ (the nineteen files) with the launcher's stdout
    and the hold snapshot beside it, pin_tuples_u36b.json, and the item-0 check's two
    outputs of 1e. Into 12an_close/: 0j's files, if any. Not staged:
    scratch_backup_read.txt (0k). Before staging, every file to be staged is read for
    a path under a home folder or worktree of another lane which no file tracked at
    HEAD holds as a fixed string, with the negative control the 12ao open's step 4
    ran (its D12), over the held file D12 names, read by the check and nothing of it
    printed. For that read: such a place is another lane's project directory, a
    worktree of it, or a scratch or data directory of its own; ~/logs is the host's
    shared log directory and is not one (R842(d)); a path under site-packages of this
    project's own environment is not one. A file that holds one is held out, left in
    scratch unedited, its sha256, bytes and lines reported, and the rest goes on
    (R835(b)); the path is written into no file that is committed. The staged set
    exactly the rest, every sha256 equal to its scratch source; chained check &&
    commit; fingerprint IDENTICAL before and after the push; level; ledger.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held; 0j's nightly matched or none had run; 0k's
      reading made and reported, or what prevented it named.
  G2. Item 0 one commit that passed 1e in one chain: r862.txt at the architect's hash;
      Block 260 by the tool; the note on INT-i12-10; the rules files untouched by
      content; the brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. I2 and I3 held, each beside its quoted lines or its lists. Every case of 2c not
      marked pin red on the parent and green in the gate; every pin green on both.
      B's diff is build_prompt's lines and no other; U35's two lines byte-equal
      before and after; the seven files of R3's second list unchanged by sha256; no
      collected id removed or renamed; no test removed, renamed, skipped or weakened;
      pins and the audit prompt_hash unchanged; no SDK client constructed, no socket
      opened and no provider key read in any test; nothing created or changed under
      data/; the gate at E3's counts, no load, nineteen files or the held-out ones
      named; pushed, level, fingerprint IDENTICAL; ledger.
  G4. The evidence commit as step 3 states.

OUT OF SCOPE: closing INT-i12-10 and the dated units line (the next item 0, R862(c));
  everything R862(d) lists as not taken or as another row's; build_extraction_prompt,
  its default and its docstring, and the callers under analysis/eval/ (R862(b)(3)); a
  refusal in the constructor, in send or in run() for the codebook; a comparison of
  the two files; any test of a database's own content for its review; the transports;
  the stated amendment of R677(f), the note on C10, the note on the lock and the
  window, and the new row (the closeout's item 0, R862(e)); maybe_background;
  docs/architecture/ and CLAUDE.md; enabling a cloud arm (R71); the recount script,
  the band and the expected-nightly file (the closeout's); the held files; any change
  to the snapshot job; the tools items; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no network request, no API key
  read, no live write, no query on live, no connection to live; no edit in the working
  tree inside a day's window; ~/scratch/12ao-u36b/ the one place a helper script may
  write to or delete from (R658(c)). A count arrived at by eye is INFERRED; a computed
  value is reported with its command. A departure from a value this brief gives is
  reported before the check that uses it is run (R835(d)). The bound of I3, the id
  rule of 2d, the NVRM naming of 0j and the two-hour rule of TIMING are this brief's
  only and expire with it.

FINAL REPORT FORMAT: (0) the pre-check, claude-config's commits past 5113721 classed,
  0j's rows if any, and 0k's reading in the words 0k asks for; (1) item 0 — the block
  file with the model quoted, the note as written, r862.txt's hash, the brief file's
  sha256, bytes and lines, the check verbatim, hashes, numstat, the plan's new sha256,
  bytes and lines, fingerprint, ledger; (2) the build — I2 with its quoted lines; 2a's
  list, each line marked; 2b's two lists with their counts and I3's figure; the new
  tests as written; b0_parent_acceptance.txt verbatim; the diffs of B and C, whole;
  every name CC chose; the id lists' comparison; each (c) test and each corrected
  comment before and after; the inventory diff; the pin recompute; the selected runs,
  with ran or skipped for tests/test_cloud_extraction.py; the engine commit's full
  hash and parent; (3) the gate, with its wall time, its selected count, the band
  values, the hold and every job of another lane beside it or inside its window; (4)
  the evidence commit, with any file held out; (5) contradictions and findings,
  numbered, each with its quoted line, among them every line 2a marked "reported";
  (6) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, a 0j nightly mismatch, a 1a mismatch, a
  render the tool refuses or that does not read (1b), or a check failure or crash at
  1e (R763(c)) = STOP before the item-0 commit. I2 false, I3's bound passed, a
  difference from the read-out at 2a that changes the design, a case E1 names red
  that is green on the parent, a case that cannot be driven within 2c's seams, an (r)
  red, a red that fits both (c) and (r), an edit needed in a file or a place this
  brief does not name, a line of U35's that would change, a test that would construct
  a real SDK client, open a socket or read a provider key, anything that would be
  created or written under data/, or a moved pin = STOP before the engine commit. A
  non-(c) red in the gate = STOP, the engine commit standing and reported. An
  expectation mismatch (E1's green side, E2–E8) is reported and the work continues;
  0k stops nothing. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not close INT-i12-10 and do not start the closeout. Await
  the next brief or ruling in this session.
  STOP-12AO-U36B

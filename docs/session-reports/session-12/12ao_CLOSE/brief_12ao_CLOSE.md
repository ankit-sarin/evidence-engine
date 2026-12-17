CLAUDE CODE

================================================================================
SECTION 1 — RULINGS TO TRANSCRIBE (R863 and R864, PI rulings 2026-12-17 UTC; neither in
the decision log)
================================================================================

The two are transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, in this order, as the next two blocks
of the decision log (Blocks 261 and 262). For each, the lines between its two marker
lines, exclusive of the markers, are the byte content of its file. Write each file from
those lines exactly: same characters, same line breaks, one trailing newline. Never
retype a ruling. The architect's independent hashes:
  r863.txt: sha256 055da18eb12cad783ad63af5ba00f6dbebc7db8c532256d62f1090edf80b70ee,
            12758 bytes, 158 lines, one trailing newline.
  r864.txt: sha256 5c20e1f08631e9d5ace0a713c1c3ed44d89c465beb3140b00edf05242ce54dc0,
            2786 bytes, 38 lines, one trailing newline.

===== BEGIN r863.txt =====
RULING [evidence-engine 12ao-R863] — 12ao-U36B accepted; U36 landed; INT-i12-10 closes at
  this item 0; the PI's words: "A and close session now"; the gate green and its 1142.38 s
  a clean member of the series; one row opened, INT-ao12-1; a note on row C10 and one on
  row A-1; R864(a) joins the standing rules, R677(f)'s section left as it is; the held
  files' backup is the dgx-infra lane's change; readings; the session closes after this
  closeout
STATUS: PI ruling, 2026-12-17 UTC, session 12ao, on architect recommendation, on the PI's
  words "A and close session now" and the 12ao-U36B final report (item 0
  7ef77d1d7e18a0c95f29bc52ae6ece9421453064; engine
  7bfb5c8a48b2a54613bc1315ffb096550e9e4895; evidence
  0a512665d8664042710712551f507bfbdf93b211). Transcribe at item 0 of the 12ao-CLOSE brief
  below, by transcribe_ruling.py, in the block after R862's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ao-U36B final report, quoted; wrapped lines joined): "U36 has landed: the
    cloud prompt is now built from the codebook beside the database, the file the run's
    manifest, prompt hash and pin are taken over, and the two read paths refuse a database
    whose codebook belongs to no review or another review."; "Both repositories are pushed
    and level, and the database fingerprint was IDENTICAL before and after every push. The
    gate passed with E3's counts, wall 1142.38 s, inside 960–1172 s. Nothing was held at
    the clock."; "One departure first: I did not read the form brief's Section 2 before
    step 0, as FORM requires. I read it whole after step 0 and before item 0."; "I started
    at 23:43:15 UTC on 2026-12-16, a Wednesday, outside the window; the next window opens
    Thursday at 09:00. This was after the earlier stop at 08:46:58, on your word to go
    ahead."; "No. The user-tier snapshot job copies a fixed, named list of sources, none of
    which is ~/scratch, so ~/scratch is not in that backup:"; "Where the copy goes: another
    directory on this host's own disk. A separate upload job sends those snapshots
    off-box; I did not read that job."; "r862.txt:
    8eb50a45be57dc7c569a8c4e0c704fe847dec21cc838c6570f7e9823dad0812a, 17,163 B, 213 lines,
    one trailing newline, equal to the architect's hash."; "The brief file:
    030964efe6bd1dc21184cd158ebffffb00960f1206df2bd99a2db4b0b7b16dd9, 65,976 B, 846 lines.";
    "The plan is now 33f134a5a05b9e40170ac28ed31bb04c9fc9aef9401b28e690ade6a14badde1e,
    4,197,898 B, 26,020 lines."; "(m1): 21 entries in 8 functions. I3's figure is 0 test
    functions, against a bound of 8."; "B: +5 / −2, build_prompt's lines only. The
    constructor is untouched."; "_open_read_only_for_its_review(db_path, spec_path), which
    returns (spec, conn). It sits beside _open_read_only, which is unchanged."; "The id
    rule (2d_api_parity_*): 69 ids on the parent and 69 on the edited tree. None was added
    or removed; only the order changed. The parent collection was made after B's edit, but
    test_api_parity scans only scripts/, which was then unchanged."; "The pins are
    byte-identical to 12an_close/pin_tuples_close.json (aea19354…bf24f). The audit
    prompt_hash is unchanged at d972c46d…838d."; "There were no reds and no skips;
    test_cloud_extraction.py's tests ran."; "Wall: 1142.38 s, inside the band. Nothing was
    slower than the reference by more than 10 s."; "Model load: none; the Ollama journal
    for 00:05:58–00:25:02 has no entries."; "Hold: not needed. The snapshot named only
    surgical-cv's uvicorn service (pid 1261861)."; "Jobs of another lane: none. Both host
    snapshots name only that uvicorn service. The temp root after the gate holds
    pytest-222 (this gate), pytest-221 (the 2026-12-16 nightly) and pytest-220 (an earlier
    session)."; "0a51266 adds 33 new files (+15,101):"; "The read paths now load the spec
    before testing for the cloud tables."; "No line of docs/architecture/ or CLAUDE.md is
    made false by U36."; and, from its table of commits, the three ledger commits 5a21165,
    d7afb2b and eacea5a.
  READ (the architect's clone at origin main 0a512665d8664042710712551f507bfbdf93b211;
    quotations with wrapped lines joined): the three hashes in STATUS in a straight chain
    on 4523023; 12ao_open/r862.txt and 12ao_U36B/brief_12ao_U36B.md equal to the
    architect's copies by cmp; git show --stat 7bfb5c8, "6 files changed, 636
    insertions(+), 34 deletions(-)", its paths the two engine files, two inventory files
    and two test files; the diffs of the two engine files, whole: build_prompt's one call,
    "return build_extraction_prompt(parsed_text, self.spec, self._review_dir /
    CODEBOOK_FILENAME)", and _open_read_only_for_its_review, which tests "if not
    Path(db_path).is_file():" first, loads the spec, prints the two lines the build brief
    gave, word for word, and compares "if declared != spec.review_id:"; the seven files the
    build brief's R3 forbade, at its hashes; row INT-i12-10 holding the note of the build
    brief's 1c word for word; 12ao_U36B/gate_u36b/gate_wall.txt, "wall: 1142.378439752 s";
    its gate.log, "3822 passed, 17 deselected, 1 xfailed, 2 warnings in 1139.83s", the two
    warnings those of the 12ao open's gate; its id_and_durations_compare.txt, "only-gate:
    34; only-ref: 0"; its two host snapshots, each naming one concurrent job, the uvicorn
    process the earlier gates name; its temp_root_after.txt, three entries, pytest-220,
    pytest-221 and pytest-222, the last two dated 2026-12-16 09:18 and 2026-12-17 00:25
    UTC; 12ao_U36B/hold_snapshot.txt, "the hold (R805(f)): not needed";
    12ao_U36B/b0_parent_acceptance.txt, "22 failed, 12 passed in 23.63s";
    12ao_U36B/2b_lists.txt, "0 entr(ies), 0 test id(s), 0 test function(s) — I3's bound is
    8 test functions"; tests/test_u36_cloud_prompt_codebook.py:87, a skip of the module
    when the tracked codebook or the spec is absent, the line
    tests/test_u35_cloud_opt_in.py:77 holds; 12an_close/nightly_20261216.txt, "3788 passed,
    17 deselected, 1 xfailed, 2 warnings in 1106.41s"; docs/plan/STANDING_RULES.md's
    R766(b), "a new section for an id the list gained, and a "Named by" line that only
    appends ids; any other changed line is a stop"; the id list's line 114, "D R674(b)  #
    amended by R675(b)"; plan :465, row A-1, whose last note records "that the census
    covers local model calls and restarts only (R625(a)(3)); no row."; git diff --stat
    7bfb5c8 HEAD on engine tests scripts analysis review_specs, empty; the plan's last
    line "The decision log in this file ends at R862."
  INFERRED: none that a clause below rests on.

R863(a) — The 12ao-U36B final report is accepted as printed. Item 0 7ef77d1 (Block 260 by the
  tool; r862.txt and the brief file equal to the architect's copies; the plan +225 / −1;
  the rules files untouched), ledger 5a21165. The engine commit 7bfb5c8, ledger d7afb2b.
  The evidence commit 0a51266, ledger eacea5a. U36 is landed at 7bfb5c8: a cloud arm's
  prompt is built from the codebook beside the database, the file its run's manifest,
  its prompt hash and its pin are taken over; --progress and --dry-run refuse, before
  the database is opened, one with no codebook of its review beside it. The names are
  accepted as CC chose them: _open_read_only_for_its_review, the spec's import moved
  into it, and run_arm's codebook import moved to module level. P1 has forty fix units
  by R853(c)'s count and forty have landed.
R863(b) — INT-i12-10 closes at this item 0, on 7bfb5c8, Class 1 (conditional) and its
  package unchanged, and is counted until P1 closes. Its acceptance test and the other
  fail-first cases of tests/test_u36_cloud_prompt_codebook.py, twenty-two ids, were red
  on the parent and are green in the gate; its pins, twelve ids, were green on both.
R863(c) — The gate is accepted as green on 7bfb5c8: 3,822 passed, 1 xfailed, 17 deselected,
  on 3,840 collected and 3,823 selected, no model load, launched as a unit, nineteen
  files. Its ids differ from the reference by the new file's thirty-four and by no
  other. Its wall time, 1142.38 s, is inside 960–1172 s (R860(b)) and enters the series
  as a standard gate with nothing beside it: no hold; one job in its hold snapshot and
  in both host snapshots, the uvicorn service the snapshots of the earlier clean gates
  also name; and in the temp root's listing after it no test run of another lane
  between its launch and its exit. It is the first gate on a tree with thirty-four more
  tests. The series on this host state is now eleven.
R863(d) — The row R862(b)(3) orders is opened at this item 0, in a table of its own:
  INT-ao12-1, Class 3, P7, for build_extraction_prompt's default with no path and its
  callers, its text carried in the brief below. The build's finding 5, that function's
  docstring saying an override must declare the same review where the path branch
  tests none, is part of the row's text and opens no other. R510 for session 12ao:
  rows in 1, rows out 0, no class move.
R863(e) — The two notes R862(e)(2) and (3) order are written at this item 0, their texts
  carried in the brief below: one on row C10, and one on row A-1, R528's row. No class
  and no package moves by either.
R863(f) — The amendment of R677(f) is stated by R864, the block after this one, whose one
  clause, R864(a), is the text the PI approved (R862(e)(1)). At this item 0 the id list
  gains the line "A R864(a)" after its last "A " line; one gloss is added for it, which
  begins by naming R677(f) as the clause it amends; and STANDING_RULES.md is
  regenerated, its changed lines classified as R766(b) orders. The line "A R677(f)"
  and R677(f)'s section stay as they are at this item 0: R766(b) allows no removed
  section, and whether that section leaves the file is put to the PI with the wrap.
  Where the two differ R864(a) governs: R677(f)'s figures, and its sentence that a
  confounded reading enters the mean, no longer hold. This closeout computes the band
  for the next session under R864(a), and the wrap ruling records it.
R863(g) — The ten held files are in no backup (the build's reading at 0k: the snapshot job
  copies a fixed list of sources, ~/scratch is not among them, and its copies stay on
  this host's disk until another job, not read, sends them on). On the PI's word, "A":
  the six directories of the held files are to be added to that job's list. That is a
  change to files of the dgx-infra lane, made by that lane or by the PI, not by this
  lane and not by this closeout. It is carried to that lane with the cross-lane items;
  until it is made, the held files are as exposed as they were.
R863(h) — Readings, no row beyond (d)'s. Finding 1, the form's Section 2 read after step 0
  and before item 0, is a departure of CC's with no effect, step 0 being read-only.
  Finding 2: the brief was pasted thirteen minutes before the day's window opened; CC
  stopped at step 0 with nothing written, as the brief orders, and ran it whole from
  23:43 UTC on the PI's word. Finding 3 is CC's, caught before anything was written.
  Finding 4: the constructor's comment, false before the build, is true since U36.
  Finding 6, the spec file loaded before the test of the cloud tables, is what the
  build brief ordered; through main the spec is loaded before either read path is
  entered.
  Findings 7 to 13 are readings. The id rule's parent collection, made after the edit
  of base.py, is accepted: the test it collects reads scripts/ only. The new test
  file's skip of its module when the tracked codebook or the spec is absent is the
  suite's practice; the gate ran its thirty-four ids, none skipped, and a skip would
  change the gate's counts.
R863(i) — From 7bfb5c8 the nightly runs on a new tree. The closeout writes that tree's
  expected file from the U36B gate, and every nightly on a tree equal to 7bfb5c8's is
  read against it; one that ran on that tree before the file exists is read against the
  gate's own counts and ids (R862(f)).
R863(j) — The count for session 12ao: one fix unit landed, U36; one Phase A read-out and one
  design ruling; two gates; one stop, at step 0 on the clock (R863(h)), with no resume
  file; no pause; one architect's error (R862(g)); one departure of CC's (finding 1);
  one standing rule stated (R864(a)); one row opened and one closed.
R863(k) — On the PI's words, session 12ao closes after this closeout: the brief below, then
  the wrap ruling, which records the band this closeout computes. Next: session 12ap,
  fresh. What it takes up after its open is the PI's to say; the architect recommends a
  read-only read-out of what P1's close requires, before anything is planned on it.
===== END r863.txt =====

===== BEGIN r864.txt =====
RULING [evidence-engine 12ao-R864] — R677(f) as amended: the band is cut from the last four
  standard gates that entered the series with nothing beside them; how a gate enters the
  series is stated once; the closeout computes the band and the wrap ruling records it;
  a standing rule
STATUS: PI ruling, 2026-12-17 UTC, session 12ao, on architect recommendation, on the PI's
  words "Agree with your recommendations", given on 2026-12-16 UTC to the text the
  architect put to him, with the second test's bound at a third of the gate's wall time
  (R862(e)(1)). The one clause below is that text and no other. It amends R677(f) and
  is a standing rule from the item 0 that transcribes it (R863(f)). Transcribe at item
  0 of the 12ao-CLOSE brief below, by transcribe_ruling.py, in the block after R863's.

ASSUMPTIONS IN THIS RULING:
  READ (12ao_open/r862.txt, sha256
    8eb50a45be57dc7c569a8c4e0c704fe847dec21cc838c6570f7e9823dad0812a): the text between
    its lines "----- BEGIN approved text -----" and "----- END approved text -----",
    which the clause below equals word for word, its line breaks apart.
  INFERRED: none that the clause rests on.

R864(a) — The band is cut from the last four standard gates on this host state that entered the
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
===== END r864.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ao-CLOSE] — Close session 12ao: item 0 (R863 and R864 as the next
  two blocks; INT-i12-10 CLOSED; the dated units line; row INT-ao12-1 opened in a table
  of its own; one dated note on row C10 and one on row A-1; "A R864(a)" on the
  standing-rules list, one gloss, the rules file regenerated; this brief committed as
  pasted), then the closeout commit (the closure paragraph, the "Expected values at
  session-12ap open" block, 12ao_close/'s measurements, every job run since the
  2026-12-16 nightly, the band computed under R864(a), a new recount script and its
  recount, R510, retention, a new expected-nightly file, the held files listed from
  disk, the lane line drafted and not applied). Docs only. No engine edit. No live
  write. No model call. No closeout gate.
PURPOSE: Leave the record in the state the next session opens on: every fact of 12ao in
  the plan's closeout block with its evidence file beside it, the expected values for
  12ap's open stated from the 12ao-U36B gate, the amended band rule in the rules file,
  and the band computed under it for the wrap ruling to record.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ao-U36B ran in. If this block as pasted does not end with the line
  STOP-12AO-CLOSE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (at item 0: Blocks 261 and 262, the rows
  of 1c, 1f and 1g, the dated line of 1d and the table of 1e; then the closeout block
  and the 12ap expected-values block); at item 0 only, the three rules files (one id
  line, one gloss, the regeneration); 12ao_open/r863.txt and r864.txt; a new directory
  12ao_close/ (the counterpart files, the new recount script and its JSON, the job
  reads if any); a new directory 12ao_CLOSE/ (brief_12ao_CLOSE.md, at item 0);
  ~/scratch/12ao-close/ (the lane line draft, the recount clone and scratch); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12ao for 12an
  and 12an for 12am (so: engine/, tests/, scripts/, analysis/, review_specs/, the
  codebook, docs/architecture/, CLAUDE.md, docs/inventory/ and the tools, no gate and
  no unit launched; 12an_close/, 12ao_open/'s existing files, 12ao_U36A/, 12ao_U36B/
  and every earlier directory under docs/session-reports/, read, never rewritten; the
  lane lines in the primers, drafted to scratch and applied only by the wrap ruling;
  review.db, mode=ro instruments only; ollama.service and the health job, read only;
  every entry under ~/scratch but ~/scratch/12ao-close/, read only — the held files,
  the lane_models_read.txt files and ~/scratch/12ao-u36b/scratch_backup_read.txt
  hashed where they lie and not opened, copied or quoted, every clone left as it is,
  no git command inside a clone this step did not make). The three rules files change
  at item 0 as 1h orders and at no other step, and in them R677(f)'s line and section
  not at all (R863(f)). No row is edited but INT-i12-10, C10 and A-1, and none is
  opened but INT-ao12-1. The snapshot job, its unit and its script are another lane's:
  not read again, not edited (R863(g)).

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path.

FORM (R784(g)(iv)): 12an_CLOSE/brief_12an_CLOSE.md (sha256
  399e86b0b738e94b09bfc2acd613a4bd962e3ca3ff9deab8a45af2128d450ada, 651 lines), Section
  2, is this brief's form, with the forms it names in turn, and the 12an closeout it
  produced (item 0 2fa8c13bc26a6c832ba5a99cd53145d720e0f646; closeout
  12f94372bbcda8f3700ff67397c455c28831961a: the closure at plan :6820 and the "Expected
  values at session-12ao open" block at :6963; 12an_close/'s closeout files) as the
  worked example. Read the form's Section 2 whole before anything is composed, and
  the Section 2s of the two files it names as its own form,
  12am_CLOSE/brief_12am_CLOSE.md and 12am_CLOSE/brief_12am_CLOSE_R1.md. A form further
  back is read where a step's text is needed from it. Say, before step 0 and not
  after the work, which of these were read whole (R835(d), R860(d), R863(h)). Session
  12an landed one unit, closed one row, opened none and stated no standing rule. This
  one landed one unit and closes one row, and it also opens one row, writes two dated
  notes and states one standing rule, for which the form has no step: those parts
  follow a second model, the 12ak-U31B item 0
  (807fe9df0d0c96ffd5e92455698ec0a855d96657), which entered a standing rule with its
  gloss and the regeneration, opened a row in a table of its own and wrote a dated
  note on a row; its brief is 12ak_U31B/brief_12ak_U31B.md, steps 1c, 1d, 1e and 1h.
  This brief states only what differs. Each step below is the form's step of the same
  number with the 12ao source listed here in place of its 12an source; where the form
  and this brief differ, this one governs; where a form names a source that 12ao has
  no counterpart of, the step is reported as not done, with its reason. The deltas:
  D1. Item 0 carries two blocks, both written from Section 1. Its models: the form's
      item 0, 2fa8c13, for more than one block in a commit, an acceptance ruling with
      a row closed and a dated units line; 807fe9d for the standing rule, the row
      opened and a dated note.
  D2. The units figures: forty fix units by R853(c)'s count, forty landed.
  D3. A check made from an earlier one by replacement is read whole before its dry
      run: its diff against its model printed whole, and every literal in it that
      names a ruling, a block, a row, a commit, a hash, a path or a count listed
      beside its 12ao source in this brief (task-only, restated from R852(c)).
  D4. The session had one stop, at the build's step 0 on the clock, with nothing
      written and no resume file (R863(h), (j)). No resume file exists or is written.
  D5. The U36B gate's ids are the reference's and thirty-four more, none gone
      (R863(c)): the comparison with 12an_close/collected_ids_12an_close.txt is a
      match on the shared ids, EXPECTED only-gate 34, only-ref 0.
  D6. The band is computed by this closeout under R864(a) and recorded by the wrap
      ruling (R863(f)); the form's "to be set by the wrap ruling" reads "computed
      under R864(a); the wrap ruling records it" wherever it stands.
  D7. The rules files change at item 0. The form's lines that they did not change, and
      that no regeneration was run, read for 12ao as what 1h did.

TIMING: the PI's message carrying his words is stamped Wednesday 2026-12-16 17:13
  America/Los_Angeles (UTC−08:00), which is 01:13 UTC on Thursday 2026-12-17; this
  brief was written after it, and that time is the stamp, not a reading of the box's
  clock (R838(c)). Valid outside the day's window (R812(a)); every opening is read
  from date -u. The clock is read before each commit. If it reaches 15 minutes before
  an opening before a commit, hold with the work on disk uncommitted and resume in
  this brief after 10:35 UTC; say so. A hold changes what 2b reads: that day's jobs
  will then have run. If the clock at step 0 is inside a window or within 15 minutes
  before one opens, STOP at once and write nothing. Each block's transcribed date,
  the notes' dates, the table's date and the units line's date are the item-0
  commit's UTC date; the blocks' made dates are the rulings' own.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12ao-U36B final report, as R863 quotes it): HEAD
    0a512665d8664042710712551f507bfbdf93b211, parent
    7bfb5c8a48b2a54613bc1315ffb096550e9e4895, clean, level; claude-config at the ledger
    commit eacea5a (the evidence row; the engine row d7afb2b) or an accepted descendant
    (R663(b) as R834(b) reads it); the gate 12ao_U36B/gate_u36b/, 3,822 / 1 / 17 on
    3,840 / 3,823, launched as a unit, no hold, nineteen files, none held out.
  READ (the architect's clone at 0a51266, made after the PI's message stamp of TIMING;
    re-read on the box):
    R1. The plan: sha256
        33f134a5a05b9e40170ac28ed31bb04c9fc9aef9401b28e690ade6a14badde1e, 4197898 bytes,
        26020 lines; last line "The decision log in this file ends at R862."; last block
        260 (its header at :25798); no "**Block 261.**"; 217 lines begin "The decision
        log in this file ends at R". "Expected values at session-12ao open" starts at
        plan line 6963 and "## Decision log" is at 7003.
    R2. Rules files at HEAD: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b (its
        Selection line "Tier A 92, Tier B 8, 100 of 1890 clauses in the log"); the id
        list dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619 (its
        last "A " line "A R834(b)", at :98; "A R677(f)" at :20); the glosses
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e (48 entries);
        12aa_SETUP/rules_glosses.json
        2a4e785c7edb0eb9552a9a1c753dae396592ace990171f1a2c4e5f07153e9dfe (57 entries);
        tools/extract_rules.py
        fc95e62a246a4571295a99180f61b93dd10fc11a528f98d4320dcb8bb82bd7f2. None changed
        in 12ao before this item 0: git diff --stat 12f9437 HEAD on the three files,
        on docs/session-reports/tools and on CLAUDE.md is empty. The record's most
        recent regeneration is 807fe9d's. On a clone at that commit the architect ran
        extract_rules.py with --plan, --ids, --glosses 12aa_SETUP/rules_glosses.json,
        --glosses docs/plan/standing_rules_glosses.json, --adopted R754 and --out, and
        the output was byte-equal to that commit's STANDING_RULES.md. On a clone at
        0a51266, with Section 1's two files appended as Blocks 261 and 262 by the
        tool, "A R864(a)" added after "A R834(b)" and a one-line gloss for it, the
        same command wrote "101 clauses of 2072"; the Selection line read "Tier A 93,
        Tier B 8, 101 of 2072 clauses in the log"; git diff --numstat on
        STANDING_RULES.md read 54 and 23; twenty "Named by" lines changed, each by
        ids appended (R514, R654(d), R663(b), R677(f), R683(c), R704(e), R705(d),
        R725(b), R736(c), R738(d), R742(b), R747(b), R749(b), R763(c), R766(b),
        R784(g), R805(f), R834(b), R71, R510); one section was new, R864(a)'s, placed
        after R834(b)'s; no section was lost. The tool refuses a ruling that has no
        clause "(a)" (12q_close/render_cell.py), which is why R864 has one.
    R3. The session's commits, git log 12f9437..HEAD, seven: b50ec7c, b6c76ba, deb68e3,
        4523023, 7ef77d1, 7bfb5c8, 0a51266. One is an engine commit, 7bfb5c8 (U36). The
        session opened on 12f94372bbcda8f3700ff67397c455c28831961a, the 12an closeout,
        whose engine tree is 43c0fa3's. On engine tests scripts analysis review_specs,
        git diff --stat from 12f9437, and from 43c0fa3, reads "4 files changed, 615
        insertions(+), 13 deletions(-)"; from 977c499, "35 files changed, 4992
        insertions(+), 748 deletions(-)"; from f4a5586, "111 files changed, 11555
        insertions(+), 1047 deletions(-)"; from 7bfb5c8 it is empty.
    R4. The session's rulings: 12an_close/r860.txt (made at the 12an wrap, transcribed
        at 12ao-OPEN); 12ao_open/r861.txt and r862.txt on disk; R863 and R864 in
        Section 1. One states a standing rule, R864.
    R5. Six-cell "| INT-" rows in the plan: 217 (217 at 12f9437). Row INT-i12-10 is plan
        line 539, six cells, its class cell beginning "1 (conditional" and its package
        cell "P1", its last note labelled "*Note 2026-12-16 (12ao-U36B item 0,
        R862(c)):*" (:1380 is not the target). Row C10 is plan line 238, the row whose
        cells hold its text and its notes (:1189, a two-cell row, is not the target).
        Row A-1 is plan line 465, whose last note ends "(R625(a)(3)); no row." (:1342
        is not the target). The last table of section L is "L (12ak additions, R839)",
        its head paragraph at :1002 and its one row, INT-ak12-2, at :1006, followed by
        an empty line and "### Not engine defects — plan v50 wording" at :1008. The
        last dated units line, at :952, begins "*Dated 2026-12-15 (12an-CLOSE item 0,
        R859(b)):*" and holds "P1's fix units 40, done 39". The model's closing note,
        on INT-j12-33 (plan :667), begins "*Note 2026-12-15 (12an-CLOSE item 0,
        R859(b)):* **CLOSED** on U35 (`43c0fa356f40d366baade26046c59b03f70b52ed`), by
        R514:".
    R6. 12an_close/recount_12an_close.py (sha256
        5c70a312ec7109cdab56947298be37c067b693296c1b8e00a51b4eff6c67d15b) takes fourteen
        plans, named in its docstring, and reproduces 12an_close/recount_12an_close.json
        (sha256 1eb9f15fb57544ac57c8c30178bcdfae0b33f2d827264e2d035166e89ed3428d: 291
        rows, 95 / 59 / 137). It asserts that section L holds no table of a later
        session (:48) and that the last dated units line reads 40 / 39, so it fails on
        the plan after this item 0, by design. 12ak_close/recount_12ak_close.py is the
        record's model for a script that takes in a table opened in its session (its
        TABLES, :37).
    R7. gate_wall.txt reads "wall: 1114.816801275 s" in 12ao_open/gate_12ao_open/ and
        "wall: 1142.378439752 s" in 12ao_U36B/gate_u36b/, which also holds
        collected_ids.txt (3,823 ids, sha256
        384eaf8f14fb83c475310cc7f9ef3842bfeb7dd921d7b487fe01569c2383bb8d) and
        durations_12ao_u36b.txt; its gate.log reads "3822 passed, 17 deselected, 1
        xfailed, 2 warnings in 1139.83s". The nine earlier gates of this host state
        are named in 12an_close/band_computation.txt, each with how its ruling entered
        it: 1134.03, 1144.81, 999.15, 1000.13, 1025.09, 1053.46, 1211.44, 1069.78 and
        1114.38.
    R8. 12an_close/ now holds 33 files. It holds lane_line_12an_r860.txt (the lane
        line's form, as applied), host_state_close.txt, expected_nightly_20261215.md
        (the expected file's form), retention_close.txt (the retention file's form),
        held_files_close.txt (the held list's form), band_computation.txt and
        r510_12an.txt. No 12ao_close/ and no 12ao_CLOSE/ exists; 12ao_open/ holds
        r861.txt and r862.txt and no r863.txt or r864.txt.
    R9. The held files: the ten rows of 12an_close/held_files_close.txt. No file was
        held out in 12ao (the reports). Beside the list, not held files: the four
        lane_models_read.txt files that file's last rows give, one under
        ~/scratch/12ao-open/ if the open wrote it, and
        ~/scratch/12ao-u36b/scratch_backup_read.txt (the build's report gives 26,686 B,
        553 lines).
    R10. What changed on the host in the session, by the reports: no reboot and no
        change of the four band values; the kernel's NV_ERR_NO_MEMORY lines this boot
        still three; claude-config's repository now ignores skills/.trash/ (R862(a)).
    R11. Block headers that are the models for item 0's metadata: Block 257 (plan
        :25414), an acceptance ruling at a closeout, reads "in its own commit with
        Blocks 254 to 256, the INT-j12-33 closing note, the dated units line and the
        brief file it orders" and names its report by the PI's words and the final
        report with its three hashes; Block 232 (plan :22778) names, among what its
        commit carries, ""A R834(b)" on the standing-rules list, the file
        regenerated"; Block 231 (plan :22651) names a PI's-word clause with its
        ruling, "on the PI's words "Wrap after this evidence commit" (R832(b))". The
        architect's dry run of both blocks by the tool, on a clone at 0a51266: +169
        for Block 261 and +49 for Block 262, each header one sentence, 219 "ends at"
        lines after them.
  INFERRED — BLOCKING (verify before anything downstream; false = STOP):
    I1. The engine tree is unchanged since 7bfb5c8.
    I2. transcribe_ruling.py --append only appends.
    I3. The regeneration command of R2, run at HEAD before any edit into a scratch
        file, writes a file equal to HEAD's STANDING_RULES.md but for "Named by" lines
        that only gain ids and the header's Plan blob and Selection lines. Another
        kind of difference = STOP before item 0's first edit.
  INFERRED — expectation (report a mismatch, continue with the measured value):
    E1. The new recount reads 292 rows (95 / 59 / 138, 0 unclassed), the one row more
        in P7; R510 for 12ao is in 1 (INT-ao12-1), out 0, the six-cell INT- rows 217
        at 12f9437 and 218 at the item-0 commit. The dated lines' figures after 1d:
        fix units 40, done 40.
    E2. The band under R864(a), from the last four standard gates of this host state
        that entered the series with nothing beside them, each read from its
        gate_wall.txt — 1069.78 (R854(b)), 1114.38 (R859(c)), 1114.82 (R861(b)) and
        1142.38 (R863(c)) — has a mean of 1110.341 s and, rounded inward, is
        1000–1221 s. The reading beside it, from the last four standard gates of
        every kind, is cut from the same four and is the same figure.
    E3. The diff stats as R3 gives them.
    E4. Retention 23 MATCH / 0 MISMATCH by file sha256, none opened, no new entry.
    E5. The fingerprint IDENTICAL; dbchecks_close.txt, pin_tuples_close.json and the
        codebook and spec hashes byte-identical to 12an_close/'s.
    E6. Read before 07:00 UTC on 2026-12-17, no job has run since the 2026-12-16
        nightly the build read. Read after 10:35 UTC that day, the 2026-12-17 pair
        has: a light check, and a nightly on 7bfb5c8's tree at the U36B gate's counts
        and ids.
    E7. The host's four band values equal 12an_close/host_state_close.txt's, found by
        their words; the boot id, the service start and MainPID are that file's; the
        NV_ERR_NO_MEMORY count this boot is three.
    E8. Ten held files are found where 12an_close/held_files_close.txt names them, at
        its values, and no other.
    E9. Item 0's numstat: the plan +229 / −3 (the two blocks 218; three rows replaced;
        the dated line and its empty line; the table's six lines, as the model's
        table lies); STANDING_RULES.md +54 / −23; the id list +1 / −0; the glosses
        file +2 / −1. After it the Selection line is R2's second, and six-cell INT-
        rows are 218.

CONTRACT (the form's steps, with these 12ao terms; evidence under ~/scratch/12ao-close/):

  STEP 0 — Pre-check, as the form's: HEAD and parent proved by git cat-file -e
    <hash>^{commit}; clean; fetch; 0 0; one worktree. R1, R2's hashes, R5, R8.
    claude-config: the MEASURED commit or an accepted descendant, level, every commit
    past eacea5a classed; the five lane lines one run by content (R834(b)), the
    position a reading; a pending foreign row carried and named; git status
    --porcelain printed whole, "clean" meaning clean but for other lanes' pending
    ledger rows (R862(a)); any other untracked, modified or staged path = STOP. I1. I3,
    its output kept as rules_regen_at_head.txt with the classification of every
    differing line. No gate-* unit loaded. Fingerprint --compare IDENTICAL. Mismatch =
    STOP. Every ledger commit of this closeout prints git diff --cached --name-only
    first, EXPECTED PROJECT_LEDGER.md and no other path; no git add of a directory or
    of "." is run in claude-config.

  STEP 1 — Item 0 (the models of D1 quoted before composing; the check written for this
    brief, R794(i), read as D3 orders if made by replacement; every place found from
    HEAD's lines and the staged diff's hunks, no line number written as a literal,
    R742(b)).
    1a. Two files into 12ao_open/, each one write from Section 1, each hashed straight
        after (R738(b), R739(b)) with its bytes and lines against Section 1's value:
        r863.txt and r864.txt. A mismatch on either = STOP before 1b.
    1b. ~/scratch/12ao-close/block261.json and block262.json in the models' key set.
        Both: transcribed = the commit's UTC date (R775(a)); item "item 0 of the
        12ao-CLOSE brief"; made_by PI; made_date 2026-12-17; session 12ao; sentence
        form model, followed "12ao-CLOSE brief"; report as the ruling's own STATUS
        names it, whole, the full hashes in backticks, and report_short the same with
        short hashes. R863 (Block 261): prev_ends R862; in Block 257's form. R864
        (Block 262): prev_ends R863; its report and report_short both "the PI's words
        "Agree with your recommendations", given on 2026-12-16 UTC to the text the
        architect put to him (R862(e)(1))", a PI's-word clause with its ruling as
        Block 231 writes one, and no report hash.
        Each "beside" composed by CC in the models' words for what this commit
        carries: the other block, the INT-i12-10 closing note, the dated units line,
        the row opened, the two dated notes, "A R864(a)" on the standing-rules list
        with the file regenerated (Block 232's words), and the brief file. Quote the
        composed values. Render both to stdout and compare each header's element
        order with its model's. If the tool refuses, or a header does not read as one
        sentence, STOP before the first --append and report the render. Otherwise
        --append in order, 261 then 262. A refusal at the second = STOP, nothing
        committed, the plan left as it then stands and reported.
    1c. INT-i12-10 closed (R863(b)) on its six-cell row of R5, in the model's CLOSED
        form on 7bfb5c8a48b2a54613bc1315ffb096550e9e4895, labelled in the record's
        form with this item 0 and R863(b) named (R735(c)); class and package
        unchanged; its notes kept; what was delivered, between the markers:
        ----- BEGIN delivered, INT-i12-10 -----
        a cloud arm's prompt is built from the codebook beside the database, the file the constructor loads the class's codebook from and the one the run's manifest, its cloud stage's prompt hash and the arm's pin are taken over: `build_prompt` passes `build_extraction_prompt` that path (R862(b)(1)). Nothing compares the two files and nothing new refuses at run time; the entry's acceptance test is the guard (R862(b)(2)). `--progress` and `--dry-run` open through `_open_read_only_for_its_review`, which, after U35's test that the path is a file and before the database is opened, refuses a database with no codebook beside it and one whose codebook declares a review other than the spec's, each with one line on stderr and exit status 2; any other error the codebook's loader raises is not caught (R862(b)(4)). A database another review's run wrote to, with this review's spec and codebook beside it, is R235's layout and is not refused. The entry's acceptance test, `test_cloud_prompt_is_built_from_the_codebook_the_manifest_hashed`, and the other fail-first cases of `tests/test_u36_cloud_prompt_codebook.py` were red on the parent and are green in the gate; its pins were green on both (`12ao_U36B/b0_parent_acceptance.txt`, `12ao_U36B/gate_u36b/`). Not taken: a prompt rendered from the constructor's object, a refusal when the two files differ, a run-time check of the sent prompt against the stage row (R862(d)); and `build_extraction_prompt`'s default with no path, with its callers under `analysis/eval/`, which is row INT-ao12-1's (R862(b)(3), R863(d)).
        ----- END delivered, INT-i12-10 -----
    1d. The dated units line, directly after the last one (the line of R5 at :952,
        found by its first words among the lines that begin "*Dated ", never by a line
        number), with one empty line between, as the form's item 0 placed its own. It
        begins with the text between the markers, <DATE> the item-0 commit's UTC
        date, and ends with the rows sentence in the form of the 12an closeout's
        line, its row counts and its rows in and out computed from the plan after 1c
        and 1e by the method that line used, not from this brief:
        ----- BEGIN units line, first part -----
        *Dated <DATE> (12ao-CLOSE item 0, R863(b)):* U36 landed at `7bfb5c8`; INT-i12-10 (Class 1, conditional, P1) CLOSED on it and counted until P1 closes. P1's fix units 40, done 40 (by R853(c)'s count, every unit number but U13: all forty are landed, U01–U12 and U14–U41).
        ----- END units line, first part -----
        EXPECTED: R6's script's pattern, run over the plan, gives ('40', '40') as its
        last match; every line that begins "*Dated " at HEAD is present unchanged.
    1e. Row INT-ao12-1 (R862(b)(3), R863(d)), in a table of its own, "L (12ao
        additions, R863)", placed directly after the last row of "L (12ak additions,
        R839)" (R5) and before the heading that follows it, in that table's form: a
        head paragraph composed by CC in the model's words, saying it was opened at
        this item 0 under R509, R862(b)(3) and R863(d), holds one row from
        12ao_U36A/12ao_U36A.md (4523023) and the 12ao-U36B report's finding 5, and
        sits in its own table so that earlier recounts' bounds are unchanged; the
        model's two header lines; then the row, one line, its text between the
        markers:
        ----- BEGIN row INT-ao12-1 -----
        | INT-ao12-1 | `build_extraction_prompt` given no codebook path builds its prompt from `data/<review_id>/`'s codebook (`load_codebook_for(spec.review_id)`), whatever database its caller works on. Since U36 no caller under `engine/` or `scripts/` passes no path; five under `analysis/eval/` do (`run_capture01.py:100`, `run_local_ab.py:111`, `run_local_abc.py:122`, `run_qualgap01.py:144`, `smoke_regression01.py:64`), and four test lines (`tests/test_codebook_prompt.py:30`; `tests/test_extractor.py:67`, `:74`, `:81`). Its docstring says of the path "an override must declare the same review", which the path branch does not test: `load_codebook` makes no identity check (`engine/agents/extractor.py:141–147`; `engine/core/codebook.py:416`). | 3 | P7 | R862(b)(3); R863(d) | `12ao_U36A/12ao_U36A.md` (`4523023`): §7.3 and the census, `12ao_U36A/census_u36a.txt`; `12ao_U36B/2a_lines.txt` (`0a51266`), the line marked reported. R862(b)(3): "One row is opened for that default and those callers, Class 3, P7, at the 12ao closeout's item 0, its text carried in that brief." |
        ----- END row INT-ao12-1 -----
    1f. Row C10 (R862(e)(2), R863(e)): one dated note at the end of the row of R5 (plan
        :238), in the record's note form, labelled with this item 0 and R862(e)(2)
        named (R735(c)), its text between the markers:
        ----- BEGIN note on C10 -----
        U35 (`43c0fa3`) changed what this row and its notes describe; no new row is opened (the PI's word, R862(e)(2)). `init_cloud_tables` is no longer called by the cloud extractor's constructor: its one call under `engine/` and `scripts/` is migration 014's (`engine/migrations/014_cloud_tables.py:44`), so its rebuild branch is reached through that migration only and no longer "from read-only entry points"; the cloud script's `--progress` and `--dry-run` open the database read-only and run no DDL, a path that does not exist creates no file, and `run_arm` refuses before an extractor exists (adjacent item 14's three points, delivered with INT-j12-33). What remains: the constructor refuses a database that lacks either cloud table and does not judge the shape of a table that is there, so a database whose cloud tables are in an older shape fails, inside a recorded run of an enabled arm, at the first store after one provider call, as a run fault (R858(e)). Part of what this row's fix must hold, decided with 023: a constructor that also refuses a cloud table lacking a column the schema text declares, with what would bring such a database to the current shape. Class and package unchanged.
        ----- END note on C10 -----
    1g. Row A-1 (R862(e)(3), R863(e)): one dated note at the end of the row of R5 (plan
        :465), in the same form, labelled with this item 0 and R862(e)(3) named, its
        text between the markers:
        ----- BEGIN note on A-1 -----
        R528's "every model-calling entry point" is read as an entry point that can reach a local model call or an Ollama restart, the scope CLAUDE.md states for the lock and R625(a)(3) gave its census ("Cloud-only entry points are outside it"). `scripts/run_cloud_extraction.py` takes no experiment lock and reaches neither (`12an_U35A/12an_U35A.md`, Q6): none is owed, and no row is opened (the PI's word, R862(e)(3)). Nor does that script, or any engine code on its path, read a clock against the day's window (R812(a)), which is a rule for sessions and briefs on this host (the same Q6): no row. Class and package unchanged.
        ----- END note on A-1 -----
    1h. The standing rule (R863(f), R864(a)), as the second model's 1c did its own:
        append "A R864(a)" to the id list in its Tier A form, after R2's last "A "
        line; add one gloss for "R864(a)" to docs/plan/standing_rules_glosses.json,
        composed by CC in that file's form from the clause's own words, one sentence
        that begins "R677(f) as amended:", quoted in the report; regenerate
        STANDING_RULES.md by R2's command, after 1b to 1g. The line "A R677(f)", every
        "D " line and every other line of the list are not changed. The header's
        counts before and after and the diff's numstat are measured and reported
        (E9).
    1i. The brief file (R784(g)(v)): 12ao_CLOSE/brief_12ao_CLOSE.md from this whole
        pasted block, "CLAUDE CODE" through the STOP-12AO-CLOSE line, one trailing
        newline, written once; sha256, bytes and lines straight after the write,
        reported.
    1j. The item-0 check, the form's with the second model's parts: --check-plan
        byte-identical for Blocks 261 and 262; the last line "…ends at R864." once;
        the plan's "−" lines three, one per row changed (INT-i12-10's, C10's,
        A-1's), each computed and matched to its row and to nothing else, each new
        row equal to its old one with one note appended; the plan equal to HEAD's
        with those three rows replaced, the dated line and its empty line added,
        1e's table inserted and the two blocks appended, nothing else (computed);
        every earlier "ends at" line kept (R1's count before, 217, and 219 after);
        six-cell INT- rows 217 before and 218 after, the one more INT-ao12-1; the two
        ruling files equal to 1a's; R864(a)'s clause in r864.txt equal, whitespace
        apart, to the text between the approved-text markers of 12ao_open/r862.txt;
        the id list equal to HEAD's plus the one line and nothing else; the glosses
        file equal to HEAD's plus the one key and nothing else, read as JSON;
        STANDING_RULES.md holding a section for R864(a) whose clause text is found
        in r864.txt (by content, R777(b)) and a section for R677(f) byte-equal to
        HEAD's but for its "Named by" line; every changed line of STANDING_RULES.md
        classified by R766(b)'s three kinds, the classification written by the check
        into its evidence file, any other changed line = STOP; the staged set exactly
        seven paths: the plan, the three rules files, 12ao_open/r863.txt,
        12ao_open/r864.txt and 12ao_CLOSE/brief_12ao_CLOSE.md. Both the dry run's and
        the chain's output are kept, and the check's text is quoted in the report.
    1k. <check> && <commit>, one line; then fingerprint, push, level and the ledger row
        as the form's; the ledger message built from the diff, its subject naming this
        lane's row (R845(e)).

  STEP 2 — The closeout commit, every element in the form's order, each with its file
    under 12ao_close/ in 12an_close/'s counterpart name; a name with no 12ao source is
    listed as not written, with the reason.
    2a. Measurements as the form's 2a, dated names carrying the read's UTC date.
        Differences: the diff files are diff_engine_since_12f9437.txt (the session's
        own; equal to the diff from 43c0fa3), diff_since_977c499.txt and
        diff_since_f4a5586.txt (E3); no tools diff file, the tools being unchanged
        (R2); collected_ids_12ao_close.txt is a copy of
        12ao_U36B/gate_u36b/collected_ids.txt and durations_12ao_u36b.txt a copy of
        that gate's durations file, each cmp equal to its source, the ids also set
        against 12an_close/collected_ids_12an_close.txt with the only-ref and
        only-gate ids listed, read from the comparison (D5); dbchecks, pins and the
        codebook and spec hashes compared with 12an_close/'s (E5); the host state
        with E7 and the form's readings, the NV_ERR_NO_MEMORY lines each with its
        time. retention_close.txt in 12an_close/retention_close.txt's form, the open
        check's retention reader's rule applied to it by a helper before it is
        staged: EXPECTED twenty-three lines, three tokens each, and no other; another
        count = STOP before the closeout commit. held_files_close.txt in
        12an_close/'s form: every file of R9 found where it lies, and any other file
        under ~/scratch/12a[j-o]-*/ that a ruling or a report names as held out, each
        with its path, sha256, bytes and lines, by sha256sum and wc; nothing of a
        file's content; the count computed from the list (E8); the rows beside the
        list as R9 names them, scratch_backup_read.txt among them under R862(e)(4);
        and one line saying that none of these is in a backup and whose change that
        is (R863(g)).
    2b. The jobs (E6, R863(i)): every health job and nightly run after the 2026-12-16
        nightly and before this read, read as the 12ao open's step 1 read one, their
        files into 12ao_close/ in the record's names for a date. A nightly is read
        against the gate of the engine tree it ran on, its HEAD found by the reflog
        method: on 7bfb5c8's tree, 12ao_U36B/gate_u36b/ (its counts and its collected
        ids, 0 / 0); on 43c0fa3's tree, 12an_close/expected_nightly_20261215.md. The
        jobs paragraph says that 12an_close/expected_nightly_20261215.md no longer
        governs a nightly from 7bfb5c8 on, and which file does (2e). A nightly that
        does not match its tree's gate = STOP before the closeout commit, both values
        reported. If none has run, the paragraph says so with the read's time. An
        NVRM read of a UTC date for which a committed file exists is compared with it
        and written only if its lines after the header differ, as the build's 0j
        did.
    2c. The recount (E1): a row was opened in 12ao, so a new recount script is
        written, 12ao_close/recount_12ao_close.py: its chain in
        recount_12an_close.py's form (the model quoted first; its baseline that
        script run on its fourteen plans, reproducing R6's JSON byte for byte; the
        plan at the 12an closeout, 12f9437, among its own arguments as the plan on
        which that script's expectation holds), and its delta in
        12ak_close/recount_12ak_close.py's form for a table opened in the session:
        every row of "L (12ao additions, R863)" enters with the class and package of
        its cells, and section L holds no table later than that one. Its own
        expectation: 292 rows, 95 / 59 / 138, 0 unclassed; the last dated units line
        40 / 40; INT-i12-10 CLOSED and counted. Run in a scratch clone made under
        ~/scratch/12ao-close/ and used for nothing else, on the plan at the item-0
        commit; its JSON committed beside it. r510_12ao.txt in r510_12an.txt's form,
        computed at 12f9437 and at the item-0 commit, naming the rows in and out. A
        row count other than 292, or R510 other than in 1 (INT-ao12-1) and out 0 =
        STOP before the closeout commit, both values reported.
    2d. band_computation.txt in 12an_close/band_computation.txt's form: the eleven
        gates this host state has, each with its evidence path, its gate_wall.txt
        value, how it was launched, the test count it ran as a reading, and how its
        ruling entered it — the nine as 12an's file has them; 1114.82 as R861(b)
        entered it and 1142.38 as R863(c) did, each with nothing beside it but the one
        service its snapshots name; where a gate's snapshot is a held file it is not
        quoted and the ruling's words stand in. Then the band under R864(a): the four
        inputs named with the clause of the ruling that entered each, mean, ×0.9,
        ×1.1, the inward rounding (E2). An input that no ruling entered as having
        nothing beside it is not used: STOP before the closeout commit and report it.
        Beside it, as readings: the figure from the last four standard gates of every
        kind, with its inputs; that 1142.38 s is the one gate on the tree that
        collects 3,840, with the count each gate of the mean selected; the nightlies'
        durations on this host state, each read from its committed file. Then the
        series: the old host state's, closed, as 12an's file lists it; this host
        state's eleven. "The band for 12ap, computed under R864(a); the wrap ruling
        records it; the band in force for 12ao was 960–1172 s (R860(b))".
    2e. A new expected-nightly file, 12ao_close/expected_nightly_<the read's UTC
        date>.md, in 12an_close/expected_nightly_20261215.md's form, from the U36B
        gate: it governs each nightly after this read on a tree equal to 7bfb5c8's
        (R749(b), R863(i)). Before it is staged, the open check's nightly reader's
        pattern and lookups are applied to it by a helper and the five values
        printed; a lookup that finds nothing = STOP before the closeout commit.
    2f. The lane line, ~/scratch/12ao-close/lane_line_12ao.txt, in
        12an_close/lane_line_12an_r860.txt's form: its five "−" lines are this lane's
        five lane lines in ~/claude-config/primer.md as they stand, found by content
        as one run (R834(b)) and taken from primer.md itself; its five "+" lines carry
        12ao's sources — HEAD the closeout commit (filled after 2h's commit, so the
        file is written last, is not in the commit, and is pasted whole in the
        report), the plan's sha256, bytes and lines, the decision log ending R864 (the
        wrap ruling at 12ap-OPEN's item 0), and the session's summary: one fix unit
        landed, U36 (a cloud arm's prompt is built from the codebook its run's
        manifest hashed, and the cloud script's read paths refuse a database with no
        codebook of its review beside it, 7bfb5c8); fix units 40, done 40; rows 292;
        one standing rule stated, R864(a), amending R677(f), the rules file at 101
        clauses; one stop, no pause, one architect's error and one departure of CC's
        by the rulings' count; two gates and the band for 12ap as 2d computed it,
        "computed under R864(a), recorded by the wrap ruling"; pins unchanged; no
        live write; the held files, ten, in no backup (R863(g)); the next steps —
        12ap-OPEN, then what the PI says (R863(k)). Each "+" line read whole after
        writing, every word separated from its neighbour and its code marks paired.
        The report numbers the file's "+" lines from the file itself (R848(a)). Not
        applied.
    2g. The closeout block and "Expected values at session-12ap open", placed after
        the 12ao expected-values block's last line and before the decision-log section
        (the position read and matched, R1), in the 12an block's element order with
        12ao's content:
        — the closure paragraph (opened on 12f9437; this CC session's id and times
          read from the record, with the build's stop at step 0 and the run that
          followed it as the record shows them; no interim session);
        — the briefs in order — 12ao-OPEN, 12ao-U36A, 12ao-U36B, this closeout — each
          with the ruling at its item 0 and its committed file's sha256 as the
          rulings record its match with the architect's copy;
        — the commits in order from git log 12f9437..HEAD with their ledger commits;
          the diff lists;
        — the rulings R860–R864 one line each (R860 made at the 12an wrap and
          transcribed at 12ao-OPEN; R863 and R864 transcribed at this item 0);
        — the unit: U36 landed at 7bfb5c8, with its Phase A read-out, its design
          ruling, its acceptance file and its gate; forty of forty fix units landed
          by R853(c)'s count;
        — the rows: INT-ao12-1 opened; INT-i12-10 closed; the dated notes on C10 and
          A-1; the rest open as the 12an closure left them;
        — standing rules: one stated, R864(a), which amends R677(f); R677(f)'s line
          and section left as they are and why (R863(f)); the regeneration's counts
          and its classified diff, from 1j's evidence file;
        — the stop (one, at the build's step 0 on the clock, R863(h)), the pauses
          (none), the architect's errors as the rulings count them (one: R862(g)) and
          CC's departure (one: R863(h));
        — the tools paragraph (no tools change; one regeneration of the
          standing-rules file, at item 0, by R2's command; the tools items carried as
          the 12an closure lists them; that transcribe_ruling.py refuses a ruling
          with no clause "(a)", a reading);
        — one paragraph for the open: R860 transcribed; the lane-line copy; the
          2026-12-15 pair read; the open check; the gate inside the band and how
          R861(b) enters it; the read of the Ollama service's environment names and
          R861(d)'s reading of the health log's line; the hold-out read with its
          negative control;
        — one for the host: no reboot and no change of the four band values in 12ao,
          as 2a reads them; the NV_ERR_NO_MEMORY lines; the model loads of other
          senders as the reports read them; claude-config's ignore line and what
          "clean" means there since (R862(a)); both provider key names set in the
          session's shell, as R855(f) reads it;
        — one for U36: the read-out's blocking answer in its own words; the PI's four
          decisions and R862(b)'s four parts; R862(c) and (d); the names R863(a)
          accepts; the thirty-four ids and their parent run; the gate and R863(c);
          what U36 does not fix, from R862(d), its brief's OUT OF SCOPE and row
          INT-ao12-1;
        — one for what is held and not published: held_files_close.txt's list and
          count, and why (R847(e), R851(d)); that none is in a backup, the build's
          reading in the report's words, and what R863(g) carries to the dgx-infra
          lane; what is owed between lanes, read from the 12an closure;
        — "Carried forward": what 12ap takes up after its open, the PI's to say, with
          the architect's recommendation (R863(k)); whether R677(f)'s section leaves
          the rules file, with the PI (R863(f)); the held files' six directories
          into the snapshot job's list, the dgx-infra lane's or the PI's (R863(g));
          CLAUDE.md's cloud bullets, the PI's (R859(d)); the two command lines of
          docs/architecture/pipeline.md for HK-ARCH; the items the 12an closure
          carried that 12ao did not touch, read from that closure and listed; the
          cross-lane readings for dgx-infra (the NV_ERR_NO_MEMORY lines, the shared
          temp root, the lane-model list);
        — the gates table (two: 12ao-OPEN, U36B, with the files each has in the
          record); the band paragraph; the jobs paragraph (2b, 2e); the recount
          paragraph; retention; ledger; counterpart files; the host; live; "Session
          12ao closed. Next: session 12ap, fresh.";
        — then the 12ap expected-values block in the 12ao block's form, with these
          differences: the references are collected_ids_12ao_close.txt and
          durations_12ao_u36b.txt; the gate's counts 3,822 / 1 / 17 on 3,840 / 3,823;
          the engine tree unchanged since 7bfb5c8; the band of 2d, with "computed
          under R864(a); the wrap ruling records it"; the nightlies per 2e's file,
          with whatever 2b read; the health jobs as readings in their two forms, the
          next Sunday named from the calendar on the box; Ollama's service start,
          MainPID, boot id and keep-alive and the host's four band values as readings
          from 2a, with the NV_ERR_NO_MEMORY count; "The decision log in this file
          ends at R864" and the wrap ruling at 12ap-OPEN's item 0; the rules files'
          three hashes as item 0 left them, with the Selection line's counts;
          standing rules stated in 12ao: R864(a); claude-config checked by the lane
          lines' content (R834(b)), with R862(a)'s reading of "clean" restated as a
          reading; the recount by 12ao_close/recount_12ao_close.py; the retention
          file in the form the open check reads; the pins file; the diff list of R3;
          this session's scratch directories, each named from ~/scratch's listing
          (the 12ao-* entries), the clones under them named and left as they are
          beside the earlier ones; the held files by held_files_close.txt, each hash
          written in full; that ~/logs is the host's shared log directory for a
          hold-out read (R842(d)), restated as a reading; 12ap's first items —
          12ap-OPEN, then what the PI says (R863(k)).
        Every figure from a file in 12ao_close/ or an evidence directory, named beside
        it; nothing from this brief's text where a file exists.
    2h. The closeout check and commit as the form's 2h, with these terms: the last
        "ends at" line "…ends at R864." once; the staged set exactly the plan and
        12ao_close/; the rules files as item 0 left them, 12an_close/ and every
        earlier directory unchanged; no file staged that holds a path under a home
        folder or worktree of another lane which no file tracked at HEAD holds as a
        fixed string, read with the negative control the build's step 3 ran — such a
        place being another lane's project directory, a worktree of it, or a scratch
        or data directory of its own, and ~/logs, the host's shared log directory,
        not being one (R842(d)); a file that holds one is held out and reported, and
        added to held_files_close.txt before that file is staged; the message in
        12f9437's form. Then 2f's lane line completed and pasted whole in the report.

ACCEPTANCE GATES: the form's G1–G3 with these terms — I1 and I3 held; item 0 one commit
  that passed 1j in one chain with the two ruling files at their hashes, Blocks 261 and
  262 by the tool, INT-i12-10 CLOSED, the dated line written, row INT-ao12-1 in its
  table, the two notes written, "A R864(a)" on the list, one gloss, the regeneration
  within R766(b)'s kinds and R677(f)'s section unchanged but for its "Named by" line;
  the closeout commit with every element of the 12an block present in order with its
  12ao source and the unit, rows and rule as 2g lists them, every counterpart file
  written or listed as not written with its reason, the new recount at E1's rows or
  stopped, the retention file passing the reader's rule at twenty-three or stopped,
  the new expected-nightly file passing its reader or stopped, every nightly found
  matched to its tree's gate or stopped, the band computed under R864(a) from gates
  their rulings entered as clean, the held files listed from disk, E2–E9 held or
  reported, the check passed in one chain; both commits pushed, level, fingerprint
  IDENTICAL, each with its ledger row; the lane line drafted, pasted and not applied.

OUT OF SCOPE: applying the lane line; /wrap; 12ap and P1's close; any row written or
  edited but INT-i12-10, C10, A-1 and the new INT-ao12-1; removing or editing R677(f)'s
  line or section, or any line of the rules files that 1h does not order; any edit to
  CLAUDE.md, docs/architecture/, a tool, a primer, or a file already in 12an_close/ or
  an earlier directory; adding anything to the snapshot job, or copying a held file
  anywhere (R863(g)); the publication of any held file; deleting, moving or cleaning
  anything under ~/scratch; any file of another lane; any model call or Ollama
  restart; a gate.

CONSTRAINTS (task-only): the form's, with ~/scratch/12ao-close/ as the one place a helper
  may write to or delete from (R658(c)). A count arrived at by eye is INFERRED; a
  computed value is reported with its command. A departure from a value this brief
  gives is reported before the check that uses it is run (R835(d)). D3 to D7, I3 and
  the reading rule of FORM are this closeout's only and expire with it.

FINAL REPORT FORMAT: the form's, with: first, one line per form file saying whether it
  was read whole; I3's classification; item 0 — the two blocks' metadata as composed
  with the models quoted, the two rendered headers, each ruling file's sha256, bytes
  and lines, the row as closed, the units line quoted whole from the plan with the two
  lines before it and the two after it, the table and row as written, the two notes as
  written, the gloss, the regeneration's header counts and classified diff, the brief
  file's sha256, bytes and lines, the check verbatim, each file's numstat and the
  plan's and the three rules files' new sha256, bytes and lines; then each of 2a to 2e
  with its figures and E1 to E9 each as held or not, the band with its four inputs and
  the reading beside it; the closeout commit's hash, parent and the plan's final
  sha256, bytes and lines; the lane line pasted whole with its "+" lines numbered from
  the file, and its sha256, bytes and lines; findings, numbered, each with its quoted
  line. Then STOP.

CONTRADICTION HANDLING: the form's. A step-0 mismatch, I1, I2 or I3 false, a 1a mismatch,
  a render the tool refuses or that does not read, a refused --append, a changed line
  of STANDING_RULES.md outside R766(b)'s kinds, or a check that fails or crashes
  (R763(c)) = STOP before the item-0 commit. A recount whose rows differ, R510 other
  than in 1 and out 0, a retention count other than twenty-three, a nightly that does
  not match its tree's gate, a band input no ruling entered as clean, or a reader's
  lookup that finds nothing = STOP before the closeout commit; item 0 stands. An
  expectation mismatch (E1's dated figures, E2–E9) is reported with the measured value
  and the run continues. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line, do not run /wrap, do not start
  12ap. Await the wrap ruling in this session.
  STOP-12AO-CLOSE

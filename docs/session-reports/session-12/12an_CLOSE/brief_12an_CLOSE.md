CLAUDE CODE

================================================================================
SECTION 1 — RULINGS TO TRANSCRIBE (R856, R857 and R858, carried in the build's three
resume files; R859, PI ruling 2026-12-15 UTC; none in the decision log)
================================================================================

The four are transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, in this order, as the next four blocks
of the decision log (Blocks 254 to 257).
R856, R857 and R858 are not repeated here: each file is written from the lines between
the two marker lines of its committed resume file, as step 1a of the brief states. The
architect's hashes of that content:
  r856.txt: sha256 77ed786619b078c8ef15e1dcb4bcafaefb31d3acade839efc386bf02e62fa06d,
            5487 bytes, 70 lines, one trailing newline.
  r857.txt: sha256 1cf0796ddf6dae44e3a8fb75b3190e34efc576bf802acbbc993fc96b7f9e7c83,
            6709 bytes, 85 lines, one trailing newline.
  r858.txt: sha256 9ce674f9e6283be3fdb66fcfefcf0ca5bd18b15d8a78a945a4e01f3eadfaaa5e,
            7866 bytes, 98 lines, one trailing newline.
For R859, the lines between the two marker lines below, exclusive of the markers, are
the byte content of r859.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r859.txt: sha256 bb1cddb9f01b2206047587d3f1ce32f7f7c084a0a5d5455ad70aadc208302f3b,
            7884 bytes, 100 lines, one trailing newline.

===== BEGIN r859.txt =====
RULING [evidence-engine 12an-R859] — 12an-U35B accepted; U35 landed; INT-j12-33 closes at
  this item 0; the PI's words: "close 12an now, and open 12ao for U36"; the gate green and
  its 1114.38 s a clean member of the series; two fakes changed with their tests accepted;
  the gate's counts; readings; no standing rule; the session closes after this closeout
STATUS: PI ruling, 2026-12-15 UTC, session 12an, on architect recommendation, on the PI's
  words "close 12an now, and open 12ao for U36" and the 12an-U35B final report (item 0
  7abb9208941d87e477dd6e5c9d7d1843166e6e86; engine
  43c0fa356f40d366baade26046c59b03f70b52ed; evidence
  5ba9e742e214e9ae95048b2b8b29c1ff5efbc354). Transcribe at item 0 of the 12an-CLOSE brief
  below, by transcribe_ruling.py, in the block after R858's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12an-U35B final report, quoted; wrapped lines joined): "Engine commit
    43c0fa3, gate green on it, evidence commit 5ba9e74."; "Engine commit:
    43c0fa356f40d366baade26046c59b03f70b52ed, parent
    7abb9208941d87e477dd6e5c9d7d1843166e6e86; 13 files, +1,129 / −155; its tree check
    passed in one chain with the commit, output equal to the dry run's."; "The six
    refusals: order equal, each raise statement byte-equal, HEAD's lines 527–580 byte-equal
    to the function's 504–557 (29c9897e… both sides), none left in open_run."; "Pins:
    pin_tuples_u35b.json byte-identical to 12am_close/pin_tuples_close.json (aea19354…).";
    "Selected runs, all green: new file 60; the 26 files 549; the 33 others 596.
    tests/test_cloud_extraction.py ran (36 passed, none skipped)."; "N = 60, K = 2, each
    read from the collection. E3 then expects 3,805 / 3,788 / 3,787; the gate read 3,806 /
    3,789 / 3,788 (finding 2)."; "Counts: collected 3,806 / 17 deselected / 3,789 selected;
    3,788 passed, 1 xfailed, 2 warnings; exit 0."; "Wall 1114.38 s, inside 918–1121 s. No
    phase slower than the reference by more than 10 s."; "Hold: not needed. The one job
    beside the gate, before and after, was surgical-cv's uvicorn service (pid 1261861), the
    host's usual state."; "Journal window: seven read-only requests (the launcher's own
    reads), no model load."; "Nineteen files, none held out.";
    "5ba9e742e214e9ae95048b2b8b29c1ff5efbc354, parent 43c0fa3; 46 new files, +18,751; its
    check passed in one chain; nothing held out."; "Ledger: 33e4cea (the engine row) and
    c3a3611 (the evidence row), each PROJECT_LEDGER.md only, pushed, level."; "Without them
    four of the sixteen functions fail"; "Every assertion is kept. I did not stop for
    these."
  READ (CC's): R2's six changes; the diffs of the three engine files, whole; the table of
    the new file's cases; findings 1 to 8.
  READ (the architect's clone at origin main 5ba9e742e214e9ae95048b2b8b29c1ff5efbc354): the
    three hashes in STATUS in a straight chain; the three resume files of 12an_U35B/ equal
    to the architect's copies by cmp; git diff --stat 7abb920 43c0fa3, "13 files changed,
    1129 insertions(+), 155 deletions(-)", its paths the three engine files, two inventory
    files and eight test files; engine/cloud/schema.py and both transports at the sha256
    values the build brief gave; tests/test_u35_cloud_opt_in.py, sha256
    3ba1180704b1395b5317fc721e26763266b21a5366f457d6bb35e6f47a9ded6e, read by its test
    functions and its fixture, which fails a test on a real client constructed, an httpx
    send, a socket connect or a provider key name in the environment;
    12an_U35B/gate_u35b/gate_wall.txt, "wall: 1114.383273863 s"; its gate.log, "3788
    passed, 17 deselected, 1 xfailed, 2 warnings in 1111.71s"; its
    host_snapshot_before_gate.txt, naming one concurrent job, the uvicorn process the
    12an open's gate also named; its collected_ids.txt, 3,789 lines; git diff --stat
    43c0fa3 HEAD on engine tests scripts analysis review_specs, empty; the plan's last
    line "The decision log in this file ends at R855."
  INFERRED: none that a clause below rests on.

R859(a) — The 12an-U35B final report is accepted as printed, with its three resumes. U35 is
  landed at 43c0fa3: a cloud extractor sends only inside an open run that names its arm;
  run_arm refuses, by open_run's own first refusals, before an extractor exists; the two
  read paths of the cloud script read only; the constructor creates no table and no file;
  a cloud run's manifest records its spec file. The names are as R858(b) has them. P1 has
  forty fix units by R853(c)'s count and thirty-nine have landed; U36 has not.
R859(b) — INT-j12-33 closes at this item 0, on 43c0fa3, Class 2 and its package unchanged,
  and is counted until P1 closes. Its acceptance test and the other fail-first cases of
  tests/test_u35_cloud_opt_in.py were red on the parent and are green in the gate; its
  pins were green on both.
R859(c) — The gate is accepted as green on 43c0fa3: 3,788 passed, 1 xfailed, 17 deselected,
  on 3,806 collected and 3,789 selected, no model load, launched as a unit, nineteen
  files. Its counts are one above R858(f)'s, and three ids of the reference are gone and
  four are new beside the sixty-two expected: all seven are parameters of one test that
  follows the cloud script's imports, which the edit changed. That is accepted as read;
  R858(f)'s "no existing id is removed" did not hold for that one test, an expectation
  the architect wrote without reading it, and no error is counted for an expectation.
  Its wall time, 1114.38 s, is inside 918–1121 s (R853(b)) and enters the series as a
  standard gate with nothing beside it, on the same reading as R854(b): no hold, and one
  job in its snapshots, the uvicorn service. It is the first gate on a tree with
  sixty-three more tests. The series on this host state is now nine.
R859(d) — Finding 1 is accepted: the two fakes changed beside the sixteen rewrites, a
  response fake given the field a recorded call reads and a scratch database given the
  paper a call record points at, are part of giving those tests a run, every assertion
  kept. Finding 3, a negative control of CC's own making in place of one that would open
  a held file, is accepted and is the right reading of the brief. Finding 4, the new
  file not pasted, and findings 5 and 6 are readings. Finding 7: the docs lines made true
  are as R856(c) ordered; docs/architecture/pipeline.md's two command lines stay the
  HK-ARCH line's; CLAUDE.md's cloud bullets, true and silent on send's refusal, on
  spec_source and on the read paths' exit status, are the PI's.
R859(e) — Carried by the closeout, no row written or edited for any of them: the two
  candidates under R509 for the PI to class, a cloud table in an older shape (R858(e))
  and the cloud script's want of the experiment lock and of a check against the day's
  window (R855(e)); row C10's text behind the committed record (R855(e)), as a reading;
  U36's Phase A; and what the 12am closure carried that 12an did not touch.
R859(f) — From 43c0fa3 the nightly runs on a new tree. The closeout writes that tree's
  expected file from the U35B gate, and every nightly on a tree equal to 43c0fa3's is
  read against it; one that ran on that tree before the file exists is read against the
  gate's own counts and ids (R855(f)).
R859(g) — The count for session 12an: one fix unit landed, U35; one Phase A read-out and one
  design ruling; two gates; three stops (R856(a), R857(a), R858(a)); no pause; two
  architect's errors (R856(a), R857(a)); no standing rule stated. The id list, the
  glosses file and STANDING_RULES.md are untouched at the item 0 that transcribes this
  ruling, asserted by content.
R859(h) — On the PI's words, session 12an closes after this closeout: the brief below, then
  the wrap ruling, which sets the band for 12ao. Next: session 12ao, fresh, its open and
  then U36's Phase A.
===== END r859.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12an-CLOSE] — Close session 12an: item 0 (R856, R857, R858 and R859
  as the next four blocks; INT-j12-33 CLOSED; the dated units line; this brief committed
  as pasted; no standing rule), then the closeout commit (the closure paragraph, the
  "Expected values at session-12ao open" block, 12an_close/'s measurements, every job
  run since the 2026-12-14 pair, the band computation, a new recount script and its
  recount, R510, retention, a new expected-nightly file, the held files listed from
  disk, the lane line drafted and not applied). Docs only. No engine edit. No live
  write. No model call. No closeout gate.
PURPOSE: Leave the record in the state the next session opens on: every fact of 12an in
  the plan's closeout block with its evidence file beside it, the expected values for
  12ao's open stated from the 12an-U35B gate, and the band figure computed for the wrap
  ruling.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12an-U35B ran in. If this block as pasted does not end with the line
  STOP-12AN-CLOSE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Blocks 254 to 257, the row of 1c and the
  dated line of 1d at item 0; then the closeout block and the 12ao expected-values
  block); 12an_open/r856.txt, r857.txt, r858.txt and r859.txt; a new directory
  12an_close/ (the counterpart files, the new recount script and its JSON, the job
  reads if any); a new directory 12an_CLOSE/ (brief_12an_CLOSE.md, at item 0);
  ~/scratch/12an-close/ (the lane line draft, the recount clone and scratch); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): the form's list, read with 12an for 12am
  and 12am for 12al (so: engine/, tests/, scripts/, analysis/, review_specs/, the
  codebook, docs/architecture/, CLAUDE.md, docs/inventory/ and the tools, no gate and
  no unit launched; the three rules files, not one byte; 12am_close/, 12an_open/'s
  existing files, 12an_U35A/, 12an_U35B/ and every earlier directory under
  docs/session-reports/, read, never rewritten; the lane lines in the primers, drafted
  to scratch and applied only by the wrap ruling; review.db, mode=ro instruments only;
  ollama.service and the health job, read only; every entry under ~/scratch but
  ~/scratch/12an-close/, read only — the held files and the lane_models_read.txt
  files hashed where they lie and not opened, copied or quoted, every clone left as it
  is, no git command inside a clone this step did not make;
  ~/claude-config/skills/.trash/, R849(d)). Row C10 and every row but INT-j12-33 are
  not edited (R859(e)).

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path.

FORM (R784(g)(iv)): 12am_CLOSE/brief_12am_CLOSE.md (sha256
  f655d8e05f9d249a67c2d10d0dc4f3be78c0911ae18a58b702ab902d10e85b29, 577 lines), Section
  2, is this brief's form, read with the resume that changed it,
  12am_CLOSE/brief_12am_CLOSE_R1.md (sha256
  4e9dc104a683e24c704ce8fd3c01efb604ba8203dd69873c13f26bef989e2f60, 135 lines; its R1
  to R3, on a check made by replacement and on the numbering, are taken up below),
  with the forms it names in turn, and the 12am closeout it produced (item 0
  b2a477a1f68ecb8d49f4b062a3bf1b3436c91b3e; closeout
  90e4f9848cc32f19ba0e7a9df9178197b22a3c07: the closure at plan :6642 and the "Expected
  values at session-12an open" block at :6778; 12am_close/'s closeout files) as the
  worked example. Read the form's and the resume's Section 2s whole before anything is
  composed, and the Section 2 of each form they name; if one is not read whole, say so
  before step 0 and not after the work (R835(d)). Session 12am landed one unit, closed
  one row, opened none and entered no standing rule, and so did this one: U35 landed,
  INT-j12-33 closes, no row opened, no standing rule. This brief states only what
  differs. Each step below is the form's step of the same number with the 12an source
  listed here in place of its 12am source; where the form and this brief differ, this
  one governs; where a form names a source that 12an has no counterpart of, the step
  is reported as not done, with its reason. The deltas from the form:
  D1. Item 0 carries four blocks. Three are written from committed resume files, as
      the 12an open's item 0 (4e9e2697335a436ace01460d976b82e6d34c88ba, Blocks 250 and
      251) wrote one; the fourth from Section 1. Its models: that commit for a block
      written from a resume and for more than one block in a commit; the form's item
      0, b2a477a, for an acceptance ruling with a row closed and a dated units line.
  D2. The units figures are R853(c)'s: forty fix units, thirty-nine landed. The form's
      1d clause and its read of what the total counts have no counterpart; no
      units_total_read.txt is written.
  D3. A check made from an earlier one by replacement is read whole before its dry
      run: its diff against its model printed whole, and every literal in it that
      names a ruling, a block, a row, a commit, a hash, a path or a count listed
      beside its 12an source in this brief (task-only, restated from R852(c)).
  D4. The session had three stops and three resumes. Each resume file is already
      committed in 12an_U35B/; none is written by this closeout.
  D5. The gate of this engine tree collected sixty-three ids more than the reference
      the form names, and three of the reference's ids are gone (R859(c)): every
      comparison of ids is of the U35B gate's own list against a later run on the
      same tree, and the comparison with 12am_close/collected_ids_12am_close.txt is a
      listing, not a match.

TIMING: the PI's message carrying his words is stamped Monday 2026-12-14 20:42
  America/Los_Angeles (UTC−08:00), which is 04:42 UTC on Tuesday 2026-12-15; this brief
  was written after it, and that time is the stamp, not a reading of the box's clock
  (R838(c)). Valid outside the day's window (R812(a)); every opening is read from date
  -u. The clock is read before each commit. If it reaches 15 minutes before an opening
  before a commit, hold with the work on disk uncommitted and resume in this brief
  after 10:35 UTC; say so. A hold changes what 2b reads: that day's jobs will then
  have run. Each block's transcribed date and the units line's date are the item-0
  commit's UTC date; the blocks' made dates are the rulings' own.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12an-U35B final report, as R859 quotes it): HEAD
    5ba9e742e214e9ae95048b2b8b29c1ff5efbc354, parent
    43c0fa356f40d366baade26046c59b03f70b52ed, clean, level; claude-config at the ledger
    commit c3a3611 (the evidence row; the engine row 33e4cea) or an accepted descendant
    (R663(b) as R834(b) reads it); the gate 12an_U35B/gate_u35b/, 3,788 / 1 / 17 on
    3,806 / 3,789, launched as a unit, no hold, nineteen files, none held out.
  READ (the architect's clone at 5ba9e74, made after the PI's message stamp of TIMING;
    re-read on the box):
    R1. The plan: sha256
        0f45bdea08519f18958a77b7baff9ecdfd7913c737dc3b89bbbf4acd9518f943, 4045597 bytes,
        24941 lines; last line "The decision log in this file ends at R855."; last block
        253 (its header at :24774); no "**Block 254.**"; 210 lines begin "The decision
        log in this file ends at R". "Expected values at session-12an open" starts at
        plan line 6778 and "## Decision log" is at 6818.
    R2. Rules files at HEAD: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b; the id list
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619; the glosses
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e. They did not
        change in 12an: git diff --stat 90e4f98 HEAD on the three files, on
        docs/session-reports/tools and on CLAUDE.md is empty.
    R3. The session's commits, git log 90e4f98..HEAD, seven: 4e9e269, ec0553f, 8d632cf,
        c3b5640, 7abb920, 43c0fa3, 5ba9e74. One is an engine commit, 43c0fa3 (U35). The
        session opened on 90e4f9848cc32f19ba0e7a9df9178197b22a3c07, the 12am closeout,
        whose engine tree is c653598's. On engine tests scripts analysis review_specs,
        git diff --stat from 90e4f98, and from c653598, reads "11 files changed, 1100
        insertions(+), 136 deletions(-)"; from 977c499, "34 files changed, 4387
        insertions(+), 745 deletions(-)"; from f4a5586, "110 files changed, 10950
        insertions(+), 1044 deletions(-)"; from 43c0fa3 it is empty.
    R4. The session's rulings: 12am_close/r852.txt and r853.txt (made at the 12am
        closeout and wrap, transcribed at 12an-OPEN); 12an_open/r854.txt and r855.txt on
        disk; R856, R857 and R858 between the marker lines of the three resume files
        (R11); R859 in Section 1. None stated a standing rule. R855(d) amended R800(b),
        which is not a clause of STANDING_RULES.md.
    R5. Six-cell "| INT-" rows in the plan: 217 (217 at 90e4f98). Opened in 12an: none.
        Closed in 12an: INT-j12-33, at this item 0, on 43c0fa3. U35 landed. Row
        INT-j12-33 is plan line 667, six cells, with a note of 2026-10-11 and one
        dated note labelled "*Note 2026-12-13 (12an-U35B item 0, R855(c)):*" (:1490 is
        not the target). The last two lines R7's pattern matches are at plan :948, the
        12am closeout's item 0's ("U34 landed at `c653598`", "P1's fix units 39, done
        39 (U01–U34, U37–U41)"), and :950, the 12an open's item 0's, which begins
        "*Dated 2026-12-12 (12an-OPEN item 0, R853(c)):*" and holds "P1's fix units 40,
        done 38".
    R6. 12am_close/recount_12am_close.py (sha256
        6915a565a691d16575a10177f9e414f1f9692ccccf1dab6e3fb0fb4f411e8a59), whose own
        expectation of the dated lines has not held since the 12an open (R854(c)); its
        thirteen arguments are in its docstring, and it runs the 12al script inside
        itself and asserts that script's committed JSON.
    R7. gate_wall.txt reads "wall: 1069.784644888 s" in 12an_open/gate_12an_open/ and
        "wall: 1114.383273863 s" in 12an_U35B/gate_u35b/, which also holds
        collected_ids.txt (3,789 ids, sha256
        e2f488d3e13471962d2a30e418f921a54220eeeb01f41ceb6b435761b1cb656e) and
        durations_12an_u35b.txt; its gate.log reads "3788 passed, 17 deselected, 1
        xfailed, 2 warnings in 1111.71s". The seven earlier gates of this host state
        are named in 12am_close/band_computation.txt: 1134.03, 1144.81, 999.15,
        1000.13, 1025.09, 1053.46 and 1211.44. docs/plan/STANDING_RULES.md, R677(f), as
        the form's R7 quotes it.
    R8. 12am_close/ now holds 50 files: the closeout's twenty-nine, r852.txt, r853.txt,
        lane_line_12am_r853.txt, and eighteen job-read files of 2026-12-11 to
        2026-12-14. It holds lane_line_12am_r853.txt (the lane line's form, as
        applied), host_state_close.txt, expected_nightly_20261211.md (the expected
        file's form), retention_close.txt (the retention file's form),
        held_files_close.txt (the held list's form) and band_computation.txt. No
        12an_close/ and no 12an_CLOSE/ exists; 12an_open/ holds r854.txt and r855.txt
        and no r856.txt, r857.txt, r858.txt or r859.txt.
    R9. The held files: the ten rows of 12am_close/held_files_close.txt. No file was
        held out in 12an (each report). Beside the list, not held files: the three
        lane_models_read.txt files that file's last rows give, and
        ~/scratch/12an-open/lane_models_read.txt (the 12an-OPEN report gives 677 B, 12
        lines).
    R10. What changed on the host in the session, by the reports: no reboot and no
        change of the four band values; the kernel's NV_ERR_NO_MEMORY lines this boot
        went from one to three, the two new ones inside the 2026-12-13 sweep
        (R857(d)); nothing else named.
    R11. The three resume files in 12an_U35B/, each holding its two marker lines once:
        brief_12an_U35B_R1.md (sha256
        9ae6c0110e698b580e99a5e5414e5c938f8ef4ecc4b67a85bc995fcf1ab49af4, 152 lines),
        "===== BEGIN r856.txt =====" and "===== END r856.txt =====";
        brief_12an_U35B_R2.md (sha256
        70cb8e127b829dc370df5dce30f6ef8d31ba7f78dbb5b2ae9d598b77aa2911ca, 167 lines),
        the r857.txt pair; brief_12an_U35B_R3.md (sha256
        62fedb5fd9d6e7beaac6d9c66a4140e2a4271350450963665a0ef4ab09bfc98e, 186 lines),
        the r858.txt pair. The lines between each pair, exclusive of the markers,
        written to a file by the architect, hash to Section 1's three values.
    R12. Block headers that are the models for item 0's metadata: Block 250 (plan
        :24440), a ruling on a stop written from a committed resume, names its report
        "on the 12am-CLOSE stop report (stopped before the item-0 commit; three paths
        staged and uncommitted on <full hash>; nothing written to claude-config)" and
        the resume that followed it; Block 249 (plan :24336), an acceptance ruling,
        reads "in its own commit with the INT-j12-32 closing note, the dated units
        line and the brief file it orders" and names its report by the PI's words and
        the final report with its three hashes.
  INFERRED — BLOCKING (verify before anything downstream; false = STOP):
    I1. The engine tree is unchanged since 43c0fa3.
    I2. transcribe_ruling.py --append only appends.
    I3. The lines between each pair of R11's markers, read on the box, hash to Section
        1's value for that file.
  INFERRED — expectation (report a mismatch, continue with the measured value):
    E1. The new recount reads 291 rows (95 / 59 / 137, 0 unclassed); R510 for 12an is
        in 0, out 0, the six-cell INT- rows 217 at 90e4f98 and 217 at the item-0
        commit. The dated lines' figures after 1d: fix units 40, done 39.
    E2. The band computation under R677(f) as written, from the last four standard
        gates this host state has, each read from its gate_wall.txt — 1053.46, 1211.44
        (confounded, R851(c)), 1069.78 and 1114.38 — gives a mean of 1112.265 s and,
        rounded inward, 1002–1223 s. Beside it as a reading, the last four gates with
        nothing beside them as the rulings read them, 1025.09, 1053.46, 1069.78 and
        1114.38: a mean of 1065.678 s and 960–1172 s.
    E3. The diff stats as R3 gives them.
    E4. Retention 23 MATCH / 0 MISMATCH by file sha256, none opened, no new entry.
    E5. The fingerprint IDENTICAL; dbchecks_close.txt, pin_tuples_close.json and the
        codebook and spec hashes byte-identical to 12am_close/'s.
    E6. Read before 09:00 UTC on 2026-12-15, no job has run since the 2026-12-14 pair
        the build read. Read after 10:35 UTC that day, the 2026-12-15 pair has: a
        light check, and a nightly on 43c0fa3's tree at the U35B gate's counts and
        ids.
    E7. The host's four band values equal 12am_close/host_state_close.txt's, found by
        their words; the boot id, the service start and MainPID are that file's; the
        NV_ERR_NO_MEMORY count this boot is three.
    E8. Ten held files are found where 12am_close/held_files_close.txt names them, at
        its values, and no other.

CONTRACT (the form's steps, with these 12an terms; evidence under ~/scratch/12an-close/):

  STEP 0 — Pre-check, as the form's: HEAD and parent proved by git cat-file -e
    <hash>^{commit}; clean; fetch; 0 0; one worktree. R1, R2, R5, R8, R11 (I3).
    claude-config: the MEASURED commit or an accepted descendant, level, every commit
    past c3a3611 classed; the five lane lines one run by content (R834(b)), the
    position a reading; a pending foreign row carried and named; git status
    --porcelain printed whole, "clean" meaning clean but for other lanes' pending
    ledger rows and the one untracked directory skills/.trash/, while it is the only
    such entry (R849(d)); any other untracked, modified or staged path = STOP. I1. No
    gate-* unit loaded. Fingerprint --compare IDENTICAL. Mismatch = STOP. Every ledger
    commit of this closeout prints git diff --cached --name-only first, EXPECTED
    PROJECT_LEDGER.md and no other path; no git add of a directory or of "." is run
    in claude-config.

  STEP 1 — Item 0 (the models of D1 quoted before composing; the check written for this
    brief, R794(i), read as D3 orders if made by replacement; every place found from
    HEAD's lines and the staged diff's hunks, no line number written as a literal,
    R742(b)).
    1a. Four files into 12an_open/, each one write, each hashed straight after
        (R738(b), R739(b)) with its bytes and lines against Section 1's value: r856.txt,
        r857.txt and r858.txt from the lines between R11's marker lines, exclusive of
        the markers; r859.txt from Section 1. A mismatch on any = STOP before 1b.
    1b. ~/scratch/12an-close/block254.json to block257.json in the models' key set.
        All: transcribed = the commit's UTC date (R775(a)); item "item 0 of the
        12an-CLOSE brief"; made_by PI; session 12an; sentence form model; report as the
        ruling's own STATUS names it, whole, the full hashes in backticks, and
        report_short the same with short hashes. R856 (Block 254): made_date
        2026-12-13; followed "12an-U35B-R1 resume"; prev_ends R855. R857 (Block 255):
        made_date 2026-12-14; followed "12an-U35B-R2 resume"; prev_ends R856. R858
        (Block 256): made_date 2026-12-14; followed "12an-U35B-R3 resume"; prev_ends
        R857. Those three in Block 250's form. R859 (Block 257): made_date 2026-12-15;
        followed "12an-CLOSE brief"; prev_ends R858; in Block 249's form. Each
        "beside" composed by CC in the models' words for what this commit carries: the
        other three blocks, the INT-j12-33 closing note, the dated units line and the
        brief file. Quote the composed values. Render all four to stdout and compare
        each header's element order with its model's. If the tool refuses, or a header
        does not read as one sentence, STOP before the first --append and report the
        render. Otherwise --append in order, 254 to 257. A refusal at a later --append
        = STOP, nothing committed, the plan left as it then stands and reported.
    1c. INT-j12-33 closed (R859(b)) on its six-cell row of R5, in the form's CLOSED
        form on 43c0fa356f40d366baade26046c59b03f70b52ed, labelled in the record's
        form with this item 0 and R859(b) named (R735(c)); class and package
        unchanged; its two notes kept; what was delivered, between the markers:
        ----- BEGIN delivered, INT-j12-33 -----
        a cloud extractor sends only inside an open run that names its arm: before the request is built, on every call, `send` has `rm.check_cloud_send` read the instance's run on the instance's own connection, and `rm.CloudSendOutsideRun`, a run fault, is raised unless the run id is set, names a row of `run_manifests`, that row is not closed and its cloud arms hold the arm; a refused call builds no payload, keeps no request hash, writes no row and is not counted (R855(b)(1), amending R800(b), R855(d)). `run_arm` refuses before an extractor, a key read or a client exists: `open_run`'s first six refusals live once, in `rm.opening_refusals`, which `open_run` calls where they stood, in their order and with their words, and which `run_arm` calls first (R855(b)(2), R857(b)). `--progress` and `--dry-run` open the database once, read-only, run no DDL and build no extractor; a path that does not exist, and a database without the two cloud tables, each end in one line on stderr and exit status 2 (R855(b)(3)). The base constructor no longer calls `init_cloud_tables`, opens its connection so that it cannot create a file, and refuses a database that lacks either cloud table (`CloudTablesMissing`, R855(b)(4)). A cloud run's manifest records its spec file under the optional key `spec_source`, its resolved path and whether it is other than the review's own (R855(b)(5)). The entry's acceptance test, `test_an_extractor_refuses_to_send_outside_an_open_run_of_an_enabled_arm`, and the other fail-first cases of `tests/test_u35_cloud_opt_in.py` were red on the parent and are green in the gate; its pins were green on both (`12an_U35B/b0_parent_acceptance.txt`, `12an_U35B/gate_u35b/`). Not taken: a refused spec override, so R71 stays held for the live review by the content of its one spec file; a constructor that judges the shape of a cloud table that is there (R858(e)); the experiment lock and the day's window for the cloud script (R855(e)); the codebook path of the cloud prompt, which is INT-i12-10's.
        ----- END delivered, INT-j12-33 -----
    1d. The dated units line, directly after the last one (the line of R5 at :950,
        found by its first words among the lines that begin "*Dated ", never by a line
        number), with one empty line between, as the 12an open's item 0 placed its
        own. It begins with the text between the markers, <DATE> the item-0 commit's
        UTC date, and ends with the rows sentence in the form of the 12am closeout's
        line, its row counts and its rows in and out computed from the plan after 1c
        by the method that line used, not from this brief:
        ----- BEGIN units line, first part -----
        *Dated <DATE> (12an-CLOSE item 0, R859(b)):* U35 landed at `43c0fa3`; INT-j12-33 (Class 2, P1) CLOSED on it and counted until P1 closes. P1's fix units 40, done 39 (by R853(c)'s count, every unit number but U13: the thirty-nine landed are U01–U12, U14–U35 and U37–U41; U36 is not landed).
        ----- END units line, first part -----
        EXPECTED: R6's script's pattern, run over the plan, gives ('40', '39') as its
        last match; every line that begins "*Dated " at HEAD is present unchanged.
    1e. The brief file (R784(g)(v)): 12an_CLOSE/brief_12an_CLOSE.md from this whole
        pasted block, "CLAUDE CODE" through the STOP-12AN-CLOSE line, one trailing
        newline, written once; sha256, bytes and lines straight after the write,
        reported.
    1f. The item-0 check, as the form's with these terms: --check-plan byte-identical
        for Blocks 254 to 257; the last line "…ends at R859." once; the plan's "−"
        lines one per closed row, one row named, computed and matched to that row and
        to nothing else; the plan equal to HEAD's with that row replaced, the dated
        line and its empty line added and the four blocks appended, nothing else
        (computed); every earlier "ends at" line kept (R1's count before, 210, and
        214 after); six-cell INT- rows 217 before and after; the four ruling files
        equal to 1a's; the three rules files at R2's hashes and unstaged; the staged
        set exactly six paths: the plan, the four ruling files and
        12an_CLOSE/brief_12an_CLOSE.md. Both the dry run's and the chain's output are
        kept, and the check's text is quoted in the report.
    1g. <check> && <commit>, one line; then fingerprint, push, level and the ledger row
        as the form's; the ledger message built from the diff, its subject naming this
        lane's row (R845(e)).

  STEP 2 — The closeout commit, every element in the form's order, each with its file
    under 12an_close/ in 12am_close/'s counterpart name; a name with no 12an source is
    listed as not written, with the reason (units_total_read.txt, the failed check and
    its outputs, and the revised check among them).
    2a. Measurements as the form's 2a, dated names carrying the read's UTC date.
        Differences: the diff files are diff_engine_since_90e4f98.txt (the session's
        own; equal to the diff from c653598), diff_since_977c499.txt and
        diff_since_f4a5586.txt (E3); no tools diff file, the tools being unchanged
        (R2); collected_ids_12an_close.txt is a copy of
        12an_U35B/gate_u35b/collected_ids.txt and durations_12an_u35b.txt a copy of
        that gate's durations file, each cmp equal to its source, the ids also set
        against 12am_close/collected_ids_12am_close.txt with the only-ref and
        only-gate ids listed, read from the comparison (D5; the reports give 3 and
        66); dbchecks, pins and the codebook and spec hashes compared with
        12am_close/'s (E5); the host state with E7 and the form's readings, the
        NV_ERR_NO_MEMORY lines each with its time. retention_close.txt in
        12am_close/retention_close.txt's form, the open check's retention reader's
        rule applied to it by a helper before it is staged: EXPECTED twenty-three
        lines, three tokens each, and no other; another count = STOP before the
        closeout commit. held_files_close.txt in 12am_close/'s form: every file of R9
        found where it lies, and any other file under ~/scratch/12a[jklmn]-*/ that a
        ruling or a report names as held out, each with its path, sha256, bytes and
        lines, by sha256sum and wc; nothing of a file's content; the count computed
        from the list (E8); the four rows beside the list as R9 names them.
    2b. The jobs (E6, R859(f)): every health job and nightly run after the 2026-12-14
        pair and before this read, read as the 12an open's step 1 read one, their
        files into 12an_close/ in the record's names for a date. A nightly is read
        against the gate of the engine tree it ran on, its HEAD found by the reflog
        method: on 43c0fa3's tree, 12an_U35B/gate_u35b/ (its counts and its collected
        ids, 0 / 0); on c653598's tree, 12am_close/expected_nightly_20261211.md. The
        jobs paragraph says that 12am_close/expected_nightly_20261211.md no longer
        governs a nightly from 43c0fa3 on, and which file does (2e). A nightly that
        does not match its tree's gate = STOP before the closeout commit, both values
        reported. If none has run, the paragraph says so with the read's time.
    2c. The recount (E1): a unit moved in 12an, so a new recount script is written,
        12an_close/recount_12an_close.py, in recount_12am_close.py's form and by its
        chain (the model quoted first; its baseline the committed JSONs the model
        asserts, with 12am_close/recount_12am_close.json added; the plan at the 12am
        closeout, 90e4f98, among its arguments, on which the model's own expectation
        holds), its own expectation of the dated lines 40 with 39 done; run in a
        scratch clone made under ~/scratch/12an-close/ and used for nothing else, on
        the plan at the item-0 commit; its JSON committed beside it. r510_12an.txt in
        r510_12am.txt's form, computed at 90e4f98 and at the item-0 commit, naming the
        rows in and out. A row count other than 291, or R510 other than in 0, out 0 =
        STOP before the closeout commit, both values reported.
    2d. band_computation.txt in 12am_close/band_computation.txt's form: the nine gates
        this host state has, each with its evidence path, its gate_wall.txt value, how
        it was launched, the test count it ran as a reading, and its concurrent jobs
        as its ruling names them — where a gate's snapshot is a held file it is not
        quoted and the ruling's words stand in; 1134.03, 1144.81 and 1211.44 marked
        confounded (R835(e), R837(d), R851(c)); 1053.46 as R849(b) entered it; 1069.78
        and 1114.38 as R854(b) and R859(c) entered them, each with nothing beside it
        but the one service its snapshots name. Then the figure under R677(f) as
        written, cut from the last four standard gates and from no other set
        (R847(c), R853(b)): the four inputs named, mean, ×0.9, ×1.1, the inward
        rounding (E2). Beside it, as readings: the same computation on the last four
        gates with nothing beside them (E2); that 1114.38 s is the one gate on the
        tree that collects 3,806; the nightlies' durations on this host state, each
        read from its committed file. Then the series: the old host state's, closed,
        as 12am's file lists it; this host state's nine. "A figure, to be set by the
        wrap ruling; the band in force for 12an was 918–1121 s (R853(b))".
    2e. A new expected-nightly file, 12an_close/expected_nightly_<the read's UTC
        date>.md, in 12am_close/expected_nightly_20261211.md's form, from the U35B
        gate: it governs each nightly after this read on a tree equal to 43c0fa3's
        (R749(b), R859(f)). Before it is staged, the open check's nightly reader's
        pattern and lookups are applied to it by a helper and the five values
        printed; a lookup that finds nothing = STOP before the closeout commit.
    2f. The lane line, ~/scratch/12an-close/lane_line_12an.txt, in
        12am_close/lane_line_12am_r853.txt's form: its five "−" lines are this lane's
        five lane lines in ~/claude-config/primer.md as they stand, found by content
        as one run (R834(b)) and taken from primer.md itself; its five "+" lines carry
        12an's sources — HEAD the closeout commit (filled after 2h's commit, so the
        file is written last, is not in the commit, and is pasted whole in the
        report), the plan's sha256, bytes and lines, the decision log ending R859 (the
        wrap ruling at 12ao-OPEN's item 0), and the session's summary: one fix unit
        landed, U35 (a cloud extractor sends only inside an open run that names its
        arm, and the cloud script's read paths read only, 43c0fa3); fix units 40, done
        39, U36 not landed; rows 291; no standing rule; three stops, no pause and two
        architect's errors by the rulings' count; two gates and the band figure, "to
        be set by the wrap ruling"; pins unchanged; no live write; the held files,
        ten; the untracked directory in claude-config left as it lies (R849(d)); the
        next steps — 12ao-OPEN, then U36's Phase A. Each "+" line read whole after
        writing, every word separated from its neighbour and its code marks paired.
        The report numbers the file's "+" lines from the file itself (R848(a)). Not
        applied.
    2g. The closeout block and "Expected values at session-12ao open", placed after
        the 12an expected-values block's last line and before the decision-log section
        (the position read and matched, R1), in the 12am block's element order with
        12an's content:
        — the closure paragraph (opened on 90e4f98; this CC session's id and times
          read from the record, with the gap between its first stop and the first
          resume's run as the record shows it; no interim session);
        — the briefs in order — 12an-OPEN, 12an-U35A, 12an-U35B with its three
          resumes, this closeout — each with the ruling at its item 0 or carried in
          it and its committed file's sha256 as the rulings record its match with the
          architect's copy;
        — the commits in order from git log 90e4f98..HEAD with their ledger commits;
          the diff lists;
        — the rulings R852–R859 one line each (R852 and R853 made at the 12am closeout
          and wrap and transcribed at 12an-OPEN; R856 to R858 carried in the resumes
          and transcribed at this item 0);
        — the unit: U35 landed at 43c0fa3, with its Phase A read-out, its design
          ruling, its three resumes, its acceptance file and its gate;
        — the rows: none opened; INT-j12-33 closed; the rest open as the 12am closure
          left them;
        — standing rules: none stated in 12an; R855(d)'s amendment of R800(b) named as
          a ruling's clause and not a clause of the rules file;
        — the stops (three: R856(a), R857(a), R858(a), each in one sentence with its
          cause as its ruling states it), the pauses (none) and the architect's errors
          as the rulings count them (two: R856(a), R857(a));
        — the tools paragraph (no tools change; no regeneration of the standing-rules
          file; the tools items carried as the 12am closure lists them, with R854(d)'s
          finding 7 added);
        — one paragraph for the open: R852 and R853 transcribed; the lane-line copy;
          the dated units line of R853(c) and the recount's exit as R854(c) reads it;
          the 2026-12-11 and 2026-12-12 pairs read; the open check; the gate inside
          the band and how R854(b) enters it; the hold-out read with its negative
          control;
        — one for the host: no reboot and no change of the four band values in 12an,
          as 2a reads them; the NV_ERR_NO_MEMORY lines (R857(d)); the model loads of
          other senders, none outside the sweep, as the reports read them; the
          untracked directory in claude-config as R849(d) leaves it; both provider
          key names set in the session's shell, as R855(f) reads it;
        — one for U35: the read-out's blocking answer in its own words; the PI's five
          decisions and R855(b)'s five parts; R855(d)'s amendment; the names R858(b)
          accepts; what R856(b) and R857(b) corrected in the move of the six
          refusals; the two rewritten tests of R858(c) and the points of R858(d);
          the sixty ids and their parent run; the gate and R859(c); what U35 does
          not fix, from R855(e), R858(e) and its brief's OUT OF SCOPE;
        — one for what is held and not published: held_files_close.txt's list and
          count, and why (R847(e), R851(d)); what is owed between lanes, read from
          the 12am closure;
        — "Carried forward": U36's Phase A; the two candidates under R509 for the PI
          to class (R858(e); R855(e)); row C10's text behind the committed record, a
          reading (R855(e)); CLAUDE.md's cloud bullets, the PI's (R859(d)); the two
          command lines of docs/architecture/pipeline.md for HK-ARCH; whether R677(f)
          should be amended to cut from clean gates only, and whether ~/scratch is
          backed up, both with the PI; the items the 12am closure carried that 12an
          did not touch, read from that closure and listed; the cross-lane readings
          for dgx-infra (the NV_ERR_NO_MEMORY lines, the shared temp root, the
          lane-model list);
        — the gates table (two: 12an-OPEN, U35B, with the files each has in the
          record); the band paragraph; the jobs paragraph (2b, 2e); the recount
          paragraph; retention; ledger; counterpart files; the host; live; "Session
          12an closed. Next: session 12ao, fresh.";
        — then the 12ao expected-values block in the 12an block's form, with these
          differences: the references are collected_ids_12an_close.txt and
          durations_12an_u35b.txt; the gate's counts 3,788 / 1 / 17 on 3,806 / 3,789;
          the engine tree unchanged since 43c0fa3; the band figure of 2d, with "set
          by the wrap ruling"; the nightlies per 2e's file, with whatever 2b read;
          the health jobs as readings in their two forms, the next Sunday named from
          the calendar on the box; Ollama's service start, MainPID, boot id and
          keep-alive and the host's four band values as readings from 2a, with the
          NV_ERR_NO_MEMORY count; "The decision log in this file ends at R859" and
          the wrap ruling at 12ao-OPEN's item 0; the rules files' three hashes (R2);
          standing rules stated in 12an: none; claude-config checked by the lane
          lines' content (R834(b)), with R849(d)'s reading of "clean" restated as a
          reading; the recount by 12an_close/recount_12an_close.py; the retention
          file in the form the open check reads; the pins file; the diff list of R3;
          this session's scratch directories, each named from ~/scratch's listing
          (the 12an-* entries), the clones under them named and left as they are
          beside the seventeen; the held files by held_files_close.txt, each hash
          written in full; that ~/logs is the host's shared log directory for a
          hold-out read (R842(d)), restated as a reading; 12ao's first items —
          12ao-OPEN, then U36's Phase A.
        Every figure from a file in 12an_close/ or an evidence directory, named beside
        it; nothing from this brief's text where a file exists.
    2h. The closeout check and commit as the form's 2h, with these terms: the last
        "ends at" line "…ends at R859." once; the staged set exactly the plan and
        12an_close/; the rules files, 12am_close/ and every earlier directory
        unchanged; no file staged that holds a path under a home folder or worktree of
        another lane which no file tracked at HEAD holds as a fixed string, read with
        a negative control of this step's own making that opens no held file, as the
        build's step 3 ran one (R859(d)) — such a place being another lane's project
        directory, a worktree of it, or a scratch or data directory of its own, and
        ~/logs, the host's shared log directory, not being one (R842(d)); a file that
        holds one is held out and reported, and added to held_files_close.txt before
        that file is staged; the message in 90e4f98's form. Then 2f's lane line
        completed and pasted whole in the report.

ACCEPTANCE GATES: the form's G1–G3 with these terms — I1 and I3 held; item 0 one commit
  that passed 1f in one chain with the four ruling files at their hashes, Blocks 254 to
  257 by the tool, INT-j12-33 CLOSED and the dated line written; the closeout commit
  with every element of the 12am block present in order with its 12an source and the
  unit and row as 2g lists them, every counterpart file written or listed as not
  written with its reason, the new recount at E1's rows or stopped, the retention file
  passing the reader's rule at twenty-three or stopped, the new expected-nightly file
  passing its reader or stopped, every nightly found matched to its tree's gate or
  stopped, the band computed from the files and R677(f)'s figure cut from the last
  four standard gates, the held files listed from disk, E2–E8 held or reported, the
  check passed in one chain; both commits pushed, level, fingerprint IDENTICAL, each
  with its ledger row; the lane line drafted, pasted and not applied.

OUT OF SCOPE: applying the lane line; /wrap; the band, which the wrap ruling sets; 12ao
  and U36; any row written or edited but INT-j12-33's close (R859(e)); any edit to
  CLAUDE.md, docs/architecture/, a rules file, a tool, a primer, or a file already in
  12am_close/ or an earlier directory; any change to R677(f); whether ~/scratch is
  backed up; the publication of any held file; deleting, moving or cleaning anything
  under ~/scratch; any file of another lane; any model call or Ollama restart; a gate.

CONSTRAINTS (task-only): the form's, with ~/scratch/12an-close/ as the one place a helper
  may write to or delete from (R658(c)). A count arrived at by eye is INFERRED; a
  computed value is reported with its command. A departure from a value this brief
  gives is reported before the check that uses it is run (R835(d)). D3 and D5 are this
  closeout's only and expire with it.

FINAL REPORT FORMAT: the form's, with: first, one line per form file saying it was read
  whole; item 0 — the four blocks' metadata as composed with the models quoted, the
  four rendered headers, each ruling file's sha256, bytes and lines, the row as
  closed, the units line quoted whole from the plan with the two lines before it and
  the two after it, the brief file's sha256, bytes and lines, the check verbatim, the
  plan's numstat and its new sha256, bytes and lines; then each of 2a to 2e with its
  figures and E1 to E8 each as held or not, both band figures with their inputs; the
  closeout commit's hash, parent and the plan's final sha256, bytes and lines; the
  lane line pasted whole with its "+" lines numbered from the file, and its sha256,
  bytes and lines; findings, numbered, each with its quoted line. Then STOP.

CONTRADICTION HANDLING: the form's. A step-0 mismatch, I1, I2 or I3 false, a 1a mismatch,
  a render the tool refuses or that does not read, a refused --append, or a check that
  fails or crashes (R763(c)) = STOP before the item-0 commit. A recount whose rows
  differ, R510 other than in 0 and out 0, a retention count other than twenty-three, a
  nightly that does not match its tree's gate, or a reader's lookup that finds nothing
  = STOP before the closeout commit; item 0 stands. An expectation mismatch (E1's
  dated figures, E2–E8) is reported with the measured value and the run continues. A
  spec premise that does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line, do not run /wrap, do not start
  12ao or U36. Await the wrap ruling in this session.
  STOP-12AN-CLOSE

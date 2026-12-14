CLAUDE CODE

================================================================================
SECTION 1 — RULING (R858, PI ruling 2026-12-14 UTC; carried here, transcribed at the next
item 0 after this build's, not now)
================================================================================

The lines between the two marker lines, exclusive of the markers, are R858 as issued.
Nothing is written to disk from them by this build but the resume file itself (R5).
The architect's hash of those lines, for the item 0 that will transcribe them:
  r858.txt: sha256 9ce674f9e6283be3fdb66fcfefcf0ca5bd18b15d8a78a945a4e01f3eadfaaa5e,
            7866 bytes, 98 lines, one trailing newline.

===== BEGIN r858.txt =====
RULING [evidence-engine 12an-R858] — the stop before the engine commit is correct; the edit
  as written is accepted to go on; the two reds that fit both lists are coupled tests of
  R855's own design and are rewritten; four points settled; an older-shape cloud table is
  not taken into this unit; readings; no standing rule; resume the build
STATUS: PI ruling, 2026-12-14 UTC, session 12an, on architect recommendation, on the
  12an-U35B-R2 stop report (stopped before the engine commit; the edit saved as a patch in
  scratch; the tree at 7abb9208941d87e477dd6e5c9d7d1843166e6e86, clean). Transcribe at the
  next item 0 after this build's, by transcribe_ruling.py, in the block after R857's, not
  now.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the stop report, quoted; wrapped lines joined): "The edit is written and the new
    acceptance file is 60/60 green on it. Two existing tests then went red that (c)'s three
    kinds do not cover and (r)'s list does. The work is saved as a patch in scratch and the
    tree is back at 7abb920, clean."; "(m1) 20 test functions against the bound 40. Sixteen
    enter send with run_id None"; "(m2) 0 against the bound 8."; "On the parent 17 passed
    and 43 failed. The 17 are exactly the pins (cases 5, 7, 9, 12, 14, 15, 16); no non-pin
    case was green."; "HEAD's lines 527–580 are byte-equal to the function's body (sha256
    29c9897e… both sides); all six raise statements are byte-equal and in the same order.";
    "In both functions "read, NONE OF THESE" is []."; "After the edit, the 26 files gave 28
    failed / 521 passed; the 33 other files that hold open_run or that the census lists
    gave 1 failed / 593 passed."; "It pins that run_arm built its extractor and closed it
    when open_run refused the codebook. Under R855(b)(2) the extractor is never built, so
    events is []."; "The file holds a closed list of every RunRefused subclass ("no
    RunRefused member exists that this file does not exercise"). 2d orders a new one.";
    "Such a store now fails at its first INSERT with sqlite3.OperationalError (a run fault)
    instead of being upgraded on construction. Live has the current shape.";
    "wip_2d/u35_wip_engine.patch — 564 lines, sha256 9954182f…; checked to re-apply cleanly
    to HEAD"; "wip_2d/test_u35_cloud_opt_in.py — sha256 3ba11807…".
  READ (CC's): the table of names; the table of reds; "Other points" 1 to 5. The patch and
    the new test file lie in scratch and the architect has not read them; what they hold
    is known only from the report.
  READ (the architect's clone at origin main 7abb9208941d87e477dd6e5c9d7d1843166e6e86):
    tests/test_codebook_review_at_open.py:158, "assert events == ["close"]" with its
    comment "# never ran: nothing was sent", in a test whose stand-in extractor appends
    "close" from its close(); tests/test_run_fault_predicate.py:73, "# every RunRefused
    member, by name, so a new one without a case fails here", :79, the line of
    rm.OllamaHostNotLoopback with its comment "# U18, R721(c)", :87–88, each member built
    as c("refused") into the file's FAULTS parameters, and :146, "assert
    subclasses(rm.RunRefused) == RUN_REFUSED_MEMBERS";
    tests/test_u30_cloud_interrupt.py:197, "base = cli.CloudExtractorBase(str(db_path),
    str(spec_path))"; scripts/run_cloud_extraction.py:59, "def _cloud_arm_names(spec,
    db_path: str) -> list[str]:", called at :75 and nowhere else under engine/, scripts/
    or tests/; tests/test_cloud_extraction.py:47–50, the fixture test_db, which copies a
    backup database; engine/cloud/schema.py, whose schema text declares codebook_hash and
    codebook_sha256 on cloud_extractions and whose init_cloud_tables adds them to a table
    that lacks them.
  INFERRED — BLOCKING (verified at the resume's R0, before anything is applied; false =
    STOP): the patch and the new test file in scratch are at the sha256 values the report
    gives, and the patch applies to HEAD with no reject.

R858(a) — The stop is correct, the third of 12an, and it is the stop the brief ordered: a
  red that fits both the coupled list and the regression list is not classed by CC. No
  fault of CC's and no error of the architect's is counted for it; the brief's regression
  list was written without the two tests read, which the READ above now holds. I4 held
  (sixteen functions and no fixture measured; the four more of (m1) an artifact of the
  observer, as reported), and E1 held. The count for 12an: three stops; no pause; two
  architect's errors.
R858(b) — The edit as the report describes it is accepted to go on, with its names:
  CloudSendOutsideRun, check_cloud_send, opening_refusals, spec_source, CloudTablesMissing,
  pending_papers and arm_progress. send's three tests of the run id are gone with the
  check that makes them unreachable. The read paths return nothing on success, as now,
  and 2 on a refusal, and main returns that value.
R858(c) — The two reds are coupled tests of R855's own design and are rewritten, each in the
  one place named and no further. Red A: in tests/test_codebook_review_at_open.py's
  test_run_cloud_extractions_run_arm_refuses_before_any_row_or_send, the assertion on the
  stand-in's events becomes that the list is empty, its comment saying that run_arm
  refuses before an extractor exists and naming R855(b)(2); the test's other assertions
  stand. Red B: in tests/test_run_fault_predicate.py, the new refusal class joins
  RUN_REFUSED_MEMBERS on a line of its own in the form of the U18 and U19 lines, naming
  U35 and R855(b)(1); nothing else of that file changes. It must be constructible from
  one message string, as every member there is.
R858(d) — The four points. (1) The fixture test_db of tests/test_cloud_extraction.py gains
  one call of init_cloud_tables on its copy, with a comment that the backup's cloud
  tables are in an older shape and that the constructor no longer changes them (R855(b)(4));
  nothing else of the fixture changes; (m2) is then one site. (2) The helper _pending of
  tests/test_u30_cloud_interrupt.py builds the base class from engine.cloud.base, its own
  import; the script holds no import it does not use. (3) No function of the script is
  left uncalled: _cloud_arm_names keeps its name, takes the open read-only connection in
  place of the path, and is the one place its query lives, called by the read path that
  needs it; the small helper that opens the read-only connection for the two read paths
  stands. (5) is (b)'s last sentence.
R858(e) — Point 4 is not taken into this unit. R855(b)(4) stands as ruled: the constructor
  refuses a database that lacks either cloud table, and does not judge the shape of a
  table that is there. A database whose cloud tables are in an older shape therefore
  fails, inside a recorded run of an enabled arm, at the first store after one provider
  call, as a run fault, where before U35 the constructor altered it outside any
  migration. Live has the current shape, and a database fresh from the migrations has it.
  The case is carried to the closeout beside row C10 as a candidate under R509, the PI's
  to class: a constructor that also refuses a cloud table lacking a column the schema
  text declares, with what would bring such a database to the current shape.
R858(f) — The gate's counts. E3 of the 12an-U35B brief reads: collected 3,743 + N + K,
  selected 3,726 + N + K, passed 3,725 + N + K, where N is the new file's collected ids
  and K the ids that the new member adds to tests/test_run_fault_predicate.py's
  parameters, each read from the collection; no existing id is removed or renamed.
R858(g) — The numbering. This ruling is R858 and is transcribed, after R856 and R857, at the
  next item 0 after this build's. The plan after this build still ends at R855. This
  ruling states no standing rule.
===== END r858.txt =====

================================================================================
SECTION 2 — RESUME [evidence-engine 12an-U35B-R3] under the ruling above, in this block
================================================================================

Same session, same task, same scratch directory (~/scratch/12an-u35b/). MACHINE: DGX,
~/projects/evidence-engine. Everything of 12an-U35B and of its two resumes stands but
what R0–R6 below change; where this resume and an earlier one disagree, this one
governs. If this block as pasted does not end with the line STOP-12AN-U35B-R3, it
arrived cut off: write nothing and say so.
TIMING: the PI's message carrying the stop report is stamped Monday 2026-12-14 11:41
America/Los_Angeles (UTC−08:00), which is 19:41 UTC on Monday 2026-12-14; this resume was
written after it. 12an-U35B's TIMING stands, its two-hour rule read at R1 below in place
of 2c; every opening is read from date -u.

R0. date -u. The state, verified and printed: evidence-engine HEAD
    7abb9208941d87e477dd6e5c9d7d1843166e6e86, clean, level, one worktree; the six hashes
    of 12an-U35B's R3 unchanged; no tests/test_u35_cloud_opt_in.py; claude-config at
    60fbf0e88aadd82ad8637b63df672b937e5b59a8 or an accepted descendant, its status
    printed whole; no gate-* unit loaded; fingerprint --compare IDENTICAL; the two
    earlier resume files in scratch at the hashes the stop report gives. Then the
    blocking item of R858: the whole sha256 of wip_2d/u35_wip_engine.patch and of
    wip_2d/test_u35_cloud_opt_in.py printed, each beginning as the stop report gives
    it (9954182f, 3ba11807), and git apply --check of the patch on HEAD clean. A health
    run or nightly later than 2026-12-14's that has run is read as 12an-U35B's 0j
    states. Anything else = STOP.
R1. If fewer than two hours remain before the launch bound, hold here with the tree
    clean and say so. Otherwise apply the patch and put the new test file in place,
    and show by sha256 that engine/cloud/schema.py and both transports are unchanged.
R2. The changes of R858, each quoted before and after, and no other:
    (a) R858(c), red A: the one assertion and its comment.
    (b) R858(c), red B: the one new line in RUN_REFUSED_MEMBERS.
    (c) R858(d)(1): the one call and its comment in the fixture test_db.
    (d) R858(d)(2): the helper _pending's construction and its import; the script's
        import line then names nothing the script does not use.
    (e) R858(d)(3): _cloud_arm_names takes the open read-only connection and is called
        by the read path that needs its names; no function of the script is left
        uncalled, shown by a list of the script's functions each with its callers.
    (f) The rewrites 12an-U35B's 2d already orders: each of the sixteen functions of
        2b's list (m1) given a run opened as run_arm opens it, every assertion kept;
        the test R855(d) names rewritten; the two doc lines of the first resume's R4.
    A change found to be needed that is none of (a) to (f) is not made: STOP and
    report it with its lines.
R3. R1_names_after.txt is computed again on the tree as it then stands, since the
    patch was re-applied: EXPECTED as the second resume's R1 states. The refusal
    messages of open_run's first six are shown byte-equal to HEAD's again (computed).
R4. 12an-U35B's 2f reads with R858: a red of the kinds R858(c) and (d) name is (c) and
    is the rewrite R2 made; any other red is classed as 2f states, and one that fits
    both lists is still a STOP. E3 reads as R858(f) gives it, N and K each read from
    the collection and reported. The selected runs are the new file, the 26 files,
    and the 33 other files of the stop report's second run, all green, before the
    commit.
R5. The resume file: ~/scratch/12an-u35b/brief_12an_U35B_R3.md from this whole pasted
    block, "CLAUDE CODE" through the STOP-12AN-U35B-R3 line, one trailing newline,
    written once at R0, hashed straight after, reported. At step 3 the three resume
    files are copied into 12an_U35B/ and staged with the evidence, each sha256 equal
    to its scratch source, with 2b_lists.txt, 2b_census.txt, R1_names.txt, both
    R1_names_after outputs, 2d_refusal_messages.txt, 2f_26_first_run_reds.txt and the
    patch as it was saved at the stop. Nothing is written into the tree for them
    before step 3. R856, R857 and R858 are not written to disk by this build
    otherwise.
R6. Then 12an-U35B from its 2e to its end: the pins, the selected runs, the engine
    commit, the gate as the unit gate-12an_u35b, the pushes, the evidence commit. In
    the engine commit's message and in the final report, the count for 12an reads:
    three stops (R856(a), R857(a), R858(a)); no pause. The engine commit's message
    also names what R858(e) leaves as it is: a cloud table in an older shape is not
    refused at construction.

HANDBACK: 12an-U35B's, with these added first: R0's printed state and the two whole
  hashes; R2's six changes, each before and after; R3's output; N and K; the three
  resume files' sha256, bytes and lines. Do not close INT-j12-33 and do not start U36.
  Await the next brief or ruling in this session.
  STOP-12AN-U35B-R3

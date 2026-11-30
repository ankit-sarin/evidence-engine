CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R840, PI ruling 2026-11-30 UTC; not on disk)
================================================================================

R840 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 238). The lines between the two marker lines, exclusive of the markers, are the
byte content of r840.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r840.txt: sha256 5797497f2c96f36aad7045eddf51ff0e234e4ce26e3ac3772e817210abf59d6b,
            5716 bytes, 74 lines, one trailing newline.

===== BEGIN r840.txt =====
RULING [evidence-engine 12ak-R840] — 12ak-U32B accepted; U32 landed; INT-j12-19 closes at the
  closeout's item 0; two architect's errors; the held files counted from disk at the
  closeout; the gate's 999.15 s the third member of the new series; the PI's word: close
  the session now; no standing rule
STATUS: PI ruling, 2026-11-30 UTC, session 12ak, on architect recommendation, on the PI's
  word "1" (the first of two options the architect put: close the session now) and the
  12ak-U32B final report (item 0 3e53da6736d3ecd35c989efc0fa4bb13c49c73d3; engine
  911be7809e45f22e49c8fddc0c32a8927cbbd749; evidence
  86df0870d9af5e98b241a70ab4cca9f0f8d99f8c). Transcribe at item 0 of the 12ak-CLOSE brief
  below, by transcribe_ruling.py, in the block after R839's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ak-U32B final report, quoted; wrapped lines joined): "Check: 28 of 28 on
    the dry run and again in the chain"; "Plan +174 / −1 (the INT-j12-19 row); "ends at" 192
    → 194; INT- rows 216 → 217 (E5 holds). Plan now
    10f0de43b342fe9d7f17438cb00746f1b7e3d062c569bbe75e7e4720a62f9f63, 3,705,657 B, 22,619
    lines, ends R839. Rules files untouched."; "Ledger
    b07240f3e2a885d630200f251b78e6bf6afa07b9, no foreign rows."; "The engine diff:
    anthropic_extractor.py, 13 deletions, no addition — HEAD's lines 134–146."; "E1 holds: 3
    red, 10 green on the parent; 13 passed after."; "Pins: byte-identical to
    12ak_U31B/pin_tuples_u31b.json."; "tests/test_cloud_extraction.py ran (36 passed, none
    skipped); the three named tests are unedited in name and assertion, and green.";
    "collected 3646 items / 17 deselected / 3629 selected; 3628 passed, 17 deselected, 1
    xfailed, 2 warnings; exit 0. E3 holds with N = 13."; "Ids: 13 only-gate, all the new
    file's; 0 only-ref. No phase slower by more than 10 s. No model load in the window.";
    "Wall 999.15 s, a reading, the third member of the new series. No other pytest run fell
    inside its window"; "Ledger 080af5bc9a064aca0f0032f114f8c19362b7fba7, no foreign rows.";
    "Ledger f041cffd02723248d87c17a7d0b85d8193b47b13, no foreign rows. This lane's rows now
    713; lane lines still one run at 43."; "Eight files are now held in scratch: the six
    before, plus this gate's before-snapshot and hold snapshot."
  READ (CC's): I2 and I3 as the report gives them; findings 1–5.
  READ (the architect's clone at origin main 86df0870d9af5e98b241a70ab4cca9f0f8d99f8c):
    the three hashes in STATUS in a straight chain on 0b051cf; 12ak_U32B/brief_12ak_U32B.md
    and 12ak_open/r838.txt and r839.txt equal to the architect's copies by cmp; git diff
    3e53da6 911be78 on engine/, read whole: one file, thirteen "−" lines, no "+"; git diff
    --stat 3e53da6 911be78, five files (the transport, the two architecture files, the
    test file's text, the new test file); 12ak_U32B/gate_u32b/gate_wall.txt "wall:
    999.145667205 s"; the rulings' own words on the held files: R832(f) three, R835(b) one
    more, R837(e) three more.
  INFERRED: none that a clause below rests on.

R840(a) — The 12ak-U32B final report is accepted as printed. Item 0 3e53da6 (Blocks 236 and
  237; the two ruling files and the brief file equal to the architect's copies; row
  INT-ak12-2 in its own table; the note on INT-j12-19; the rules files untouched), ledger
  b07240f. The engine commit 911be78, read by the architect: the Anthropic transport's
  empty-string step is gone, thirteen lines, the step and the blank line that closed it,
  and nothing else under engine/ changed. Ledger 080af5b. The evidence commit 86df087,
  ledger f041cff. I2 and I3 held; E1, E2, E3 and E5 held; E4 did not: the inventory
  records no line of that file and was not regenerated. U32 has landed: P1's fix units
  39, done 37.
R840(b) — INT-j12-19 closes at the item 0 that transcribes this ruling, in the record's
  CLOSED form, on 911be78, Class 3 unchanged, counted until P1 closes (R607(d)). The dated
  units line is written there.
R840(c) — Finding 1, the thirteenth line, is accepted: leaving the blank would have left
  two. Finding 2 is the architect's, the seventh error of 12ak: the brief's rule for text
  covered every comment and docstring line the edit made false, and its Touched line said
  two lines; CC followed the rule, and the third line is accepted. Finding 4: the census
  script of step 2b is committed with the closeout, into 12ak_U32B/, unedited.
R840(d) — The held files. By the rulings' own words there are three under R832(f), one more
  under R835(b), three more under R837(e) and two more here: nine. R837(e) says six and
  the report says eight. R837(e) took its figure from a report's count without adding the
  rulings' own, and that is the architect's eighth error. The closeout lists every held
  file from disk, each with its sha256, bytes and lines, and that list is the count of
  record. Whether any is published stays the PI's.
R840(e) — The gate's 999.15 s is the third member of the series on this host state, launched
  as a unit, no hold, nothing beside it. The closeout computes a figure from the three
  standard gates this state has (R835(e)), the first two carried as confounded (R677(f));
  the wrap ruling sets the band.
R840(f) — The PI's ruling, in his word: "1". Session 12ak closes: the closeout below, then
  the wrap ruling on its report. The count so far in 12ak: three stops; no pause; eight
  architect's errors, none reaching an engine file. This ruling states no standing rule;
  the session stated one, R834(b), entered at 807fe9d. The id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes this ruling, asserted by
  content.
===== END r840.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ak-CLOSE] — Close session 12ak: item 0 (R840 as the next block;
  INT-j12-19 CLOSED; the dated units line; this brief committed as pasted; no standing
  rule), then the closeout commit (the closure paragraph, the "Expected values at
  session-12al open" block, 12ak_close/'s measurements, every job run since the
  2026-11-29 pair, the band computation for the new host state, a new recount script
  and its recount, R510, retention, a new expected-nightly file, the held files listed
  from disk, the lane line drafted and not applied). Docs only. No engine edit. No
  live write. No model call. No closeout gate.
PURPOSE: Leave the record in the state the next session opens on: every fact of 12ak in
  the plan's closeout block with its evidence file beside it, the expected values for
  12al's open stated from the 12ak-U32B gate, and the band figure computed for the wrap
  ruling.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ak-U32B ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 238, the row of 1c and the dated
  line of 1d at item 0; then the closeout block and the 12al expected-values block);
  12ak_open/r840.txt; a new directory 12ak_close/ (the counterpart files, the new
  recount script and its JSON); a new directory 12ak_CLOSE/ (brief_12ak_CLOSE.md, at
  item 0); 12ak_U32B/ (one file, the census script, R840(c)); ~/scratch/12ak-close/
  (the lane line draft, the recount clone and scratch); the claude-config ledger; git
  push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/, the codebook, docs/architecture/, CLAUDE.md, docs/inventory/, the
  tools (no gate and no unit is launched); the id list, the glosses file and
  STANDING_RULES.md (not one byte, R840(f)); 12aj_close/, 12ak_open/'s existing files
  and every earlier directory under docs/session-reports/, read, never rewritten, the
  one file into 12ak_U32B/ apart; the lane lines in the primers, drafted to scratch and
  applied only by the wrap ruling; review.db, mode=ro instruments only; ollama.service
  and the health job, read only; every entry under ~/scratch but ~/scratch/12ak-close/,
  read only — the held files hashed where they lie and not copied or quoted, every
  clone left as it is, no git command inside a clone this step did not make.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path.

FORM (R784(g)(iv)): 12aj_CLOSE/brief_12aj_CLOSE.md (sha256
  8faf13e4c8f20c4e56f471229ee52fd8c93150f510fca96c2be55718402ca937, 444 lines), Section
  2, is this brief's form, with the forms it names in turn, read whole before anything
  is composed, and the 12aj closeout it produced
  (478dc256bc9a932e67d1f0dad59d17859cd80fc8: the closure and the "Expected values at
  session-12ak open" block; 12aj_close/'s twenty-two closeout files) as the worked
  example. Session 12aj landed no unit and moved no row. This one landed two units,
  opened two rows, closed four and entered one standing rule. For what that changes —
  a new recount script, the units and rows in the closure — the form is
  12ai_CLOSE/brief_12ai_CLOSE.md (sha256
  a1b8218a3d80f60e81cb7845bafe56c632886974db7d02917bf1bc5b2c468a5b, 420 lines) and the
  12ai closeout dccc546155da11777916522882691e6aea9af817 with 12ai_close/. This brief
  states only what differs. Where the forms and this brief differ, this one governs;
  where a form names a 12aj or 12ai source, the 12ak source listed below takes its
  place. A step of the form with no 12ak source is reported as not done, with its
  reason. Item 0's model for one block with rows closed and a dated units line is this
  session's cdcec111b8de08ee7889e12e7339256014ae6e41 (Block 235), with
  ~/scratch/12ak-u32a/'s block file and its corrected check.

TIMING: the PI's message carrying his word is stamped 16:20 Pacific on Sunday
  2026-11-29, which is 00:20 UTC on Monday 2026-11-30; this brief was written after
  it. Valid outside the day's window (R812(a)); the next opens at 09:00 UTC on Monday
  2026-11-30. The clock is read before each commit. If it reaches 08:45 UTC before a
  commit, hold with the work on disk uncommitted and resume in this brief after 10:35
  UTC; say so. A hold changes what 2b reads: the 2026-11-30 jobs will then have run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12ak-U32B final report, as R840 quotes it): HEAD
    86df0870d9af5e98b241a70ab4cca9f0f8d99f8c, parent
    911be7809e45f22e49c8fddc0c32a8927cbbd749, clean, level; claude-config at
    f041cffd02723248d87c17a7d0b85d8193b47b13 or an accepted descendant (R663(b) as
    R834(b) reads it); the gate 12ak_U32B/gate_u32b/, 3,628 / 1 / 17 on 3,646 / 3,629,
    launched as a unit, no hold.
  READ (the architect's clone at 86df087, 2026-11-30, after the PI's message; re-read on
    the box):
    R1. The plan: sha256
        10f0de43b342fe9d7f17438cb00746f1b7e3d062c569bbe75e7e4720a62f9f63, 3705657 bytes,
        22619 lines; last line "The decision log in this file ends at R839."; last block
        237; 194 lines begin "The decision log in this file ends at R". "Expected
        values at session-12ak open" starts at plan line 6239 and "## Decision log" is
        at 6279.
    R2. Rules files at HEAD: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b; the id list
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619; the glosses
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e. They changed
        once in 12ak, at 807fe9d ("A R834(b)", one gloss, the regeneration); at the
        open they were d56dbdae…e3ff, a28da061…5257 and 7f7374b2…72ed.
    R3. The session's commits, git log 478dc25..HEAD, ten: 9bd5f2c, 1fb1929, 807fe9d,
        9cf683d, c42c882, cdcec11, 0b051cf, 3e53da6, 911be78, 86df087. Two are engine
        commits, 9cf683d (U31) and 911be78 (U32). The session opened on
        478dc256bc9a932e67d1f0dad59d17859cd80fc8, the 12aj closeout. git diff --stat
        478dc25 HEAD on docs/session-reports/tools is empty; on engine tests scripts
        analysis review_specs it reads "5 files changed, 778 insertions(+), 27
        deletions(-)"; from 977c499, "25 files changed, 2066 insertions(+), 389
        deletions(-)"; from f4a5586, "106 files changed, 8645 insertions(+), 704
        deletions(-)"; from 911be78 it is empty. CLAUDE.md changed once, at 807fe9d
        (two lines removed, R836(b)).
    R4. The session's rulings: 12aj_close/r833.txt (made at the 12aj wrap, transcribed
        at 12ak-OPEN); 12ak_open/r834.txt to r839.txt on disk; R840 in Section 1. One
        stated a standing rule: R834(b).
    R5. Six-cell "| INT-" rows in the plan: 217 (215 at 478dc25). Opened in 12ak:
        INT-ak12-1 and INT-ak12-2. Closed in 12ak: INT-j12-18, INT-ak12-1 and INT-l12-2
        (on 9cf683d); INT-j12-19 closes at this item 0 (on 911be78). U31 and U32
        landed. Row INT-j12-19 is plan line 653, six cells (:1462 is not the target).
        The last dated units line is 12ak-U32A item 0's, at plan :942: fix units 39,
        done 36, rows 290.
    R6. 12ai_close/recount_12ai_close.py (sha256
        6f8595520de10e9df3988f3fbad30a248bb89d1ba5a74bcf6684b35401d5d3a0), whose own
        expectation no longer holds since rows and units moved.
    R7. gate_wall.txt reads "wall: 1134.027015536 s" in 12ak_open/gate_12ak_open/, "wall:
        1144.806980775 s" in 12ak_U31B/gate_u31b/ and "wall: 999.145667205 s" in
        12ak_U32B/gate_u32b/, which also holds collected_ids.txt (3,629 ids, sha256
        4d48f6ba567f40fa8e4444066e0ee0cb1bf8c1d5e7c23b3383260a36365eddcf) and
        durations_12ak_u32b.txt. Their gate.log lines read 3601, 3616 and 3629
        selected.
    R8. 12aj_close/ now holds 51 files: the closeout's twenty-two, r833.txt,
        lane_line_12aj.txt and the job reads of 2026-11-23 to 2026-11-29. It holds
        lane_line_12aj.txt (the lane line's form), host_state_close.txt,
        expected_nightly_20261123.md (the expected file's form) and
        retention_close.txt (the retention file's form, the one the open check reads).
    R9. The held files, as the rulings name them: three under R832(f)
        (~/scratch/12aj-open/between_sessions_read.txt, ~/scratch/12aj-u31r/crontab_l.txt
        and timers.txt); ~/scratch/12ak-open/hold_snapshot.txt (R835(b)); three under
        R837(e) (~/scratch/12ak-u31b/hold_snapshot.txt and the two host snapshots of
        its gate_u31b/); two under R840 (~/scratch/12ak-u32b/hold_snapshot.txt and
        gate_u32b/host_snapshot_before_gate.txt). That is nine by the rulings.
  INFERRED — BLOCKING (verify before anything downstream; false = STOP):
    I1. The engine tree is unchanged since 911be78.
    I2. transcribe_ruling.py --append only appends.
  INFERRED — expectation (report a mismatch, continue with the measured value):
    E1. The new recount reads 291 rows (95 / 59 / 137, 0 unclassed) and the dated
        lines' fix units 39, done 37; R510 for 12ak is in 2 (INT-ak12-1, INT-ak12-2),
        out 0, the six-cell INT- rows 215 at 478dc25 and 217 at the item-0 commit.
    E2. The band computation, from the three standard gates this host state has — the
        12ak-OPEN gate 1134.03 (confounded, R835(e)), the U31B gate 1144.81
        (confounded, R837(d)) and the U32B gate 999.15, each read from its
        gate_wall.txt — gives a mean of 1092.66 s and, rounded inward, 984–1201 s. The
        new series has three members; the series of forty-eight closed with the old
        host state.
    E3. The diff stats as R3 gives them.
    E4. Retention 23 MATCH / 0 MISMATCH by file sha256, none opened, no new entry.
    E5. The fingerprint IDENTICAL; dbchecks_close.txt, pin_tuples_close.json and the
        codebook and spec hashes byte-identical to 12aj_close/'s.
    E6. Read before 07:00 UTC on 2026-11-30, no job has run since the 2026-11-29 pair.
        Read after 10:35 UTC, the 2026-11-30 pair has: a light check, and a nightly on
        a HEAD whose engine tree is 911be78's, at the U32B gate's counts.
    E7. One of the host's four band values differs from 12aj_close/host_state_close.txt's:
        libsqlite3-0, as R835(e) records. The other three are equal.
    E8. Nine held files are found where R9 names them.

CONTRACT (the forms' steps, with these 12ak terms; evidence under ~/scratch/12ak-close/):

  STEP 0 — Pre-check, as the form's: HEAD and parent proved by git cat-file -e
    <hash>^{commit}; clean; fetch; 0 0; one worktree. R1, R2, R5, R8. claude-config: the
    MEASURED commit or an accepted descendant, level, every commit past f041cff
    classed; the five lane lines one run by content (R834(b)), the position a
    reading; a pending foreign row carried and named. I1. No gate-* unit loaded.
    Fingerprint --compare IDENTICAL. Mismatch = STOP.

  STEP 1 — Item 0 (the model quoted before composing; the check written for this brief,
    R794(i), in the form of the model's corrected check: every place found from HEAD's
    lines and the staged diff's hunks, no line number written as a literal, R742(b)).
    1a. 12ak_open/r840.txt from Section 1, one write, hashed straight after against
        Section 1's hash. A mismatch = STOP (R738(b), R739(b)).
    1b. block238.json in the model's key set: tag R840; made_by PI; made_date
        2026-11-30; session 12ak; item "item 0 of the 12ak-CLOSE brief"; sentence
        model, followed "12ak-CLOSE brief"; transcribed = the commit's UTC date
        (R775(a)); report as R840's STATUS names it, whole — the PI's word and the
        12ak-U32B final report with its three hashes, in backticks, in Block 235's
        form; prev_ends R839; "beside" composed by CC in the model's words for what
        this commit carries. Render, compare the element order with the model's, then
        --append.
    1c. INT-j12-19 closed (R840(b)) on its six-cell row of R5, in the model's CLOSED
        form on 911be7809e45f22e49c8fddc0c32a8927cbbd749, labelled in the record's
        form with this item 0 and R840(b) named (R735(c)); class and package
        unchanged; what was delivered, between the markers:
        ----- BEGIN delivered, INT-j12-19 -----
        the Anthropic transport's empty-string step is removed (R839(b)), so both transports hand the store the parser's spans unchanged. The entry's acceptance test, `test_both_transports_store_the_same_response_identically`, is a pin, green on the parent and in the gate; the two fail-first cases of `tests/test_u32_cloud_transports_agree.py` — the spans handed to the store for an empty value, and the span the Anthropic transport returns for one — were red on the parent and are green in the gate (`12ak_U32B/b0_parent_acceptance.txt`, `12ak_U32B/gate_u32b/`). The row's finding had not been true since U28 (`24ce26b`).
        ----- END delivered, INT-j12-19 -----
    1d. The dated units line, in the model's line's form and directly after it,
        labelled with this item 0 and R840(a) named: U32 landed at 911be78; INT-j12-19
        CLOSED on it and counted until P1 closes; P1's fix units 39, done 37 (U01–U32,
        U37–U41); the row counts and the rows in and out computed from the plan after
        1c by the method the model's line used, not from this line.
    1e. The brief file (R784(g)(v)): 12ak_CLOSE/brief_12ak_CLOSE.md from this whole
        pasted block, "CLAUDE CODE" through the STOP-12AK-CLOSE line, one trailing
        newline, written once; sha256, bytes and lines straight after the write,
        reported.
    1f. The item-0 check, as the model's with these terms: the last line "…ends at
        R840." once; the plan's "−" lines one per closed row, one row named,
        computed and matched to that row and to nothing else; the plan equal to HEAD's
        with that row replaced, the dated line added and Block 238 appended, nothing
        else (computed); every earlier "ends at" line kept; six-cell INT- rows 217
        before and after; r840.txt equal to 1a's; the three rules files at R2's hashes
        and unstaged; the staged set exactly the plan, r840.txt and the brief file.
    1g. <check> && <commit>, one line; then fingerprint, push, level and the ledger row
        as the form's 1f; the ledger message built from the diff.

  STEP 2 — The closeout commit, every element in the forms' order, each with its file
    under 12ak_close/ in 12aj_close/'s counterpart name; a name with no 12ak source is
    listed as not written, with the reason.
    2a. Measurements as the form's 2a, dated names carrying the read's UTC date.
        Differences: the diff files are diff_engine_since_478dc25.txt,
        diff_since_977c499.txt and diff_since_f4a5586.txt (E3), none of them empty; no
        tools diff file is written, the tools being unchanged (R3), and the closure
        says so; collected_ids_12ak_close.txt is a copy of
        12ak_U32B/gate_u32b/collected_ids.txt and durations_12ak_u32b.txt a copy of
        that gate's durations file, each cmp equal to its source, the ids also set
        against 12aj_close/collected_ids_12aj_close.txt with the only-ref and
        only-gate ids listed, read from the comparison and not from this line;
        dbchecks, pins and the codebook and spec hashes compared with 12aj_close/'s
        (E5); the host state with E7 and the form's readings, the libsqlite3-0 value
        and its dpkg date among them. retention_close.txt in
        12aj_close/retention_close.txt's form: before it is staged, the open check's
        retention reader's rule is applied to it by a helper and the lines it would
        take are counted: EXPECTED twenty-three, three tokens each, and no other.
        Another count = STOP before the closeout commit.
        held_files_close.txt, new (R840(d)): every held file found at R9's paths, and
        any other file under ~/scratch/12a[jk]-*/ that a ruling or a report of this
        session names as held out, each with its path, sha256, bytes and lines, by
        sha256sum and wc where it lies; nothing of a file's content; the count
        computed from the list (E8). The paths are this lane's own scratch paths and
        are written as they are.
    2b. The jobs (E6): every health job and nightly run after the 2026-11-29 pair and
        before this read, read as 12ak-U31B's step 0j read 2026-11-29, their files
        into 12ak_close/ in 12aj_close/'s names for a date. A nightly found is read
        against the gate of the engine tree it ran on, its HEAD found by the reflog
        method: on 911be78's tree, 12ak_U32B/gate_u32b/ (counts and ids).
        12aj_close/expected_nightly_20261123.md no longer governs, the tree having
        changed at 9cf683d and at 911be78; the jobs paragraph says so, and which file
        governs from here (2e). A nightly that does not match its tree's gate = STOP
        before the closeout commit, both values reported.
    2c. The recount (E1): rows and units moved in 12ak, so a new recount script is
        written, 12ak_close/recount_12ak_close.py, in recount_12ai_close.py's form and
        by the chain the 12ai closeout used (its baseline the committed
        12ai_close/recount_12ai_close.json; the model quoted first; the tables "L
        (12ak additions, R836)" and "L (12ak additions, R839)" read as the model reads
        its own session's table), run in a scratch clone made under
        ~/scratch/12ak-close/ on the plan at the item-0 commit; its JSON committed
        beside it. r510_12ak.txt in r510_12aj.txt's form, computed at 478dc25 and at
        the item-0 commit, naming the rows in and out. A row count other than 291,
        dated lines other than 39 / 37, or R510 other than in 2, out 0 = STOP before
        the closeout commit, both values reported.
    2d. band_computation.txt in 12aj's form, for the new host state: the three inputs
        of E2, each with its evidence path, its gate_wall.txt value, how it was
        launched (a user unit, all three), the test count it ran (R7) as a reading,
        and its concurrent jobs as its ruling names them — where a gate's snapshot is
        a held file it is not quoted, and the ruling's words stand in (R835(e),
        R837(d)); the first two marked confounded; mean, ×0.9, ×1.1, the inward
        rounding, the figure. Beside it, as readings: the same computation on the one
        gate with nothing beside it; and the nightlies' durations on this host state,
        each read from its committed file. Then the two series: the forty-eight of
        the old host state, closed, listed as 12aj's file lists them; the new one's
        three. "A figure, to be set by the wrap ruling; no band is in force on this
        host state (R835(e))".
    2e. A new expected-nightly file, 12ak_close/expected_nightly_<the read's UTC
        date>.md, in 12aj_close/expected_nightly_20261123.md's form, from the U32B
        gate: it governs each nightly on a tree equal to 911be78's (R749(b)), the
        first being 2026-11-30's. Before it is staged, the open check's nightly
        reader's pattern and lookups are applied to it by a helper and the five
        values printed; a lookup that finds nothing = STOP before the closeout commit.
    2f. The lane line, ~/scratch/12ak-close/lane_line_12ak.txt, in
        12aj_close/lane_line_12aj.txt's form: its five "−" lines are this lane's five
        lane lines in ~/claude-config/primer.md as they stand, found by content as one
        run (R834(b)) and taken from primer.md itself; its five "+" lines carry 12ak's
        sources — HEAD the closeout commit (filled after 2h's commit, so the file is
        written last, is not in the commit, and is pasted whole in the report), the
        plan's sha256, bytes and lines, the decision log ending R840 (R841 at
        12al-OPEN's item 0), and the session's summary: two fix units landed, U31
        (the cloud response parser no longer writes a value the model did not give,
        9cf683d) and U32 (both transports hand the store the parser's spans
        unchanged, 911be78); fix units 39, done 37; rows 291; one standing rule,
        R834(b); three stops, no pause; three gates and the band figure for the new
        host state; pins unchanged; no live write; the held files, their publication
        the PI's; the next steps — 12al-OPEN, then U33's Phase A, then U34–U36. Each
        "+" line read whole after writing, every word separated from its neighbour and
        its code marks paired. Not applied.
    2g. The closeout block and "Expected values at session-12al open", placed after
        the 12ak expected-values block's last line and before the decision-log section
        (the position read and matched, R1), in the 12aj block's element order with
        12ak's content, the units and rows in the 12ai block's manner:
        — the closure paragraph (opened on 478dc25; this CC session's id and times
          read from the record; no interim session);
        — the briefs in order — 12ak-OPEN and its resumes R1 and R2, 12ak-U31B,
          12ak-U32A and its resume R1, 12ak-U32B, this closeout — each with the ruling
          at its item 0 or carried in it and its committed file's sha256 as the
          rulings record its match with the architect's copy;
        — the commits in order from git log 478dc25..HEAD with their ledger commits;
          the diff lists;
        — the rulings R833–R840 one line each (R833 made at the 12aj wrap and
          transcribed at 12ak-OPEN);
        — the units: U31 landed at 9cf683d and U32 at 911be78, each with its Phase A
          read-out, its design ruling, its acceptance file and its gate;
        — the rows: opened INT-ak12-1 (Class 1 conditional, P1) and INT-ak12-2 (Class
          3, P7); closed INT-j12-18, INT-ak12-1, INT-l12-2 and INT-j12-19; INT-ak12-2
          open;
        — the standing rule: R834(b), the lane lines read by content, entered at
          807fe9d with the regeneration's counts as that item 0 recorded them;
        — the stops, listed from the rulings (three: R834(a), the architect's;
          R835(a), on the brief's own line; R838(a), CC's), the pauses (none), and the
          architect's errors as the rulings count them (eight, R840(f)), each in its
          ruling's words;
        — the tools paragraph (no tools change; one regeneration of the standing-rules
          file; the tools items carried, and joining them: launch_gate.sh's host
          snapshots listing other lanes' jobs by command line (R837(e)));
        — one paragraph for the open: the stop on the lane lines' position and R834;
          the stop on the hold snapshot and R835; the six nightlies and the health
          jobs read; the gate confounded;
        — one for the host: libsqlite3-0's change on 2026-11-28, what was measured on
          the new library (R835(e), (f)), the old series closed, the new one begun;
        — one for U31: R828's design as built, the read of the diff (R837(a)), the
          fifteen ids and their parent run, the gate; what U31 does not fix, from its
          brief's OUT OF SCOPE;
        — one for U32: the read-out's blocking answer in its own words; the PI's two
          decisions (R839(b), (c)); what was built; R839(d)'s reading beside
          INT-ae12-2;
        — one for what is held and not published: held_files_close.txt's list and
          count, and why (R826(e), R829(d), R835(b)); CLAUDE.md's two lines removed
          (R836(b)); what is owed between lanes, read from R836(f);
        — "Carried forward": U33's Phase A, then U34–U36; INT-ak12-2 (P7); INT-ai12-2;
          INT-ae12-2 with R839(d)'s reading; R819(k)'s read-out; the tools items;
          R807(d)'s first and third items; the held files; the items the 12aj closure
          carried that 12ak did not touch, read from that closure and listed; the
          cross-lane readings for dgx-infra (the model load of 2026-11-28, the pytest
          runs inside two gates' windows, the two NV_ERR_NO_MEMORY lines of the
          2026-11-29 sweep, the lane-model list);
        — the gates table (three: 12ak-OPEN, U31B, U32B, with the files each has in
          the record); the band paragraph; the jobs paragraph (2b, 2e); the recount
          paragraph; retention; ledger; counterpart files; the host; live; "Session
          12ak closed. Next: session 12al, fresh.";
        — then the 12al expected-values block in the 12ak block's form, with these
          differences: the references are collected_ids_12ak_close.txt and
          durations_12ak_u32b.txt; the gate's counts 3,628 / 1 / 17 on 3,646 / 3,629;
          the engine tree unchanged since 911be78; the band figure of 2d, with "set
          by the wrap ruling"; the nightlies per 2e's file, with whatever 2b read;
          the health jobs as readings in their two forms, the next Sunday named from
          the calendar on the box, the count of NV_ERR_NO_MEMORY lines this boot as
          2a reads it; Ollama's service start, MainPID and keep-alive as readings
          from 2a; the host's four band values as 2a reads them; "The decision log in
          this file ends at R840" and R841, the wrap ruling, at 12al-OPEN's item 0;
          the rules files' three hashes (R2); standing rules stated in 12ak: R834(b);
          claude-config checked by the lane lines' content and not their line numbers
          (R834(b)); the recount by 12ak_close/recount_12ak_close.py (291; 39 done
          37); the retention file in the form the open check reads; the pins file;
          the diff list of R3; this session's scratch directories, each named from
          ~/scratch's listing (the 12ak-* entries), the clones under them named and
          left as they are beside the eight; the held files by held_files_close.txt,
          each hash written in full; 12al's first items — 12al-OPEN, then U33's Phase
          A.
        Every figure from a file in 12ak_close/ or an evidence directory, named beside
        it; nothing from this brief's text where a file exists.
    2h. The closeout check and commit as the form's 2h, with these terms: the last
        "ends at" line "…ends at R840." once; the staged set exactly the plan,
        12ak_close/ and 12ak_U32B/census_u32b.py (a copy of
        ~/scratch/12ak-u32b/'s, sha256 equal before and after, R840(c)); the rules
        files, 12aj_close/ and every earlier directory unchanged, that one file
        apart; no file staged that holds a path of another lane's worktree or home
        folder (the scan of 12ak-U31B's step 3; a file that holds one is held out
        and reported); the message in 478dc25's form. Then 2f's lane line completed
        and pasted whole in the report.

ACCEPTANCE GATES: the forms' G1–G3 with these terms — I1 held; item 0 one commit that
  passed 1f in one chain with r840.txt at its hash, Block 238 by the tool, INT-j12-19
  CLOSED and the dated line written; the closeout commit with every element of the 12aj
  block present in order with its 12ak source and the units, rows and standing rule as
  2g lists them, every counterpart file written or listed as not written with its
  reason, the new recount at E1 or stopped, the retention file passing the reader's
  rule at twenty-three or stopped, the new expected-nightly file passing its reader or
  stopped, any nightly found matched to its tree's gate or stopped, the band computed
  from the files, the held files listed from disk, E2–E8 held or reported, the check
  passed in one chain; both pushed, level, fingerprint IDENTICAL; ledgers; the lane
  line pasted whole, not applied.

OUT OF SCOPE: the wrap ruling (R841: the band set, the lane line approved and applied,
  the stops counted — after this report); U33; any engine, test, script,
  docs/architecture, CLAUDE.md or tools edit; any gate or unit; removing or publishing
  anything from ~/scratch; the tools items; /wrap, /exit and the archive (after the
  wrap ruling).

CONSTRAINTS (task-only): no model call, no provider call, no live write, no sudo; a count
  arrived at by eye is INFERRED, the computed value given with its command; every figure
  in the block beside its file; a check that reads a diff or a file line by line is
  shown what it does with an empty line and with a header line before it is run; a
  departure from a value this brief gives is reported before the check that uses it is
  run (R835(d)); where this brief or its forms describe a tool or record, the record
  governs and a difference is a finding (R732(a)).

FINAL REPORT FORMAT: the form's — (0) pre-check table; (1) item 0; (2) the closeout: the
  measurements with their values, each job read with the gate it was set against, the
  recount script's expectations and output, the retention file's reader count, the
  expected-nightly file's five reader values, band_computation.txt verbatim, the new
  expected-nightly file verbatim, held_files_close.txt verbatim, the check verbatim,
  chain, hashes, fingerprint, ledgers, the plan's sha256, bytes and lines, the two
  blocks' line ranges in the plan (the blocks themselves need not be pasted, being
  committed), the lane line verbatim with its sha256, bytes and lines and its fifth "+"
  line quoted whole; (3) every place this brief's FORM clause left a choice, and the
  choice made; (4) contradictions and findings, numbered, each with its quoted line;
  (5) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 or I2 false, a 1a mismatch, or a check
  failure or crash at 1f = STOP before the item-0 commit. A recount or R510 off E1, a
  retention file the reader's rule does not read as twenty-three, an expected-nightly
  file its reader cannot read, a nightly that does not match its tree's gate, or a
  check failure at 2h = STOP before the closeout commit, the work on disk reported. An
  expectation mismatch (E2–E8) is reported and the closeout continues with the measured
  value in the block. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line, do not run /wrap, do not start
  12al or U33. Await the wrap ruling in this session.
  STOP-12AK-CLOSE

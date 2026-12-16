CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R861, PI ruling 2026-12-16 UTC; not on disk)
================================================================================

R861 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 259). The lines between the two marker lines, exclusive of the markers, are the
byte content of r861.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r861.txt: sha256 08713e713e0ace9d789b659876b4e850d7e7c29319a2cbd2ace68746fba94948,
            10212 bytes, 124 lines, one trailing newline.

===== BEGIN r861.txt =====
RULING [evidence-engine 12ao-R861] — 12ao-OPEN accepted; session 12ao is open; the gate's
  1114.82 s inside the band and a clean member of the series; the names in the Ollama
  service's environment read, and the 12an file's wording holds; the health log's
  Environment line a reading; three items carried with the PI and not ruled; the PI's
  words: "after its report, U36's Phase A (12ao-U36A)"; no standing rule
STATUS: PI ruling, 2026-12-16 UTC, session 12ao, on architect recommendation, on the PI's
  words "after its report, U36's Phase A (12ao-U36A)" and the 12ao-OPEN final report (item
  0 b50ec7c401501d74b360206832499fcb81e50c44; evidence
  b6c76ba81d6d073421c06db8bce418c13262503e). Transcribe at item 0 of the 12ao-U36A brief
  below, by transcribe_ruling.py, in the block after R860's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ao-OPEN final report, quoted; wrapped lines joined): "Session 12ao's open
    finished without a stop. Item 0 is b50ec7c and the evidence commit is b6c76ba; both
    repositories are pushed and level, and the database fingerprint was IDENTICAL before
    and after each push."; "Both hashes in V1 were proved. HEAD is 3f0c711 with parent
    8807b7b, and git log 3f0c711..HEAD is empty."; "git status --porcelain, whole: ??
    skills/.trash/."; "This lane has 742 ledger rows."; "Its five "+" lines match primer.md
    in exactly one place, starting at line 43. None of its "−" lines is present."; "No
    session of this lane falls between its last entry and this open."; "The full sweep
    runs only when date -u +%u is 7, at 07:00 UTC. I5 holds."; "D15: the names, in the
    order read, are PATH, OLLAMA_KV_CACHE_TYPE, OLLAMA_MAX_LOADED_MODELS,
    OLLAMA_NUM_PARALLEL, OLLAMA_FLASH_ATTENTION and OLLAMA_KEEP_ALIVE. That is 6 names, 5
    of them beginning OLLAMA_. No environment file is named. E11 held."; "(viii) All 14
    rows (10 held files plus 4 lane-model reads) are equal to R15's."; "Matches line for
    line on 12f9437 (tree equal to 43c0fa3's); ids 3789, 0/0; journal window empty; lock
    unchanged"; "The nightly's pytest time was 1110.92 s, beside the 1111.71 s of the gate
    of record."; "NV_ERR_NO_MEMORY lines this boot are still 3."; "E10: no model was loaded
    after 12an's last entry."; "It is byte-identical to the copy in ~/scratch/12an-close/.";
    "The plan: numstat +138 / −0, equal to R6's 138. "Ends at" lines went from 214 to 215,
    "*Dated " lines stayed 30, and six-cell INT- rows stayed 217. The plan is now
    a9275bac…17ae, 4,153,757 B, 25,661 lines."; "The brief file:
    f6caeaed6cd04bcac7641101b2279155a4f74b1fe5d3ba7fb326d56de9ec6a07, 66,462 B, 884 lines.";
    "Nothing was taken out. The dry run and the real run both passed with identical
    output."; "Ledger: 097efb1, parent 3f0c711. It carries one row of this lane and no rows
    of another lane; the only staged name was PROJECT_LEDGER.md."; "3b, the open check: exit
    0, RESULT: PASS."; "3c, the recount: exit 0; 291 rows (95 / 59 / 137 / 0); 40 with 39
    done; expected_holds true."; "3d, R510: 217 at 12f9437 and 217 at b50ec7c, in 0, out 0,
    no class or package move."; "Hold: not needed. The snapshots before and after name only
    surgical-cv's uvicorn (pid 1261861)."; "Wall time was 1114.82 s, inside 960–1172 s. Ids
    0/0, no phase slower by more than 10 s, and all nineteen file names are present."; "The
    window: only the launcher's own GET reads, no model load. 07:00 is outside it, so E12
    does not apply."; "Over the 27 files to stage, the read found no path of another lane
    that the record does not already hold, so no file was held out."; "Commit: b6c76ba,
    parent b50ec7c, 27 new files (+13,860)."; "Ledger: 7459423, parent 097efb1, one row of
    this lane, no foreign rows."; "The temp root holds 4,632,186,267 B."; "The health job's
    dated log carries that same line with its values"; "My 0a read also printed that log's
    head to the session."; "Step 1 ran at 06:12, before 07:00, so that run was not on
    disk."
  READ (CC's): the step-0 section and its I5 line; the D14 lists; findings 1 to 5.
  READ (the architect's clone at origin main b6c76ba81d6d073421c06db8bce418c13262503e): the
    two hashes in STATUS in a straight chain on 12f9437; 12ao_open/brief_12ao_OPEN.md and
    12an_close/r860.txt equal to the architect's copies by cmp; the plan's sha256
    a9275bac21f3e498435d0949483e2d1a97887f44425a2f7fee8f4850e45817ae, 4153757 bytes, 25661
    lines, last line "The decision log in this file ends at R860."; Block 258's header, one
    sentence, at :25525; git diff --numstat 12f9437 b50ec7c listing four files, the plan
    "138 0"; git diff --stat b50ec7c b6c76ba, "27 files changed, 13860 insertions(+)"; the
    three rules files at the hashes the 12ao-OPEN brief's R3 gave; git diff --stat 43c0fa3
    HEAD on engine tests scripts analysis review_specs, empty;
    12ao_open/gate_12ao_open/gate_wall.txt, "wall: 1114.816801275 s"; that directory's
    host_snapshot_before_gate.txt and host_snapshot_after_gate.txt, each naming one
    concurrent job, a uvicorn process of another lane, pid 1261861, started 2026-12-11
    17:42:46, the pid 12an_open/hold_snapshot.txt names; its temp_root_after.txt, whose
    entries are pytest-217 (last changed 2026-12-14 20:32:36), pytest-218 (2026-12-15
    09:18:34) and pytest-219 (2026-12-16 06:33:46), the link pytest-current pointing to
    pytest-219 from 06:15:15, and whose size line reads "4664004174";
    12an_close/nightly_20261215.txt, "so the 2026-12-15 09:00:01 UTC run read 12f9437's
    tree"; 12ao_open/between_sessions_read.txt, "assignments: 6 ; beginning OLLAMA_: 5 ;
    tokens without =: 0", with no value in D15's lines; 12an_close/health_job_20261215.txt,
    whose quoted log holds one line that begins "Environment=PATH=" and carries six
    assignments, a PATH of system directories and five that begin "OLLAMA_"; twenty-seven
    files named health_job_*.txt under docs/session-reports/session-12/ hold a line that
    begins "Environment=PATH", the earliest 12ag_close/health_job_20261116.txt.
  INFERRED: none that a clause below rests on.

R861(a) — The 12ao-OPEN final report is accepted as printed. Item 0 b50ec7c (Block 258 by
  the tool, its header one sentence in Block 239's order; r860.txt and the brief file
  equal to the architect's copies; the 12an lane-line copy; the plan +138 / −0, no dated
  line added; the rules files untouched), ledger 097efb1, no foreign rows. The evidence
  commit b6c76ba (the gate's nineteen files, the launcher's stdout and the hold snapshot;
  the job reads of 2026-12-15; the between-session read), ledger 7459423, no foreign
  rows. The blocking items held, and the report names no expectation as missed. Session
  12ao is open on a verified base. The count so far in 12ao: no stop; no pause; no
  architect's error.
R861(b) — The gate is accepted as green: the 12ao block's counts line for line, ids 0 / 0, no
  model load in its window, launched as a unit. Its wall time, 1114.82 s, is inside
  960–1172 s (R860(b)). It enters the series as a standard gate with nothing beside it: no
  hold was needed; its snapshots name one job, the uvicorn service of another lane that
  the two 12an gates' snapshots also name (R854(b), R859(c)); and the temp root's listing
  after it shows no test run of another lane inside its window. The series on this host
  state is now ten: 1134.03 and 1144.81, both confounded; 999.15, 1000.13, 1025.09 and
  1053.46; 1211.44, confounded; 1069.78, 1114.38 and 1114.82. The first nightly on
  43c0fa3's tree matched, at 1110.92 s by pytest's seconds, a reading. The 12ao closeout
  cuts its figures as R860(b) orders, and its wrap ruling sets the band.
R861(c) — The reading R860(d) ordered is made. ollama.service's Environment property holds
  six names, PATH and five that begin OLLAMA_, and the unit names no environment file. The
  wording that holds is 12an_close/host_state_close.txt's "(among 5 OLLAMA_ values of its
  environment)". 12am_close/host_state_close.txt's "(no other environment value)" is read
  with this clause; neither file is edited.
R861(d) — Readings, no row. Finding 1, the health job's dated log carrying the Environment
  line with its values, is a reading, and no file is edited for it. D15 bounded its own
  read, and that read printed no value. The line is the health job's own output, quoted
  whole by this lane's health read files since 2026-11-16; what it holds is a PATH of
  system directories and the host's five Ollama settings, no credential and no path of
  another lane. The form stands: a health read file quotes the dated log as it stands.
  This is the architect's call; the PI may rule otherwise, and a ruling of his would
  apply from its own date. That the 0a read printed the log's head to the session is
  CC's and is a reading. Finding 2, a light-check log with no "Run:" line, is a reading.
  Finding 3 is as (e) orders. Finding 4, FETCH_HEAD dated after the closeout's push with
  no ref moved, is a reading. Finding 5, a helper's output named for the session it
  counts from, in scratch and not committed, is a reading. The shared temp root at
  4,632,186,267 B before the gate joins the cross-lane readings for dgx-infra. The
  lane-model list is unchanged since b5af93d, which the PI carries to the workbench.
R861(e) — The 2026-12-16 health run and each later job is read by the first brief after it
  runs (R749(b)), the nightly against 12an_close/expected_nightly_20261215.md while the
  engine tree is 43c0fa3's.
R861(f) — Carried, with the PI, and not ruled here: the amendment of R677(f), which the
  architect put to him as text on 2026-12-16 UTC; the two candidates under R509
  (R858(e); R855(e)), each with the architect's recommendation; and whether ~/scratch is
  backed up. Until he rules in words R677(f) stands unamended (R860(e)), and no row and
  no note is written for either candidate.
R861(g) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next, on the PI's words: U36's Phase A (the brief below), read-only.
===== END r861.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ao-U36A] — U36's Phase A read-out ("The cloud prompt is built
  from the codebook the manifest hashed"; INT-i12-10). Item 0: R861 as the next block;
  this brief committed as pasted; no row closed; no standing rule. Read-only on engine/,
  scripts/ and tests/; STOP before any edit.
PURPOSE: Put on disk, before any design, which codebook file each step of a cloud run
  reads at HEAD — the manifest's codebook hashes, the cloud stage's prompt hash, the arm
  pin, the hashes and field set the extractor class records, the prompt that is sent,
  and what the parser, the completeness check and the store read — and whether the
  row's finding is still true. The row was written before the cloud path gained its
  call records (U29), its interrupt handling (U30), its claim events (U40), its parser
  repair (U31), its cost ceiling (U33) and its opt-in (U35), and U35 changed the class
  the row names. Also what binds a database to a review at HEAD (N36). Mixed: one docs
  commit (item 0), one docs commit (the read-out). No engine, test, script, spec or
  codebook change. No live write. No model call. No provider call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ao-OPEN ran in. If this block as pasted does not end with the line
  STOP-12AO-U36A, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 259 appended by the tool, nothing
  else); 12ao_open/r861.txt; a new directory 12ao_U36A/ (brief_12ao_U36A.md at item 0;
  the read-out, census and probe with outputs at step 2); 12an_close/ (the job-read
  files of step 0, only if a job has run); ~/scratch/12ao-u36a/ (new); the
  claude-config ledger; git push on both repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), docs/architecture/, CLAUDE.md, docs/inventory/, the tools; the id
  list, the glosses file and STANDING_RULES.md (not one byte); the codebook,
  data/surgical_autonomy/extraction_codebook.yaml (R26: read, and copied from into
  scratch; never written); every other path under data/ (nothing is created, written
  or removed under data/, for any review id); review.db (the fingerprint instrument
  only; no query on live, no connection to it of any mode by the probe or the census;
  scripts/run_cloud_extraction.py and its functions are never called without an
  explicit database path under the scratch root, and never against
  data/surgical_autonomy/, with any flag); any .env or API key; the ten held files and
  the lane_models_read.txt files under ~/scratch (not opened for any purpose by this
  brief); every clone under ~/scratch (no git command inside one, R822(e));
  ~/claude-config/skills/.trash/ (not opened, listed, moved, removed, ignored or
  staged, R849(d)); any scratch directory other than ~/scratch/12ao-u36a/, except where
  a step names a file to read as a model. The probe constructs no real SDK client,
  opens no socket, reads no provider key from the environment and writes no file
  outside ~/scratch/12ao-u36a/.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/.

FORM (R784(g)(iv)): 12an_U35A/brief_12an_U35A.md (sha256
  41c75a8763de207c8132c51a9bfea470abc99c315db1e33d602f147965b62d67, 574 lines) is this
  brief's form, and 12an_U35A/12an_U35A.md (sha256
  60fdb22fe10da16b274fbd433b7d002386516da8f5566cd7667696eb7eb5b1c9, 916 lines) the
  read-out's: "The blocking answer" first, then §0 scope, §1 inputs quoted, the
  questions, §4 census, §5 probe, §7 options, §8 findings, §9 what could not be
  established read-only. 12an_U35A/census_u35a.py (sha256
  1f14562e092a79dbd8b429ad4e4a9ad6371a3dea1b666599ff18971050965a2f) and
  fake_probe_u35a.py (sha256
  941cdebc43b648ed2103af9b28c4b1a2b82dd94ef3d373d0a466cb31466a987e) are the instruments'
  forms. Verify the four hashes and read the form's Section 2 whole before step 0; if it
  is not read whole, say so before step 0 and not after the work (R835(d)). This brief
  is written in full and does not rest on the form for any step's text. Where the form
  and this brief disagree, this brief governs; where either disagrees with the code or
  the record, the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). The issue time is the PI's
  message stamp, Tuesday 2026-12-15 22:44 America/Los_Angeles (UTC−08:00), which is
  06:44 UTC on Wednesday 2026-12-16; it is that stamp and not a reading of the box's
  clock (R838(c)). The day's window is 09:00–10:35 UTC Monday to Saturday and
  07:00–10:35 UTC on Sunday; every opening is read from date -u, never from this
  paragraph. If the clock at step 0 is inside a day's window, STOP at once and say so.
  If the clock reaches 15 minutes before an opening with a commit pending, hold with
  the work on disk uncommitted and resume in this brief after 10:35 UTC (R789(a)); say
  so. No gate is run.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12ao-OPEN final report, as R861 quotes it in Section 1): HEAD
    b6c76ba81d6d073421c06db8bce418c13262503e, parent
    b50ec7c401501d74b360206832499fcb81e50c44, clean, level; claude-config at the ledger
    commit the report prints as 7459423 (parent 097efb1) or an accepted descendant
    (R663(b) as R834(b) reads it); six-cell INT- rows 217; fix units 40, done 39.
  MEASURED (12an-U35A, FAKE, on the tree before U35; 12an_U35A/fake_probe_u35a.txt:133
    and :135): "[openai] extract_paper raised CodebookError: Codebook not found at
    <repo>/data/u35aprobe/extraction_codebook.yaml. Every review carries one at
    data/<review_id>/extraction_codebook.yaml.", and the same line for anthropic. Its
    reach: extract_paper with no run, on a scratch review whose id has no directory
    under data/. engine/cloud/base.py has changed since (U35), so step 2 measures again.
  READ (the architect's clone of origin at b6c76ba, made after the PI's message stamp of
    TIMING; re-read on the box, not trusted):
    R1. The plan at HEAD: sha256
        a9275bac21f3e498435d0949483e2d1a97887f44425a2f7fee8f4850e45817ae, 4153757 bytes,
        25661 lines; last line "The decision log in this file ends at R860."; last block
        258 (its header at :25525); no "**Block 259.**"; 215 lines begin "The decision
        log in this file ends at R"; 217 six-cell "| INT-" rows by
        12an_close/r510_12an.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. The model for item 0, an item 0 that carries one block, its ruling file and the
        brief file and nothing else: 8d632cfad16fd062b222467fafd640758aa2c5e9 (12an-U35A
        item 0; three files, the plan, 12an_open/r854.txt and the brief file). Its
        block, Block 252 (plan :24843), reads "in its own commit with the brief file it
        orders" and names its report "on the PI's words "after its report, U35's Phase
        A (12an-U35A)" and the 12an-OPEN final report (item 0 <hash>; evidence <hash>)",
        each hash in backticks. 12ao_open/ holds no r861.txt; no 12ao_U36A/ exists. The
        architect rendered Block 259 with the tool in a scratch clone of b6c76ba, from
        Section 1's text and 1b's values, the transcribed date a stand-in: the header
        reads as one sentence in Block 252's order; --append adds 135 lines and removes
        none; 216 "ends at" lines; six-cell INT- rows 217. The architect's readings;
        the box's own numstat governs.
    R3. U36's entry, 12l_P1A/12l_P1A.md:494–501, in that file's section "## 3. Unit
        plan, in order" (:168): rows INT-i12-10; pin effect not affecting; files
        engine/cloud/base.py and scripts/run_cloud_extraction.py; depends on nothing;
        acceptance test "`test_cloud_prompt_is_built_from_the_codebook_the_manifest_hashed`
        — With a database under another directory whose codebook differs from
        `data/<review_id>/`'s, the cloud prompt carries that database's codebook and
        hashes to the manifest's prompt hash; `--db` for a different review is refused
        (N36). Fails on the unmodified tree."; its note "Cloud. The local path does not
        have this split: it loads the codebook beside the database it opened." Its row
        in the same file at :533, which reads "partly", "not affecting" and "on a
        default `--db` the rendered prompt is the same", and gives the trigger as a run
        "with --db pointing at a database whose directory is not data/<review>/, with a
        cloud arm enabled (R71 lifted) and a different codebook file in the two
        directories". Its confirmation at :2285 onward, which says "Cloud: confirmed"
        and "Local: NOT present"; it quotes code at line numbers that have since moved.
        One finding the same file places "inside U36": N36 (:3385), "--db is accepted
        with no check that the database belongs to --review (the identity gate binds
        the spec to --review only), so a cloud run can write one review's claims into
        another review's database file".
    R4. Row INT-i12-10, plan :539 (six cells; :1380 is a two-cell row, not the target):
        "Manifest codebook hashes, the cloud prompt hash and the arm pin are taken over
        the codebook beside the database; cloud prompts are built by
        build_extraction_prompt(parsed_text, self.spec) with no path, i.e. from
        data/<review_id>/. No refusal when they differ.", Class 1 with its condition
        stated ("conditional / latent / weak"), P1, R587. Its source: 12i_review_w1.md
        row 15 (:183, L04-C1), and the reader's passage at
        12i_review_w1/readers/L04.md:20–34, which says under "What goes wrong" that
        "The arm is pinned to a codebook it never used; later runs compare against
        that wrong pin", and under "Tests": "none found that sends a cloud prompt from a
        database outside `data/<review_id>/` and compares it to the manifest's
        codebook".
    R5. The code at HEAD. The send side — engine/cloud/base.py: __init__ (:171) sets
        "self._review_dir = Path(db_path).parent" (:174), loads "self._codebook =
        load_codebook(self._review_dir / CODEBOOK_FILENAME)" (:199), takes
        codebook_hash (:200) and codebook_sha256 (:201) from it, and sets
        expected_fields from "expected_field_names(" with "self.spec, self._review_dir
        / CODEBOOK_FILENAME" (:205–206); build_prompt (:420) is "return
        build_extraction_prompt(parsed_text, self.spec)" (:422), with no path;
        run_distribution_check passes "self._review_dir / "extraction_codebook.yaml""
        (:830). The two transports call "self.build_prompt(parsed_text)" in
        extract_paper (openai_extractor.py:83; anthropic_extractor.py:81).
        engine/agents/extractor.py: build_extraction_prompt (:127) takes
        "codebook_path: str | Path | None = None" and reads "cb =
        (load_codebook(codebook_path) if codebook_path" / "else
        load_codebook_for(spec.review_id))" (:146–147); the local path at :610–613 has
        "cb_path = Path(db.db_path).parent / CODEBOOK_FILENAME" and "prompt =
        build_extraction_prompt(paper_text, spec, cb_path)". engine/core/codebook.py:
        codebook_path_for (:403) returns "data_root_for(review_id) / CODEBOOK_FILENAME"
        (:410); load_codebook (:416) says "No identity check"; load_codebook_for (:443)
        raises CodebookIdentityError when the document names another review.
        engine/core/review_paths.py: data_root_for (:63) returns "DATA_ROOT / review_id"
        (:70). The manifest side — scripts/run_cloud_extraction.py: run_arm (:134) has
        "codebook = load_codebook(Path(db_path).parent / CODEBOOK_FILENAME)" (:154),
        "rm.opening_refusals(spec, codebook, [arm_name])" (:155), builds the extractor
        (:159) and calls "rm.open_run(" (:161) with "codebook=codebook" (:162); main
        has "spec = load_spec_for(review, args.spec)" (:261) and "db_path = args.db or
        str(data_root_for(review) / "review.db")" (:262). engine/core/run_manifest.py:
        opening_refusals (:494) compares the codebook's declared review with
        "spec.review_id" (:529–530, INT-i12-9); open_run (:561) passes
        "codebook_path=codebook.path" to the resolver (:649), pins with
        "pin_tuple(spec, name, resolved, codebook.semantic_hash, libs)" (:655), records
        ""codebook": {"semantic_hash": codebook.semantic_hash, "sha256":
        codebook.sha256}" (:678) and sets "_RUN_FIELD_NAMES[run_id] =
        frozenset(codebook.field_names)" (:763). engine/core/effective_config.py:
        render_messages (:410), for a cloud stage (:461), returns
        "outbound_messages(build_extraction_prompt(SENTINEL_TEXT, spec, codebook_path))"
        (:464); prompt_hash (:468) hashes the messages, the format and, for a provider
        other than ollama, the parameters; resolve_run (:497) takes codebook_path (:500)
        and calls prompt_hash with it for a cloud stage (:533). A grep for calls of
        build_extraction_prompt lists one under engine/ that passes no path,
        base.py:422, none under scripts/, and five under analysis/eval/ that pass none
        (run_local_abc.py:122, run_qualgap01.py:144, smoke_regression01.py:64,
        run_local_ab.py:111, run_capture01.py:100); the census (2h) is the count of
        record.
    R6. Tests. A grep under tests/ for a call of one of the three class names lists
        seven files: test_cloud_extraction.py, test_request_capture.py,
        test_run_manifest.py, test_u30_cloud_interrupt.py,
        test_u31_cloud_response_repair.py, test_u32_cloud_transports_agree.py and
        test_u35_cloud_opt_in.py. A class built another way (a subclass, a fixture) is
        not in that list, and the census is the count of record.
        tests/test_effective_config.py holds
        test_a_cloud_prompt_hash_covers_its_parameters (:139).
        tests/test_codebook_review_at_open.py holds
        test_open_run_refuses_a_codebook_beside_the_database_that_declares_another_review
        (:86). Three test files pass "--db" to the cloud script: test_run_manifest.py
        (:349, :361), test_u30_cloud_interrupt.py (:290) and test_u35_cloud_opt_in.py
        (:488, :699). The architect's grep of test function names for one that holds
        both "cloud" and "prompt", or both "cloud" and "codebook", found the first
        name above and no other.
    R7. review_specs/surgical_autonomy.yaml:95 reads "  enabled_arms: []".
        data/surgical_autonomy/extraction_codebook.yaml is sha256
        89dbfa91b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82, and its line 8
        reads "review: "surgical_autonomy"".
  INFERRED — BLOCKING: I1. The engine tree is unchanged since 43c0fa3 (git diff --stat
    43c0fa3 HEAD on engine tests scripts analysis review_specs, empty).
  INFERRED — expectation (report a mismatch, continue):
    E1. The row's finding is still true at HEAD on both transports. With a database
        outside data/<review_id>/ whose codebook differs from data/<review_id>/'s, the
        prompt a provider is sent is rendered from data/<review_id>/'s codebook, while
        the manifest's codebook hashes, the cloud stage's prompt hash and the arm pin
        are taken over the codebook beside the database; and nothing refuses. The
        ground is R5's lines and the second MEASURED item, at its reach.
    E2. On a defaulted --db the two are one path and one cached object, and the prompt
        as sent, rendered on the resolver's sentinel text, hashes to the manifest's
        prompt hash (R3's row at :533).
    E3. Since U35 the class holds a codebook object of its own, loaded from beside the
        database (R5, :199). Under a split, the prompt comes from one file and the
        recorded hashes, the expected field set, the parser's sentinel and the store's
        tokens from the other.
    E4. A --db whose directory holds a codebook that declares another review is
        refused by opening_refusals before an extractor exists (R5, :155 and
        :529–530). Nothing else binds a database to the review. The architect has not
        read whether a database holds its review's id anywhere.
    E5. Six-cell INT- rows are 217 before and after item 0, and the plan's "−" count at
        item 0 is zero.
    E6. Nothing is predicted about Q3's stored values, Q4's counts or Q5. The architect
        has not read: the two transports' extract_paper or run() beyond the lines R5
        quotes; store_result; expected_field_names; pin_tuple's body; what
        load_codebook's cache does with two paths; how a request hash is computed in
        send; any test file beyond the names and lines of R6; or the analysis callers
        beyond their one line each.

CONTRACT (steps, in order; evidence under ~/scratch/12ao-u36a/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values and R2's
    sentence on what 12ao_open/ holds. claude-config as MEASURED or a descendant, every
    commit past 7459423 classed, the five lane lines one run (R834(b)), this lane's
    rows none missing; a pending foreign row carried and named (R654(d)); git status
    --porcelain there printed whole, "clean" meaning clean but for other lanes' pending
    ledger rows and the one untracked directory skills/.trash/, while it is the only
    such entry (R849(d)); no git add of a directory there, and each ledger commit's
    staged names printed first. I1. Fingerprint --compare IDENTICAL. Then the jobs
    (R861(e)): if a 07:00 health run or a 09:00 nightly of 2026-12-16 or later has run,
    each is read as the 12ao open's step 1 read one. A nightly is governed against
    12an_close/expected_nightly_20261215.md, with its ids 0 / 0 against
    12an_close/collected_ids_12an_close.txt and the HEAD it ran on, whose engine tree
    must equal 43c0fa3's. A health run is a reading in the form of its day's kind, read
    on its own if its day's nightly is not yet due; its read file quotes the dated log
    as it stands (R861(d)). The files are written under ~/scratch/12ao-u36a/ in the
    names the 12ao open used for 2026-12-15. A mismatch in anything but a health
    reading = STOP before item 0.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's 8d632cf (the block's metadata keys, the report
    clause, the check, the ledger message). If the check is made from that item 0's
    check by replacement, it is read whole before its dry run: its diff against the
    model printed whole and every literal that names a ruling, a block, a row, a
    commit, a hash, a path or a count listed beside its source in this brief
    (task-only, restated from R852(c)).
    1a. 12ao_open/r861.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12ao-u36a/block259.json in the model's key set: tag R861; transcribed
        = the commit's UTC date (R775(a)); item "item 0 of the 12ao-U36A brief"; made_by
        PI; made_date 2026-12-16; session 12ao; report as R861's STATUS names it, whole
        — the PI's words and the 12ao-OPEN final report with its two hashes, in
        backticks; report_short the same with short hashes and no backticks; sentence
        model, followed "12ao-U36A brief"; prev_ends R860; "beside" in the model's
        words for a commit that carries the block and the brief file, read from Block
        252's header. Render to stdout, compare the element order with Block 252's,
        then --append. If the tool refuses, or the header does not read as one
        sentence, STOP before --append and report the render.
    1c. 12ao_U36A/brief_12ao_U36A.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AO-U36A line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported. The file is not edited after.
    1d. The item-0 check (R772(c)): --check-plan byte-identical for Block 259; the
        plan's numstat read, its "−" count zero (E5), R2's 135 printed beside its "+"
        count as a reading; the plan equal to HEAD's with Block 259 appended and
        nothing else (computed); the "ends at" lines counted before (R1, 215) and
        after, every earlier one kept; the last line "The decision log in this file
        ends at R861." once; r861.txt equal to 1a's; the three rules files byte-equal
        to HEAD's and unstaged (R777(b)); six-cell INT- rows counted before and after
        by R1's method, 217 and 217; the staged set exactly three paths: the plan,
        12ao_open/r861.txt and 12ao_U36A/brief_12ao_U36A.md. Evidence by a redirect
        inside the check; quote the check.
    1e. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)), its subject naming this lane's row (R845(e)); push; level. Record
        hashes and parents.

  STEP 2 — The read-out (read-only; no server; no provider; no live database). Every
    code claim beside a quoted line with its path and line at HEAD, labelled CODE ORDER
    or FAKE. Every database the probe touches is a scratch file it made under
    ~/scratch/12ao-u36a/, built by the engine's own migrations as the form's probe
    builds one. "The tracked codebook" below is R7's file, read and never written;
    "a marked copy" is a copy of it under the scratch root that differs from it in the
    one way its case states.
    2a. §1 Inputs quoted: U36's entry, its row at :533 and its confirmation at :2285
        whole, with N36 (R3); row INT-i12-10 whole (R4); 12i_review_w1.md row 15 and the
        L04 reader's passage L04-C1 whole; R587, R71 and R26 as the decision log states
        them; the plan's rows INT-i12-9 and C10 as they stand (beside this unit and not
        in it); the clauses of R855(b) on what run_arm refuses before an extractor
        exists and on spec_source (U35), of R800 on what a call record carries of the
        request (U29), and of R798 on the request hashes a claim carries (U40); the
        note in the U35 read-out's §5 on a scratch review under its own id, with the
        two probe lines the second MEASURED item quotes.
    2b. Q1 — WHICH CODEBOOK EACH STEP OF A CLOUD RUN READS. One table in code order,
        from main to the end of run_arm: main's database path; run_arm's load;
        opening_refusals; each class's __init__; open_run (the resolver's rendering for
        the cloud stage, the prompt hash, the arm pin, the manifest's codebook entry,
        the run's registered field names); load_parsed_text; build_prompt; send (the
        request hash and what it is taken over); parse_response_to_spans; the
        completeness check; store_result; the claim events' writer; the distribution
        check; and, apart, --progress and --dry-run. For each: the expression its
        codebook comes from, quoted; whether that is a path or a review id; whether
        the document's review is checked, and by what; what it does when the file is
        absent; and which object it is when the two paths are the same file (one
        cached object or two). Then every difference between the two transports in
        any of this.
    2c. Q2 — THE BLOCKING ANSWER: IS THE ROW TRUE AT HEAD. Each case driven on scratch
        (FAKE), on both transports, through run_arm with the arm enabled in a scratch
        spec and a fake client in place of the SDK's, each answered in one sentence
        first.
        (i) One file. The layout a defaulted --db gives: the database and its codebook
            in the directory data_root_for returns. It is driven only with the data
            root redirected, in process, to a directory under the scratch root, by
            patching each module-level name the resolvers read it from (found by the
            census and quoted first; the form's probe patches one such name at its
            :622). If the redirect cannot be shown complete, this case is not driven:
            it is argued from quoted lines (CODE ORDER) and §9 says so. Reported:
            whether the prompt the fake client received, rebuilt on the resolver's
            sentinel text and hashed by the resolver's own function, equals the prompt
            hash the manifest stored for the cloud stage.
        (ii) Two files, one field set. A scratch review that carries the tracked
            spec's review id, its database under the scratch root, and beside it a
            marked copy that differs from the tracked codebook in one field's
            definition text and in nothing else. Reported: which file's text is in the
            prompt the fake client received (by the mark); the manifest's codebook
            semantic hash and sha256 and which file they are of; the cloud stage's
            prompt hash and whether the prompt as sent, on the sentinel text, hashes
            to it; the arm pin's codebook hash; what cloud_extractions stores as its
            codebook hashes; the request hash on the call record; whether anything
            refused or warned.
        (iii) Two files, two field sets. The same with a marked copy that lacks one
            field the tracked codebook has, and apart with one that has a field the
            tracked codebook lacks. Reported: what the prompt asked for; what the
            class's expected field set held; what the completeness check did (how
            many sends, for which fields); what the store dropped, refused or wrote;
            the run's closing status.
        (iv) One file absent. A scratch review under an id of its own, with no
            directory under data/ (the second MEASURED item's case, now through
            run_arm); and, apart, a database directory with no codebook beside it.
            Reported: what raised, where, and what had been written by then.
        (v) Another review (N36). A database directory whose codebook declares another
            review; and, apart, a scratch database that an earlier scratch run of
            another review id has written to, with a codebook beside it that declares
            this run's review. Reported for run_arm, --progress and --dry-run: what
            refused, at which line, before or after the first database open; what was
            written.
        Then one table, case by transport: the prompt's file, the manifest's file,
        hashes equal or not, refused or not, what was stored. State in one sentence,
        first, whether the row's finding is true at HEAD; if it is not, the commit
        that changed it.
    2d. Q3 — WHAT A SPLIT RUN LEAVES ON RECORD. From quoted lines and (ii)–(iii): for a
        run made under a split, each stored value that names or depends on a
        codebook — in run_manifests, the stage rows, the arm pin, run_calls,
        cloud_extractions, cloud_evidence_spans and the claim events — with which
        file it describes and whether it is true of the prompt that was sent. Then:
        whether any reader at HEAD compares a later run against the pin so made, and
        what it would conclude. Listed, not designed.
    2e. Q4 — WHO BUILDS A PROMPT OR LOADS A CODEBOOK, AND FROM WHERE. Every call of
        build_extraction_prompt, expected_field_names, load_codebook,
        load_codebook_beside, load_codebook_for and codebook_path_for under engine/,
        scripts/, analysis/ and tests/, by file, with for each: whether a path is
        passed and where the path comes from (beside a database; a review id; a
        command-line argument; a literal). The entry's note says the local path has
        no such split: re-read at HEAD and answered in one sentence, with the lines.
        Then, for tests: every construction of the three classes with where its
        database lies and whether a codebook lies beside it; and the count of test
        functions that reach build_prompt on a database whose directory is not the
        data root of its spec's review id, split by whether the codebook beside that
        database is byte-equal to the tracked one. Counts by the census script, none
        by eye; what the census cannot decide from the code is named, not guessed.
    2f. Q5 — THE PIN. Whether a change confined to the entry's two files can move
        either local pin, or a cloud arm's prompt hash or request hash on a defaulted
        --db, argued from quoted lines (R3's row says "on a default `--db` the
        rendered prompt is the same"; re-read at HEAD). The pin instrument is not run.
    2g. Q6 — THE DATABASE AND THE REVIEW (N36). From quoted lines and (v): what binds
        --db to --review at HEAD, for a run, for --progress and for --dry-run (the
        identity gate on the spec; opening_refusals on the codebook beside the
        database; anything else); whether a database holds its review's id in any
        table or column, read from the schema of a scratch database fresh from the
        migrations and from the migrations' text, never from live; what U35's
        spec_source records of it. Listed, not designed; what "a different review"
        should mean for a database is the ruling's.
    2h. §4 Census: census_u36a.py in census_u35a.py's form (AST, with plain text lines
        where a string is the subject; declared completeness stated), over engine/,
        scripts/, analysis/ and tests/: Q4's calls with their arguments; every read of
        _review_dir, _codebook, codebook_hash, codebook_sha256 and expected_fields
        under engine/cloud/; every module-level name bound to the data root and every
        read of one; every read of args.db and every "--db" in an argument list;
        every call of data_root_for; every open_run and opening_refusals call with
        its codebook argument.
    2i. §5 The probe (FAKE, fake_probe_u36a.py → .txt, on fake_probe_u35a.py's scratch
        setup, seams and fake SDK classes, read and quoted first): Q2's five cases;
        then the acceptance test's two statements, evaluated at HEAD one by one —
        "With a database under another directory whose codebook differs from
        `data/<review_id>/`'s, the cloud prompt carries that database's codebook and
        hashes to the manifest's prompt hash"; "`--db` for a different review is
        refused (N36)" — each as holds or fails with the line that decides it. The
        form's guard on sqlite3.connect stays on for the whole probe: a database path
        outside ~/scratch/12ao-u36a/ is refused by raising, before it is opened; its
        negative control, one attempt on a path outside the scratch root that must
        raise, is run first and printed. The probe runs with both provider key names
        removed from its environment (R855(f)). Its output records that no real SDK
        client was constructed, no socket opened, no httpx request sent and no
        provider key read, for both providers; that every database path it opened
        lies under ~/scratch/12ao-u36a/; that no file under data/ was created or
        changed (the tracked codebook's sha256 before and after, and git status
        --porcelain on data/); and appends the Ollama journal for its window.
    2j. §7 Options for the ruling, each with what it records and what it costs, none
        recommended as decided. If the row is still true: where the prompt's codebook
        comes from (build_prompt passes the path beside the database; build_prompt
        renders from the object the constructor loaded; the constructor is handed the
        object run_arm loaded and open_run hashed, so one object serves both sides);
        whether anything compares or refuses (nothing more; a refusal when the
        codebook beside the database and data/<review_id>/'s differ; a check of the
        prompt as sent against the manifest's rendering), and where; what
        build_extraction_prompt does when no path is passed, set beside Q4's list of
        callers that pass none; for N36, what a refusal could test (the codebook
        beside the database, as today; a mark in the database; the directory), where
        it would sit (main; run_arm; the two read paths), and what each costs a
        reviewer who keeps a review's database outside data/; what existing tests
        become, with Q4's counts. If the row or a part of it is no longer true: what
        is left of the entry. In either case: every file touched, set beside the
        entry's two; the acceptance test's shape and seams (both transports, a fake
        client, scratch databases, no real client, not in
        tests/test_cloud_extraction.py, B14); where the change sits against the pin;
        what U36 does not fix and whose it is (the analysis callers; INT-i12-9; C10;
        the retry budget). §8 findings; §9 what could not be established read-only.
    2k. Commit the read-out (12ao_U36A/12ao_U36A.md), census_u36a.py/.txt and
        fake_probe_u36a.py/.txt, and step 0's job-read files, if any, into 12an_close/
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
  G2. Item 0 one commit that passed 1d in one chain: r861.txt at the architect's hash;
      Block 259 by the tool; no row changed; the rules files untouched by content; the
      brief file hashed; pushed, level, fingerprint IDENTICAL; ledger.
  G3. Q2's sentence stated from the probe before §7 is written; Q1–Q6 each answered
      from quoted code; both transports driven through Q2's cases; every count of Q4
      from the census; the census and probe committed with their declared
      completeness; the connect guard's negative control raised; no SDK client
      constructed, no socket opened, no provider key read; no connection to live and
      the cloud script never called without a database path under the scratch root;
      nothing created or changed under data/; the journal window empty of loads; no
      file outside 12ao_U36A/ in the commit but step 0's job-read files; pushed,
      level, fingerprint IDENTICAL; ledger.

OUT OF SCOPE: U36's design and build; any edit under engine/, tests/, scripts/,
  analysis/, docs/architecture/, docs/inventory/ or CLAUDE.md; any schema change; any
  read of live's schema or rows; the analysis callers of build_extraction_prompt
  beyond their listing; INT-i12-9 and C10 beyond quoting them; the two candidates
  under R509 (R858(e), R855(e)) and the amendment of R677(f), which are with the PI
  (R861(f)); the retry budget (INT-ae12-2); enabling a cloud arm, or any change to a
  spec under review_specs/ (R71) or to the codebook (R26); the tools items; the held
  files; the untracked directory in claude-config; who sent any model load; the
  closeout, the band and the recount; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request, no restart, no live write, no query on live, no connection to live. A count
  arrived at by eye is INFERRED; a computed value is reported with its command. The
  read-out states options and what each costs; it recommends nothing as decided — the
  decision is the PI's after it (R801(g)). A departure from a value this brief gives is
  reported before the check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) pre-check table, with any job read; (1) item 0 — the block file
  with its model quoted, the render comparison, r861.txt's hash, the brief file's
  sha256, bytes and lines, the check verbatim, chain, hashes, numstat, the plan's new
  sha256, bytes and lines, fingerprint, the ledger message; (2) Q2's sentence first,
  then Q2's table whole, then Q1's table, then Q4's counts with the census command,
  then the answers to Q3, Q5 and Q6 in plain sentences, then the read-out's §7–§9 as
  committed and the probe's outputs quoted, its guard's negative control among them;
  (3) contradictions and findings, numbered, each with its quoted line; (4) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, a render the tool
  refuses or that does not read (1b), or a check failure or crash at 1d (R763(c)) = STOP
  before the item-0 commit. The connect guard's negative control not raising = STOP
  before any case of Q2 is driven. An expectation mismatch (E1–E6) is reported and the
  work continues. A code or record line not found as R2–R7 quote it is a finding; the
  code and the record govern and the read-out proceeds from them. A case of Q2 that
  cannot be driven without a real client, a provider key, a connection to live, a
  write under data/ or a write outside ~/scratch/12ao-u36a/ is not driven: it is named
  in §9 with the line that prevents it. A spec premise that does not survive contact
  with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start U36's design or build. Await the next brief or
  ruling in this session.
  STOP-12AO-U36A

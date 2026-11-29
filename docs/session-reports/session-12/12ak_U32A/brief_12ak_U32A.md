CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R837, PI ruling 2026-11-29 UTC; not on disk)
================================================================================

R837 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 235). The lines between the two marker lines, exclusive of the markers, are the
byte content of r837.txt. Write the file from those lines exactly: same characters,
same line breaks, one trailing newline. Never retype a ruling. The architect's
independent hash:
  r837.txt: sha256 64e30e258af9b284f7a440f2120af74300dafedc37a5150646530b68119c948f,
            7976 bytes, 98 lines, one trailing newline.

===== BEGIN r837.txt =====
RULING [evidence-engine 12ak-R837] — 12ak-U31B accepted; U31 landed; INT-j12-18, INT-l12-2 and
  INT-ak12-1 close at the next item 0; the gate's 1144.81 s the second member of the new
  series; three more files held out and the snapshot's form a tools item; readings; the
  PI's words: "Continue with U32's Phase A"; no standing rule
STATUS: PI ruling, 2026-11-29 UTC, session 12ak, on architect recommendation, on the PI's
  words "Continue with U32's Phase A" and the 12ak-U31B final report (item 0
  807fe9df0d0c96ffd5e92455698ec0a855d96657; engine
  9cf683d3947077a5c4f8c2040418b306eaccc28e; evidence
  c42c882565544ac61a0fd942a5c756e1b3133079). Transcribe at item 0 of the 12ak-U32A brief
  below, by transcribe_ruling.py, in the block after R836's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ak-U31B final report, quoted; wrapped lines joined): "Health: the full
    sweep, 20 of 20, no FAIL."; "NV_ERR_NO_MEMORY: two new lines, both inside the sweep's
    window (57 this boot, last 07:04:40)."; "Nightly: line-for-line match, ids 0 / 0, ran on
    1fb1929, whose engine tree equals 30b7f16's."; "Header: Tier A 91 → 92; 99 of 1716 → 100
    of 1890 clauses. Numstat +39 / −17."; "Classified: 3 header lines, 1 new section, 14
    "Named by" appends, 0 other."; "Plan +298 / −1 (the one "−" is the INT-j12-18 row); "ends
    at" 188 → 191; INT- rows 215 → 216 (E7 holds)."; "Plan now
    7504b645f56ff34c86594c502c40f60dc43c8761122481eeef6ba5b126eb598e, 3,670,181 B, 22,335
    lines, ends R836."; "Ledger d89f7f2deae33ed30c458faebb59660beee381ed, carrying the eleven
    foreign rows, named."; "On the parent: 10 red (the acceptance test, cases 1, 2, 5×3, 7,
    8, 9, 10), 5 green (3, 4×2, 6, 11). E1 holds."; "After the edit: 15 passed."; "base.py,
    +55 / −10, confined to parse_response_to_spans and two import lines (copy, math)";
    "Pins: byte-identical to 12aj_close/pin_tuples_close.json (aea19354…f24f)."; "Selected
    runs: 129 passed, none skipped; test_null_converted_to_nr unedited and green.";
    "Inventory: regenerated and kept — two recorded line numbers in base.py moved (632 →
    677, 91 → 93)."; "collected 3633 items / 17 deselected / 3616 selected; 3615 passed, 17
    deselected, 1 xfailed, 2 warnings; exit 0. E3 holds with N = 15."; "Ids: 15 only-gate,
    all the new file's; 0 only-ref. No phase slower by more than 10 s. No model load in the
    window."; "Wall 1144.81 s, a reading, the second member of the new series."; "Ledger
    e3ca8bf518d8ba4e4b721fbd014bc5452b055989, four foreign rows named."; "28 files, +16,340,
    every copy sha256-equal to its source"; "17 of the gate's nineteen files, plus the
    launcher's stdout"; "The check's scan found no staged file holding any of the three
    strings taken from them; control proven on all three."; "Ledger
    5338b717a7c0aebc1da8467fa0269f1f69bb72a7, no foreign rows. This lane's rows now 708;
    lane lines still one run at 43."
  READ (CC's): I2–I4 as the report gives them; findings 1–8; that the six text lines of
    step 2a are true after R828 and were left.
  READ (the architect's clone at origin main c42c882565544ac61a0fd942a5c756e1b3133079):
    the three hashes in STATUS in a straight chain on 1fb1929; 12ak_U31B/brief_12ak_U31B.md
    and 12ak_open/r834.txt, r835.txt and r836.txt equal to the architect's copies by cmp;
    the plan's sha256 7504b645f56ff34c86594c502c40f60dc43c8761122481eeef6ba5b126eb598e,
    3670181 bytes, 22335 lines, last line "The decision log in this file ends at R836.";
    git diff 807fe9d 9cf683d on engine/cloud/base.py, read whole against R828(c)–(h); git
    diff --stat 807fe9d 9cf683d, four files (base.py, the new test file, the two inventory
    files); the new file's fifteen test ids by name and its case 10 read whole;
    12ak_U31B/gate_u31b/gate_wall.txt "wall: 1144.806980775 s"; seventeen files in
    12ak_U31B/gate_u31b/; engine/core/extraction_events.py:268 "source_snippet=
    span.get("source_snippet") or None,".
  INFERRED: none that a clause below rests on.

R837(a) — The 12ak-U31B final report is accepted as printed. Item 0 807fe9d (Blocks 232–234;
  the three ruling files and the brief file equal to the architect's copies; "A R834(b)" on
  the list, the rules file regenerated within R766(b)'s kinds; row INT-ak12-1 in its own
  table; the note on INT-j12-18; CLAUDE.md less its two lines), ledger d89f7f2. The engine
  commit 9cf683d, read by the architect clause by clause: the parser deep-copies what it is
  given before anything else, on every path (R828(h)); a span with no value key is removed,
  the test on the key (R828(c)); a bool, a list or a dict is removed, the bool test before
  the numeric one, and a non-finite float is removed (R828(d), (e)); an explicit null still
  becomes the codebook's sentinel with its snippet cleared, an int or a finite float its
  str(), a missing snippet key the empty string (R828(e), (f)); each removal a DEBUG line
  and no other trace (R828(g)); nothing outside parse_response_to_spans and two import
  lines. Ledger e3ca8bf. The evidence commit c42c882, ledger 5338b71. I1–I4 held. E1, E3,
  E5 and E7 held; E4 did not: two recorded line numbers moved and the inventory was
  regenerated and kept. U31 has landed: P1's fix units 39, done 36.
R837(b) — INT-j12-18, INT-ak12-1 and INT-l12-2 close at the item 0 that transcribes this
  ruling, in the record's CLOSED form, on 9cf683d (R836(c)); each is counted until P1
  closes (R607(d)). The dated units line is written there.
R837(c) — Finding 1 is the architect's, the fourth error of 12ak and of the kind R833(c)
  names: case 10 of the brief said a claim holds the empty snippet, and the claim holds
  NULL; the function that writes it was not read, and the read-out's §9 had said so. CC's
  correction of the test's assertion to the stored form is accepted on its evidence: both
  parent runs are committed and both show ten red and five green. The count so far in
  12ak: two stops; no pause; four architect's errors, none reaching an engine file.
R837(d) — The gate's 1144.81 s is the second member of the series on this host state,
  launched as a unit, no hold, and carried as confounded (R677(f)): another lane's pytest
  runs fell inside its window. The 12ak closeout cuts the band. From 2026-11-30 the
  nightly runs on 9cf683d's tree; until the closeout writes that tree's expected file, a
  nightly on it is read against 12ak_U31B/gate_u31b/ (3,615 passed / 17 deselected / 1
  xfailed on 3,633 collected / 3,616 selected) and its collected_ids.txt.
R837(e) — Three more files are held out under R835(b): ~/scratch/12ak-u31b/hold_snapshot.txt
  and the gate's two host snapshots. This gate's evidence set in the record is seventeen
  files and the launcher's stdout; the nineteen stay the set of record (R738(d)) and the
  two missing are named here. Six files are now held in scratch; whether any is published
  stays the PI's. A tools item is added to the list the plan carries: launch_gate.sh's host
  snapshots list other lanes' jobs by command line, and should record such a job by its
  kind and pid without its path.
R837(f) — Readings, no row. Finding 4: ledger e3ca8bf's subject carries another lane's row's
  timestamp; the row is the record and the message stands, not amended (R704(e)). Finding
  5, the NVRM read's place, and finding 7, the stash made between runs with none going,
  are accepted. Finding 6: the docs lines on the parser are true and say nothing of the
  removed shapes; HK-ARCH's. The 2026-11-29 pair is read: the sweep whole, two new
  NV_ERR_NO_MEMORY lines inside its window (57 this boot), which join the cross-lane
  readings; the nightly a match.
R837(g) — This ruling states no standing rule: the id list, the glosses file and
  STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by content.
  Next, on the PI's words: U32's Phase A (the brief below), read-only.
===== END r837.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ak-U32A] — U32's Phase A read-out ("Both transports store one
  response the same way"; INT-j12-19). Item 0: R837 as the next block; INT-j12-18,
  INT-ak12-1 and INT-l12-2 CLOSED; the dated units line; this brief committed as pasted;
  no standing rule. Read-only on engine/, scripts/ and tests/; STOP before any edit.
PURPOSE: Put on disk, before any design, what each cloud transport does to one response
  between the provider's text and the stored rows, and whether the row's finding is
  still true at HEAD: the row was written before the cloud store gained its citation
  guard (U28), its claim events (U40) and the parser change (U31). Mixed: one docs
  commit (item 0), one docs commit (the read-out). No engine, test, script, spec or
  codebook change. No live write. No model call. No provider call.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ak-U31B ran in.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 235 appended by the tool; the three
  rows of 1c; the dated line of 1d; nothing else); 12ak_open/r837.txt; a new directory
  12ak_U32A/ (brief_12ak_U32A.md at item 0; the read-out, census and probe with outputs
  at step 2); ~/scratch/12ak-u32a/ (new); the claude-config ledger; git push on both
  repos.
  STOP / DO NOT TOUCH (beyond the global list): engine/, tests/, scripts/, analysis/,
  review_specs/ (R71), the codebook, docs/architecture/, CLAUDE.md, docs/inventory/, the
  tools; the id list, the glosses file and STANDING_RULES.md (not one byte); review.db
  (the fingerprint instrument only; no query on live); any .env or API key; the six
  held files and the eight kept clones (no git command inside one, R822(e)); any scratch
  directory other than ~/scratch/12ak-u32a/, except where a step names a file to read
  as a model. The probe constructs no real SDK client and opens no socket.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/;
  a tool is named by its full path under docs/session-reports/tools/.

FORM (R784(g)(iv)): 12aj_U31A/brief_12aj_U31A.md (sha256
  8a32fb6d276644abd866457f4fd44ae92be96f358595e8f34d77554010ce5958, 489 lines) is this
  brief's form, and 12aj_U31A/12aj_U31A.md (sha256
  04979891d037e7f5a0c92f46ec1800c187649abca9c0587b6b6fba4553b14d45) the read-out's: "The
  blocking answer" first, then §0 scope, §1 inputs quoted, the questions, §4 census, §5
  probe, §7 options, §8 findings, §9 what could not be established read-only.
  12aj_U31A/census_u31a.py and fake_probe_u31a.py are the instruments' forms. Verify the
  two hashes and read the form's Section 2 whole before step 0. Where the form and this
  brief disagree, this brief governs; where either disagrees with the code or the
  record, the code and the record govern and the difference is a finding (R732(a)).

TIMING: valid from issue, outside the day's window (R812(a)). At issue the architect's
  clock read 20:25 UTC on Sunday 2026-11-29; the next window opens at 09:00 UTC on
  Monday 2026-11-30. If the clock reaches 15 minutes before an opening with a commit
  pending, hold with the work on disk uncommitted and resume in this brief after 10:35
  UTC (R789(a)); say so. No gate is run. A nightly that has run before step 0 is read
  as R837(d) states and reported; a mismatch = STOP before item 0.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (12ak-U31B final report, as R837 quotes it in Section 1): HEAD
    c42c882565544ac61a0fd942a5c756e1b3133079, parent
    9cf683d3947077a5c4f8c2040418b306eaccc28e, clean, level; claude-config at
    5338b717a7c0aebc1da8467fa0269f1f69bb72a7 or an accepted descendant (R663(b) as
    R834(b) reads it); six-cell INT- rows 216; fix units 39.
  READ (the architect's clone of origin at c42c882, 2026-11-29 20:20 UTC; re-read on the
    box, not trusted):
    R1. The plan at HEAD: sha256
        7504b645f56ff34c86594c502c40f60dc43c8761122481eeef6ba5b126eb598e, 3670181 bytes,
        22335 lines; last line "The decision log in this file ends at R836."; last block
        234 (its header at :22238); no "**Block 235.**"; 191 lines begin "The decision
        log in this file ends at R"; 216 six-cell "| INT-" rows by
        12aj_close/r510_12aj.txt's method line. Rules files: STANDING_RULES.md
        b7994bb74460f6202ede395c7f88973cee51fa71828f5579adc45d618437f13b;
        standing_rules_ids.txt
        dd1ff3df2051bfe4c93e6b13f61d19ee82659b94331b552873bb9fabeb5cd619;
        standing_rules_glosses.json
        8e25b64fd60c1f03dbfdb44de4991c151affcf851d2d36b3bd33bff12e43a17e.
    R2. The rows item 0 closes, each the six-cell row with an Evidence cell (R716(b)):
        INT-j12-18 at plan :652 (two dated notes; "| INT-j12-18 " also begins :1459, a
        two-cell row, not the target); INT-l12-2 at :704 (:1502 likewise not the
        target); INT-ak12-1 at :988, in the table "L (12ak additions, R836)" whose head
        is :984. The last three dated units lines are :936, :938 and :940, each
        beginning "*Dated 2026-11-20 (". The record's most recent item 0 that closed
        rows after their unit landed and wrote the units line is
        f4427d5306582823c6a7b63cfc3e7900d1bca5f1 (12ai-CLNA item 0: one block, two rows
        CLOSED, the dated line), by git log.
    R3. U32's entry, 12l_P1A/12l_P1A.md:458–465: rows INT-j12-19; pin effect not
        affecting; files "`engine/cloud/base.py`, `engine/cloud/anthropic_extractor.py`";
        acceptance test "`test_both_transports_store_the_same_response_identically` — One
        response body (an empty string, a JSON null, a normal value) driven through
        both transports yields equal stored values."; its note "Cloud. An existing test
        pins the Anthropic behaviour as intended and is a caller of this change." Its
        row in the same file at :552; §2 D11 (:131–138) moved the row's class: "The raw
        response is kept; the difference is confined to the legacy cloud tables that
        nothing behind the one reader reads; a test pins the Anthropic half as
        intended."
    R4. Row INT-j12-19, plan :653 (six cells; :1460 is not the target): "The same
        response is stored differently by transport: Anthropic turns `""` into NULL,
        OpenAI keeps `""`, and both turn JSON null into the sentinel"; its one dated
        note, of 2026-10-11, moves it to Class 3 under R612(l) and keeps it in P1, unit
        U32. Its source: 12j_review_w2.md row 30 (:169) and
        12j_review_w2/readers/L12.md:82–93 (L12-C6), which names the pinning test as
        "`test_empty_string_normalized_to_null` (predates R132)" and says "The stored
        `extracted_data` keeps the raw response".
    R5. The code at HEAD. engine/cloud/anthropic_extractor.py:134–145, after its parser
        call at :132: "# Normalize empty strings → null with annotation", "if
        span.get("value") == "":", "span["value"] = None", "span["notes"] =
        "empty_string_to_null"". engine/cloud/openai_extractor.py holds no counterpart
        (its parser call is :127). Neither transport file has changed since 7fad72a.
        base.py's span INSERT writes a notes column from span.get("notes") (:525,
        :534). engine/core/extraction_events.py:268 builds a claim's snippet as
        "span.get("source_snippet") or None".
    R6. The tests that bear on it. No test named test_empty_string_normalized_to_null
        exists at HEAD. tests/test_cloud_extraction.py:648,
        test_an_empty_value_is_refused_at_the_write_boundary (Anthropic fixture), whose
        docstring reads "An empty value is refused at the cloud write boundary and the
        paper is counted failed, with nothing stored for it (R794(f))"; :685
        test_null_converted_to_nr; :723 test_nonempty_string_unchanged;
        tests/test_u28_cloud_gate_and_boundary.py:164,
        test_store_result_refuses_an_uncited_or_empty_value. That file's last three
        commits are U29, U40 and U28 (24ce26b).
    R7. What the U31 read-out already measured (12aj_U31A/12aj_U31A.md, FAKE): through
        run_arm on the OpenAI transport, an empty-string value with no snippet is
        refused at the store with VALUE_WITHOUT_CITATION (its §3 Q2, shape 3); the
        Anthropic transport's None span, given to the citation guard alone, reads "ok
        False" (its §5 PART 4); its §9: "The Anthropic transport through `run_arm`: the
        probe drives the OpenAI transport only".
  INFERRED — BLOCKING: I1. The engine tree is unchanged since 9cf683d (git diff --stat
    9cf683d HEAD on engine tests scripts analysis review_specs, empty).
  INFERRED — expectation (report a mismatch, continue):
    E1. At HEAD an empty-string value is refused at the store on both transports, with
        or without a snippet beside it, so for the entry's first body nothing is
        stored on either. Whether the two refusals carry the same reason is not
        predicted.
    E2. At HEAD a JSON null and a normal value each yield the same spans row and the
        same claim on both transports.
    E3. The rows after item 0, by the units-line model's method: 290 (95 / 59 / 136, 0
        unclassed); rows in 1 (INT-ak12-1), rows out 0; six-cell INT- rows 216 before
        and after.
    E4. Nothing is predicted about Q3–Q6. The architect has not read either transport
        whole, legacy_record past one line, any reader of the notes column, the test
        file's history, or how the Anthropic fixture in tests builds its response.

CONTRACT (steps, in order; evidence under ~/scratch/12ak-u32a/):

  STEP 0 — Pre-check (read-only). date -u. HEAD and parent proved by git cat-file -e
    <hash>^{commit} (R783(d)); clean; fetch; 0 0; one worktree. R1's values. claude-config
    as MEASURED or a descendant, every commit past 5338b71 classed, the five lane lines
    one run (R834(b)), this lane's rows none missing; a pending foreign row carried and
    named (R654(d)). I1. Fingerprint --compare IDENTICAL. No 12ak_U32A/ exists; no
    r837.txt in 12ak_open/. Mismatch = STOP.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit; the check written for
    this brief, R794(i)). One model for all of it, found in the log and quoted before
    each counterpart is composed: R2's f4427d5 (the block's metadata keys, the CLOSED
    form and what it does to a row, the dated units line and its count method, the
    check, the ledger message). For the block's PI's-word clause: Block 234.
    1a. 12ak_open/r837.txt from Section 1, one write, hashed straight after (R738(b))
        against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. ~/scratch/12ak-u32a/block235.json in the model's key set: tag R837; transcribed
        = the commit's UTC date (R775(a)); item "item 0 of the 12ak-U32A brief"; made_by
        PI; made_date 2026-11-29; session 12ak; report as R837's STATUS names it, whole
        — the PI's words and the 12ak-U31B final report with its three hashes, in
        backticks; sentence model, followed "12ak-U32A brief"; prev_ends R836; "beside"
        composed by CC from the model's words for what this commit carries. Render to
        stdout, compare the element order with the model's, then --append.
    1c. Three rows closed (R837(b)), each on its six-cell row of R2, in the model's
        CLOSED form on 9cf683d3947077a5c4f8c2040418b306eaccc28e, labelled in the
        record's form with this item 0 and R837(b) named (R735(c)); class and package
        unchanged; what was delivered, for each, between its markers:
        ----- BEGIN delivered, INT-j12-18 -----
        the cloud response parser removes a span with no `value` key, or with a bool, a list, a dict or a non-finite float as its value, before validation, so its field reads missing and is re-asked; an explicit null still yields the codebook's sentinel and an int or a finite float its `str()` (R828(c)–(f)). The entry's acceptance test, `test_a_span_with_no_value_key_or_a_non_scalar_value_is_not_repaired`, was red on the parent and is green in the gate (`12ak_U31B/b0_parent_acceptance.txt`, `12ak_U31B/gate_u31b/`).
        ----- END delivered, INT-j12-18 -----
        ----- BEGIN delivered, INT-ak12-1 -----
        the parser works on a deep copy of what it is given, so the object each transport stores as `extracted_data` is the response as received (R828(h)); cases 7 and 10 of `tests/test_u31_cloud_response_repair.py` were red on the parent and are green in the gate.
        ----- END delivered, INT-ak12-1 -----
        ----- BEGIN delivered, INT-l12-2 -----
        both scripts were retired under R31 at `30b7f16` (R828(j)) and are recoverable at `0c6a7b7:scripts/<name>`; the row closes with its unit, U31 (R612(o), R832(c)). `run_arm` is the only path that stores what the cloud parser returns.
        ----- END delivered, INT-l12-2 -----
    1d. The dated units line, in the model's line's form and place, labelled with this
        item 0 and R837(a) named: U31 landed at 9cf683d; INT-j12-18, INT-ak12-1 and
        INT-l12-2 CLOSED on it and counted until P1 closes; P1's fix units 39, done 36
        (U01–U31, U37–U41); the row counts and the rows in and out computed from the
        plan after 1c by the method the model's line used, not from this line (E3).
    1e. 12ak_U32A/brief_12ak_U32A.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AK-U32A line, one trailing newline, written once; sha256, bytes and
        lines straight after the write, reported.
    1f. The item-0 check (R772(c)): --check-plan byte-identical for Block 235; the
        plan's numstat read, its "−" lines one per closed row, three rows named,
        computed and matched to those rows and to nothing else; the plan equal to
        HEAD's with those three rows replaced, the dated line added and Block 235
        appended, nothing else (computed); the "ends at" lines counted before (R1) and
        after, every earlier one kept; the last line "The decision log in this file
        ends at R837." once; r837.txt equal to 1a's; the three rules files byte-equal
        to HEAD's and unstaged (R777(b)); six-cell INT- rows counted before and after
        by R1's method; the staged set exactly the plan, r837.txt and the brief file.
        Evidence by a redirect inside the check; quote the check.
    1g. <check> && <commit>, one line; the message from the staged set, docs scope.
        Fingerprint --compare before the push; push; level; --compare after
        (IDENTICAL). The ledger row with trailers, its message built from the diff
        (R801(f)); push; level. Record hashes and parents.

  STEP 2 — The read-out (read-only; no server; no provider; no live database). Every
    code claim beside a quoted line with its path and line at HEAD, labelled CODE ORDER
    or FAKE.
    2a. §1 Inputs quoted: U32's entry, its row at :552 and D11's row (R3); row
        INT-j12-19 whole with its dated note (R4); 12j_review_w2.md row 30 and the L12
        reader's passage L12-C6; R599, R600 and R612(l) as the decision log states
        them; R794(f) (U28's ruling on the cloud write boundary) and the clause of
        R798 that rules what a cloud store writes as claims (U40), each quoted from
        the log.
    2b. Q1 — WHAT EACH TRANSPORT DOES TO ONE RESPONSE. Two tables, one per transport,
        one row per step of extract_paper and of its run loop from the provider's
        returned object to the store_result call, in code order: what the step reads,
        what it changes (the text, the parsed object, a span, a key), and what it
        hands on. Then one list: every step one transport has and the other lacks,
        each marked as a difference in what is stored or not.
    2c. Q2 — THE BLOCKING ANSWER: IS THE ROW TRUE AT HEAD. The entry's three bodies and
        their neighbours — an empty string with a snippet, an empty string with no
        snippet key, a whitespace-only string, a JSON null, a normal value, the
        sentinel as a string — each as one field of an otherwise complete response,
        through both transports and run_arm on a scratch database (FAKE). For each
        body and transport: what the parser returns, what the transport changes after
        it, what each guard of store_result does, and the rows that result in
        cloud_extractions (extracted_data's span), cloud_evidence_spans (value,
        snippet, notes), field_events and claim_inputs — or that nothing is stored,
        with the reason recorded and the number of sends. Then one table: body by
        transport, stored form or refusal, and whether the two agree. State in one
        sentence, first, whether the row's finding is true at HEAD, and which commit
        changed it if it is not.
    2d. Q3 — THE PINNING TEST. What the entry's "existing test" was and is: the history
        of test_empty_string_normalized_to_null by git log -S, the commit that renamed
        or rewrote it, its assertions before and after, quoted; every test at HEAD
        that asserts on an empty value, on a None value or on "empty_string_to_null"
        (census), each with its assertion and its fixture.
    2e. Q4 — WHO READS WHAT THE STEP WRITES. Every reader of cloud_evidence_spans.notes
        and every place the string "empty_string_to_null" is read or written (census,
        the four trees); what the claim writer does with a span whose value is None
        (legacy_record and the writer's refusals, quoted); whether any path at HEAD
        can store a span the Anthropic step has changed. If none can, say so plainly:
        the step would then run only on spans the store refuses.
    2f. Q5 — THE PIN. Whether a change confined to the two transports' handling of a
        returned response, or to base.py after the request is built, can move either
        local pin or a cloud arm's own prompt or request hash, argued from quoted
        lines (the U31 read-out's Q6 is the starting point; re-read at HEAD). The
        instrument is not run.
    2g. Q6 — OTHER DIFFERENCES THE ROW DOES NOT NAME. From Q1's list: each further
        difference between the transports in what reaches the store for one response
        (a fence strip, the thinking or reasoning trace, the token and cost fields,
        the "raw" fallback), stated once, with whether the entry's acceptance test as
        worded would see it. Listed, not designed.
    2h. §4 Census: census_u32a.py in census_u31a.py's form (AST, with plain text lines
        where a string is the subject; declared completeness stated): every call of
        each transport's extract_paper and run; every read or write of a span's
        "notes"; every occurrence of "empty_string_to_null"; every SQL text that names
        cloud_evidence_spans with the columns it reads; the tests of 2d.
    2i. §5 The probe (FAKE, fake_probe_u32a.py → .txt, on fake_probe_u31a.py's scratch
        setup, extended to the Anthropic transport with a fake SDK class in the manner
        of the test file's Anthropic fixture, read and quoted first): Q2's bodies
        through both transports; the acceptance test's statement, "equal stored
        values", evaluated at HEAD for each of the entry's three bodies. The output
        records that no real SDK client was constructed, no socket opened and no
        httpx request sent, for both providers, and appends the Ollama journal for
        its window.
    2j. §7 Options for the ruling, each with what it records and what it costs, none
        recommended as decided. If the row is no longer true at HEAD: closing it on
        the acceptance test as a pin, with or without removing a step that can no
        longer reach the store; and what removing it would touch. If it is still
        true for any body: where one rule for both transports would sit (base.py, as
        the entry's files suggest), what it would store for each body, and which
        tests move. In either case: every file touched; the acceptance test's shape
        and seams (both transports, no client, not in tests/test_cloud_extraction.py,
        whose fixture is gitignored, B14); where the change sits against the pin;
        what U32 does not fix and whose it is (Q6's list). §8 findings; §9 what could
        not be established read-only.
    2k. Commit the read-out (12ak_U32A/12ak_U32A.md), census_u32a.py/.txt and
        fake_probe_u32a.py/.txt: the staged set exactly those, nothing under engine/,
        tests/, scripts/ or data/ (asserted); no file staged that holds a path of
        another lane's worktree or home folder (the scan of 12ak-U31B's step 3; a file
        that holds one is held out and reported); fingerprint IDENTICAL before and
        after the push; level; the ledger row as 1g states. Record hashes.

ACCEPTANCE GATES:
  G1. Step 0 matched or stopped; I1 held.
  G2. Item 0 one commit that passed 1f in one chain: r837.txt at the architect's hash;
      Block 235 by the tool; the three rows CLOSED; the dated line; the rules files
      untouched by content; the brief file hashed; pushed, level, fingerprint
      IDENTICAL; ledger.
  G3. Q2's one sentence stated from the probe before §7 is written; Q1–Q6 each answered
      from quoted code; both transports driven; the census and probe committed with
      their declared completeness; no SDK client constructed and no socket opened; no
      query on live; the journal window empty; no file outside 12ak_U32A/ in the
      commit; pushed, level, fingerprint IDENTICAL; ledger.

OUT OF SCOPE: U32's design and build; any edit under engine/, tests/, scripts/,
  analysis/, docs/architecture/, docs/inventory/ or CLAUDE.md; any schema change; U33
  and later units; whether live holds a span with a notes value (no query on live);
  the retry budget (INT-ae12-2); the tools items, the snapshot's among them; the held
  files; the closeout, the band and the new recount script; /wrap.

CONSTRAINTS (task-only): no model call, no provider call, no API key read, no network
  request, no restart, no live write, no query on live. A count arrived at by eye is
  INFERRED; a computed value is reported with its command. The read-out states options
  and what each costs; it recommends nothing as decided — the decision is the PI's
  after it (R801(g)). A departure from a value this brief gives is reported before the
  check that uses it is run (R835(d)).

FINAL REPORT FORMAT: (0) pre-check table; (1) item 0 — the block file with its model
  quoted, the render comparison, r837.txt's hash, the three rows as closed, the dated
  line as written with its count method, the brief file's sha256, bytes and lines, the
  check verbatim, chain, hashes, numstat, the plan's new sha256, bytes and lines,
  fingerprint, the ledger message; (2) Q2's one sentence first, then the answers to Q1
  and Q3–Q6 in plain sentences, Q2's table whole, then the read-out's §7–§9 as
  committed and the probe's outputs quoted; (3) contradictions and findings, numbered,
  each with its quoted line; (4) STOP.

CONTRADICTION HANDLING: a step-0 mismatch, I1 false, a 1a mismatch, or a check failure
  or crash at 1f (R763(c)) = STOP before the item-0 commit. An expectation mismatch
  (E1–E3) is reported and the work continues. A code or record line not found as
  R3–R7 quote it is a finding; the code and the record govern and the read-out
  proceeds from them. A spec premise that does not survive contact with disk is a
  finding, not an obstacle.

HANDBACK: Stop and report. Do not start U32's design or build. Await the next brief or
  ruling in this session.
  STOP-12AK-U32A

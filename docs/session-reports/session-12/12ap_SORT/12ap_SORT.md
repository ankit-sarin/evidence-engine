# 12ap-SORT — the read-only sort of the pre-tag list for the PI's two-speed ruling (R866(g))

Read-only: no engine, test, script, spec, codebook, rules-file or tools edit; no row, class, package, unit, note or dated line moved; no model call by the engine; no test or pipeline run; no connection to live. Reference HEAD `92aa889e4beb3d70b0bb9330232dfcc2e7cdb88b` (12ap-SORT item 0); the engine tree is `7bfb5c8`'s. Nothing here is decided: a lane written by this sort is a reading for the PI's ruling and puts no row in a lane (R801(g)). Every figure in the blocking answers is computed by `census_rows_12ap_sort.py report rows_12ap_sort.tsv rows_p1_12ap_sort.tsv` (in `census_rows_12ap_sort.txt`), except where another command is named. Labels: computed, READ (a quoted line states it), INFERRED (drawn from a quoted line).

## The blocking answers

**1. P1's close.** P1 holds 64 rows. 31 are CLOSED by their mark and 33 are OPEN (class 13 / 10 / 10), although all forty fix units have landed (R863(a)). For 30 of the 33 the record names an acceptance test, the row's or its unit's, and the gate of record collected it. For 3 the test named is not collected under that name: A-11, INT-l12-12, INT-l12-18. Six OPEN rows say in their own words that something is still owed: B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2, INT-w12-1. No clause of the record says what declares a package closed; what the clauses do require is in §2.

**2. The lanes.** Outside P1 the list holds 228 rows. One is CLOSED (INT-j12-51), one is set aside because the one file it names is gone (INT-n12-2), and 226 were read twice, by two readers. A row is SLOW if either read answered yes or unknown to any of T1's four parts. The record leaves Run 7's path and measurement in doubt at four entry points, so each count is given twice (§0).

| Package | Rows read | SLOW, narrow (class 1 / 2 / 3) | FAST, narrow | SLOW, wide | FAST, wide | DIFFER |
| --- | --- | --- | --- | --- | --- | --- |
| P2 | 20 | 10 (8 / 2 / 0) | 10 (4 / 5 / 1) | 10 (8 / 2 / 0) | 10 (4 / 5 / 1) | 2 |
| P3 | 14 | 3 (2 / 0 / 1) | 11 (8 / 2 / 1) | 6 (5 / 0 / 1) | 8 (5 / 2 / 1) | 1 |
| P4 | 35 | 4 (4 / 0 / 0) | 31 (20 / 11 / 0) | 10 (8 / 2 / 0) | 25 (16 / 9 / 0) | 3 |
| P5 | 24 | 7 (7 / 0 / 0) | 17 (8 / 9 / 0) | 15 (10 / 5 / 0) | 9 (5 / 4 / 0) | 2 |
| P6 | 12 | 10 (7 / 2 / 1) | 2 (1 / 1 / 0) | 10 (7 / 2 / 1) | 2 (1 / 1 / 0) | 0 |
| P7 | 121 | 29 (0 / 0 / 29) | 92 (0 / 1 / 91) | 40 (0 / 1 / 39) | 81 (0 / 0 / 81) | 9 |
| **all** | 226 | **63** (28 / 4 / 31) | **163** (41 / 29 / 93) | **91** (38 / 12 / 41) | **135** (31 / 21 / 83) | 17 |

**3. The wording and test rows do not all sort FAST.** The option as it was put sends "the 126 wording and test rows" to the fast lane. The list holds 126 Class 3 rows outside P1; 31 of them sort SLOW under the narrow reading and 41 under the wide one, nearly all because the fix would change a value Run 7 stores, a telemetry field or a label among them (§3).

**4. FAST rows that are Class 1:** 41 narrow, 31 wide, listed in §3.

**5. Pin.** 6 rows outside P1 would move the pin, all in P7, both reads agreeing: INT-h12-2, INT-i12-41, INT-i12-42, INT-l12-4, INT-l12-13, INT-l12-17. R608 has such a row join P1's tail "before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze". That rehearsal (U13) already ran, in session 12r, so its words for an open P1 no longer fit the record (§7.5).

**6. Option C.** OPEN rows outside P1 whose named code Run 7 neither executes nor its measurement reads:

| Reading | Rows (class 1 / 2 / 3) | Both by census | Both by reading | One each way | Of these FAST / SLOW |
| --- | --- | --- | --- | --- | --- |
| narrow | 89 (36 / 16 / 37) | 12 (4 / 0 / 8) | 69 (28 / 14 / 27) | 8 (4 / 2 / 2) | 81 / 8 |
| wide | 72 (28 / 12 / 32) | 12 (4 / 0 / 8) | 54 (20 / 11 / 23) | 6 (4 / 1 / 1) | 66 / 6 |

34 more rows name no code at all, so the question is not answered for them; they are in neither count.

**7. Failing tests.** A failing test can exist for 124 of the 163 FAST rows (narrow) and 96 of the 135 (wide); none can for 39 and 39, which are wording, docstrings or documents. 37 of those 39 are P7's. One read answered this.

**8. Candidate units** (a proposal of the first read, INFERRED; R607(a) leaves the grouping to a package's Phase A):

| Package | SLOW, narrow | FAST, narrow | SLOW, wide | FAST, wide |
| --- | --- | --- | --- | --- |
| P2 | 10 | 10 | 10 | 10 |
| P3 | 3 | 9 | 5 | 7 |
| P4 | 4 | 27 | 9 | 22 |
| P5 | 6 | 15 | 13 | 8 |
| P6 | 8 | 2 | 8 | 2 |
| P7 | 26 | 80 | 36 | 71 |
| **all** | 57 | 143 | 81 | 120 |

Most rows stand alone: 226 rows make 198 units.

## §0 Scope and terms

In scope: Q1 to Q6 of the brief. Out of scope: any ruling on a lane, on option C or on a rule; P1's close; whether a row's finding is still true at HEAD. T2 to T4 as the brief words them:

```text
  T2. Run 7's path and Run 7's measurement are taken from the record, not from this
      brief (2b). Where the record does not settle whether an entry point belongs to
      one of them, both readings are carried: every count that depends on it is given
      under the narrow reading and under the wide one.
  T3. A row is CLOSED when its own text in the plan carries the record's closing mark
      (R3); every other row of the list is OPEN for this sort. Whether an OPEN row's
      finding is still true at HEAD is not read here (OUT OF SCOPE).
  T4. A reader is whoever answers a row's questions by reading: this session, or an
      agent this session starts for the purpose. Two reads of one row are by two
      readers of whom neither has seen the other's answers for that row.
```

What follows, down to §1, is the terms file both readers were given. One sentence of the readers' instructions is this session's and not the brief's: "Every commit changes the commit hash a run manifest records; that alone is not a yes." Without it every fix to any file would be SLOW.

### T1, the slow-lane test, as the brief words it

T1. The slow-lane test. R866(g) keeps in the slow lane "the live database, the two
    migrations, anything that changes what Run 7 computes or measures, the freeze,
    the tag and Run 7". For this sort a row is SLOW when a fix for it would do any
    of four things, and FAST when it would do none:
    (s1) write to the live database, change its schema or its data, or be part of
         migration 023 or 024;
    (s2) change what Run 7 computes: change code, a prompt, a format schema, the
         spec or the codebook so that a value, a provenance field, a hash, a pin,
         an outcome or a refusal that Run 7 stores could differ, or so that Run 7
         processes other papers, fields or stages. A change to what the elicited
         run sends (R539's list) is always one;
    (s3) change what Run 7's measurement reads or how it scores;
    (s4) be part of the freeze, the freeze smoke, the tag or Run 7's own launch.
    Each part is answered yes, no or unknown. Unknown counts as yes. A row's class
    does not enter the test: a Class 1 row that the four parts leave FAST is FAST
    here, and 2g lists every such row.

### Run 7's path

The entry point is `scripts/run_pipeline.py`. Lines of the record that say so:
- `plan`:1602: "| 11 | Run 7 | — | Launched in tmux `--background` under the experiment lock on the tagged state; no engine code changes while it runs |"
- `docs/architecture/pipeline.md`:234: "`scripts/run5_extract_and_audit.py` **retired 2026-09-25** (R113, 9b cut-over); extraction runs through `scripts/run_pipeline.py` under a run manifest. Recoverable at `4756bd2`."
- `plan`:7834: "**Order to the tag:** 12g runtime discovery (rehearsals, internal review, the R516 and R536 measurements) first; then P1 Run-7 path (pin-affecting first) → P2 durable state and instruments → P3 search front and reporting → P4 screening and acquisition → P5 exports and the human importer → P6 migration session (023 with B-F06's ledger; 024) → P7 the Class 3 batch → freeze → tag."
The exact command is in a ruling outside the list the brief names for this step, and agrees:
- `plan`:7609: "| 2026-10-01 | R350 — **12a-R-SCOPE R-SCOPE-9 — the Run 7 launch.** "RUN 7 LAUNCH. From the repo root: scripts/run_pipeline.py --review surgical_autonomy --skip-to extract (no --spec, no --max-papers)." *Transcribed:* recorded; such a run ends at the audit-review gate as `('interrupted', "blocked:audit_review")` since C40 | PI |"
So Run 7 runs the extract and audit stages and stops at the audit-review gate; search, screening, parsing and export are in the same script and are skipped.
**Narrow reading** of the path: that command. **Wide reading** adds two entry points the record leaves in doubt:
1. `engine/agents/ft_screener.py`. One line says it is not run; a later ruling orders a re-screen before Run 7, which decides which papers Run 7 processes:
- `plan`:1581: "FT input-fit guard absent (FT screening is not re-run in freshman)"
- `plan`:7810: "| 2026-10-08 | R516 — **B-F11: the engine fix is pre-tag. Before Run 7, the full-text exclusions made on truncated input are re-screened** on the fixed engine. The scope is first measured file-only: FT_SCREENED_OUT papers whose parsed text exceeds the 32,000-character budget. The re-screen runs after the fix and before Run 7. | PI, 2026-10-08, after the 12f STOP, on architect recommendation |"
- `plan`:7851: "| 2026-10-08 | R546 — **12g-MEAS.** Clarifies R516: the re-screen scope is the papers whose FT input the screener actually cut, by the code's own test (header included): 129 of 171 at c85a49f. Condition: the B-F11 fix must send a byte-identical request for every paper whose text already fit. If it does not, the re-screen covers all 171. P4's Phase A measures which applies. | PI, 2026-10-08, during session 12g, on architect recommendation |"
2. `scripts/run_cloud_extraction.py`. The cloud arms are off, and whether they run on the tagged state is left open:
- `plan`:7223: "Cloud comparator arms, if needed for Paper 1, are re-run on the tagged state under declared arms (decision deferred to Run 7)"
- `plan`:7271: "R71 — R22-U4 extended: no cloud extraction until session 9 (unlinked writer) and session 8 (glob resolver) both land; cloud opt-in is built and tested on fixtures, the live spec keeps `cloud.enabled_arms` empty"

### Run 7's measurement

**Narrow reading**: `engine/analysis/concordance.py`.
- `plan`:1601: "| 10 | Freeze and smoke | S11 · freshman tag | Full gate green; fingerprint recorded; tag `freshman` with manifest fields; a 5-paper smoke run on the tagged state writes a manifest, run-linked rows, S5b states, and a concordance that reads through the reader |"
- `docs/architecture/pipeline.md`:349: "python -m engine.analysis.concordance --review surgical_autonomy --arms local,openai_o4_mini_high,anthropic_sonnet_4_6"
**Wide reading** adds two more that the record names as readers of Run 7's results and leaves in doubt:
- `plan`:1581: "readers migrated: concordance, exporter, judge loader, corpus predicate)"
1. the export (`engine/exporters/`, by `run_pipeline.py --skip-to export`): Run 7 ends before it, and it is named after the audit screen:
- `plan`:1619: "| 14–15 | App: dashboard and audit screen | S7 | The PI completes an audit decision on Run 7 without a terminal; the decision appears in the next export through the reader with reviewer, time and presented context. Tag `sophomore` |"
- `docs/architecture/pipeline.md`:395: "python scripts/run_pipeline.py --spec ... --name ... --skip-to export"
2. the judge pass (`analysis/paper1/judge_cli.py`, `export_disagreement_pairs.py`, `judge_loader.py`, `pass2_full.py` and what they import): it is to be redesigned first and was moved after senior:
- `plan`:1624: "| 13 | Judge redesign | S5c | Judge scores the clinical fixture with negation, arm, denominator and timepoint distinguished; Run 7's judge pass runs under S1c and S5c |"
- `plan`:1627: "the judge redesign (S5c) and the full PI audit of Run 7, which fixes Paper 1's extraction arm, move after senior"

### Pin (R608, R539)

- `plan`:8113: "| 2026-10-11 | R608 — Pin: each Phase A states every row's pin effect (affecting, not affecting, with its reason). A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze. The freeze smoke records the binding pin (R540). | PI, 2026-10-11, during session 12k |"
- `plan`:7833: "| 2026-10-08 | R539 — **The pin is the ordering constraint:** a change to what the elicited run sends (unit construction, prompts, format schemas, stage set) lands before the freeze smoke records the binding pin. Audit-side changes (locator, verdicts) are outside the pin and may be re-run on Run 7. | PI, 2026-10-08, after the 12f STOP, on architect recommendation |"

### Defect classes (R508)

- `plan`:1649: "- Class 1 — integrity: can make any review's stored results, their provenance, or a human gate wrong or silent. Full process: Phase A where the mechanism is unread, ruling, tests on real state, mutation note."
- `plan`:1650: "- Class 2 — function: a path fails loudly, refuses, or is unusable without corrupting anything. One brief, one commit, a conditional proceed; Phase A only if the fix's mechanism is unread."
- `plan`:1651: "- Class 3 — wording, telemetry, docs, test hygiene: one batched pass before the tag — one brief, no Phase A, no per-item rulings."

### Window

The plan, under "While Run 7 runs":
- `plan`:1612: "The engine's hot path is frozen. Sessions in this window touch only documents, specs, analysis code that does not run in Run 7, or operations"

## §1 Inputs, quoted

### R866(g), the option as it was put

```text
  ----- BEGIN option B as put -----
  **B. Two speeds (recommended).** The slow lane stays as now for the live database, the two migrations, anything that changes what Run 7 computes or measures, the freeze, the tag and Run 7. Everything else, including the 126 wording and test rows, goes to a fast lane:
  - Claude Code works a whole package unattended on a branch, each row with a failing test first, then the fix, in its own commit.
  - A second agent that has not seen the work reviews the diff.
  - I read the branch from the repository, and you rule once per package.
  - The cost is a thinner trail for low-risk rows, and a wrong "done" is caught by review rather than by you.
  I recommend B. Its first step is one read-only session that sorts the 228 rows into the two lanes, with a reason for each. That session is also the re-estimate due at P1's close.
  B changes two standing rules: R607's one handoff per fix unit, and "one task per handoff" in the project instructions. Each task keeps its own test and commit; what goes is the relay through you between tasks.
  ----- END option B as put -----
```

### The list (the brief's R3), re-read

- `plan`:164: "## Step 2 — Problem inventory (consolidated after DISCOVERY-01)"
- `plan`:438: "### L. 12f triage rows (R541)"
- `plan`:444: "Of the 61: the 34 rows below; 21 existing inventory rows, each carrying a dated note of this date with its class and package (A16, B12, B18, C38, C39, C48, C49, C50, C56, D14, D22, D23, D25, D26(b), I20, I21, E-UNITMAP, E-ROOT, E-METHODS, E-TEST, E-CALL); and the six housekeeping lines tabulated under the rows. B19 carries its note and is off the list (R537). Rows C36 and I3 are not rows of the 12f table under those names (C36 is an overlap of B-F06 and B-F07; I3 is A-1N) and carry notes; rows H2, D5 and C51 carry the corrections the 12f read named."
- `plan`:15976–15983: "R753(d) — Three rules carried only by citations are stated here, so the file can quote a clause (finding 6): (i) the model-load stop is R696(b)'s, already in the list, and the blocks' citation of R666(a) for it is read as R696(b) from here; (ii) a closed pre-tag row is counted on the list until P1 closes (R607(d) as the record has applied it since R660(a)); (iii) an open's pre-check reads the process table and tmux for processes of the archived CC sessions it names, each inside a stated window, attributes every one found to its lane, and stops only on a survivor of this lane ("R692's form"). This ruling enters the list at the regeneration that follows its transcription, not at 2d's; the list file carries it under a "#" line until then."

### Rulings outside the brief's list that bear on the options

- `plan`:7733: "| 2026-10-06 | R460 — **X3 — the proposal to narrow pre-tag work is rejected (issued outside a block, in the 12d-CLOSE brief).** "The architect's proposal to restrict pre-tag work to defects Run 7's launch can reach, or that write wrong data to tables Run 7 fills, or that are cheap and ruled, is REJECTED: the engine as a whole, not Run 7, is the product. R342 (R-SCOPE) stands unchanged." *Transcribed:* no change to any row's owner or scope | PI |"
- `plan`:7799: "| 2026-10-07 | R512 — **Y6.** "Every confirmed outside finding is fixed before the tag, including those outside *freshman*'s former claims: F06 (search ledger and PRISMA identification), F09 (export packaging) and F10 (acquisition limits). Architect note recorded: none of these three changes Run 7's extraction inputs, so none forces a Run 8 on its own — the ruling stands on engine quality; it lengthens the road to the tag." | PI, 2026-10-07, in the architect conversation after the 12e close |"
- `plan`:7800: "| 2026-10-07 | R513 — **Y7.** "The engine comes before Run 7. The elicited dress rehearsal and front-half rehearsal move to 12g, after the read. Run 7 has no schedule pressure." | PI, 2026-10-07, in the architect conversation after the 12e close |"

## §2 Q1 — P1's close

### What the record says a package close, or P1's close, is or requires

- `plan`:8112: "| 2026-10-11 | R607 — Package process, from P1 on: (a) one Phase A read-out per package covering every row in it: confirmed at HEAD or not, pin effect (R608), class confirmed or moved with evidence, fix-unit grouping, an acceptance test per unit, and a proposed unit order; (b) one PI ruling on that read-out, which is the package plan; (c) one handoff per fix unit, written from the plan, stopping only on a contradiction with the plan or a Class 1 finding in the files the unit touches; any other new finding is recorded under R509 and reported at the unit's end; (d) each package close records R510's counts. | PI, 2026-10-11, during session 12k |"
- `plan`:7834: "Each close records R510's counts."
- R753(d)(ii) is quoted in §1: a closed row is counted until P1 closes.
- `plan`:7808: "R514 — **A finding is closed when its own acceptance test passes**"
- `plan`:8167: "(a) The read-out is P1's package plan: units U01–U12 and U14–U36, the comparison rehearsal placed as U13, in §3's order with §3's acceptance tests, except as amended below."
- `plan`:8113: "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze. The freeze smoke records the binding pin (R540)."
- `plan`:24948–24956: "R853(c) — The PI's ruling on the units count, in his word: "A", the first of three options the architect put. P1's fix units are counted on one basis: every unit number but U13, the comparison rehearsal, which R612(m) set outside the count. On that basis P1 has forty fix units, U01 to U12 and U14 to U41; thirty-eight have landed; two have not, U35 and U36. The total the dated lines carried, 39, left out U38, which was never added when it landed, while their "done" figures counted U13 and U38. The earlier dated lines stand unedited. 12an-OPEN's item 0 writes one dated units line that says so, its text carried in that brief, with 12am_close/units_total_read.txt named as its evidence. No unit and no row moves by this clause."
- `plan`:26294–26303: "P1 has forty fix units by R853(c)'s count and forty have landed."
- `plan`:26365–26368: "R863(k) — On the PI's words, session 12ao closes after this closeout: the brief below, then the wrap ruling, which records the band this closeout computes. Next: session 12ap, fresh. What it takes up after its open is the PI's to say; the architect recommends a read-only read-out of what P1's close requires, before anything is planned on it."
- `plan`:464, row B-F17: "(e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as "not packaged by design". R510: rows out stay counted at P1's close."

The search, `grep -n` of the plan at HEAD for each phrase: "P1 closes" 129 lines; "P1's close" 30 lines; "package close" 1 lines; "closed as a package" 0 lines; 159 distinct lines. Read: all but thirteen uses are the standing sentence that a closed row is counted until P1 closes. The thirteen are R607(d) and B-F17's note, both quoted here, and a clause that repeats the note; the standing sentence broken over two lines, three times, R753(d)(ii) among them; and the lines of sessions 12ao and 12ap that recommend or order this read-out. None says who declares the close or that every row must carry its mark.

### Each row of P1

`rows_p1_12ap_sort.tsv` has one line per row: unit, state, what its own words say is owed, the commits its unit landed at, the acceptance tests named with their places, and whether the gate of record collected them. The OPEN rows:

| Row | Class | Unit | Landed at | Named tests collected | Still owed, in its own words |
| --- | --- | --- | --- | --- | --- |
| B-F17 | 2 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | (e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as "not packaged by design" |
| A-1 | 2 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| A-1N | 2 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| A-7 | 2 | U02 | 13822e6 | 1 of 1 | extends this row — Class 3, P7 |
| A-10 | 1 | U01 | 10cc974 | 3 of 3 | nothing: no words of the row say what is still owed |
| A-11 | 1 | U06 | e52c17e | 0 of 1 | nothing: no words of the row say what is still owed |
| INT-g6-1 | 1 | U01 | 10cc974 | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-g12-1 | 1 | U03 | bc93976 | 2 of 2 | nothing: no words of the row say what is still owed |
| INT-g12-4 | 2 | U05 | 6a9b58c | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-g12-7 | 3 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-i12-1 | 1 | U04 | 36de472, fe3ffe3 | 6 of 6 | nothing: no words of the row say what is still owed |
| INT-i12-2 | 1 | U07 | ab240d9 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-i12-3 | 1 | U08 | 3b4b6a7 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-i12-4 | 1 | U04 | 36de472, fe3ffe3 | 6 of 6 | nothing: no words of the row say what is still owed |
| INT-i12-5 | 1 | U09 | e816afa | 1 of 1 | attempt 1's path is decided on that evidence |
| INT-i12-6 | 3 | U07 | ab240d9 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-i12-9 | 1 | U10 | a332f36 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-i12-38 | 3 | U04 | 36de472, fe3ffe3 | 6 of 6 | nothing: no words of the row say what is still owed |
| INT-i12-69 | 1 | U11 | e2d76a2 | 1 of 1 | its recorded form is set by P6's Phase A with 023 |
| E-UNITMAP | 1 | U03 | bc93976 | 2 of 2 | nothing: no words of the row say what is still owed |
| E-TEST | 3 | U01 | 10cc974 | 3 of 3 | nothing: no words of the row say what is still owed |
| C34 | 1 | U04 | 36de472, fe3ffe3 | 6 of 6 | nothing: no words of the row say what is still owed |
| INT-l12-1 | 3 | U04 | 36de472, fe3ffe3 | 6 of 6 | nothing: no words of the row say what is still owed |
| INT-l12-12 | 3 | U14 | 7074305 | 0 of 1 | nothing: no words of the row say what is still owed |
| INT-l12-14 | 2 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-l12-18 | 2 | U06 | e52c17e | 0 of 1 | nothing: no words of the row say what is still owed |
| INT-l12-20 | 2 | U07 | ab240d9 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-l12-25 | 3 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-m12-1 | 2 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-m12-2 | 3 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | at the first live-tier run (EVIDENCE_ENGINE_LIVE_TIERS=1), any test marked network or integration but not ollama that is refused by the Ollama fence is reported and re-marked |
| INT-m12-4 | 3 | U12 | eleven commits, `9cf9318` to `5dbd3c4` | 3 of 3 | nothing: no words of the row say what is still owed |
| INT-p12-2 | 3 | U13 |  b3f0072 | 1 of 1 | nothing: no words of the row say what is still owed |
| INT-w12-1 | 2 | U39 | 1ebb3ae | 2 of 2 | The row stays open for the Anthropic arm only (F15). |

### Stated from the above, as facts

- CLOSED by their mark: 31 of 64. OPEN: 33. Three of the OPEN rows carry closing words that are not the mark: B-F17 (items closed one by one, (e) apart), INT-l12-25 ("**closed** by U12 commit 8") and INT-p12-2 ("CLOSED at `b3f0072`").
- OPEN rows whose named acceptance tests were all collected by the gate of record, which passed: 30. For the rows opened after the package plan, and for U12's nine rows, the tests counted are the unit's and not tests written for that row.
- OPEN rows with a named test the gate did not collect: 3. A-11 and INT-l12-18 (U06) name a test planned on a real-state copy; the record has that run as a report (`12l_U06.md`, `2fc5a0b`), and the gate collected tests of the same floor under other names. INT-l12-12 (U14) names a test whose counterparts were collected as `test_u14_…`.
- What else the clauses require: R510's counts recorded at the close; B-F17's item (e) decided, which is on the list as P7's; and, for the six pin-affecting rows now in P7, the choice R608 makes by whether P1 is open.

## §3 Q2 to Q4 — the sort, its method and its counts

**How it was made.** The 292 ids come from the recount chain (2a), run in a scratch clone: exit 0, its JSON byte-equal to the committed one. The row census (2c) found each row's plan line and the code it names. Two passes of six agents each then read the 226 rows, in the same six batches: A (P2, P3; 34 rows), B (P4; 35), C (P5, P6; 36), and D, E, F (P7; 41, 41, 39). No agent read a batch twice, and the second pass was given neither the first's answers nor the census. Its words are `second_reader_prompt.txt`. The first reader's were the same, less the sentence on independence, plus instructions for the extra answers (what a fix touches, Run 7's use of the code, whether a failing test can exist, the unit key). Every answer carries a quoted fragment and a tag, and a program checked each fragment against the row or within 60 lines of the code line named: 226 and 226 rows, no fragment missing. This session then read 17 rows itself, the Class 1 FAST rows among them first, and changed no answer.

**Rows in Step 2 (E1).** 291 ids have one row of their own. `D26(b)` has none: the chain counts part (b) of row D26, and that row's text was used.

**The closing mark.** `**CLOSED**`, bare (25 rows) or with its date (7). Three rows, C34, C42 and C47, carry a dated mark that a later note undoes ("this row is reopened for…"); they are OPEN. D23's "**CODE CLOSED 2026-10-06**" is not the mark: the same cell says "OPEN for the refusal writer".

**The import census (2d).** From syntax trees only; its three negative controls held. `path_narrow` IN 87 files (27982 lines), OUT 115; `path_wide` IN 90 files (28893 lines), OUT 112; `measure_narrow` IN 87 files (27853 lines), OUT 115; `measure_wide` IN 97 files (32205 lines), OUT 105. It cannot follow two places: `engine/migrations/runner.py:309`, which imports each migration by name, so no row naming a migration was answered by census; and `scripts/advance_to_pdf_acquired.py:36`, an import of `sys`. The census settled little, because `run_pipeline.py` imports every stage: it answered both questions for 12 rows.

**Rows that name no code.** By the brief's rule (tokens in backticks, words ending `.py`) 82 OPEN rows name none. 45 of those name it in plain words, such as `distribution_monitor.check_distribution`; the census has a separate pass for them, and its result is a column of its own. 37 name none either way, 34 of them outside P1.

**SLOW by part, narrow** (a row may have several): s1 20, s2 40, s3 8, s4 2.
**SLOW by part, wide** (a row may have several): s1 20, s2 58, s3 26, s4 2.

**The Class 3 rows that sort SLOW under the narrow reading:** INT-g12-2 (s2), INT-g12-10 (s1), INT-h12-2 (s2), INT-i12-37 (s2), INT-i12-39 (s2), INT-i12-41 (s2), INT-i12-42 (s2), INT-i12-43 (s1 s2), INT-i12-47 (s2), INT-i12-60 (s2), INT-i12-65 (s2), INT-i12-67 (s2), INT-i12-76 (s4), INT-i12-87 (s2), I21 (s4), INT-j12-46 (s2), INT-j12-48 (s2), INT-j12-49 (s2), INT-l12-3 (s2), INT-l12-4 (s2), INT-l12-7 (s2), INT-l12-9 (s2), INT-l12-13 (s2), INT-l12-17 (s2), INT-l12-19 (s2), INT-l12-23 (s2), INT-l12-24 (s2 s3), INT-q12-1 (s2), INT-q12-3 (s2), INT-ad12-2 (s1), INT-ae12-1 (s2). Under the wide reading also: A-6, INT-i12-48, INT-i12-54, C48, A14, INT-j12-52, INT-j12-53, INT-j12-55, INT-ae12-2, INT-ak12-2. Several change only a telemetry field or a label, INT-i12-37, INT-i12-60, INT-i12-87, INT-q12-1 and INT-q12-3 among them: T1's words, "a value … that Run 7 stores", reach them.

**FAST and Class 1, narrow:** P2: B-F01, B-F03, INT-g6-2, INT-i12-16; P3: B-F05, B-F07, B-F08, INT-g2-1, INT-i12-21, INT-i12-72, E-METHODS, INT-j12-16; P4: B-F13, INT-i12-17, INT-i12-18, INT-i12-20, INT-i12-22, J8, A2, C42, INT-j12-3, INT-j12-4, INT-j12-5, INT-j12-6, INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-10, INT-j12-12, INT-j12-13, INT-j12-14, INT-j12-22; P5: B-F15, INT-i12-26, INT-i12-27, INT-i12-77, B18, C12, C37, C47; P6: INT-i12-25.

**FAST and Class 1, wide:** P2: B-F01, B-F03, INT-g6-2, INT-i12-16; P3: B-F05, B-F08, INT-g2-1, INT-i12-72, INT-j12-16; P4: INT-i12-17, INT-i12-18, A2, C42, INT-j12-3, INT-j12-4, INT-j12-5, INT-j12-6, INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-10, INT-j12-12, INT-j12-13, INT-j12-14, INT-j12-22; P5: INT-i12-77, B18, C12, C37, C47; P6: INT-i12-25.

**FAST under the narrow reading and SLOW under the wide:** B-F07, B-F09, B-F13, B-F15, A-6, INT-g3-1, INT-i12-20, INT-i12-21, INT-i12-22, INT-i12-26, INT-i12-27, INT-i12-28, INT-i12-35, INT-i12-48, INT-i12-54, C48, E-METHODS, A14, J8, INT-j12-29, INT-j12-30, INT-j12-34, INT-j12-52, INT-j12-53, INT-j12-55, INT-ae12-2, INT-af12-1, INT-ak12-2.

**The rows marked DIFFER**, 17 of 226. The two reads alone would give a different lane on 8 rows narrow and 12 wide; by the rule each of those is SLOW. On pin the reads never differ.

| Row | Package, class | Part | First read | Second read |
| --- | --- | --- | --- | --- |
| B-F04 | P3, 1 | s1 | yes: plan:7816: "and persisted with B-F06's ledger." (INFERRED) | unknown: plan:7816: "persisted with B-F06's ledger" (INFERRED) |
| B-F10 | P4, 1 | s1 | unknown: row: "supplied a PDF, its hash and the cause of a failure are printed only" (INFERRED) | no: row: "Download to a temp file and rename; refuse a package with more than one PDF to the manual list." (INFERRED) |
| B-F13 | P4, 1 | s2_wide | no: scripts/run_pipeline.py:140: "if start_idx <= STAGES.index("screen"):" (INFERRED) | yes: row: "survives a failed run into the next manifest" (INFERRED) |
| INT-i12-19 | P2, 1 | s2_narrow | unknown: engine/core/selection.py:95: "ref = resolve_parsed_text(conn, paper_id)" (INFERRED) | no: row: "no production caller: grep finds the definition only" (INFERRED) |
| INT-i12-26 | P5, 1 | s3_wide | no: row: "No production writer of reviewer events exists yet" (INFERRED) | unknown: row: "the reader then clears the row-2 conflict and returns the machine's value" (INFERRED) |
| INT-i12-27 | P5, 1 | s3_wide | no: row: "the writer counts claim ids" (INFERRED) | yes: row: "the reader skips row 6 and endorses the newest value" (INFERRED) |
| INT-i12-43 | P7, 3 | s1 | unknown: engine/migrations/022_run_kinds_and_audit_tables.py:378: "NOT NULL CHECK (verdict IN ({_in(AUDIT_VERDICTS)}))" (INFERRED) | no: engine/agents/audit_events.py:237: "except ValidationError as exc:" (INFERRED) |
| INT-i12-47 | P7, 3 | s2_narrow | yes: engine/core/run_manifest.py:548: "engine_state = g.state_tags[0] if g.state_tags else None" (INFERRED) | unknown: docs/session-reports/session-12/12i_review_w1/readers/L04.md:120: "wording, or one `git cat-file -t` check." (INFERRED) |
| INT-i12-76 | P7, 3 | s4 | no: row: "scripts/advance_to_pdf_acquired.py::main" (INFERRED) | yes: plan:1737: "**Retire at the freshman freeze (session 12).**" (READ) |
| INT-j12-11 | P2, 1 | s1 | no: row: "`complete_stage` and `reset_stage` erase it" (INFERRED) | unknown: engine/adjudication/workflow.py:129: "UNIQUE(stage_name)" (INFERRED) |
| INT-j12-15 | P4, 1 | s1 | unknown: row: "the stored classification has no model, digest, prompt or run" (INFERRED) | no: engine/core/run_manifest.py:1132: "INSERT INTO run_calls (run_id, stage, paper_id, request_hash, response_digest," (INFERRED) |
| INT-j12-48 | P7, 3 | s2_narrow | unknown: engine/utils/ollama_preflight.py:77: "wall_timeout=60.0" (INFERRED) | yes: engine/utils/ollama_preflight.py:279: "def require_preflight(models: list[str], runner_name: str, timeout: int = 30," (INFERRED) |
| INT-j12-49 | P7, 3 | s2_narrow | yes: engine/utils/ollama_preflight.py:147: "if total_vram > _VRAM_BUDGET_GB:" (INFERRED) | no: engine/utils/ollama_preflight.py:168: ""OLLAMA_MAX_LOADED_MODELS": "1"," (INFERRED) |
| INT-j12-55 | P7, 3 | s3_wide | yes: engine/exporters/docx_export.py:70: "It cannot be shown as evidence either" (INFERRED) | no: docs/session-reports/session-12/12j_review_w2/readers/L13.md:105: "wording, docs and unreachable edges" (INFERRED) |
| INT-l12-9 | P7, 3 | s2_narrow | unknown: row: "so a codebook edited during a long run is not re-read" (INFERRED) | no: row: "a second review opened in the same process after an in-place rewrite gets the stale object" (INFERRED) |
| INT-l12-24 | P7, 3 | s2_narrow | yes: engine/agents/audit_events.py:163: "codebook = load_codebook(Path(review_dir) / CODEBOOK_FILENAME)" (INFERRED) | no: engine/core/run_manifest.py:530: "if declared != spec.review_id:" (INFERRED) |
| INT-l12-24 | P7, 3 | s3_narrow | yes: engine/analysis/concordance.py:89: "codebook = load_codebook_beside(db_path)" (INFERRED) | no: engine/analysis/concordance.py:89: "codebook = load_codebook_beside(db_path)" (INFERRED) |
| INT-ae12-1 | P7, 3 | s2_narrow | no: engine/core/effective_config.py:215: "return "spec" if block is not None and name in getattr(block, "model_fields_set", ()) else "declared_default"" (INFERRED) | yes: engine/core/run_manifest.py:854: ""sent_keys": sorted(cfg.sent_keys), "sources": dict(cfg.sources)," (INFERRED) |

**SLOW only because an answer is unknown:** narrow 8 (B-F10, INT-g12-10, INT-h12-1, INT-i12-19, D20, INT-j12-15, INT-l12-9, INT-ad12-2); wide 8 (B-F10, INT-g12-10, INT-i12-19, INT-i12-26, D20, INT-j12-15, INT-l12-9, INT-ad12-2).

### Twenty rows quoted whole from the table

The rule: the rows read, in the table's order, every eleventh from the first, until there are twenty. Columns that hold only `-` are left out.

- **B-F01** — class: 1; package: P2; plan_line: 448; state: OPEN; code_files: engine/core/parsed_text.py engine/parsers/pdf_parser.py; test_files: tests/test_parse_quality.py; tokens_found: 6; tokens_not_found: 0; tokens_not_code: 1; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: no; run7_executes_wide: no; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: after a failed rename no committed ref names a missing file, and a retry does not set PARSED; unit_key: pdf-parser-publish-before-commit
- **B-F12** — class: 2; package: P3; plan_line: 459; state: OPEN; code_files: engine/agents/screener.py scripts/run_pipeline.py; tokens_found: 3; tokens_not_found: 0; tokens_not_code: 2; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: scripts tests; run7_executes_narrow: no; run7_executes_wide: no; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: a screen start with --limit is refused, or screens no more than the limit; unit_key: run-pipeline-limit-on-screen
- **INT-g2-1** — class: 1; package: P3; plan_line: 478; state: OPEN; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 2; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: NO CODE; run7_executes_wide: NO CODE; run7_reads_narrow: NO CODE; run7_reads_wide: NO CODE; test_possible: yes; test_or_why_not: a search advertising 25,000 works returns them all or raises, never 10,000 as success; unit_key: openalex-advertised-count
- **INT-g12-5** — class: 3; package: P7; plan_line: 502; state: OPEN; tokens_found: 4; tokens_not_found: 0; tokens_not_code: 1; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: docs; run7_executes_narrow: NO CODE; run7_executes_wide: NO CODE; run7_reads_narrow: NO CODE; run7_reads_wide: NO CODE; test_possible: no; test_or_why_not: ruled a design fact to record; keeping, changing or dropping pass 2 is decided at S4; unit_key: screener-dual-pass-design-fact
- **INT-i12-18** — class: 1; package: P4; plan_line: 547; state: OPEN; code_files_plain_words: engine/parsers/font_audit.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: no; run7_executes_wide: no; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: a signature font whose name does not join is reported as an unjoined residual, not as zero exposure; unit_key: font-audit-unjoined-font
- **INT-i12-29** — class: 2; package: P5; plan_line: 558; state: OPEN; code_files_plain_words: engine/core/run_manifest.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 1; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: no; run7_reads_wide: yes; test_possible: yes; test_or_why_not: open_run inside a caller's open transaction leaves that transaction uncommitted; unit_key: run-manifest-savepoint-commit
- **INT-i12-42** — class: 3; package: P7; plan_line: 571; state: OPEN; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: SLOW; lane_wide: SLOW; differ: agree; slow_because_narrow: s2; slow_because_wide: s2; s1_first: no; s1_second: no; s2_narrow_first: yes; s2_narrow_second: yes; s2_wide_first: yes; s2_wide_second: yes; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: affecting; pin_second: affecting; fix_touches: engine tests; run7_executes_narrow: NO CODE; run7_executes_wide: NO CODE; run7_reads_narrow: NO CODE; run7_reads_wide: NO CODE; test_possible: yes; test_or_why_not: an out-of-range confidence is recorded or logged, not silently stored as 1.0 or 0.0; unit_key: models-evidence-span-confidence
- **INT-i12-54** — class: 3; package: P7; plan_line: 583; state: OPEN; code_files_plain_words: engine/core/codebook.py engine/core/effective.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: SLOW; differ: agree; slow_because_wide: s3; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: yes; s3_wide_second: yes; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: yes; run7_reads_wide: yes; test_possible: yes; test_or_why_not: a claim valued 'nr' or ' NR' reads rule row 13 (or 12 when located), as 'NR' does; unit_key: effective-sentinel-predicate
- **INT-i12-65** — class: 3; package: P7; plan_line: 594; state: OPEN; code_files_plain_words: engine/utils/ollama_client.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: SLOW; lane_wide: SLOW; differ: agree; slow_because_narrow: s2; slow_because_wide: s2; s1_first: no; s1_second: no; s2_narrow_first: yes; s2_narrow_second: yes; s2_wide_first: yes; s2_wide_second: yes; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: no; run7_reads_wide: yes; test_possible: yes; test_or_why_not: a response with no prompt_eval_count leaves a run_calls row that says the input fit was not verified; unit_key: ollama-client-unverified-count
- **INT-i12-79** — class: 3; package: P7; plan_line: 615; state: OPEN; code_files: engine/core/extraction_events.py engine/core/reuse_key.py engine/core/selection.py; tokens_found: 6; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: no; run7_reads_wide: no; test_possible: no; test_or_why_not: two module docstrings; unit_key: core-docstring-batch
- **A16** — class: 2; package: P2; plan_line: 191; state: OPEN; code_files: engine/analysis/concordance.py engine/core/corpus.py; test_files: tests/test_concordance_pipeline.py; tokens_found: 5; tokens_not_found: 0; tokens_not_code: 6; lane_narrow: SLOW; lane_wide: SLOW; differ: agree; slow_because_narrow: s3; slow_because_wide: s3; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: yes; s3_narrow_second: yes; s3_wide_first: yes; s3_wide_second: yes; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: NO-BY-CENSUS; run7_executes_wide: NO-BY-CENSUS; run7_reads_narrow: yes; run7_reads_wide: yes; test_possible: yes; test_or_why_not: the spec's local arm is compared on its own codebook hash, not looked up in cloud_extractions; unit_key: concordance-schema-parity-arm
- **D26(b)** — class: 1; package: P6; plan_line: 320; state: OPEN; code_files: engine/core/events.py; tokens_found: 1; tokens_not_found: 0; tokens_not_code: 5; lane_narrow: SLOW; lane_wide: SLOW; differ: agree; slow_because_narrow: s1; slow_because_wide: s1; s1_first: yes; s1_second: yes; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: migration live database tests; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: a claim_inputs row with a NULL extraction_uid is refused by the schema; unit_key: migration-023-claim-inputs
- **B2** — class: 1; package: P5; plan_line: 198; state: OPEN; code_files: engine/analysis/scoring.py; tokens_found: 3; tokens_not_found: 0; tokens_not_code: 6; lane_narrow: SLOW; lane_wide: SLOW; differ: agree; slow_because_narrow: s3; slow_because_wide: s3; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: yes; s3_narrow_second: yes; s3_wide_first: yes; s3_wide_second: yes; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: NO-BY-CENSUS; run7_executes_wide: NO-BY-CENSUS; run7_reads_narrow: yes; run7_reads_wide: yes; test_possible: yes; test_or_why_not: a number contained in a different number, and equal numbers in different units, do not MATCH; unit_key: scoring-number-unit-match
- **INT-j12-5** — class: 1; package: P4; plan_line: 639; state: OPEN; code_files: engine/adjudication/abstract_adjudication_html.py; tokens_found: 4; tokens_not_found: 0; tokens_not_code: 2; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: no; run7_executes_wide: no; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: a decision made by a category batch button is marked as such in the exported JSON and in the stored row; unit_key: abstract-adjudication-html-batch-exclusion
- **INT-j12-16** — class: 1; package: P3; plan_line: 650; state: OPEN; code_files: engine/search/pubmed.py; tokens_found: 6; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: no; run7_executes_wide: no; run7_reads_narrow: NO-BY-CENSUS; run7_reads_wide: NO-BY-CENSUS; test_possible: yes; test_or_why_not: a fetch that returns fewer records than PubMed counted raises or records the shortfall; unit_key: pubmed-fetched-count
- **INT-j12-30** — class: 2; package: P7; plan_line: 664; state: OPEN; code_files: engine/utils/background.py; tokens_found: 3; tokens_not_found: 0; tokens_not_code: 1; lane_narrow: FAST; lane_wide: SLOW; differ: agree; slow_because_wide: s2; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: yes; s2_wide_second: yes; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: no; run7_reads_wide: no; test_possible: yes; test_or_why_not: the tmux relaunch command carries PYTHONPATH, the restart opt-out and the API-key variables set at launch; unit_key: background-env-handoff
- **INT-j12-44** — class: 3; package: P7; plan_line: 678; state: OPEN; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine tests; run7_executes_narrow: NO CODE; run7_executes_wide: NO CODE; run7_reads_narrow: NO CODE; run7_reads_wide: NO CODE; test_possible: yes; test_or_why_not: a review or category name holding a quote does not break the page's script, and the page makes no network request; unit_key: adjudication-html-batch
- **INT-j12-56** — class: 3; package: P7; plan_line: 690; state: OPEN; code_files: engine/analysis/metrics.py; tokens_found: 3; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: engine docs; run7_executes_narrow: NO-BY-CENSUS; run7_executes_wide: NO-BY-CENSUS; run7_reads_narrow: yes; run7_reads_wide: yes; test_possible: no; test_or_why_not: the fix corrects the name of the method in a comment and in documents; the formula is kept on purpose; unit_key: metrics-ci-label
- **INT-l12-10** — class: 3; package: P7; plan_line: 712; state: OPEN; code_files: scripts/run_pipeline.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 0; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: scripts; run7_executes_narrow: yes; run7_executes_wide: yes; run7_reads_narrow: NO-BY-CENSUS; run7_reads_wide: NO-BY-CENSUS; test_possible: no; test_or_why_not: an unused import has no behaviour a test could find wrong; unit_key: run-pipeline-dead-import
- **INT-m12-3** — class: 3; package: P7; plan_line: 811; state: OPEN; test_files: tests/analysis/paper1/test_judge_pass2.py; tokens_found: 2; tokens_not_found: 0; tokens_not_code: 3; lane_narrow: FAST; lane_wide: FAST; differ: agree; s1_first: no; s1_second: no; s2_narrow_first: no; s2_narrow_second: no; s2_wide_first: no; s2_wide_second: no; s3_narrow_first: no; s3_narrow_second: no; s3_wide_first: no; s3_wide_second: no; s4_first: no; s4_second: no; pin_first: not affecting; pin_second: not affecting; fix_touches: tests; run7_executes_narrow: NO-BY-CENSUS; run7_executes_wide: NO-BY-CENSUS; run7_reads_narrow: NO-BY-CENSUS; run7_reads_wide: NO-BY-CENSUS; test_possible: yes; test_or_why_not: the fixture's copy of review.db is made through the online backup API; unit_key: test-judge-pass2-live-copy

## §4 Q5 — the lanes by package

The counts are in the blocking answers (2 and 8). The five largest candidate units of each package, under the wide reading:

| Package | Lane | unit_key | Rows |
| --- | --- | --- | --- |
| P2 | FAST | codebook-sha256-file-bytes | 1: INT-i12-51 |
| P2 | FAST | database-open-missing-review | 1: INT-i12-74 |
| P2 | FAST | db-backup-restore-exclusion | 1: B-F03 |
| P2 | FAST | db-fingerprint-separator | 1: B-F16 |
| P2 | FAST | distribution-monitor-spec-thresholds | 1: INT-i12-16 |
| P3 | FAST | openalex-advertised-count | 2: B-F08, INT-g2-1 |
| P3 | SLOW | methods-section-recorded-calls | 2: B-F07, E-METHODS |
| P3 | FAST | database-add-papers-doi | 1: B-F05 |
| P3 | FAST | pubmed-fetched-count | 1: INT-j12-16 |
| P3 | FAST | pubmed-term-parentheses | 1: INT-j12-28 |
| P4 | FAST | screening-adjudicator-one-transaction-import | 3: A2, C42, INT-j12-22 |
| P4 | FAST | adjudication-html-draft-state | 2: INT-j12-14, INT-j12-25 |
| P4 | SLOW | ft-screener-reason-code-validation | 2: INT-i12-20, INT-i12-35 |
| P4 | FAST | abstract-adjudication-html-batch-exclusion | 1: INT-j12-5 |
| P4 | FAST | abstract-adjudication-html-keyboard-focus | 1: INT-j12-4 |
| P5 | FAST | adjudication-schema-ensure-commit | 2: C12, C37 |
| P5 | SLOW | concordance-grid-no-value | 2: INT-j12-1, INT-j12-2 |
| P5 | SLOW | review-workbook-text-cell | 2: B-F15, INT-g3-1 |
| P5 | FAST | events-against-claims-cell | 1: INT-i12-70 |
| P5 | FAST | human-import-nr-sentinel | 1: B18 |
| P6 | SLOW | audit-events-refusal-event | 2: D22, D23 |
| P6 | SLOW | migration-023-claim-inputs | 2: D25, D26(b) |
| P6 | FAST | migrations-runner-include-data | 1: INT-i12-25 |
| P6 | FAST | migrations-runner-receipt-gap | 1: INT-i12-34 |
| P6 | SLOW | cloud-schema-table-shape | 1: C10 |
| P7 | FAST | core-docstring-batch | 9: HK-WITHMODEL, INT-g12-3, INT-i12-55, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-83, INT-l12-21 |
| P7 | FAST | extractor-docstrings | 3: INT-i12-85, INT-i12-88, INT-i12-89 |
| P7 | SLOW | contracts-step-violation-codes | 2: INT-l12-4, INT-l12-17 |
| P7 | SLOW | extractor-duplicate-retry-row | 2: INT-l12-23, INT-q12-3 |
| P7 | SLOW | ollama-preflight-timeout | 2: INT-j12-48, INT-l12-7 |

Three keys have rows in both lanes of one package and are counted in each: extractor-duplicate-retry-row, ollama-preflight-vram-and-env, screeners-paper-id-run-calls. P7's keys were set by three readers who did not see each other's, so a unit that spans two of their batches would be counted twice.

## §5 Q6 — the steps of an open, a closeout and a wrap

`steps_12ap_sort.tsv`, 47 steps: 27 of the open, 13 of the closeout, 7 of the wrap. For 15 the log records no catch; each such line carries the search that looked, over the fenced rulings only, so a catch recorded only in a table row of an early session would be missed. What a step protects is this session's reading. Nothing here says which steps a lane keeps.

| process | step | what it does | what it protects | ruling that records a catch | quoted line, or the search that found none | cost the record measures |
| --- | --- | --- | --- | --- | --- | --- |
| open | form: twelve form files hashed and their Section 2s read whole | fixes how each step is run by the earlier open briefs | the record | R863(h) | "the form's Section 2 read after step 0 and before item 0, is a departure of CC's with no effect" | the twelve files are 7,029 lines; the time is not measured |
| open | 0a: list the scheduled jobs run since the last read | finds which nightlies and health jobs are owed a read | the engine; the record | none found | search of the decision log's 1466 fenced clauses for /nightly/ within 200 characters of /mismatch\|cannot be found\|missing nightly/: 1 hit(s) (R749(b)), read; none records a catch at this step | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0b: HEAD, parent, clean tree, level, one worktree; engine tree equal to the last engine commit | shows the tree the session builds on is the closed one | the engine; the record | none found | search of the decision log's 1466 fenced clauses for /HEAD\|worktree/ within 200 characters of /step 0\(?b\|0b/: 0 hit(s), read; none records a catch at this step | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0c: the brief's clone readings re-read on the box (plan, rules files, directories, tools, references) | catches a value the brief carries wrongly before anything rests on it | the record | R710(a) | "The stop is correct and the error is the architect's: the brief's I2 and R15 named" | within step 0, 19:28:01 to 19:29:46 UTC, by a script |
| open | 0d: claude-config: every commit since the close classed; clean but for ledger rows | keeps this lane's ledger rows and lane lines intact among other lanes' commits | the record; other lanes | R654(a) | "The stop at step 0(d) was correct: R653(c) provides for another lane's wrap that has committed rows" | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0e: the lane-line file against primer.md, by content | shows the last wrap's summary is in place and unchanged | the record | R834(a) | "I1 of the 12ak-OPEN brief carried a line number inside a blocking item" | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0f: leftovers of the earlier CC session: processes, units, timers, a later session | finds a process or a session of this lane that could still write | the engine; the live database; the record | R730(a) | "an expectation about a foreign tmux session's persistence written from the wrap report instead of left to CC to read" | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0g: listings of scratch and the temp root; the project primer's block | records what is on disk beside the repository | the record | R849(f) | "three top-level scratch entries the brief's list did not account for, counted and not named, is a reading" | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 0h: between-session readings: health job's script, snapshot timer, Ollama, clones, refs, lane-model list, held files | finds a change of the host or of the repository made between sessions | the engine; the record; other lanes | R842(c) | "The host was rebooted between the sessions, a reading" | within step 0, 19:28:01 to 19:29:46 UTC; one committed file of 196 lines |
| open | 0i: the rules file regenerated at HEAD into scratch (this open's only) | shows the generator reproduces the file before it is changed | the record | none found | search of the decision log's 1466 fenced clauses for /regenerat/ within 200 characters of /\bSTOP\b\|stopped\|The stop/: 2 hit(s) (R775(b), R796(c)), read; none records a catch at this step | within step 0, 19:28:01 to 19:29:46 UTC |
| open | 1a: each health job read | records the models' state and kernel memory errors that bear on Run 7 | other lanes; nothing found for the engine | R692(c) | "qwen3.6:35b-a3b read as an empty response to a generate that returned 200 after 80.7 s" | not measured on its own |
| open | 1b: each nightly read line for line, its ids against the gate's | shows the suite still passes on the closed tree, run by something other than this session | the engine | none found | search of the decision log's 1466 fenced clauses for /nightly/ within 200 characters of /mismatch\|did not match\|red run/: 1 hit(s) (R749(b)), read; none records a catch at this step | its read is not measured; the nightly itself ran 1140.38 s |
| open | 2a: the ruling file written once and hashed against the architect's copy | keeps a ruling's text as issued | the record | R738(b) | "r737.txt was first written with a line not in Section 1 and patched before its hash" | not measured on its own |
| open | 2b: the block rendered, compared with its model, appended by the tool | puts the ruling in the decision log in one form | the record | R720(b) | "the brief's R15 clause omitted the partner-block naming the pair form carries" | not measured on its own |
| open | 2c: the lane-line copy committed | keeps the summary the wrap applied in this repository | the record | none found | search of the decision log's 1466 fenced clauses for /lane-line copy/ within 200 characters of /stop is\|error\|wrong/: 0 hit(s), read; none records a catch at this step | not measured on its own |
| open | 2c3: the id list and the rules file changed as ruled (this open's only) | keeps the standing rules current | the record | none found | search of the decision log's 1466 fenced clauses for /standing_rules_ids\|id list/ within 200 characters of /stop is\|error\|wrong/: 3 hit(s) (R827(e), R840(f), R859(g)), read; none records a catch at this step | not measured on its own |
| open | 2d: the brief committed as pasted and hashed | lets the architect compare what was run with what was issued | the record | R796(a) | "R784(g)(v)'s check has not yet found a paste difference" | not measured on its own; 1,102 lines committed |
| open | 2e and 2f: the item-0 check, chained to its commit; fingerprint around the push; the ledger row | refuses a commit that carries anything but what was ruled | the record; the live database | R679(a) | "The stop at 2e was correct" | 19:30:03 to 19:31:16 UTC, the check written anew |
| open | 3a and 3a2: the open check's expected file; each reference read by its reader first | finds a reference file the tool cannot parse before the tool runs | the record | R826(a) | "The cause is the form of 12ai_close/retention_close.txt" | not measured on its own |
| open | 3b: session_open_check.py: repositories, plan, fingerprint, codebook and spec, pins, database checks, retained copies, probe scratch, nightly, Ollama | one comparison of the whole state with the close | the engine; the live database; the record | R826(a) | "The stop at step 3b is correct: a check that crashes is a failed check" | not measured on its own |
| open | 3c: the recount in a scratch clone | shows the pre-tag list still counts as it did | the record | none found | search of the decision log's 1466 fenced clauses for /recount/ within 200 characters of /stop is\|wrong\|miscount/: 0 hit(s), read; none records a catch at this step | not measured on its own; one clone left on disk |
| open | 3d: the R510 count at two commits | shows item 0 moved no row | the record | none found | search of the decision log's 1466 fenced clauses for /R510/ within 200 characters of /stop is\|wrong\|miscount/: 0 hit(s), read; none records a catch at this step | not measured on its own |
| open | 3e, the hold: the gate waits for another lane's suite or encode | keeps the gate's wall time readable and the box unloaded | the engine; other lanes | R866(c) | "launched as the unit gate-12ap_open at 19:46:06 UTC after a hold from 19:32:45 to 19:46:00 UTC" | 795 s |
| open | 3e, the gate: the standard suite as a unit, ids and durations compared | shows the suite passes on the tree the session starts from | the engine | none found | search of the decision log's 1466 fenced clauses for /OPEN/ within 200 characters of /\bred\b\|tests? failed/: 1 hit(s) (R791(a)), read; none records a catch at this step | 1,290.01 s |
| open | 3e, the band: the wall time against four earlier gates | would show the suite or the host had slowed | the engine | R866(c) | "another lane's full test suite ran from 19:52:00 UTC to past the gate's exit" | none beyond the gate |
| open | 3f: collection, one test file, the inventory check, three diffs, after the gate | shows the tree did not move under the gate | the engine; the record | R866(f) | "the three diff files of 12ao_close/ were written at a graph width their first lines do not state" | not measured on its own |
| open | 4: the evidence committed, less files that name another lane's place | puts the gate's evidence where a later reader can check it | the record; other lanes | R851(d) | "One file was held out of the evidence commit and stays in scratch unedited" | 20:07:57 to 20:09:07 UTC; 24 files, 14,107 lines |
| closeout | 0: pre-check | as the open's 0b to 0f, at the end of the session | the engine; the live database; the record; other lanes | R846(a) | "claude-config's working tree was not clean for a reason R654(d) does not cover" | not measured on its own |
| closeout | 1a, 1b, 1i: the rulings' files, their blocks and the brief file | as the open's 2a, 2b and 2d | the record | R718(a) | "step 4a's open date was the architect's, written from memory" | item 0 landed at 01:37:31 UTC; the brief is 844 lines |
| closeout | 1c to 1g: the closing mark, the units line, rows opened, dated notes | keeps the list's state where the list is read | the record | R717(b) | "the brief's placeholder put two test ids into a sentence written for one" | within item 0 |
| closeout | 1h: a standing rule's id, gloss and the regeneration | keeps the standing rules current | the record | R766(b) | "The 17 "Named by" lines are accepted" | within item 0 |
| closeout | 1j and 1k: the item-0 check and its chain | refuses a commit that carries anything but what was ruled | the record | R852(a) | "a check derived from the 12al closeout's by named replacements kept one key of the old ruling, and crashed on it" | within item 0; a check of 18,483 bytes |
| closeout | 2a: measurements: diffs, ids, durations, database checks, pins, host state, retained copies, held files | records the state the next open compares with | the engine; the live database; the record | R832(e) | "the tool's own output is not pasted into it" | 01:38 to 01:42 UTC |
| closeout | 2b: the jobs read | as the open's step 1 | the engine | none found | search of the decision log's 1466 fenced clauses for /nightly/ within 200 characters of /mismatch\|did not match\|red run/: 1 hit(s) (R749(b)), read; none records a catch at this step | not measured on its own |
| closeout | 2c: the recount, a new script when a row opens; R510 | records how the list moved in the session | the record | none found | search of the decision log's 1466 fenced clauses for /recount\|R510/ within 200 characters of /stop is\|wrong\|miscount/: 0 hit(s), read; none records a catch at this step | not measured on its own; one clone left on disk |
| closeout | 2d: the band computed | cuts the wall-time band for the next session | the engine | R847(c) | "ordered R677(f)'s figure cut from all five gates of this host state, and R677(f) cuts from the last four" | not measured on its own |
| closeout | 2e: the expected-nightly file, read by its reader before it is staged | gives the next nightlies something to be read against | the engine | none found | search of the decision log's 1466 fenced clauses for /expected.nightly\|expected nightly/ within 200 characters of /stop is\|wrong\|error/: 0 hit(s), read; none records a catch at this step | not measured on its own |
| closeout | 2f: the lane line drafted for the global primer | carries this lane's state to other sessions on the host | the record; other lanes | R637(a) | "that the lane line landed "with those rows", is wrong" | not measured on its own; the file is 10 lines |
| closeout | 2g: the closure paragraphs and the next session's expected values | carries the session's account and the next open's values | the record | R646(a) | "are wrong as written: three rows landed in 92aba14" | 01:42 to 01:46 UTC; 44,281 bytes of text |
| closeout | 2h: the closeout check, the hold-out scan and the commit | refuses a closeout that touches anything but the plan and its directory | the record; other lanes | R852(a) | "A check that crashes is a check that failed" | landed at 01:47:19 UTC |
| wrap | R865(g): the lane line approved, changed as ruled, applied by content | puts this lane's five lines in the global primer | the record; other lanes | R848(a) | "R847(h) counted the lane line's "+" lines from the closeout report's layout and not from the file" | applied at 02:33:26 UTC, 46 minutes after the closeout, the PI's read between them |
| wrap | /wrap steps 0 and 1: the session identified; tasks it armed and queued messages | finds a background task that would outlive the session | the engine; the record | R866(b) | "The wrap of session 0073aa44 had printed no clean verdict" | not measured |
| wrap | /wrap step 2: git: staged by name, committed, pushed when a fast-forward, measured at origin | leaves no commit only on this disk | the record | none found | search of the decision log's 1466 fenced clauses for /\bwrap\b/ within 200 characters of /unpushed\|behind origin\|not pushed/: 0 hit(s), read; none records a catch at this step | not measured |
| wrap | /wrap step 4: the global primer proposed as a diff | carries host-wide state | the record; other lanes | none found | search of the decision log's 1466 fenced clauses for /\bwrap\b/ within 200 characters of /global primer/: 10 hit(s) (R803(h), R811(h), R816(h), R825(h), R833(h), R841(h), R847(j), R853(i), R860(h), R865(i)), read; none records a catch at this step | not measured |
| wrap | /wrap step 4b: the ledger settled | leaves no hook row uncommitted | the record; other lanes | R646(a) | "claude-config 92aba14 is another session's wrap and is accepted as found" | not measured |
| wrap | /wrap step 4c: the project primer written, its earlier state copied first | carries the working state to the next session | the record | none found | search of the decision log's 1466 fenced clauses for /\bwrap\b/ within 200 characters of /project primer/: 10 hit(s) (R803(h), R811(h), R816(h), R825(h), R833(h), R841(h), R847(j), R853(i), R860(h), R865(i)), read; none records a catch at this step | not measured |
| wrap | /wrap step 5: the closeout block and the verdict | states whether the session may exit | the record | R866(b) | "The wrap of session 0073aa44 had printed no clean verdict" | not measured |

## §6 Figures for a re-estimate; no forecast

- Rows and candidate units by lane and package: the blocking answers, 2 and 8.
- P1's units, the first and the last commit of `a579915..HEAD` whose subject names each (`census_rows_12ap_sort.py p1`). A subject that names a unit in passing counts, so U09's last commit, for one, is later than its work:

| Unit | Commits | First | UTC | Last | UTC |
| --- | --- | --- | --- | --- | --- |
| U01 | 2 | 10cc974 | 2026-10-11 20:48:58 | f323708 | 2026-10-11 20:54:45 |
| U02 | 2 | 13822e6 | 2026-10-11 21:22:28 | e2189c1 | 2026-10-11 22:29:54 |
| U03 | 2 | bc93976 | 2026-10-11 22:48:50 | 822f1fb | 2026-10-11 23:02:24 |
| U04 | 6 | 36de472 | 2026-10-11 23:21:05 | 304b13a | 2026-10-12 00:00:50 |
| U05 | 2 | 6a9b58c | 2026-10-12 00:23:39 | ace5388 | 2026-10-12 00:33:42 |
| U06 | 3 | e52c17e | 2026-10-12 01:10:25 | b6f7fc1 | 2026-10-12 01:40:45 |
| U07 | 3 | ab240d9 | 2026-10-12 01:48:44 | ed112d1 | 2026-10-12 02:35:54 |
| U08 | 3 | 3b4b6a7 | 2026-10-12 02:47:00 | 736e2c9 | 2026-10-12 03:12:34 |
| U09 | 4 | e816afa | 2026-10-12 03:22:32 | ef5e7fb | 2026-10-17 00:06:19 |
| U10 | 3 | a332f36 | 2026-10-12 04:06:15 | af9a46b | 2026-10-12 04:28:55 |
| U11 | 3 | e2d76a2 | 2026-10-12 04:41:08 | e9944d7 | 2026-10-12 05:04:25 |
| U12 | 27 | b2d3dfa | 2026-10-12 19:08:27 | f723c6e | 2026-10-15 05:59:47 |
| U13 | 6 | 57c1604 | 2026-10-15 14:46:33 | d7bafc4 | 2026-10-19 01:57:50 |
| U14 | 5 | 134f41b | 2026-10-19 16:41:42 | cb27494 | 2026-10-19 17:28:48 |
| U15 | 5 | 01751e7 | 2026-10-19 17:42:01 | 5a250c6 | 2026-10-20 20:55:45 |
| U16 | 8 | a50e067 | 2026-10-22 02:37:10 | 0ceec48 | 2026-10-22 17:06:25 |
| U17 | 7 | 87e416b | 2026-10-24 16:36:51 | c5ab505 | 2026-10-24 19:04:03 |
| U18 | 7 | b2557a5 | 2026-10-28 17:19:13 | 81db498 | 2026-10-29 21:48:33 |
| U19 | 6 | a6cfc10 | 2026-10-30 01:55:19 | c5e11e8 | 2026-10-30 04:02:33 |
| U20 | 10 | 697f0db | 2026-10-30 18:54:23 | ca12c30 | 2026-10-30 23:07:54 |
| U21 | 13 | 42e21de | 2026-10-31 04:26:35 | 228ee31 | 2026-10-31 06:44:58 |
| U22 | 8 | 718ef7f | 2026-10-31 19:35:47 | 6095e6c | 2026-11-01 01:30:50 |
| U23 | 7 | c83b0d5 | 2026-11-02 04:25:10 | 6cb4ab6 | 2026-11-02 05:37:10 |
| U24 | 6 | 2b0badd | 2026-11-09 04:22:07 | 7732a4f | 2026-11-09 05:37:54 |
| U25 | 5 | d488573 | 2026-11-09 06:14:06 | 0854f29 | 2026-11-09 16:38:40 |
| U26 | 5 | 5e38485 | 2026-11-09 17:01:30 | 5895e8c | 2026-11-09 18:38:49 |
| U27 | 5 | dd1b0b5 | 2026-11-09 19:00:10 | 1f0b364 | 2026-11-09 19:42:26 |
| U28 | 6 | c4e13f6 | 2026-11-09 20:03:09 | 840db24 | 2026-11-09 23:17:30 |
| U29 | 6 | ffc6c38 | 2026-11-11 03:46:48 | 7ddabca | 2026-11-11 05:58:32 |
| U30 | 5 | faa6729 | 2026-11-11 05:31:21 | d7a0bf7 | 2026-11-20 21:40:42 |
| U31 | 9 | fed257b | 2026-11-23 05:17:37 | cdcec11 | 2026-11-29 21:08:24 |
| U32 | 6 | cdcec11 | 2026-11-29 21:08:24 | 7265c08 | 2026-11-30 00:27:08 |
| U33 | 6 | 7cb7065 | 2026-12-09 07:12:47 | 0fa9748 | 2026-12-10 04:52:55 |
| U34 | 6 | 0727590 | 2026-12-10 23:02:04 | b2a477a | 2026-12-11 04:06:26 |
| U35 | 6 | 8d632cf | 2026-12-12 21:49:53 | 2fa8c13 | 2026-12-15 04:54:12 |
| U36 | 6 | deb68e3 | 2026-12-16 07:02:39 | f9f455e | 2026-12-17 01:37:31 |
| U37 | 9 | 1e15b50 | 2026-10-23 16:35:38 | 553609a | 2026-10-23 23:30:53 |
| U38 | 5 | 553609a | 2026-10-23 23:30:53 | 9ea15a5 | 2026-10-24 05:26:40 |
| U39 | 6 | 88e28bb | 2026-10-26 02:45:08 | 39a87ab | 2026-10-26 17:05:31 |
| U40 | 6 | 6bfbe36 | 2026-11-09 20:36:51 | 0814545 | 2026-11-11 03:18:34 |
| U41 | 3 | ee20dba | 2026-11-20 05:23:20 | 03abfaf | 2026-11-20 06:09:40 |

41 units are named by a subject, U13 (the rehearsal, outside the count of forty) among them; none is without one.

## §7 Options for the lanes ruling, each with what it costs; none is recommended as decided

**7.1 Which reading draws the line.**
- (a) Narrow: 63 SLOW, 163 FAST. It costs the assurance on 28 rows that bear on the re-screen, the cloud arms, the export or the judge pass; a fault there would reach Paper 1 or the corpus by a later step than Run 7's own command.
- (b) Wide: 91 SLOW, 135 FAST. It costs 28 more rows in the slow lane, or 24 more slow candidate units.
- (c) One answer for each entry point in doubt. The re-screen is the one that can change which papers Run 7 processes (R516, R546). It costs one more ruling, and a re-run of the join with other entry points.

**7.2 The Class 1 rows that sort FAST.**
- (a) They go FAST, as T1 has it: 41 narrow, 31 wide. R508 gives Class 1 "Full process"; this would change that for them.
- (b) Every Class 1 row is SLOW: FAST falls to 122 narrow or 104 wide. It costs that many more slow rows, most of them screening, acquisition and importer code.
- (c) They go FAST with one more control, for example the reviewer answering for each such row by name. It costs reviewer time and a rule to write.

**7.3 The Class 3 rows that sort SLOW** (31 narrow, 41 wide).
- (a) They stay SLOW. It costs the one batched pass the plan gives Class 3.
- (b) s2 is re-worded so that a telemetry field or a label is not "a value Run 7 stores". It costs the guard on what a later reader of Run 7's telemetry sees, and those rows would need a third answer, since this sort did not separate telemetry from claims.
- (c) They land before the freeze as one batch of their own, with the six pin-affecting rows first. It costs one slow brief, and R608's re-run of the rehearsal if P1 has closed by then.

**7.4 FAST rows with no behaviour to test** (39 in either reading).
- (a) A batch of wording, checked by a reviewer against each row's text. It costs the failing test the option asks of each row.
- (b) A grep or census test for each where one can be written. It costs tests that pin wording.

**7.5 P1's close, and with it R608's branch for the six pin-affecting rows.**
- (a) The 33 OPEN rows are closed at one item 0, each on the test and gate the table names. It costs the reading of each row's test against its text, which this sort did not do; three rows need their test named anew, and six say something is owed.
- (b) P1 stays open until the six pin-affecting rows have joined its tail. It costs a later close. R608 places that tail before the comparison rehearsal, which ran in session 12r (`ef12a41`, committed 2026-10-19), so whether it is run again for them would still need a ruling.
- (c) P1 closes by a ruling on its units, its OPEN rows keeping their state. It costs the meaning of the mark, and every count that reads it.

**7.6 Option C, after the tag** (89 rows narrow, 72 wide).
- (a) Not taken. It costs nothing of the record: R460, R512 and R540 stand.
- (b) Taken for the FAST rows among them, 81 narrow or 66 wide. It reverses R460 ("the engine as a whole, not Run 7, is the product"), R512 for the outside findings among them, and R540's order; and the tag would then name a state with 24 (wide) or 30 (narrow) known Class 1 rows open.
- (c) Taken only for rows settled by census, 12. It costs the same three rulings for a small gain.

**7.7 What R866(g) and (h) leave open beside these,** for which this sort gives figures and no option: the fast lane's branch and merge, its one suite run, its reviewer, its report and its stops; which steps of §5 it keeps; and whether a job like the one beside 12ap-OPEN's gate belongs in the hold.

## §8 Findings

Listed under R509 and not acted on. Each was seen by a reader; those marked (checked) were read again at HEAD by this session.

1. **Gone or fixed already.** INT-n12-2: the one file it names, `analysis/paper1/runner_smoke_phase2a.py`, is not at HEAD (checked; set aside). INT-i12-75: `scripts/smoke_test_fixes.py` was retired in `954796e` (checked). INT-l12-11: an unquoted `date` or `version` is refused at load (`engine/core/codebook.py:294`; checked). INT-i12-67: `ConnectionError` is in the run-fault tuple and is re-raised before it is classified (`engine/core/extraction_events.py:470`, `:505`; checked).
2. **Closed in effect, read from the code and not run.** INT-j12-21: the extraction-entry importer opens its manifest through `open_run`, which refuses a codebook that declares another review (`engine/core/run_manifest.py:530`; `engine/adjudication/import_extraction_entry.py:283`; checked for that importer).
3. **Half fixed.** B-F08: `pyalex` is pinned (`requirements.txt:4`; checked), the count check is absent. INT-i12-74: `DATA_ROOT` is anchored to the repository (`engine/core/database.py:21`; checked), a mistyped name still makes a tree. INT-l12-23: its F1 is fixed (`engine/agents/extractor.py:939`; checked). INT-i12-41: two of its four items. INT-i12-64: the log path no longer follows the working directory (`engine/utils/background.py:49`; checked). I20: the live `ps` read is patched (`tests/test_ollama_preflight.py:226`; checked), the gate's wall time remains. INT-l12-6: its one caller is retired, and no code under the three roots calls `audit_span` (checked). INT-l12-24: `open_run` covers the runs, not the loaders.
4. **Mis-described at HEAD.** C42 quotes full-text code that is gone; the abstract importer's half stands (checked for the full-text half). INT-g6-2's note names `scripts/rescreen_with_specialty.py`, which is not at HEAD (checked); the two UPDATEs stand. A-5: `units.py` imports `sentence_spans`, not `sentences` (checked). INT-h12-2: its prompt fixes have landed and its own note refutes its mechanism. INT-ae12-1: the two readers disagree on whether its finding holds. C10: one reader holds its main finding closed by migration 018, read from the plan only.
5. **Two scripts under `analysis/eval/` import a name that does not exist.** `run_local_ab.py:34` and `smoke_regression01.py:28` import `MODEL` from the extractor, which no longer defines it (checked). It is part of HK-12C's notes.
6. **The record disagrees with itself on when two things are retired.** INT-i12-76 and I21 are P7's, and the retention ledger puts the same retirements "at the freeze". The second reader, answering from the ledger, called INT-i12-76 SLOW.
7. **The command for Run 7 is in no line the brief's 2b lists.** It is R350's. The lines listed agree with it and name the script only. `docs/architecture/pipeline.md:29` gives an older form of the command.
8. **Two lines of the record disagree on the full-text re-screen.** The freshman row says "FT screening is not re-run in freshman"; R516, a later ruling, orders a re-screen before Run 7. That is why the screener is in the wide reading.
9. **The live spec has `elicitation: false`** (`review_specs/surgical_autonomy.yaml:62`). The readers answered s2 for the elicited run the freeze is planned to turn on.
10. **This session's own faults, caught before use.** The answer validator crashed on two rows whose census cell had another shape; it was corrected and every file validated again, with no answer changed. The table of steps first claimed searches that had not been run; the program now runs them.

## §9 What could not be established read-only

- **A file that is IN is not shown to be executed.** The import census proves only that a file cannot run. For 69 rows narrow and 54 wide, option C's answer rests on one reader's reading of the call path, not on a trace.
- **A lane is read from a row's text and its stated fix.** A fix designed differently at a package's Phase A could change its lane. Where a row states no design the readers answered for the smallest change.
- **Both reads were made by agents of one model family,** from the same terms file. Their agreement on 209 of 226 rows shows the terms are read alike; it does not show that the terms are right.
- **What a fix touches, Run 7's use of the code, the failing test and the unit key have one read,** as the brief orders.
- **Whether a row's finding is still true** was not read for each row (R607(a)'s confirmation). §8's list is what was noticed.
- **Search, screening, parsing and acquisition rows are FAST because Run 7 starts at extract.** If a paper is parsed or screened again on live before Run 7, the code of those rows would write what Run 7 reads.
- **The human arm is outside §0's measurement.** The record's lines name the concordance, the export and the judge pass. B18 and INT-i12-77, on the human workbook importer, are FAST for that reason, though a later comparison with human extraction would read what it writes.
- **Rows answered unknown:** B-F04, B-F10, D20, INT-ad12-2, INT-g12-10, INT-h12-1, INT-i12-19, INT-i12-26, INT-i12-43, INT-i12-47, INT-j12-11, INT-j12-15, INT-j12-48, INT-l12-9. Each waits on a design its row leaves open.
- **A wrap's steps have no recorded times,** and most steps of an open and a closeout are not timed on their own.

*Addendum 2026-12-17 (12ap-TRACE item 0, R867(b)):* §0 says "One sentence of the readers' instructions is this session's and not the brief's". Three were, as `second_reader_prompt.txt` shows: "Every commit changes the commit hash a run manifest records; that alone is not a yes.", which §0 quotes; "A change only to a comment, a docstring, a document or a test is a no."; and "code that would write differently in some later run is s2's question, not s1's". Both readers had all three. The lines above are not edited.

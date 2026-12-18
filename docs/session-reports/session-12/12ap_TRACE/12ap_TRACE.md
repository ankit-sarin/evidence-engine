# 12ap-TRACE — the lane table of record under R867(e): which code Run 7's command, the full-text re-screen and Run 7's measurement can reach, and each row's lane by that reach

Read-only on engine/, scripts/, analysis/ and tests/: no edit, no test or pipeline run, no model call, no connection to live. Reference HEAD `b767af1b2a72a5c28acf1d3631d64a19f06eebcf` (12ap-TRACE item 0). No lane is ruled here and no option is recommended as decided (R801(g)); T1 to T5 are the architect's reading of R867(e), for the PI to rule on with this read-out. Every figure of "The blocking answers" is printed by `lanes_12ap_trace.py report lanes_12ap_trace.tsv`, whose whole output stands at the end of this file; the reach figures by `reach_12ap_trace.py reach_12ap_trace.tsv reach_12ap_trace.txt`. Labels: computed, READ (a quoted line states it), INFERRED.

## The blocking answers

**1. The lane of record (T5).** Of the 228 rows outside P1, 226 have a lane: 202 read twice for their targets, and 24 not read because L1 or L2 already makes them SLOW. INT-j12-51 is CLOSED and INT-n12-2 SET ASIDE, as in the sort. Counts in brackets are class 1 / 2 / 3.

| Package | Rows | SLOW | FAST | Estimate's rule, SLOW / FAST | Differ from it |
| --- | --- | --- | --- | --- | --- |
| P2 | 20 | 16 (10 / 5 / 1) | 4 (2 / 2 / 0) | 14 / 6 | 2 |
| P3 | 14 | 7 (4 / 1 / 2) | 7 (6 / 1 / 0) | 3 / 11 | 4 |
| P4 | 35 | 26 (17 / 9 / 0) | 9 (7 / 2 / 0) | 12 / 23 | 16 |
| P5 | 24 | 16 (12 / 4 / 0) | 8 (3 / 5 / 0) | 15 / 9 | 1 |
| P6 | 12 | 12 (8 / 3 / 1) | 0 (0 / 0 / 0) | 12 / 0 | 0 |
| P7 | 121 | 72 (0 / 1 / 71) | 49 (0 / 0 / 49) | 48 / 73 | 24 |
| **all** | 226 | 149 (51 / 23 / 75) | 77 (18 / 10 / 49) | 104 / 122 | 47 |

**SLOW rows by L:** L1 12, L2 22, L3 119, L4 3, L5 0, L6 6 (a row may carry several); by the first L that applies, L1 12, L2 12, L3 119, L6 6. L3 does most of the work: a BEHAVIOUR target REACHED from a seed.

**2. FAST rows that are Class 1: 18.** P2: B-F01, B-F03; P3: B-F07, B-F08, INT-g2-1, INT-i12-72, E-METHODS, INT-j12-16; P4: INT-i12-17, A2, C42, INT-j12-10, INT-j12-12, INT-j12-13, INT-j12-22; P5: B-F15, B18, C47. Under decision 2's C these go fast under the three controls.

**3. Rows whose lane of record differs from the estimate's rule: 47.** The rule reproduces the architect's 104 SLOW and 122 FAST from the sort's table exactly. 46 rows are SLOW here and FAST by the estimate; 1 the other way.

| Row | Package, class | Lane of record [L] | Estimate [why] |
| --- | --- | --- | --- |
| B-F05 | P3, 1 | SLOW [L3] | FAST [-] |
| B-F12 | P3, 2 | SLOW [L3] | FAST [-] |
| INT-g6-2 | P2, 1 | SLOW [L3] | FAST [-] |
| R501 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-g12-9 | P3, 3 | SLOW [L6] | FAST [-] |
| INT-i12-15 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-18 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-i12-21 | P3, 1 | SLOW [L6] | FAST [-] |
| INT-i12-32 | P4, 2 | SLOW [L3] | FAST [-] |
| INT-i12-36 | P4, 2 | SLOW [L3] | FAST [-] |
| INT-i12-46 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-57 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-58 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-61 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-62 | P7, 3 | SLOW [L3 L4] | FAST [-] |
| INT-i12-66 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-i12-68 | P2, 2 | SLOW [L3] | FAST [-] |
| INT-i12-75 | P7, 3 | SLOW [L6] | FAST [-] |
| INT-i12-77 | P5, 1 | SLOW [L3] | FAST [-] |
| INT-i12-84 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-3 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-4 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-5 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-6 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-7 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-8 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-9 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-12 | P4, 1 | FAST [-] | SLOW [on Run 7's code, testable] |
| INT-j12-14 | P4, 1 | SLOW [L3] | FAST [-] |
| INT-j12-24 | P4, 2 | SLOW [L3] | FAST [-] |
| INT-j12-25 | P4, 2 | SLOW [L3] | FAST [-] |
| INT-j12-27 | P4, 2 | SLOW [L3] | FAST [-] |
| INT-j12-39 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-41 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-43 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-44 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-45 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-55 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-56 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-j12-59 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-l12-10 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-l12-11 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-l12-22 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-n12-1 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-q12-2 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-ad12-1 | P7, 3 | SLOW [L3] | FAST [-] |
| INT-ai12-2 | P4, 2 | SLOW [L3] | FAST [-] |

**4. The wording batch:** FAST rows whose targets are WORDING or NONE in both reads: 29, all P7 and Class 3. WORDING-ON-PATH (a WORDING target that is REACHED) marks 15 of them: A-4a, A-5, A-8 (on path), A-9, HK-ROOTDB, HK-12C, HK-ARCH, HK-WITHMODEL (on path), INT-g12-3 (on path), INT-g12-5, INT-i12-40 (on path), INT-i12-78 (on path), INT-i12-79 (on path), INT-i12-80 (on path), INT-i12-81 (on path), INT-i12-82 (on path), INT-i12-85 (on path), INT-i12-86 (on path), INT-i12-88 (on path), INT-i12-89 (on path), B12, C38, I20, INT-l12-5 (on path), INT-l12-21 (on path), INT-m12-3, INT-m12-5, INT-p12-1, INT-ad12-3. Across all FAST rows 19 carry the mark.

**5. Rows on which the two reads' targets would give different lanes: 7:** B-F12 (first SLOW, second FAST; record SLOW by L3); INT-g12-9 (first SLOW, second FAST; record SLOW by L6); INT-h12-2 (first FAST, second SLOW; record SLOW by L6); INT-i12-15 (first SLOW, second FAST; record SLOW by L3); INT-i12-19 (first FAST, second SLOW; record SLOW by L6); INT-i12-21 (first FAST, second SLOW; record SLOW by L6); INT-j12-56 (first SLOW, second FAST; record SLOW by L3). By T5 each is SLOW.

**6. Rows SLOW only by L6 (a read answered UNKNOWN): 6:** INT-g12-9, INT-h12-2, INT-i12-19, INT-i12-21, INT-i12-75, INT-l12-13.

**7. A sensitivity, not the lane of record.** T2 counts every module-level statement of a closure file, `if __name__ == "__main__":` blocks included, and the seed's call `main()` names every def called `main`. Not following other files' `__main__` blocks and resolving `main` within its own file lowers reach from 923 to 861 defs (MEASURE 789 to 495). Under that reading 18 rows SLOW by L3 alone would have no BEHAVIOUR target REACHED (10 / 5 / 3): INT-g6-2, INT-i12-36, INT-i12-58, INT-i12-77, INT-j12-3, INT-j12-4, INT-j12-5, INT-j12-6, INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-14, INT-j12-24, INT-j12-25, INT-j12-27, INT-j12-43, INT-n12-1, INT-ai12-2.

**8. The six pin-affecting rows** (R867(d)) are all SLOW: INT-h12-2 (L6), INT-i12-41 (L3), INT-i12-42 (L3 L4), INT-l12-4 (L3), INT-l12-13 (L6), INT-l12-17 (L3). T5 has no pin clause; their lane comes from L3, L4 or L6.

## §0 Terms, as the brief words them

```text
  T1. Seeds. PATH: scripts/run_pipeline.py's module level, main() and run_pipeline(), with the
      calls of _stage_search, _stage_screen, _stage_parse and _stage_export not followed
      (Run 7 is "--skip-to extract" and ends at the audit-review gate, plan:7609).
      RESCREEN: engine/agents/ft_screener.py's module level and main() (R516, R546).
      MEASURE: engine/analysis/concordance.py's module level and main(). Neither the cloud
      runner, the exporters nor the judge pass is a seed (decision 1, C).
  T2. Reach, by name and conservative. The files are each seed file's import closure as
      census_run7_12ap_sort.py computes it. A def (function, method or class, nested ones
      included) is REACHED when it is in a seed, or when an identifier equal to its name (a
      Name read or an Attribute's attr) occurs in the body of a REACHED def or at the module
      level of a file of the closure. A REACHED class reaches all its methods. Every
      module-level statement of a file of the closure is REACHED. Each place the instrument
      cannot follow (getattr with a non-literal name, importlib, __import__, exec, eval, a
      string naming a callable) is listed with its path and line, and every def of a module
      such a place could load is REACHED.
  T3. SCHEMA classes: the classes whose model_json_schema() engine/core/effective_config.py's
      _format returns, and every class reachable from their field annotations. In a SCHEMA
      class every line counts as executable, its docstring and each Field description
      included, because the schema is sent.
  T4. A row's targets: the defs a minimal fix changes (the row's own stated fix where it states
      one), each as path::qualname with a kind, BEHAVIOUR (any executable line) or WORDING (a
      comment or a docstring only), each with the line it rests on; or NONE where the fix
      changes only tests or documents; or UNKNOWN.
  T5. The lane of record. A row is SLOW when any of: (L1) its package is P6; (L2) either read
      of the sort (rows_12ap_sort.tsv) answered yes or unknown to s1 or s4; (L3) a BEHAVIOUR
      target is REACHED from any seed; (L4) any target lies in a SCHEMA class; (L5) a target
      does not resolve to a def in the reach table and lies under engine/, scripts/ or
      analysis/; (L6) either read of this brief answers UNKNOWN. Otherwise FAST. A FAST row
      with a WORDING target that is REACHED is marked WORDING-ON-PATH.
```

Conventions this session added for the readers and the join, reported before the reads: a module-level statement is the target `path::<module>`, which the reach table holds one line per file for, REACHED for a seed when the file is in that seed's set; a def a fix would add is named by its path and the name it would have, and would be unresolved (none was). Nothing else was told to the readers beyond T4's words, the read-only rules and the output form (`reader_prompt_12ap_trace.txt`).

## §1 Inputs, quoted

### Decision 1, C, as put (R867(e))

```text
  - **C. By code:** 104 slow, 122 fast, by my count from the sort's table. Slow is:
    - the live database;
    - all of P6, including two migration-runner rows that sorted fast;
    - any change to an executable line of code that Run 7's command runs or its concordance reads;
    - the full-text re-screen's code;
    - the freeze, tag and launch.
    Cloud, export and judge rows are fast: they run after the tag and can be re-run. It costs 41 more slow rows than A, and one read-only brief to measure which code Run 7 runs.
```

### What R867(e) says the line is read as

```text
  counts inside the decisions (104 and 122; 30; 134 and 92; 41) are the architect's from
  the sort's table, made before anything measured what Run 7's command runs; the lane table
  of record is the one the brief below computes, and its counts may differ. In decision 1's
  C, "code that Run 7's command runs" is read by the brief below as code that command can
  reach, not code that some run did execute, since which branches Run 7 takes depends on
  what the model returns: the architect's reading, put to the PI with that brief's
  read-out.
```

### The seeds in the record and the code

- `plan`:7609: "| 2026-10-01 | R350 — **12a-R-SCOPE R-SCOPE-9 — the Run 7 launch.** "RUN 7 LAUNCH. From the repo root: scripts/run_pipeline.py --review surgical_autonomy --skip-to extract (no --spec, no --max-papers)." *Transcribed:* recorded; such a run ends at the audit-review gate as `('interrupted', "blocked:audit_review")` since C40 | PI |"
- `plan`:7810: "| 2026-10-08 | R516 — **B-F11: the engine fix is pre-tag. Before Run 7, the full-text exclusions made on truncated input are re-screened** on the fixed engine. The scope is first measured file-only: FT_SCREENED_OUT papers whose parsed text exceeds the 32,000-character budget. The re-screen runs after the fix and before Run 7. | PI, 2026-10-08, after the 12f STOP, on architect recommendation |"
- `plan`:7851: "| 2026-10-08 | R546 — **12g-MEAS.** Clarifies R516: the re-screen scope is the papers whose FT input the screener actually cut, by the code's own test (header included): 129 of 171 at c85a49f. Condition: the B-F11 fix must send a byte-identical request for every paper whose text already fit. If it does not, the re-screen covers all 171. P4's Phase A measures which applies. | PI, 2026-10-08, during session 12g, on architect recommendation |"
- `scripts/run_pipeline.py`:55: "STAGES = ("search", "screen", "parse", "extract", "audit", "export")"
- `scripts/run_pipeline.py`:185: "if start_idx <= STAGES.index("export"):"
- `scripts/run_pipeline.py`:207: "results["export"] = _stage_export(db, spec, review_name, run_id=run_id)"
- `engine/core/effective_config.py`:272: "def _format(stage: str, spec) -> dict | None:"
- `engine/agents/ft_screener.py`:642: "def main(argv: list[str] | None = None) -> int:"
- `engine/analysis/concordance.py`:355: "def main():"

## §2 The reach (2a, 2b)

From `reach_12ap_trace.txt`:

```text
files under the three roots: 202; defs: 1941 (227 classes, 1714 functions and methods)
PATH: seed scripts/run_pipeline.py (main, run_pipeline); files 111; defs in those files 1032, REACHED 868 (84%); def lines REACHED 19282 of 25970
RESCREEN: seed engine/agents/ft_screener.py (main); files 105; defs in those files 991, REACHED 733 (74%); def lines REACHED 15143 of 24764
MEASURE: seed engine/analysis/concordance.py (main); files 111; defs in those files 1047, REACHED 789 (75%); def lines REACHED 16244 of 25866
any seed: defs REACHED 923 of 1941; def lines 20357 of 49736
SCHEMA: from _format's returns ['AuditVerdict', 'ExtractionOutput', 'FTScreeningDecision', 'FTVerificationDecision', 'ScreeningDecision']: 6 classes, 7 defs counting their methods, 47 lines
  SCHEMA engine/agents/auditor.py::AuditVerdict (28-33) <- engine/core/effective_config.py::_format returns AuditVerdict.model_json_schema()
  SCHEMA engine/agents/ft_screener.py::FTScreeningDecision (38-44) <- engine/core/effective_config.py::_format returns FTScreeningDecision.model_json_schema()
  SCHEMA engine/agents/ft_screener.py::FTVerificationDecision (47-52) <- engine/core/effective_config.py::_format returns FTVerificationDecision.model_json_schema()
  SCHEMA engine/agents/models.py::EvidenceSpan (9-26) <- field annotation of engine/agents/models.py::ExtractionOutput:47 names EvidenceSpan
  SCHEMA engine/agents/models.py::ExtractionOutput (44-47) <- engine/core/effective_config.py::_format returns ExtractionOutput.model_json_schema()
  SCHEMA engine/agents/screener.py::ScreeningDecision (27-32) <- engine/core/effective_config.py::_format returns ScreeningDecision.model_json_schema()
  their bases (T3 follows field annotations only; listed so a base that carries fields is seen): engine/agents/auditor.py::AuditVerdict(BaseModel); engine/agents/ft_screener.py::FTScreeningDecision(BaseModel); engine/agents/ft_screener.py::FTVerificationDecision(BaseModel); engine/agents/models.py::EvidenceSpan(BaseModel); engine/agents/models.py::ExtractionOutput(BaseModel); engine/agents/screener.py::ScreeningDecision(BaseModel)
sensitivity, not the lane of record: with the `if __name__ == "__main__":` block of every file but the seed's not followed and the name main resolved within its own file, defs REACHED from any seed 861 of 1941; def lines 17548; PATH 783; RESCREEN 639; MEASURE 495
defs named main REACHED from some seed by T2: 16: engine/acquisition/check_oa.py, engine/acquisition/download.py, engine/acquisition/pdf_quality_check.py, engine/acquisition/pdf_quality_import.py, engine/acquisition/verify_downloads.py, engine/adjudication/abstract_adjudication_html.py, engine/adjudication/ft_adjudication_html.py, engine/agents/ft_screener.py, engine/analysis/concordance.py, engine/migrations/004_pdf_quality_check.py, engine/migrations/005_model_digest.py, engine/migrations/__main__.py, engine/parsers/pdf_parser.py, engine/utils/ollama_preflight.py, engine/validators/distribution_monitor.py, scripts/run_pipeline.py
```

**The controls (2b), each held:**

```text
control: a def nothing names is not REACHED (engine/a.py::orphan_def; scripts/run_pipeline.py::helper_named_nowhere): HOLDS
control: a def named only as an argument (a callback) is REACHED (engine/a.py::cb_callback): HOLDS
control: a def named only inside a call T1 does not follow is not REACHED (engine/a.py::cb_unfollowed; and _stage_parse itself): HOLDS
control: a method of a REACHED class is REACHED (engine/k.py::K.m_never_named): HOLDS
control: a def in a module the closure does not hold is not REACHED (engine/far.py::go, its name named in the seed): HOLDS
control: a class named in a SCHEMA class's field annotation is SCHEMA (Inner, from Top's list[Inner]); a class not so named is not (Unrelated): HOLDS
```

**I3:**

```text
I3: engine/agents/extractor.py::run_extraction in PATH's reach: yes
I3: engine/elicitation/pipeline.py::extract_paper_elicited in PATH's reach: yes
I3: engine/agents/audit_events.py::audit_run in PATH's reach: yes
I3: engine/core/run_manifest.py::open_run in PATH's reach: yes
I3: engine/analysis/concordance.py::run_concordance in MEASURE's reach: yes
```

**E1 held:** _stage_search: not REACHED; _stage_screen: not REACHED; _stage_parse: not REACHED; _stage_export: not REACHED; _stage_extract: REACHED by scripts/run_pipeline.py::run_pipeline:170 names _stage_extract; _stage_audit: REACHED by scripts/run_pipeline.py::run_pipeline:176 names _stage_audit; calls not followed (T1), each skipped whole: scripts/run_pipeline.py:137, scripts/run_pipeline.py:141, scripts/run_pipeline.py:166, scripts/run_pipeline.py:207

**E2:** name-based reach marks 84% of the defs in PATH's files, 74% in RESCREEN's, 75% in MEASURE's, and 923 of all 1,941 defs under the three roots. Near every def, as E2 expected; §6 states what that costs, and the blocking answers' item 7 measures one source of it.

**The unfollowed places (T2)**, every one under the three roots, ACTIVE where it lies in REACHED code or at the module level of a file of that seed's set:

```text
-- unfollowed places (T2): every one under the three roots; ACTIVE where it lies in REACHED code or at the module level of a file of that seed's set
  analysis/paper1/judge_cli.py:61 string 'analysis.paper1.judge_cli' | a string naming a module | could load: analysis.paper1.judge_cli | ACTIVE in: none
  analysis/paper1/judge_codebook_smoke.py:587 getattr: getattr(r, f'{which}_verdict') | an object's attribute; no module named | could load: none | ACTIVE in: none
  analysis/paper1/judge_codebook_smoke.py:622 getattr: getattr(r, f'{which}_verdict') | an object's attribute; no module named | could load: none | ACTIVE in: none
  analysis/paper1/judge_codebook_smoke.py:1082 string 'analysis.paper1.judge_codebook_smoke' | a string naming a module | could load: analysis.paper1.judge_codebook_smoke | ACTIVE in: none
  analysis/paper1/pass1_inspection.py:560 string 'analysis.paper1.pass1_inspection' | a string naming a module | could load: analysis.paper1.pass1_inspection | ACTIVE in: none
  analysis/paper1/pass2_branchB_report.py:527 string 'analysis.paper1.pass2_branchB_report' | a string naming a module | could load: analysis.paper1.pass2_branchB_report | ACTIVE in: none
  analysis/paper1/pass2_full.py:689 string 'analysis.paper1.pass2_full' | a string naming a module | could load: analysis.paper1.pass2_full | ACTIVE in: none
  analysis/paper1/pass2_retry_single.py:119 string 'analysis.paper1.pass2_retry_single' | a string naming a module | could load: analysis.paper1.pass2_retry_single | ACTIVE in: none
  analysis/paper1/pass2_smoke.py:804 string 'analysis.paper1.pass2_smoke' | a string naming a module | could load: analysis.paper1.pass2_smoke | ACTIVE in: none
  analysis/paper1/pi_audit_sampler.py:1322 string 'analysis.paper1.pi_audit_sampler' | a string naming a module | could load: analysis.paper1.pi_audit_sampler | ACTIVE in: none
  analysis/paper1/pi_audit_sampler_v2.py:1151 string 'analysis.paper1.pi_audit_sampler_v2' | a string naming a module | could load: analysis.paper1.pi_audit_sampler_v2 | ACTIVE in: none
  analysis/paper1/pi_audit_unblind.py:996 string 'analysis.paper1.pi_audit_unblind' | a string naming a module | could load: analysis.paper1.pi_audit_unblind | ACTIVE in: none
  analysis/provenance/legacy.py:36 string 'engine.agents.auditor.grep_verify' | a string naming a callable | could load: engine.agents.auditor | ACTIVE in: none
  engine/core/citation_guard.py:129 getattr: getattr(span, key, None) | an object's attribute; no module named | could load: none | ACTIVE in: PATH
  engine/core/effective_config.py:197 getattr: getattr(cfg, f) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:224 getattr: getattr(spec, attr, None) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:240 getattr: getattr(self._blk, name, getattr(self._defaults, name)) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:246 getattr: getattr(block, name, None) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:240 getattr: getattr(self._defaults, name) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:317 getattr: getattr(blk, attr) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:325 getattr: getattr(blk, attr) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/core/effective_config.py:348 getattr: getattr(blk, think_attr) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/migrations/runner.py:309 importlib.import_module: importlib.import_module(f'engine.migrations.{migration_id}') | prefix 'engine.migrations.' | could load: engine.migrations.002_screening_rename, engine.migrations.003_backfill_expanded_screening, engine.migrations.004_pdf_quality_check, engine.migrations.005_model_digest, engine.migrations.006_not_null_confidence_tier, engine.migrations.007_add_judge_tables, engine.migrations.008_add_fabrication_verifications, engine.migrations.009_add_backfill_audit_log, engine.migrations.010_add_provenance_classifications, engine.migrations.011_add_absence_claim_class, engine.migrations.012_codebook_provenance, engine.migrations.013_drop_schema_hash_not_null, engine.migrations.014_cloud_tables, engine.migrations.015_drop_prerename_adjudication_indices, engine.migrations.016_event_store, engine.migrations.017_seed_event_store, engine.migrations.018_cloud_shape_and_audit_adjudication, engine.migrations.019_paper_state_axes, engine.migrations.020_run_manifest, engine.migrations.021_parsed_text_sha256, engine.migrations.022_run_kinds_and_audit_tables, engine.migrations.__main__, engine.migrations.runner | ACTIVE in: PATH RESCREEN MEASURE
  engine/parsers/parse_quality.py:189 getattr: getattr(mapping, f) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  engine/search/dedup.py:177 getattr: getattr(secondary, field) | an object's attribute; no module named | could load: none | ACTIVE in: none
  engine/search/dedup.py:176 getattr: getattr(secondary, field) | an object's attribute; no module named | could load: none | ACTIVE in: none
  engine/tools/db_fingerprint.py:290 string 'engine.tools.db_fingerprint' | a string naming a module | could load: engine.tools.db_fingerprint | ACTIVE in: none
  engine/utils/ollama_client.py:368 getattr: getattr(options, name, None) | an object's attribute; no module named | could load: none | ACTIVE in: PATH RESCREEN MEASURE
  scripts/advance_to_pdf_acquired.py:36 __import__: __import__('sys') | literal 'sys' | could load: none | ACTIVE in: none
```

The one place that loads code is `engine/migrations/runner.py:309`. It lies in REACHED code for every seed, so every migration module's defs are REACHED. The getattr places name an attribute of an object and load no module. The strings name a module or, once, a callable (`analysis/provenance/legacy.py:36`); none lies in REACHED code. `__import__('sys')` loads no module under the roots.

## §3 The targets and the join (2c, 2d)

**The rows read.** Every row of `rows_12ap_sort.tsv` whose narrow lane is FAST or SLOW, 226, less the 24 that L1 or L2 already makes SLOW. Those 24 are listed below and were not read. 202 rows were read twice, in six batches the two passes shared: A (P2, P3; 29 rows), B (P4; 31), C (P5 and the first 10 P7 rows by first named code file; 34), D, E, F (the other 108 P7 rows; 36 each). Twelve agents, none reading a batch twice. Each was given the row's id, line and text, its Evidence entry by name, T4 in the brief's words and the repository, and none was given the reach table, the sort's answers or the other read. `validate_targets.py` (scratch) checked every quoted line at its source and every path::qualname against the file's defs: 12 of 12 outputs, 0 problems, no target unresolved.

| Not read | Package, class | L |
| --- | --- | --- |
| B-F04 | P3, 1 | L2 |
| B-F06 | P3, 1 | L2 |
| B-F10 | P4, 1 | L2 |
| B-F11 | P4, 1 | L2 |
| A-2 | P2, 1 | L2 |
| INT-g12-10 | P3, 3 | L2 |
| INT-i12-25 | P6, 1 | L1 |
| INT-i12-34 | P6, 2 | L1 |
| INT-i12-43 | P7, 3 | L2 |
| INT-i12-76 | P7, 3 | L2 |
| C39 | P6, 1 | L1 L2 |
| D14 | P6, 2 | L1 L2 |
| D22 | P6, 1 | L1 L2 |
| D23 | P6, 1 | L1 L2 |
| D25 | P6, 1 | L1 L2 |
| D26(b) | P6, 1 | L1 L2 |
| I21 | P7, 3 | L2 |
| E-CALL | P6, 1 | L1 L2 |
| D20 | P4, 1 | L2 |
| C10 | P6, 1 | L1 L2 |
| INT-j12-11 | P2, 1 | L2 |
| INT-j12-15 | P4, 1 | L2 |
| INT-s12-2 | P6, 2 | L1 L2 |
| INT-ad12-2 | P6, 3 | L1 L2 |

`targets_first_12ap_trace.tsv` holds 436 target lines and `targets_second_12ap_trace.tsv` 446. `lanes_12ap_trace.py join` wrote `lanes_12ap_trace.tsv` after its refusals passed: every id once, no required cell empty, counts by package and class equal to the sort's.

**Answers that are not targets.** NONE and UNKNOWN, by read: first: NONE 15, UNKNOWN 3; second: NONE 16, UNKNOWN 5. Two rows' answers rest on the finding's state, not on a fix: INT-h12-2 (first NONE, second UNKNOWN, both because its items have landed) and INT-i12-75 (UNKNOWN in both, its script retired). T4 asks for the fix's targets, and a row whose fix is already in leaves a reader nothing to name; this is a limit of T4, listed in §6.

## §4 The lanes by package, with the sort's candidate units

| Package | SLOW (class 1 / 2 / 3) | FAST (class 1 / 2 / 3) | Candidate units SLOW / FAST |
| --- | --- | --- | --- |
| P2 | 16 (10 / 5 / 1) | 4 (2 / 2 / 0) | 16 / 4 |
| P3 | 7 (4 / 1 / 2) | 7 (6 / 1 / 0) | 7 / 5 |
| P4 | 26 (17 / 9 / 0) | 9 (7 / 2 / 0) | 24 / 7 |
| P5 | 16 (12 / 4 / 0) | 8 (3 / 5 / 0) | 14 / 7 |
| P6 | 12 (8 / 3 / 1) | 0 (0 / 0 / 0) | 10 / 0 |
| P7 | 72 (0 / 1 / 71) | 49 (0 / 0 / 49) | 66 / 39 |

Candidate units are the sort's `unit_key`, its first read's proposal (INFERRED); a unit split between the lanes is counted in each.

## §5 Findings

Listed under R509 and not acted on.

1. **What readers noticed at HEAD**, gone, fixed in part or mis-described, each listed with both readers' words in `lanes_12ap_trace.tsv`'s `noticed` column and in the report below. New beside the sort's list: INT-g6-2's `pdf_parser.parse_all` is `parse_all_pdfs` (`engine/parsers/pdf_parser.py:1022`); INT-n12-1's "without a spec" no longer holds (`engine/utils/ollama_preflight.py:329`); INT-i12-80's tuple moved to `run_fault_classes` (`engine/core/extraction_events.py:468`); INT-l12-3's `LIBRARIES` now carries pysbd (`engine/core/run_manifest.py:117`); HK-RETIRE's four scripts and INT-ad12-1's two are gone; J8's limit is in place (`engine/agents/ft_screener.py:536`); line references drifted in INT-q12-1, INT-q12-2, INT-q12-3 and INT-ae12-2. None is closed or noted here.
2. **T2's module level includes the `__main__` guard.** Every closure file's `if __name__ == "__main__": main()` is counted as run, and the seed's `main()` call names all sixteen REACHED defs called `main`. Neither runs when Run 7's command imports a module. The blocking answers' item 7 measures the effect: 18 rows.
3. **The estimate differs from the trace by 47 rows, 46 of them toward SLOW.** 18 of those rest only on the `__main__`-guard and `main`-name reach (item 7). The others include rows on code Run 7's command plainly runs, among them R501 and B-F12 (`scripts/run_pipeline.py::run_pipeline`, a seed), INT-l12-22 (`extract_paper_elicited`, named by `extract_paper`), INT-q12-2 (`enforce_completeness`, named by `extract_paper`) and INT-l12-11 (`codebook._parse`, named by `load_codebook`); the estimate's rule had them FAST because the sort's first read had them off Run 7's code or with no failing test possible. B-F05 is SLOW through `ReviewDatabase.add_papers`, a method of a REACHED class. INT-j12-12 goes the other way: its target `engine/adjudication/workflow.py::advance_stage` is not REACHED.
4. **SCHEMA is six classes:** `AuditVerdict`, `FTScreeningDecision`, `FTVerificationDecision`, `ScreeningDecision`, `ExtractionOutput` and `EvidenceSpan` (from `ExtractionOutput`'s field annotation). Each has `BaseModel` and nothing else as its base (`reach_12ap_trace.txt`). Three rows touch them (L4): INT-i12-20, INT-i12-42, INT-i12-62.
5. **INT-i12-75's script is retired** (`954796e`), so both reads answered UNKNOWN and the row is SLOW by L6 though its code is gone; the sort found the same (R867(g)).
6. **This session's own departures.** The two conventions in §0 (`path::<module>`; a def to be added) are this session's, given to the readers. Its first sensitivity reading resolved only the name `main` locally and changed nothing; the one recorded combines that with not following other files' `__main__` blocks. The reach program and the join gained a sensitivity column after the first join; the lane of record did not change between the runs (149 / 77 each time).

## §6 What could not be established read-only

- **Name-based reach is not a call graph.** An identifier reaches every def of that name in the closure, whatever object it is called on, so a common method name (`run`, `close`, `get`) reaches every def so named; and a REACHED class reaches all its methods. It over-reaches by design (T2, "conservative"); it can under-reach only where a call is made through something that is not an identifier of the def's name: a getattr on an object (eleven ACTIVE places in `effective_config.py`, `citation_guard.py`, `parse_quality.py` and `ollama_client.py`, each reading a configuration attribute), a dict of functions, or a decorator registry. None of the last two was found, but they were not searched for.
- **REACHED is not executed.** Which branches Run 7 takes depends on what the model returns (R867(e)); a REACHED def may never run.
- **A row's targets are a reader's reading of a minimal fix.** A fix designed otherwise at a package's Phase A could touch other defs and change the lane. Where the row states no fix the readers named the smallest change, or answered UNKNOWN.
- **T4 names the targets of a fix still to make.** Where a row's items have landed (INT-h12-2) or its file is gone (INT-i12-75), a reader has nothing to name, and the row is SLOW by L6.
- **Both reads are by agents of one model family**, from the same words; they agree on the lane of 195 of 202 rows.
- **L2 rests on the sort's answers to s1 and s4.** Those 22 rows were not read for targets.
- **SCHEMA follows field annotations only** and resolves a name to every class of that name under the three roots; a nested model built at run time, or a class reached only through a type alias, would be missed. None was seen.
- **The seeds are the brief's.** The cloud runner, the exporters and the judge pass are not seeds (decision 1, C); a row on their code is FAST unless it reaches a seed's code too.

## The report, whole

`python3 -B lanes_12ap_trace.py report lanes_12ap_trace.tsv`, run from this directory on the committed table:

```text
# computed by: lanes_12ap_trace.py report lanes_12ap_trace.tsv
rows 292; with a lane of record 226; read twice 202; not read, SLOW by L1 or L2 24; no lane: not sorted (P1) 64, not sorted (CLOSED) 1, not sorted (SET ASIDE) 1

lane of record by package (class 1 / 2 / 3):
  P2: rows 20; SLOW 16 (10 / 5 / 1); FAST 4 (2 / 2 / 0)
  P3: rows 14; SLOW 7 (4 / 1 / 2); FAST 7 (6 / 1 / 0)
  P4: rows 35; SLOW 26 (17 / 9 / 0); FAST 9 (7 / 2 / 0)
  P5: rows 24; SLOW 16 (12 / 4 / 0); FAST 8 (3 / 5 / 0)
  P6: rows 12; SLOW 12 (8 / 3 / 1); FAST 0 (0 / 0 / 0)
  P7: rows 121; SLOW 72 (0 / 1 / 71); FAST 49 (0 / 0 / 49)
  all: rows 226; SLOW 149 (51 / 23 / 75); FAST 77 (18 / 10 / 49)

SLOW rows by L (a row may have several): L1 12, L2 22, L3 119, L4 3, L6 6
SLOW rows by their first L alone: L1 12, L2 12, L3 119, L6 6

FAST and Class 1: 18: P2: B-F01, B-F03; P3: B-F07, B-F08, INT-g2-1, INT-i12-72, E-METHODS, INT-j12-16; P4: INT-i12-17, A2, C42, INT-j12-10, INT-j12-12, INT-j12-13, INT-j12-22; P5: B-F15, B18, C47

the estimate's rule: SLOW 104, FAST 122 (R867(e)'s reading: 104 / 122)
rows whose lane of record differs from the estimate's rule: 47
  B-F05 (P3, class 1): record SLOW [L3], estimate FAST [-]
  B-F12 (P3, class 2): record SLOW [L3], estimate FAST [-]
  INT-g6-2 (P2, class 1): record SLOW [L3], estimate FAST [-]
  R501 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-g12-9 (P3, class 3): record SLOW [L6], estimate FAST [-]
  INT-i12-15 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-18 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-i12-21 (P3, class 1): record SLOW [L6], estimate FAST [-]
  INT-i12-32 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-i12-36 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-i12-46 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-57 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-58 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-61 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-62 (P7, class 3): record SLOW [L3 L4], estimate FAST [-]
  INT-i12-66 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-68 (P2, class 2): record SLOW [L3], estimate FAST [-]
  INT-i12-75 (P7, class 3): record SLOW [L6], estimate FAST [-]
  INT-i12-77 (P5, class 1): record SLOW [L3], estimate FAST [-]
  INT-i12-84 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-3 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-4 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-5 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-6 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-7 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-8 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-9 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-12 (P4, class 1): record FAST [-], estimate SLOW [on Run 7's code, testable]
  INT-j12-14 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-j12-24 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-j12-25 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-j12-27 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-j12-39 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-41 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-43 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-44 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-45 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-55 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-56 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-59 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-10 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-11 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-22 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-n12-1 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-q12-2 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-ad12-1 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-ai12-2 (P4, class 2): record SLOW [L3], estimate FAST [-]

FAST rows whose targets are all WORDING or NONE in both reads (the wording batch): 29 (0 / 0 / 29); WORDING-ON-PATH among them 15
  A-4a (P7)
  A-5 (P7)
  A-8 (P7)  WORDING-ON-PATH
  A-9 (P7)
  HK-ROOTDB (P7)
  HK-12C (P7)
  HK-ARCH (P7)
  HK-WITHMODEL (P7)  WORDING-ON-PATH
  INT-g12-3 (P7)  WORDING-ON-PATH
  INT-g12-5 (P7)
  INT-i12-40 (P7)  WORDING-ON-PATH
  INT-i12-78 (P7)  WORDING-ON-PATH
  INT-i12-79 (P7)  WORDING-ON-PATH
  INT-i12-80 (P7)  WORDING-ON-PATH
  INT-i12-81 (P7)  WORDING-ON-PATH
  INT-i12-82 (P7)  WORDING-ON-PATH
  INT-i12-85 (P7)  WORDING-ON-PATH
  INT-i12-86 (P7)  WORDING-ON-PATH
  INT-i12-88 (P7)  WORDING-ON-PATH
  INT-i12-89 (P7)  WORDING-ON-PATH
  B12 (P7)
  C38 (P7)
  I20 (P7)
  INT-l12-5 (P7)  WORDING-ON-PATH
  INT-l12-21 (P7)  WORDING-ON-PATH
  INT-m12-3 (P7)
  INT-m12-5 (P7)
  INT-p12-1 (P7)
  INT-ad12-3 (P7)
FAST rows marked WORDING-ON-PATH, all: 19: A-8, HK-WITHMODEL, INT-g12-3, INT-i12-40, INT-i12-55, INT-i12-78, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-83, INT-i12-85, INT-i12-86, INT-i12-88, INT-i12-89, C13, INT-j12-12, INT-l12-5, INT-l12-21

rows on which the two reads' targets give different lanes: 7
  B-F12 (P3): first alone SLOW, second alone FAST; record SLOW [L3]
  INT-g12-9 (P3): first alone SLOW, second alone FAST; record SLOW [L6]
  INT-h12-2 (P7): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-i12-15 (P7): first alone SLOW, second alone FAST; record SLOW [L3]
  INT-i12-19 (P2): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-i12-21 (P3): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-j12-56 (P7): first alone SLOW, second alone FAST; record SLOW [L3]

sensitivity, not the lane of record (reach_12ap_trace.txt): rows SLOW by L3 alone that no BEHAVIOUR target of either read keeps REACHED when no file's __main__ block but the seed's is followed and the name main resolves within its own file: 18 (10 / 5 / 3)
  P2: INT-g6-2
  P4: INT-i12-36, INT-j12-3, INT-j12-4, INT-j12-5, INT-j12-6, INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-14, INT-j12-24, INT-j12-25, INT-j12-27, INT-ai12-2
  P5: INT-i12-77
  P7: INT-i12-58, INT-j12-43, INT-n12-1

rows SLOW only by L6: 6: INT-g12-9, INT-h12-2, INT-i12-19, INT-i12-21, INT-i12-75, INT-l12-13

candidate units (the sort's unit_key) by lane of record:
  P2: SLOW 16, FAST 4
  P3: SLOW 7, FAST 5
  P4: SLOW 24, FAST 7
  P5: SLOW 14, FAST 7
  P6: SLOW 10, FAST 0
  P7: SLOW 66, FAST 39
  all: SLOW 137, FAST 62

noticed by a reader (gone, fixed or mis-described), not acted on:
  B-F08: pyalex is pinned at HEAD (requirements.txt:4 pyalex==0.20); the count check is still absent
  A-5: engine/elicitation/units.py:60 imports sentence_spans, not sentences, so the row's three imports of `sentences` are two at HEAD
  INT-g6-2: the row names pdf_parser.parse_all; the def at HEAD is parse_all_pdfs (engine/parsers/pdf_parser.py:1022) / the row's `pdf_parser.parse_all` is `parse_all_pdfs` at HEAD (engine/parsers/pdf_parser.py:1022)
  HK-RETIRE: four of I19's six (q8_validation.py, q8_validation_fast.py, rescreen_with_specialty.py, rescreen_original_251.py) are gone from scripts/ at HEAD; scripts/watch_run4.sh is not a .py so is not listed / four of I19's six (q8_validation.py, q8_validation_fast.py, rescreen_with_specialty.py, rescreen_original_251.py) are already retired at 954796e (tests/test_review_paths.py:191); scripts/watch_run4.sh still present but not a .py target
  INT-h12-2: items (a), (b), (e) and R616(c)'s check landed (row's notes: 36de472, a0b818e, fe3ffe3, dccd679); the row says it moved to Class 3, P7
  INT-i12-41: two of the four items read fixed at HEAD: the losing attempt's raw content is persisted (engine/elicitation/pipeline.py:527) and the prompt sentence now says the field fails (engine/elicitation/prompts.py:248) / two of four items look fixed at HEAD: the losing attempt's raw_content is persisted (engine/elicitation/pipeline.py:527) and the prompt sentence now says the field fails (engine/elicitation/prompts.py:247)
  INT-i12-64: the log directory is now built from DATA_ROOT, not the cwd (engine/utils/background.py:49), so the reader file's cwd clause no longer holds; the pre-scan before validation does
  INT-i12-67: the builtin ConnectionError is now a run fault re-raised before mapping (engine/core/extraction_events.py:470), so it no longer reads unclassified_error; the finding looks resolved at HEAD / at HEAD the builtin ConnectionError is a run fault in run_fault_classes (engine/core/extraction_events.py:470) and is re-raised, not classified unclassified_error
  INT-i12-74: DATA_ROOT is no longer cwd-relative at HEAD (engine/core/database.py:21, REPO_ROOT / "data"), and pdf_quality_check and categorizer import it rather than declaring their own (engine/acquisition/pdf_quality_check.py:33, engine/adjudication/categorizer.py:17); a mistyped name still creates a new tree by the mkdir / the cwd-relative half is gone: DATA_ROOT = REPO_ROOT / "data" (engine/core/database.py:21), and pdf_quality_check.py:33 and categorizer.py:17 import it; a mistyped name still creates a tree (database.py:377)
  INT-i12-75: gone: scripts/smoke_test_fixes.py does not exist at HEAD
  INT-i12-80: the run-fault tuple the row quotes now lives in run_fault_classes (engine/core/extraction_events.py:468) and is wider; FileExistsError is still not in it
  I20: the named live read is gone: tests/test_ollama_preflight.py:226 now patches engine.utils.ollama_client._client.ps, as the row's 2026-11-09 note records / test_raises_on_failure now patches engine.utils.ollama_client._client.ps (tests/test_ollama_preflight.py:226)
  J8: R274's limit to runs that decided a paper is in place at HEAD (engine/agents/ft_screener.py:536 `if decisions_written:`)
  A2: audit_adjudication is dropped at HEAD (migration 018, per CLAUDE.md table entry); targets name only the Wave 2 row 5 pre-tag finding, R598(b)
  B2: the row's original finding (substring containment, no polarity, numbers as strings) is fixed at HEAD: engine/analysis/scoring.py:174-184 checks polarity and whole-token containment; only the Wave 2 rows 3 and 4 remain / the row's original substring/polarity half is fixed at HEAD: whole-token containment and a negation check (engine/analysis/scoring.py:71, :178)
  C42: the FT half is closed at HEAD; only the abstract importer (engine/adjudication/screening_adjudicator.py:715) still records a decision it does not apply
  C47: the row's own finding (run_pipeline and the FT CLI) is recorded CLOSED; only the Wave 2 import sites remain open
  INT-j12-21: open_run now refuses a spec whose review_id differs from the codebook beside review_db (engine/core/run_manifest.py:530, CodebookReviewMismatch), which both importers pass, so the row may be closed in effect / possibly closed indirectly: open_run refuses a spec whose review_id differs from the codebook beside the database (engine/core/run_manifest.py:530, INT-i12-9)
  INT-j12-55: item (c) is a document claim (CLAUDE.md, docs/architecture/pipeline.md), not code; review_workbook.py has two callers at HEAD
  INT-l12-3: LIBRARIES now also carries pysbd (engine/core/run_manifest.py:117); docling and pymupdf are still absent / LIBRARIES now also records pysbd (engine/core/run_manifest.py:117); docling and pymupdf are still absent
  INT-l12-6: engine/agents/auditor.py:133 audit_span now has no caller in engine/, scripts/ or analysis/ (scripts/smoke_test_fixes.py is gone); only tests remain
  INT-l12-11: looks already fixed: engine/core/codebook.py:294 _validate_top_level calls _require_str on version and date, refusing a non-string before _parse coerces it / already refused at load: engine/core/codebook.py:294 `_require_str` on version and date (168199a, INT-i12-31)
  INT-l12-23: F1 looks already fixed: engine/agents/extractor.py:939 falls back to getattr(exc, "telemetry", None) on the retry row / F1 looks fixed: the driver now reads exc.telemetry at engine/agents/extractor.py:939
  INT-n12-1: the 'without a spec' half no longer holds: main now loads the spec and passes spec=spec (engine/utils/ollama_preflight.py:329); check_ollama_env() is still not called / main now loads a spec and passes spec=spec (engine/utils/ollama_preflight.py:329), so 'without a spec' no longer holds; check_ollama_env() is still not called
  INT-q12-1: the raise now sits at engine/elicitation/pipeline.py:564-569, not 557-566
  INT-q12-2: the row's extractor.py:656–660 is at extractor.py:671 at HEAD / the row's extractor.py:656–660 is now extractor.py:669–672 at HEAD
  INT-q12-3: the falsy-tuple line the row cites as extraction_telemetry.py:97 is now extraction_telemetry.py:102
  INT-ad12-1: two of the four f-string sites are gone at HEAD: scripts/backfill_cloud_spans.py and scripts/reparse_cloud_spans.py are not in the tree / two of the four f-string sites are gone at HEAD: scripts/backfill_cloud_spans.py and scripts/reparse_cloud_spans.py no longer exist
  INT-ae12-1: possibly mis-described: engine/core/effective_config.py:215 _src labels `spec` only for names in the block's model_fields_set, which a default_factory instance leaves empty
  INT-ae12-2: the cited line numbers have drifted: the generic except is now openai_extractor.py:222 and anthropic_extractor.py:227
```

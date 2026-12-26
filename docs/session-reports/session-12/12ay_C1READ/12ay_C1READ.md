# 12ay-C1READ — the package read (Phase A) of six Class 1 rows

Read at HEAD `bc704ad219251ea6d76ddd2452c80590763dc6e7`, 2026-12-26 and 27 UTC. Rows: B-F07, E-METHODS, B-F08, INT-g2-1, INT-j12-16, INT-i12-72. Nothing was fixed, run as a test, or sent to an outside service. Figures come from `c1read_12ay.py`, printed here; which places and fix files belong to a row, whether a finding stands, the test shapes, FL2's facts and every "unclear" are CC's judgement. Every place and fix file is a line of `rows_12ay_c1read.tsv`.

## (1) The blocking answers

| row | stands? | fix touches | inside the files it names? | a test can fail first? | verdict |
|---|---|---|---|---|---|
| B-F07 | yes, all ten findings | `methods_section.py`, `tests/test_exporters.py` | yes | yes | FITS; UNCLEAR on finding 9 |
| E-METHODS | yes, all three findings | the same two files | yes | yes | FITS |
| B-F08 | the count check, yes; the pin is already met | `openalex.py`, `tests/test_openalex.py` | yes | yes | FITS; NOT-STANDING for the pin |
| INT-g2-1 | yes | the same two files | yes | yes | FITS |
| INT-j12-16 | yes, all four findings | `pubmed.py`, `tests/test_pubmed.py` | yes | yes | FITS; UNCLEAR on records with no title |
| INT-i12-72 | yes | `run_pipeline.py`, `tests/test_run_pipeline_starts.py`, `docs/inventory/` if line numbers move | yes | yes | FITS |

```
rows 6; findings 21; places 36 (3 added by this read); fix files 14, distinct 10 (0 new)
findings with no place: none
by verdict (a row may have more than one): FITS 6, NOT-STANDING 1, UNCLEAR 2
by finding: ALREADY-MET 1, STANDS 20
by FL3 shape: FAILS-FIRST 6
by fix file kind: DOCUMENT 2, ENGINE 6, TEST 6
by fix file named: NAMED 6, listed apart 8
fix files with a REACHED def: 0
```

- **No def a fix would change is REACHED, but the module level of all four engine files is.** `methods_section.py` is reached from all three seeds; the other three from PATH. So FITS holds only for fixes made inside the defs. A new import or constant at the top of one of these files would be a REACHED line; a new helper def beside the others is read here as not one.
- **No unit has a SLOW row** (FL9). B-F06, which two rows are planned "with", is SLOW, but under its own unit key.

What is unclear:

- **B-F07, finding 9.** The row asks for a placeholder wherever "the run's recorded calls do not support" a sentence. No run records a search, so on that reading the search sentence would become a placeholder in every review, the live one included. What should support it is not stated.
- **INT-j12-16, finding a.** Neither the row nor its reader says what to do with a record that has no title: refuse the whole search, or count it and say so.

## (2) Each row

### B-F07

Plan line 454 (a reading):

> | B-F07 | An enabled cloud arm renders "Concordance extraction was additionally performed by …" with no call made (not reachable on live while R71 keeps `enabled_arms` empty); a zero-call stage names its model with the count hidden; an export-only run prints `[MODEL NOT SPECIFIED]`; the FT verifier drops out of the sentence when decision rows exist. → Render a visible placeholder for any sentence the run's recorded calls do not support. | 1 | P3, with E-METHODS and C36 | R524 | `12f_triage_rows.md` *Note 2026-10-09 (12h rulings, R570):* the methods-section "dual-pass" wording folds in here, with E-METHODS and C36 (`12h_RD-6.md`: the two abstract passes send the same request; the sentence reads as a second look). *Note 2026-10-10 (12j item 0c, R587; R597(c)):* Wave 1 row 34 (W1-F4-C1) extends this row — Class 1, P3. The read-out's existing-row cell: "extends B-F07 and B-F06". Its statement (`12i_review_w1.md`, quoted): "A review entered through import_extraction_entry (screened elsewhere, zero screening rows, no model call) exports a methods text stating a PubMed/OpenAlex search and model screening, and PRISMA reports the imported papers as screened, retrieved and assessed; validate_prisma_counts returns valid. Not reachable on live." The read-out names two existing rows; one note on each (R597(c)). *Note 2026-10-11 (12k item 0c, R599; R597(c)):* Wave 2 row 53 (L08-C7) extends this row — Class 3, P3. The read-out's existing-row cell: "extends B-F07 and B-F06 (through Wave 1 row 34)". Its statement (`12j_review_w2.md`, quoted): "The "imported" mark of a parsed-text ref is recorded and read by nothing". The read-out names two existing rows; one note on each (R597(c)). Reader file(s): `12j_review_w2/readers/L08.md`. |

Plan line 1347 (a reading):

> | B-F07 | P3, with E-METHODS and C36 — R524 *Note 2026-10-09 (R570):* takes the methods-section "dual-pass" wording. |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| 1 | `engine/exporters/methods_section.py` | 138 | `` for name in spec.cloud.enabled_arms `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 1 | `engine/exporters/methods_section.py` | 180 | `` f"Concordance extraction was additionally performed by " `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 2 | `engine/exporters/methods_section.py` | 106 | `` abstract_primary = spec.screening_models.primary or "[MODEL NOT SPECIFIED]" `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 2 | `engine/exporters/methods_section.py` | 30 | `` "SELECT model, COUNT(DISTINCT paper_id) as cnt FROM ft_screening_decisions GROUP BY model" `` | _query_ft_screening_models: not REACHED | STANDS | from the evidence or the targets |
| 3 | `engine/exporters/methods_section.py` | 47 | `` "LEFT JOIN run_calls rc ON rc.run_id = sc.run_id AND rc.stage = sc.stage " `` | _run_extraction_models: not REACHED | STANDS | from the evidence or the targets |
| 3 | `engine/exporters/methods_section.py` | 67 | `` "LEFT JOIN paper_events pe ON pe.run_id = sc.run_id AND pe.to_state = 'audited_ai' " `` | _run_audit_models: not REACHED | STANDS | from the evidence or the targets |
| 4 | `engine/exporters/methods_section.py` | 121 | `` extraction_model_str = next(iter(extraction_model_counts)) `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 4 | `engine/exporters/methods_section.py` | 129 | `` audit_model_str = next(iter(audit_model_counts)) `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 5 | `engine/exporters/methods_section.py` | 119 | `` extraction_model_str = "[MODEL NOT SPECIFIED]" `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 5 | `scripts/run_pipeline.py` | 553 | `` stages.extend(_PIPELINE_STAGE_CONFIGS.get(name, ())) `` | _open_run_manifest: REACHED PATH | STANDS | from the evidence or the targets |
| 6 | `engine/exporters/methods_section.py` | 102 | `` included_for_extraction = flow["studies_included"] `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 7 | `engine/exporters/methods_section.py` | 165 | `` methods += f"Full-text screening was performed by {ft_desc}. " `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 8 | `engine/exporters/methods_section.py` | 155 | `` f"Title-abstract screening was performed using a dual-pass local LLM " `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 9 | `engine/exporters/methods_section.py` | 143 | `` f"A systematic search was conducted across {databases} " `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 9 | `engine/exporters/methods_section.py` | 111 | `` ft_primary = spec.ft_screening_models.primary or "[MODEL NOT SPECIFIED]" `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 10 | `engine/adjudication/import_extraction_entry.py` | 20 | `` among the import manifest's `inputs` (11c R-c): no `parsed_text_refs` column can `` | <module>: not REACHED | STANDS | from the evidence or the targets |
| 9 | `engine/exporters/methods_section.py` | 97 | `` screened_in = flow["studies_included"] + flow["full_text_assessed"] `` | generate_methods_section: not REACHED | STANDS | added by this read |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/exporters/methods_section.py` | ENGINE | NAMED | generate_methods_section: not REACHED; _query_ft_screening_models: not REACHED; _run_extraction_models: not REACHED; _run_audit_models: not REACHED | at HEAD: each clause from what is recorded (decision rows, the runs behind the exported arm's claims), a visible placeholder otherwise; the count from n_eligible, which the flow already returns |
| `tests/test_exporters.py` | TEST | listed apart | n/a | at HEAD: new tests; assertions of up to five existing tests edited (section 4) |

All ten findings the row's text, notes and evidence hold are numbered in section (3), with whether a test can fail on each. The row names the six F07 triggers through its evidence and three more through its notes (R570, W1-F4-C1, L08-C7); the FT verifier is in its own text.

- **It stands.** `git log` shows no change to `methods_section.py` since `2153193` (2026-09-28), before the triage that found it.
- **The count can be fixed here.** `generate_prisma_flow` already returns `n_eligible`, so finding 6 needs no edit to `prisma.py`.
- **R524's option (b) can be met here too.** It asks for every run that produced a value in the exported table. The exported arm is `spec.extraction_models.arm`, which `generate_methods_section` can read for itself, and the claims carry their `run_id`. So `export_all` and `run_pipeline.py` need not change.
- **Added by this read:** `screened_in` is computed and never used. The evidence says so too, but not as a finding of the row.

### E-METHODS

Plan line 426 (a reading):

> | E-METHODS | *methods_section's fixed prose describes the two-pass method for an elicited run.* (R349) With R364 folded in: "methods_section counting COUNT(DISTINCT rc.paper_id) over all outcomes (12a-E-CALL I3) is folded into E-METHODS: the prose must state what n counts, or the count must match what the prose claims." | 12a-ELICIT-A §2.5; 12a-E-CALL I3 | LATENT — owner 12c (R350). *Note 2026-10-06 (12d, R447):* B23's design D folds in — the methods prose states the auditor's object (the extracted value checked against the extractor's quoted snippet, for claims whose snippet the locator did not find) and that "asserted with evidence" comes from the locator. Not worked in 12c or 12d; owner 12e (R461) *Note 2026-10-08 (12g item 0c, R524, R541):* 12f triage — Class 1; folds into B-F07 with C36 (R524); owning package P3 (R540). *Note 2026-10-09 (12h rulings, R576):* the methods-section "dual-pass" wording from R570 (`12h_RD-6.md`) is carried with B-F07; no change of class or package. |

Plan line 1330 (a reading):

> | E-METHODS | 12e (R461; R350, with R364 and B23's design D folded in, R447) |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| 11 | `engine/exporters/methods_section.py` | 173 | `` f"Data extraction was performed using {extraction_model_str} with a two-pass " `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| 12 | `engine/exporters/methods_section.py` | 45 | `` "SELECT sc.model_name, COUNT(DISTINCT rc.paper_id) " `` | _run_extraction_models: not REACHED | STANDS | from the evidence or the targets |
| 13 | `engine/exporters/methods_section.py` | 184 | `` methods += f"Cross-model verification was performed by {audit_model_str}." `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/exporters/methods_section.py` | ENGINE | NAMED | generate_methods_section: not REACHED; _run_extraction_models: not REACHED | at HEAD: the method sentence by the run's stage kinds; what n counts; the auditor's object |
| `tests/test_exporters.py` | TEST | listed apart | n/a | at HEAD: new tests; the same existing assertions |

- **All three stand.** The method sentence is fixed text; `_run_extraction_models` joins `run_calls` with no condition on `outcome`; and the auditor sentence is one clause naming a model.
- **The source of the count finding was not found.** The row cites "12a-E-CALL I3"; no file under `docs/` is named for that report. The finding is read from R364 as the plan quotes it.

### B-F08

Plan line 455 (a reading):

> | B-F08 | The wrapper's control flow is as B says (a generator that raises yields a silent partial result), but the installed pyalex 0.20 paginator is a class that keeps its cursor: one failure re-requests the page, three raise. `pyalex` is unpinned and `search_openalex` never reads `meta["count"]`. By present behaviour this is Class 3; it is Class 1 only if an unpinned reinstall changes the paginator. → Pin `pyalex`; refuse a result shorter than the advertised count. | 1 (latent) | P3, with INT-g2-1 | R536 | `12f_triage_rows.md` |

Plan line 1348 (a reading):

> | B-F08 | P3, with INT-g2-1 — R536 |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| a | `requirements.txt` | 4 | `` pyalex==0.20 `` | n/a | ALREADY-MET | from the evidence or the targets |
| b | `engine/search/openalex.py` | 52 | `` return citations `` | search_openalex: not REACHED | STANDS | from the evidence or the targets |
| b | `engine/search/openalex.py` | 68 | `` return `` | _paginate_with_retry: not REACHED | STANDS | from the evidence or the targets |
| b | `engine/search/openalex.py` | 107 | `` return None `` | _parse_work: not REACHED | STANDS | from the evidence or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/search/openalex.py` | ENGINE | NAMED | search_openalex: not REACHED; _paginate_with_retry: not REACHED | at HEAD: keep the first page's meta count, count the works received, raise when fewer |
| `tests/test_openalex.py` | TEST | listed apart | n/a | at HEAD: new offline tests, the transport faked |

- **The pin is ALREADY-MET.** `requirements.txt` holds `pyalex==0.20` since `f957ccb` (2026-10-15, U12 commit 7). The row's words "`pyalex` is unpinned" are out of date. No change to the declaration is needed.
- **The count check STANDS.** Nothing in `openalex.py` reads `meta`. `search_openalex` returns whatever arrived.
- **A trap for the fix:** `_parse_work` returns `None` for a work with no title, so comparing the advertised count with `len(citations)` would refuse a complete search. The count has to be of works received.
- **The test:** the transport faked, a first page advertising three works and two delivered; `search_openalex` raises. It fails at HEAD on `return citations`.

### INT-g2-1

Plan line 478 (a reading):

> | INT-g2-1 | OpenAlex retrieval is silently capped at 10,000 works by pyalex's `n_max` default (advertised 25,000 → 10,000 yielded, no error). Whether live's stored search hit the cap was not established. → Pass `n_max=None`, or refuse when the advertised count exceeds what was retrieved. | 1 | P3, with B-F08; the live-corpus measurement is 12g's | R536 | `12f_triage_rows.md` *Note 2026-10-08 (12g close, R547, R548):* UNDETERMINED from disk (`12g_measurements.md` M2): 9,419 OpenAlex records stored, no advertised total and no pagination record. No OpenAlex call made. P3's Phase A first recovers the March query text read-only; the call is decided after (R547). |

Plan line 1371 (a reading):

> | INT-g2-1 | P3, with B-F08; the live-corpus measurement is 12g's — R536 |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| a | `engine/search/openalex.py` | 60 | `` paginator = works_query.paginate(per_page=_PER_PAGE) `` | _paginate_with_retry: not REACHED | STANDS | from the evidence or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/search/openalex.py` | ENGINE | NAMED | _paginate_with_retry: not REACHED | at HEAD: n_max=None |
| `tests/test_openalex.py` | TEST | listed apart | n/a | at HEAD: new offline test, the transport faked |

- **It stands.** The call passes no `n_max`, and the installed default is 10,000 (section 3).
- **The test:** the transport faked, more than 10,000 works advertised and served; all are returned. It fails at HEAD on `paginator = works_query.paginate(per_page=_PER_PAGE)`.
- **The two rows meet.** With only B-F08's check, a result over 10,000 becomes an error instead of a short list. With only this row's change, a short result for any other reason stays silent.

### INT-j12-16

Plan line 650 (a reading):

> | INT-j12-16 | `search_pubmed` drops records and never compares what it fetched with what PubMed counted | 1 (conditional — the read-out marks it "conditional / latent / weak"; entered at Class 1 with its condition stated, and the owning package's Phase A may move the class, R599. Condition, as the read-out states it — evidence level: "code order (the drops); conditional (the trigger)") | P3 (the read-out's cell: "1 (conditional / latent / weak) / P3") | R599 | `12j_review_w2.md` row 22 (L10-C10; `engine/search/pubmed.py` — `search_pubmed`, `_esearch`, `_parse_record`; evidence level: code order (the drops); conditional (the trigger); re-derived by lead: Y code); `12j_review_w2/readers/L10.md` |

Plan line 1491 (a reading):

> | INT-j12-16 | P3 — R599 |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| a | `engine/search/pubmed.py` | 152 | `` return None `` | _parse_record: not REACHED | STANDS | from the evidence or the targets |
| a | `engine/search/pubmed.py` | 48 | `` if citation: `` | search_pubmed: not REACHED | STANDS | from the evidence or the targets |
| b | `engine/search/pubmed.py` | 45 | `` records = _efetch(batch_ids) `` | search_pubmed: not REACHED | STANDS | from the evidence or the targets |
| b | `engine/search/pubmed.py` | 54 | `` return citations `` | search_pubmed: not REACHED | STANDS | from the evidence or the targets |
| c | `engine/search/pubmed.py` | 124 | `` pmids.extend(batch["IdList"]) `` | _esearch: not REACHED | STANDS | from the evidence or the targets |
| c | `engine/search/pubmed.py` | 128 | `` return pmids `` | _esearch: not REACHED | STANDS | added by this read |
| d | `engine/search/pubmed.py` | 27 | `` Returns a deduplicated list of Citation objects. `` | search_pubmed: not REACHED | STANDS | from the evidence or the targets |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `engine/search/pubmed.py` | ENGINE | NAMED | search_pubmed: not REACHED; _esearch: not REACHED | at HEAD: compare ids with Count and records with ids, and refuse a shortfall; records without a TI as ruled |
| `tests/test_pubmed.py` | TEST | listed apart | n/a | at HEAD: new offline tests, Entrez faked |

- **All four stand**, in the code. Their triggers are in section (3).
- **The tests, Entrez faked:** (b) two ids and one record, (c) a Count of three and two ids; each raises. They fail at HEAD on `return citations` and `return pmids`. (a) waits on what is wanted. (d) is a docstring: no test, and removing one word meets it.
- **Added by this read:** `return pmids`, the line where ids and Count could be compared.
- **Another trap:** `search_pubmed` sets `total = len(pmids)`, so its own log line "Fetched %d/%d" measures against the ids received, not against what PubMed counted.

### INT-i12-72

Plan line 601 (a reading):

> | INT-i12-72 | always searches both PubMed and OpenAlex; `spec.search_strategy.databases` feeds only the methods text (W1-F3); inside the excluded `_stage_search` | 1 (conditional — the read-out lists it "1 conditional / P3, with B-F06"; entered at Class 1, and the owning package's Phase A establishes the trigger and may move the class, R587. The read-out states no trigger beyond its sentence; the code is "inside the excluded `_stage_search`") | P3, with B-F06 | R593 | `12i_review_w1.md`, "Adjacent items", item 8 — `scripts/run_pipeline.py::_stage_search`; the read-out's class / package cell: "1 conditional / P3, with B-F06" |

Plan line 1458 (a reading):

> | INT-i12-72 | P3 — R593 |

| finding | place | line | quoted | reach | stands | from |
|---|---|---|---|---|---|---|
| a | `scripts/run_pipeline.py` | 300 | `` pm_cits = search_pubmed(spec) `` | _stage_search: not REACHED | STANDS | from the evidence or the targets |
| a | `scripts/run_pipeline.py` | 303 | `` oa_cits = search_openalex(spec) `` | _stage_search: not REACHED | STANDS | from the evidence or the targets |
| a | `engine/exporters/methods_section.py` | 85 | `` databases = ", ".join(spec.search_strategy.databases) `` | generate_methods_section: not REACHED | STANDS | from the evidence or the targets |
| a | `engine/core/review_spec.py` | 74 | `` databases: list[str] `` | SearchStrategy: REACHED PATH+RESCREEN+MEASURE | STANDS | added by this read |

| fix file | kind | named | reach | what |
|---|---|---|---|---|
| `scripts/run_pipeline.py` | ENGINE | NAMED | _stage_search: not REACHED | at HEAD: search only the databases the spec lists; refuse a name the engine has no client for |
| `tests/test_run_pipeline_starts.py` | TEST | listed apart | n/a | at HEAD: new tests on its scratch review |
| `docs/inventory/entry_points.json` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |
| `docs/inventory/entry_points.md` | DOCUMENT | listed apart | n/a | at HEAD: regenerated, only if a line number it records moves |

- **It stands.** `_stage_search` calls both clients with no condition. The spec's list is read once in the engine, by the methods text.
- **The effect reaches the methods text:** a spec listing PubMed alone would have both searched, and the methods text would name PubMed alone beside a count of OpenAlex records.
- **The test:** a spec listing one database, both clients replaced by recorders; only that one is called. It fails at HEAD on `oa_cits = search_openalex(spec)`.
- **A choice the package would have to make:** the list is free text (`databases: list[str]`), so a name such as "Embase" passes validation. The fix file line above assumes such a name is refused.

### The rows these are planned "with"

Plan line 267 (a reading):

> | C36 | *`methods_section` renders "on 0 included studies" on live.* `included_for_extraction = flow["studies_included"]`, which is `audited_ai` on the processing axis since `2153193` — true to the events (nothing is audited on events on live; the 190 are `extraction_in_progress`), but a methods sentence that reads as a finding | 9e-C-P1 report §7; 9e-C-P1-R1 §5(ii) | LATENT — ruled with the audit-verdict methods line after B8's table (session 10) *Note 2026-10-08 (12g item 0c, R515, R524):* not a row of the 12f table under its own name (there it is an overlap of B-F06 and of B-F07, trigger vi). R515: a study is "included" when it is eligible (the eligibility axis; live 190), and C36 follows. R524: C36 folds into B-F07 with E-METHODS. Owning package P3 (R540). *Note 2026-10-09 (12h rulings, R576):* the methods-section "dual-pass" wording from R570 (`12h_RD-6.md`) is carried with B-F07; no change of class or package. |

Plan line 1276 (a reading):

> | C36 | session 10 (after B8) |

Plan line 453 (a reading):

> | B-F06 | B's fixture (10 PubMed + 8 OpenAlex, 3 duplicates) reports 15 identified, OpenAlex 5, duplicates 0. Exclusion reasons are counted per decision row, so every automatically excluded report counts twice and PI-adjudicated exclusions never carry the PI's reason; `validate_prisma_counts` still returns valid. `studies_included` = `audited_ai` (live: 0 of 190 eligible). H1/H7 are owned by senior (S8) in the plan; R512 names F06 pre-tag. → Mark identification and duplicate counts "not recorded" instead of printing 0; count one reason per report. | 1 | P3 (the minimum fix); P6 (its search ledger) | R515 (R512) | `12f_triage_rows.md` *Note 2026-10-10 (12j item 0c, R587; R597(c)):* Wave 1 row 34 (W1-F4-C1) extends this row — Class 1, P3. The read-out's existing-row cell: "extends B-F07 and B-F06". Its statement (`12i_review_w1.md`, quoted): "A review entered through import_extraction_entry (screened elsewhere, zero screening rows, no model call) exports a methods text stating a PubMed/OpenAlex search and model screening, and PRISMA reports the imported papers as screened, retrieved and assessed; validate_prisma_counts returns valid. Not reachable on live." The read-out names two existing rows; one note on each (R597(c)). *Note 2026-10-10 (12j item 0c, R591):* R591(e): "The 255 ABSTRACT_SCREENED_OUT papers with a NULL rejected_reason: note on B-F06." The read-out (`12i_review_w1.md` §W1-d, quoted): "Of the `ABSTRACT_SCREENED_OUT` papers last updated on 2026-03-13, 255 have a NULL `rejected_reason` and 2 carry "verifier-excluded, consistent with 416/416 adjudication concordance"." *Note 2026-10-11 (12k item 0c, R599; R597(c)):* Wave 2 row 53 (L08-C7) extends this row — Class 3, P3. The read-out's existing-row cell: "extends B-F07 and B-F06 (through Wave 1 row 34)". Its statement (`12j_review_w2.md`, quoted): "The "imported" mark of a parsed-text ref is recorded and read by nothing". The read-out names two existing rows; one note on each (R597(c)). Reader file(s): `12j_review_w2/readers/L08.md`. |

Plan line 1346 (a reading):

> | B-F06 | P3 (the minimum fix); P6 (its search ledger) — R515 (R512) |

- **C36** has no line in the lane list. The plan gives it as LATENT, folded into B-F07 (R524), package P3. It is B-F07's finding 6, at the same line of `generate_methods_section`, so B-F07's fix changes exactly what C36 names.
- **B-F06** is Class 1, P3, OPEN, SLOW, unit `prisma-unrecorded-counts`; the lane list gives it no targets. Its code is `engine/exporters/prisma.py`, which no fix here changes.
- **They still touch.** `generate_methods_section` reads B-F06's counts. If B-F06 later turns a count into "not recorded", `if flow["duplicates_removed"] > 0:` would compare text with a number.
- **INT-i12-72 and B-F06** share no file and no def.

## (3) Four things beside the rows

### The OpenAlex pair

- **Installed:** pyalex 0.20, from its metadata. **Declared:** `requirements.txt`, pinned; no other dependency file declares it (the other three hits are saved listings).
- **The cap:** `paginate` defaults to `n_max=10000`; at that number the paginator raises `StopIteration`, which `_paginate_with_retry` reads as the normal end. `n_max=None` turns the test off, since it begins `if self.n_max and`.
- **A failed page:** the cursor moves only after `_get_from_url` returns, so a retry asks for the same page again. pyalex's own retry is off (`max_retries=0`).
- **The declaration:** neither row's fix needs it changed.

**The March query text (R547).** It is not recorded with the search. It can be placed, but not proved:

- The result files were written at 07:54 UTC on 2026-03-08. Neither they, nor any log or text file under `data/surgical_autonomy/`, holds the client's query line. The live database, opened read-only, has no column for it, and none of its six run logs names a query. The spec's `prospero_id` is null.
- Commit `36f0472`, 13 minutes later, set the two-group query and widened OpenAlex's type filter to `article|review`. Its message is "Search coverage fix". The spec's search block has not changed since. **CC's reading:** the search ran from that edit before it was committed.
- **Against that reading:** the same message speaks of about 5,800 results, and the files hold 10,038 unique records.
- **The stored methods text has the older query.** `data/surgical_autonomy/exports/methods_section.md` was written at 05:28 that day, before the expanded search, and prints the three-group query.
- **The cap is not excluded by the count.** 9,419 OpenAlex records is what was left after title-less works were dropped, so it does not by itself show that fewer than 10,000 arrived.

```
== pyalex, the installed metadata: Name: pyalex; Version: 0.20
requirements.txt:3: biopython==1.86
requirements.txt:4: pyalex==0.20
tracked files that declare pyalex: docs/session-reports/session-12/12m_U12/pip_freeze.txt
docs/session-reports/session-12/12o_U12_C7/venv_listing_after.txt
docs/session-reports/session-12/12o_U12_C7/venv_listing_before.txt
requirements.txt
pinned at: f957ccb 2026-10-15 fix(requirements): every imported distribution declared and pinned; chromadb, sentence-transformers and gradio removed; a census te
  pyalex/api.py 573: def paginate(self, method="cursor", page=1, per_page=None, cursor="*", n_max=10000):
  pyalex/api.py 352: if self.n_max and self.n >= self.n_max:
  pyalex/api.py 357: if self._next_value is None or self._is_max():
  pyalex/api.py 376: r = self.endpoint_class._get_from_url(self.endpoint_class.url, self._session)
  pyalex/api.py 379: self._next_value = r.meta["next_cursor"]
  pyalex/api.py 387: self.n = self.n + len(r)
  pyalex/api.py 51: max_retries=0,
  pyalex/api.py 543: res_json["results"], res_json["meta"], self.resource_class
== the search terms in the spec's history
-- from e133916 2026-02-23 03:58:18 +0000
search_strategy:
  databases:
    - PubMed
    - OpenAlex
  query_terms:
    - '("surgical robot" OR "robotic surgery" OR "surgical automation")'
    - '("autonomous" OR "autonomy" OR "self-directed" OR "automated")'
    - '("Level of autonomy" OR "LoA" OR "Yang taxonomy")'
  date_range: [2010, 2025]
-- from 36f0472 2026-03-08 08:07:38 +0000
search_strategy:
  databases:
    - PubMed
    - OpenAlex
  query_terms:
    - '("surgical robot" OR "robotic surgery" OR "surgical automation" OR "medical robot" OR "medical robotics" OR "robotic surgical")'
    - '("autonomous" OR "autonomy" OR "self-directed" OR "automated")'
  date_range: [2010, 2025]
the block at HEAD is the last one: True
== the OpenAlex type filter in the client's history
  c2b97a3 2026-02-23 04:02:11 +0000 type="article",
  36f0472 2026-03-08 08:07:38 +0000 type="article|review",
  data/surgical_autonomy/exports/methods_section.md last written 2026-03-08T05:28:57Z
  data/surgical_autonomy/expanded_search/expanded_search_results.csv last written 2026-03-08T07:54:22Z
  data/surgical_autonomy/expanded_search/stats.json last written 2026-03-08T07:54:23Z
  the stored methods text's queries: ("surgical robot" OR "robotic surgery" OR "surgical automation"); ("autonomous" OR "autonomy" OR "self-directed" OR "automated"); ("Level of autonomy" OR "LoA" OR "Yang taxonomy")
  logs under data/surgical_autonomy/ holding the client's own query line: none
  prospero_id: null
== Run 7's command of record
| 2026-10-01 | R350 — **12a-R-SCOPE R-SCOPE-9 — the Run 7 launch.** "RUN 7 LAUNCH. From the repo root: scripts/run_pipeline.py --review surgical_autonomy --skip-to extract (no --spec, no --max-papers)." *Transcribed:* recorded; such a run ends at the audit-review gate as `('interrupted', "blocked:audit_review")` since C40 | PI |
scripts/run_pipeline.py:136: if start_idx <= STAGES.index("search"):
scripts/run_pipeline.py:55: STAGES = ("search", "screen", "parse", "extract", "audit", "export")
Bio/Entrez names a paging ceiling (10,000 or 9,999): False
Bio/Medline's key list: TI        Title | TT        Transliterated Title
```

### The two conditional rows

- **INT-j12-16.** Its condition: "a result set over NCBI's ESearch paging ceiling, or a record without `TI`". The code would let either through: `for start in range(0, total, _BATCH_SIZE):` has no upper bound, and `if not title:` returns `None`. **CC's reading: the trigger is not established.** No code in the repository, nor the installed `Bio.Entrez` module, names a ceiling, and whether PubMed returns records without a `TI` needs a request. The live search's 1,088 PubMed records are far below any ceiling its reader had in mind, but that number is counted after the drops, so it cannot show whether any were dropped.
- **INT-i12-72.** The plan says its read-out "states no trigger beyond its sentence". The code decides it: any spec whose list is not exactly these two. **CC's reading: the trigger is established for such a spec, and no such spec is in `review_specs/`**; the live one lists PubMed and OpenAlex.

Neither class is changed.

### B-F07 and E-METHODS as one unit

| # | row | finding | a test of the generated text can fail first? |
|---|---|---|---|
| 1 | B-F07 | an enabled cloud arm "performed" extraction with no call | yes, with an arm enabled in the test's spec |
| 2 | B-F07 | three different sources in one paragraph | yes: abstract decisions by a model the spec does not name |
| 3 | B-F07 | a stage with no call names its model | yes |
| 4 | B-F07 | one model, no count shown | yes |
| 5 | B-F07 | an export-only run prints the placeholder over earlier results | yes |
| 6 | B-F07 (C36) | the count is the audited papers, not the eligible | yes: the fixture has 5 eligible, 3 audited |
| 7 | B-F07 | the FT verifier leaves the sentence | yes |
| 8 | B-F07 | "dual-pass" | yes |
| 9 | B-F07 | an imported review "searched and screened" by the engine | yes for the screening sentences; the search sentence is the unclear part |
| 10 | B-F07 | the imported mark is read by nothing | no: the text says nothing about parsing, so nothing false is printed |
| 11 | E-METHODS | fixed two-pass sentence | yes, with a run that declares `elicitation_pass1` |
| 12 | E-METHODS | what n counts is not said | yes: a paper with only failed calls |
| 13 | E-METHODS | the auditor's object is not stated | yes |

- **Only finding 1 rests on a cloud arm being enabled**, which R71 keeps off. A test can still enable one in a copied spec, with no call.
- **Places at HEAD:** findings 1 to 9 and 11 to 13 are in `methods_section.py`; 5 is also in `run_pipeline.py`, which has no stage entry for export; 10 is in `import_extraction_entry.py`. Neither of those two files needs a change.

### INT-i12-72 and Run 7

- `_stage_search` is **not REACHED** from any of the three seeds; the module level, `run_pipeline`, `main` and `_open_run_manifest` are, from PATH. The fix changes `_stage_search` only.
- **Run 7 does not call it.** Its command of record is `scripts/run_pipeline.py --review surgical_autonomy --skip-to extract` (R350), and the call sits under `if start_idx <= STAGES.index("search"):`.

## (4) What the package's suite run will stand on

Over `12ax_close/collected_ids_12ax_close.txt`. The last column is CC's judgement.

| test file | ids at HEAD | ids the fix would change |
|---|---|---|
| `tests/test_exporters.py` | 22 | added; one may be renamed, `test_methods_uses_spec_screening_model`, if its name stops being true |
| `tests/test_openalex.py` | 3 | added |
| `tests/test_pubmed.py` | 1 | added |
| `tests/test_run_pipeline_starts.py` | 6 | added |

- **Existing assertions in `tests/test_exporters.py` hold the wording the fix changes.** `assert "dual-pass" in methods` cannot survive R570. The exact sentence "Cross-model verification was performed by …" would change if the auditor's object is added to it. Up to three more tests could change, depending on how R524 is built: their fixture has a run with calls and no claims.
- **The tests of the search clients that exist today are network tests** but for four, so the new ones need their own fakes. They fit in the same files, unmarked.
- **None of the nine defs is patched in its own module.** `run_pipeline`'s own names for the two clients are patched on two lines, so `_stage_search` has to go on calling them by those names.
- **Not visible to a grep by name:** `docs/inventory/entry_points.json` records line numbers for `run_pipeline.py`, and none for the other three, and `tests/test_inventory.py` holds it to the tree.

```
ids 3876
tests/test_exporters.py: ids 22; at HEAD True
tests/test_openalex.py: ids 3; at HEAD True
tests/test_pubmed.py: ids 1; at HEAD True
tests/test_run_pipeline_starts.py: ids 6; at HEAD True
engine/exporters/methods_section.py::generate_methods_section: patched by name on 0 lines
engine/exporters/methods_section.py::_query_ft_screening_models: patched by name on 0 lines
engine/exporters/methods_section.py::_run_extraction_models: patched by name on 0 lines
engine/exporters/methods_section.py::_run_audit_models: patched by name on 0 lines
methods_section.py: named as a file in tests/ on 0 lines
methods_section: with getsource, sha256 or read_text on 0 lines
engine/search/openalex.py::search_openalex: patched by name on 1 lines
    tests/test_run_pipeline_starts.py:109:    monkeypatch.setattr(rp, "search_openalex", lambda s: [])
engine/search/openalex.py::_paginate_with_retry: patched by name on 0 lines
openalex.py: named as a file in tests/ on 0 lines
openalex: with getsource, sha256 or read_text on 0 lines
engine/search/pubmed.py::search_pubmed: patched by name on 1 lines
    tests/test_run_pipeline_starts.py:108:    monkeypatch.setattr(rp, "search_pubmed", lambda s: [])
engine/search/pubmed.py::_esearch: patched by name on 0 lines
pubmed.py: named as a file in tests/ on 0 lines
pubmed: with getsource, sha256 or read_text on 0 lines
scripts/run_pipeline.py::_stage_search: patched by name on 0 lines
run_pipeline.py: named as a file in tests/ on 12 lines
    tests/test_entry_points_take_the_lock.py:57:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "locked_out"])
    tests/test_entry_points_take_the_lock.py:84:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "held"])
    tests/test_review_paths.py:210:    "scripts/run_pipeline.py",
    tests/test_run_calls_outcomes.py:271:    """The exact wiring scripts/run_pipeline.py's RunAborted handler
    tests/test_run_interrupts.py:150:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "intr"])
    tests/test_run_scoped_field_names.py:7:`scripts/run_pipeline.py`'s own already-activated run — and because the old
    tests/test_u18_one_host.py:111:_ROOTS = ("scripts/run_pipeline.py", "engine/agents/extractor.py", "engine/agents/ft_screener.py",
    tests/test_u30_cloud_interrupt.py:271:    128 + signum, as `scripts/run_pipeline.py`'s main does; the prior handlers are restored after."""
    tests/test_u41_restart_opt_in.py:294:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "x", "--restart-every", "3",
    tests/test_u41_restart_opt_in.py:298:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "x"])
    tests/test_u41_restart_opt_in.py:301:    monkeypatch.setattr(sys, "argv", ["run_pipeline.py", "--review", "x", "--restart-every", "-1"])
    tests/test_unknown_field_name.py:140:# inside scripts/run_pipeline.py's already-activated run — silently
run_pipeline: with getsource, sha256 or read_text on 0 lines
stages patched in a loop, _stage_search among them, on 1 lines
    tests/test_arm_pinned_at_extract.py:98:    for stage in ("_stage_search", "_stage_screen", "_stage_audit", "_stage_export"):
run_pipeline's search clients patched on 2 lines
    tests/test_run_pipeline_starts.py:108:    monkeypatch.setattr(rp, "search_pubmed", lambda s: [])
    tests/test_run_pipeline_starts.py:109:    monkeypatch.setattr(rp, "search_openalex", lambda s: [])
the current methods wording asserted on 11 lines
    tests/test_exporters.py:262:    assert spec.screening_models.primary in methods
    tests/test_exporters.py:265:    assert "dual-pass" in methods
    tests/test_exporters.py:266:    assert "two-pass" in methods
    tests/test_exporters.py:455:    assert spec.screening_models.primary in methods
    tests/test_exporters.py:511:    assert RUN_EXTRACTOR in methods
    tests/test_exporters.py:512:    assert RUN_EXTRACTOR not in spec.model_dump_json()   # the row, not the spec
    tests/test_exporters.py:517:    assert RUN_EXTRACTOR not in generate_methods_section(db, spec, run_id=None)
    tests/test_exporters.py:525:    assert f"Cross-model verification was performed by {RUN_AUDITOR}." in methods
    tests/test_exporters.py:530:    assert ("Cross-model verification was performed by [MODEL NOT SPECIFIED]."
    tests/test_exporters.py:592:    """Methods section uses [MODEL NOT SPECIFIED] when DB has no extraction data."""
    tests/test_exporters.py:615:    assert "[MODEL NOT SPECIFIED]" in methods
```

## (5) What the package's program check will stand on

- **Pin tuples.** `12l_U04/pin_tuples.py review_specs/surgical_autonomy.yaml data/surgical_autonomy/extraction_codebook.yaml` exited 0; its output is byte-equal to `12ax_close/pin_tuples_close.json`.
- **Engine tree.** `git diff --stat d585949b250448786b7dd88a8dd2f19659a9a6c2 HEAD -- engine tests scripts analysis review_specs` prints nothing.

## (6) Method

- **Places** start from the lane list's targets and the evidence each row's plan text names, each found again at HEAD by content that must occur exactly once. Those this read added are marked in the tables. The evidence sections:

```
B-F07: docs/session-reports/session-12/12f_triage_rows.md, lines 229 to 270: ### F07 — Generated methods can describe planned rather than performed work
B-F07: docs/session-reports/session-12/12i_review_w1/readers/W1-F4.md, lines 29 to 96: ### W1-F4-C1 — A review entered by import is exported with a search, an abstract screen and a full-text screen
B-F07: docs/session-reports/session-12/12j_review_w2/readers/L08.md, lines 226 to 246: ### L08-C7 — The "imported" mark of a parsed-text ref is recorded and read by nothing
E-METHODS: docs/session-reports/session-12/12a_ELICIT-A.md, lines 61 to 64: **2.5 Methods section.**
B-F08: docs/session-reports/session-12/12f_triage_rows.md, lines 271 to 292: ### F08 — Retrying an exhausted generator can turn a failed search into apparent success
INT-g2-1: docs/session-reports/session-12/12f_triage_rows.md, lines 1081 to 1098: ### INT-g2-1 — OpenAlex retrieval is silently capped at 10,000 works (pyalex `n_max` default), with no check a
INT-g2-1: docs/session-reports/session-12/12g_measurements.md, lines 143 to 166: ### The one OpenAlex query
INT-j12-16: docs/session-reports/session-12/12j_review_w2/readers/L10.md, lines 123 to 133: ### L10-C10 — `search_pubmed` drops records and never compares what it fetched with what PubMed counted
INT-i12-72: docs/session-reports/session-12/12i_review_w1.md, lines 438 to 438: | 8 | `scripts/run_pipeline.py::_stage_search` | always searches both PubMed and OpenAlex; `spec.search_strate
E-METHODS: files under docs/ named for the report 12a-E-CALL: none
```

- **Named files** (T5): every repository path in the row's plan lines and lane-list targets, by program. A bare file name counts only when it is a tracked path as it stands.
- **Reach** (T6): `12ap_RELANE/reach_12ap_relane.py`, run at HEAD into scratch; seeds PATH `scripts/run_pipeline.py`, RESCREEN `engine/agents/ft_screener.py`, MEASURE `engine/analysis/concordance.py`. Against the table of record:

```
lines 2143 and 2141; keys in one only 12; lines that differ 208; verdict columns that differ 0
defs this read's fixes name 9; whose verdict differs: none
  keys in one only, by file: analysis/eval/run_local_ab.py 5
  keys in one only, by file: analysis/eval/smoke_regression01.py 2
  keys in one only, by file: engine/acquisition/verify_downloads.py 5
```

- **Read as text and syntax trees only**, but for `pin_tuples.py`'s own imports. The live database was opened read-only for the March query and nothing else before the fingerprint.

## (7) Findings, not acted on

1. **B-F08's first half is already met** (`f957ccb`), and its text still says pyalex is unpinned.
2. **B-F07 holds ten findings**; its own text states four.
3. **B-F07's finding 9 and the row's remedy do not fit together**: no run records a search (section 1).
4. **INT-j12-16 holds four findings**; its title names the drops and the missing comparison, not the docstring that says "deduplicated".
5. **B-F07's targets in the lane list name one def.** Its fix would also change `_query_ft_screening_models`, `_run_extraction_models` and `_run_audit_models`, all in the same file and not REACHED.
6. **The report "12a-E-CALL" that E-METHODS cites is not in the repository** under that name.
7. **The live review's stored methods text describes the search before the expanded one.**
8. **B-F06's fix would change what `generate_methods_section` reads** (section 2).

## (8) What could not be established without running a test or sending a request

- That each FAILS-FIRST test fails at HEAD; all are read from the code. The triage and wave 1 reproduced F07's triggers, W1-F4-C1 and INT-g2-1 in their own sessions.
- Whether PubMed returns records without a `TI`, short batches, or a cut-off id list.
- How many works OpenAlex advertised in March, and so whether the stored search met the cap.
- That the query in `36f0472` is the one the March search sent.
- That the edited assertions listed in section (4) are all of them.

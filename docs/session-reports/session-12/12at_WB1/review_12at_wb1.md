# Review of the 12at-WB1 wording package at `ac4de221f3902cc46eacd5b755e8072c49aa1c36`

**Method.** I read `review_input.md` whole and checked each new wording against the code as checked out (HEAD confirmed, tree clean). This was reading only: no tests, scripts or models were run, and nothing was changed. "Anything else changed" is judged from each commit's diff and from `git log --stat`.

**Result.** Seventeen of the eighteen rows are fixed. HK-ARCH is partly fixed. I found no new sentence that is false in substance. Notes marked "Finding" are places where neighbouring text is still wrong or a new sentence is loose.

## A-4a

1. **Yes.** `analysis/eval/run_qualgap01.py:91-93`.
   - The assignment is at `:95` with no restore after it.
   - The module contains no `open_run` and no manifest use, and it is a CLI (`__main__` at `:344`).
   - A search of the repository's Python finds one importer, `tests/test_qualgap01.py:24`. `tests/test_review_paths.py:179` only names the path as a string.
   - The test restores the client in its autouse fixture (`tests/test_qualgap01.py:28-33`).
2. no test (FL3)
3. Nothing else changed.

## A-8

1. **Yes.** `engine/utils/ollama_client.py:147-149`, directly above `RATIO_MIN = 0.19` (`:150`).
   - 0.258 median and 0.297 maximum match `12g_RA-B.md:70`, `:74`, `:177` (RB-5) and `12g_RB-A.md:174`.
   - Both are above 0.19, as stated.
2. no test (FL3)
3. Nothing else changed.

## HK-ARCH

1. **Partly.** Every line the row's notes name in `docs/architecture/` is corrected, and I found the new text true. The row's own statement, "Architecture docs still describe the retired auditor", is not fully cleared, and one stale claim the row names survives in a second file.

   **Named items, all fixed:**

   | Item | Where fixed | Checked against |
   |---|---|---|
   | Pass 2 "full exclusion criteria" | `pipeline.md:41` | `engine/agents/screener.py:200,204` (both passes use the primary role) |
   | `ARM=` class constants | `modules.md`, both cloud extractor entries | the arm is the spec-declared name |
   | `invalid_snippet` | `state-machine.md:95` | `engine/core/locator.py:92-129` |
   | §10 AUDIT | `pipeline.md:265-282` | `engine/agents/audit_events.py:152` onward, `AUDIT_ADMITTED_STATES` in `paper_state.py:81-84` |
   | Workflow stage 10 | `workflow.md:20` | `scripts/run_pipeline.py`, `_advance_extraction_workflow` |
   | Digest route (three lines) | `models.md:89`, `modules.md:382`, the digest line in `pipeline.md` §8 | `ollama_client.py:497-521`, `run_manifest.py:746` |
   | Environment variables | `modules.md`, `check_ollama_env()` entry | `ollama_preflight.py:166-177` (three checked, one warned) |
   | `ParseFailed(parse_cascade_empty)` | `pipeline.md:404` and §6 step 7 | `pdf_parser.py:931-935` |

   **Finding, still stale:**
   - `docs/architecture/workflow.md:95` lists an "Audit review" gate, `check_audit_review_gate(db)`, counting AI_AUDIT_COMPLETE papers with contested, flagged or invalid_snippet spans. No such function exists in `engine/`, `scripts/` or `tests/`. This describes the retired audit.
   - `docs/architecture/pipeline.md:425` says the auditor wraps each paper in try/except and that malformed model output "logs a warning and continues". The audit stage instead records a `flagged` verdict for that claim (`audit_events.py`, "auditor returned unparseable output", `:239`).
   - `docs/architecture/modules.md:263` still says `parse_pdf` "Raises `ValueError` if all parsers return empty text". This is the claim corrected in `pipeline.md`, left in a file the commit edited.

   **Also stale, but not named by the row:**
   - `pipeline.md:403` says the local extractor raises `ValueError` on zero spans. `extractor.py` has no such raise; a zero-span response now fails completeness.
   - `modules.md:150` gives `extract_paper` an `auditor_model_digest` parameter it does not have.

   **Loose, not false:** `workflow.md:20` omits that stage 10 also needs at least one `audited_ai` paper.
2. no test (FL3)
3. Only the five architecture files changed. Some edits go beyond the lines the row quotes, but all are on its subject: a new `audit_events.py` entry in `modules.md`, the auditor rows in `models.md`, and the replaced tier-routing and absence-value text in `state-machine.md`. The global CLAUDE.md "300s" figure in the row's notes is not an architecture doc and was not touched.

## HK-WITHMODEL

1. **Yes.** `engine/core/effective_config.py:142-145`.
   - The three callers are exactly those named: `auditor.py:72`, `pdf_parser.py:262`, `pdf_quality_check.py:103`.
   - Preflight uses `stage_config("preflight", spec, model=model_name)` (`ollama_preflight.py:66`).
   - This answers `12e_C54-A.md` F6.
   - Minor: the vision parser's argument is called `vision_model`, not `model`.
2. no test (FL3)
3. Nothing else changed.

## INT-g12-3

1. **Yes.** Both sentences asked for are present: `engine/core/effective.py:21-23` and `engine/core/events.py:337-339`.
   - The writer calls `classify_field_state(value, [], event_type, …)` with no citations (`events.py:408-409`). For `asserted` that always returns "asserted without locatable evidence" (`effective.py:80`, `:158-159`), sentinels included.
   - No code in `engine/`, `scripts/` or `analysis/` reads the key. Tests and session-report scripts do, so "No reader uses it" is true of the engine, which is RD-3's scope.
2. no test (FL3)
3. Nothing else changed. The payload is untouched, as the ruling required.

## INT-g12-5

1. **Yes.** `engine/agents/screener.py:162-165`.
   - Both calls use the same paper, spec, model and default role (`:200`, `:204`). `pass_number` is never used inside `screen_paper`, so the requests are identical.
   - Temperature defaults to 0 (`review_spec.py:98`), and the live spec's `screening_models` block sets neither temperature nor seed.
   - Minor: "temperature 0, no seed" is a property of the current spec, not of the function. The identity of the two requests holds either way.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-40

1. **Yes.** `engine/elicitation/prompts.py:279-281`.
   - `pass2_messages` puts its `reasoning_trace` argument inside "Here is your prior analysis of this paper: …" (`extractor.py:291-312`). The elicited path passes the priming message as that argument (`pipeline.py`, `extract_pass2_structured(pass2_prompt, priming_msg, …)`).
   - "Pinned by test" is true: `tests/test_elicitation_pipeline.py:516` pins the digest of the whole sent request, and the assertions above it check that the priming text is in the last message.
2. no test (FL3)
3. Nothing else changed. The prompt text itself is unchanged.

## INT-i12-78

1. **Yes.** `engine/core/extraction_events.py:3-7`; the false "nothing in the run path calls this module" is gone.
   - Callers confirmed: `extractor.py:710` (`extract_paper`), `:1088` (`record_selection_refusals`), `:1177-1179` (`record_failure`), `elicitation/pipeline.py:663`, `cloud/base.py:703`.
   - The list covers the event-writing callers. Other modules import helpers such as `is_run_fault` and `run_extraction_summary`, and the text does not claim to be exhaustive.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-79

1. **Yes.** `engine/core/selection.py:31-32` and `engine/core/reuse_key.py:26-27`.
   - The only two engine callers are `selection.py:103` and `extraction_events.py:549` (`_identity`).
   - Cosmetic: `selection.py:32` is now an over-long line, and the `reuse_key.py` paragraph is left with a short broken line.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-80

1. **Yes.** `engine/core/paper_state.py:202-207`.
   - The guard raises at `pdf_parser.py:637`, and `parse_all_pdfs` re-raises it at `:1126-1130`.
   - `FileExistsError` is not in `run_fault_classes()` (`extraction_events.py:470-476`), so it would fall through to `REASON_UNCLASSIFIED_ERROR` (`:540`).
   - Loose: "maps everything else" has one exception. A refusal with no record attached raises `ExhaustedWithoutRecord` (`:512-515`).
   - **Finding:** the same wrong idea remains in `pdf_parser.py:1127-1129`, which says the guard "propagates like the other run faults `outcome_for_exception` names". The row does not name that site.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-81

1. **Yes.** `engine/core/events.py:256-260`.
   - `field_events.arm` is `NOT NULL REFERENCES arms(arm_name)` (`migrations/020_run_manifest.py:233`). The INSERT's exception handler rolls back and re-raises unchanged, so the caller sees `sqlite3.IntegrityError`.
   - The pragma condition is stated. `ReviewDatabase` sets it on (`database.py:387`).
2. no test (FL3)
3. Nothing else changed. The `return` moved to its own line under the comment; behaviour is the same.

## INT-i12-82

1. **Yes.** `engine/core/extraction_telemetry.py:74-77`.
   - The three names the row lists are added, and so is `below_floor`, which is emitted at `extractor.py:894`.
   - Sources: `extractor.py:924` builds `incomplete_`, `unparseable_` and `contract_` with `retry` or `exhausted`; `extraction_events.py:732` emits `input_exceeds_context`; `cloud/base.py:768-771` emits the cloud outcomes. Every emitted outcome is now listed.
   - **Finding 1:** `'error'` is still listed, but no call to this `record_call` emits it. The `"error"` outcomes in `cloud/base.py:372-391` go to `run_manifest.record_call`, a different function. The row does not ask about this.
   - **Finding 2:** the unchanged sentence at `:80-81`, "The 'contract_*' pair covers every pre-write refusal that is not a missing field", does not fit the longer list. An unparseable response and a below-floor record are also such refusals, with their own outcomes.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-85

1. **Yes.** `engine/agents/extractor.py:585-588`.
   - It is passed to `extract_paper_elicited` (`:604`) and to `legacy_record(parsed_text=…)` (`:696`, `:714`). The elicited path puts it on its record (`elicitation/pipeline.py:469`).
   - The event write stamps it through `_identity` (`extraction_events.py:544-551`). A claim without it raises `ClaimWithoutInputIdentity` (`events.py`, `write_field_event`).
2. no test (FL3)
3. Nothing else changed.

## INT-i12-86

1. **Yes.** The line is deleted; the section comment is now `engine/agents/extractor.py:189-190`. `_ollama_chat_with_retry` no longer appears in `engine/`, `scripts/`, `tests/`, `analysis/`, `docs/architecture/` or CLAUDE.md.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-88

1. **Yes.** `engine/agents/extractor.py:140-141`. In the function body, `spec` appears once, as `load_codebook_for(spec.review_id)`, and only when `codebook_path` is not given.
2. no test (FL3)
3. Nothing else changed.

## INT-i12-89

1. **Yes.** `engine/agents/extractor.py:1142-1143`. `schema_hash` is assigned at `:1144`, logged at `:1145`, and not used again in `_extract_selected`.
2. no test (FL3)
3. Nothing else changed.

## INT-l12-5

1. **Yes.** `engine/elicitation/pipeline.py:485` now names `exc.request_hash`. `run_pass1` sets that attribute at `:319`, and it is read at `:487`. No other `(:NNN)` line citation remains in `engine/elicitation/`.
2. no test (FL3)
3. Nothing else changed.

## INT-l12-21

1. **Yes.** `engine/core/citation_guard.py:87-93`.
   - The first line is no longer narrower than the contents, and the text says the class name is.
   - The cases listed match all five codes in `check_citations`: `VALUE_WITHOUT_CITATION`, `BLANK_VALUE` (both modes), `ESCAPE_WITH_CITATION` and `CONTRACT_UNMET_WITH_CITATION` (strict), and `NON_VALUE_TOKEN_AS_VALUE` (legacy).
   - "The message shows the first eight" is true (`:113`).
   - Note: the runtime message still says the fields "carry a value with no evidence" (`:117-118`), which is as narrow as the old first line. The row accepts the message because it lists the codes.
2. no test (FL3)
3. Nothing else changed.

## Inventory commit `ac4de22`

Only line numbers and the "generated at commit" value differ in the two inventory files, as its message says.

## A-5

**Already true at the tip: partly.** The row asks for no change, and its facts hold except for two details.

- **True:** there are three engine imports of the segmenter (`engine/elicitation/units.py:60`, `engine/elicitation/contracts.py:52`, `engine/parsers/parse_quality.py:51`). The last is on the parse path through `assess` (`pdf_parser.py:853`).
- **True:** the elicited path does not import `analysis/eval/elicit01/units.py`. The only mention is the provenance line at `units.py:3`.
- **Not fully true:** "Documented in the module docstrings" holds for `units.py:21-26` and `parse_quality.py:16-19`. The docstring of `contracts.py` does not mention its import; only `parse_quality.py`'s docstring does.
- **Out of date:** `units.py` now imports `sentence_spans`, not `sentences`.

## A-9

**Already true at the tip: yes.** The row asks for a recorded measurement with no code change, and the record exists.

- `docs/plan/ENGINE_REFACTOR_PLAN.md:475` carries the figures, the reopening condition and the ruling; `:1362` carries "P7, no code change".
- The figures match `12h_RD-2.md:26` and `:209-211` (0 recovered by each of the three over 3,562 snippets) and `:160` (0 of 194 parsed texts contain a soft hyphen).
- Rehearsal A's zero is at `12g_RA-B.md:130` and `:145`.

## I20

**Already true at the tip: yes**, for the one fix the row names.

- `tests/test_ollama_preflight.py:226-227`, in `test_raises_on_failure` (`:222`), patches `engine.utils.ollama_client._client.ps`.
- The target differs from the one the row names, `engine.utils.ollama_preflight.ollama.ps`, but it is the right one now. Preflight reads through `server_ps()`, which returns `_client.ps()` (`ollama_client.py:570-575`). Its sibling `test_passes_silently_on_success` patches the same target (`:236`).
- The rest of the row is wall-time measurement with no fix asked. I ran nothing, so I did not check those figures. Deliberate waits are still in `tests/test_ollama_client.py` (for example `:81`, `:110`) and `tests/test_restart_recovery_guard.py:181`.

## Rows answered no or partly

- **No:** none.
- **Partly, of the eighteen:** HK-ARCH. Every named line is fixed, but `workflow.md:95` and `pipeline.md:425` still describe the retired audit's behaviour, and `modules.md:263` keeps the `ValueError` claim corrected in `pipeline.md`.
- **Partly, of the three with no commit:** A-5. The docstring of `contracts.py` does not document its import, and `units.py` now imports `sentence_spans`.

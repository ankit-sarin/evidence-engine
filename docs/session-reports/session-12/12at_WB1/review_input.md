# Review input

The repository is the current working directory, checked out at the commits' tip `ac4de221f3902cc46eacd5b755e8072c49aa1c36`. Read it as you need; change nothing.

For each of the eighteen rows below, by name, answer three questions:

1. Does the fix address the problem the row states? Yes, no or partly, with the line that shows it.
2. Does a test check it? These are wording rows and have no test: answer "no test (FL3)".
3. Did anything else change in that commit? Say what, if so.

For each of A-5, A-9 and I20, at the end: is what the row asks already true at the tip? Give the line that shows it.

A row's text is its line or lines in the engineering plan, with its dated notes. Check the new wording against the code: a statement that is false, or says less than the row asks, is a finding.

## A-4a

Row text:

| A-4a | `run_qualgap01.bind_runtime` assigns `oc._client` and never restores it — in a one-shot CLI nothing imports and that opens no manifest. → None needed; note only. | 3 | P7 (Class 3, R540) | R541 — no ruling of its own; as the 12f table proposed | `12f_triage_rows.md` |

| A-4a | P7 (Class 3, R540) — R541 |

Diff of its commit:

````diff
diff --git a/analysis/eval/run_qualgap01.py b/analysis/eval/run_qualgap01.py
index a45af21..eb3d8a9 100644
--- a/analysis/eval/run_qualgap01.py
+++ b/analysis/eval/run_qualgap01.py
@@ -87,6 +87,10 @@ def bind_runtime(host: str) -> str:
     `oc._restart_ollama_and_retry`; OPSFIX-01 replaced that with the supported
     `EVIDENCE_ENGINE_NO_OLLAMA_RESTART` switch, and additionally flock-gated the
     branch so a foreign experiment is protected whether or not this is set.
+
+    It assigns `oc._client` and never restores it. That is safe only because this is
+    a one-shot CLI that opens no manifest. Only its test imports the module
+    (`tests/test_qualgap01.py`), and that test restores the client itself (A-4a).
     """
     oc._client = ollama.Client(host=host, timeout=oc._httpx_timeout)
     os.environ[oc.RESTART_OPT_OUT_ENV] = "1"
````

## A-8

Row text:

| A-8 | Token inflation from `[Sn]` markers against the input-fit estimate — **n/a — measured in 12g**. | — (measured in 12g; the 12f table gives it no class) | — (12g runtime discovery, R540) | — (classed after 12g's measurement, R509) | `12f_triage_rows.md` *Note 2026-10-08 (12g close, R564):* measured (`12g_RA-B.md` RB-5; `12g_RB-A.md` §7): 0.258 tokens per request character at the median on marked Pass-1 text, 0.297 at most, against the guard's 0.19 floor. Class 3, P7: record the measured ratio beside the provisional constants. |

| A-8 | — (12g runtime discovery, R540) |

Diff of its commit:

````diff
diff --git a/engine/utils/ollama_client.py b/engine/utils/ollama_client.py
index 9e57a07..c902023 100644
--- a/engine/utils/ollama_client.py
+++ b/engine/utils/ollama_client.py
@@ -143,6 +143,10 @@ DEFAULT_RETRY_DELAY = 30  # seconds
 # not a worst-case ratio — at ~0.43 the pre-call check refused 97 of 415 judge
 # Pass-2 prompts that do fit. The post-call check is the guarantee that nothing
 # was cut.
+#
+# Measured on marked Pass-1 text in 12g (12g_RA-B.md RB-5; 12g_RB-A.md §7): 0.258
+# tokens per request character at the median, 0.297 at most, both above
+# RATIO_MIN (A-8, R564).
 RATIO_MIN = 0.19
 
 # RATIO_DROP answers "did the model see all of it?". Half the observed minimum:
````

## HK-ARCH

Row text:

| HK-ARCH | Architecture docs still describe the retired auditor | 3 | P7 | the 12e closure's "Next" *Note 2026-10-09 (12h rulings, R570):* ADJ-RD6-1 folds in (`12h_RD-6.md`: `docs/architecture/pipeline.md` describes pass 2 as using "full exclusion criteria", which no commit implements); no new row. *Note 2026-10-15 (12o-U12-C6 resume):* `docs/architecture/modules.md`'s entries for `OpenAIExtractor` and `AnthropicExtractor` still give `ARM=` class constants, retired at C20 (`tests/test_effective_config.py::test_no_cloud_extractor_carries_a_class_constant_arm` pins their absence); recorded here, the file not edited. *Note 2026-10-15 (12p-CLOSE, R650(g)):* F5 (`12p_U13A.md` §8): the global CLAUDE.md's "300s" for a 32B model is stale against `ollama_client.py:68`'s `900.0`; the code is the fact. No row. *Note 2026-10-19 (12s-U15A item 0, R676(d)(i)):* `docs/architecture/state-machine.md`'s line "pending → invalid_snippet ellipsis bridging detected (INVALID_SNIPPET_RE match)" is stale for `audit_span` since `7074305`: a regex match is necessary but no longer sufficient (`12s_U14B.md` F5). *Note 2026-10-20 (12t-CLOSE, R682(c)(ii)):* `docs/architecture/pipeline.md` §10 AUDIT predates the event store and is stale independent of U15 (`12t_U15B.md` §6, finding 1): "**Module:** `engine/agents/auditor.py`", "2. **Candidate selection:** Papers at EXTRACTED with pending evidence spans", "**DB transitions:** EXTRACTED → AI_AUDIT_COMPLETE". Recorded here, the file not edited. **2026-10-22** (R691(c)): `docs/architecture/workflow.md:20` ("`run_pipeline.py` auto-completes after audit stage") is incomplete since `2c3822b`: the stage completes only when no paper is still `extracted`. `pipeline.md` §10's staleness is already recorded here (R682(c)(ii)). Neither file is edited before P7; CLAUDE.md is not edited (CLAUDE.md:99 reads true). *Note 2026-10-28 (12y-U18B item 0, R721(e)):* three architecture lines describe the retired digest route (`12y_U18A.md` finding 8): `docs/architecture/models.md:89` ("`ollama.show()` captures exact model hash"), `modules.md:376` ("`get_model_digest(model_name)` — Exact model hash via `ollama.show()`") and `pipeline.md:227`. The files are not edited before P7. *Note 2026-10-30 (12z-U19B item 0, R734(f)):* `docs/architecture/modules.md:381` lists two checked environment variables where `_CORRECTNESS_ENV` checks three and `_PERFORMANCE_ENV` warns on a fourth (`12z_U19A.md` F9); not edited before P7. *Note 2026-11-09 (12ae-U26B item 0, R790(f)):* `docs/architecture/pipeline.md:407` says `parse_pdf()` "raises `ValueError` if all three parser tiers return empty text"; at HEAD it raises `ParseFailed(parse_cascade_empty)` (`12ae_U26A.md` F5). INT-ae12-2 is not opened; the file is not edited before P7. |

Diff of its commit:

````diff
diff --git a/docs/architecture/models.md b/docs/architecture/models.md
index 5db3914..94ac4ff 100644
--- a/docs/architecture/models.md
+++ b/docs/architecture/models.md
@@ -11,7 +11,7 @@
 | PDF Parser (scanned) | qwen2.5vl:7b | Vision OCR for scanned PDFs (200 DPI page rendering) | `engine/parsers/pdf_parser.py` |
 | PDF Quality Checker | qwen2.5vl:7b | First-page AI classification (language + content type) | `engine/acquisition/pdf_quality_check.py` |
 | Extractor | deepseek-r1:32b | Two-pass: Pass 1 reasoning (`<think>` tags) → Pass 2 structured JSON | `engine/agents/extractor.py` |
-| Auditor | gemma3:27b | Cross-model grep + semantic verification, LOW_YIELD detection | `engine/agents/auditor.py` |
+| Auditor | gemma3:27b | Snippet location, cross-model semantic verification of unlocated values, LOW_YIELD detection | `engine/agents/audit_events.py`, `engine/agents/auditor.py` |
 | Cloud — OpenAI | o4-mini-2025-04-16 | Concordance arm — reasoning_effort=high, json_object format | `engine/cloud/openai_extractor.py` |
 | Cloud — Anthropic | claude-sonnet-4-6 | Concordance arm — extended thinking (budget_tokens=10000) | `engine/cloud/anthropic_extractor.py` |
 
@@ -22,7 +22,7 @@
 | **Locked in code** | deepseek-r1:32b (extractor) | Requires code change in `engine/agents/extractor.py` |
 | **Configurable via ReviewSpec** | qwen3:8b (abstract primary), gemma3:27b (abstract verifier) | `screening_models.primary`, `screening_models.verification` |
 | **Configurable via ReviewSpec** | qwen3:32b (FT primary), gemma3:27b (FT verifier) | `ft_screening_models.primary`, `ft_screening_models.verifier` |
-| **Configurable via ReviewSpec** | gemma3:27b (auditor) | `auditor_model` (also overridable via CLI `--model`) |
+| **Configurable via ReviewSpec** | gemma3:27b (auditor) | `auditor_model` (when unset, `audit.model`) |
 | **Configurable via ReviewSpec** | qwen2.5vl:7b (PDF quality, vision parser) | `pdf_quality_check.ai_model`, `pdf_parsing.vision_model` |
 | **Configurable via ReviewSpec** | o4-mini-2025-04-16, claude-sonnet-4-6 | `cloud_models.openai.model`, `cloud_models.anthropic.model` |
 
@@ -86,7 +86,7 @@ Validated by `engine/utils/ollama_preflight.py`:
 
 **VRAM budget:** 100 GB (`_VRAM_BUDGET_GB`). Pre-flight validates model load + VRAM sum before batch runs. Raises `RuntimeError` if budget exceeded. All four agents (abstract screener, FT screener, extractor, auditor) run pre-flight checks before batch operations.
 
-**Model digest tracking:** `ollama.show()` captures exact model hash at extraction time. Stored in `extractions.model_digest` and `extractions.auditor_model_digest` for reproducibility.
+**Model digest tracking:** `fetch_model_digest()` reads each local model's digest from `/api/tags` through the engine client (U18; `get_model_digest` and its `ollama.show()` route are retired, C15). The run manifest records it per stage in `run_stage_configs`. The legacy columns `extractions.model_digest` and `extractions.auditor_model_digest` are no longer written.
 
 ## Cloud Arm Settings
 
diff --git a/docs/architecture/modules.md b/docs/architecture/modules.md
index d359696..6bc5dc7 100644
--- a/docs/architecture/modules.md
+++ b/docs/architecture/modules.md
@@ -150,15 +150,18 @@ Complete inventory of every Python file under `engine/`, `scripts/`, `analysis/`
 - `extract_paper(paper_id, paper_text, spec, db, model_digest, auditor_model_digest)` — Full two-pass + snippet validation + atomic storage
 - `run_extraction(db, spec, review_name, restart_every)` — Batch pipeline with pre-flight, staleness check, proactive restart
 
+### `audit_events.py`
+**Purpose:** The audit stage, over the event store.
+- `audit_run(conn, spec, *, run_id, arm, review_dir)` — Locates every live asserted claim of the arm, verifies the unlocated populated values, and writes `citation_located` events, `audit_verdicts` rows and the `audited_ai` paper event, one savepoint per paper. Returns an `AuditReport`
+- `low_yield(conn, paper_id, arm, *, codebook, threshold)` — Fewer than `threshold` populated fields; computed on read, never stored. Absence is the codebook's `absence_sentinels` plus the non-value tokens (R136) — any other declared value, e.g. "Not assessable", counts as populated
+
 ### `auditor.py`
-**Purpose:** Cross-model grep + semantic audit.
-- `DEFAULT_AUDITOR_MODEL = "gemma3:27b"`, `SEMANTIC_ONLY_TIERS = {4}`
-- `_ABSENCE_VALUES = {"NOT_FOUND", "Not discussed", "NR", "No comparison reported", "Not assessable"}`
-- `grep_verify(source_snippet, paper_text)` — Normalized exact + fuzzy (>0.85) substring match
+**Purpose:** Semantic verification and the populated-field predicate. Model and options come from the resolver's `audit` stage.
+- `grep_verify(source_snippet, paper_text)` — The shared locator's verdict (`engine/core/locator.py`): normalized exact, else fuzzy (>0.85)
 - `semantic_verify(span, *, field_type, model, cfg, paper_id)` — LLM verification of the value against the extractor's snippet; the paper text is not sent. Categorical: "Does the snippet support this classification?" Text: "Does value match snippet?"
-- `audit_span(span_data, paper_text, field_type, field_tier, model, non_value_tokens, *, cfg)` — 4-state audit: absence → auto-verify; invalid snippet → invalid_snippet; tier 4 → semantic-only; others → grep then semantic
-- `check_low_yield(db, threshold)` — Flags papers with < threshold populated fields; absence is the codebook's `absence_sentinels` plus the non-value tokens (R136) — any other declared value, e.g. "Not assessable", counts as populated
-- `run_audit(db, review_name, spec, model)` — Batch audit. Builds field type/tier lookup. Post-audit LOW_YIELD detection
+- `audit_span(span_data, paper_text, field_type, field_tier, model, non_value_tokens, *, cfg)` — Legacy 4-state audit of one span (`verified`, `contested`, `flagged`, `invalid_snippet`); no engine code calls it
+- `is_populated(...)`, `count_populated_fields(...)` — The one populated-field predicate (R136)
+- `check_low_yield` and `run_audit` were retired at the cut-over (9b-FLIP, R111); recoverable at `49e4cd6`
 
 ---
 
@@ -271,11 +274,11 @@ All acquisition modules use `ReviewDatabase` as a context manager. Terminal stat
 
 ### `openai_extractor.py`
 **Purpose:** OpenAI o4-mini extraction arm.
-- `OpenAIExtractor(CloudExtractorBase)` — ARM="openai_o4_mini_high", reasoning_effort=high, json_object format. 3-attempt retry with exponential backoff
+- `OpenAIExtractor(CloudExtractorBase)` — the arm is the spec-declared name (`arm_name`; the `ARM` class constant was retired at C20), reasoning_effort=high, json_object format. 3-attempt retry with exponential backoff
 
 ### `anthropic_extractor.py`
 **Purpose:** Anthropic Sonnet 4.6 extraction arm.
-- `AnthropicExtractor(CloudExtractorBase)` — ARM="anthropic_sonnet_4_6", extended thinking (budget=10K), max_tokens=16K. Markdown fence stripping; the parser's spans are returned unchanged (the empty string → null step was removed, U32, R839(b))
+- `AnthropicExtractor(CloudExtractorBase)` — the arm is the spec-declared name (`arm_name`; the `ARM` class constant was retired at C20), extended thinking (budget=10K), max_tokens=16K. Markdown fence stripping; the parser's spans are returned unchanged (the empty string → null step was removed, U32, R839(b))
 
 ### `schema.py`
 **Purpose:** Cloud extraction table DDL.
@@ -376,12 +379,12 @@ Deleted. It read `extractions.reasoning_trace` and `evidence_spans.audit_status`
 - `effective_ceiling(model, options)` — `min(n_ctx_train, options.num_ctx)` when `num_ctx` is set, otherwise `min(n_ctx_train, service OLLAMA_CONTEXT_LENGTH, SERVER_DEFAULT_CTX)`
 - `n_ctx_train(model)` — trained context via `_client.show`, cached per model per server; `server_context_length()` reads the local systemd unit files
 - `InputOverflow` / `InputTruncated` / `InputDropped` / `CeilingUnavailable` — `InputFitError` subclasses; not retried, fields on the exception. Tested in `tests/test_ollama_input_fit.py`
-- `get_model_digest(model_name)` — Exact model hash via `ollama.show()`
+- `fetch_model_digest(...)` (`ollama_client.py`) — the model's digest from `/api/tags` through the engine client (U18); `get_model_digest` is retired (C15)
 
 ### `ollama_preflight.py`
 **Purpose:** Pre-flight health check.
 - `preflight_check(models, timeout, *, spec)` — Load test + VRAM budget (100 GB limit); the probe's options and `keep_alive` resolve from the spec's `preflight` and `ollama` blocks
-- `check_ollama_env()` — Validates required systemd env vars (OLLAMA_FLASH_ATTENTION, OLLAMA_MAX_LOADED_MODELS)
+- `check_ollama_env()` — Validates the service's environment: `_CORRECTNESS_ENV`'s three variables (OLLAMA_FLASH_ATTENTION, OLLAMA_MAX_LOADED_MODELS, OLLAMA_KV_CACHE_TYPE) must match; `_PERFORMANCE_ENV`'s OLLAMA_NUM_PARALLEL is warned on
 - `require_preflight(models, runner_name, timeout, *, spec)` — Orchestrator: env check → model check → abort on failure; every engine caller passes the spec (U24)
 
 ### `progress.py`
diff --git a/docs/architecture/pipeline.md b/docs/architecture/pipeline.md
index 7b6aad0..10e45db 100644
--- a/docs/architecture/pipeline.md
+++ b/docs/architecture/pipeline.md
@@ -38,7 +38,7 @@ python scripts/run_pipeline.py --spec review_specs/surgical_autonomy.yaml --name
 **Flow:**
 1. **Primary dual-pass** (`run_screening()`):
    - Pass 1: `screen_paper(pass_number=1, role="primary")` with spec.screening_models.primary (default qwen3:8b), simplified exclusion criteria (high recall)
-   - Pass 2: `screen_paper(pass_number=2, role="primary")` with same primary model, full exclusion criteria
+   - Pass 2: `screen_paper(pass_number=2, role="primary")` with the same primary model and the same simplified exclusion criteria; the two passes send byte-identical requests (INT-g12-5)
    - Resolution: both include → ABSTRACT_SCREENED_IN; both exclude → ABSTRACT_SCREENED_OUT; disagreement → ABSTRACT_SCREEN_FLAGGED
 2. **Verification** (`run_verification()`):
    - Single pass on ABSTRACT_SCREENED_IN papers with spec.screening_models.verification (gemma3:27b)
@@ -139,7 +139,7 @@ python -m engine.acquisition.pdf_quality_import --review surgical_autonomy --inp
 4. If digital → Docling (`DocumentConverter().convert().export_to_markdown()`)
 5. If Docling fails or result is sparse (<100 chars) → PyMuPDF fallback (`page.get_text("text")` with `<!-- Page N -->` separators)
 6. If PyMuPDF result is sparse → qwen2.5vl:7b vision
-7. If all three tiers return empty text → raises `ValueError` (no file written, no DB row created)
+7. If all three tiers return empty text → raises `ParseFailed(parse_cascade_empty)` (the attempts are recorded; no file written, no asset row created)
 8. Atomic write: temp file → DB commit → rename to `{paper_id}_v{version}.md`
 
 **DB transitions:** PDF_ACQUIRED → PARSED
@@ -224,7 +224,7 @@ python -m engine.agents.ft_screener ... --verify-only
 
 **DB transitions:** FT_ELIGIBLE → {EXTRACTED, EXTRACT_FAILED}; PARSED → {EXTRACTED, EXTRACT_FAILED} (skip path)
 
-**Model digest tracking:** Captures extractor + auditor model digests via `get_model_digest()` at run start. Stored per extraction for reproducibility
+**Model digest tracking:** Each local stage's model digest is read via `fetch_model_digest()` (`/api/tags`, U18) when the run manifest is opened, and recorded per stage in `run_stage_configs`
 
 **Post-extraction:** Distribution monitor ran at the end of the local extraction path only through `run5_extract_and_audit.py`, **retired 2026-09-25** (9b cut-over); the local path currently runs no collapse check (plan row B9)
 
@@ -264,25 +264,22 @@ PYTHONPATH=. python scripts/run_cloud_extraction.py --dry-run
 
 ## 10. AUDIT
 
-**Module:** `engine/agents/auditor.py`
+**Modules:** `engine/agents/audit_events.py` (`audit_run()`, the audit stage, over the event store) and `engine/agents/auditor.py` (`semantic_verify()` and the populated-field predicate). `papers.status` is not read
 
 **Flow:**
-1. **Model resolution:** explicit `--model` param > `spec.auditor_model` > `DEFAULT_AUDITOR_MODEL` ("gemma3:27b")
-2. **Candidate selection:** Papers at EXTRACTED with pending evidence spans
-3. **Per-span audit** (`audit_span()`):
-   - Absence values (`NOT_FOUND`, `NR`, etc.) → auto-verified
-   - Invalid snippet (INVALID_SNIPPET_RE match) → `invalid_snippet`
-   - Empty snippet on non-absence value → `flagged`
-   - Tier 4 fields → semantic-only (skip grep)
-   - `grep_verify()`: normalized substring match or sliding-window fuzzy match (SequenceMatcher > 0.85)
-   - `semantic_verify()`: LLM check via gemma3:27b of the value against the extractor's snippet; the paper text is not sent — categorical fields ask "Does the snippet support this classification?", text fields ask "Does value match snippet?"
-   - Outcomes: `verified` (grep+semantic pass), `contested` (grep fail + semantic pass), `flagged` (semantic fail), `invalid_snippet`
-4. **Status transition:** When no pending spans remain for a paper → AI_AUDIT_COMPLETE
-5. **LOW_YIELD detection** (`check_low_yield()`): Post-audit, papers with fewer than `spec.low_yield_threshold` (default 4) populated fields flagged (`extractions.low_yield = 1`)
-
-**DB transitions:** EXTRACTED → AI_AUDIT_COMPLETE
-
-**Updates:** `evidence_spans`: audit_status, auditor_model, audit_rationale, audited_at
+1. **Model resolution:** `stage_config("audit", spec)`: `spec.auditor_model` if set, else the spec model's `audit.model` (declared default "gemma3:27b")
+2. **Candidate selection:** corpus papers (eligibility axis `eligible`) whose processing state is `extracted` or `audited_ai` (`AUDIT_ADMITTED_STATES`) and which hold a live `asserted` claim of the run's arm with no `citation_located` event. A paper at `extracted` with nothing left to locate is audited vacuously; a paper with claims to locate in any other state is skipped and logged
+3. **Per-claim audit:**
+   - The text is the parsed-text version the paper's claims were extracted from, checked by hash. A refused text skips the paper, and nothing is written for it
+   - `locate()` (`engine/core/locator.py`): normalized substring match, else the best word window's SequenceMatcher ratio above 0.85. Every tier and every absence sentinel is located the same way
+   - `semantic_verify()`: only for a claim that was not located and whose value is populated. LLM check of the value against the extractor's snippet; the paper text is not sent — categorical fields ask "Does the snippet support this classification?", text fields ask "Does value match snippet?"
+   - Verdicts: `verified` or `flagged`. A populated value with no snippet is `flagged` with no model call; an unparseable model response is `flagged`
+4. **Writes:** one savepoint and one commit per paper, after its model calls: the `citation_located` events, the `audit_verdicts` rows and the `audited` paper event
+5. **LOW_YIELD detection** (`audit_events.low_yield()`): papers with fewer than `spec.low_yield_threshold` (default 4) populated fields, computed on read and reported, never stored
+
+**Events written:** one `citation_located` field event per claim, and one `audited` paper event moving the processing axis to `audited_ai`. `papers.status` is not moved (EXTRACTED and AI_AUDIT_COMPLETE are retired, R160b)
+
+**Verdicts:** one `audit_verdicts` row per verdict: verdict, rationale, auditor_model, auditor_digest. Nothing is written to `evidence_spans`
 
 **Text normalization:** Whitespace collapse, glued punctuation fixing (Table.I → Table I), smart quote straightening (NFKC)
 
@@ -404,7 +401,7 @@ These cross-cutting patterns are enforced throughout the codebase.
 ### No Silent Data Loss
 
 - **Zero-span rejection:** Both local (`engine/agents/extractor.py`) and cloud (`engine/cloud/base.py`) extractors raise `ValueError` if an extraction produces 0 evidence spans. Empty extractions are never stored
-- **Empty parsed text guard:** `parse_pdf()` raises `ValueError` if all three parser tiers return empty text — no file written, no DB row created
+- **Empty parsed text guard:** `parse_pdf()` raises `ParseFailed(parse_cascade_empty)` if all three parser tiers return empty text — the attempts are recorded, no file is written and no asset row is created
 - **Missing parsed text → FT_FLAGGED:** Papers without parsed text at FT screening time are marked FT_FLAGGED with reason_code `no_parsed_text`, not silently skipped
 - **`load_arm()` raises on an unknown arm and on DB error:** `engine/analysis/concordance.py` raises `UnknownArm` for a name that is not in the review's registry — before Phase 2a it returned `{}`, so a typo read as "this arm has no data" (A12) — and still propagates `sqlite3.OperationalError` on a missing or corrupted database instead of returning an empty dict
 - **FT adjudication read failures logged:** If parsed text cannot be loaded for FT adjudication export, the paper is included with `[text unavailable]` marker rather than silently skipped
diff --git a/docs/architecture/state-machine.md b/docs/architecture/state-machine.md
index 651fe3c..eea650e 100644
--- a/docs/architecture/state-machine.md
+++ b/docs/architecture/state-machine.md
@@ -89,18 +89,15 @@ into or out of them with `RetiredTransition`. Their successor is the event store
 Defined in `evidence_spans.audit_status` CHECK constraint:
 
 ```
-pending → verified        grep pass + semantic pass (or absence value auto-verify)
-pending → contested       grep fail + semantic pass (snippet likely paraphrased)
-pending → flagged         semantic fail (value not supported by source)
-pending → invalid_snippet ellipsis bridging detected (INVALID_SNIPPET_RE match)
+pending → verified        snippet located + semantic pass (a non-value token is verified with no check)
+pending → contested       snippet not located + semantic pass (likely paraphrased)
+pending → flagged         semantic fail (value not supported by the snippet), or a value with no snippet
+pending → invalid_snippet ellipsis bridging: an INVALID_SNIPPET_RE match that the located text lacks (a match alone is not sufficient since 7074305)
 ```
 
-**Tier-aware routing** (`engine/agents/auditor.py`):
-- Tiers 1–3: grep verify first, then semantic verify
-- Tier 4 (judgment fields): semantic-only (skip grep, set `SEMANTIC_ONLY_TIERS = {4}`)
+These four are the outcomes of the legacy `audit_span()` (`engine/agents/auditor.py`), which no engine code calls. The audit stage, `audit_run()` in `engine/agents/audit_events.py`, writes `citation_located` events and `verified` / `flagged` rows in `audit_verdicts`, never `evidence_spans` (`pipeline.md` §10).
 
-**Absence values** auto-verify without grep or semantic check:
-`{"NOT_FOUND", "Not discussed", "NR", "No comparison reported", "Not assessable"}`
+**No tier routing and no absence list:** every tier and every absence sentinel is located the same way (R17, R124). The tier-4 semantic-only pass and the auto-verified absence values are retired.
 
 ## Administrative Overrides
 
diff --git a/docs/architecture/workflow.md b/docs/architecture/workflow.md
index 2f84eac..fb8406f 100644
--- a/docs/architecture/workflow.md
+++ b/docs/architecture/workflow.md
@@ -17,7 +17,7 @@ Defined in `engine/adjudication/workflow.py`.
 | 7 | `FULL_TEXT_SCREENING_COMPLETE` | `ft_screener.run_ft_verification()` auto-completes | Auto |
 | 8 | `FULL_TEXT_ADJUDICATION_COMPLETE` | `import_ft_adjudication_decisions()` resolves all FT_FLAGGED | Auto |
 | 9 | `EXTRACTION_COMPLETE` | `run_pipeline.py` auto-completes after extraction stage | Auto |
-| 10 | `AI_AUDIT_COMPLETE_STAGE` | `run_pipeline.py` auto-completes after audit stage | Auto |
+| 10 | `AI_AUDIT_COMPLETE_STAGE` | `run_pipeline.py` auto-completes after the audit stage when no paper is still `extracted` | Auto |
 | 11 | `AUDIT_QUEUE_EXPORTED` | Manual `advance_stage` until the session-12 importer | Manual |
 | 12 | `AUDIT_REVIEW_COMPLETE` | Manual `advance_stage` until the session-12 importer | Manual |
 
````

## HK-WITHMODEL

Row text:

| HK-WITHMODEL | `with_model`'s docstring (12e_C54-A F6) | 3 | P7 | the 12e closure's "Next" |

Diff of its commit:

````diff
diff --git a/engine/core/effective_config.py b/engine/core/effective_config.py
index 2556237..04b2857 100644
--- a/engine/core/effective_config.py
+++ b/engine/core/effective_config.py
@@ -139,7 +139,10 @@ class EffectiveConfig:
         return out
 
     def with_model(self, model: str, *, source: str = "caller") -> "EffectiveConfig":
-        """A caller-named model (the preflight target, a `model=` override)."""
+        """A caller-named model: a `model=` override (the auditor, the vision parser, the PDF quality check).
+
+        Preflight does not use this; it resolves through `stage_config(model=)`.
+        """
         return _replace(self, model=model, sources={**self.sources, "model": source})
 
     def with_options(self, extra: Mapping[str, Any] | None) -> "EffectiveConfig":
````

## INT-g12-3

Row text:

| INT-g12-3 | Every one of the 177 `asserted` events carries `state_at_write` "asserted without locatable evidence" in its payload, including claims located a moment later. Not read further | 1 (conservative, until the 12h read RD-3 shows no reader of `state_at_write`) | P1 (pending RD-3) | R563 (RD-3) | `12g_RA-B.md` *Note 2026-10-09 (12h rulings, R566):* RD-3 read (`12h_RD-3.md`): no engine, export, methods or judge reader of `state_at_write`. Class 3, P7, option (a): two docstring sentences (`write_field_event` and `effective.py`'s module docstring); no payload change. |

| INT-g12-3 | P1 (pending RD-3) — R563 (RD-3) *Note 2026-10-09 (R566):* P7. |

Diff of its commit:

````diff
diff --git a/engine/core/effective.py b/engine/core/effective.py
index 45ac432..24f27ae 100644
--- a/engine/core/effective.py
+++ b/engine/core/effective.py
@@ -18,7 +18,9 @@ a disagreement about a numbered row, not about an opinion.
 *this* function rather than reimplementing it — one predicate, two programs,
 shared by import and never copied. The writer records its own verdict in
 `payload_json.state_at_write` as telemetry a test asserts the derivation
-against; the reader does not consult it.
+against; the reader does not consult it. It is the state at the write, before
+any locate event, so every `asserted` claim carries "asserted without locatable
+evidence", including one located a moment later (INT-g12-3).
 
 **Two rows are not returnable here, by design.** Row 16 (arms compared, never
 merged) is a property of the caller: `effective_value` is per-arm by
diff --git a/engine/core/events.py b/engine/core/events.py
index 6bbad76..19b3d32 100644
--- a/engine/core/events.py
+++ b/engine/core/events.py
@@ -329,6 +329,10 @@ def write_field_event(conn, *, event_type, paper_id, field_name, arm,
     """Append one `field_events` row and its against-set, or refuse.
 
     `run_id` is required (R68). `run_marker` is accepted only from a migration.
+
+    `payload.state_at_write` is the state at the write, before any locate event: an
+    `asserted` claim carries "asserted without locatable evidence" even when it is
+    located a moment later. No reader uses it (RD-3; INT-g12-3).
     """
     run_id, run_marker = _run_link(conn, run_id, run_marker,
                                    migration=_called_from_migration(2))
````

## INT-g12-5

Row text:

| INT-g12-5 | **The two abstract passes send byte-identical requests.** All 42 pass-1 / pass-2 pairs have the same `run_calls.request_hash`, at temperature 0 with no seed. The decisions agreed on 42 of 42; the response text was identical on 16 of 42 pairs. | 1 (conservative, until the 12h read RD-6) | — (pending RD-6) | R565 (RD-6) | `12g_RB-B.md` *Note 2026-10-09 (12h rulings, R570):* RD-6 read (`12h_RD-6.md`): long-standing design, from git; session 7 collapsed nothing. Class 3, P7, the mechanism recorded as a design fact. The methods-section "dual-pass" wording folds into B-F07 / E-METHODS / C36 (P3). Keeping, changing or dropping pass 2 is decided at S4. *Note 2026-10-19 (12r-CLOSE, R670(f)):* 12r-U13-PROBE resent one fixed Pass-1 request three times per paper at temperature 0 with no seed: calls 2 and 3 returned byte-identical text and call 1 differed, in both papers (`12r_U13_PROBE.md` §2, F2); the probe's first call followed a model swap, a server state unlike the run's, recorded as a limit in its §4. *Note 2026-10-23 (12v-U38A item 0, R698(e)):* at temperature 0 with no seed the response is fixed by the request and the server's preceding calls; the first send after a load differs from the settled response and the settled response does not move. `12v_U37R2.md` F5: "At temperature 0 the server returns the same response for the same request and call history: each request's first send reproduced Part A byte for byte (10 of 10), and sends 2–5 settled on one second response, so k = 5 yields at most two distinct outcomes per case and arm." This is the complete statement of what 12r's probe saw in part (R670(f)'s note). |

| INT-g12-5 | pending RD-6 — R565 (RD-6) *Note 2026-10-09 (R570):* P7; the methods wording P3, with B-F07. |

Diff of its commit:

````diff
diff --git a/engine/agents/screener.py b/engine/agents/screener.py
index ec8866d..f568bea 100644
--- a/engine/agents/screener.py
+++ b/engine/agents/screener.py
@@ -159,6 +159,11 @@ def _save_checkpoint(path: Path, screened_ids: set[int]) -> None:
 def run_screening(db: ReviewDatabase, spec: ReviewSpec) -> dict:
     """Run dual-pass primary screening on all INGESTED papers.
 
+    The two passes send byte-identical requests (one model, one prompt, temperature
+    0, no seed), so pass 2 can differ from pass 1 only through the server's call
+    history. A long-standing design fact (RD-6, INT-g12-5); keeping, changing or
+    dropping pass 2 is decided at S4.
+
     Supports checkpoint/resume — if interrupted, re-running will skip
     papers that were already screened and committed to the database.
 
````

## INT-i12-40

Row text:

| INT-i12-40 | The priming message is nested inside the legacy wrapper rather than replacing the trace message. | 3 | P7 — "Row 59 is wording-only (docstring)" (R589) | R587; R589 | `12i_review_w1.md` row 59 (L02-C11; prompts.build_pass2_priming_message docstring; evidence level: code order); `12i_review_w1/readers/L02.md` *Note 2026-10-11 (12l-R612, R612(q)):* handoff obligation, with no change of class or package — R612(q): "U01's and U04's handoffs first read A-5, INT-i12-39 and INT-i12-40. Any part of them that changes text inside the pin rides in that unit (R543 form)." |

| INT-i12-40 | P7 — R587; R589 |

Diff of its commit:

````diff
diff --git a/engine/elicitation/prompts.py b/engine/elicitation/prompts.py
index dad21f7..8923d2e 100644
--- a/engine/elicitation/prompts.py
+++ b/engine/elicitation/prompts.py
@@ -276,7 +276,9 @@ Never return a value of any other kind without at least one citation.
 
 
 def build_pass2_priming_message(priming: str) -> str:
-    """The Pass-2 user message that replaces the free-form reasoning trace.
+    """The Pass-2 priming text. It is nested inside the legacy Pass-2 wrapper, in the
+    place the free-form reasoning trace takes there; it does not replace the trace
+    message (the nesting is pinned by test).
 
     Pass 2 still receives the full paper text as its first user message
     (ELICIT-DESIGN-01 C6-Q4: this task changes elicitation, not context
````

## INT-i12-78

Row text:

| INT-i12-78 | `extraction_events.py` module docstring — "Until then nothing in the run path calls this module." `extractor.extract_paper`, `record_failure`, `record_selection_refusals` and `pipeline.extract_paper_elicited` all call it. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 2 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

| INT-i12-78 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/core/extraction_events.py b/engine/core/extraction_events.py
index 1d6d1b1..d865076 100644
--- a/engine/core/extraction_events.py
+++ b/engine/core/extraction_events.py
@@ -1,8 +1,10 @@
 """An extraction attempt's outcome as events (WRITE-PATH-01 9b-2c; S5a, S5b).
 
-Built and tested here; the extractor is wired to it at the flip, after 2(d), so
-that R111 (no dual write) and R112 (readers before writers) both hold. Until
-then nothing in the run path calls this module.
+The run path calls it: `extractor.extract_paper`, `record_failure` and
+`record_selection_refusals`, `pipeline.extract_paper_elicited`, and the cloud
+arms' `CloudExtractorBase.store_result` (U40). The extractor was wired in at the
+flip, after 2(d), so that R111 (no dual write) and R112 (readers before writers)
+both hold.
 
 **Two outcomes, one per paper.**
 
````

## INT-i12-79

Row text:

| INT-i12-79 | `selection.py` module docstring — "This is the only caller of `reuse_key` in the engine." `extraction_events._identity` calls it too. `reuse_key.py` — "Consumer: session 9. Nothing calls this in session 8". | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 3 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

| INT-i12-79 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/core/reuse_key.py b/engine/core/reuse_key.py
index 0091c00..8b912f6 100644
--- a/engine/core/reuse_key.py
+++ b/engine/core/reuse_key.py
@@ -23,7 +23,8 @@ and the run refuses at open.
 `canonical_json` is the one serialisation every manifest hash is taken over
 (`engine.core.effective_config`); the key is not a second one.
 
-**Consumer: session 9.** Nothing calls this in session 8 (R92). The extractor's
+**Consumers:** `selection` and `extraction_events._identity` (first wired in
+session 9; R92). The extractor's
 cut-over to the event writer uses it at selection — "skip if this arm already
 asserted this paper under this text, else extract and supersede by event".
 It is pure: no I/O, no database, no clock.
diff --git a/engine/core/selection.py b/engine/core/selection.py
index c8f497b..0f1fd74 100644
--- a/engine/core/selection.py
+++ b/engine/core/selection.py
@@ -28,8 +28,8 @@ extractor, `PARSED` at `run_pipeline`'s gate — and skip a paper that held an
   match and never blocks — the row is the authority, not the payload copy it
   is derived from.
 
-This is the only caller of `reuse_key` in the engine. It opens no connection
-of its own, and two calls on the same database return equal results.
+This module and `extraction_events._identity` are the two callers of `reuse_key`
+in the engine. This module opens no connection of its own, and two calls on the same database return equal results.
 
 The payload keys (`PAYLOAD_REUSE_KEY` et al.) are still written by the writer
 (R217) — provenance, and the input the writer checks new events against —
````

## INT-i12-80

Row text:

| INT-i12-80 | `paper_state.py` comment above `REASON_PARSE_FILE_UNREADABLE` — the run faults "`outcome_for_exception` propagates rather than maps … and now `FileExistsError`". The tuple in `outcome_for_exception` is `(CodebookContractError, ExhaustedWithoutRecord, EventRefused, RunAborted, UndeclaredCall)`; a `FileExistsError` reaching it returns `fail(PS.REASON_UNCLASSIFIED_ERROR)`. (The R99 guard is raised on the parse path, which does not go through this function, so no behaviour is wrong today.) | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 4 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

| INT-i12-80 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/core/paper_state.py b/engine/core/paper_state.py
index 7178c38..24d3903 100644
--- a/engine/core/paper_state.py
+++ b/engine/core/paper_state.py
@@ -200,10 +200,11 @@ EXTRACTION_REASON_CODES: frozenset[str] = frozenset(EXTRACTION_REASONS)
 #
 # `parse_version_conflict` is DELIBERATELY not a code here (R231): the R99
 # version-file guard is an engine integrity fault, not a paper outcome — it
-# joins the run faults `outcome_for_exception` propagates rather than maps
-# (`engine/core/extraction_events.py`): `CodebookContractError`,
-# `ExhaustedWithoutRecord`, `EventRefused`, `RunAborted`, and now
-# `FileExistsError` (the R99 guard, `engine/parsers/pdf_parser.py`).
+# is a `FileExistsError` raised on the parse path (`engine/parsers/pdf_parser.py`),
+# where `parse_all_pdfs` lets it propagate. It does not pass through
+# `outcome_for_exception` (`engine/core/extraction_events.py`), which re-raises
+# the run faults of `run_fault_classes()` and maps everything else: a
+# `FileExistsError` reaching it would map to `REASON_UNCLASSIFIED_ERROR`.
 
 #: The parser cascade ran out of usable tiers. `engine.parsers.pdf_parser`'s
 #: `ParseFailed` carries one of these; each names the branch it was raised at
````

## INT-i12-81

Row text:

| INT-i12-81 | `events.py :: _refuse_claim_on_arm` — `return  # the FK refuses an unknown arm, naming it`. SQLite's message is `FOREIGN KEY constraint failed` and names nothing; the error is `sqlite3.IntegrityError`, not an `EventRefused`, and only on a connection with the pragma on (12f A2). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 5 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

| INT-i12-81 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/core/events.py b/engine/core/events.py
index 19b3d32..99f5657 100644
--- a/engine/core/events.py
+++ b/engine/core/events.py
@@ -253,7 +253,11 @@ def _refuse_claim_on_arm(conn, arm: str, run_id) -> None:
         "SELECT arm_kind, configuration_marker, retired_at FROM arms WHERE arm_name = ?",
         (arm,)).fetchone()
     if row is None:
-        return  # the FK refuses an unknown arm, naming it
+        # An unknown arm is refused later, at the INSERT, by the foreign key to
+        # `arms`: a `sqlite3.IntegrityError` ("FOREIGN KEY constraint failed"), not
+        # an `EventRefused`; it does not name the arm, and it is raised only on a
+        # connection with `foreign_keys` on (12f A2).
+        return
     kind, marker, retired = row
     if marker == PRE_MANIFEST:
         raise ClaimOnPreManifestArm(
````

## INT-i12-82

Row text:

| INT-i12-82 | `extraction_telemetry.py :: record_call` docstring — "`outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted', 'contract_retry', 'contract_exhausted', 'error'". Emitted and not listed: `unparseable_retry` / `unparseable_exhausted` (extractor) and `input_exceeds_context` (`TELEMETRY_OUTCOME_INPUT_EXCEEDS_CONTEXT`). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/L01.md`, L01-C6 item 6 (Wave 1 row 55 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and dead code." — which is also the parent row's (R597(b)) |

| INT-i12-82 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/core/extraction_telemetry.py b/engine/core/extraction_telemetry.py
index 4cc5cf0..cf398c7 100644
--- a/engine/core/extraction_telemetry.py
+++ b/engine/core/extraction_telemetry.py
@@ -72,7 +72,9 @@ def record_call(
     """Append one telemetry record. Never raises — telemetry must not break a run.
 
     `outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted',
-    'incomplete_ceiling', 'contract_retry', 'contract_exhausted', 'error'.
+    'incomplete_ceiling', 'contract_retry', 'contract_exhausted',
+    'unparseable_retry', 'unparseable_exhausted', 'below_floor',
+    'input_exceeds_context', 'error'.
     'incomplete_ceiling' (U33, R843(b)(4)) is a cloud attempt that was incomplete with
     attempts left and was not re-asked, because the run's paid cost had passed its
     `--max-cost` ceiling; it stands where 'incomplete_retry' would. The 'contract_*' pair covers
````

## INT-i12-85

Row text:

| INT-i12-85 | `extract_paper` docstring: "`parsed_text_ref` … is accepted now so the call shape does not change when the event writer that stamps it on every claim lands (slice 2(c)); nothing reads it yet." It is read: passed to `legacy_record(parsed_text=parsed_text_ref)` and `extract_paper_elicited`, and a claim without it is refused. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (b) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

| INT-i12-85 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/agents/extractor.py b/engine/agents/extractor.py
index ccb333a..7baa0df 100644
--- a/engine/agents/extractor.py
+++ b/engine/agents/extractor.py
@@ -583,8 +583,9 @@ def extract_paper(
     unset it is `unit_map_dir_for(run_id)`.
 
     `parsed_text_ref` is the text identity selection resolved (9b-2a). It is
-    accepted now so the call shape does not change when the event writer that
-    stamps it on every claim lands (slice 2(c)); nothing reads it yet.
+    passed to `legacy_record(parsed_text=...)` and to `extract_paper_elicited`,
+    which carry it on the extraction record. The event write stamps it on every
+    claim and refuses a claim without it (`ClaimWithoutInputIdentity`).
 
     Dispatches to the elicited pipeline when the ReviewSpec asks for it
     (`extraction_models.elicitation`). The flag defaults OFF so that upgrading
````

## INT-i12-86

Row text:

| INT-i12-86 | Section comment "`_ollama_chat_with_retry` is kept as a thin pass-through for internal callers." No such function exists (grep: this comment only). | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (c) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

| INT-i12-86 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/agents/extractor.py b/engine/agents/extractor.py
index 7baa0df..8acf233 100644
--- a/engine/agents/extractor.py
+++ b/engine/agents/extractor.py
@@ -188,7 +188,6 @@ You MUST emit exactly one entry per field listed above ({total_fields} fields to
 
 # ── Ollama Retry Wrapper ─────────────────────────────────────────────
 # Retry and timeout logic now lives in engine.utils.ollama_client.ollama_chat.
-# _ollama_chat_with_retry is kept as a thin pass-through for internal callers.
 
 
 # ── Pass 1: Reasoning ────────────────────────────────────────────────
````

## INT-i12-88

Row text:

| INT-i12-88 | `build_extraction_prompt` Args: "spec: ReviewSpec (used for field ordering and schema hash)" — `spec` supplies only `review_id`, and only when no path is given. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (f) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

| INT-i12-88 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/agents/extractor.py b/engine/agents/extractor.py
index 8acf233..0f5e743 100644
--- a/engine/agents/extractor.py
+++ b/engine/agents/extractor.py
@@ -137,7 +137,8 @@ def build_extraction_prompt(
 
     Args:
         paper_text: Parsed markdown of the paper.
-        spec: ReviewSpec (used for field ordering and schema hash).
+        spec: ReviewSpec (supplies `review_id` only, and only when no
+            codebook_path is given).
         codebook_path: Optional override. Defaults to the review's own
             codebook; an override must declare the same review.
     """
````

## INT-i12-89

Row text:

| INT-i12-89 | `_extract_selected`: "a run under a data_root override must compare against its own review" above `schema_hash = load_codebook_beside(db.db_path).semantic_hash` — the hash is logged, compared with nothing. | 3 | P7 | R598(a); R597(b) | `12i_review_w1/readers/W1-F1.md`, W1-F1-C7 item (g) (Wave 1 row 83 of `12i_review_w1.md`, "rest new"); the reader file states one class and package for the batch and none per item — "3 / P7 — wording and telemetry; (a) travels with A-11's text corrections in P1." — which is also the parent row's (R597(b)) |

| INT-i12-89 | P7 — R598 |

Diff of its commit:

````diff
diff --git a/engine/agents/extractor.py b/engine/agents/extractor.py
index 0f5e743..437a78d 100644
--- a/engine/agents/extractor.py
+++ b/engine/agents/extractor.py
@@ -1139,8 +1139,8 @@ def _extract_selected(db: ReviewDatabase, spec: ReviewSpec, selection: Selection
     """The per-paper loop over a selection, inside the run's active_run."""
     papers = selection.to_extract
     total = len(papers)
-    # The codebook beside THIS database — a run under a data_root
-    # override must compare against its own review (MIGRATE R1).
+    # The codebook beside THIS database (MIGRATE R1); its hash is logged
+    # below and compared with nothing.
     schema_hash = load_codebook_beside(db.db_path).semantic_hash
     logger.info("Starting extraction on %d papers (schema hash: %s)", total, schema_hash[:12])
 
````

## INT-l12-5

Row text:

| INT-l12-5 | engine/elicitation/pipeline.py::extract_paper_elicited — the comment '`run_pass1` attached it to the exception (:145)' cites a stale line number (wording, class 3). | 3 | P7 | R612(p) | `12l_P1A.md` §5 N12 (seen at INT-i12-5; the finding cell quoted whole) |

| INT-l12-5 | P7 — R612(p) |

Diff of its commit:

````diff
diff --git a/engine/elicitation/pipeline.py b/engine/elicitation/pipeline.py
index bf72e83..8c309b8 100644
--- a/engine/elicitation/pipeline.py
+++ b/engine/elicitation/pipeline.py
@@ -482,7 +482,7 @@ def extract_paper_elicited(
     except DuplicateFieldError as exc:
         # R118: a field answered twice in Pass 1. Nothing else is built yet.
         # R224a: the one call that ran is the only thing that can name its
-        # own hash — `run_pass1` attached it to the exception (:145).
+        # own hash — `run_pass1` attached it to the exception (`exc.request_hash`).
         exc.arm = model_name
         ctx_hash = getattr(exc, "request_hash", None)
         exc.record = _record({}, duplicated=exc.duplicated,
````

## INT-l12-21

Row text:

| INT-l12-21 | `UncitedValueError` now also carries offenders that are not uncited values. Its message lists the codes, so nothing is hidden; the class name and its first line ("a value with no evidence behind it") are narrower than what it carries. | 3 | P7 | R620(d) | `12l_U07.md` "R509 findings", F4 (`engine/core/citation_guard.py::UncitedValueError`, `BLANK_VALUE`, `NON_VALUE_TOKEN_AS_VALUE`). R620(d): "F4 (UncitedValueError's name and first line are narrower than the offenders it carries): new row, Class 3, P7." |

| INT-l12-21 | P7 — R620(d) |

Diff of its commit:

````diff
diff --git a/engine/core/citation_guard.py b/engine/core/citation_guard.py
index 05c055c..00eabee 100644
--- a/engine/core/citation_guard.py
+++ b/engine/core/citation_guard.py
@@ -84,7 +84,13 @@ NON_VALUE_TOKEN_AS_VALUE = "NON_VALUE_TOKEN_AS_VALUE"
 
 
 class UncitedValueError(RuntimeError):
-    """An extraction carries a value with no evidence behind it.
+    """An extraction carries a field the write boundary refuses.
+
+    The class name is narrower than what it carries. An offender is a value with no
+    evidence behind it, a blank value that has evidence, the escape or
+    contract-unmet token carrying evidence (strict mode), or either token used as
+    a value (legacy mode). Each offender's code is in `offenders`; the message
+    shows the first eight.
 
     Raised BEFORE any INSERT, exactly like `IncompleteExtractionError`, and
     retried under the same bounded budget. If the budget is exhausted, the
````

## The inventory commit (--stat)

```
ac4de22 docs(inventory): 12at-WB1 — entry-point inventory regenerated after the wording package

 docs/inventory/entry_points.json | 26 +++++++++++++-------------
 docs/inventory/entry_points.md   |  6 +++---
 2 files changed, 16 insertions(+), 16 deletions(-)
```

## A-5 (no commit; is it already true?)

Row text:

| A-5 | Three engine imports of `analysis.provenance.segment.sentences` (`elicitation/units.py`, `elicitation/contracts.py`, `parsers/parse_quality.py` — the last on the unconditional parse path). The elicited path does **not** use `analysis/eval/elicit01/units.py`; it has its own port. Documented in the module docstrings. → None; a layering decision. | 3 | P7 | R530 | `12f_triage_rows.md` *Note 2026-10-11 (12l-R612, R612(q)):* handoff obligation, with no change of class or package — R612(q): "U01's and U04's handoffs first read A-5, INT-i12-39 and INT-i12-40. Any part of them that changes text inside the pin rides in that unit (R543 form)." |

| A-5 | P7 — R530 |

Files it names:

- `engine/elicitation/units.py`
- `engine/elicitation/contracts.py`
- `engine/parsers/parse_quality.py`
- `analysis/provenance/segment.py`

## A-9 (no commit; is it already true?)

Row text:

| A-9 | Hyphenation / soft-hyphen / ligature misses — **n/a — measured in 12g**. | — (measured in 12g; the 12f table gives it no class) | P1 (locator-2, from 12g's measurements) | R534 | `12f_triage_rows.md` *Note 2026-10-08 (12g close, R563):* 0 on Rehearsal A's sample (`12g_RA-B.md` §7). Decided after the 12h read RD-2. *Note 2026-10-09 (12h rulings, R572):* RD-2 read (`12h_RD-2.md`): of 3,562 Run 6 legacy spans, de-hyphenation, ligature folding and soft-hyphen removal recover 0 each; no parsed text contains a soft hyphen. Class 3, P7, as a recorded measurement with no code change. Reopens if a review's parsed texts carry soft hyphens or line-break hyphenation. No locator-2 before the tag. |

| A-9 | P1 (locator-2, from 12g's measurements) — R534 *Note 2026-10-09 (R572):* P7, no code change. |

Files it names:

- `docs/plan/ENGINE_REFACTOR_PLAN.md (the row itself)`
- `docs/session-reports/session-12/12h_RD-2.md`
- `docs/session-reports/session-12/12g_RA-B.md`

## I20 (no commit; is it already true?)

Row text:

| I20 | *Gate wall time, and one live-server read in the standard gate.* The gate (~640–655 s) is neither disk- nor CPU-bound: nvme `%util` averaged 60 (peak 86) with sub-6 ms awaits, CPU idle 87.6%; ~105 s is deliberate waiting in nine watchdog/restart tests (`test_ollama_client.py`, `test_restart_recovery_guard.py`) and ~27 s is `test_parse_quality.py::test_metrics_reproduce_the_phase1_sweep_row[415]`. One I14 instance: `tests/test_ollama_preflight.py::TestRequirePreflight::test_raises_on_failure` leaves `ollama.ps` unpatched, so `preflight_check` makes one `GET /api/ps` to the live server per gate run (37 µs); the fix is named — patch `engine.utils.ollama_preflight.ollama.ps` as its sibling `test_passes_silently_on_success` does | 10b-S0 §1 (iostat/vmstat at 30 s; the Ollama journal; per-test isolation) | LATENT — owner session 12 (R239) *Note 2026-10-01 (12a):* the ~640–655 s above is stale — the gate measured 760.29 s at `b05ef062f34af07f9eaf3d75efb1bedfbc13fb0b` and 760.00 s at this closeout's tree (band re-cut to 722–798 s in the session-12c expectations); the waits and the unpatched `ollama.ps` read are unchanged. *Note 2026-10-08 (12g item 0c, R541):* 12f triage — Class 3; owning package P7 (R540). *Note 2026-10-15 (12o-U12-C8, R643(c), R644(c)):* the 12o standard gates, wall seconds: 865.41 (12o-OPEN), 942.13 (U12 commit 6), 961.11 (commit 7), 890.81 (commit 8's stopped run, one failure), 866.76 (commit 8). Three files grew at each of the first three gates with no change to them or their subjects, and returned at the fourth: `tests/test_database.py` 15.34 / 16.26 / 23.84 / 15.88 / 16.15 s, `tests/test_readers_on_the_reader.py` 13.05 / 13.37 / 20.07 / 13.28 / 13.30 s, `tests/test_parse_gate.py` 12.77 / 13.48 / 18.62 / 12.62 / 12.30 s. The trend declared under R636(c) by R643(c) reversed (R644(c)). Host fact: pytest's temp root (`/tmp/pytest-of-ankitsarin`) grows by about 1.2–1.3 GB during a gate (147 MB → 1.4 GB on the stopped run, 1.4 → 2.7 GB on commit 8's) and is not emptied between gates. Snapshots: `12o_U12_C8/host_snapshot_*.txt` and `stop_run/`. *Note 2026-10-15 (12o-CLOSE, R645(c), (d)):* the band for session 12p is ±10% of the mean of 12o's four standard gates (865.41, 942.13, 961.11, 866.76; mean 908.85): **818–1000 s**. The pytest temp root was emptied at the 12o closeout (2,762,793,839 bytes removed; no pytest process running); the 12p startup verify records its size before and after the gate, and whether the growth is pytest's retention or the suite's is a read for 12p's open (no row). *Note 2026-11-09 (12ae-U24B item 0, R785(f)):* `test_raises_on_failure` now patches `engine.utils.ollama_client._client.ps` (`tests/test_ollama_preflight.py:226–227`); the instance this row names no longer reads as described; when it changed is not established; the row's other content stands (`12ae_U24A.md` §8 F3). |

| I20 | session 12 (R239) |

Files it names:

- `tests/test_ollama_preflight.py`


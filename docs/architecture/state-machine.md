# Paper State Machine

## Paper Lifecycle Statuses

Defined in `engine/core/database.py` as the `STATUSES` tuple:

```
STATUSES = (
    "INGESTED",
    "ABSTRACT_SCREENED_IN",
    "ABSTRACT_SCREENED_OUT",
    "ABSTRACT_SCREEN_FLAGGED",
    "PDF_ACQUIRED",
    "PDF_EXCLUDED",
    "PARSED",
    "FT_ELIGIBLE",
    "FT_SCREENED_OUT",
    "FT_FLAGGED",
    "EXTRACT_FAILED",
    "EXTRACTED",
    "AI_AUDIT_COMPLETE",
    "HUMAN_AUDIT_COMPLETE",
    "REJECTED",
)
```

**Total:** 15 statuses, 4 terminal.

## State Transition Map

Defined in `engine/core/database.py` as `ALLOWED_TRANSITIONS`:

```
INGESTED
├──▶ ABSTRACT_SCREENED_IN
├──▶ ABSTRACT_SCREENED_OUT          ← terminal
└──▶ ABSTRACT_SCREEN_FLAGGED

ABSTRACT_SCREENED_IN
├──▶ PDF_ACQUIRED
└──▶ ABSTRACT_SCREEN_FLAGGED

ABSTRACT_SCREEN_FLAGGED
├──▶ ABSTRACT_SCREENED_IN           ← after adjudication (INCLUDE)
└──▶ ABSTRACT_SCREENED_OUT          ← after adjudication (EXCLUDE)

PDF_ACQUIRED
├──▶ PARSED
└──▶ PDF_EXCLUDED                   ← terminal (quality check)

PDF_EXCLUDED                        ← terminal, no outgoing transitions

PARSED
├──▶ FT_ELIGIBLE
├──▶ FT_SCREENED_OUT                ← terminal
└──▶ FT_FLAGGED

FT_ELIGIBLE
└──▶ FT_FLAGGED

FT_FLAGGED
├──▶ FT_ELIGIBLE                    ← after adjudication
└──▶ FT_SCREENED_OUT                ← terminal

ABSTRACT_SCREENED_OUT               ← terminal
FT_SCREENED_OUT                     ← terminal
```

EXTRACTED, EXTRACT_FAILED, AI_AUDIT_COMPLETE, HUMAN_AUDIT_COMPLETE and REJECTED are
retired (R160b): they remain in `STATUSES`, but `update_status` refuses any transition
into or out of them with `RetiredTransition`. Their successor is the event store,
`engine.core.events.write_paper_event` on the processing axis.

## Terminal States

| Status | Meaning |
|--------|---------|
| `ABSTRACT_SCREENED_OUT` | Excluded at abstract screening (dual-model agreement or adjudication) |
| `PDF_EXCLUDED` | Excluded at PDF quality check (non-English, not manuscript, inaccessible, other) |
| `FT_SCREENED_OUT` | Excluded at full-text screening (dual-model agreement or adjudication) |
| `REJECTED` | Retired (R160b): no writer reaches it; `update_status` refuses it |

**Data retention:** All paper data is retained permanently regardless of terminal status. SCREENED_OUT is a label, not a deletion.

**Transaction safety:** `update_status()` uses `BEGIN IMMEDIATE` to acquire a write lock before reading the current status, preventing TOCTOU races in concurrent access.

## Evidence Span Audit States

Defined in `evidence_spans.audit_status` CHECK constraint:

```
pending → verified        snippet located + semantic pass (a non-value token is verified with no check)
pending → contested       snippet not located + semantic pass (likely paraphrased)
pending → flagged         semantic fail (value not supported by the snippet), or a value with no snippet
pending → invalid_snippet ellipsis bridging: an INVALID_SNIPPET_RE match that the located text lacks (a match alone is not sufficient since 7074305)
```

These four are the outcomes of the legacy `audit_span()` (`engine/agents/auditor.py`), which no engine code calls. The audit stage, `audit_run()` in `engine/agents/audit_events.py`, writes `citation_located` events and `verified` / `flagged` rows in `audit_verdicts`, never `evidence_spans` (`pipeline.md` §10).

**No tier routing and no absence list:** every tier and every absence sentinel is located the same way (R17, R124). The tier-4 semantic-only pass and the auto-verified absence values are retired.

## Administrative Overrides

### `reject_paper(paper_id, reason)`

Retired (R160b). REJECTED is a retired token; there is no paper-level rejection
writer on the event store yet.

## Database Tables

### Core Tables

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `papers` | id, pmid, doi, title, abstract, authors, journal, year, source, status, rejected_reason, ee_identifier, oa_status, pdf_url, download_status, pdf_local_path, pdf_exclusion_reason, pdf_exclusion_detail, pdf_quality_check_status, pdf_ai_language, pdf_ai_content_type, pdf_ai_confidence, pdf_content_hash | Paper metadata + lifecycle state |
| `abstract_screening_decisions` | paper_id, pass_number (1 or 2), decision, rationale, model | Dual-pass abstract screening trace |
| `abstract_verification_decisions` | paper_id, decision, rationale, model | Verifier decisions |
| `ft_screening_decisions` | paper_id, model, decision, reason_code, rationale, confidence | FT primary decisions |
| `ft_verification_decisions` | paper_id, model, decision, rationale, confidence | FT verifier decisions |
| `full_text_assets` | paper_id, pdf_path, pdf_hash, parsed_text_path, parsed_text_version, parser_used | PDF → Markdown tracking |
| `extractions` | paper_id, extraction_schema_hash, extracted_data, reasoning_trace, model, model_digest, auditor_model_digest, low_yield | Extraction results + provenance |
| `evidence_spans` | extraction_id, field_name, value, source_snippet, confidence, audit_status, auditor_model, audit_rationale | Per-field evidence with audit trail |
| `review_runs` | review_spec_hash, screening_hash, extraction_hash, status, log | Pipeline run tracking |

### Adjudication Tables (`engine/adjudication/schema.py`)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `abstract_screening_adjudication` | paper_id, adjudication_decision, adjudication_source, adjudication_reason, adjudication_category | Human abstract screening decisions |
| `ft_screening_adjudication` | paper_id, reason_code, adjudication_decision, adjudication_reason | Human FT screening decisions |
| ~~`audit_adjudication`~~ | — | *Corrected 2026-09-22:* this row used to read "span_id, paper_id, field_name, original_value, human_decision, override_value, reviewer_notes — Per-span human audit decisions". The table was **dropped by migration 018** (R32) and `ensure_adjudication_table` no longer creates it, so it is neither on the live database nor on a fresh one. Its `span_id` referenced the phantom `_evidence_spans_old`, so no INSERT could ever succeed (A11). Human audit decisions become `field_events`; the importer is session 12's |
| `workflow_state` | stage_name, status (pending/complete/bypassed), completed_at, metadata | 12-stage workflow enforcement |

### Cloud Tables (`engine/cloud/schema.py`)

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `cloud_extractions` | paper_id, arm, model_string, extracted_data, reasoning_trace, cost_usd, extraction_schema_hash | Cloud extraction results |
| `cloud_evidence_spans` | cloud_extraction_id, field_name, value, source_snippet, confidence, tier, notes | Cloud per-field evidence |

### Administrative Tables

| Table | Key Columns | Purpose |
|-------|-------------|---------|

### Analysis Tables

| Table | Key Columns | Purpose |
|-------|-------------|---------|
| `human_extractions` | paper_id (EE-NNN format), extractor_id (A/B/C/D), field_name, value, source_quote | Human extractor workbook values |

*Generated 2026-03-19 from commit e124b20*

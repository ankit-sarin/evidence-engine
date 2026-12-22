"""Two-pass extraction agent using DeepSeek-R1:32b via Ollama."""

import dataclasses
import json
import logging
import re
import subprocess
import time
from datetime import datetime, timezone
from functools import lru_cache
from pathlib import Path

import httpx
import yaml
from pydantic import ValidationError

from engine.agents.models import EvidenceSpan, ExtractionOutput, ExtractionResult
from engine.core.constants import INVALID_SNIPPET_RE
from engine.core.database import ReviewDatabase
from engine.core.codebook import (
    CODEBOOK_FILENAME, load_codebook, load_codebook_beside, load_codebook_for,
)
from engine.core.review_spec import ReviewSpec
from engine.core.completeness import (
    MAX_COMPLETENESS_ATTEMPTS,
    IncompleteExtractionError,
    check_completeness,
    drop_unexpected,
    enforce_completeness,
    expected_field_names,
)
from engine.core.citation_guard import (
    LEGACY, UncitedValueError, check_citations, enforce_citations,
)
from engine.core.events import mint_extraction_uid
from engine.core.extraction_events import (  # noqa: F401 — re-exported (T7)
    CONSECUTIVE_FAILURE_ABORT, ExtractionRecord, HeldFieldsBelowFloor,
    MissingThinkingChannelError,
    PaperFailure, RunAborted, claimed_text_unreadable_entries, counts_toward_abort,
    expected_count, held_count, is_run_fault,
    legacy_record, outcome_for_exception, run_extraction_summary, write_extraction_events,
)
from engine.core.effective import effective_state
from engine.core.extraction_telemetry import record_call
from engine.core.run_telemetry import record_run_event
from engine.core.effective_config import EffectiveConfig, stage_config
from engine.core.parsed_text import ParsedTextError, ParsedTextRef, read_parsed_text
from engine.core.selection import SelectionResult, select_for_extraction
from engine.core.paper_state import REASON_NO_FIELDS_RETURNED
from engine.core import run_manifest as rm
from engine.utils.ollama_client import (
    RESTART_OPT_OUT_ENV, InputFitError, ollama_chat, ollama_host, restart_disabled,
)
from engine.utils.ollama_lock import foreign_lock_held, hold_experiment_lock

logger = logging.getLogger(__name__)

MAX_RETRIES = 2
RETRY_DELAY = 30  # seconds between retries
SNIPPET_MAX_RETRIES = 2
RESTART_EVERY_N = 0  # proactive Ollama restart interval; 0 = off, the default (U41, R819(c))


# ── Codebook Loader ──────────────────────────────────────────────────


# The codebook is located, validated, identity-checked and hashed by
# engine.core.codebook. What stood here was a `data/*/extraction_codebook.yaml`
# glob returning the first hit with no identity check — on a two-review box it
# could hand one review's codebook to another review's extraction, and nothing
# raised (CODEBOOK-AUTH-01).


# ── Prompt Builder ───────────────────────────────────────────────────


def _build_field_block(cb_field: dict) -> str:
    """Build the prompt section for a single field from its codebook entry."""
    name = cb_field["name"]
    ftype = cb_field["type"]
    definition = cb_field.get("definition", "")
    instruction = cb_field.get("instruction", "")

    lines: list[str] = []

    # Header: field name, type, and allowed values for categorical
    valid_values = cb_field.get("valid_values", [])
    if valid_values:
        value_names = [v["value"] for v in valid_values]
        enum_note = f" (allowed values: {', '.join(value_names)})"
    else:
        enum_note = ""

    lines.append(f"- **{name}** ({ftype}{enum_note}): {definition}")

    # Instruction (extraction guidance)
    if instruction:
        lines.append(f"  *Instruction:* {instruction}")

    # Per-value definitions for categorical fields
    if valid_values:
        lines.append("  **Value definitions:**")
        for vv in valid_values:
            lines.append(f"  - **{vv['value']}** — {vv['definition']}")

    # Decision criteria
    decision_criteria = cb_field.get("decision_criteria")
    if decision_criteria:
        lines.append(f"  **Decision criteria:**")
        for dc_line in decision_criteria.strip().splitlines():
            lines.append(f"  {dc_line}")

    # Examples
    examples = cb_field.get("examples", [])
    if examples:
        lines.append("  **Examples:**")
        for ex in examples:
            lines.append(f"  - {ex['scenario']} → **{ex['value']}**")

    # Source quote requirement
    if cb_field.get("source_quote_required"):
        lines.append("  *Source quote required for this field.*")

    return "\n".join(lines)


def build_extraction_prompt(
    paper_text: str,
    spec: ReviewSpec,
    codebook_path: str | Path | None = None,
) -> str:
    """Build the extraction prompt from paper text and codebook YAML.

    The codebook provides structured field definitions, per-value descriptions,
    decision criteria, and examples. All prompt content comes from the codebook —
    no hand-maintained field guides.

    Args:
        paper_text: Parsed markdown of the paper.
        spec: ReviewSpec (used for field ordering and schema hash).
        codebook_path: Optional override. Defaults to the review's own
            codebook; an override must declare the same review.
    """
    # Load codebook. The review is the spec's, so an override naming a
    # different review is refused rather than silently prompting for it.
    cb = (load_codebook(codebook_path) if codebook_path
          else load_codebook_for(spec.review_id))

    tier_label = {
        1: "Tier 1 — Explicit (expected κ > 0.90)",
        2: "Tier 2 — Interpretive (expected κ 0.70–0.85)",
        3: "Tier 3 — Numeric/Tables (variable κ)",
        4: "Tier 4 — Judgment (expected κ 0.50–0.70)",
    }

    field_blocks: list[str] = []
    for tier in (1, 2, 3, 4):
        fields = cb.fields_by_tier(tier)
        if not fields:
            continue
        lines = [f"\n### {tier_label[tier]}"]
        for cb_entry in fields:
            lines.append(_build_field_block(cb_entry))
        field_blocks.append("\n".join(lines))

    schema_text = "\n".join(field_blocks)
    total_fields = len(cb.fields)

    return f"""Extract structured data from the following paper for a systematic review.

## Extraction Schema
{schema_text}

## Instructions
For each field above, extract the value from the paper and provide:
- **field_name**: Exactly as listed above.
- **value**: The extracted data. If the field is not found in the paper, set to "{cb.canonical_absence_sentinel}".
  - For all categorical fields: use ONLY the exact allowed values listed. Do not paraphrase, abbreviate, or combine them.
- **source_snippet**: A verbatim quote (1-3 sentences) copied character-for-character from the paper that supports your extraction. Do NOT paraphrase, summarize, or rephrase in any way. Do NOT bridge distant passages with "..." or ellipses — quote one continuous passage only. If value is "{cb.canonical_absence_sentinel}", set source_snippet to "". Never fabricate a snippet — every non-empty snippet must be a real quote from the paper. For Tier 4 judgment fields, quote the passage that most informed your judgment.
- **confidence**: How clearly the paper states this information (0.0 to 1.0). For Tier 4 judgment fields, this reflects your confidence in your assessment.
- **tier**: The tier number of the field (1, 2, 3, or 4).

You MUST emit exactly one entry per field listed above ({total_fields} fields total), including Tier 4 judgment fields.

## Paper Text
{paper_text}"""


# ── Ollama Retry Wrapper ─────────────────────────────────────────────
# Retry and timeout logic now lives in engine.utils.ollama_client.ollama_chat.
# _ollama_chat_with_retry is kept as a thin pass-through for internal callers.


# ── Pass 1: Reasoning ────────────────────────────────────────────────


# Populated by extract_pass1_reasoning(); read by the retry driver's telemetry
# row. Module-level rather than threaded through the signature, matching
# _LAST_PASS2_TELEMETRY.
_LAST_PASS1_TELEMETRY: dict = {}


def pass1_messages(prompt: str) -> list[dict]:
    """Pass 1's message list — one builder for the call and the prompt hash (R60)."""
    return [
        {
            "role": "system",
            "content": (
                "You are a systematic review data extractor. Read the paper "
                "carefully and reason through each extraction field step by step. "
                "Think about what the paper says for each field before extracting."
            ),
        },
        {"role": "user", "content": prompt},
    ]


def extract_pass1_reasoning(prompt: str, *,
                            cfg: EffectiveConfig,
                            paper_id: int | None = None,
                            return_request_hash: bool = False) -> str | tuple[str, str]:
    """Run Pass 1: let DeepSeek-R1 reason freely, return the thinking trace.

    `think` is passed explicitly and never left to the Ollama default —
    REGRESSION-01: 0.21.0 auto-enables thinking for deepseek-r1, and relying on
    a version-dependent default is what let the interface change go unnoticed.
    It comes from the resolver (stage `extract_pass1`) and nowhere else: the
    `think=` caller override is gone (C41, as R246 removed FT's).

    `return_request_hash` (R224a(3)): the same opt-in as `ollama_chat`'s own —
    default False returns the trace alone, unchanged for every existing
    caller; `extract_paper` and the elicited path's `run_pass1` are the ones
    that set it, to build the call chain.
    """
    _LAST_PASS1_TELEMETRY.clear()
    result = ollama_chat(paper_id=paper_id, messages=pass1_messages(prompt),
                         return_request_hash=return_request_hash, **cfg.kwargs())
    response, req_hash = result if return_request_hash else (result, None)

    content = response.message.content or ""
    thinking = getattr(response.message, "thinking", None)
    trace, branch = parse_thinking_trace(content, thinking)
    _LAST_PASS1_TELEMETRY.update(
        thinking_present=True,
        thinking_chars=len(trace),
        parse_branch=branch,
        finish_reason=getattr(response, "done_reason", None),
        prompt_eval_count=getattr(response, "prompt_eval_count", None),
        eval_count=getattr(response, "eval_count", None),     # U22, R768(b)(ii)
    )
    return (trace, req_hash) if return_request_hash else trace


def parse_thinking_trace(content: str, thinking: str | None = None) -> tuple[str, str]:
    """Return (reasoning_trace, parse_branch).

    Sources, in order:
      1. `native`      — Ollama >= 0.12 puts thinking in `message.thinking`.
      2. `legacy-tags` — older builds emitted inline `<think>…</think>` in content.

    There is deliberately no third branch. If a think-enabled call yields neither,
    that is a runtime-contract change and must surface as an error.
    """
    if thinking and thinking.strip():
        return thinking.strip(), "native"

    match = re.search(r"<think>(.*?)</think>", content or "", re.DOTALL)
    if match:
        logger.warning(
            "Thinking arrived as inline <think> tags (legacy shape) — Ollama "
            "runtime is older than 0.12 or the model template changed."
        )
        return match.group(1).strip(), "legacy-tags"

    raise MissingThinkingChannelError(
        "Think-enabled call returned no reasoning channel: message.thinking was "
        "empty and no <think> tags were present. Refusing to substitute the "
        "response content as a reasoning trace (see REGRESSION-01). "
        f"content[:200]={(content or '')[:200]!r}"
    )


# ── Pass 2: Structured Output ────────────────────────────────────────

# Populated by extract_pass2_structured() on every call; read by the completeness
# retry driver when it writes a telemetry row. Not thread-safe by design — the
# local arm runs one paper at a time.
_LAST_PASS2_TELEMETRY: dict = {}


def pass2_messages(prompt: str, reasoning_trace: str) -> list[dict]:
    """Pass 2's message list — one builder for the call and the prompt hash (R60)."""
    return [
        {
            "role": "system",
            "content": (
                "You are a systematic review data extractor. "
                "Use your prior reasoning to produce accurate structured output. "
                "Respond ONLY with the requested JSON."
            ),
        },
        {"role": "user", "content": prompt},
        {
            "role": "user",
            "content": (
                f"Here is your prior analysis of this paper:\n\n"
                f"{reasoning_trace}\n\n"
                f"Now output the structured extraction as JSON matching the schema. "
                f"Include all fields from the extraction schema."
            ),
        },
    ]


def extract_pass2_structured(
    prompt: str,
    reasoning_trace: str,
    spec: ReviewSpec,
    paper_id: int,
    *,
    codebook_hash: str | None = None,
    cfg: EffectiveConfig | None = None,
    return_request_hash: bool = False,
) -> ExtractionResult | tuple[ExtractionResult, str]:
    """Run Pass 2: use reasoning trace as context, force structured JSON output.

    `codebook_hash` is the provenance stamp for the result. A caller that
    already holds the codebook passes its hash — the elicitation pipeline does,
    and it must, because its review lives under a temp data root that
    `spec.review_id` cannot find. Callers that do not hold one fall back to the
    review's own codebook.

    `return_request_hash` (R224a(1)/(3)): the same opt-in as `ollama_chat`'s
    own. Pass 2's call is the value-producing call on both paths — its hash is
    `presented_context_sha256` — so `extract_paper` and the elicited path's
    `extract_paper_elicited` both set this; every other caller is unchanged.
    """
    schema_hash = (
        codebook_hash if codebook_hash is not None
        else load_codebook_for(spec.review_id).semantic_hash
    )
    cfg = cfg or stage_config("extract_pass2", spec)

    result = ollama_chat(paper_id=paper_id,
                         messages=pass2_messages(prompt, reasoning_trace),
                         return_request_hash=return_request_hash, **cfg.kwargs())
    response, req_hash = result if return_request_hash else (result, None)

    raw = response.message.content or ""
    # INSTRUMENT-01: stash the pre-parse response and Ollama's own done_reason
    # (its finish_reason equivalent) for the telemetry writer. Module-level
    # rather than threaded through the signature so no caller changes.
    _LAST_PASS2_TELEMETRY.update(
        raw_content=raw,
        finish_reason=getattr(response, "done_reason", None),
        prompt_eval_count=getattr(response, "prompt_eval_count", None),
        eval_count=getattr(response, "eval_count", None),     # U22, R768(b)(ii)
        model=cfg.model,
    )
    output = ExtractionOutput.model_validate_json(raw)

    out = ExtractionResult(
        paper_id=paper_id,
        fields=output.fields,
        reasoning_trace=reasoning_trace,
        model=cfg.model,
        codebook_hash=schema_hash,
        extracted_at=datetime.now(timezone.utc),
    )
    return (out, req_hash) if return_request_hash else out


# ── Snippet Validation ──────────────────────────────────────────────


def _has_invalid_snippet(snippet: str | None, paper_text: str) -> bool:
    """Return True if snippet is non-null and bridges passages with an ellipsis.

    U38 (INT-s12-1, R694(f) S-1, R699(c)): the regex decides whether the snippet
    carries an ellipsis form; a snippet that does is invalid only when it is not
    an exact substring of the paper text. A verbatim quote of a passage that
    itself contains "…" or "..." is valid. The text is required: judging the
    snippet alone is the defect. No locating here; the audit stage's locator
    judges placement."""
    return bool(snippet and INVALID_SNIPPET_RE.search(snippet) and snippet not in paper_text)


def retry_snippet_messages(field_name: str, value: str, paper_text: str) -> list[dict]:
    """The snippet retry's message list — one builder for the call and the
    prompt hash (R60)."""
    prompt = (
        f"You previously extracted the value below from a scientific paper.\n\n"
        f"Field: {field_name}\n"
        f"Value: {value}\n\n"
        f"Provide a single contiguous verbatim sentence copied exactly from "
        f"the text that supports this value. No ellipsis. No bridging between "
        f"passages. If no single sentence supports this value, return null "
        f"for the snippet.\n\n"
        f"Respond ONLY with JSON: {{\"source_snippet\": \"...\" or null}}\n\n"
        f"## Paper Text\n{paper_text}"
    )
    return [
        {"role": "system", "content": "Respond ONLY with JSON."},
        {"role": "user", "content": prompt},
    ]


def _retry_snippet(
    field_name: str,
    value: str,
    paper_text: str,
    paper_id: int,
    *, cfg: EffectiveConfig,
    return_request_hash: bool = False,
) -> str | None | tuple[str | None, str | None]:
    """Request a clean verbatim snippet for a single field.

    Returns the new snippet string, or None if the model still produces
    an invalid snippet or fails.

    `return_request_hash` (R224a(2)/(3)): the same opt-in as the other two
    call sites. When the call itself failed the hash is `None` alongside the
    `None` snippet — there is no request to name if the call never completed.
    When the call was ANSWERED and the answer does not parse, the hash is
    returned with the `None` snippet: a request was made and recorded, and the
    claim's context chain must name it. `_validate_and_retry_snippets` sets this.

    A run fault (`is_run_fault`) is re-raised before either conversion: a locked
    database or an unreachable server is not a missing snippet (C56 handler 1).
    """
    try:
        result = ollama_chat(
            paper_id=paper_id,
            messages=retry_snippet_messages(field_name, value, paper_text),
            return_request_hash=return_request_hash,
            **cfg.kwargs(),
        )
    except Exception as exc:
        if is_run_fault(exc):
            raise
        return (None, None) if return_request_hash else None
    response, req_hash = result if return_request_hash else (result, None)
    try:
        data = json.loads(response.message.content or "")
        new_snippet = data.get("source_snippet")
        if new_snippet and _has_invalid_snippet(new_snippet, paper_text):
            new_snippet = None
    except Exception as exc:
        if is_run_fault(exc):
            raise
        new_snippet = None                  # answered, but not a usable JSON object
    return (new_snippet, req_hash) if return_request_hash else new_snippet


def _validate_and_retry_snippets(
    fields: list[EvidenceSpan],
    paper_text: str,
    paper_id: int,
    *, cfg: EffectiveConfig,
    return_snippet_contexts: bool = False,
) -> (list[EvidenceSpan]
     | tuple[list[EvidenceSpan], dict[str, str], list[str]]):
    """Validate snippets post-extraction; retry invalid ones up to SNIPPET_MAX_RETRIES times.

    `return_snippet_contexts` (R224a(2)): the same opt-in shape as the three
    `ollama_chat`-adjacent functions. Default False returns the validated
    fields alone, unchanged for every existing caller; `extract_paper` sets it
    to also receive:

    * a `{field_name: request_hash}` map of the retry call that supplied the
      *stored* snippet — the last successful retry, since that is the one
      whose text ended up in the field (`new_snippet is not None` breaks the
      loop, so it is also the last attempt made). A field never retried, or
      whose every retry failed, is absent from the map.
    * the ordered hashes of every retry call that completed (successfully or
      with a still-invalid snippet, or with a response that is not a JSON
      object — either way a request was made and answered), in the order
      attempted, for `extract_paper`'s call chain. A retry that raised before
      returning contributes no hash (R224a(3): the hash is returned only on
      `ollama_chat`'s success path)."""
    validated = []
    snippet_contexts: dict[str, str] = {}
    retry_chain: list[str] = []
    for span in fields:
        if not _has_invalid_snippet(span.source_snippet, paper_text):
            validated.append(span)
            continue

        new_snippet = None
        retry_hash = None
        for attempt in range(1, SNIPPET_MAX_RETRIES + 1):
            logger.debug(
                "Paper %d, field %s: invalid snippet retry %d/%d",
                paper_id, span.field_name, attempt, SNIPPET_MAX_RETRIES,
            )
            new_snippet, retry_hash = _retry_snippet(
                span.field_name, span.value, paper_text, paper_id, cfg=cfg,
                return_request_hash=True,
            )
            if retry_hash is not None:
                retry_chain.append(retry_hash)
            if new_snippet is not None:
                break

        if new_snippet is not None and retry_hash is not None:
            snippet_contexts[span.field_name] = retry_hash

        validated.append(EvidenceSpan(
            field_name=span.field_name,
            value=span.value,
            # U38 (INT-s12-1, R694(f) S-2, R699(b)): exhausted retries keep the
            # model's own snippet. The write boundary accepts it as cited and the
            # audit stage's locator judges it; it is never replaced with "".
            source_snippet=new_snippet or span.source_snippet,
            confidence=span.confidence,
            tier=span.tier,
        ))
    return ((validated, snippet_contexts, retry_chain) if return_snippet_contexts
           else validated)


def _contract_unmet_token(codebook_path: Path) -> str | None:
    """The codebook's contract-unmet token, or None if it declares none. The
    legacy guard takes it so that the token is never asserted as a value (N13)."""
    return load_codebook(codebook_path).raw.get("contract_unmet_token")


def _absence_tokens(codebook_path: Path) -> tuple[str, frozenset[str]]:
    """(escape token, absence sentinels) from the codebook beside the database.

    Located from the DATABASE's own directory, not from `data/<review_id>`: the
    review root is wherever this review's database is, and a run under a
    `data_root` override would otherwise read a different review's codebook —
    or none at all — while writing to the right database.

    Both values are required at load now, so neither can be absent. The old
    version returned `None` and an empty set from behind a bare `except`, which
    made a missing file, a parse error and a legitimately tokenless codebook
    indistinguishable — and an empty sentinel set is not inert downstream.
    """
    cb = load_codebook(codebook_path)
    return cb.escape_token, frozenset(s.strip().upper() for s in cb.absence_sentinels)


# ── Single-Paper Extraction ──────────────────────────────────────────


@lru_cache(maxsize=1)
def _unmanifested_dir_name() -> str:
    return datetime.now(timezone.utc).strftime("unmanifested_%Y%m%dT%H%M%SZ")


def unit_map_dir_for(run_id: int | None) -> str:
    """The elicited path's unit-map directory for a run (E-UNITMAP).

    `run_<run_id>` for a manifest run, so a run's unit maps are found from its
    `run_manifests` row and a second run in the same process writes elsewhere.
    With no manifest run, one timestamped name per process under a prefix no
    manifest name starts with.
    """
    if run_id is None:
        return _unmanifested_dir_name()
    return f"run_{run_id}"


def extract_paper(
    paper_id: int,
    paper_text: str,
    spec: ReviewSpec,
    db: ReviewDatabase,
    model_digest: str | None = None,
    unit_map_dir_name: str | None = None,
    attempt: int | None = None,
    parsed_text_ref: ParsedTextRef | None = None,
    *,
    run_id: int,
) -> ExtractionResult:
    """Run the full two-pass extraction on a single paper and store results.

    `run_id` is the run manifest's id (R116), required and never read from the
    active-run contextvar. `unit_map_dir_name` is the elicited path's per-run
    unit-map directory, a different thing that used to share the name; left
    unset it is `unit_map_dir_for(run_id)`.

    `parsed_text_ref` is the text identity selection resolved (9b-2a). It is
    passed to `legacy_record(parsed_text=...)` and to `extract_paper_elicited`,
    which carry it on the extraction record. The event write stamps it on every
    claim and refuses a claim without it (`ClaimWithoutInputIdentity`).

    Dispatches to the elicited pipeline when the ReviewSpec asks for it
    (`extraction_models.elicitation`). The flag defaults OFF so that upgrading
    the engine changes no existing review's behaviour; Run 7 turns it on
    deliberately, after the ELICIT-DESIGN-01 smoke.
    """
    if getattr(getattr(spec, "extraction_models", None), "elicitation", False):
        from engine.elicitation.pipeline import extract_paper_elicited

        return extract_paper_elicited(
            paper_id, paper_text, spec, db,
            unit_map_dir_name=unit_map_dir_name or unit_map_dir_for(run_id),
            model_digest=model_digest,
            attempt=attempt,
            run_id=run_id,
            parsed_text_ref=parsed_text_ref,
        )

    # The review root is where this review's database is, so a run under a
    # data_root override reads its own codebook (MIGRATE R1). Loaded once here
    # and used for the prompt's provenance stamp, the absence tokens and the
    # stored hashes — one read, one answer.
    cb_path = Path(db.db_path).parent / CODEBOOK_FILENAME
    cb = load_codebook(cb_path)

    prompt = build_extraction_prompt(paper_text, spec, cb_path)

    # Model, options and the per-pass think policy (`extraction_models.pass1_think`
    # / `.pass2_think`, REGRESSION-01) come from the one resolver and are passed
    # explicitly on every call (S3a).
    cfg1 = stage_config("extract_pass1", spec)
    cfg2 = stage_config("extract_pass2", spec)
    cfg_retry = stage_config("extract_retry_snippet", spec)

    # Pass 1: reasoning
    reasoning_trace, pass1_hash = extract_pass1_reasoning(
        prompt, cfg=cfg1, paper_id=paper_id, return_request_hash=True)

    # Pass 2: structured output. R224a(1): this call's hash is
    # presented_context_sha256 on every claim this paper's extraction makes.
    result, pass2_hash = extract_pass2_structured(
        prompt, reasoning_trace, spec, paper_id,
        codebook_hash=cb.semantic_hash, cfg=cfg2, return_request_hash=True)

    # Validate snippets and retry invalid ones before storing. R224a(2): the
    # paper's full call chain, in call order, and which field's stored
    # snippet (if any) a retry supplied.
    validated_fields, snippet_contexts, retry_chain = _validate_and_retry_snippets(
        result.fields, paper_text, paper_id, cfg=cfg_retry,
        return_snippet_contexts=True,
    )
    context_chain = (pass1_hash, pass2_hash, *retry_chain)
    result = ExtractionResult(
        paper_id=result.paper_id,
        fields=validated_fields,
        reasoning_trace=result.reasoning_trace,
        model=result.model,
        codebook_hash=result.codebook_hash,
        extracted_at=result.extracted_at,
    )

    span_dicts = [
        {
            "field_name": s.field_name,
            "value": s.value,
            "source_snippet": s.source_snippet,
            "confidence": s.confidence,
        }
        for s in result.fields
    ]
    # 9b-FLIP: a response with no spans is no longer refused here. It fails
    # completeness like any other missing field, is retried under the one budget,
    # and at exhaustion its empty record becomes `no_fields_returned` (F9).

    # INSTRUMENT-01: completeness, not merely non-emptiness. The local arm's two
    # collapsed Run 6 extractions (papers 415, 719) each stored a single span
    # with a non-codebook field name and passed a non-emptiness check.
    expected = expected_field_names(spec, cb_path)
    escape, sentinels = _absence_tokens(cb_path)
    unmet = _contract_unmet_token(cb_path)
    try:
        # R118: a missing or duplicated field refuses (retryable); an unexpected
        # one is logged here and dropped below, before anything else sees it.
        enforce_completeness(span_dicts, expected, paper_id=paper_id, arm=cfg1.model)
        span_dicts = drop_unexpected(span_dicts, expected)

        # ELICIT-DESIGN-01 (section 4.6(c)): no value is stored with nothing behind
        # it. LEGACY mode, because this prompt explicitly tells the model to emit
        # an empty source_snippet for an absence value — failing those would
        # punish the model for obeying the prompt it was given. Every other value
        # still needs a quote. The elicitation path runs the same predicate in
        # STRICT mode, where a sentinel is a value like any other and owes a
        # citation.
        # A blank value with a snippet (INT-i12-2) and the elicited design's two
        # non-value tokens (INT-i12-6, N13) are refused here too: neither is a
        # value this prompt asked for.
        enforce_citations(
            span_dicts, paper_id=paper_id, arm=cfg1.model, mode=LEGACY,
            escape_token=escape, absence_sentinels=sentinels,
            contract_unmet_token=unmet,
        )
    except (IncompleteExtractionError, UncitedValueError) as exc:
        # 9b-2c R3: the refusal carries this attempt's record, so an exhausted
        # budget stores what the arm produced (R139/R140), never nothing.
        kept = drop_unexpected(span_dicts, expected)
        exc.record = legacy_record(
            paper_id=paper_id, arm=spec.extraction_models.arm, run_id=run_id,
            extraction_uid=mint_extraction_uid(), parsed_text=parsed_text_ref,
            model=cfg1.model, model_digest=model_digest, expected=expected, spans=kept,
            offenders=check_citations(kept, escape_token=escape, absence_sentinels=sentinels,
                                      mode=LEGACY, contract_unmet_token=unmet).offenders,
            duplicated=check_completeness(span_dicts, expected).duplicated,
            attempts=attempt or 1,
            presented_context_sha256=pass2_hash, context_chain=context_chain,
            snippet_contexts=snippet_contexts)
        raise
    result = result.model_copy(update={"fields": drop_unexpected(result.fields, expected)})

    # 9b-FLIP (R111): the attempt is written as events — one claim per field,
    # carrying the input it was made from, and one `extracted` paper event, in
    # one transaction. Nothing is written to the legacy extraction tables.
    write_extraction_events(
        db._conn,
        legacy_record(
            paper_id=paper_id, arm=spec.extraction_models.arm, run_id=run_id,
            extraction_uid=mint_extraction_uid(), parsed_text=parsed_text_ref,
            model=cfg1.model, model_digest=model_digest, expected=expected,
            spans=span_dicts, attempts=attempt or 1,
            presented_context_sha256=pass2_hash, context_chain=context_chain,
            snippet_contexts=snippet_contexts),
        sentinels=frozenset(cb.absence_sentinels), review_dir=Path(db.db_path).parent)
    return result


# ── Proactive Ollama Restart ──────────────────────────────────────────


def _recheck_env_after_restart(db: ReviewDatabase, run_id: int, papers_done: int) -> None:
    """The environment check after a performed proactive restart (U19, R734(c)(ii)-(iii)).

    Every read, pass or drift, is one run-telemetry event carrying the raw string and
    the verdict; a correctness-tier drift then raises `ServerEnvChanged`, a run fault
    that S9's `except RuntimeError` does not catch.
    """
    from engine.utils import ollama_preflight as pf
    reading = pf.recheck_ollama_env()
    record_run_event(Path(db.db_path).parent, run_id=run_id, kind="ollama_env_after_restart",
                     payload={"environment": reading.raw, "papers_done": papers_done,
                              "verdict": "drift" if reading.correctness else "ok",
                              "correctness": reading.correctness,
                              "performance": reading.performance})
    if reading.correctness:
        raise rm.ServerEnvChanged.at(reading.correctness, papers_done=papers_done)
    logger.info("Ollama environment OK after restart (%d papers done)", papers_done)


def restart_ollama(reason: str = "proactive", papers_done: int = 0) -> bool:
    """Restart the Ollama service and wait for it to become responsive.

    Uses ``sudo -n systemctl restart ollama`` to fully clear CUDA context
    fragmentation (a simple model unload/reload is not sufficient).

    Returns True once the restarted server answers, False when the restart is
    skipped (the opt-out, a foreign lock): a skip is not a restart (U19, R734(c)(ii)).
    Raises RuntimeError if Ollama doesn't come back within 60 seconds.
    """
    ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    # The explicit opt-out comes first (N17): a harness pointed at another
    # server sets it so that no path in this process restarts the systemd unit.
    # It is the same switch the last-resort recovery reads
    # (`ollama_client._restart_ollama_and_retry`). Skipping is a no-op, as below.
    if restart_disabled():
        logger.warning(
            "[%s] RESTART SKIPPED — %s is set (%s, %d papers done). Proactive "
            "restarts are disabled for this process; continuing without restarting.",
            ts, RESTART_OPT_OUT_ENV, reason, papers_done,
        )
        return False

    # OPS-GUARD-01 (C): never restart Ollama out from under someone else's
    # experiment. `foreign_lock_held()` is deliberately narrower than
    # `check_experiment_lock()`: this process holding the lock (run_extraction
    # wraps its loop in it) must still be able to restart, because the periodic
    # restart is how a long extraction clears CUDA context fragmentation.
    # Skipping is always safe — the restart is a mitigation, not a correctness
    # requirement, and extraction continues either way.
    if foreign_lock_held():
        logger.warning(
            "[%s] RESTART SKIPPED — experiment lock held (%s, %d papers done). "
            "Another process is running an Ollama experiment; continuing without "
            "restarting.",
            ts, reason, papers_done,
        )
        return False

    logger.info(
        "[%s] Ollama restart (%s, %d papers done) — running sudo -n systemctl restart ollama",
        ts, reason, papers_done,
    )
    try:
        subprocess.run(
            ["sudo", "-n", "systemctl", "restart", "ollama"],
            timeout=30, check=True, capture_output=True,
        )
    except Exception as exc:
        raise RuntimeError(f"Failed to restart Ollama: {exc}") from exc

    # Poll /api/tags until responsive (max 60s)
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            resp = httpx.get(f"{ollama_host()}/api/tags", timeout=5)
            if resp.status_code == 200:
                elapsed = 60 - (deadline - time.monotonic())
                logger.info(
                    "Ollama restart complete — server responsive after %.1fs", elapsed,
                )
                return True
        except (httpx.ConnectError, httpx.TimeoutException):
            pass
        time.sleep(2)

    raise RuntimeError("Ollama did not become responsive within 60s after restart")


def extract_paper_with_completeness(
    paper_id: int,
    paper_text: str,
    spec: ReviewSpec,
    db: ReviewDatabase,
    model_digest: str | None = None,
    max_attempts: int = MAX_COMPLETENESS_ATTEMPTS,
    parsed_text_ref: ParsedTextRef | None = None,
    *,
    run_id: int,
) -> ExtractionResult:
    """Extract one paper, re-running the identical two-pass request until complete.

    Mirrors CloudExtractorBase.extract_with_completeness so the retry policy is
    the same on every arm. The prompt is rebuilt identically on each attempt —
    same paper text, same spec, same codebook — because the failure being
    guarded against is response shape, not prompt content.

    extract_paper() raises its refusal *before* its write, carrying the
    attempt's record. What an exhausted budget leaves behind is decided at the
    write boundary (R139, R140, R535 as amended by R612(f)):

    * the attempts' records are compared by held fields — an asserted value or a
      declined outcome — and a later record replaces the kept one only if it
      holds strictly more; a tie keeps the earlier, and an attempt with no
      record (an unparseable response) never replaces one;
    * the kept refusal is raised, and the caller stores its record as
      `extracted`, with its `contract_unmet` and `incomplete_fields`, if it holds
      at least half of the expected fields; under that floor the paper is
      `extraction_failed` and nothing of the record is stored.

    A record under the floor that was not refused — every field answered, too
    few held — is raised by the write boundary as `HeldFieldsBelowFloor`. It is
    recorded in telemetry and re-raised, never retried.
    """
    review_dir = Path(db.db_path).parent
    expected = expected_field_names(spec, review_dir / "extraction_codebook.yaml")
    unit_map_dir = unit_map_dir_for(run_id)
    # The telemetry `arm` label has always been the extraction model's name.
    model_name = stage_config("extract_pass1", spec).model
    last_error: Exception | None = None
    # The attempt rule (R612(f)): the refusal whose record holds the most
    # fields, the earliest on a tie.
    kept: Exception | None = None
    kept_held = -1

    # One bounded retry budget covers every pre-write refusal: an incomplete
    # Pass 2, a missing or illegal terminal state, and an uncited value at the
    # write boundary. They are the same kind of event — the request was answered
    # in a way that cannot be stored — and giving them separate budgets would let
    # a paper alternate between them indefinitely.
    #
    # `Pass1ContractError` was the fourth member and is gone: ELICIT-DESIGN-02
    # Ruling 1 retired the paper-level contract refusal it expressed. A field
    # that fails its contract now takes the CONTRACT_UNMET terminal state instead
    # of dropping the paper, and `TerminalStateError` — a subclass of
    # `IncompleteExtractionError`, so already covered here — is what fires if a
    # field reaches the boundary with no state at all. The elicited path's own
    # bounded Pass-1 retry (Ruling 4, two attempts with typed feedback) sits
    # inside `extract_paper_elicited` and is a different loop from this one.
    # 9b-2c R4: a Pass-2 response that does not parse joins the same budget;
    # exhausted, it is `response_unparseable` (F9), not a stored paper.
    RETRYABLE = (IncompleteExtractionError, UncitedValueError, ValidationError)

    for attempt in range(1, max_attempts + 1):
        _LAST_PASS2_TELEMETRY.clear()
        _LAST_PASS1_TELEMETRY.clear()
        try:
            result = extract_paper(
                paper_id, paper_text, spec, db,
                model_digest=model_digest,
                    unit_map_dir_name=unit_map_dir, attempt=attempt,
                parsed_text_ref=parsed_text_ref, run_id=run_id,
            )
        except HeldFieldsBelowFloor as exc:
            # R535 / R612(f): the write boundary refused a record under the
            # floor. Not a retryable refusal: recorded, and the paper fails.
            record_call(
                review_dir, arm=model_name, paper_id=paper_id, attempt=attempt,
                outcome="below_floor",
                model=_LAST_PASS2_TELEMETRY.get("model", model_name),
                finish_reason=_LAST_PASS2_TELEMETRY.get("finish_reason"),
                raw_content=_LAST_PASS2_TELEMETRY.get("raw_content"),
                spans_parsed=held_count(exc.record),
                fields_expected=expected_count(exc.record),
                missing_fields=exc.record.incomplete_fields or None,
                thinking_present=_LAST_PASS1_TELEMETRY.get("thinking_present"),
                thinking_chars=_LAST_PASS1_TELEMETRY.get("thinking_chars"),
                parse_branch=_LAST_PASS1_TELEMETRY.get("parse_branch"),
                pass1_done_reason=_LAST_PASS1_TELEMETRY.get("finish_reason"),
                pass1_prompt_eval_count=_LAST_PASS1_TELEMETRY.get("prompt_eval_count"),
                pass2_prompt_eval_count=_LAST_PASS2_TELEMETRY.get("prompt_eval_count"),
                pass1_eval_count=_LAST_PASS1_TELEMETRY.get("eval_count"),
                pass2_eval_count=_LAST_PASS2_TELEMETRY.get("eval_count"),
                error=str(exc),
                extra=_LAST_PASS1_TELEMETRY.get("elicitation"),
            )
            raise
        except RETRYABLE as exc:
            last_error = exc
            record = getattr(exc, "record", None)
            held = held_count(record) if record is not None else -1
            if held > kept_held:
                kept, kept_held = exc, held
            incomplete = isinstance(exc, IncompleteExtractionError)
            kind = ("incomplete" if incomplete else
                    "unparseable" if isinstance(exc, ValidationError) else "contract")
            record_call(
                review_dir, arm=model_name, paper_id=paper_id, attempt=attempt,
                outcome=f"{kind}_retry" if attempt < max_attempts else f"{kind}_exhausted",
                model=_LAST_PASS2_TELEMETRY.get("model", model_name),
                finish_reason=_LAST_PASS2_TELEMETRY.get("finish_reason"),
                raw_content=_LAST_PASS2_TELEMETRY.get("raw_content"),
                spans_parsed=exc.n_stored if incomplete else None,
                fields_expected=exc.n_expected if incomplete else len(expected),
                missing_fields=exc.missing if incomplete else None,
                thinking_present=_LAST_PASS1_TELEMETRY.get("thinking_present"),
                thinking_chars=_LAST_PASS1_TELEMETRY.get("thinking_chars"),
                parse_branch=_LAST_PASS1_TELEMETRY.get("parse_branch"),
                pass1_done_reason=_LAST_PASS1_TELEMETRY.get("finish_reason"),
                pass1_prompt_eval_count=_LAST_PASS1_TELEMETRY.get("prompt_eval_count"),
                pass2_prompt_eval_count=_LAST_PASS2_TELEMETRY.get("prompt_eval_count"),
                pass1_eval_count=_LAST_PASS1_TELEMETRY.get("eval_count"),
                pass2_eval_count=_LAST_PASS2_TELEMETRY.get("eval_count"),
                error=None if incomplete else str(exc),
                extra=_LAST_PASS1_TELEMETRY.get("elicitation") or getattr(exc, "telemetry", None),
            )
            logger.warning(
                "Paper %d (%s): %s attempt %d/%d — %s. Re-issuing identical request.",
                paper_id, model_name, kind.upper(), attempt, max_attempts, exc,
            )
            continue

        check = check_completeness(result.fields, expected)
        record_call(
            review_dir, arm=model_name, paper_id=paper_id, attempt=attempt, outcome="stored",
            model=_LAST_PASS2_TELEMETRY.get("model", model_name),
            finish_reason=_LAST_PASS2_TELEMETRY.get("finish_reason"),
            raw_content=_LAST_PASS2_TELEMETRY.get("raw_content"),
            spans_parsed=check.n_produced,
            fields_expected=check.n_expected,
            missing_fields=check.missing,
            thinking_present=_LAST_PASS1_TELEMETRY.get("thinking_present"),
            thinking_chars=_LAST_PASS1_TELEMETRY.get("thinking_chars"),
            parse_branch=_LAST_PASS1_TELEMETRY.get("parse_branch"),
            pass1_done_reason=_LAST_PASS1_TELEMETRY.get("finish_reason"),
            pass1_prompt_eval_count=_LAST_PASS1_TELEMETRY.get("prompt_eval_count"),
            pass2_prompt_eval_count=_LAST_PASS2_TELEMETRY.get("prompt_eval_count"),
            pass1_eval_count=_LAST_PASS1_TELEMETRY.get("eval_count"),
            pass2_eval_count=_LAST_PASS2_TELEMETRY.get("eval_count"),
            extra=_LAST_PASS1_TELEMETRY.get("elicitation"),
        )
        if attempt > 1:
            logger.info(
                "Paper %d (%s): complete on attempt %d/%d",
                paper_id, model_name, attempt, max_attempts,
            )
        return result

    if kept is None:
        logger.error(
            "Paper %d (%s): refused on all %d attempts and no attempt produced a "
            "record — the paper fails. %s",
            paper_id, model_name, max_attempts, last_error,
        )
        raise last_error
    logger.error(
        "Paper %d (%s): refused on all %d attempts. The attempt holding the most "
        "fields (%d held) is kept: it is stored as extracted, with its incomplete "
        "and contract_unmet fields recorded, if it holds at least half of the "
        "expected fields; otherwise the paper fails (R139, R140, R535). %s",
        paper_id, model_name, max_attempts, kept_held, kept,
    )
    # R620(c): what is stored says how many attempts were spent on the paper;
    # the kept record's own attempt number stays on it as the kept attempt.
    kept.record = dataclasses.replace(kept.record, attempts_spent=max_attempts)
    raise kept


# ── Batch Extraction Pipeline ─────────────────────────────────────────


def run_extraction(
    db: ReviewDatabase,
    spec: ReviewSpec,
    review_name: str,
    restart_every: int = RESTART_EVERY_N,
    experiment_lock: bool = True,
    selection: SelectionResult | None = None,
    *,
    run_id: int,
) -> dict:
    """Run extraction on all eligible papers, holding the experiment lock.

    OPS-GUARD-01 (part 5): the whole run is wrapped in
    `hold_experiment_lock()` so the health cron (and any other lock-aware
    tooling) stands down for its duration, and so `restart_ollama()` can tell
    "the lock is mine" from "the lock is someone else's". The acquire is
    blocking: waiting for another experiment to finish is safe; running
    unguarded is what OPS-OLLAMA-02 was about.

    Pass experiment_lock=False to opt out (tests, or a deliberate concurrent
    run). Everything else is unchanged.

    `selection` is a `select_for_extraction` result the caller already holds
    (`run_pipeline`'s extract stage), so the corpus is selected once per run;
    without it the run selects for itself.

    `run_id` is the open run manifest's id (R116): required, never taken from
    the active-run contextvar. Every call the run makes is recorded against it.
    """
    if not experiment_lock:
        return _run_extraction_unlocked(db, spec, review_name, restart_every,
                                        run_id=run_id, selection=selection)
    with hold_experiment_lock():
        return _run_extraction_unlocked(db, spec, review_name, restart_every,
                                        run_id=run_id, selection=selection)


def extraction_stages(spec: ReviewSpec) -> tuple[str, ...]:
    """The local extraction stages a run declares for this spec, pass 1 first.
    The one declaration: `run_pipeline._open_run_manifest` takes its extract
    stages from here.

    An elicited run declares two (INT-l12-1): its snippets are materialised by
    the engine, so it never calls the snippet retry, and a stage it never calls
    is not declared or pinned."""
    if spec.extraction_models.elicitation:
        return ("elicitation_pass1", "extract_pass2")
    return ("extract_pass1", "extract_pass2", "extract_retry_snippet")


def verify_extraction_run(conn, spec: ReviewSpec, run_id: int) -> str:
    """The extract stage's binding check, before anything is selected or sent.

    R569(b): the arm is pinned here, by the first run to reach extract, with
    the tuple that run resolved at open; a pinned arm is compared over the
    whole tuple. Then R117: the run's one extraction digest, checked against
    the pin. Raises `StageNotInRun` / `ArmPinMismatch`. Called at the stage's
    start and again by the extraction loop; the second call writes nothing."""
    rm.bind_extraction_arm(conn, run_id, arm=spec.extraction_models.arm)
    return rm.extraction_digest(conn, run_id, arm=spec.extraction_models.arm,
                                stages=extraction_stages(spec))


def record_selection_refusals(db: ReviewDatabase, selection: SelectionResult, *,
                              run_id: int) -> int:
    """D21 — R122 at selection time: one `extraction_failed` processing event per
    paper `select_for_extraction` refused, carrying the error's own reason code.

    The event is the one the per-paper loop writes for a text refused on re-read
    (`record_failure` → `outcome_for_exception` → `PaperFailure` →
    `write_extraction_events`): same type, axis, reason, run, actor and stage.
    Selection keeps only the reason code, not the exception, so the payload says
    where the refusal was seen instead of repeating its message. Refusals never
    touch the consecutive-failure abort counter (A14). Returns how many it wrote.

    INT-i12-69, two things. **Once, not once per run:** a refusal is written only
    when the paper's processing state is not already `extraction_failed` with the
    same reason — the same fact is not a new event on every run. **Reported, not
    refused:** papers the arm already holds whose text file is unreadable
    (`selection.claimed_text_unreadable`) get no event; they are written to the
    run's telemetry (`claimed_papers_text_unreadable`) and logged, here because
    every run that selects passes through this function.
    """
    written = 0
    for pid, reason_code in selection.skipped_refused:
        state = effective_state(db._conn, pid)
        if (state.processing, state.processing_reason) == ("extraction_failed", reason_code):
            logger.info("Paper %d: still refused at selection (%s); its refusal is "
                        "already its latest processing event, so none is written.",
                        pid, reason_code)
            continue
        write_extraction_events(db._conn, PaperFailure(
            pid, selection.arm, run_id, reason_code, "extract_pass1",
            detail={"refused_at": "selection"}))
        written += 1
    held = claimed_text_unreadable_entries(selection)
    if held:
        logger.warning(
            "Run %d: %d paper(s) arm %s already holds have an unreadable recorded "
            "parsed text and were neither selected nor refused: %s",
            run_id, len(held), selection.arm, held)
        record_run_event(Path(db.db_path).parent, run_id=run_id,
                         kind="claimed_papers_text_unreadable",
                         payload={"run_id": run_id, "arm": selection.arm, "papers": held})
    return written


def _run_extraction_unlocked(
    db: ReviewDatabase,
    spec: ReviewSpec,
    review_name: str,
    restart_every: int = RESTART_EVERY_N,
    *,
    run_id: int,
    selection: SelectionResult | None = None,
) -> dict:
    """Extraction loop proper. Callers should prefer run_extraction().

    First, before anything is selected, the run's digest is checked against the
    arm's pin (R117); a refusal writes nothing and makes no call. That digest is
    the one this run records — there is no second fetch (F12). The auditor
    digest is the run's `audit` stage digest if it declared one, else NULL.

    Takes the papers `select_for_extraction` chose for the spec's arm: the
    corpus by eligibility axis, less papers this arm already holds a live claim
    on under the current parsed text (reuse key), less papers whose text is
    refused (R122). `papers.status` is not read (D9, R119).
    """
    extractor_digest = verify_extraction_run(db._conn, spec, run_id)
    auditor_digest = rm.stage_digest(db._conn, run_id, "audit")
    if selection is None:
        selection = select_for_extraction(db._conn, arm=spec.extraction_models.arm)
        record_selection_refusals(db, selection, run_id=run_id)     # D21
    with rm.active_run(db._conn, run_id):
        return _extract_selected(db, spec, selection, restart_every, run_id=run_id,
                                 extractor_digest=extractor_digest,
                                 auditor_digest=auditor_digest)


def _extract_selected(db: ReviewDatabase, spec: ReviewSpec, selection: SelectionResult,
                      restart_every: int, *, run_id: int, extractor_digest: str,
                      auditor_digest: str | None) -> dict:
    """The per-paper loop over a selection, inside the run's active_run."""
    papers = selection.to_extract
    total = len(papers)
    # The codebook beside THIS database — a run under a data_root
    # override must compare against its own review (MIGRATE R1).
    schema_hash = load_codebook_beside(db.db_path).semantic_hash
    logger.info("Starting extraction on %d papers (schema hash: %s)", total, schema_hash[:12])

    # Pre-flight: verify extraction model is loaded and responsive
    from engine.utils.ollama_preflight import require_preflight
    extractor_model = stage_config("extract_pass1", spec).model
    require_preflight([extractor_model], runner_name="Extraction", spec=spec)

    # The digests are the run manifest's (R117): resolved once at run open,
    # checked against the arm's pin above. No second fetch, so the value stored
    # can never disagree with the one the manifest recorded (F12).
    logger.info("Model digests (run %d) — extractor (%s): %s, auditor: %s",
                run_id, extractor_model, extractor_digest, auditor_digest)

    from engine.utils.progress import ProgressReporter

    stats = {"extracted": 0, "failed": 0, "total_spans": 0,
             "skipped_asserted": len(selection.skipped_asserted),
             "skipped_refused": len(selection.skipped_refused)}
    review_dir = Path(db.db_path).parent
    progress = ProgressReporter(total, "Local extraction")
    papers_since_restart = 0  # counter for proactive restart
    consecutive_failures = 0  # 9b-FLIP: the abort counter (counts_toward_abort)
    arm = spec.extraction_models.arm

    def record_failure(pid: int, exc: BaseException, stage: str):
        """Write what the refusal left — the paper's failure event, or the
        exhausted attempt's record if it holds enough to store — and return it;
        abort after the Nth failure in a row.

        Run faults (`is_run_fault`) are re-raised by `outcome_for_exception`
        and never counted: they are not the paper's outcome."""
        nonlocal consecutive_failures
        outcome = outcome_for_exception(exc, paper_id=pid, arm=arm, run_id=run_id,
                                        stage_name=stage)
        write_extraction_events(db._conn, outcome, review_dir=review_dir)
        if counts_toward_abort(outcome):
            consecutive_failures += 1
        elif not hasattr(outcome, "reason_code"):
            consecutive_failures = 0        # an exhausted record with fields stored
        if consecutive_failures >= CONSECUTIVE_FAILURE_ABORT:
            raise RunAborted(
                f"run {run_id} aborted: {consecutive_failures} consecutive papers "
                f"produced nothing usable (last: paper {pid}, "
                f"{getattr(outcome, 'reason_code', 'stored')}). Every "
                "paper's event is written; the run closes with end_status "
                "'aborted' and the abort's reason.")
        return outcome

    for i, (pid, ref) in enumerate(papers, 1):
        row = db._conn.execute("SELECT title FROM papers WHERE id = ?", (pid,)).fetchone()
        title = (row[0] if row else None) or ""

        # The text selection resolved, re-verified on this read (R95): a file
        # changed since selection is refused here rather than consumed.
        try:
            paper_text = read_parsed_text(ref)
        except ParsedTextError as exc:
            logger.error("Paper %d: parsed text refused — %s (%s)",
                         pid, exc.reason_code, exc)
            record_failure(pid, exc, "extract_pass1")        # R122: event, no abort count
            stats["skipped_refused"] += 1
            progress.report(pid, "FAILED", 0)
            continue
        t_paper = time.time()

        # The try covers the extraction and nothing else (C56 handler 2). What
        # follows a stored extraction — counters, progress, the log line — is
        # bookkeeping: a failure there is not this paper's failure, so it is
        # outside the try and stops the run as itself.
        try:
            result = extract_paper_with_completeness(
                pid, paper_text, spec, db,
                model_digest=extractor_digest,
                parsed_text_ref=ref,
                run_id=run_id,
            )
        except Exception as exc:
            # A run fault is not a paper outcome (R531–R533): re-raised before
            # any conversion, with the paper untouched and nothing counted.
            if is_run_fault(exc):
                raise
            # 9b-FLIP: the outcome is written as events (an exhausted refusal
            # stores its record, R139/R140; anything else is a paper event with
            # its F9 reason) — never a papers.status write (finding 1, D17).
            # The event is written FIRST: no progress or log output below can
            # cost the paper its failure event.
            outcome = record_failure(pid, exc, "extract_pass2")
            if isinstance(outcome, ExtractionRecord):
                # INT-l12-20: the budget was exhausted and the kept attempt's
                # record is at or above the floor, so the paper IS stored as
                # extracted. It is counted and reported as what the store holds.
                stats["extracted"] += 1
                stats["total_spans"] += held_count(outcome)
                progress.report(pid, "EXTRACTED", time.time() - t_paper)
                logger.warning(
                    "Paper %d stored as extracted after the retry budget: %d field(s) "
                    "held, %d incomplete %s, %d contract_unmet. Last refusal: %s",
                    pid, held_count(outcome), len(outcome.incomplete_fields),
                    list(outcome.incomplete_fields),
                    sum(1 for f in outcome.fields if f.kind == "contract_unmet"), exc,
                )
            else:
                stats["failed"] += 1
                # INPUT-FIT-01: an input-fit refusal carries the numbers that
                # explain it (model, ceiling, characters, count); they go in
                # this same entry.
                fit_fields = exc.fields if isinstance(exc, InputFitError) else None
                logger.exception(
                    "Paper %d extraction failed: %s%s", pid, exc,
                    f" | input_fit={fit_fields}" if fit_fields else "",
                )
                progress.report(pid, "FAILED", time.time() - t_paper)
        else:
            consecutive_failures = 0
            stats["extracted"] += 1
            stats["total_spans"] += len(result.fields)
            progress.report(pid, "EXTRACTED", time.time() - t_paper)
            logger.info(
                "Extracted %d/%d — %d fields from '%s'",
                i, total, len(result.fields), title[:60],
            )

        # Proactive Ollama restart to clear CUDA context fragmentation
        papers_since_restart += 1
        if restart_every > 0 and papers_since_restart >= restart_every:
            restarted = False
            try:
                restarted = restart_ollama(
                    reason=f"proactive after {papers_since_restart} papers",
                    papers_done=stats["extracted"] + stats["failed"],
                )
            except RuntimeError:
                logger.exception(
                    "Proactive Ollama restart failed — continuing without restart. "
                    "Monitor for instability."
                )
            # R819(f): the counter resets whether the restart was performed, skipped or
            # failed, so a failing restart is tried again after restart_every more papers.
            papers_since_restart = 0
            if restarted:
                # U19 (R734(c)(ii)): a performed restart applies the unit as loaded now,
                # so the environment is checked again before the next paper; a failed
                # restart above still continues, a drift read here stops the run.
                _recheck_env_after_restart(db, run_id, stats["extracted"] + stats["failed"])

    # R535 / R612(f): what the run stored, read back from its paper events —
    # papers stored with fields missing (and which), papers whose held fields
    # are all declined, and papers failed under the floor.
    summary = run_extraction_summary(db._conn, run_id, selection)
    stats.update(summary)
    if summary["stored_incomplete"] or summary["all_declined"] or summary["below_floor"]:
        logger.warning(
            "Extraction summary (run %d): %d paper(s) stored with incomplete fields %s; "
            "%d stored with every held field declined; %d failed under the floor "
            "(held_fields_below_floor).",
            run_id, summary["stored_incomplete"], summary["incomplete_fields"],
            summary["all_declined"], summary["below_floor"])
    divergence = summary["value_divergence"]
    if divergence["substantive"]["count"] or divergence["case_or_whitespace"]["count"]:
        # INT-i12-3: the stored value is Pass 2's; these claims carry the value
        # Pass 1 stated when it chose their evidence (`pass1_value`).
        logger.warning(
            "Value divergence (run %d): %d claim(s) whose stored value differs in "
            "substance from the value Pass 1 stated, by field %s; %d differing in "
            "case or whitespace only, by field %s.",
            run_id, divergence["substantive"]["count"], divergence["substantive"]["fields"],
            divergence["case_or_whitespace"]["count"],
            divergence["case_or_whitespace"]["fields"])

    progress.summary()
    logger.info(
        "Extraction complete: %d extracted, %d skipped (asserted), %d skipped "
        "(refused), %d failed, %d total spans",
        stats["extracted"],
        stats["skipped_asserted"],
        stats["skipped_refused"],
        stats["failed"],
        stats["total_spans"],
    )
    return stats

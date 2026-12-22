"""Per-attempt extraction telemetry (INSTRUMENT-01).

SPANLOSS-01 could not close its own diagnosis: seven of the 17 collapsed openai
calls report 600–2,000 visible tokens while the stored response held ~45, and
the question "was the response truncated?" was unanswerable because
`finish_reason` was read from no provider and the pre-parse `content` string was
never persisted — only `json.loads`'s output was.

This module records what would have answered it. One JSON line per extraction
attempt (R126 — not per API call: a local attempt makes two or more calls),
appended to a gitignored file under the review directory, written *before* the
result is accepted or rejected so a failed attempt leaves a trace too.

Deliberately file-based: the task that motivated it forbids schema changes, and
a JSONL sidecar is also the right shape for this data — append-only, one row per
attempt, cheap to grep, and disposable once a run is trusted.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import datetime, timezone
from pathlib import Path

logger = logging.getLogger(__name__)

TELEMETRY_DIRNAME = "telemetry"
TELEMETRY_FILENAME = "extraction_calls.jsonl"
SCHEMA_VERSION = "extraction-telemetry-4"

# Raw responses are the point of this file, but a runaway response should not be
# able to blow up the log. Truncation is recorded explicitly when it happens.
RAW_CONTENT_LIMIT = 200_000

_WRITE_LOCK = threading.Lock()


def telemetry_path(review_dir: str | Path) -> Path:
    return Path(review_dir) / TELEMETRY_DIRNAME / TELEMETRY_FILENAME


def record_call(
    review_dir: str | Path,
    *,
    arm: str,
    paper_id: int,
    attempt: int,
    outcome: str,
    model: str | None = None,
    finish_reason: str | None = None,
    raw_content: str | None = None,
    spans_parsed: int | None = None,
    fields_expected: int | None = None,
    missing_fields: tuple[str, ...] | list[str] | None = None,
    salvage: str | None = None,
    input_tokens: int | None = None,
    output_tokens: int | None = None,
    reasoning_tokens: int | None = None,
    error: str | None = None,
    thinking_present: bool | None = None,
    thinking_chars: int | None = None,
    parse_branch: str | None = None,
    pass1_done_reason: str | None = None,
    pass1_prompt_eval_count: int | None = None,
    pass2_prompt_eval_count: int | None = None,
    pass1_eval_count: int | None = None,
    pass2_eval_count: int | None = None,
    extra: dict | None = None,
) -> Path | None:
    """Append one telemetry record. Never raises — telemetry must not break a run.

    `outcome` is one of: 'stored', 'incomplete_retry', 'incomplete_exhausted',
    'incomplete_ceiling', 'contract_retry', 'contract_exhausted',
    'unparseable_retry', 'unparseable_exhausted', 'below_floor',
    'input_exceeds_context', 'error'.
    'incomplete_ceiling' (U33, R843(b)(4)) is a cloud attempt that was incomplete with
    attempts left and was not re-asked, because the run's paid cost had passed its
    `--max-cost` ceiling; it stands where 'incomplete_retry' would. The 'contract_*' pair covers
    every pre-write refusal that is not a missing field — a Pass-1 evidence
    contract violation or an uncited value at the write boundary
    (ELICIT-DESIGN-01) — and shares the incomplete pair's bounded retry budget. `finish_reason` carries the provider's own field verbatim
    (`finish_reason` for OpenAI, `stop_reason` for Anthropic, `done_reason` for
    Ollama) so the values stay traceable to their source rather than being
    normalized into a lossy common vocabulary.
    """
    raw = raw_content or ""
    truncated = len(raw) > RAW_CONTENT_LIMIT
    row = {
        "schema": SCHEMA_VERSION,
        "ts": datetime.now(timezone.utc).isoformat(),
        "arm": arm,
        "paper_id": paper_id,
        "attempt": attempt,
        "outcome": outcome,
        "model": model,
        "finish_reason": finish_reason,
        "raw_content": raw[:RAW_CONTENT_LIMIT] if raw else None,
        "raw_content_chars": len(raw) if raw_content is not None else None,
        "raw_content_truncated": truncated,
        "spans_parsed": spans_parsed,
        "fields_expected": fields_expected,
        "missing_fields": list(missing_fields) if missing_fields else None,
        "salvage": salvage,
        "input_tokens": input_tokens,
        "output_tokens": output_tokens,
        "reasoning_tokens": reasoning_tokens,
        # REGRESSION-01 (schema -2): the reasoning channel is now observable.
        # `parse_branch` is 'native' (message.thinking), 'legacy-tags' (inline
        # <think>), or 'error'; a run that silently switches branch is a runtime
        # interface change and must be visible in the telemetry.
        "thinking_present": thinking_present,
        "thinking_chars": thinking_chars,
        "parse_branch": parse_branch,
        # R126 (schema -3, additive): Pass 1's own done_reason (`finish_reason`
        # above is Pass 2's) and each pass's prompt_eval_count — the count the
        # input-fit guard compares against the ceiling. Recorded on attempts that
        # returned a response; a truncated attempt raises before one exists (R130).
        "pass1_done_reason": pass1_done_reason,
        "pass1_prompt_eval_count": pass1_prompt_eval_count,
        "pass2_prompt_eval_count": pass2_prompt_eval_count,
        # U22 / R768 (schema -4, additive): each pass's eval_count, the output
        # count the response carries beside prompt_eval_count. The local arm's
        # output size; `output_tokens` above stays the cloud path's usage field.
        "pass1_eval_count": pass1_eval_count,
        "pass2_eval_count": pass2_eval_count,
        "error": error,
    }
    if extra:
        row["extra"] = extra

    try:
        path = telemetry_path(review_dir)
        path.parent.mkdir(parents=True, exist_ok=True)
        line = json.dumps(row, default=str)
        with _WRITE_LOCK:
            with path.open("a") as fh:
                fh.write(line + "\n")
        return path
    except Exception as exc:  # pragma: no cover - defensive
        logger.warning("Telemetry write failed (continuing): %s", exc)
        return None


def read_calls(review_dir: str | Path) -> list[dict]:
    """Read back all telemetry records. Skips malformed lines rather than failing."""
    path = telemetry_path(review_dir)
    if not path.exists():
        return []
    out = []
    for line in path.read_text().splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            logger.warning("Skipping malformed telemetry line in %s", path)
    return out

"""An extraction attempt's outcome as events (WRITE-PATH-01 9b-2c; S5a, S5b).

The run path calls it: `extractor.extract_paper`, `record_failure` and
`record_selection_refusals`, `pipeline.extract_paper_elicited`, and the cloud
arms' `CloudExtractorBase.store_result` (U40). The extractor was wired in at the
flip, after 2(d), so that R111 (no dual write) and R112 (readers before writers)
both hold.

**Two outcomes, one per paper.**

* `ExtractionRecord` — the arm produced something. Each asked-for field has a
  `FieldOutcome` (a value, `contract_unmet`, or `declined`) or is listed in
  `incomplete_fields` (R140: missing after the budget, no event). Built at the
  extractor's write site, or at a refusal's raising site and carried on the
  exception (9b-2c R3), so an exhausted budget still stores what was produced.
* `PaperFailure` — the arm produced nothing usable. One paper event, on the
  processing axis, with a code from `paper_state.EXTRACTION_REASON_CODES` (F9).

**`plan_extraction_events` is pure**: it takes the outcome, the live claims per
field and the paper's processing state, and returns the events as keyword
arguments for `events.write_field_event` / `write_paper_event`. Rules:

* a value -> `asserted` (an absence sentinel is a value; rows 12/13 derive it);
* a class-contract failure, an uncited value or a duplicate after the budget ->
  `contract_unmet` with `violation_codes` and `attempts` (R139, R118);
* **the floor (R535, R612(f))**: a record that holds fewer than half of the
  expected fields — held = an asserted value or a declined outcome;
  `contract_unmet` and a field that never came back are not held — is not an
  extraction. It plans as `extraction_failed` / `held_fields_below_floor` with
  no claim, exhausted or not;
* the elicited escape token -> `declined` (row 14);
* a live claim on the cell under a different reuse key -> `superseded` against
  it, before the new claim; under the SAME key the plan refuses, because
  selection should have skipped the paper (R96);
* D24: an outcome under reuse key K — a stored record, incomplete fields
  included, or an `extraction_failed` paper — also supersedes every live claim of
  the arm on the paper's OTHER cells whose key is not K. A cell left with no live
  claim reads `missing` (reader row 1); a first extraction has nothing live and
  plans exactly what it always did;
* a value whose evidence is cited units carries its `citation_record` in the
  payload — every cited unit, not only the stored snippet's run (INT-g12-1);
* a value that differs from the one Pass 1 stated carries `pass1_value`
  (INT-i12-3);
* `attempts` on a `contract_unmet` claim, on the `extracted` paper event and on
  a floor failure is the attempts SPENT on the paper; `kept_attempt` is the
  attempt whose record was kept (R620(c));
* no `citation_located` event — the locator is 2(d).

Every claim-bearing event carries the three input-identity payload keys named
in `engine.core.events`; the writer refuses one that does not (R1).

**`write_extraction_events` is the only thing that touches a connection**: one
savepoint, every event written with `commit=False`, one commit — a refusal
anywhere in a paper writes nothing for it. Handed a record under the floor it
writes nothing and raises `HeldFieldsBelowFloor`: a caller on a success path
must not go on as if it had stored an extraction, and the extractor's failure
branch records the paper's failure through `outcome_for_exception`. The R130 telemetry row for an input
that does not fit is JSONL and is written after the commit, outside it.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

from engine.core import paper_state as PS
from engine.core.completeness import DUPLICATE_FIELD, IncompleteExtractionError
from engine.core.citation_guard import UncitedValueError
from engine.core.effective import (
    NO_RECORDED_STATE,
    LiveClaimEvent,
    effective_state,
    live_claim_events,
)
from engine.core.events import (
    PAYLOAD_ATTEMPTS,
    PAYLOAD_CITATION_RECORD,
    PAYLOAD_CONTEXT_CHAIN,
    PAYLOAD_KEPT_ATTEMPT,
    PAYLOAD_PASS1_VALUE,
    PAYLOAD_PARSED_TEXT_SHA256,
    PAYLOAD_PARSED_TEXT_UID,
    PAYLOAD_REUSE_KEY,
    PAYLOAD_SNIPPET_CONTEXT,
    EventRefused,
    write_field_event,
    write_paper_event,
)
from engine.core.parsed_text import (
    NoParsedText, ParsedTextError, ParsedTextRef, resolve_parsed_text,
)
from engine.core.reuse_key import reuse_key

logger = logging.getLogger(__name__)

VALUE, CONTRACT_UNMET, DECLINED = "value", "contract_unmet", "declined"
_FIELD_KINDS = (VALUE, CONTRACT_UNMET, DECLINED)
_EVENT_TYPE = {VALUE: "asserted", CONTRACT_UNMET: "contract_unmet", DECLINED: "declined"}

#: The telemetry outcome of the R130 row (`extraction_telemetry.record_call`).
TELEMETRY_OUTCOME_INPUT_EXCEEDS_CONTEXT = "input_exceeds_context"


class ReuseKeyAlreadyClaimed(EventRefused):
    """The arm already holds a live claim on this cell under this input (R96)."""


class ExhaustedWithoutRecord(RuntimeError):
    """A refusal exhausted the budget carrying no record (9b-2c R3). A programming
    invariant, not a paper outcome: the run stops rather than guess."""


class HeldFieldsBelowFloor(Exception):
    """R535 as amended by R612(f): the record handed to the writer holds fewer
    than half of the expected fields. Nothing was written. A paper outcome, not
    a run fault: `outcome_for_exception` turns it into the paper's
    `held_fields_below_floor` failure. Not retried — the floor is a property of
    the record at the write boundary, not a refusal of the attempt."""

    def __init__(self, record: "ExtractionRecord"):
        self.record = record
        super().__init__(
            f"paper {record.paper_id}: the record holds {held_count(record)} of "
            f"{expected_count(record)} expected fields, under the floor of half "
            "(R535, R612(f)); it is not stored as an extraction.")


class RunAborted(RuntimeError):
    """9b-FLIP (2(c) R5): the run stopped itself after `CONSECUTIVE_FAILURE_ABORT`
    papers in a row produced nothing usable. Each of those papers' events is
    written before this is raised; the run closes with end_status 'aborted'
    and the abort's reason (R215/C26, wired at 10a-C3)."""


#: Consecutive `extraction_failed` papers after which a run aborts. A14 refusals
#: and `input_exceeds_context` neither count nor reset: they are properties of
#: the paper's input, not evidence that the model or the machine is failing.
CONSECUTIVE_FAILURE_ABORT = 3

#: The A14 codes (R122), which do not count toward the abort.
A14_REASONS = frozenset({PS.REASON_PARSED_TEXT_NOT_RECORDED, PS.REASON_PARSED_TEXT_MISSING,
                         PS.REASON_PARSED_TEXT_MODIFIED})


def counts_toward_abort(outcome) -> bool:
    """A paper recorded as extraction_failed, other than an A14 refusal — which
    includes any record under the floor (N09: one held field of twenty is not
    "something usable"), planned as a paper failure."""
    if isinstance(outcome, ExtractionRecord):
        return floor_failure(outcome) is not None
    return (isinstance(outcome, PaperFailure) and outcome.to_state == "extraction_failed"
            and outcome.reason_code not in A14_REASONS)


class MissingThinkingChannelError(RuntimeError):
    """A think-enabled call returned no reasoning channel.

    REGRESSION-01: this used to be a silent fallback that returned the whole
    response content as the "reasoning trace". On Ollama 0.21.0 that fallback
    fired on *every* Pass 1 call — deepseek-r1 stopped emitting inline `<think>`
    tags and moved thinking to `message.thinking`, so the regex never matched.
    Pass 2 was then primed with the model's first-draft *answer* instead of its
    reasoning, and paraphrased it rather than quoting the paper: local anchored
    rate fell from 54.3% to 10.5% on identical papers.

    Substituting an answer for a reasoning trace is never safe, so absence is now
    an error rather than a fallback.
    """


@dataclass(frozen=True)
class FieldOutcome:
    field_name: str
    kind: str                                  # VALUE | CONTRACT_UNMET | DECLINED
    value: str | None = None
    source_snippet: str | None = None
    confidence: float | None = None
    violation_codes: tuple[str, ...] = ()
    attempts: int = 1
    #: INT-g12-1: every unit a VALUE cites (`materialize.citation_record`), for
    #: a claim whose evidence is cited units. None on the legacy path, whose
    #: snippet is the model's own text and cites no unit.
    citation_record: Mapping | None = None
    #: INT-i12-3: the value Pass 1 stated for this field, set only when the
    #: stored value differs from it (exact after strip).
    pass1_value: str | None = None

    def __post_init__(self):
        if self.kind not in _FIELD_KINDS:
            raise ValueError(f"unknown field outcome kind {self.kind!r}")


@dataclass(frozen=True)
class ExtractionRecord:
    paper_id: int
    arm: str
    run_id: int
    extraction_uid: str
    parsed_text: ParsedTextRef | None
    model: str
    model_digest: str | None
    fields: tuple[FieldOutcome, ...]
    incomplete_fields: tuple[str, ...]
    #: The attempt this record was made at (1-based).
    attempts: int
    stage_name: str
    #: 9b-2c R6 / R224a(1): the value-producing call's request hash — pass 2's,
    #: on both paths (extract_pass2_structured is shared).
    presented_context_sha256: str | None = None
    #: R224a(2): every model call's request hash for this paper's extraction,
    #: in call order (pass 1 / elicitation attempts, pass 2, each retry).
    context_chain: tuple[str, ...] = ()
    #: R224a(2): field_name -> the retry call's request hash, for a field
    #: whose stored source_snippet a retry supplied. Absent for every other
    #: field, including one that was never retried at all.
    snippet_contexts: Mapping[str, str] = field(default_factory=dict)
    #: R620(c): the attempts spent on the paper when this record was kept. Set
    #: by the retry driver at exhaustion; None means the record's own attempt
    #: was the last one spent (a stored first, second or third attempt).
    attempts_spent: int | None = None

    @property
    def spent(self) -> int:
        """Attempts spent on the paper: what `attempts` means on what is stored."""
        return self.attempts if self.attempts_spent is None else self.attempts_spent


@dataclass(frozen=True)
class PaperFailure:
    paper_id: int
    arm: str
    run_id: int
    reason_code: str
    stage_name: str
    detail: Mapping = field(default_factory=dict)
    #: R130: the truncated-attempt telemetry row's fields, for an input-fit failure.
    telemetry: Mapping | None = None

    @property
    def to_state(self) -> str:
        return PS.EXTRACTION_REASONS[self.reason_code]


@dataclass(frozen=True)
class EventPlan:
    field_events: tuple[dict, ...]
    paper_event: dict


# ── Records, built at a write site or a raising site ────────────────────
def _index_offenders(offenders) -> dict[str, tuple[str, ...]]:
    out: dict[str, list[str]] = {}
    for name, why in offenders or ():
        out.setdefault(name, []).append(why)
    return {k: tuple(v) for k, v in out.items()}


def _span_by_name(spans) -> dict[str, Mapping]:
    out = {}
    for s in spans or []:
        d = s if isinstance(s, Mapping) else s.model_dump()
        out.setdefault(d.get("field_name"), d)
    return out


def _value(name, span, attempts, citation_record=None, pass1_value=None) -> FieldOutcome:
    return FieldOutcome(name, VALUE, value=span.get("value"),
                        source_snippet=span.get("source_snippet") or None,
                        confidence=span.get("confidence"), attempts=attempts,
                        citation_record=citation_record, pass1_value=pass1_value)


def diverges(pass1_value: str | None, stored_value: str | None) -> bool:
    """INT-i12-3: the stored value differs from the value Pass 1 stated, exact
    after strip. A field Pass 1 gave no value for cannot diverge."""
    return bool(pass1_value) and (stored_value or "").strip() != pass1_value.strip()


def divergence_kind(pass1_value: str, stored_value: str | None) -> str:
    """`case_or_whitespace` when the difference vanishes under casefold and
    whitespace collapse, else `substantive`."""
    def fold(v):
        return " ".join((v or "").split()).casefold()
    return "case_or_whitespace" if fold(pass1_value) == fold(stored_value) else "substantive"


def legacy_record(*, paper_id: int, arm: str, run_id: int, extraction_uid: str,
                  parsed_text: ParsedTextRef | None, model: str, model_digest: str | None,
                  expected: tuple[str, ...], spans, offenders=(),
                  duplicated: tuple[str, ...] = (), attempts: int = 1,
                  stage_name: str = "extract_pass2",
                  presented_context_sha256: str | None = None,
                  context_chain: tuple[str, ...] = (),
                  snippet_contexts: Mapping[str, str] | None = None) -> ExtractionRecord:
    """The legacy prompt's attempt, per field: a duplicate or an uncited value is
    `contract_unmet`, a span is a value, anything else is incomplete.

    `presented_context_sha256`, `context_chain` and `snippet_contexts` are
    R224a(1)/(2): the value-producing call's hash, the paper's full call
    chain, and any retried field's own hash — the caller (`extract_paper`)
    assembles these; this function only carries them onto the record."""
    by_name, bad = _span_by_name(spans), _index_offenders(offenders)
    fields, incomplete = [], []
    for name in expected:
        if name in duplicated:
            fields.append(FieldOutcome(name, CONTRACT_UNMET, violation_codes=(DUPLICATE_FIELD,),
                                       attempts=attempts))
        elif name in bad:
            fields.append(FieldOutcome(name, CONTRACT_UNMET, violation_codes=bad[name],
                                       attempts=attempts))
        elif name in by_name:
            fields.append(_value(name, by_name[name], attempts))
        else:
            incomplete.append(name)
    return ExtractionRecord(paper_id, arm, run_id, extraction_uid, parsed_text, model,
                            model_digest, tuple(fields), tuple(incomplete), attempts,
                            stage_name, presented_context_sha256=presented_context_sha256,
                            context_chain=context_chain,
                            snippet_contexts=snippet_contexts or {})


def elicited_record(*, paper_id: int, arm: str, run_id: int, extraction_uid: str,
                    parsed_text: ParsedTextRef | None, model: str, model_digest: str | None,
                    expected: tuple[str, ...], states: Mapping[str, str], spans,
                    violations: Mapping[str, tuple[str, ...]], unmet_token: str,
                    escape_token: str, evidenced_token: str, offenders=(),
                    duplicated: tuple[str, ...] = (), attempts: int = 1,
                    stage_name: str = "elicitation_pass1",
                    presented_context_sha256: str | None = None,
                    context_chain: tuple[str, ...] = (),
                    snippet_contexts: Mapping[str, str] | None = None,
                    citation_records: Mapping[str, Mapping] | None = None,
                    pass1_values: Mapping[str, str] | None = None
                    ) -> ExtractionRecord:
    """The elicited path's attempt, from its terminal states: CONTRACT_UNMET ->
    `contract_unmet` with the class-contract violations, the escape token ->
    `declined`, an evidenced field with its span -> a value (unless uncited).

    `citation_records` is field_name -> that field's citation record
    (INT-g12-1); a value carries its field's onto the claim.

    `pass1_values` is field_name -> the value Pass 1 stated (INT-i12-3). A
    value that differs from its field's carries it onto the claim; one that
    agrees carries nothing.

    `presented_context_sha256`, `context_chain` and `snippet_contexts` are
    R224a(1)/(2), same shape as `legacy_record`'s — the elicited path has no
    snippet-retry mechanism, so `snippet_contexts` is always empty here."""
    by_name, bad = _span_by_name(spans), _index_offenders(offenders)
    cited = citation_records or {}
    stated = pass1_values or {}
    fields, incomplete = [], []
    for name in expected:
        state = states.get(name)
        if name in duplicated:
            fields.append(FieldOutcome(name, CONTRACT_UNMET, violation_codes=(DUPLICATE_FIELD,),
                                       attempts=attempts))
        elif state == unmet_token:
            fields.append(FieldOutcome(name, CONTRACT_UNMET,
                                       violation_codes=tuple(violations.get(name, ())),
                                       attempts=attempts))
        elif state == escape_token:
            fields.append(FieldOutcome(name, DECLINED, attempts=attempts))
        elif state == evidenced_token and name in bad:
            fields.append(FieldOutcome(name, CONTRACT_UNMET, violation_codes=bad[name],
                                       attempts=attempts))
        elif state == evidenced_token and name in by_name:
            p1 = stated.get(name)
            fields.append(_value(
                name, by_name[name], attempts, cited.get(name),
                p1 if diverges(p1, by_name[name].get("value")) else None))
        else:
            incomplete.append(name)
    return ExtractionRecord(paper_id, arm, run_id, extraction_uid, parsed_text, model,
                            model_digest, tuple(fields), tuple(incomplete), attempts,
                            stage_name, presented_context_sha256=presented_context_sha256,
                            context_chain=context_chain,
                            snippet_contexts=snippet_contexts or {})


# ── The floor (R535, R612(f)) ────────────────────────────────────────
def held_count(rec: ExtractionRecord) -> int:
    """Fields the record HOLDS: an asserted value (a cited sentinel is a value)
    or a declined outcome. `contract_unmet` is an outcome, not a held field."""
    return sum(1 for f in rec.fields if f.kind in (VALUE, DECLINED))


def expected_count(rec: ExtractionRecord) -> int:
    """Fields the record was asked for: those with an outcome and those that
    never came back."""
    return len(rec.fields) + len(rec.incomplete_fields)


def below_floor(rec: ExtractionRecord) -> bool:
    """True when the record holds fewer than half of the expected fields."""
    return held_count(rec) * 2 < expected_count(rec)


def floor_failure(rec: ExtractionRecord) -> PaperFailure | None:
    """The paper failure a record plans as, or None if it is an extraction.

    A record with no field at all keeps `no_fields_returned`; any other record
    under the floor is `held_fields_below_floor`. The detail carries what the
    attempt produced, since none of it is stored as a claim."""
    if not rec.fields:
        return PaperFailure(rec.paper_id, rec.arm, rec.run_id, PS.REASON_NO_FIELDS_RETURNED,
                            rec.stage_name,
                            detail={"incomplete_fields": list(rec.incomplete_fields)})
    if not below_floor(rec):
        return None
    counts = {k: sum(1 for f in rec.fields if f.kind == k) for k in _FIELD_KINDS}
    return PaperFailure(
        rec.paper_id, rec.arm, rec.run_id, PS.REASON_HELD_FIELDS_BELOW_FLOOR, rec.stage_name,
        detail={"held": held_count(rec), "expected": expected_count(rec),
                "asserted": counts[VALUE], "declined": counts[DECLINED],
                "contract_unmet": counts[CONTRACT_UNMET],
                "contract_unmet_fields": {f.field_name: list(f.violation_codes)
                                          for f in rec.fields if f.kind == CONTRACT_UNMET},
                "incomplete_fields": list(rec.incomplete_fields),
                PAYLOAD_ATTEMPTS: rec.spent, PAYLOAD_KEPT_ATTEMPT: rec.attempts,
                "extraction_uid": rec.extraction_uid,
                "context_chain": list(rec.context_chain)})


# ── Run faults (R531–R533, R612(g)) ──────────────────────────────────
_RUN_FAULT_CLASSES: tuple[type[BaseException], ...] | None = None


def run_fault_classes() -> tuple[type[BaseException], ...]:
    """THE run-fault tuple, declared once (R533: "One owned run-fault predicate").

    A run fault is a condition of the run, not of the paper in hand: the run
    stops and the paper is left untouched — no failure event, no abort count.

    * `sqlite3.Error` — the store, "database is locked" included (R531, R533).
    * `CeilingUnavailable` — the input-fit ceiling could not be read (R532).
    * `ConnectionError`, `httpx.ConnectError`, `httpx.ConnectTimeout` — the
      Ollama server refused the connection or did not accept it in time (R532).
      With ollama 0.6.1 a refused connection reaches the extract loop as the
      builtin `ConnectionError` (the client converts `httpx.ConnectError`), a
      connect timeout as `httpx.ConnectTimeout`.
    * `UndeclaredCall`, `UndeclaredOverride` — a call or an override the
      manifest did not declare (C54, C27).
    * `RunRefused` and every subclass — a run that may not open or proceed.
    * `RunAborted`, `EventRefused`, `CodebookContractError`,
      `ExhaustedWithoutRecord`, `SnippetNotExact` (R5, R534).

    NOT run faults (R532): `TimeoutError`, the overflow family (`InputOverflow`,
    `InputTruncated`, `InputDropped`), and an error response from a server that
    answered (`ollama.ResponseError`, any other `httpx.HTTPError`). They are
    paper outcomes, bounded by the consecutive-failure abort. `ollama_chat`
    turns a failed post-restart call into `TimeoutError` whatever its cause, so
    a connection lost there still reads as a paper outcome.

    Built on first use: three of the classes live in modules that import this one.
    """
    global _RUN_FAULT_CLASSES
    if _RUN_FAULT_CLASSES is None:
        import sqlite3

        import httpx

        from engine.core.effective_config import UndeclaredOverride
        from engine.core.run_manifest import RunRefused, UndeclaredCall
        from engine.elicitation.classes import CodebookContractError
        from engine.elicitation.materialize import SnippetNotExact
        from engine.utils.ollama_client import CeilingUnavailable
        _RUN_FAULT_CLASSES = (
            sqlite3.Error, CeilingUnavailable,
            ConnectionError, httpx.ConnectError, httpx.ConnectTimeout,
            UndeclaredCall, UndeclaredOverride, RunRefused,
            RunAborted, EventRefused, CodebookContractError, ExhaustedWithoutRecord,
            SnippetNotExact,
        )
    return _RUN_FAULT_CLASSES


def is_run_fault(exc: BaseException) -> bool:
    """The one run-fault predicate. Every handler that converts an exception
    into a paper outcome asks it first and re-raises on True."""
    return isinstance(exc, run_fault_classes())


# ── Exceptions -> outcomes ───────────────────────────────────────────
def outcome_for_exception(exc: BaseException, *, paper_id: int, arm: str, run_id: int,
                          stage_name: str):
    """What the extractor's failure branch records for `exc`: the exhausted
    attempt's `ExtractionRecord`, or a `PaperFailure` with its F9 code. A
    record under the floor is returned as its `PaperFailure` (R535, R612(f)),
    whether it arrived on a refusal or from the write boundary.

    A run fault (`is_run_fault`, over `run_fault_classes`) is re-raised, never
    mapped: it is not this paper's outcome.

    Interrupts never reach it: its one caller, the extractor's `record_failure`,
    is called only from `except ParsedTextError` / `except Exception`, which a
    KeyboardInterrupt or `RunInterrupted` passes through. Interrupts are
    run-level (C47) — the manifest closes 'interrupted' and the in-flight paper
    keeps no claim and no event (E-DEADKI).
    """
    import httpx
    from pydantic import ValidationError

    from engine.utils.ollama_client import InputDropped, InputOverflow, InputTruncated
    if is_run_fault(exc):
        raise exc
    if isinstance(exc, HeldFieldsBelowFloor):
        return floor_failure(exc.record)
    if isinstance(exc, (IncompleteExtractionError, UncitedValueError)):
        if exc.record is None:
            raise ExhaustedWithoutRecord(
                f"paper {paper_id}: {type(exc).__name__} exhausted the budget with no "
                "record attached at its raising site (9b-2c R3)") from exc
        return floor_failure(exc.record) or exc.record

    def fail(code, telemetry=None):
        return PaperFailure(paper_id, arm, run_id, code, stage_name,
                            detail={"exception": type(exc).__name__, "message": str(exc)[:500]},
                            telemetry=telemetry)

    if isinstance(exc, ParsedTextError):
        return fail(exc.reason_code)
    fit = {InputOverflow: PS.REASON_INPUT_OVERFLOW_ESTIMATED,
           InputTruncated: PS.REASON_INPUT_TRUNCATED_AT_CEILING,
           InputDropped: PS.REASON_INPUT_DROPPED_BELOW_FLOOR}
    for cls, code in fit.items():
        if isinstance(exc, cls):
            return fail(code, telemetry={"model": exc.model, "done_reason": None,
                                         "prompt_eval_count": getattr(exc, "count", None),
                                         "fields": dict(exc.fields)})
    if isinstance(exc, ValidationError):
        return fail(PS.REASON_RESPONSE_UNPARSEABLE)
    if isinstance(exc, MissingThinkingChannelError):
        return fail(PS.REASON_THINKING_CHANNEL_MISSING)
    if isinstance(exc, (TimeoutError, httpx.HTTPError)) or \
            type(exc).__module__.startswith("ollama"):
        return fail(PS.REASON_MODEL_CALL_FAILED)
    return fail(PS.REASON_UNCLASSIFIED_ERROR)


# ── The plan (pure) ─────────────────────────────────────────────────
def _identity(arm: str, paper_id: int, ref: ParsedTextRef | None) -> dict:
    """The three input-identity payload keys (F2), or nothing if the text is
    unknown — which the writer then refuses (ClaimWithoutInputIdentity)."""
    if ref is None:
        return {}
    return {PAYLOAD_REUSE_KEY: reuse_key(arm, paper_id, ref.sha256),
            PAYLOAD_PARSED_TEXT_SHA256: ref.sha256,
            PAYLOAD_PARSED_TEXT_UID: ref.parsed_text_uid}


def _paper_event(outcome, *, event_type, to_state, from_state, reason_code, payload):
    return dict(event_type=event_type, paper_id=outcome.paper_id, to_state=to_state,
                from_state=from_state, actor_kind="engine", actor_role="system",
                actor_name="extractor", run_id=outcome.run_id, reason_code=reason_code,
                stage_name=outcome.stage_name, payload=payload)


def _supersede_old_text_claims(outcome, live, ident, *, written=frozenset(),
                               extraction_uid=None, sentinels=frozenset()) -> list[dict]:
    """D24 (12d-D24-R1): one `superseded` event per cell, outside `written`, that
    holds a live claim of this arm whose reuse key is not the outcome's — an
    absent key counts as differing. `ident` is the identity of the text the
    outcome was made on; with none (the paper has no recorded text at all) there
    is no new input identity to supersede under, and nothing is planned."""
    key = ident.get(PAYLOAD_REUSE_KEY)
    if key is None:
        return []
    out = []
    for field_name in sorted(live):
        if field_name in written:
            continue
        stale = {ev.claim_id for ev in live[field_name]
                 if ev.payload.get(PAYLOAD_REUSE_KEY) != key}
        if stale:
            event = dict(event_type="superseded", paper_id=outcome.paper_id, arm=outcome.arm,
                         run_id=outcome.run_id, field_name=field_name, actor_kind="engine",
                         actor_role="system", actor_name="extractor", against_claims=stale,
                         reason="input identity changed", payload=dict(ident),
                         sentinels=sentinels)
            if extraction_uid is not None:
                event["extraction_uid"] = extraction_uid
            out.append(event)
    return out


def plan_extraction_events(outcome, *, live: Mapping[str, tuple[LiveClaimEvent, ...]],
                           from_state: str | None, sentinels=frozenset(),
                           current_text: ParsedTextRef | None = None) -> EventPlan:
    """The events one outcome becomes. Pure: no connection, no clock.

    `current_text` is the text a `PaperFailure` was made on — the paper's
    current reference — so the failure can supersede the arm's claims made on an
    earlier text (D24). A record carries its own."""
    if isinstance(outcome, PaperFailure):
        if outcome.reason_code not in PS.EXTRACTION_REASON_CODES:
            raise ValueError(f"reason {outcome.reason_code!r} is not in the closed set (F9)")
        stale = _supersede_old_text_claims(
            outcome, live, _identity(outcome.arm, outcome.paper_id, current_text),
            sentinels=sentinels)
        return EventPlan(tuple(stale), _paper_event(
            outcome, event_type="extraction_failed", to_state=outcome.to_state,
            from_state=from_state, reason_code=outcome.reason_code,
            payload={**dict(outcome.detail), "arm": outcome.arm}))

    rec: ExtractionRecord = outcome
    failure = floor_failure(rec)
    if failure is not None:
        return plan_extraction_events(failure, live=live, from_state=from_state,
                                      sentinels=sentinels, current_text=rec.parsed_text)

    ident = _identity(rec.arm, rec.paper_id, rec.parsed_text)
    key = ident.get(PAYLOAD_REUSE_KEY)
    base = dict(paper_id=rec.paper_id, arm=rec.arm, run_id=rec.run_id,
                extraction_uid=rec.extraction_uid, sentinels=sentinels)
    out: list[dict] = []
    for fo in rec.fields:
        on_cell = live.get(fo.field_name, ())
        if key is not None and any(ev.payload.get(PAYLOAD_REUSE_KEY) == key for ev in on_cell):
            raise ReuseKeyAlreadyClaimed(
                f"paper {rec.paper_id} field {fo.field_name!r}: arm {rec.arm!r} already "
                f"holds a live claim under reuse key {key}; selection should have skipped "
                "this paper (R96). Nothing is written.")
        stale = {ev.claim_id for ev in on_cell}
        if stale:
            out.append(dict(base, event_type="superseded", field_name=fo.field_name,
                            actor_kind="engine", actor_role="system", actor_name="extractor",
                            against_claims=stale, reason="input identity changed",
                            payload=dict(ident)))
        payload = dict(ident)
        if fo.kind == CONTRACT_UNMET:
            # R620(c): the attempts spent on the paper, and the attempt kept.
            payload.update({"violation_codes": list(fo.violation_codes),
                            PAYLOAD_ATTEMPTS: rec.spent, PAYLOAD_KEPT_ATTEMPT: rec.attempts})
        elif fo.kind == VALUE and fo.confidence is not None:
            payload["confidence"] = fo.confidence
        if fo.kind == VALUE and fo.citation_record:
            payload[PAYLOAD_CITATION_RECORD] = fo.citation_record
        if fo.kind == VALUE and fo.pass1_value is not None:
            payload[PAYLOAD_PASS1_VALUE] = fo.pass1_value
        # R224a(2): every claim carries the full call chain; a retried
        # field's snippet also carries the retry's own hash.
        payload[PAYLOAD_CONTEXT_CHAIN] = list(rec.context_chain)
        if fo.field_name in rec.snippet_contexts:
            payload[PAYLOAD_SNIPPET_CONTEXT] = rec.snippet_contexts[fo.field_name]
        out.append(dict(base, event_type=_EVENT_TYPE[fo.kind], field_name=fo.field_name,
                        value=fo.value if fo.kind == VALUE else None,
                        source_snippet=fo.source_snippet if fo.kind == VALUE else None,
                        actor_kind="model", actor_role="extractor", actor_name=rec.model,
                        actor_digest=rec.model_digest,
                        presented_context_sha256=rec.presented_context_sha256,
                        payload=payload))

    # D24: the cells this record gave no outcome (incomplete fields, R140).
    out.extend(_supersede_old_text_claims(
        rec, live, ident, written=frozenset(fo.field_name for fo in rec.fields),
        extraction_uid=rec.extraction_uid, sentinels=sentinels))

    counts = {k: sum(1 for f in rec.fields if f.kind == k) for k in _FIELD_KINDS}
    return EventPlan(tuple(out), _paper_event(
        rec, event_type="extracted", to_state="extracted", from_state=from_state,
        reason_code=None,
        payload={"asserted": counts[VALUE], "contract_unmet": counts[CONTRACT_UNMET],
                 "declined": counts[DECLINED], "incomplete_fields": list(rec.incomplete_fields),
                 PAYLOAD_ATTEMPTS: rec.spent, PAYLOAD_KEPT_ATTEMPT: rec.attempts,
                 "extraction_uid": rec.extraction_uid, "arm": rec.arm, **ident}))


# ── The writer ──────────────────────────────────────────────────────
def write_extraction_events(conn, outcome, *, sentinels=frozenset(),
                            review_dir: str | Path | None = None,
                            paper_event: bool = True) -> EventPlan:
    """Plan `outcome` against the database's live claims and write it: every event
    in one savepoint, one commit, nothing on any refusal.

    A record under the floor is refused with `HeldFieldsBelowFloor` and nothing
    is written: the paper's failure goes through `outcome_for_exception`.

    `paper_event` (U40, R798(c)): with the default, True, the plan's paper event
    is written with its field events, as always. With False the plan is made and
    written exactly as with True — the same planner, savepoint, refusals,
    `claim_inputs` and supersession — and its one paper event is not written, so
    the paper's processing axis does not move: the cloud store's form, whose arm is
    a comparison arm and not the paper's processing (A1-β). A `PaperFailure` with
    `paper_event=False` is refused with `ValueError` before anything is read or
    written: a failure IS its paper event."""
    if not paper_event and isinstance(outcome, PaperFailure):
        raise ValueError(
            f"paper {outcome.paper_id} ({outcome.arm}): a PaperFailure is written as its paper "
            "event; paper_event=False refuses it and nothing is written (R798(c))")
    if isinstance(outcome, ExtractionRecord) and floor_failure(outcome) is not None:
        raise HeldFieldsBelowFloor(outcome)
    by_field: dict[str, list[LiveClaimEvent]] = {}
    for ev in live_claim_events(conn, outcome.paper_id, outcome.arm):
        by_field.setdefault(ev.field_name, []).append(ev)
    processing = effective_state(conn, outcome.paper_id).processing
    # D24: a failed paper supersedes under its CURRENT text's key — the recorded
    # reference, never the file (a refusal's file may be missing or altered).
    # Resolved only when there is something live to supersede.
    current_text = None
    if isinstance(outcome, PaperFailure) and by_field:
        try:
            current_text = resolve_parsed_text(conn, outcome.paper_id)
        except NoParsedText:
            current_text = None
    plan = plan_extraction_events(
        outcome, live={k: tuple(v) for k, v in by_field.items()},
        from_state=None if processing == NO_RECORDED_STATE else processing,
        sentinels=sentinels, current_text=current_text)

    conn.execute("SAVEPOINT extraction_events")
    try:
        for fe in plan.field_events:
            write_field_event(conn, **fe, commit=False)
        if paper_event:
            write_paper_event(conn, **plan.paper_event, commit=False)
        conn.execute("RELEASE extraction_events")
        if conn.in_transaction:
            conn.commit()
    except BaseException:
        if conn.in_transaction:
            conn.execute("ROLLBACK TO extraction_events")
            conn.execute("RELEASE extraction_events")
        raise

    if isinstance(outcome, PaperFailure) and outcome.telemetry and review_dir is not None:
        from engine.core.extraction_telemetry import record_call
        t = outcome.telemetry
        record_call(review_dir, arm=t.get("model") or outcome.arm, paper_id=outcome.paper_id,
                    attempt=1, outcome=TELEMETRY_OUTCOME_INPUT_EXCEEDS_CONTEXT,
                    model=t.get("model"), finish_reason=t.get("done_reason"),
                    pass1_done_reason=t.get("done_reason"),
                    pass1_prompt_eval_count=t.get("prompt_eval_count"),
                    error=outcome.reason_code, extra={"input_fit": dict(t.get("fields", {}))})
    return plan


# ── Readers of what was stored (R535: `incomplete_fields` gets a reader) ──
def incomplete_extractions(conn, *, run_id: int | None = None) -> dict[int, tuple[str, ...]]:
    """paper_id -> the fields its stored extraction never got back.

    Read from each paper's latest `extracted` paper event (its
    `incomplete_fields` payload key), over one run or the whole store. Papers
    whose latest extraction is complete are absent."""
    return {pid: tuple(p["incomplete_fields"])
            for pid, p in _latest_extracted(conn, run_id).items()
            if p.get("incomplete_fields")}


def claimed_text_unreadable_entries(selection) -> list[dict]:
    """INT-i12-69: the run summary's entry for papers the arm already holds whose
    recorded text file is missing or altered — one dict per paper, from the
    selection that found them. `condition` is the parsed-text reason code."""
    return [{"paper_id": pid, "condition": reason, "path": path}
            for pid, reason, path in getattr(selection, "claimed_text_unreadable", ())]


def run_extraction_summary(conn, run_id: int, selection=None) -> dict:
    """What one run stored, from its paper events, and — with `selection` — what
    its selection found without storing (`claimed_text_unreadable`):

    * `stored_incomplete` / `incomplete_fields` — papers stored `extracted`
      with fields missing after the retry budget, and which fields;
    * `all_declined` — papers stored `extracted` whose held fields are all
      declined (no value asserted);
    * `below_floor` — papers failed with `held_fields_below_floor`;
    * `value_divergence` — asserted claims of the run whose stored value
      differs from the value Pass 1 stated (`pass1_value` on the claim,
      INT-i12-3): a count and the fields, split into `case_or_whitespace`
      (the difference vanishes under casefold and whitespace collapse) and
      `substantive`.
    """
    extracted = _latest_extracted(conn, run_id)
    incomplete = {pid: list(p["incomplete_fields"]) for pid, p in extracted.items()
                  if p.get("incomplete_fields")}
    below = conn.execute(
        "SELECT COUNT(DISTINCT paper_id) FROM paper_events WHERE run_id = ? "
        "AND event_type = 'extraction_failed' AND reason_code = ?",
        (run_id, PS.REASON_HELD_FIELDS_BELOW_FLOOR)).fetchone()[0]
    import json
    divergence = {k: {"count": 0, "fields": {}} for k in ("substantive", "case_or_whitespace")}
    for field_name, value, payload in conn.execute(
            "SELECT field_name, value, payload_json FROM field_events WHERE run_id = ? "
            "AND event_type = 'asserted' ORDER BY event_id", (run_id,)):
        stated = json.loads(payload or "{}").get(PAYLOAD_PASS1_VALUE)
        if stated is None:
            continue
        bucket = divergence[divergence_kind(stated, value)]
        bucket["count"] += 1
        bucket["fields"][field_name] = bucket["fields"].get(field_name, 0) + 1
    return {"stored_incomplete": len(incomplete), "incomplete_fields": incomplete,
            "all_declined": sum(1 for p in extracted.values()
                                if not p.get("asserted") and p.get("declined")),
            "below_floor": below, "value_divergence": divergence,
            "claimed_text_unreadable": claimed_text_unreadable_entries(selection)}


def _latest_extracted(conn, run_id: int | None) -> dict[int, dict]:
    import json
    sql = "SELECT paper_id, payload_json FROM paper_events WHERE event_type = 'extracted'"
    args: tuple = ()
    if run_id is not None:
        sql, args = sql + " AND run_id = ?", (run_id,)
    out: dict[int, dict] = {}
    for pid, payload in conn.execute(sql + " ORDER BY event_id", args):
        out[pid] = json.loads(payload or "{}")
    return out

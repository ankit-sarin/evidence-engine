"""The elicited two-pass extraction: Pass 1 cites, the engine materializes,
Pass 2 is primed.

Mirrors `engine.agents.extractor.extract_paper` — same write boundary, same
completeness guard, same atomic store — and differs in what the two passes are
asked for.

  Pass 1  numbered units in, per-class contracts, citations out. Read from the
          **content** channel. Production's Pass 1 reads `message.thinking` and
          discards `message.content`; PRIME-01 measured that discarded draft at
          37.9–42.9% verbatim richness against 0.4% for thinking, so the channel
          production threw away is the channel this design uses. `think` stays
          on: the reasoning still happens, it is simply no longer what Pass 2 is
          primed with.

  Pass 2  the same schema-constrained call as production, primed with
          materialized evidence instead of a free-form trace, and still carrying
          the full paper text (ELICIT-DESIGN-01 C6-Q4).

**The stored snippet is the engine's, not the model's.** Pass 2 emits a
`source_snippet` and it is overwritten with the Pass-1 materialized unit text.
That is the design: evidence is resolved from the unit map, verbatim by
construction, and never retyped by a model. Pass 2 supplies the value, the
confidence and the tier.

  ⚠ **Consequence for measurement, stated here because it is easy to misread
  later.** A materialized quote is ANCHORED by construction, so an anchoring rate
  computed over these spans measures the materializer, not the model — exactly
  the caution ELICIT-01's report raised about reporting "100% ANCHORED". Anchored
  rates from this path are NOT comparable to Run 6's 58.3% or to the ~39–43%
  corrected baseline. The meaningful measures here are citation validity, the
  contract-violation counts, and judge-scored supportedness.

**Value divergence is recorded, not reconciled.** Pass 2 may return a value that
differs from the one Pass 1 stated while citing the same units. The stored value
is Pass 2's (it is the schema-constrained pass). The divergence is recorded on
the claim: its payload carries the value Pass 1 stated under `pass1_value`
(`engine.core.events.PAYLOAD_PASS1_VALUE`), on a record stored after the retry
budget as well as on a first-attempt one, and the run summary
(`extraction_events.run_extraction_summary`) counts the divergent claims and
names their fields, apart for differences of case or whitespace only. A silent
reconciliation would hide the one signal that says priming is not landing.
"""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from engine.agents.extractor import (
    build_extraction_prompt, extract_pass2_structured,
    _LAST_PASS1_TELEMETRY, _LAST_PASS2_TELEMETRY,
)
from engine.core.effective_config import EffectiveConfig, stage_config
from engine.core.citation_guard import (
    STRICT, UncitedValueError, check_citations, enforce_citations,
)
from engine.core.completeness import (
    DuplicateFieldError, IncompleteExtractionError, enforce_completeness,
    enforce_terminal_states, expected_field_names,
)
from engine.core.events import mint_extraction_uid
from engine.core.run_manifest import RunRefused
from engine.core.extraction_events import elicited_record, write_extraction_events
from engine.core.codebook import CODEBOOK_FILENAME, load_codebook
from engine.elicitation import classes as C
from engine.elicitation import materialize as M
from engine.elicitation import terminal as T
from engine.elicitation.contracts import (
    ESCAPE_WITH_CITATION, FIELD_MISSING, INDEX_MALFORMED, INDEX_OUT_OF_RANGE,
    INFERENCE_MALFORMED, INFERENCE_MISSING, STEP_WITHOUT_BASIS, STEPS_MISSING,
    VALUE_MISSING, VALUE_WITHOUT_CITATION, FieldRecord, Pass1Result, Step, check_response,
)
from engine.elicitation.prompts import (
    FEEDBACK_ECHO_CAP, SYSTEM_PASS1, build_feedback_block, build_pass1_prompt,
    build_pass2_priming_message, group_by_class, prompt_field_order,
)
from engine.elicitation.units import UnitMap, build_unit_map
from engine.utils.ollama_client import ollama_chat

logger = logging.getLogger(__name__)


MAX_PASS1_ATTEMPTS = 2          # Ruling 4

#: The telemetry `parse_path` of a Pass-1 attempt refused whole because it named
#: an expected field twice (R118, INT-i12-5). Not one of `parse_container`'s
#: paths: the container parsed, and the response was refused after it.
PARSE_PATH_DUPLICATE_FIELD = "duplicate_field"


def _codebook_path(review_dir: Path) -> Path:
    """Derived from the review directory, never searched (CODEBOOK-AUTH-01).

    `review_dir` is `data/<review_id>`, so this is `codebook_path_for` with the
    id already resolved to a directory. The glob that stood here returned the
    first codebook on the box when the join missed.
    """
    return review_dir / CODEBOOK_FILENAME


def persist_unit_map(unit_map: UnitMap, review_dir: Path, unit_map_dir_name: str) -> Path:
    """Write the paper's unit map for this run, so every cited index is auditable.

    Per paper per run, the shape ELICIT-01 persisted: the whole map, cited or
    not, under `elicitation/<unit_map_dir_name>/unit_maps/`. The directory is
    named by the manifest run (`extractor.unit_map_dir_for`). A claim does not
    depend on this file: its payload's `citation_record` carries every cited
    unit's offsets into the parsed text (INT-g12-1).
    """
    out = review_dir / "elicitation" / unit_map_dir_name / "unit_maps"
    out.mkdir(parents=True, exist_ok=True)
    path = out / f"{unit_map.paper_id}.json"
    path.write_text(json.dumps(unit_map.to_json()))
    return path


def pass1_messages(prompt: str) -> list[dict]:
    """Pass 1's message list — one builder for the call and the prompt hash (R60)."""
    return [{"role": "system", "content": SYSTEM_PASS1},
            {"role": "user", "content": prompt}]


def pass1_prompt(unit_map: UnitMap, codebook: dict, field_names: tuple[str, ...],
                 feedback: str = "") -> str:
    """One Pass-1 attempt's prompt: the elicitation prompt, then any feedback.

    The one composition `run_pass1` sends and the `elicitation_pass1` prompt hash
    renders (12c-E-PIN): attempt 2 is attempt 1's prompt with the typed feedback
    block appended to the STRING."""
    return build_pass1_prompt(unit_map, codebook, field_names) + feedback


def pass2_priming(records: dict[str, FieldRecord], unit_map: UnitMap,
                  order: tuple[str, ...]) -> tuple[str, str]:
    """(priming block, priming message) for the elicited Pass 2.

    The block is the materialized evidence, stored as the result's
    `reasoning_trace`; the message wraps it and is what Pass 2 is sent as its
    `reasoning_trace` argument. The one composition the runtime performs and the
    elicited `extract_pass2` prompt hash renders (12c-E-PIN, 12c-E-PIN-B-R2)."""
    block = M.priming_block(records, unit_map, order)
    return block, build_pass2_priming_message(block)


# ── 12c-E-PIN: sentinels for the prompt hash ─────────────────────────
# A stage's prompt_hash renders every template its runtime call can send,
# through the builders the runtime calls; only model output and paper text are
# placeholders (12c-E-PIN-R1). Values, inferences and step texts below stand in
# for model output; unit text stands in for paper text. Field names and classes
# are the codebook's own, because the runtime sends them.
SENTINEL_PRIMING_TEXT = "Unit one has words. Unit two has words."   # two units: "S1, S2"
_SENTINEL_LONG_VALUE = "V" * (FEEDBACK_ECHO_CAP + 1)               # reaches the truncation marker


# The two sentinels as tables: one (class, record factory) per record, in the
# order the records are rendered. A record's field is the next codebook field of
# its class, so the tables are also the sentinels' field requirement
# (`sentinel_requirement`) — there is no second count to drift from them.
_FEEDBACK_SENTINEL = (
    (C.STATED, lambda name, cb: FieldRecord(
        name, C.STATED, _SENTINEL_LONG_VALUE, False, bad_indices=("S9", 9),
        violations=(VALUE_WITHOUT_CITATION, INDEX_MALFORMED, INDEX_OUT_OF_RANGE))),
    (C.INFERABLE, lambda name, cb: FieldRecord(
        name, C.INFERABLE, "V", False, inference="I",
        violations=(VALUE_WITHOUT_CITATION, INFERENCE_MISSING, INFERENCE_MALFORMED))),
    (C.JUDGMENT, lambda name, cb: FieldRecord(
        name, C.JUDGMENT, "V", False, steps=(Step("T"),),
        violations=(VALUE_WITHOUT_CITATION, STEPS_MISSING, STEP_WITHOUT_BASIS))),
    (C.STATED, lambda name, cb: FieldRecord(name, C.STATED, "", False,
                                            violations=(FIELD_MISSING,))),
    (C.STATED, lambda name, cb: FieldRecord(name, C.STATED, "", False,
                                            violations=(VALUE_MISSING,))),
    (C.STATED, lambda name, cb: FieldRecord(name, C.STATED, C.escape_token(cb), True,
                                            indices=(1,), violations=(ESCAPE_WITH_CITATION,))),
)
_PRIMING_SENTINEL = (
    (C.STATED, lambda name, cb: FieldRecord(name, C.STATED, "V", False, indices=(1, 2))),
    (C.INFERABLE, lambda name, cb: FieldRecord(name, C.INFERABLE, "V", False,
                                               indices=(1,), inference="I")),
    (C.JUDGMENT, lambda name, cb: FieldRecord(
        name, C.JUDGMENT, "V", False, indices=(1,),
        steps=(Step("T1", (1, 2)), Step("T2", (), True)))),
)


class ElicitationSentinelUnsatisfiable(RunRefused):
    """The review's codebook has too few fields of some class for the elicited
    prompt-hash sentinels (12c-E-SENTINEL). Raised from the render, which
    `open_run` reaches through `resolve_run` before it writes anything."""


def sentinel_requirement() -> dict[str, int]:
    """Fields needed per class: for each class, the most records any one
    sentinel table gives it. Counted from the tables themselves."""
    need = {cls: 0 for cls in C.CLASSES}
    for table in (_FEEDBACK_SENTINEL, _PRIMING_SENTINEL):
        for cls in C.CLASSES:
            need[cls] = max(need[cls], sum(1 for c, _ in table if c == cls))
    return need


def check_sentinel_fields(codebook: dict, field_names: tuple[str, ...],
                          codebook_path) -> dict[str, list[str]]:
    """The codebook's field names per class, or a named refusal if any class has
    fewer than `sentinel_requirement()` asks — before any index is taken."""
    have = _names_by_class(codebook, field_names)
    short = [(cls, n, len(have[cls])) for cls, n in sentinel_requirement().items()
             if len(have[cls]) < n]
    if short:
        detail = "; ".join(f"{cls.upper()}: {n} required, {got} present" for cls, n, got in short)
        raise ElicitationSentinelUnsatisfiable(
            f"run refused: the codebook {codebook_path} has too few fields for the elicited "
            f"prompt-hash sentinels — {detail}. An elicited run cannot be pinned against it. "
            "An adaptive sentinel is row E-SENTINEL-ADAPT.")
    return have


def _sentinel_records(table, codebook: dict, field_names: tuple[str, ...],
                      codebook_path) -> dict[str, FieldRecord]:
    have = check_sentinel_fields(codebook, field_names, codebook_path)
    pools = {cls: iter(names) for cls, names in have.items()}
    recs = (make(next(pools[cls]), codebook) for cls, make in table)
    return {r.field_name: r for r in recs}


def _sentinel_codebook(spec, codebook_path) -> tuple[dict, tuple[str, ...], object]:
    from engine.core.codebook import load_codebook_for
    cb = load_codebook(codebook_path) if codebook_path else load_codebook_for(spec.review_id)
    path = codebook_path or cb.path
    return cb.raw, expected_field_names(spec, path), path


def _names_by_class(codebook: dict, field_names: tuple[str, ...]) -> dict[str, list[str]]:
    grouped = group_by_class(codebook, field_names)
    return {cls: [f["name"] for f in grouped[cls]] for cls in C.CLASSES}


def sentinel_pass1_prompt(spec, codebook_path=None, feedback: str = "") -> str:
    """The Pass-1 prompt over the resolver's sentinel text, for the prompt hash."""
    from engine.core.effective_config import SENTINEL_TEXT
    codebook, names, _ = _sentinel_codebook(spec, codebook_path)
    return pass1_prompt(build_unit_map(0, SENTINEL_TEXT), codebook, names, feedback)


def sentinel_pass1_result(codebook: dict, field_names: tuple[str, ...],
                          n_units: int, codebook_path=None) -> Pass1Result:
    """An attempt-1 result whose feedback block reaches every template it can
    send: all ten FATAL codes, each class's accompaniment (VALUE_WITHOUT_CITATION
    on every class), the unresolved-index line, the inference and step lines,
    and the echo's truncation marker."""
    records = _sentinel_records(_FEEDBACK_SENTINEL, codebook, field_names, codebook_path)
    return Pass1Result(records=records, parse_path="sentinel", n_units=n_units)


def sentinel_feedback_block(spec, codebook_path=None) -> str:
    """Attempt 2's feedback over `sentinel_pass1_result`, built by the runtime's
    own `build_feedback_block` against the attempt-1 sentinel unit map."""
    from engine.core.effective_config import SENTINEL_TEXT
    codebook, names, path = _sentinel_codebook(spec, codebook_path)
    n_units = build_unit_map(0, SENTINEL_TEXT).n
    return build_feedback_block(sentinel_pass1_result(codebook, names, n_units, path), codebook)


def sentinel_priming_message(spec, codebook_path=None) -> str:
    """The elicited Pass-2 priming message over one EVIDENCED record per class,
    reaching every branch the runtime sends: cited units, a declared inference,
    a step citing two units and a criteria-application step, the Pass-1 value.
    `evidence_block`'s escape branch is left out: Pass 2 is primed with
    EVIDENCED_VALUE records only, so the runtime never sends it (12c-E-PIN-B-R1)."""
    codebook, names, path = _sentinel_codebook(spec, codebook_path)
    records = _sentinel_records(_PRIMING_SENTINEL, codebook, names, path)
    order = tuple(n for n in prompt_field_order(codebook, names) if n in records)
    return pass2_priming(records, build_unit_map(0, SENTINEL_PRIMING_TEXT), order)[1]


def run_pass1(unit_map: UnitMap, codebook: dict, field_names: tuple[str, ...],
              paper_id: int, *,
              feedback: str = "", cfg: EffectiveConfig,
              ) -> tuple[Pass1Result, dict]:
    """Elicit citations. Returns (checked result, call telemetry).

    `feedback` is appended to the prompt STRING, not sent as a separate message,
    so the input-fit guard in `ollama_chat` measures it with the rest of the
    request: a correction that would overflow the context is refused or reported
    like any other input (INPUT-FIT-01), never truncated silently.
    """
    prompt = pass1_prompt(unit_map, codebook, field_names, feedback)

    # R224a(2): this attempt's hash rides in the telemetry dict rather than
    # changing this function's return shape — `elicit`'s two-attempt loop
    # already carries telemetry per attempt, in call order.
    response, req_hash = ollama_chat(paper_id=paper_id, messages=pass1_messages(prompt),
                                     return_request_hash=True, **cfg.kwargs())
    raw = response.message.content or ""
    thinking = getattr(response.message, "thinking", None) or ""
    pec = getattr(response, "prompt_eval_count", None)

    call = {
        "pass1_prompt_chars": len(prompt),
        "pass1_feedback_chars": len(feedback),
        "pass1_prompt_eval_count": pec,
        "pass1_eval_count": getattr(response, "eval_count", None),     # U22, R768(b)(iii)
        "pass1_content_chars": len(raw),
        "pass1_thinking_chars": len(thinking),
        "pass1_done_reason": getattr(response, "done_reason", None),
        "pass1_raw_content": raw,
        "pass1_request_hash": req_hash,
    }
    try:
        result = check_response(raw, unit_map, codebook, field_names)
    except DuplicateFieldError as exc:
        # R224a: this call succeeded and its hash exists, but the exception
        # unwinds past `return` below — attach it here or it is lost, the
        # same "no return occurred" loss `ollama_chat`'s own refusal paths
        # have (10a-C8-B A1).
        exc.request_hash = req_hash
        # INT-i12-5: and the call's telemetry, for a caller that keeps the
        # attempt on record without a result (`elicit`, attempt 2). No record
        # was built — the response is refused whole (R118) — so the per-field
        # summary is empty and the duplicated names say why.
        exc.telemetry = {**call, "elicitation_version": C.ELICITATION_VERSION,
                         "parse_path": PARSE_PATH_DUPLICATE_FIELD, "n_units": unit_map.n,
                         "unknown_fields": [], "failed_fields": [], "fields": {},
                         "duplicated_fields": list(exc.duplicated)}
        raise
    telemetry = {**call, **result.telemetry()}
    return result, telemetry


def elicit(unit_map: UnitMap, codebook: dict, field_names: tuple[str, ...],
           paper_id: int, *,
           cfg: EffectiveConfig,
           ) -> tuple[Pass1Result, int, list[dict]]:
    """Ruling 4's bounded, feedback-carrying Pass-1 loop.

    Two attempts at most. Attempt 2 runs only if attempt 1 left a field failing,
    and it carries the typed feedback block, so the second request differs from
    the first in exactly the way F7 says the old one did not. Acceptance is
    `terminal.accept_attempt`'s strict-inequality rule.

    Returns (accepted result, accepted attempt number, per-attempt telemetry).
    Both attempts' telemetry is returned whichever one wins: a retry that
    regressed is a measurement, and discarding the losing attempt would delete
    the only evidence that the feedback did not land. The stored telemetry row
    keeps each attempt's raw response and request hash under `attempts`
    (R571(e)).

    **A duplicate on attempt 2 (INT-i12-5).** An attempt-2 response that names
    an expected field twice is refused whole (R118: it is not collapsed
    last-wins), so it produced no usable result — exactly as an unparseable
    attempt 2 produces none that can win. Attempt 1's result is the elicited
    result. Attempt 2's call stays on record: its telemetry entry (with the
    duplicated field names and its raw response) is returned, so its request
    hash is in the paper's context chain after attempt 1's. Nothing of it is
    merged into attempt 1's result. A duplicate on attempt 1 is not handled
    here: with no earlier result to keep it propagates, as before.
    """
    first, tel_first = run_pass1(unit_map, codebook, field_names, paper_id, cfg=cfg)
    tels = [tel_first]
    second = None

    if first.failed_fields and MAX_PASS1_ATTEMPTS > 1:
        feedback = build_feedback_block(first, codebook)
        try:
            second, tel_second = run_pass1(
                unit_map, codebook, field_names, paper_id, feedback=feedback,
                cfg=cfg,
            )
        except DuplicateFieldError as exc:
            tels.append(exc.telemetry)
            logger.warning(
                "Paper %d: Pass-1 attempt 2 named %s more than once and is refused whole "
                "(R118); attempt 1's result is kept, with %d field(s) failing.",
                paper_id, list(exc.duplicated), len(first.failed_fields),
            )
            return first, 1, tels
        tels.append(tel_second)

    accepted, n = T.accept_attempt(first, second, codebook)
    if second is not None:
        logger.info(
            "Paper %d: Pass-1 attempt 1 failed %d field(s), attempt 2 failed %d — "
            "accepted attempt %d.",
            paper_id, len(first.failed_fields), len(second.failed_fields), n,
        )
    return accepted, n, tels


def _token_span(field_name: str, token: str, tier: int):
    """A terminal-state span: the state occupies the value column, nothing else.

    Empty snippet and zero confidence are not decoration. They are what makes
    the row self-describing to a reader who has never heard of the token: there
    is no evidence here and the engine is not claiming any (D6).
    """
    from engine.agents.models import EvidenceSpan

    return EvidenceSpan(field_name=field_name, value=token,
                        source_snippet="", confidence=0.0, tier=tier)


def extract_paper_elicited(
    paper_id: int,
    paper_text: str,
    spec,
    db,
    unit_map_dir_name: str,
    model_digest: str | None = None,
    attempt: int | None = None,
    run_id: int | None = None,
    parsed_text_ref=None,
):
    """Full elicited two-pass extraction for one paper, storing the result.

    `run_id` and `parsed_text_ref` go only into the record a refusal carries
    (9b-2c R3), so an exhausted budget can store per field; nothing else reads
    them until the flip.

    Under Ruling 1 a Pass-1 contract failure no longer refuses the PAPER. Each
    failing field takes the CONTRACT_UNMET terminal state and stores no value;
    the fields that met their contracts are stored normally. What still raises
    before any INSERT: an input that does not fit the model's context
    (`InputOverflow` / `InputTruncated` / `InputDropped`, from the input-fit guard
    in `ollama_chat`), a missing or illegal terminal state (`TerminalStateError`), an incomplete
    Pass-2 result (`IncompleteExtractionError`) and an uncited value at the write
    boundary (`UncitedValueError`). All twenty states are written in one
    transaction or none are.
    """
    from engine.agents.models import EvidenceSpan, ExtractionResult

    review_dir = Path(db.db_path).parent
    cb_path = _codebook_path(review_dir)
    _cb = load_codebook(cb_path)
    codebook = _cb.raw
    codebook_hash = _cb.semantic_hash
    field_names = expected_field_names(spec, cb_path)
    tiers = {f["name"]: int(f.get("tier", 1)) for f in codebook["fields"]}

    # Model, options and the per-pass think policy come from the one resolver.
    cfg_p1 = stage_config("elicitation_pass1", spec)
    cfg_p2 = stage_config("extract_pass2", spec)
    model_name = cfg_p1.model

    unit_map = build_unit_map(paper_id, paper_text)
    persist_unit_map(unit_map, review_dir, unit_map_dir_name)

    escape_tok = C.escape_token(codebook)
    unmet_tok = C.contract_unmet_token(codebook)
    # INT-g12-1: field -> its citation record, filled as each span is built.
    citation_records: dict[str, dict] = {}
    # INT-i12-3: field -> the value Pass 1 stated, for every evidenced field
    # Pass 2 answered. The record builder keeps it on a claim that differs.
    pass1_values: dict[str, str] = {}

    def _record(states, spans=(), violations=None, offenders=(), duplicated=(),
               presented_context_sha256=None, context_chain=()):
        """9b-2c R3: this attempt's record as built so far, for a refusal.

        `presented_context_sha256`/`context_chain` (R224a(1)/(2)) are the
        caller's own — each call site below has different hashes in scope at
        the point it can raise."""
        return elicited_record(
            paper_id=paper_id, arm=getattr(getattr(spec, "extraction_models", None),
                                           "arm", None) or model_name,
            run_id=run_id, extraction_uid=mint_extraction_uid(),
            parsed_text=parsed_text_ref, model=model_name, model_digest=model_digest,
            expected=field_names, states=states, spans=spans,
            violations=violations or {}, unmet_token=unmet_tok, escape_token=escape_tok,
            evidenced_token=C.EVIDENCED_VALUE, offenders=offenders,
            duplicated=duplicated, attempts=attempt or 1,
            presented_context_sha256=presented_context_sha256,
            context_chain=context_chain, citation_records=citation_records,
            pass1_values=pass1_values)

    try:
        p1, accepted_attempt, pass1_tels = elicit(
            unit_map, codebook, field_names, paper_id, cfg=cfg_p1,
        )
    except DuplicateFieldError as exc:
        # R118: a field answered twice in Pass 1. Nothing else is built yet.
        # R224a: the one call that ran is the only thing that can name its
        # own hash — `run_pass1` attached it to the exception (`exc.request_hash`).
        exc.arm = model_name
        ctx_hash = getattr(exc, "request_hash", None)
        exc.record = _record({}, duplicated=exc.duplicated,
                             presented_context_sha256=ctx_hash,
                             context_chain=(ctx_hash,) if ctx_hash else ())
        raise
    p1_tel = pass1_tels[accepted_attempt - 1]
    pass1_hashes = tuple(tel["pass1_request_hash"] for tel in pass1_tels)
    states = T.terminal_states(p1, codebook)
    n_unmet = T.n_contract_unmet(states, codebook)
    n_evidenced = T.n_evidenced(states)

    _LAST_PASS1_TELEMETRY.clear()
    _LAST_PASS1_TELEMETRY.update(
        thinking_present=bool(p1_tel["pass1_thinking_chars"]),
        thinking_chars=p1_tel["pass1_thinking_chars"],
        parse_branch=f"elicitation:{p1.parse_path}",
        finish_reason=p1_tel["pass1_done_reason"],
        prompt_eval_count=p1_tel["pass1_prompt_eval_count"],
        eval_count=p1_tel["pass1_eval_count"],              # the accepted attempt's (U22)
        elicitation={
            **p1_tel,
            "unit_map_dir": unit_map_dir_name,
            "accepted_attempt": accepted_attempt,
            "n_pass1_attempts": len(pass1_tels),
            "terminal_states": states,
            "n_contract_unmet": n_unmet,
            "n_evidenced": n_evidenced,
            "attempts": [
                {
                    "attempt": i,
                    "parse_path": tel["parse_path"],
                    "failed_fields": tel["failed_fields"],
                    "n_failed": len(tel["failed_fields"]),
                    "feedback_chars": tel.get("pass1_feedback_chars", 0),
                    "prompt_chars": tel["pass1_prompt_chars"],
                    "prompt_eval_count": tel["pass1_prompt_eval_count"],
                    "eval_count": tel["pass1_eval_count"],              # each attempt's (U22)
                    "fields": tel["fields"],
                    # R571(e): each attempt's raw response and request hash,
                    # the rejected attempt's included.
                    "raw_content": tel["pass1_raw_content"],
                    "request_hash": tel["pass1_request_hash"],
                    # INT-i12-5: the expected fields an attempt named twice;
                    # non-empty only for an attempt 2 refused whole for it.
                    "duplicated_fields": tel.get("duplicated_fields", []),
                }
                for i, tel in enumerate(pass1_tels, start=1)
            ],
        },
    )

    order = prompt_field_order(codebook, field_names)
    evidenced = {n for n, s in states.items() if s == C.EVIDENCED_VALUE}
    priming, priming_msg = pass2_priming(
        {n: r for n, r in p1.records.items() if n in evidenced}, unit_map,
        tuple(n for n in order if n in evidenced),
    )

    # Pass 2 supplies values, and only EVIDENCED_VALUE fields take one. A paper
    # with none of them has nothing for a 32B call to answer, so it does not
    # make one -- the terminal states are already complete without it.
    pass2_values: dict[str, EvidenceSpan] = {}
    schema_hash = codebook_hash
    pass2_hash = None
    if n_evidenced:
        pass2_prompt = build_extraction_prompt(paper_text, spec, cb_path)
        # R224a(1): the structured pass's hash is presented_context_sha256.
        result, pass2_hash = extract_pass2_structured(
            pass2_prompt, priming_msg, spec, paper_id, cfg=cfg_p2,
            codebook_hash=codebook_hash, return_request_hash=True,
        )
        schema_hash = result.codebook_hash
        names = [s.field_name for s in result.fields]
        duplicated = tuple(sorted({n for n in names if names.count(n) > 1
                                   and n in field_names}))
        if duplicated:
            # R118: Pass 2 answered a field twice; neither copy is chosen.
            raise DuplicateFieldError(
                paper_id=paper_id, arm=model_name, duplicated=duplicated,
                n_expected=len(field_names), attempt=attempt,
                record=_record(states, duplicated=duplicated,
                               presented_context_sha256=pass2_hash,
                               context_chain=pass1_hashes + (pass2_hash,)))
        for span in result.fields:
            pass2_values[span.field_name] = span
    else:
        logger.warning(
            "Paper %d: no field met its evidence contract — %d CONTRACT_UNMET, "
            "%d escape. Pass 2 skipped; the terminal states are the extraction.",
            paper_id, n_unmet, len(states) - n_unmet,
        )

    # R224a(1)/(2): pass 2's hash when it ran; otherwise the accepted pass-1
    # attempt's hash is the only call that produced anything for this paper —
    # every terminal state (all CONTRACT_UNMET/escape here) came from it.
    elicited_presented = pass2_hash if pass2_hash is not None else p1_tel["pass1_request_hash"]
    elicited_chain = pass1_hashes + ((pass2_hash,) if pass2_hash is not None else ())

    # ── Build one span per field, in prompt order, from its terminal state ──
    spans: list[EvidenceSpan] = []
    citation_counts: dict[str, int] = {}
    for name in order:
        state = states.get(name)
        if state == unmet_tok:
            spans.append(_token_span(name, unmet_tok, tiers.get(name, 1)))
            citation_counts[name] = 0
        elif state == escape_tok:
            spans.append(_token_span(name, escape_tok, tiers.get(name, 1)))
            citation_counts[name] = 0
        elif state == C.EVIDENCED_VALUE:
            span = pass2_values.get(name)
            if span is None:
                continue          # Pass 2 dropped it; completeness will speak
            rec = p1.records[name]
            if rec.value:
                pass1_values[name] = rec.value
            spans.append(EvidenceSpan(
                field_name=name,
                value=span.value,
                source_snippet=M.source_snippet(rec, unit_map, paper_text),
                confidence=span.confidence,
                tier=span.tier,
            ))
            citation_counts[name] = len(rec.indices)
            cited = M.citation_record(rec, unit_map, paper_text)
            if cited is not None:
                citation_records[name] = cited

    span_dicts = [
        {"field_name": s.field_name, "value": s.value,
         "source_snippet": s.source_snippet, "confidence": s.confidence}
        for s in spans
    ]

    violations = {n: (r.fatal or r.violations) for n, r in p1.records.items()}
    try:
        enforce_terminal_states(
            states, field_names, T.state_vocabulary(codebook),
            paper_id=paper_id, arm=model_name, attempt=attempt,
        )
        enforce_completeness(span_dicts, field_names, paper_id=paper_id, arm=model_name,
                             attempt=attempt)
        enforce_citations(
            span_dicts, paper_id=paper_id, arm=model_name, mode=STRICT,
            escape_token=escape_tok,
            absence_sentinels=C.absence_sentinels(codebook),
            citation_counts=citation_counts, contract_unmet_token=unmet_tok,
            attempt=attempt,
        )
    except (IncompleteExtractionError, UncitedValueError) as exc:
        # 9b-2c R3: the refusal carries this attempt's record.
        exc.record = _record(
            states, span_dicts, violations,
            offenders=check_citations(
                span_dicts, escape_token=escape_tok,
                absence_sentinels=C.absence_sentinels(codebook), mode=STRICT,
                citation_counts=citation_counts, contract_unmet_token=unmet_tok,
            ).offenders,
            presented_context_sha256=elicited_presented, context_chain=elicited_chain)
        raise

    _LAST_PASS2_TELEMETRY.setdefault("model", model_name)
    _LAST_PASS2_TELEMETRY["n_contract_unmet"] = n_unmet
    _LAST_PASS2_TELEMETRY["accepted_pass1_attempt"] = accepted_attempt

    stored = ExtractionResult(
        paper_id=paper_id, fields=spans,
        reasoning_trace=priming,          # the materialized evidence IS the trace
        model=model_name,
        codebook_hash=schema_hash,
        extracted_at=datetime.now(timezone.utc),
    )
    # 9b-FLIP (R111): every field's terminal state becomes its event — a value
    # asserted, CONTRACT_UNMET as contract_unmet with its class-contract
    # violations, the escape token as declined — in one transaction with the
    # `extracted` paper event. Nothing is written to the legacy extraction tables.
    write_extraction_events(
        db._conn,
        _record(states, span_dicts, violations,
               presented_context_sha256=elicited_presented, context_chain=elicited_chain),
        sentinels=frozenset(_cb.absence_sentinels), review_dir=review_dir)
    return stored

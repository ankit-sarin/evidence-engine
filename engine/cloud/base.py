"""Shared logic for cloud extraction arms."""

import copy
import json
import logging
import math
import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import NamedTuple

from engine.agents.extractor import build_extraction_prompt
from engine.core.codebook import CODEBOOK_FILENAME, load_codebook
from engine.agents.models import ExtractionOutput
from engine.core.citation_guard import LEGACY, enforce_citations
from engine.core.completeness import (
    MAX_COMPLETENESS_ATTEMPTS,
    IncompleteExtractionError,
    check_completeness,
    drop_unexpected,
    enforce_completeness,
    expected_field_names,
)
from engine.core.effective import corpus_id_sql
from engine.core.effective_config import cloud_stage_config, sha256_canonical
from engine.core.events import mint_extraction_uid
from engine.core.extraction_events import legacy_record, write_extraction_events
from engine.core.extraction_telemetry import record_call
from engine.core.parsed_text import NoParsedText, read_parsed_text, resolve_parsed_text
from engine.core.review_spec import ReviewSpec, load_review_spec

logger = logging.getLogger(__name__)


#: The system instruction every cloud arm sends. One literal, shared by both
#: providers and by the resolver's prompt hash, so the hash covers what is sent.
SYSTEM_MESSAGE = (
    "You are a systematic review data extractor. "
    "Output valid JSON matching the requested schema. "
    "Be thorough and cite source text for every extracted value."
)

#: What leaves the machine, as a run manifest records it (S3g, C16). Every
#: component of the outbound request is enumerated in MANIFEST-01 Phase 1 P7.
PAYLOAD_DESCRIPTION = (
    "Per enabled cloud arm, per corpus paper: one HTTPS request to the provider's "
    "public API containing a fixed system instruction, the review's extraction "
    "codebook rendered as a prompt, the paper's complete parsed full text, and the "
    "arm's declared request parameters. No database content other than the paper "
    "text, no identifiers beyond what the paper itself contains, and no PDF bytes "
    "leave the machine."
)


class CloudTablesMissing(RuntimeError):
    """U35 (R855(b)(4)): the database an extractor was built on lacks a cloud table. The
    constructor creates no table and no file; migration 014 creates the tables."""


def pending_papers(conn, arm: str) -> list[dict]:
    """The corpus papers with no cloud extraction for `arm`, read on `conn` (U35,
    R855(b)(3)): the one body of `CloudExtractorBase.get_pending_papers` and of the cloud
    script's `--dry-run`. Reads only."""
    corpus_sql, corpus_params = corpus_id_sql(conn, "p.id")
    cur = conn.execute(
        f"""SELECT p.id AS paper_id, p.title, p.authors, p.year
           FROM papers p
           WHERE {corpus_sql}
           AND p.id NOT IN (
               SELECT ce.paper_id FROM cloud_extractions ce WHERE ce.arm = ?
           )
           ORDER BY p.id""",
        (*corpus_params, arm),
    )
    names = [d[0] for d in cur.description]
    return [dict(zip(names, r)) for r in cur.fetchall()]


def arm_progress(conn, arm: str) -> dict:
    """Progress figures for `arm`, read on `conn` (U35, R855(b)(3)): the one body of
    `CloudExtractorBase.get_progress` and of the cloud script's `--progress`. Reads only."""
    corpus_sql, corpus_params = corpus_id_sql(conn, "id")
    total = conn.execute(
        f"SELECT COUNT(*) FROM papers WHERE {corpus_sql}", corpus_params
    ).fetchone()[0]

    completed = conn.execute(
        "SELECT COUNT(*) FROM cloud_extractions WHERE arm = ?",
        (arm,),
    ).fetchone()[0]

    total_cost = conn.execute(
        "SELECT COALESCE(SUM(cost_usd), 0) FROM cloud_extractions WHERE arm = ?",
        (arm,),
    ).fetchone()[0]

    return {
        "total_papers": total,
        "completed": completed,
        "remaining": total - completed,
        "total_cost_usd": round(total_cost, 4),
    }


#: U29 (R800(c), (e)): how a transport classifies a returned response's finish.
FINISH_COMPLETE, FINISH_TRUNCATED, FINISH_REFUSED = "complete", "truncated", "refused"

#: U34 (R850(b)(2)): the longest wait, in whole seconds, a rate-limit error's
#: `retry-after` header can ask of a cloud run. The figure is the pinned SDKs' own
#: bound (their retry code uses a parsed value only when `0 < retry_after <= 60`).
RETRY_AFTER_MAX_SECONDS = 60


class CostCeilingReached(Exception):
    """U33 (R843(b)(3)): the paid figure passed the run's cost ceiling on an incomplete
    attempt that still had attempts left, so the identical request is not re-issued.
    Raised by `extract_with_completeness`, after that attempt's telemetry row
    (`incomplete_ceiling`). It is not an `IncompleteExtractionError` and not a run
    fault, and it is never retried: each transport's `run()` catches it in a clause of
    its own, leaves the paper pending and uncounted, and stops."""

    def __init__(self, paper_id: int, arm: str, paid_cost: float, ceiling: float, attempt: int):
        self.paper_id, self.arm = paper_id, arm
        self.paid_cost, self.ceiling, self.attempt = paid_cost, ceiling, attempt
        super().__init__(
            f"Paper {paper_id} ({arm}): paid ${paid_cost:.2f} is past the cost ceiling "
            f"${ceiling:.2f} after attempt {attempt}; the request is not re-issued")


class ResponseReading(NamedTuple):
    """What a transport's `read_response` returns (R800(e)): the response's text and
    thinking (R800(d)'s digest inputs), its finish classified as complete, truncated
    or refused, the provider's own field and value for the detail, and an optional
    note (`refusal text present`, R800(c))."""
    text: str | None
    thinking: str | None
    finish: str
    field: str
    value: str | None
    note: str | None = None


def outbound_messages(prompt: str) -> list[dict]:
    """The provider-neutral message list a cloud arm sends (system + user)."""
    return [{"role": "system", "content": SYSTEM_MESSAGE},
            {"role": "user", "content": prompt}]


class CloudExtractorBase:
    """Base class for cloud API extraction arms.

    The arm an extraction writes to is the spec-declared arm (C20, R64): its
    name, model and request parameters come from the spec's `arms` block through
    the resolver, and its price from `cloud.prices`. There is no class-constant
    arm name, no default model and no default price.
    """

    PROVIDER: str = ""  # "openai" | "anthropic" — the transport, not the arm

    #: U33 (R843(b)(1), (2)): what one `run()` call paid — the cost of every provider
    #: call that returned, whatever became of its response — with the count of those
    #: calls and of the calls that raised (no usage exists for one, so it is counted
    #: and not priced). Set to zero by `begin_cost_accounting` at the start of each
    #: `run()`; `_cost_ceiling` is that run's `max_cost_usd`, None for no ceiling.
    paid_cost: float = 0.0
    calls_returned: int = 0
    calls_raised: int = 0
    _cost_ceiling: float | None = None

    def __init__(self, db_path: str, review_spec_path: str, arm_name: str | None = None):
        self.db_path = db_path
        self.spec = load_review_spec(review_spec_path)
        self._review_dir = Path(db_path).parent
        if self.PROVIDER:
            self.arm_name = self._resolve_arm(arm_name)
            self.stage_cfg = cloud_stage_config(self.spec, self.arm_name)
            self.model_string = self.stage_cfg.model
            price = self.spec.cloud.prices.get(self.arm_name)
            if price is None:
                raise ValueError(
                    f"arm {self.arm_name!r} has no price in the spec's cloud.prices; "
                    "there is no default price (S3g, C5)")
            self.cost_input_per_m = price.input_per_m
            self.cost_output_per_m = price.output_per_m
        else:
            self.arm_name = arm_name or ""
        #: Set by the runner to record each call in `run_calls` (S3b).
        self.run_id: int | None = None
        self.last_request_hash: str | None = None
        #: U40 (R798(d)): (paper_id, ParsedTextRef) of the last text loaded, and
        #: (paper_id, [request hash, …]) of the sends made for one paper.
        self._text_ref = None
        self._request_chain = None

        # The prompt is built from the codebook, so its content is recorded
        # beside the spec-derived schema hash (CODEBOOK-AUTH-01). Loaded from
        # the DATABASE's own directory, which is this review's root.
        self._codebook = load_codebook(self._review_dir / CODEBOOK_FILENAME)
        self.codebook_hash = self._codebook.semantic_hash
        self.codebook_sha256 = self._codebook.sha256

        # Field set the prompt asks for — the completeness guard's reference.
        # Derived once per run from the spec, cross-checked against the codebook.
        self.expected_fields = expected_field_names(
            self.spec, self._review_dir / CODEBOOK_FILENAME
        )
        # Set by parse_response_to_spans() when a salvage branch fires, so the
        # guard and the telemetry can both say which repair was attempted.
        self._last_salvage: str | None = None

        # DB connection (read-write for storing results). U35 (R855(b)(4)): opened so
        # that it cannot create a file, and a database without both cloud tables is
        # refused here — the constructor creates no table.
        self._conn = sqlite3.connect(f"{Path(db_path).resolve().as_uri()}?mode=rw", uri=True)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.execute("PRAGMA foreign_keys=ON")
        have = {r[0] for r in self._conn.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' "
            "AND name IN ('cloud_extractions', 'cloud_evidence_spans')")}
        if len(have) != 2:
            self._conn.close()
            raise CloudTablesMissing(
                f"{db_path} does not hold both cloud tables (cloud_extractions, "
                "cloud_evidence_spans); migration 014 creates them. Nothing was changed.")

    def close(self):
        self._conn.close()

    def _resolve_arm(self, arm_name: str | None) -> str:
        if arm_name is not None:
            arm = self.spec.arm(arm_name)
            if arm.provider != self.PROVIDER:
                raise ValueError(
                    f"arm {arm_name!r} is a {arm.provider!r} arm, not {self.PROVIDER!r}")
            return arm_name
        candidates = [a.name for a in self.spec.arms if a.provider == self.PROVIDER]
        if len(candidates) != 1:
            raise ValueError(
                f"name the {self.PROVIDER} arm: the spec declares {candidates or 'none'}")
        return candidates[0]

    # ── U33: the paid figure and the cost ceiling (R843(b)) ─────────────
    def begin_cost_accounting(self, max_cost_usd: float | None) -> None:
        """Start one `run()`'s figures at zero and set its ceiling (R843(b)(1), (5), (6)).
        A ceiling that is not greater than zero — zero, a negative value, a NaN — is
        refused before any provider call; no ceiling is None."""
        if max_cost_usd is not None and not (max_cost_usd > 0):
            raise ValueError(
                f"max_cost_usd must be greater than 0, or None for no ceiling; got {max_cost_usd!r}")
        self.paid_cost = 0.0
        self.calls_returned = 0
        self.calls_raised = 0
        self._cost_ceiling = max_cost_usd

    def cost_ceiling_passed(self) -> bool:
        """True once the paid figure is greater than this run's ceiling (R843(b)(3))."""
        ceiling = getattr(self, "_cost_ceiling", None)
        return ceiling is not None and getattr(self, "paid_cost", 0.0) > ceiling

    def stop_at_cost_ceiling(self) -> bool:
        """The run loop's test after a paper's turn: when the paid figure has passed the
        ceiling, print the ceiling line and answer True, so the loop ends and no further
        provider call is made (R843(b)(3))."""
        if not self.cost_ceiling_passed():
            return False
        print(f"Cost ceiling ${self._cost_ceiling:.2f} exceeded — stopping")
        return True

    def finish_cost_accounting(self, stats: dict) -> None:
        """Put the three figures beside `run()`'s present keys and print the one line
        that states them with the stored extractions' cost (R843(b)(7)). Called from a
        `finally`, so it runs on every exit of the run, the ones that raise included."""
        stats["paid_cost"] = self.paid_cost
        stats["calls_returned"] = self.calls_returned
        stats["calls_raised"] = self.calls_raised
        print(f"{self.arm_name}: paid ${self.paid_cost:.2f} over {self.calls_returned} returned call(s); "
              f"{self.calls_raised} call(s) raised, cost not known; "
              f"stored extractions' cost ${stats['total_cost']:.2f}")

    # ── U34: the wait after a rate-limit error (R850(b)) ────────────────
    def rate_limit_wait(self, exc: BaseException, attempt: int) -> tuple[int, str]:
        """The wait, in whole seconds, after a rate-limit error on `attempt` (the run
        loop's index: 0, 1, 2), and where that wait came from (R850(b)(1)–(3), (5)).

        The `retry-after` header is read from the exception's response when it has one
        that is not None. It is usable when its text, with surrounding white space
        removed, is one or more of the ASCII digits 0 to 9 and its value is from 1 to
        `RETRY_AFTER_MAX_SECONDS` inclusive; the wait is then that value. In every other
        case — a fraction, a date, a word, zero, a negative value, a value above the
        bound, an empty value, no header, no response — the wait is the handler's own
        backoff, `30 * (2 ** attempt)`. No other header is read.

        It raises for no header text of any content or length, does not sleep, does
        not log and changes no count: the two run loops call it on every attempt and do
        the waiting and the logging themselves."""
        backoff = 30 * (2 ** attempt)
        response = getattr(exc, "response", None)
        header = response.headers.get("retry-after") if response is not None else None
        if header is None or header == "":
            return backoff, "backoff: no retry-after header"
        text = header if isinstance(header, str) else str(header)
        digits = text.strip()
        if re.fullmatch(r"[0-9]+", digits):
            # Leading zeros carry no value; what is left is converted only when it is
            # short enough to be within the bound, so int() is never given a long text.
            significant = digits.lstrip("0")
            if 1 <= len(significant) <= len(str(RETRY_AFTER_MAX_SECONDS)):
                seconds = int(significant)
                if 1 <= seconds <= RETRY_AFTER_MAX_SECONDS:
                    return seconds, "retry-after header"
        return backoff, f"backoff: retry-after header not usable: {text[:40]!r}"

    def request_payload(self, prompt: str) -> dict:
        """Every keyword the provider call receives — the complete outbound
        request (C16). Overridden per provider."""
        raise NotImplementedError

    def read_response(self, response) -> ResponseReading:
        """The transport's reading of a returned response (U29, R800(e)): its text,
        its thinking and its finish. Overridden per provider."""
        raise NotImplementedError

    def send(self, paper_id: int, prompt: str):
        """Check the run, build the payload, hash it, make the call, record it.

        U35 (R855(b)(1), (d), amending R800(b)): a call is made only inside an open run
        that names this arm. Before the payload is built, `rm.check_cloud_send` reads the
        instance's run on the instance's own connection and raises
        `rm.CloudSendOutsideRun` — a run fault — unless the run id is set, names a row
        of `run_manifests`, that row is not closed and its cloud arms hold the arm. A
        refused call builds no payload, sets no request hash, extends no chain, changes
        no count and writes nothing.

        U29 (R800(b)–(e)): inside a run every call has exactly one `run_calls` row.
        A call that raises is recorded `error` with `Class: message` and the
        exception re-raised unchanged; a recorder fault there is not caught (it
        surfaces with the provider's exception as its context). A returned
        response is read once by the transport's `read_response`: complete →
        `completed`; truncated or refused → `error` with `truncated: <field>=<value>`
        / `refused: <field>=<value>`; its digest is `rm.response_digest` of its
        text and thinking. A response the accessor cannot read is recorded
        `error` and raised.

        U30 (R805(d)(3), amending R800(b) for interrupts): a provider call that an
        interrupt ends (KeyboardInterrupt, `rm.RunInterrupted`) is recorded `error`
        in the same `Class: message` form and the interrupt re-raised. Only the
        provider call: an interrupt in the reading or recording of a returned
        response is not recorded a second time."""
        from engine.core import run_manifest as rm
        rm.check_cloud_send(self._conn, self.run_id, self.arm_name)
        payload = self.request_payload(prompt)
        self.last_request_hash = sha256_canonical(payload)
        # U40 (R798(d)(ii)): every hash computed is kept, in call order, with its
        # paper id; a send for another paper starts a new chain.
        chain = self._request_chain
        if chain is None or chain[0] != paper_id:
            chain = self._request_chain = (paper_id, [])
        chain[1].append(self.last_request_hash)
        started = datetime.now(timezone.utc).isoformat()

        def record(digest, outcome, detail=None):
            rm.record_call(self._conn, self.run_id, self.stage_cfg.stage, paper_id,
                           payload, digest, started, datetime.now(timezone.utc).isoformat(),
                           outcome=outcome, outcome_detail=detail)

        try:
            response = self._create(**payload)
        except Exception as exc:
            self.calls_raised += 1  # U33 (R843(b)(2)): counted, not priced
            record(None, "error", f"{type(exc).__name__}: {exc}")
            raise
        except (KeyboardInterrupt, rm.RunInterrupted) as exc:
            self.calls_raised += 1  # U33 (R843(b)(2)): an interrupted call included
            record(None, "error", f"{type(exc).__name__}: {exc}")
            raise
        try:
            reading = self.read_response(response)
        except Exception as exc:
            self.calls_raised += 1  # U33 (R844(d)): returned but unreadable, cost not known
            record(None, "error", f"{type(exc).__name__}: {exc}")
            raise
        digest = rm.response_digest(reading.text, reading.thinking)
        if reading.finish == FINISH_COMPLETE:
            record(digest, "completed")
        else:
            detail = f"{reading.finish}: {reading.field}={reading.value}"
            if reading.note:
                detail = f"{detail}; {reading.note}"
            record(digest, "error", detail)
        return response

    def get_pending_papers(self, arm: str) -> list[dict]:
        """Get extraction-eligible papers with no cloud extraction for this arm.

        Includes FT_ELIGIBLE (parsed, not yet locally extracted) so cloud arms
        can run concurrently with local extraction.
        """
        return pending_papers(self._conn, arm)

    def load_parsed_text(self, paper_id: int) -> str:
        """The paper's current parsed text through the one resolver (S3e, R95).

        No recorded text still raises `FileNotFoundError`, which `run` already
        handles; a missing or modified recorded file raises its own
        `ParsedTextError`.

        U40 (R798(d)(i)): the reference the text was read through is kept with
        its paper id — the input identity the paper's claims carry.
        """
        try:
            ref = resolve_parsed_text(self._conn, paper_id)
            text = read_parsed_text(ref)
        except NoParsedText as exc:
            raise FileNotFoundError(str(exc)) from exc
        self._text_ref = (paper_id, ref)
        return text

    def build_prompt(self, parsed_text: str) -> str:
        """Build the extraction prompt from the codebook beside the database — the file
        the constructor loads the class's codebook from, and the one the run's manifest,
        its prompt hash and the arm's pin are taken over (U36, R862(b)(1)); as the local
        extractor builds its prompt from the codebook beside its database."""
        return build_extraction_prompt(parsed_text, self.spec, self._review_dir / CODEBOOK_FILENAME)

    def parse_response_to_spans(self, response_json: str | dict) -> list[dict]:
        """Parse a cloud model's JSON response into evidence span dicts.

        Validates against ExtractionOutput Pydantic model (same as local).
        Returns list of {field_name, value, source_snippet, confidence, tier}.

        Sets `self._last_salvage` when a shape-repair branch fires, so the caller
        can record it and the completeness guard can report it.

        U31 (R828): the parser writes no value the model did not give. A span
        with no `value` key, or whose value is a bool, a list, a dict or a
        non-finite float, is removed before validation, so its field reads
        missing and the completeness check re-asks (R828(c)–(e)). An explicit
        null still becomes the codebook's canonical sentinel, an int or a finite
        float its `str()`, and a missing `source_snippet` key the empty string
        (R828(e), (f)). It works on a copy: nothing is written into the object
        it is given, which the transport stores as `extracted_data` (R828(h)).
        """
        self._last_salvage = None
        # U31 (R828(h)): every patch below is made on a copy, on every path, a
        # refused response included; the caller's object is the response as received.
        response_json = copy.deepcopy(response_json)
        if isinstance(response_json, str):
            # Strip markdown ```json ... ``` fences (Anthropic wraps output this way)
            stripped = response_json.strip()
            if stripped.startswith("```"):
                stripped = re.sub(r"^```(?:json)?\s*", "", stripped)
                stripped = re.sub(r"\s*```\s*$", "", stripped)
            try:
                response_json = json.loads(stripped)
            except json.JSONDecodeError:
                logger.warning("Failed to parse response JSON")
                return []

        # Handle {"fields": [...]}, {"extractions": [...]}, {"data": [...]}, and bare [...] formats
        if isinstance(response_json, list):
            response_json = {"fields": response_json}
        elif isinstance(response_json, dict):
            # If fields is empty but raw content exists, try to recover from raw
            if (
                isinstance(response_json.get("fields"), list)
                and len(response_json["fields"]) == 0
                and "raw" in response_json
            ):
                raw = response_json["raw"].strip()
                if raw.startswith("```"):
                    raw = re.sub(r"^```(?:json)?\s*", "", raw)
                    raw = re.sub(r"\s*```\s*$", "", raw)
                try:
                    recovered = json.loads(raw)
                    if isinstance(recovered, list):
                        response_json = {"fields": recovered}
                        logger.info("Recovered %d fields from raw content", len(recovered))
                    elif isinstance(recovered, dict):
                        response_json = recovered
                        # Fall through to alt-key search below
                    else:
                        logger.warning("Raw content parsed but unrecognized type: %s", type(recovered))
                except json.JSONDecodeError:
                    logger.warning("Raw content present but not valid JSON")

        if isinstance(response_json, dict) and (
            "fields" not in response_json
            or (isinstance(response_json.get("fields"), list) and len(response_json["fields"]) == 0)
        ):
            # Try alternate top-level keys that cloud models use
            for alt_key in ("extractions", "extracted_fields", "extracted_data",
                            "data", "extraction", "results", "entries",
                            "extraction_results", "data_extraction"):
                if alt_key in response_json and isinstance(response_json[alt_key], list):
                    response_json = {"fields": response_json[alt_key]}
                    break
            else:
                # Single span dict (has field_name key) — wrap in list.
                # SPANLOSS-01: this is the branch that turned 17 bare single-span
                # responses into valid-looking one-span extractions. It stays as a
                # parse aid, but it is now recorded and its output is subject to
                # the completeness guard like any other result.
                if "field_name" in response_json:
                    self._last_salvage = "single_span_dict"
                    logger.warning(
                        "SALVAGE single_span_dict: response was a bare span object, "
                        "not a wrapped list — wrapping for parse. This is NOT a "
                        "complete extraction and must pass the completeness guard."
                    )
                    response_json = {"fields": [response_json]}
                # Flat field dict: keys are field names, values are span dicts
                elif all(isinstance(v, dict) for v in response_json.values()):
                    self._last_salvage = "flat_field_dict"
                    logger.warning(
                        "SALVAGE flat_field_dict: response keyed fields at top level "
                        "instead of a wrapped list — reshaping for parse."
                    )
                    spans = [
                        {"field_name": k, **v}
                        for k, v in response_json.items()
                    ]
                    response_json = {"fields": spans}
                else:
                    logger.warning(
                        "Response JSON has no recognized key; keys found: %s",
                        list(response_json.keys()),
                    )
                    return []

        # Cloud models sometimes omit source_snippet (e.g. for synthesized values).
        # Patch nulls to empty string before Pydantic validation so spans aren't dropped.
        for span in response_json.get("fields", []):
            if isinstance(span, dict) and "source_snippet" not in span:
                span["source_snippet"] = ""

        # U31 (R828(c)–(f)). An explicit null → the codebook's canonical absence
        # sentinel: Sonnet returns null for absent fields, but Pydantic requires
        # value: str. The engine writes the sentinel the codebook declares for
        # this (R132), never a literal of its own, and clears the snippet. An int
        # or a finite float → str — Sonnet sometimes returns bare numbers for
        # numeric fields like sample_size. Nothing else is repaired: a span with
        # no `value` key (the test is on the key, R828(c)), a bool, a list or a
        # dict (bool tested before any numeric test; a list is never joined,
        # R828(d)) and a non-finite float (R828(e)) are removed, so the field
        # reads missing and is re-asked, never completed.
        removed = []
        for span in response_json.get("fields", []):
            if not isinstance(span, dict):
                continue
            if "value" not in span:
                logger.debug(
                    "No value key → span removed: field '%s'", span.get("field_name"),
                )
                removed.append(span)
                continue
            value = span["value"]
            if value is None:
                logger.debug(
                    "Null value → %s: field '%s'",
                    self._codebook.canonical_absence_sentinel, span.get("field_name"),
                )
                span["value"] = self._codebook.canonical_absence_sentinel
                span["source_snippet"] = ""
            elif isinstance(value, (bool, list, dict)):
                logger.debug(
                    "%s value → span removed: field '%s', value=%r",
                    type(value).__name__, span.get("field_name"), value,
                )
                removed.append(span)
            elif isinstance(value, float) and not math.isfinite(value):
                logger.debug(
                    "Non-finite float value → span removed: field '%s', value=%r",
                    span.get("field_name"), value,
                )
                removed.append(span)
            elif not isinstance(value, str):
                logger.debug(
                    "Non-string value → str: field '%s', value=%r",
                    span.get("field_name"), value,
                )
                span["value"] = str(value)
        if removed:
            response_json["fields"] = [
                span for span in response_json["fields"]
                if not any(span is gone for gone in removed)
            ]

        try:
            output = ExtractionOutput.model_validate(response_json)
        except Exception as exc:
            logger.warning("Failed to validate response against ExtractionOutput: %s", exc)
            return []

        return [
            {
                "field_name": span.field_name,
                "value": span.value,
                "source_snippet": span.source_snippet,
                "confidence": span.confidence,
                "tier": span.tier,
            }
            for span in output.fields
        ]

    def store_result(
        self,
        paper_id: int,
        arm: str,
        model_string: str,
        extracted_data: dict | list,
        reasoning_trace: str,
        prompt_text: str,
        input_tokens: int,
        output_tokens: int,
        reasoning_tokens: int,
        cost_usd: float,
        spans: list[dict],
    ) -> int:
        """Store extraction result and spans atomically.

        Raises ValueError if spans is empty — this indicates a parse failure
        that must be investigated, not silently stored without span rows.
        """
        if not spans:
            raise ValueError(
                f"Paper {paper_id} ({arm}): extraction produced 0 spans — "
                f"refusing to store without evidence spans. "
                f"Check parse_response_to_spans() logs for details."
            )

        # INSTRUMENT-01: the write boundary now checks completeness, not merely
        # non-emptiness. SPANLOSS-01's 17 collapsed openai extractions each had
        # exactly one span and passed the check above; they do not pass this one.
        enforce_completeness(
            spans,
            self.expected_fields,
            paper_id=paper_id,
            arm=arm,
            salvage=self._last_salvage,
        )
        # N46 (R807(b)): a field the codebook did not ask for is dropped before any
        # write, as the local path drops it (extractor.py); enforce_completeness has
        # logged it. extracted_data below stays the response as received.
        spans = drop_unexpected(spans, tuple(self.expected_fields))
        # U28 (R794(f)): the local legacy write boundary's citation guard, its tokens
        # read from the codebook as extractor.py reads them (_absence_tokens,
        # _contract_unmet_token): an uncited non-sentinel value or an empty value is
        # refused and nothing is inserted; a sentinel keeps its "" (R132).
        enforce_citations(
            spans, paper_id=paper_id, arm=arm, mode=LEGACY,
            escape_token=self._codebook.escape_token,
            absence_sentinels=frozenset(s.strip().upper() for s in self._codebook.absence_sentinels),
            contract_unmet_token=self._codebook.raw.get("contract_unmet_token"),
        )

        now = datetime.now(timezone.utc).isoformat()

        try:
            cur = self._conn.execute(
                """INSERT INTO cloud_extractions
                   (paper_id, arm, model_string, extracted_data, reasoning_trace,
                    prompt_text, input_tokens, output_tokens, reasoning_tokens,
                    cost_usd, extracted_at,
                    codebook_hash, codebook_sha256)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    paper_id, arm, model_string,
                    json.dumps(extracted_data),
                    reasoning_trace, prompt_text,
                    input_tokens, output_tokens, reasoning_tokens,
                    cost_usd, now,
                    self.codebook_hash, self.codebook_sha256,
                ),
            )
            ext_id = cur.lastrowid

            for span in spans:
                self._conn.execute(
                    """INSERT INTO cloud_evidence_spans
                       (cloud_extraction_id, field_name, value, source_snippet,
                        confidence, tier, notes)
                       VALUES (?, ?, ?, ?, ?, ?, ?)""",
                    (
                        ext_id,
                        span["field_name"],
                        span.get("value"),
                        span.get("source_snippet"),
                        span.get("confidence"),
                        span.get("tier"),
                        span.get("notes"),
                    ),
                )

            # U40 (R798(d)(iii), (iv)): the arm's claim events, in this
            # transaction, and no paper event (A1-β). A reference or a chain kept
            # for another paper is absent, never used; the writer's own refusals
            # then fire and the rollback below leaves nothing in either store.
            kept_ref = self._text_ref
            kept_chain = self._request_chain
            chain = tuple(kept_chain[1]) if kept_chain and kept_chain[0] == paper_id else ()
            write_extraction_events(
                self._conn,
                legacy_record(
                    paper_id=paper_id, arm=arm, run_id=self.run_id,
                    extraction_uid=mint_extraction_uid(),
                    parsed_text=kept_ref[1] if kept_ref and kept_ref[0] == paper_id else None,
                    model=model_string, model_digest=None,
                    expected=tuple(self.expected_fields), spans=spans,
                    attempts=len(chain),
                    stage_name=self.stage_cfg.stage,
                    presented_context_sha256=chain[-1] if chain else None,
                    context_chain=chain),
                sentinels=frozenset(self._codebook.absence_sentinels),
                paper_event=False)

            self._conn.commit()
            if kept_ref and kept_ref[0] == paper_id:
                self._text_ref = None
            if kept_chain and kept_chain[0] == paper_id:
                self._request_chain = None
            return ext_id

        except BaseException:
            # U30 (R805(d)(2)): any exit that did not commit, an interrupt included,
            # leaves nothing of the paper.
            self._conn.rollback()
            raise

    def extract_with_completeness(
        self,
        paper_id: int,
        parsed_text: str,
        max_attempts: int = MAX_COMPLETENESS_ATTEMPTS,
    ) -> dict:
        """Extract, and re-issue the identical request until the result is complete.

        The request is unchanged between attempts — same prompt, same
        `response_format`, same parameters — because the failure this guards
        against is stochastic response *shape*, not a prompt defect. Re-asking
        the same question is the correct remedy; changing the question would
        change the extraction contract mid-run.

        Every attempt writes a telemetry row before its result is accepted or
        rejected, so an exhausted paper leaves a full record of what each attempt
        returned. On exhaustion the error propagates: the caller must fail the
        paper, never store the partial result.
        """
        last_error: IncompleteExtractionError | None = None
        for attempt in range(1, max_attempts + 1):
            result = self.extract_paper(paper_id, parsed_text)
            # U33 (R843(b)(1)): every returned call is paid for, whatever its finish and
            # whatever becomes of it after; counted before its telemetry row is written.
            self.paid_cost = getattr(self, "paid_cost", 0.0) + (result.get("cost_usd") or 0.0)
            self.calls_returned = getattr(self, "calls_returned", 0) + 1
            ceiling = getattr(self, "_cost_ceiling", None)
            past_ceiling = ceiling is not None and self.paid_cost > ceiling
            spans = result.get("spans", [])
            check = check_completeness(spans, self.expected_fields)
            salvage = self._last_salvage

            record_call(
                self._review_dir,
                arm=self.arm_name,
                paper_id=paper_id,
                attempt=attempt,
                outcome="stored" if check.complete else (
                    "incomplete_exhausted" if attempt >= max_attempts else (
                        # U33 (R843(b)(4)): no retry follows this attempt
                        "incomplete_ceiling" if past_ceiling else "incomplete_retry")
                ),
                model=getattr(self, "model_string", None),
                finish_reason=result.get("finish_reason"),
                raw_content=result.get("raw_content"),
                spans_parsed=len(spans),
                fields_expected=len(self.expected_fields),
                missing_fields=check.missing,
                salvage=salvage,
                input_tokens=result.get("input_tokens"),
                output_tokens=result.get("output_tokens"),
                reasoning_tokens=result.get("reasoning_tokens"),
            )

            if check.complete:
                if attempt > 1:
                    logger.info(
                        "Paper %d (%s): complete on attempt %d/%d",
                        paper_id, self.arm_name, attempt, max_attempts,
                    )
                return result

            if past_ceiling and attempt < max_attempts:
                # U33 (R843(b)(3)): no provider call is made once the paid figure is
                # greater than the ceiling; the paper is left pending by run().
                logger.warning(
                    "Paper %d (%s): INCOMPLETE attempt %d/%d and paid $%.2f is past the cost "
                    "ceiling $%.2f — not re-issuing; the paper is left pending.",
                    paper_id, self.arm_name, attempt, max_attempts, self.paid_cost, ceiling,
                )
                raise CostCeilingReached(paper_id, self.arm_name, self.paid_cost, ceiling, attempt)

            last_error = IncompleteExtractionError(
                paper_id=paper_id, arm=self.arm_name, missing=check.missing,
                n_stored=check.n_produced, n_expected=check.n_expected,
                salvage=salvage, attempt=attempt,
            )
            logger.warning(
                "Paper %d (%s): INCOMPLETE attempt %d/%d — %s%s. Re-issuing identical request.",
                paper_id, self.arm_name, attempt, max_attempts, check.summary(),
                f" (salvage={salvage})" if salvage else "",
            )

        logger.error(
            "Paper %d (%s): INCOMPLETE after %d attempts — failing the paper, "
            "NOT storing a partial extraction. %s",
            paper_id, self.arm_name, max_attempts, last_error,
        )
        raise last_error

    def get_progress(self, arm: str) -> dict:
        """Return progress stats for the given arm."""
        return arm_progress(self._conn, arm)

    def run_distribution_check(self, stats: dict) -> dict:
        """Run post-extraction distribution monitor for this arm.

        Returns the monitor summary dict. Raises DistributionCollapseError
        if any categorical field has zero variance (COLLAPSED).
        """
        from engine.validators.distribution_monitor import run_post_extraction_check

        codebook_path = self._review_dir / "extraction_codebook.yaml"
        return run_post_extraction_check(
            db_path=Path(self.db_path),
            review_name=self._review_dir.name,
            arm=self.arm_name,
            codebook_path=codebook_path,
            extracted_count=stats.get("extracted", 0),
            failed_count=stats.get("failed", 0),
            min_population="arm",
            skip_on_failures=False,
        )

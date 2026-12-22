"""Dual-model screening agent using Ollama structured output.

Phase 1 (Primary): Dual-pass screen with a fast model (high recall).
Phase 2 (Verification): Re-screen includes with a larger model (higher precision).
"""

import json
import logging
import sqlite3
from pathlib import Path
from typing import Literal

from pydantic import BaseModel, Field, ValidationError

from engine.core.effective_config import stage_config
from engine.utils.ollama_client import ollama_chat

from engine.core.database import ReviewDatabase
from engine.core import eligibility_render as render
from engine.core.review_spec import ReviewSpec

logger = logging.getLogger(__name__)

# ── Structured Output Model ──────────────────────────────────────────


class ScreeningDecision(BaseModel):
    """Structured output from the screening agent."""

    decision: Literal["include", "exclude"]
    rationale: str = Field(description="1-2 sentence explanation")
    confidence: float = Field(ge=0.0, le=1.0)


# ── Prompt Builder ───────────────────────────────────────────────────


def _build_prompt(paper: dict, spec: ReviewSpec, *, role: str = "primary") -> str:
    """Build the screening prompt with PICO context and criteria.

    Args:
        role: "primary" for high-recall first pass, "verifier" for strict second pass.
    """
    stage = "abstract_verifier" if role == "verifier" else "abstract_primary"
    title = paper.get("title", "")
    abstract = paper.get("abstract") or ""

    outcomes_str = "; ".join(spec.pico.outcomes)
    pico_block = (
        f"Population: {spec.pico.population}\n"
        f"Intervention: {spec.pico.intervention}\n"
        f"Comparator: {spec.pico.comparator}\n"
        f"Outcomes: {outcomes_str}"
    )

    elig = spec.eligibility
    inclusion = render.inclusion_block(elig, stage)
    # Which exclusions this pass sees is declared per criterion in the spec: the
    # primary pass is shown a deliberately shorter list for recall, the verifier
    # the full set for precision.
    exclusion = render.exclusion_block(elig, stage)
    specialty_block = render.specialty_prompt_block(elig, stage)

    if abstract:
        paper_text = f"Title: {title}\n\nAbstract: {abstract}"
    else:
        paper_text = f"Title: {title}\n\n" + render.absent_abstract_fallback(elig, stage)

    decision_instruction = render.decision_instruction(elig, stage)

    return f"""/no_think
Evaluate the following paper for inclusion in a systematic review.

REVIEW FOCUS (PICO):
{pico_block}

INCLUSION CRITERIA:
{inclusion}

EXCLUSION CRITERIA:
{exclusion}
{specialty_block}
PAPER:
{paper_text}

{decision_instruction}

Respond with JSON only: {{"decision": "...", "rationale": "...", "confidence": 0.0-1.0}}"""


# ── Single-Paper Screening ───────────────────────────────────────────


def build_messages(paper: dict, spec: ReviewSpec, *, role: str = "primary") -> list[dict]:
    """The message list `screen_paper` sends — system and user — for `role`.

    One builder, used by the call and by the resolver's prompt hash (R60), so the
    hash identifies exactly what is sent.
    """
    stage = "abstract_verifier" if role == "verifier" else "abstract_primary"
    return render.messages(stage, _build_prompt(paper, spec, role=role),
                           review_title=spec.title)


def screen_paper(
    paper: dict,
    spec: ReviewSpec,
    pass_number: int,
    model: str | None = None,
    role: str = "primary",
) -> ScreeningDecision:
    """Screen a single paper against the review spec's criteria.

    Calls Ollama with structured JSON output.
    If model is not specified, uses spec.screening_models.primary.
    role: "primary" for high-recall pass, "verifier" for strict pass.
    """
    stage = "abstract_screen_verifier" if role == "verifier" else "abstract_screen_primary"
    # Model, options, think, format and keep_alive come from the one resolver
    # (S3a). A `model=` argument is the caller override this signature has
    # always accepted; with none, the model is the spec's PRIMARY for either
    # role, exactly as before (callers pass the verifier model explicitly).
    cfg = stage_config(stage, spec, model=model or spec.screening_models.primary)

    response = ollama_chat(messages=build_messages(paper, spec, role=role), **cfg.kwargs())

    raw = response.message.content
    return ScreeningDecision.model_validate_json(raw)


# ── Checkpoint Helpers ───────────────────────────────────────────────


def _checkpoint_path(db: ReviewDatabase, suffix: str = "") -> Path:
    """Return the screening checkpoint file path for this review."""
    name = f"screening_checkpoint{suffix}.json"
    return db.db_path.parent / name


def _load_checkpoint(path: Path) -> set[int]:
    """Load set of already-screened paper IDs from checkpoint file."""
    if not path.exists():
        return set()
    try:
        data = json.loads(path.read_text())
        return set(data.get("screened_ids", []))
    except (json.JSONDecodeError, KeyError):
        return set()


def _save_checkpoint(path: Path, screened_ids: set[int]) -> None:
    """Persist screened paper IDs to checkpoint file."""
    path.write_text(json.dumps({"screened_ids": sorted(screened_ids)}))


# ── Primary Screening (Dual-Pass) ───────────────────────────────────


def run_screening(db: ReviewDatabase, spec: ReviewSpec) -> dict:
    """Run dual-pass primary screening on all INGESTED papers.

    The two passes send byte-identical requests (one model, one prompt, temperature
    0, no seed), so pass 2 can differ from pass 1 only through the server's call
    history. A long-standing design fact (RD-6, INT-g12-5); keeping, changing or
    dropping pass 2 is decided at S4.

    Supports checkpoint/resume — if interrupted, re-running will skip
    papers that were already screened and committed to the database.

    Returns summary stats dict.
    """
    primary_model = spec.screening_models.primary

    # Pre-flight: verify screening model is loaded and responsive
    from engine.utils.ollama_preflight import require_preflight
    require_preflight([primary_model], runner_name="Abstract screening", spec=spec)

    papers = db.get_papers_by_status("INGESTED")
    total = len(papers)

    ckpt_path = _checkpoint_path(db)
    screened_ids = _load_checkpoint(ckpt_path)

    if screened_ids:
        logger.info(
            "Resuming screening: %d already screened, %d INGESTED remaining",
            len(screened_ids), total,
        )

    pending = [p for p in papers if p["id"] not in screened_ids]
    logger.info("Starting dual-pass screening on %d papers (%d pending)", total, len(pending))

    stats = {"screened_in": 0, "screened_out": 0, "flagged": 0, "parse_errors": 0, "total": len(pending)}

    for i, paper in enumerate(pending, 1):
        pid = paper["id"]

        try:
            # Pass 1
            d1 = screen_paper(paper, spec, pass_number=1, model=primary_model)
            db.add_screening_decision(pid, 1, d1.decision, d1.rationale, primary_model)

            # Pass 2
            d2 = screen_paper(paper, spec, pass_number=2, model=primary_model)
            db.add_screening_decision(pid, 2, d2.decision, d2.rationale, primary_model)
        except (json.JSONDecodeError, ValidationError) as exc:
            logger.warning(
                "Paper %d: malformed LLM output — flagging for review: %s",
                pid, str(exc)[:200],
            )
            db.update_status(pid, "ABSTRACT_SCREEN_FLAGGED")
            stats["flagged"] += 1
            stats["parse_errors"] += 1
            screened_ids.add(pid)
            continue

        # Resolve agreement
        if d1.decision == "include" and d2.decision == "include":
            db.update_status(pid, "ABSTRACT_SCREENED_IN")
            stats["screened_in"] += 1
        elif d1.decision == "exclude" and d2.decision == "exclude":
            db.update_status(pid, "ABSTRACT_SCREENED_OUT")
            stats["screened_out"] += 1
        else:
            db.update_status(pid, "ABSTRACT_SCREEN_FLAGGED")
            stats["flagged"] += 1

        screened_ids.add(pid)

        if i % 10 == 0 or i == len(pending):
            _save_checkpoint(ckpt_path, screened_ids)
            logger.info("Screened %d/%d papers (checkpoint saved)", i, len(pending))

    # Clean up checkpoint file on successful completion
    if ckpt_path.exists():
        ckpt_path.unlink()

    logger.info(
        "Screening complete: %d in, %d out, %d flagged",
        stats["screened_in"],
        stats["screened_out"],
        stats["flagged"],
    )
    return stats


# ── Verification Screening ───────────────────────────────────────────


def run_verification(db: ReviewDatabase, spec: ReviewSpec) -> dict:
    """Re-screen ABSTRACT_SCREENED_IN papers with the verification model.

    Consensus logic:
      - Both models include → stays ABSTRACT_SCREENED_IN
      - Primary included, verifier excludes → ABSTRACT_SCREEN_FLAGGED

    Supports checkpoint/resume.
    Returns summary stats dict.
    """
    verification_model = spec.screening_models.verification

    # Pre-flight: verify verification model is loaded and responsive
    from engine.utils.ollama_preflight import require_preflight
    require_preflight([verification_model], runner_name="Abstract verification", spec=spec)

    papers = db.get_papers_by_status("ABSTRACT_SCREENED_IN")

    ckpt_path = _checkpoint_path(db, suffix="_verification")
    verified_ids = _load_checkpoint(ckpt_path)

    if verified_ids:
        logger.info(
            "Resuming verification: %d already verified, %d ABSTRACT_SCREENED_IN total",
            len(verified_ids), len(papers),
        )

    pending = [p for p in papers if p["id"] not in verified_ids]
    logger.info(
        "Starting verification on %d ABSTRACT_SCREENED_IN papers (%d pending) with %s",
        len(papers), len(pending), verification_model,
    )

    stats = {"confirmed": 0, "flagged": 0, "parse_errors": 0, "total": len(pending)}

    for i, paper in enumerate(pending, 1):
        pid = paper["id"]

        try:
            decision = screen_paper(paper, spec, pass_number=1, model=verification_model, role="verifier")
        except (json.JSONDecodeError, ValidationError) as exc:
            logger.warning(
                "Paper %d: malformed verifier output — flagging: %s",
                pid, str(exc)[:200],
            )
            db.update_status(pid, "ABSTRACT_SCREEN_FLAGGED")
            stats["flagged"] += 1
            stats["parse_errors"] += 1
            verified_ids.add(pid)
            continue

        db.add_verification_decision(
            pid, decision.decision, decision.rationale, verification_model,
        )

        if decision.decision == "include":
            # Stays ABSTRACT_SCREENED_IN — no status change needed
            stats["confirmed"] += 1
        else:
            # Verifier disagrees — flag for human review
            db.update_status(pid, "ABSTRACT_SCREEN_FLAGGED")
            stats["flagged"] += 1

        verified_ids.add(pid)

        if i % 10 == 0 or i == len(pending):
            _save_checkpoint(ckpt_path, verified_ids)
            logger.info(
                "Verified %d/%d papers — %d confirmed, %d flagged (checkpoint saved)",
                i, len(pending), stats["confirmed"], stats["flagged"],
            )

    # Clean up checkpoint file on successful completion
    if ckpt_path.exists():
        ckpt_path.unlink()

    logger.info(
        "Verification complete: %d confirmed, %d flagged for human review",
        stats["confirmed"],
        stats["flagged"],
    )

    # Auto-advance workflow: ABSTRACT_SCREENING_COMPLETE
    try:
        from engine.adjudication.workflow import complete_stage
        complete_stage(
            db._conn, "ABSTRACT_SCREENING_COMPLETE",
            metadata=f"{stats['confirmed']} confirmed, {stats['flagged']} flagged",
        )
    except sqlite3.OperationalError as exc:
        if "no such table" in str(exc).lower():
            logger.debug("Workflow table not found — skipping stage advance")
        else:
            raise

    return stats

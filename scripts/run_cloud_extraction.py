#!/usr/bin/env python3
"""CLI for running cloud extraction arms — opt-in per run, declared in the spec (S3g).

An arm is a spec-declared arm name (R64). `--arm` must name a non-empty subset
of the spec's `cloud.enabled_arms`, or the run refuses before any request; with
no `--arm`, nothing runs and nothing leaves the machine. Each run writes its
manifest — enabled arms, payload description, per-arm configuration, the spec
file it read — before the first request (S3a), and every request's full payload
is hashed into `run_calls` (C16). `run_arm` refuses, by `open_run`'s own first
refusals, before an extractor or a client exists (U35, R855(b)(2)).

`--progress` and `--dry-run` read only (U35, R855(b)(3)): each opens the database
once, read-only, creates no file and no table, and builds no extractor. Against
a path that does not exist, or a database without the cloud tables, each prints
one line to stderr and exits 2. Before it opens the database, each refuses one
with no codebook of its review beside it — none there, or one that declares a
review other than the spec's — with one line to stderr and exit status 2, the
database not opened (U36, R862(b)(4)).

Usage:
    python scripts/run_cloud_extraction.py --review surgical_autonomy --arm <arm_name>
    python scripts/run_cloud_extraction.py --review surgical_autonomy --arm <a> <b> --max-cost 10.00
    python scripts/run_cloud_extraction.py --review surgical_autonomy --progress
    python scripts/run_cloud_extraction.py --review surgical_autonomy --dry-run --arm <arm_name>
"""

import argparse
import logging
import signal
import sqlite3
import sys
from pathlib import Path

from engine.core.review_paths import data_root_for, load_spec_for, spec_path_for
from engine.cloud.anthropic_extractor import AnthropicExtractor
from engine.cloud.base import PAYLOAD_DESCRIPTION, arm_progress, pending_papers
from engine.cloud.openai_extractor import OpenAIExtractor
from engine.core.codebook import CODEBOOK_FILENAME, load_codebook
from engine.core.run_manifest import CloudArmNotEnabled

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    datefmt="%H:%M:%S",
)
logger = logging.getLogger(__name__)

#: Provider -> transport. The ARM is the spec's; this only picks the client.
EXTRACTORS = {"openai": OpenAIExtractor, "anthropic": AnthropicExtractor}


def select_cloud_arms(spec, cli_arms) -> list[str]:
    """S3g: the CLI must agree with the spec or the run refuses — before any
    extractor, client or request exists. No `--arm` selects nothing."""
    requested = list(cli_arms or [])
    if not requested:
        return []
    enabled = list(spec.cloud.enabled_arms)
    outside = [a for a in requested if a not in enabled]
    if outside:
        raise CloudArmNotEnabled(
            f"refused: --arm {outside} not in the spec's cloud.enabled_arms {enabled}. "
            "A cloud arm runs only when the spec enables it for this run (S3g, R6); "
            "nothing was sent.")
    return requested


def _cloud_arm_names(spec, conn) -> list[str]:
    """Every cloud arm with a spec declaration or a stored extraction, read on `conn`,
    the read path's one read-only connection."""
    names = {a.name for a in spec.arms if a.provider in EXTRACTORS}
    names |= {r[0] for r in conn.execute("SELECT DISTINCT arm FROM cloud_extractions")}
    return sorted(names)


def _open_read_only(db_path: str):
    """U35 (R855(b)(3)): the one connection of a read path — read-only, so it creates no
    file and runs no DDL — or None after one line on stderr, when the path does not
    exist or the database lacks a cloud table."""
    if not Path(db_path).is_file():
        print(f"refused: no database at {db_path}. Nothing was created.", file=sys.stderr)
        return None
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    have = {r[0] for r in conn.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table' "
        "AND name IN ('cloud_extractions', 'cloud_evidence_spans')")}
    if len(have) != 2:
        conn.close()
        print(f"refused: {db_path} holds no cloud tables (cloud_extractions, cloud_evidence_spans); "
              "migration 014 creates them. Nothing was changed.", file=sys.stderr)
        return None
    return conn


def _open_read_only_for_its_review(db_path: str, spec_path: str):
    """U36 (R862(b)(4)): (the spec, the read path's one connection), or a None connection
    after one line on stderr. U35's test that the path is a file comes first and is
    `_open_read_only`'s. Then, before the database is opened, the spec file given is loaded
    and the codebook beside the database is asked for: none there, or one whose declared
    review is not the spec's review id (compared as `opening_refusals` compares them), and
    the database is not opened. Nothing is read from the database to decide it. Any other
    error the codebook's loader raises is not caught. Then `_open_read_only`, as it is."""
    if not Path(db_path).is_file():
        return None, _open_read_only(db_path)
    from engine.core.review_spec import load_review_spec
    spec = load_review_spec(spec_path)
    beside = Path(db_path).parent / CODEBOOK_FILENAME
    if not beside.is_file():
        print(f"refused: no codebook beside {db_path} ({CODEBOOK_FILENAME}). The database was not opened.",
              file=sys.stderr)
        return spec, None
    declared = str(getattr(load_codebook(beside), "review", "") or "").strip()
    if declared != spec.review_id:
        print(f"refused: the codebook beside {db_path} declares review {declared}, not {spec.review_id}. "
              "The database was not opened.", file=sys.stderr)
        return spec, None
    return spec, _open_read_only(db_path)


def show_progress(db_path: str, spec_path: str):
    """Show extraction progress for all arms without calling APIs.

    Opens the database once, read-only; creates no table and builds no extractor
    (U35, R855(b)(3)). Returns 2 after its one stderr line when there is no database
    at the path or it holds no cloud tables, or — the database not opened — when
    there is no codebook of the spec's review beside it (U36, R862(b)(4)); otherwise
    None."""
    spec, conn = _open_read_only_for_its_review(db_path, spec_path)
    if conn is None:
        return 2
    try:
        for arm in _cloud_arm_names(spec, conn):
            progress = arm_progress(conn, arm)
            print(
                f"{arm}: "
                f"{progress['completed']}/{progress['total_papers']} papers "
                f"({progress['remaining']} remaining) — "
                f"${progress['total_cost_usd']:.2f} cost of stored extractions (not total spend)"
            )
    finally:
        conn.close()


def dry_run(db_path: str, spec_path: str, arms: list[str]):
    """Show what would be extracted without calling APIs.

    Opens the database once, read-only; creates no table and builds no extractor
    (U35, R855(b)(3)). Returns 2 after its one stderr line when there is no database
    at the path or it holds no cloud tables, or — the database not opened — when
    there is no codebook of the spec's review beside it (U36, R862(b)(4)); otherwise
    None."""
    _, conn = _open_read_only_for_its_review(db_path, spec_path)
    if conn is None:
        return 2
    try:
        for arm_name in arms:
            pending = pending_papers(conn, arm_name)
            print(f"\n{arm_name}: {len(pending)} papers pending")
            for p in pending:
                print(f"  Paper {p['paper_id']}: {p['title'][:70]}")
    finally:
        conn.close()


def run_arm(
    arm_name: str,
    db_path: str,
    spec_path: str,
    max_papers: int | None,
    max_cost: float | None,
):
    """Run one spec-declared cloud arm under its own run manifest.

    U35 (R855(b)(2)): `open_run`'s first refusals — the host, the codebook's review, a
    dirty tree, an ambiguous engine state, an arm the spec does not enable — are asked
    here, through `rm.opening_refusals`, before the extractor is constructed: a run that
    cannot open builds no extractor, reads no key and builds no client. The manifest
    records the spec file the run read (`spec_source`, R855(b)(5))."""
    from engine.core import run_manifest as rm

    from engine.core.review_spec import load_review_spec
    spec = load_review_spec(spec_path)
    provider = spec.arm(arm_name).provider
    codebook = load_codebook(Path(db_path).parent / CODEBOOK_FILENAME)
    rm.opening_refusals(spec, codebook, [arm_name])
    resolved = Path(spec_path).resolve()
    spec_source = {"path": str(resolved),
                   "override": resolved != Path(spec_path_for(spec.review_id)).resolve()}
    extractor = EXTRACTORS[provider](db_path, spec_path, arm_name=arm_name)
    try:
        handle = rm.open_run(
            extractor._conn, spec, kind="extraction", stages=(), codebook=codebook,
            cloud_arms=[arm_name], payload_description=PAYLOAD_DESCRIPTION,
            spec_source=spec_source)
        extractor.run_id = handle.run_id
        conn = extractor._conn
        try:
            extractor.run(max_papers=max_papers, max_cost_usd=max_cost)
            rm.close_run(conn, handle.run_id, "completed")
        except (KeyboardInterrupt, rm.RunInterrupted) as exc:
            # U30 (R805(d)(1), (2)): an interrupt closes the run 'interrupted' with its
            # signal's reason, as run_pipeline does (C47). Roll back first, then check:
            # an uncommitted write is never committed by the close, and a close the
            # interrupt caught before its commit is rolled back with it. Then the
            # interrupt propagates to main().
            if conn.in_transaction:
                conn.rollback()
            if not rm.is_closed(conn, handle.run_id):
                rm.close_run(conn, handle.run_id, "interrupted", reason=rm.interrupt_reason(exc))
            exc.run_id = handle.run_id
            raise
        except BaseException as exc:
            # Any other exit closes the run 'failed' with the exception's class and
            # message (R625(a)(8)), after the same rollback and check (R805(d)(2)).
            if conn.in_transaction:
                conn.rollback()
            if not rm.is_closed(conn, handle.run_id):
                rm.close_run(conn, handle.run_id, "failed", reason=rm.failure_reason(exc))
            raise
    finally:
        extractor.close()


def _cost_ceiling(text: str) -> float:
    """U33 (R843(b)(5)): --max-cost's value. A ceiling that is not greater than zero —
    zero, a negative value, a NaN — is refused at the argument (argparse exits 2), before
    any database or run is opened."""
    try:
        value = float(text)
    except ValueError:
        raise argparse.ArgumentTypeError(f"not a number: {text!r}")
    if not (value > 0):
        raise argparse.ArgumentTypeError(f"must be greater than 0, got {text!r}")
    return value


def main():
    parser = argparse.ArgumentParser(
        description="Run cloud extraction arms for concordance study"
    )
    parser.add_argument(
        "--review",
        required=True,
        help="Review id. The review's identity — the spec file and the data root both derive from it.",
    )
    parser.add_argument(
        "--arm",
        nargs="+",
        default=None,
        help="Spec-declared cloud arm name(s); must be in cloud.enabled_arms",
    )
    parser.add_argument(
        "--spec",
        default=None,
        help="Override the Review Spec path. Defaults to review_specs/<review>.yaml; an override must carry the same review_id.",
    )
    parser.add_argument(
        "--db",
        default=None,
        help="Path to database (default: data/<review>/review.db)",
    )
    parser.add_argument(
        "--max-papers",
        type=int,
        default=None,
        help="Maximum number of papers to extract",
    )
    parser.add_argument(
        "--max-cost",
        type=_cost_ceiling,
        default=None,
        help="Cost ceiling in USD, greater than 0, for each arm of this invocation: no provider "
             "call is made once the cost of the calls that returned has passed it",
    )
    parser.add_argument(
        "--progress",
        action="store_true",
        help="Show progress for all arms (no API calls)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show what would be extracted (no API calls)",
    )

    args = parser.parse_args()

    review = args.review
    # Identity gate. load_spec_for refuses a spec naming a different review,
    # and it runs before anything opens a database (SPEC-AUTH-01).
    spec = load_spec_for(review, args.spec)
    db_path = args.db or str(data_root_for(review) / "review.db")
    spec_path = str(args.spec or spec_path_for(review))

    from engine.utils.background import maybe_background
    maybe_background("cloud_extraction", review_name=review)

    if args.progress:
        return show_progress(db_path, spec_path)

    try:
        arms = select_cloud_arms(spec, args.arm)
    except CloudArmNotEnabled as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(2)
    if not arms:
        print("No cloud arm selected; nothing leaves the machine. "
              f"The spec enables {list(spec.cloud.enabled_arms)}.")
        return

    if args.dry_run:
        return dry_run(db_path, spec_path, arms)

    # U30 (R805(d)(4)): SIGTERM and SIGHUP raise RunInterrupted while the arms run, as
    # in run_pipeline's and the FT CLI's mains (C47); the run closes 'interrupted' in
    # run_arm and main returns 128 + signum for exit_process.
    from engine.core import run_manifest as rm
    try:
        with rm.interrupt_signals():
            for arm in arms:
                run_arm(arm, db_path, spec_path, args.max_papers, args.max_cost)
    except (KeyboardInterrupt, rm.RunInterrupted) as exc:
        signum = rm.interrupt_signum(exc)
        run_id = getattr(exc, "run_id", None)
        logger.error("Interrupted by %s — %s.", signal.Signals(signum).name,
                     f"run_id {run_id} is closed" if run_id is not None
                     else "no run manifest was open")
        return 128 + signum
    return 0


if __name__ == "__main__":
    from engine.core import run_manifest as rm
    rm.exit_process(main())

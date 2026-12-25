"""Verify, rename, and register manually downloaded PDFs.

Scans the PDF directory for downloaded files, matches them to paper records,
validates PDF integrity, renames to the canonical {papers.id}_{Author}_{Year}.pdf,
and records in the database the path of the file that was validated. A valid file
under its paper's older EE-{nnn}_{Author}_{Year}.pdf name stays under that name.
Where that file is not one the paper's stored hashes describe, the PDF has been
replaced: the paper is reported, and a quality check made of the old file is cleared.

CLI:
    python -m engine.acquisition.verify_downloads --review surgical_autonomy
    python -m engine.acquisition.verify_downloads --review surgical_autonomy --dry-run
"""

import argparse
import json
import logging
import os
import re
import sys
import unicodedata
from datetime import datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
sys.path.insert(0, str(PROJECT_ROOT))

from engine.core.database import DATA_ROOT, ReviewDatabase

logger = logging.getLogger(__name__)

PDF_MAGIC = b"%PDF"
MIN_PDF_SIZE = 10 * 1024  # 10KB
CHECKED_STATUSES = ("HUMAN_CONFIRMED", "AI_CHECKED")  # a quality check was made of the PDF


# ── Filename Helpers ────────────────────────────────────────────────


def _clean_author_name(name: str) -> str:
    """Clean author name for filesystem safety.

    Strips accents, removes non-alphanumeric chars (except hyphen),
    collapses whitespace. Extracts the last name from common formats:
      "Smith J" or "Smith JA" → "Smith" (LastName + initials)
      "John Smith" → "Smith" (First Last)
    """
    if not name:
        return "Unknown"
    # Decompose unicode, strip combining marks (accents)
    nfkd = unicodedata.normalize("NFKD", name)
    ascii_name = "".join(c for c in nfkd if not unicodedata.combining(c))
    # Keep only alphanumeric, hyphen, space
    cleaned = re.sub(r"[^a-zA-Z0-9\- ]", "", ascii_name)
    # Collapse whitespace, strip
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    parts = cleaned.split()
    if not parts:
        return "Unknown"

    # If last word is 1-2 chars (likely initials: "Smith J", "Doe AB"),
    # use the first word (the last name)
    if len(parts) > 1 and len(parts[-1]) <= 2:
        return parts[0]
    # Otherwise use the last word (e.g., "John Smith" → "Smith")
    return parts[-1]


def _first_author_last_name(authors_json: str | None) -> str:
    """Extract first author's last name from JSON array."""
    if not authors_json:
        return "Unknown"
    try:
        authors = json.loads(authors_json) if isinstance(authors_json, str) else authors_json
        if authors and isinstance(authors, list) and authors[0]:
            return _clean_author_name(authors[0])
    except (json.JSONDecodeError, IndexError):
        pass
    return "Unknown"


def _author_year(authors_json: str | None, year: int | None) -> str:
    """The {Author}_{Year}.pdf that ends both forms of name."""
    author_part = _first_author_last_name(authors_json)
    year_part = str(year) if year else "XXXX"
    return f"{author_part}_{year_part}.pdf"


def canonical_filename(paper_id: int, authors_json: str | None,
                       year: int | None) -> str:
    """Build canonical PDF filename: {papers.id}_{Author}_{Year}.pdf

    The id makes the name one paper's own, and is read back by
    _match_file_to_paper. No stored identifier enters it (R915(c), (d)).
    """
    return f"{paper_id}_{_author_year(authors_json, year)}"


def _legacy_filename(ee_identifier: str | None, authors_json: str | None,
                     year: int | None) -> str | None:
    """The EE-{nnn}_{Author}_{Year}.pdf name of a paper with a stored
    ee_identifier, or None. A file already under it is left there; no file is
    renamed to it."""
    if not ee_identifier:
        return None
    return f"{ee_identifier}_{_author_year(authors_json, year)}"


# ── File Matching ───────────────────────────────────────────────────


def _match_file_to_paper(filename: str, paper_index: dict, ee_index: dict
                         ) -> tuple[int | None, str]:
    """Match a PDF filename to a paper_id.

    Returns (paper_id, match_type) or (None, "unmatched").

    Accepts four patterns:
      - Bare integer: 47.pdf → paper_id 47
      - Id-prefixed: 47_Lukas_2020.pdf → paper_id 47, only where the whole name
        is paper 47's canonical name; any other 47_... name is unmatched
      - EE-prefixed: EE-047.pdf → look up by ee_identifier
      - Rich name: EE-047_Lukas_2020.pdf → look up by ee_identifier prefix
    """
    stem = Path(filename).stem  # e.g., "47", "EE-047", "EE-047_Lukas_2020"

    # Pattern 1: Bare integer (e.g., 47.pdf)
    if stem.isdigit():
        pid = int(stem)
        if pid in paper_index:
            return pid, "bare_integer"
        return None, "unmatched"

    # Pattern 2: the paper's own canonical name, whole. A publisher's name can
    # begin with a number too (464_2019_Article_6893.pdf), and is not an id (R916(c))
    id_match = re.match(r"^([0-9]+)_", stem)
    if id_match:
        pid = int(id_match.group(1))
        paper = paper_index.get(pid)
        if paper and Path(filename).name == canonical_filename(
            pid, paper["authors"], paper["year"]
        ):
            return pid, "id_prefixed"
        return None, "unmatched"

    # Pattern 3/4: EE-prefixed (e.g., EE-047.pdf or EE-047_Lukas_2020.pdf)
    ee_match = re.match(r"^(EE-\d+)", stem)
    if ee_match:
        ee_id = ee_match.group(1)
        if ee_id in ee_index:
            return ee_index[ee_id], "ee_prefixed"
        return None, "unmatched"

    return None, "unmatched"


# ── Validation ──────────────────────────────────────────────────────


def _validate_pdf(path: Path) -> tuple[bool, str]:
    """Validate a PDF file. Returns (is_valid, reason)."""
    if not path.exists():
        return False, "file not found"

    size = path.stat().st_size
    if size == 0:
        return False, "empty file (0 bytes)"

    # Check header first — catches HTML error pages before size check
    try:
        with open(path, "rb") as f:
            header = f.read(4)
    except OSError as e:
        return False, f"read error: {e}"

    if header != PDF_MAGIC:
        # Common case: HTML error page saved as .pdf
        try:
            with open(path, "rb") as f:
                first_bytes = f.read(200).decode("utf-8", errors="replace")
            if "<html" in first_bytes.lower() or "<!doctype" in first_bytes.lower():
                return False, "HTML error page saved as PDF"
        except Exception:
            pass
        return False, f"not a PDF (header: {header!r})"

    if size < MIN_PDF_SIZE:
        return False, f"too small ({size} bytes, minimum {MIN_PDF_SIZE})"

    return True, "valid"


# ── Which File Is Recorded ──────────────────────────────────────────


def _choose_recorded(paths: list[Path], stored: str | None, canon: str,
                     legacy: str | None) -> Path | None:
    """Of a paper's two or more valid files, the one to record: the one already
    recorded, else the canonical name, else the legacy name, else none."""
    if stored:
        for path in paths:
            if os.path.abspath(path) == os.path.abspath(stored):
                return path
    by_name = {path.name: path for path in paths}
    return by_name.get(canon) or by_name.get(legacy)


# ── Was the PDF Replaced ────────────────────────────────────────────


def _compare_with_stored_hashes(conn, recorded: dict[int, Path], on_disk: dict[int, Path],
                                paper_index: dict) -> tuple[list, list]:
    """Hash each recorded file and compare it with its paper's stored hashes: the
    pdf_hash of its asset rows and its pdf_content_hash, those not NULL (R920(c)).

    on_disk gives a file's present path where that is not yet the recorded one.
    Returns (replaced, unchecked). Replaced: (path, paper_id, status, whether the
    check is to be cleared) where there are stored hashes and none is the file's.
    Unchecked: (path, paper_id, status) for a checked paper with no stored hash.
    """
    # Imported here: the parser module loads docling, which only this step needs
    from engine.parsers.pdf_parser import compute_pdf_hash

    stored = {}  # paper_id → its stored hashes
    for row in conn.execute(
        "SELECT paper_id, pdf_hash FROM full_text_assets WHERE pdf_hash IS NOT NULL"
    ):
        stored.setdefault(row["paper_id"], set()).add(row["pdf_hash"])

    replaced, unchecked = [], []
    for pid, path in recorded.items():
        paper = paper_index[pid]
        status = paper["pdf_quality_check_status"]
        hashes = stored.get(pid, set())
        if paper["pdf_content_hash"] is not None:
            hashes = hashes | {paper["pdf_content_hash"]}

        source = on_disk.get(pid, path)
        file_hash = compute_pdf_hash(str(source))
        if file_hash is None:  # gone since it was validated; not a replacement
            raise FileNotFoundError(f"PDF not found when hashed: {source}")

        if not hashes:
            if status in CHECKED_STATUSES:
                unchecked.append((path, pid, status))
        elif file_hash not in hashes:
            replaced.append((path, pid, status, status in CHECKED_STATUSES))
    return replaced, unchecked


# ── Main Verify/Import ──────────────────────────────────────────────


def verify_downloads(
    review_name: str,
    pdf_dir: str | Path | None = None,
    dry_run: bool = False,
    data_root: str | Path | None = None,
) -> dict:
    """Verify, rename, and register downloaded PDFs.

    A full_text_assets row's pdf_path is where the paper's PDF is now, and is
    written to every row of the paper. A row's pdf_hash says which bytes that
    row's parse was made from, and this function never writes it. A recorded file
    that matches none of the paper's stored hashes is a replacement: the paper is
    reported, and its quality check, if it had one, is cleared (R920(b), (c)).

    Returns summary dict with counts and details.
    """
    effective_root = Path(data_root) if data_root else DATA_ROOT
    db = ReviewDatabase(review_name, data_root=effective_root)
    conn = db._conn

    if pdf_dir is None:
        pdf_dir = effective_root / review_name / "pdfs"
    else:
        pdf_dir = Path(pdf_dir)

    if not pdf_dir.exists():
        print(f"PDF directory not found: {pdf_dir}")
        db.close()
        return {"error": f"PDF directory not found: {pdf_dir}"}

    # Build lookup indices from DB
    all_papers = conn.execute(
        """SELECT id, ee_identifier, title, authors, year, status,
                  download_status, pdf_local_path, pdf_content_hash,
                  pdf_quality_check_status
           FROM papers
           WHERE status NOT IN ('ABSTRACT_SCREENED_OUT', 'REJECTED')"""
    ).fetchall()

    paper_index = {}  # paper_id → paper row
    ee_index = {}     # ee_identifier → paper_id
    for p in all_papers:
        paper_index[p["id"]] = dict(p)
        if p["ee_identifier"]:
            ee_index[p["ee_identifier"]] = p["id"]

    # Count how many already have valid PDFs
    already_have_pdf = sum(1 for p in all_papers if p["download_status"] == "success")
    total_included = len(all_papers)

    # Scan PDF directory
    pdf_files = sorted(pdf_dir.glob("*.pdf"))

    matched = []       # (path, paper_id, match_type)
    unmatched = []     # (path, reason)
    invalid = []       # (path, paper_id, reason)
    valid = []         # (path, paper_id)
    renamed = []       # (old_path, new_path, paper_id): renames made, or in a dry run to be made
    already_canonical = []  # (path, paper_id)
    conflicts = []     # (path, paper_id, reason)
    recorded = {}      # paper_id → the validated file, as named when the run ends

    for pdf_path in pdf_files:
        pid, match_type = _match_file_to_paper(
            pdf_path.name, paper_index, ee_index
        )

        if pid is None:
            unmatched.append((pdf_path, "no matching paper record"))
            continue

        matched.append((pdf_path, pid, match_type))

        # Validate
        is_valid, reason = _validate_pdf(pdf_path)
        if not is_valid:
            invalid.append((pdf_path, pid, reason))
            continue

        valid.append((pdf_path, pid))

    # ── Name each paper's file and choose the one to record ─────
    files_of = {}      # paper_id → its valid files
    for path, pid in valid:
        files_of.setdefault(pid, []).append(path)

    for pid, paths in files_of.items():
        paper = paper_index[pid]
        canon = canonical_filename(pid, paper["authors"], paper["year"])
        legacy = _legacy_filename(
            paper["ee_identifier"], paper["authors"], paper["year"]
        )

        if len(paths) > 1:
            # Two or more valid files: a person decides, so none is renamed
            choice = _choose_recorded(paths, paper["pdf_local_path"], canon, legacy)
            if choice is not None:
                recorded[pid] = choice
            kept = f"{choice.name} is recorded" if choice else "none is recorded"
            reason = f"{len(paths)} valid files for one paper, {kept}"
            conflicts.extend((path, pid, reason) for path in paths)
            continue

        path = paths[0]
        new_path = pdf_dir / canon
        if path.name in (canon, legacy):
            already_canonical.append((path, pid))
            recorded[pid] = path
        elif os.path.lexists(new_path):
            # The name is taken: nothing is overwritten or moved
            conflicts.append((path, pid, f"not renamed, {canon} already exists"))
            recorded[pid] = path
        else:
            if not dry_run:
                path.rename(new_path)
                logger.info("Renamed: %s → %s", path.name, new_path.name)
            renamed.append((path, new_path, pid))
            recorded[pid] = new_path

    # ── Compare each recorded file with the paper's stored hashes ─
    # Before the first write, so that no lock is held while files are hashed. In a
    # dry run no rename was made: the file is still under its old name.
    on_disk = {pid: old for old, _, pid in renamed} if dry_run else {}
    replaced, unchecked = _compare_with_stored_hashes(
        conn, recorded, on_disk, paper_index
    )
    to_clear = {pid for _, pid, _, cleared in replaced if cleared}

    # ── Update the database (unless dry-run) ────────────────────
    now = datetime.now(timezone.utc).isoformat()

    if not dry_run:
        for pid, actual_path in recorded.items():
            conn.execute(
                """UPDATE papers
                   SET download_status = 'success',
                       pdf_local_path = ?,
                       acquisition_date = ?
                   WHERE id = ?""",
                (str(actual_path), now, pid),
            )
            if pid in to_clear:
                # The check was made of the file that was replaced
                conn.execute(
                    """UPDATE papers
                       SET pdf_quality_check_status = NULL,
                           pdf_ai_language = NULL,
                           pdf_ai_content_type = NULL,
                           pdf_ai_confidence = NULL
                       WHERE id = ?""",
                    (pid,),
                )

            # Also update/insert full_text_assets if not present: the path on every
            # row, and no row's pdf_hash (see the docstring)
            existing = conn.execute(
                "SELECT id FROM full_text_assets WHERE paper_id = ?",
                (pid,),
            ).fetchone()
            if existing:
                conn.execute(
                    "UPDATE full_text_assets SET pdf_path = ? WHERE paper_id = ?",
                    (str(actual_path), pid),
                )
            else:
                conn.execute(
                    """INSERT INTO full_text_assets (paper_id, pdf_path)
                       VALUES (?, ?)""",
                    (pid, str(actual_path)),
                )

        conn.commit()

    n_conflicts = len({pid for _, pid, _ in conflicts})  # papers, not files

    # ── Papers still missing ────────────────────────────────────
    # A paper has a PDF where this run records one for it, or it was at success
    already_success_pids = {p["id"] for p in all_papers if p["download_status"] == "success"}
    all_covered = set(recorded) | already_success_pids
    still_missing = [p for p in all_papers if p["id"] not in all_covered]

    db.close()

    # ── Report ──────────────────────────────────────────────────
    mode_label = "DRY RUN — " if dry_run else ""

    print(f"\n{'='*60}")
    print(f"{mode_label}PDF VERIFY/IMPORT REPORT")
    print(f"{'='*60}")
    print(f"  PDF directory:  {pdf_dir}")
    print(f"  Files scanned:  {len(pdf_files)}")
    print()
    print(f"  Papers matched and verified:     {len(valid)}")
    print(f"  Papers renamed:                  {len(renamed)}")
    print(f"  Papers already in canonical name: {len(already_canonical)}")
    print(f"  Invalid files (need re-download): {len(invalid)}")
    print(f"  Unmatched files:                 {len(unmatched)}")
    print(f"  Papers still missing:            {len(still_missing)}")
    print(f"  Total acquisition progress:      "
          f"{len(all_covered)} of {total_included} papers have valid PDFs")

    if invalid:
        print(f"\n  INVALID FILES ({len(invalid)}):")
        for path, pid, reason in invalid:
            print(f"    {path.name} (paper_id={pid}): {reason}")

    if conflicts:
        print(f"\n  CONFLICTS ({n_conflicts}):")
        for path, pid, reason in conflicts:
            print(f"    {path.name} (paper_id={pid}): {reason}")

    if replaced:
        print(f"\n  REPLACED ({len(replaced)}):")
        for path, pid, status, cleared in replaced:
            if cleared:
                outcome = f"{status} {'would be cleared' if dry_run else 'cleared'}"
            else:
                outcome = "no confirmation to clear"
            print(f"    {path.name} (paper_id={pid}): matches no stored hash, {outcome}")

    if unchecked:
        print(f"\n  NOT COMPARED ({len(unchecked)}):")
        for path, pid, status in unchecked:
            print(f"    {path.name} (paper_id={pid}): the paper has no stored hash, {status} left as it is")

    if unmatched:
        print(f"\n  UNMATCHED FILES ({len(unmatched)}):")
        for path, reason in unmatched:
            print(f"    {path.name}: {reason}")

    if renamed and not dry_run:
        print(f"\n  RENAMED ({len(renamed)}):")
        for old_path, new_path, pid in renamed[:20]:
            print(f"    {old_path.name} → {new_path.name}")
        if len(renamed) > 20:
            print(f"    ... and {len(renamed) - 20} more")

    if dry_run:
        print(f"\n  This was a dry run. No files were renamed and no database changes were made.")
        if renamed:
            print(f"\n  WOULD RENAME ({len(renamed)}):")
            for old_path, new_path, pid in renamed[:20]:
                print(f"    {old_path.name} → {new_path.name}")
            if len(renamed) > 20:
                print(f"    ... and {len(renamed) - 20} more")

    print(f"{'='*60}\n")

    return {
        "files_scanned": len(pdf_files),
        "matched": len(matched),
        "valid": len(valid),
        "renamed": len(renamed),
        "already_canonical": len(already_canonical),
        "invalid": len(invalid),
        "invalid_files": [(str(p.name), pid, reason) for p, pid, reason in invalid],
        "conflicts": n_conflicts,
        "conflict_files": [(p.name, pid, reason) for p, pid, reason in conflicts],
        "replaced": len(replaced),
        "replaced_files": [(p.name, pid, status, cleared) for p, pid, status, cleared in replaced],
        "unchecked": len(unchecked),
        "unchecked_files": [(p.name, pid, status) for p, pid, status in unchecked],
        "unmatched": len(unmatched),
        "unmatched_files": [str(p.name) for p, _ in unmatched],
        "still_missing": len(still_missing),
        "total_included": total_included,
        "total_with_pdf": len(all_covered),
    }


# ── CLI ─────────────────────────────────────────────────────────────


def main():
    parser = argparse.ArgumentParser(
        description="Verify, rename, and register downloaded PDFs"
    )
    parser.add_argument("--review", required=True, help="Review name")
    parser.add_argument("--pdf-dir", help="PDF directory (defaults to review's pdfs/ dir)")
    parser.add_argument("--dry-run", action="store_true",
                        help="Report what would happen without making changes")

    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    verify_downloads(args.review, pdf_dir=args.pdf_dir, dry_run=args.dry_run)


if __name__ == "__main__":
    main()

"""U1B (R916(d)): verify_downloads reads a name that begins with an id only where the whole name is that paper's own
canonical name, and counts a paper as having a PDF only where one is recorded for it.

N1 to N4 are the contract lines of the 12aw-U1B brief. Every database and folder here is made under tmp_path."""

import json
from pathlib import Path

import pytest

from engine.acquisition.verify_downloads import _match_file_to_paper, verify_downloads
from engine.core.database import ReviewDatabase
from engine.search.models import Citation

REVIEW = "test_u1b"


def _pdf(tag: str) -> bytes:
    """A file _validate_pdf passes, with bytes of its own."""
    return b"%PDF-1.4\n" + tag.encode() + b"0" * 20000


def _index(pid, author, year):
    return {pid: {"id": pid, "ee_identifier": None, "authors": json.dumps([author]), "year": year}}


def _papers(tmp_path, *specs):
    """One selected paper per (ee_identifier, author, year); returns their ids and the PDF folder."""
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    pids = []
    for n, (ee, author, year) in enumerate(specs, 1):
        db.add_papers([Citation(title=f"Paper number {n}", abstract="Abstract", pmid=str(30000 + n), source="pubmed",
                                authors=[author], journal="J Test", year=year)])
        pid = db._conn.execute("SELECT id FROM papers ORDER BY id DESC LIMIT 1").fetchone()["id"]
        db.update_status(pid, "ABSTRACT_SCREENED_IN")
        db._conn.execute("UPDATE papers SET ee_identifier = ? WHERE id = ?", (ee, pid))
        pids.append(pid)
    db._conn.commit()
    db.close()
    folder = tmp_path / REVIEW / "pdfs"
    folder.mkdir(parents=True, exist_ok=True)
    return pids, folder


def _run(tmp_path, folder, **kw):
    return verify_downloads(REVIEW, pdf_dir=folder, data_root=tmp_path, **kw)


def _rows(tmp_path, pid):
    """What is stored for a paper, each path as its file's name: status, path, date, and the full_text_assets paths."""
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    status, path, when = db._conn.execute(
        "SELECT download_status, pdf_local_path, acquisition_date FROM papers WHERE id = ?", (pid,)).fetchone()
    assets = [r["pdf_path"] for r in db._conn.execute(
        "SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id", (pid,))]
    db.close()
    return status, path and Path(path).name, when, [Path(a).name for a in assets]


def _files(folder):
    return {p.name: p.read_bytes() for p in folder.iterdir()}


def test_m1_a_publishers_name_is_not_read_as_a_papers_id():
    """M1 (N1; R916(c), option A): the leading number is a selected paper's id, and the name is not that paper's own."""
    index = _index(464, "Lukas A", 2020)
    assert _match_file_to_paper("464_2019_Article_6893.pdf", index, {}) == (None, "unmatched")


def test_m2_a_name_that_begins_with_a_year_is_not_read_as_a_papers_id():
    """M2 (N1; R916(d)): "every other name of that shape is unmatched"."""
    assert _match_file_to_paper("2020_robotics.pdf", _index(2020, "Smith J", 2018), {}) == (None, "unmatched")


def test_m3_a_papers_own_canonical_name_is_read_back():
    """M3 (N1; R916(d)): the whole name is the canonical name of the paper its leading number names."""
    assert _match_file_to_paper("464_Lukas_2020.pdf", _index(464, "Lukas A", 2020), {}) == (464, "id_prefixed")


def test_m4_a_run_leaves_a_publishers_file_alone(tmp_path):
    """M4 (N1; R916(c)): a valid file under a publisher's name is not renamed or recorded, and is listed as unmatched."""
    (pid,), folder = _papers(tmp_path, (None, "Lukas A", 2020))
    name = f"{pid}_2019_Article_6893.pdf"
    (folder / name).write_bytes(_pdf("another paper"))
    before = _rows(tmp_path, pid)
    out = _run(tmp_path, folder)
    assert sorted(_files(folder)) == [name]
    assert _files(folder)[name] == _pdf("another paper")
    assert _rows(tmp_path, pid) == before
    assert (out["unmatched_files"], out["matched"], out["renamed"]) == ([name], 0, 0)


def test_m5_a_second_run_reads_back_the_names_the_first_one_gave(tmp_path):
    """M5 (N1; R916(c), "The tool can still read back its own files"): both files are matched and none is renamed."""
    pids, folder = _papers(tmp_path, (None, "Smith J", 2023), (None, "Smith J", 2023))
    for pid in pids:
        (folder / f"{pid}.pdf").write_bytes(_pdf(f"paper {pid}"))
    _run(tmp_path, folder)
    names = sorted(_files(folder))
    assert names == sorted(f"{pid}_Smith_2023.pdf" for pid in pids)
    out = _run(tmp_path, folder)
    assert (out["matched"], out["already_canonical"], out["renamed"], out["unmatched"]) == (2, 2, 0, 0)
    assert sorted(_files(folder)) == names


def test_m6_a_canonical_name_the_paper_no_longer_has_is_unmatched(tmp_path):
    """M6 (N2; R916(d)): the paper's year has changed since its file was named. The file and the rows stay as they were."""
    (pid,), folder = _papers(tmp_path, (None, "Doe A", 2021))
    (folder / f"{pid}.pdf").write_bytes(_pdf("good"))
    _run(tmp_path, folder)
    before = _rows(tmp_path, pid)
    assert before[1] == f"{pid}_Doe_2021.pdf"
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    db._conn.execute("UPDATE papers SET year = 2022 WHERE id = ?", (pid,))
    db._conn.commit()
    db.close()
    out = _run(tmp_path, folder)
    assert sorted(_files(folder)) == [f"{pid}_Doe_2021.pdf"]
    assert _rows(tmp_path, pid) == before
    assert out["unmatched_files"] == [f"{pid}_Doe_2021.pdf"]


@pytest.mark.parametrize("dry_run", [False, True], ids=["run", "dry run"])
def test_m7_a_paper_with_no_file_recorded_is_still_missing(tmp_path, dry_run):
    """M7 (N3; R916(d), "One"): two valid files, neither recorded, canonical nor legacy. A second paper, whose one file
    is recorded, is counted."""
    (pid, other), folder = _papers(tmp_path, ("EE-006", "Park E", 2024), (None, "Kim C", 2022))
    for name in (f"{pid}.pdf", "EE-006.pdf", f"{other}.pdf"):
        (folder / name).write_bytes(_pdf(name))
    out = _run(tmp_path, folder, dry_run=dry_run)
    assert _rows(tmp_path, pid)[1] is None
    assert (out["still_missing"], out["total_with_pdf"], out["total_included"]) == (1, 1, 2)


def test_m8_conflicts_counts_papers_and_conflict_files_lists_files(tmp_path):
    """M8 (N4; R916(d), "Two"): one paper with two valid files is one conflict and two entries."""
    (pid,), folder = _papers(tmp_path, ("EE-006", "Park E", 2024))
    names = [f"{pid}.pdf", "EE-006.pdf"]
    for name in names:
        (folder / name).write_bytes(_pdf(name))
    out = _run(tmp_path, folder)
    assert out["conflicts"] == 1
    assert sorted(n for n, _, _ in out["conflict_files"]) == sorted(names)

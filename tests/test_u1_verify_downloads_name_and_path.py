"""U1 (R915(f); INT-j12-7, and INT-j12-8's first finding): verify_downloads gives a paper's PDF a name built on
the paper's own id, and records the path of the file it validated.

C1 to C8 are the contract lines of the 12aw-U1 brief; R915(c) to (e) are the PI's rulings behind them. Every
database and folder here is made under tmp_path."""

import pytest

from engine.acquisition.verify_downloads import _match_file_to_paper, _validate_pdf, verify_downloads
from engine.core.database import ReviewDatabase
from engine.search.models import Citation

REVIEW = "test_u1"
HTML = b"<!DOCTYPE html><html><body>403 Forbidden</body></html>"


def _pdf(tag: str) -> bytes:
    """A file _validate_pdf passes, with bytes of its own."""
    return b"%PDF-1.4\n" + tag.encode() + b"0" * 20000


def _papers(tmp_path, *specs):
    """One selected paper per (ee_identifier, author, year); returns their ids and the PDF folder."""
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    pids = []
    for n, (ee, author, year) in enumerate(specs, 1):
        db.add_papers([Citation(title=f"Paper number {n}", abstract="Abstract", pmid=str(20000 + n), source="pubmed",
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
    """(download_status, pdf_local_path, acquisition_date) and the paper's full_text_assets paths, as stored."""
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    p = db._conn.execute("SELECT download_status, pdf_local_path, acquisition_date FROM papers WHERE id = ?", (pid,)).fetchone()
    a = db._conn.execute("SELECT pdf_path FROM full_text_assets WHERE paper_id = ? ORDER BY id", (pid,)).fetchall()
    db.close()
    return tuple(p), [r["pdf_path"] for r in a]


def _stored(tmp_path, pid):
    """The one path stored for a paper, required to be the same in both places."""
    (_, path, _), assets = _rows(tmp_path, pid)
    assert assets == [path]
    return path


def _set_stored(tmp_path, pid, path):
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    db._conn.execute("UPDATE papers SET pdf_local_path = ? WHERE id = ?", (str(path), pid))
    db._conn.commit()
    db.close()


def _names(folder):
    return sorted(p.name for p in folder.iterdir())


def test_k1_the_canonical_name_is_built_on_the_papers_own_id(tmp_path):
    """K1 (C1; R915(c), R915(d)): with or without a stored identifier the name is {papers.id}_{Author}_{Year}.pdf,
    and two papers that differ only in id have different names."""
    (a, b, c), folder = _papers(tmp_path, (None, "Smith J", 2023), (None, "Smith J", 2023), ("EE-047", "Smith J", 2023))
    for pid in (a, b, c):
        (folder / f"{pid}.pdf").write_bytes(_pdf(str(pid)))
    _run(tmp_path, folder)
    assert _names(folder) == sorted(f"{pid}_Smith_2023.pdf" for pid in (a, b, c))


def test_k2_a_name_that_begins_with_an_id_is_matched_to_that_paper():
    """K2 (C2 as N1 narrows it; R915(d), R916(c)): the paper's canonical name is read back on papers.id as "id_prefixed"."""
    index = {47: {"id": 47, "authors": '["Lukas A"]', "year": 2020}}
    assert _match_file_to_paper("47_Lukas_2020.pdf", index, {}) == (47, "id_prefixed")


def test_k2_a_name_that_begins_with_no_papers_id_is_unmatched():
    """K2 (C2; R915(d)): the same form with a number that is no selected paper's id is unmatched."""
    assert _match_file_to_paper("48_Lukas_2020.pdf", {47: {"id": 47}}, {"EE-048": 47}) == (None, "unmatched")


def test_k3_two_papers_of_one_surname_and_year_keep_a_file_each(tmp_path):
    """K3 (C1, C4; R915(d), R915(e); INT-j12-7): each paper's stored path names a file holding its own bytes, and a
    second run renames nothing and stores the same paths."""
    pids, folder = _papers(tmp_path, (None, "Smith J", 2023), (None, "Smith J", 2023))
    for pid in pids:
        (folder / f"{pid}.pdf").write_bytes(_pdf(f"paper {pid}"))
    _run(tmp_path, folder)
    first = {pid: _stored(tmp_path, pid) for pid in pids}
    assert len(set(first.values())) == 2
    for pid in pids:
        with open(first[pid], "rb") as f:
            assert f.read() == _pdf(f"paper {pid}")
    names = _names(folder)
    again = _run(tmp_path, folder)
    assert (again["renamed"], again["already_canonical"], again["unmatched"]) == (0, 2, 0)
    assert _names(folder) == names
    assert {pid: _stored(tmp_path, pid) for pid in pids} == first


def test_k4_the_stored_path_is_never_that_of_a_file_judged_invalid(tmp_path):
    """K4 (C4; R915(e); INT-j12-8, its first finding): an HTML page under the legacy name is not what is recorded."""
    (pid,), folder = _papers(tmp_path, ("EE-002", "Chen B", 2021))
    (folder / "EE-002_Chen_2021.pdf").write_bytes(HTML)
    (folder / f"{pid}.pdf").write_bytes(_pdf("good"))
    out = _run(tmp_path, folder)
    stored = _stored(tmp_path, pid)
    assert _validate_pdf(type(folder)(stored)) == (True, "valid")
    assert stored == str(folder / f"{pid}_Chen_2021.pdf")
    assert (folder / "EE-002_Chen_2021.pdf").read_bytes() == HTML
    assert (out["renamed"], out["invalid"], out["conflicts"]) == (1, 1, 0)


def test_k5_a_taken_canonical_name_is_a_conflict_and_the_checked_file_is_recorded(tmp_path, capsys):
    """K5 (C3, C6; R915(e)): the name is taken by an HTML page, so the valid file keeps its name and is recorded;
    nothing is overwritten or moved, and the conflict is reported."""
    (pid,), folder = _papers(tmp_path, (None, "Doe A", 2022))
    taken = folder / f"{pid}_Doe_2022.pdf"
    taken.write_bytes(HTML)
    (folder / f"{pid}.pdf").write_bytes(_pdf("good"))
    out = _run(tmp_path, folder)
    assert _stored(tmp_path, pid) == str(folder / f"{pid}.pdf")
    assert taken.read_bytes() == HTML
    assert _names(folder) == sorted([f"{pid}.pdf", taken.name])
    assert (out["conflicts"], out["renamed"], out["already_canonical"]) == (1, 0, 0)
    ((name, who, reason),) = out["conflict_files"]
    assert (name, who) == (f"{pid}.pdf", pid) and taken.name in reason
    printed = capsys.readouterr().out
    assert "CONFLICTS (1):" in printed and f"{pid}.pdf (paper_id={pid}): " in printed
    assert "Papers renamed:                  0" in printed


def test_k6_a_valid_file_under_its_legacy_name_is_left_there(tmp_path):
    """K6 (C3; R915(d), "No file is renamed"): it is recorded under that name and counted as already canonical."""
    (pid,), folder = _papers(tmp_path, ("EE-003", "Kim C", 2022))
    (folder / "EE-003_Kim_2022.pdf").write_bytes(_pdf("good"))
    out = _run(tmp_path, folder)
    assert _names(folder) == ["EE-003_Kim_2022.pdf"]
    assert _stored(tmp_path, pid) == str(folder / "EE-003_Kim_2022.pdf")
    assert (out["renamed"], out["already_canonical"]) == (0, 1)


@pytest.mark.parametrize("files, stored, recorded", [
    (("{pid}.pdf", "{pid}_Park_2024.pdf"), "{pid}.pdf", "{pid}.pdf"),
    (("{pid}_Park_2024.pdf", "EE-006_Park_2024.pdf"), None, "{pid}_Park_2024.pdf"),
    (("{pid}.pdf", "EE-006_Park_2024.pdf"), None, "EE-006_Park_2024.pdf"),
    (("{pid}.pdf", "EE-006.pdf"), "gone.pdf", None),
], ids=["the stored one", "else the canonical name", "else the legacy name", "else none"])
def test_k7_two_valid_files_of_one_paper_are_a_conflict_and_neither_is_renamed(tmp_path, files, stored, recorded):
    """K7 (C5; R915(e)'s last sentence, and R915(f): the order is the architect's design)."""
    (pid,), folder = _papers(tmp_path, ("EE-006", "Park E", 2024))
    names = [f.format(pid=pid) for f in files]
    for n in names:
        (folder / n).write_bytes(_pdf(n))
    if stored:
        _set_stored(tmp_path, pid, folder / stored.format(pid=pid))
    before = _rows(tmp_path, pid)
    out = _run(tmp_path, folder)
    assert _names(folder) == sorted(names)
    if recorded is None:
        assert _rows(tmp_path, pid) == before
    else:
        assert _stored(tmp_path, pid) == str(folder / recorded.format(pid=pid))
        assert _rows(tmp_path, pid)[0][0] == "success"
    assert (out["conflicts"], out["renamed"]) == (1, 0)
    assert sorted((n, p) for n, p, _ in out["conflict_files"]) == sorted((n, pid) for n in names)


def test_k8_a_dry_run_reports_the_conflict_and_changes_nothing(tmp_path):
    """K8 (C7; R915(e)): K5's folder in a dry run."""
    (pid,), folder = _papers(tmp_path, (None, "Doe A", 2022))
    (folder / f"{pid}_Doe_2022.pdf").write_bytes(HTML)
    (folder / f"{pid}.pdf").write_bytes(_pdf("good"))
    names, before = _names(folder), _rows(tmp_path, pid)
    out = _run(tmp_path, folder, dry_run=True)
    assert _names(folder) == names and _rows(tmp_path, pid) == before
    assert (out["conflicts"], out["renamed"]) == (1, 0)
    assert [(n, p) for n, p, _ in out["conflict_files"]] == [(f"{pid}.pdf", pid)]

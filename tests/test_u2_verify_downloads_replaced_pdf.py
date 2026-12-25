"""U2 (R920(b), (c); INT-j12-8, findings F4 and F5): verify_downloads says when a paper's PDF has been replaced. The check
that was made of the old one is left as it is (R921(c), which reverses C4's clearing).

C1 to C8 are the contract lines of the 12ax-U2 brief, D1 to D4 those of 12ax-U2B's. A paper is replaced where it has stored
hashes and the file recorded for it matches none. Every database and folder here is made under tmp_path."""

import hashlib
from unittest.mock import patch

import pytest

from engine.acquisition.verify_downloads import verify_downloads
from engine.core.database import ReviewDatabase
from engine.parsers.pdf_parser import compute_pdf_hash
from engine.search.models import Citation

REVIEW = "test_u2"
CONFIRMED = ("HUMAN_CONFIRMED", None, None, None)
FLAGGED = ("AI_CHECKED", "en", "abstract_only", 0.9)
NO_CHECK = (None, None, None, None)


def _pdf(tag: str) -> bytes:
    """A file _validate_pdf passes, with bytes of its own."""
    return b"%PDF-1.4\n" + tag.encode() + b"0" * 20000


A, B = _pdf("the file that was parsed and checked"), _pdf("another file")


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _paper(root, *, fields=NO_CHECK, rows=(), content_hash=None, name="{pid}_Chen_2021.pdf"):
    """One selected paper by Chen, 2021, its PDF recorded under `name`, with the four check fields and one asset row for
    each entry of `rows`: a hash for a parsed row, None for a row that has a path alone. Returns its id and the folder."""
    db = ReviewDatabase(REVIEW, data_root=root)
    db.add_papers([Citation(title="A paper", abstract="Abstract", pmid="40001", source="pubmed", authors=["Chen B"],
                            journal="J Test", year=2021)])
    pid = db._conn.execute("SELECT id FROM papers").fetchone()["id"]
    db.update_status(pid, "ABSTRACT_SCREENED_IN")
    folder = root / REVIEW / "pdfs"
    folder.mkdir(parents=True, exist_ok=True)
    path = str(folder / name.format(pid=pid))
    db._conn.execute(
        "UPDATE papers SET ee_identifier = 'EE-002', download_status = 'success', pdf_local_path = ?, pdf_content_hash = ?, "
        "pdf_quality_check_status = ?, pdf_ai_language = ?, pdf_ai_content_type = ?, pdf_ai_confidence = ? WHERE id = ?",
        (path, content_hash, *fields, pid))
    for n, digest in enumerate(rows, 1):
        parsed = (f"parsed_text/{pid}_v{n}.md", n, "docling", "2026-01-02T03:04:05+00:00") if digest else (None, 1, None, None)
        db._conn.execute("INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash, parsed_text_path, parsed_text_version, "
                         "parser_used, parsed_at) VALUES (?, ?, ?, ?, ?, ?, ?)", (pid, path, digest, *parsed))
    db._conn.commit()
    db.close()
    return pid, folder


def _read(root, sql, *args):
    db = ReviewDatabase(REVIEW, data_root=root)
    out = [tuple(r) for r in db._conn.execute(sql, args)]
    db.close()
    return out


def _fields(root, pid):
    return _read(root, "SELECT pdf_quality_check_status, pdf_ai_language, pdf_ai_content_type, pdf_ai_confidence "
                       "FROM papers WHERE id = ?", pid)[0]


def _run(root, folder, **kw):
    return verify_downloads(REVIEW, pdf_dir=folder, data_root=root, **kw)


def _everything(root):
    return _read(root, "SELECT * FROM papers"), _read(root, "SELECT * FROM full_text_assets ORDER BY id")


def test_k1_a_replaced_pdf_is_reported_and_leaves_a_persons_confirmation(tmp_path):
    """K1 (C2, D1; R921(c); F5): other valid bytes under the same name are a replacement. HUMAN_CONFIRMED stands."""
    fields = ("HUMAN_CONFIRMED", "en", "full_manuscript", 0.8)
    pid, folder = _paper(tmp_path, fields=fields, rows=[_sha(A)])
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(B)
    out = _run(tmp_path, folder)
    assert (out["replaced"], _fields(tmp_path, pid)) == (1, fields)


def test_k2_a_replaced_pdf_is_reported_and_leaves_the_models_check(tmp_path):
    """K2 (C2, D1; R921(c); F5): the same at AI_CHECKED, with the three AI fields set."""
    pid, folder = _paper(tmp_path, fields=FLAGGED, rows=[_sha(A)])
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(B)
    out = _run(tmp_path, folder)
    assert (out["replaced"], _fields(tmp_path, pid)) == (1, FLAGGED)


def test_k3_the_papers_own_content_hash_is_a_stored_hash(tmp_path):
    """K3 (C2, D1; R920(c), "and its pdf_content_hash"): the one stored hash is on the papers row."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[None], content_hash=_sha(A))
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(B)
    out = _run(tmp_path, folder)
    assert (out["replaced"], out["unchecked"], _fields(tmp_path, pid)) == (1, 0, CONFIRMED)


def test_k4_the_same_file_keeps_its_confirmation(tmp_path):
    """K4 (C2, D1; R920(c)): a file whose hash is a stored one is not a replacement. One stored hash of two is enough."""
    fields = ("HUMAN_CONFIRMED", "en", "full_manuscript", 0.8)
    pid, folder = _paper(tmp_path, fields=fields, rows=[_sha(A), None, _sha(B)])
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(A)
    out = _run(tmp_path, folder)
    assert (out["replaced"], _fields(tmp_path, pid)) == (0, fields)


def test_k5_a_paper_with_no_stored_hash_is_left_and_listed(tmp_path, capsys):
    """K5 (C4, C5; R920(c), "left as it is and listed in the report")."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[None, None])
    name = f"{pid}_Chen_2021.pdf"
    (folder / name).write_bytes(B)
    out = _run(tmp_path, folder)
    assert _fields(tmp_path, pid) == CONFIRMED
    assert (out["unchecked"], out["unchecked_files"]) == (1, [(name, pid, "HUMAN_CONFIRMED")])
    assert (out["replaced"], out["replaced_files"]) == (0, [])
    printed = capsys.readouterr().out
    assert "NOT COMPARED (1):" in printed and "no stored hash" in printed and "REPLACED" not in printed


def test_k6_every_row_gets_the_path_and_keeps_what_its_parse_recorded(tmp_path):
    """K6 (C3; R920(b); F4 as it reads it): the replacement comes under another name, so the recorded path changes."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[None, _sha(A)], content_hash=_sha(A), name="EE-002_Chen_2021.pdf")
    (folder / f"{pid}.pdf").write_bytes(B)
    sql = "SELECT id, pdf_hash, parsed_text_path, parsed_text_version, parser_used, parsed_at FROM full_text_assets ORDER BY id"
    before = _read(tmp_path, sql)
    _run(tmp_path, folder)
    path = str(folder / f"{pid}_Chen_2021.pdf")
    assert _read(tmp_path, "SELECT pdf_path FROM full_text_assets") == [(path,), (path,)]
    assert _read(tmp_path, sql) == before and len(before) == 2
    assert _read(tmp_path, "SELECT pdf_local_path, pdf_content_hash FROM papers") == [(path, _sha(A))]


def test_k7_the_summary_and_the_report_name_a_replaced_paper(tmp_path, capsys):
    """K7 (C5; R920(b), "the paper is reported as replaced"): K1's run reports one, K4's none."""
    pid, folder = _paper(tmp_path / "k1", fields=CONFIRMED, rows=[_sha(A)])
    name = f"{pid}_Chen_2021.pdf"
    (folder / name).write_bytes(B)
    out = _run(tmp_path / "k1", folder)
    assert (out["replaced"], out["replaced_files"]) == (1, [(name, pid, "HUMAN_CONFIRMED")])
    assert (out["unchecked"], out["unchecked_files"]) == (0, [])
    printed = capsys.readouterr().out
    assert "REPLACED (1):" in printed and f"{name} (paper_id={pid}): " in printed and "HUMAN_CONFIRMED" in printed

    pid, folder = _paper(tmp_path / "k4", fields=CONFIRMED, rows=[_sha(A)])
    (folder / name).write_bytes(A)
    out = _run(tmp_path / "k4", folder)
    assert (out["replaced"], out["replaced_files"], out["unchecked"]) == (0, [], 0)
    printed = capsys.readouterr().out
    assert "REPLACED" not in printed and "NOT COMPARED" not in printed


def test_k8_a_replaced_paper_that_was_never_checked_is_reported_and_left(tmp_path):
    """K8 (D1, D2): there is no checked status, and the entry says so."""
    fields = (None, "en", "full_manuscript", 0.8)
    pid, folder = _paper(tmp_path, fields=fields, rows=[_sha(A)])
    name = f"{pid}_Chen_2021.pdf"
    (folder / name).write_bytes(B)
    out = _run(tmp_path, folder)
    assert _fields(tmp_path, pid) == fields
    assert (out["replaced"], out["replaced_files"]) == (1, [(name, pid, None)])


@pytest.mark.parametrize("found", ["{pid}_Chen_2021.pdf", "{pid}.pdf"], ids=["its own name", "a name to be changed"])
def test_k9_a_dry_run_reports_the_replacement_and_changes_nothing(tmp_path, found):
    """K9 (C6): K1's folder in a dry run; and the same with the file still under a name a run would change."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[_sha(A)])
    (folder / found.format(pid=pid)).write_bytes(B)
    before = _everything(tmp_path)
    out = _run(tmp_path, folder, dry_run=True)
    assert _everything(tmp_path) == before
    assert [p.name for p in folder.iterdir()] == [found.format(pid=pid)]
    assert (out["replaced"], out["replaced_files"]) == (1, [(f"{pid}_Chen_2021.pdf", pid, "HUMAN_CONFIRMED")])


def test_k10_the_hash_compared_is_the_parsers(tmp_path):
    """K10 (C1): a row whose hash compute_pdf_hash made from the paper's file is that file's. Asserted by the summary."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED)
    path = folder / f"{pid}_Chen_2021.pdf"
    path.write_bytes(A)
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    db._conn.execute("INSERT INTO full_text_assets (paper_id, pdf_path, pdf_hash) VALUES (?, ?, ?)",
                     (pid, str(path), compute_pdf_hash(str(path))))
    db._conn.commit()
    db.close()
    out = _run(tmp_path, folder)
    assert (out["replaced"], out["unchecked"]) == (0, 0)
    assert _fields(tmp_path, pid) == CONFIRMED


def test_k11_of_two_valid_files_the_recorded_one_is_compared(tmp_path):
    """K11 (C7): the file under the recorded name holds other bytes; the parsed one is beside it, and is not recorded."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[_sha(A)])
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(B)
    (folder / "EE-002.pdf").write_bytes(A)
    out = _run(tmp_path, folder)
    assert out["replaced_files"] == [(f"{pid}_Chen_2021.pdf", pid, "HUMAN_CONFIRMED")]
    assert _fields(tmp_path, pid) == CONFIRMED


def test_a_file_that_cannot_be_hashed_clears_nothing(tmp_path):
    """C2, D4: a file that has gone when it is hashed has no hash, so it is not a replacement: the run stops."""
    pid, folder = _paper(tmp_path, fields=CONFIRMED, rows=[_sha(A)])
    (folder / f"{pid}_Chen_2021.pdf").write_bytes(A)
    before = _everything(tmp_path)

    def valid_and_then_gone(path):
        path.unlink()
        return True, "valid"

    with patch("engine.acquisition.verify_downloads._validate_pdf", valid_and_then_gone), pytest.raises(FileNotFoundError):
        _run(tmp_path, folder)
    assert _everything(tmp_path) == before

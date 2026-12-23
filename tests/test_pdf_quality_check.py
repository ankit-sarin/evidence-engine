"""A person's PROCEED survives the next PDF quality-check run (INT-j12-9).

`pdf_quality_import` records a PROCEED as `pdf_quality_check_status =
'HUMAN_CONFIRMED'`. The quality check selected every paper not yet `AI_CHECKED`,
a confirmed one included, and wrote `AI_CHECKED` over whatever was there.

The database is a scratch review under tmp_path, the PDFs are one-page files made
here, and the model call is stubbed.
"""

import json
import sqlite3
from types import SimpleNamespace

import fitz
import pytest

from engine.acquisition import pdf_quality_check as qc
from engine.core.database import ReviewDatabase
from engine.search.models import Citation

REVIEW = "quality_check"
ANSWER = json.dumps({"language": "German", "content_type": "abstract_only",
                     "confidence": 0.9, "note": "stubbed"})


@pytest.fixture()
def review(tmp_path, monkeypatch):
    """`add(status)` puts in one paper with a PDF on disk and gives its id; `status(pid)` reads back."""
    monkeypatch.setattr(qc, "DATA_ROOT", tmp_path)
    db = ReviewDatabase(REVIEW, data_root=tmp_path)
    db.close()
    path = tmp_path / REVIEW / "review.db"

    def run(sql, args=()):
        conn = sqlite3.connect(path)
        try:
            row = conn.execute(sql, args).fetchone()
            conn.commit()
            return row
        finally:
            conn.close()

    def add(status):
        n = run("SELECT COUNT(*) FROM papers")[0] + 1
        pdf = tmp_path / f"{n}.pdf"
        doc = fitz.open()
        doc.new_page()
        doc.save(pdf)
        doc.close()
        db = ReviewDatabase(REVIEW, data_root=tmp_path)
        db.add_papers([Citation(title=f"Paper {n}", source="pubmed", pmid=str(n))])
        db.close()
        pid = run("SELECT MAX(id) FROM papers")[0]
        set_status(pid, status)
        run("UPDATE papers SET pdf_local_path = ? WHERE id = ?", (str(pdf), pid))
        return pid

    def set_status(pid, status):
        run("UPDATE papers SET pdf_quality_check_status = ? WHERE id = ?", (status, pid))

    def status(pid):
        return run("SELECT pdf_quality_check_status FROM papers WHERE id = ?", (pid,))[0]

    return SimpleNamespace(add=add, set_status=set_status, status=status)


def _stub_model(monkeypatch, during_call=lambda n: None):
    """Answer every model call; `during_call(n)` runs while call n is under way."""
    calls = []

    def chat(messages, **kwargs):
        calls.append(messages)
        during_call(len(calls))
        return SimpleNamespace(message=SimpleNamespace(content=ANSWER))

    monkeypatch.setattr(qc, "ollama_chat", chat)
    return calls


def test_a_confirmed_paper_is_not_checked_again(review, monkeypatch):
    pid = review.add("HUMAN_CONFIRMED")
    calls = _stub_model(monkeypatch)

    qc.run_quality_check(REVIEW)

    assert review.status(pid) == "HUMAN_CONFIRMED"
    assert calls == [], "a model call was made for a paper a person had confirmed"


def test_a_paper_confirmed_while_the_run_is_under_way_stays_confirmed(review, monkeypatch):
    """The papers are read once, at the start, so leaving confirmed papers out of
    the selection does not cover a PROCEED imported during the run."""
    first, second = review.add(None), review.add(None)
    calls = _stub_model(
        monkeypatch,
        during_call=lambda n: review.set_status(first, "HUMAN_CONFIRMED") if n == 1 else None)

    qc.run_quality_check(REVIEW)

    assert len(calls) == 2, "both papers were selected before the confirmation"
    assert review.status(first) == "HUMAN_CONFIRMED"
    assert review.status(second) == "AI_CHECKED", "an unconfirmed paper is still recorded"

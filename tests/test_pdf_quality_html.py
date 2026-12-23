"""Every paper with a PDF is on the quality review page (INT-j12-10).

A paper whose AI check failed or never ran matched none of the page's sections,
was not in its Total, and did not hold Export Final back.

These tests read the HTML the generator writes. They run no JavaScript: what
they say about the Export Final button is read from the page's script text.
"""

import re
import sqlite3
from html import unescape
from types import SimpleNamespace

import pytest

from engine.acquisition import pdf_quality_html as qh
from engine.core.database import ReviewDatabase
from engine.search.models import Citation

REVIEW = "quality_page"
GROUP = "Papers With a PDF and No AI Classification"


@pytest.fixture()
def review(tmp_path, monkeypatch):
    """`add(...)` puts in one paper with a PDF path and gives its id; `page()` makes the page and
    gives its HTML and the stats."""
    monkeypatch.setattr(qh, "DATA_ROOT", tmp_path)
    ReviewDatabase(REVIEW, data_root=tmp_path).close()
    path = tmp_path / REVIEW / "review.db"

    def add(title, check=None, language=None, content_type=None, status="PDF_ACQUIRED"):
        n = _one("SELECT COUNT(*) FROM papers") + 1
        db = ReviewDatabase(REVIEW, data_root=tmp_path)
        db.add_papers([Citation(title=title, source="pubmed", pmid=str(n))])
        db.close()
        pid = _one("SELECT MAX(id) FROM papers")
        _one("""UPDATE papers SET ee_identifier = ?, status = ?, pdf_local_path = ?,
                       pdf_quality_check_status = ?, pdf_ai_language = ?,
                       pdf_ai_content_type = ?, pdf_ai_confidence = ?
                WHERE id = ? RETURNING id""",
             (f"EE-{n:03d}", status, f"/pdfs/{n}.pdf", check, language, content_type,
              0.9 if check == "AI_CHECKED" else None, pid))
        return pid

    def _one(sql, args=()):
        conn = sqlite3.connect(path)
        try:
            value = conn.execute(sql, args).fetchone()[0]
            conn.commit()
            return value
        finally:
            conn.close()

    def page():
        out, stats = qh.generate_quality_html(REVIEW, output_path=str(tmp_path / "page.html"))
        return out.read_text(encoding="utf-8"), stats

    return SimpleNamespace(add=add, page=page, one=_one, out=tmp_path / "cli.html")


def _group(html):
    """(the count the group's heading states, its rows as lists of cell texts)"""
    m = re.search(rf"<h2[^>]*>\s*{GROUP} \((\d+)\)\s*</h2>(.*?)<h2", html, re.S)
    assert m, "the page has no group for papers with a PDF and no AI classification"
    rows = [[unescape(re.sub(r"<[^>]+>", "", c)).strip()
             for c in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)]
            for row in re.findall(r"<tr[^>]*data-pid[^>]*>(.*?)</tr>", m.group(2), re.S)]
    return int(m.group(1)), rows


def _total(html):
    return int(re.search(r"Total: <span[^>]*>(\d+)</span>", html).group(1))


def _names(rows, pid, title):
    return sum(str(pid) in row and title in row for row in rows)


def test_a_paper_never_classified_is_named_in_a_group_of_its_own(review):
    pid = review.add("Never Checked Paper")
    review.add("Passed Paper", "AI_CHECKED", "English", "full_manuscript")

    html, _ = review.page()

    count, rows = _group(html)
    assert count == len(rows) == 1
    assert _names(rows, pid, "Never Checked Paper") == 1


def test_a_paper_checked_with_no_language_is_in_the_same_group(review):
    """`AI_CHECKED` with a NULL language holds no classification, whatever its type; it is
    named once on the page, in the group."""
    full = review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")
    abstract = review.add("No Language Abstract", "AI_CHECKED", None, "abstract_only")

    html, _ = review.page()

    count, rows = _group(html)
    assert count == len(rows) == 2
    assert _names(rows, full, "No Language Paper") == 1
    assert _names(rows, abstract, "No Language Abstract") == 1
    assert len(re.findall(rf'<tr[^>]*data-pid="{abstract}"', html)) == 1


def test_the_total_counts_every_paper_with_a_pdf(review, monkeypatch, capsys):
    review.add("Never Checked Paper")
    review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")
    review.add("Confirmed Without Classification", "HUMAN_CONFIRMED")
    review.add("Confirmed German", "HUMAN_CONFIRMED", "German", "full_manuscript")
    review.add("Passed Paper", "AI_CHECKED", "English", "full_manuscript")
    review.add("Flagged Paper", "AI_CHECKED", "German", "full_manuscript")
    review.add("Excluded Paper", "AI_CHECKED", "German", "full_manuscript", "PDF_EXCLUDED")
    with_pdf = review.one("SELECT COUNT(*) FROM papers WHERE pdf_local_path IS NOT NULL")

    html, stats = review.page()

    assert _total(html) == stats["total"] == with_pdf == 7
    assert _group(html)[0] == 2, "the confirmed paper is not in the group"
    assert stats["finalized_confirmed"] == 2, "it is counted as confirmed"

    monkeypatch.setattr("sys.argv", ["pdf_quality_html", "--review", REVIEW,
                                     "--output", str(review.out)])
    qh.main()
    printed = capsys.readouterr().out
    assert re.search(r"No AI classification:\s+2\b", printed)
    assert re.search(r"Total:\s+7\b", printed)


def _export_final_terms(html):
    """The operands of the one statement that sets the button's `disabled`, each
    `NAME > 0`, as {name: the number a `const NAME = n;` line gives it, else None}."""
    script = html[html.index("<script>"):]
    found = re.findall(r"getElementById\('finalBtn'\)\.disabled = \((.*?)\);", script)
    assert len(found) == 1, "one statement decides the button"
    terms = {}
    for term in found[0].split("||"):
        name = re.fullmatch(r"\s*(\w+) > 0\s*", term).group(1)
        const = re.search(rf"^const {name} = (\d+);$", script, re.M)
        terms[name] = int(const.group(1)) if const else None
    return terms


def test_export_final_stays_off_while_a_paper_is_unclassified(review):
    review.add("Never Checked Paper")
    review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")

    html, _ = review.page()

    assert re.search(r'<button[^>]*id="finalBtn"[^>]*\sdisabled>', html), "off as the page opens"
    terms = _export_final_terms(html)
    assert 2 in terms.values(), f"the group's count does not hold the button off: {terms}"
    assert "needs" in terms, "an open disposition still holds it off"

    review.one("UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' RETURNING id")
    html, _ = review.page()
    assert set(_export_final_terms(html).values()) == {None, 0}

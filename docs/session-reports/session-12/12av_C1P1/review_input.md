# Review input: branch fast/12av-c1p1, three rows

## INT-j12-9

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md (it has no dated note):

> | INT-j12-9 | A human PROCEED is erased by the next quality-check run | 1 | P4 | R599 | `12j_review_w2.md` row 12 (L10-C3; `engine/acquisition/pdf_quality_check.py` — `_get_papers_to_check`, `run_quality_check`; `pdf_quality_import.import_dispositions`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

> | INT-j12-9 | P4 — R599 |

### INT-j12-9: test commit 247ee7c4f113258486b2b33ff22aebcb43a9efd6

````diff
diff --git a/tests/test_pdf_quality_check.py b/tests/test_pdf_quality_check.py
new file mode 100644
index 0000000..8a8d55c
--- /dev/null
+++ b/tests/test_pdf_quality_check.py
@@ -0,0 +1,103 @@
+"""A person's PROCEED survives the next PDF quality-check run (INT-j12-9).
+
+`pdf_quality_import` records a PROCEED as `pdf_quality_check_status =
+'HUMAN_CONFIRMED'`. The quality check selected every paper not yet `AI_CHECKED`,
+a confirmed one included, and wrote `AI_CHECKED` over whatever was there.
+
+The database is a scratch review under tmp_path, the PDFs are one-page files made
+here, and the model call is stubbed.
+"""
+
+import json
+import sqlite3
+from types import SimpleNamespace
+
+import fitz
+import pytest
+
+from engine.acquisition import pdf_quality_check as qc
+from engine.core.database import ReviewDatabase
+from engine.search.models import Citation
+
+REVIEW = "quality_check"
+ANSWER = json.dumps({"language": "German", "content_type": "abstract_only",
+                     "confidence": 0.9, "note": "stubbed"})
+
+
+@pytest.fixture()
+def review(tmp_path, monkeypatch):
+    """`add(status)` puts in one paper with a PDF on disk and gives its id; `status(pid)` reads back."""
+    monkeypatch.setattr(qc, "DATA_ROOT", tmp_path)
+    db = ReviewDatabase(REVIEW, data_root=tmp_path)
+    db.close()
+    path = tmp_path / REVIEW / "review.db"
+
+    def run(sql, args=()):
+        conn = sqlite3.connect(path)
+        try:
+            row = conn.execute(sql, args).fetchone()
+            conn.commit()
+            return row
+        finally:
+            conn.close()
+
+    def add(status):
+        n = run("SELECT COUNT(*) FROM papers")[0] + 1
+        pdf = tmp_path / f"{n}.pdf"
+        doc = fitz.open()
+        doc.new_page()
+        doc.save(pdf)
+        doc.close()
+        db = ReviewDatabase(REVIEW, data_root=tmp_path)
+        db.add_papers([Citation(title=f"Paper {n}", source="pubmed", pmid=str(n))])
+        db.close()
+        pid = run("SELECT MAX(id) FROM papers")[0]
+        set_status(pid, status)
+        run("UPDATE papers SET pdf_local_path = ? WHERE id = ?", (str(pdf), pid))
+        return pid
+
+    def set_status(pid, status):
+        run("UPDATE papers SET pdf_quality_check_status = ? WHERE id = ?", (status, pid))
+
+    def status(pid):
+        return run("SELECT pdf_quality_check_status FROM papers WHERE id = ?", (pid,))[0]
+
+    return SimpleNamespace(add=add, set_status=set_status, status=status)
+
+
+def _stub_model(monkeypatch, during_call=lambda n: None):
+    """Answer every model call; `during_call(n)` runs while call n is under way."""
+    calls = []
+
+    def chat(messages, **kwargs):
+        calls.append(messages)
+        during_call(len(calls))
+        return SimpleNamespace(message=SimpleNamespace(content=ANSWER))
+
+    monkeypatch.setattr(qc, "ollama_chat", chat)
+    return calls
+
+
+def test_a_confirmed_paper_is_not_checked_again(review, monkeypatch):
+    pid = review.add("HUMAN_CONFIRMED")
+    calls = _stub_model(monkeypatch)
+
+    qc.run_quality_check(REVIEW)
+
+    assert review.status(pid) == "HUMAN_CONFIRMED"
+    assert calls == [], "a model call was made for a paper a person had confirmed"
+
+
+def test_a_paper_confirmed_while_the_run_is_under_way_stays_confirmed(review, monkeypatch):
+    """The papers are read once, at the start, so leaving confirmed papers out of
+    the selection does not cover a PROCEED imported during the run."""
+    first, second = review.add(None), review.add(None)
+    calls = _stub_model(
+        monkeypatch,
+        during_call=lambda n: review.set_status(first, "HUMAN_CONFIRMED") if n == 1 else None)
+
+    qc.run_quality_check(REVIEW)
+
+    assert len(calls) == 2, "both papers were selected before the confirmation"
+    assert review.status(first) == "HUMAN_CONFIRMED"
+    assert review.status(second) == "AI_CHECKED", "an unconfirmed paper is still recorded"
````

### INT-j12-9: fix commit 1ee468cb2e5f06a4a135e00a3e6e082df499f9dc

````diff
diff --git a/docs/inventory/entry_points.json b/docs/inventory/entry_points.json
index 6b49d59..ecca8e1 100644
--- a/docs/inventory/entry_points.json
+++ b/docs/inventory/entry_points.json
@@ -3174,7 +3174,7 @@
           {
             "default": "unset",
             "dest": null,
-            "line": 287,
+            "line": 297,
             "names": [
               "--review"
             ],
@@ -3183,7 +3183,7 @@
           {
             "default": "None",
             "dest": null,
-            "line": 288,
+            "line": 298,
             "names": [
               "--spec"
             ],
@@ -3192,7 +3192,7 @@
           {
             "default": "unset",
             "dest": null,
-            "line": 289,
+            "line": 299,
             "names": [
               "--dry-run"
             ],
@@ -3201,7 +3201,7 @@
           {
             "default": "None",
             "dest": null,
-            "line": 290,
+            "line": 300,
             "names": [
               "--limit"
             ],
@@ -3215,7 +3215,7 @@
         "path_construction": [
           {
             "kind": "literal",
-            "line": 288,
+            "line": 298,
             "role": "help_text",
             "text": "Override the Review Spec path. Defaults to review_specs/<review>.yaml; an override must carry the same review_id."
           }
@@ -3225,7 +3225,7 @@
         "spec_access": [
           {
             "func": "load_spec_for",
-            "line": 300,
+            "line": 310,
             "scope": "main"
           }
         ],
@@ -6644,7 +6644,7 @@
     "throwaway_copies": []
   },
   "meta": {
-    "generated_at_commit": "ce9520f7d61d813706d0834ce0b434c18bd45297",
+    "generated_at_commit": "247ee7c4f113258486b2b33ff22aebcb43a9efd6",
     "scan_roots": [
       "engine",
       "scripts",
diff --git a/docs/inventory/entry_points.md b/docs/inventory/entry_points.md
index bc6c342..e038cb2 100644
--- a/docs/inventory/entry_points.md
+++ b/docs/inventory/entry_points.md
@@ -1,7 +1,7 @@
 # Entry-point and authority-reader inventory
 
 **GENERATED — DO NOT EDIT.** Regenerate with `python -m engine.tools.inventory --write`.
-Generated at commit `ce9520f7d61d813706d0834ce0b434c18bd45297` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
+Generated at commit `247ee7c4f113258486b2b33ff22aebcb43a9efd6` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
 A drift test at the standard gate fails if this file's JSON twin stops matching the tree.
 
 ## Summary
diff --git a/engine/acquisition/pdf_quality_check.py b/engine/acquisition/pdf_quality_check.py
index 91d58b3..0f32aa2 100644
--- a/engine/acquisition/pdf_quality_check.py
+++ b/engine/acquisition/pdf_quality_check.py
@@ -151,7 +151,11 @@ def _classify_page(
 
 
 def _get_papers_to_check(conn: sqlite3.Connection, limit: int | None = None) -> list[dict]:
-    """Find papers with PDFs on disk that haven't been quality-checked yet."""
+    """Find papers with PDFs on disk that haven't been quality-checked yet.
+
+    A paper a person has confirmed is not selected: that decision outranks the
+    classifier's (INT-j12-9).
+    """
     query = """
         SELECT p.id, p.ee_identifier, p.title,
                COALESCE(ft.pdf_path, p.pdf_local_path) AS pdf_path
@@ -159,7 +163,7 @@ def _get_papers_to_check(conn: sqlite3.Connection, limit: int | None = None) ->
         LEFT JOIN full_text_assets ft ON ft.paper_id = p.id
         WHERE (ft.pdf_path IS NOT NULL OR p.pdf_local_path IS NOT NULL)
           AND (p.pdf_quality_check_status IS NULL
-               OR p.pdf_quality_check_status != 'AI_CHECKED')
+               OR p.pdf_quality_check_status NOT IN ('AI_CHECKED', 'HUMAN_CONFIRMED'))
           AND p.status NOT IN ('ABSTRACT_SCREENED_OUT', 'REJECTED', 'PDF_EXCLUDED')
         ORDER BY p.id
     """
@@ -247,16 +251,22 @@ def run_quality_check(
             stats["results"].append(record)
 
             if not dry_run:
-                conn.execute(
+                # The papers were read once, at the start; a person may have
+                # confirmed this one since, and that confirmation stands.
+                written = conn.execute(
                     """UPDATE papers
                        SET pdf_ai_language = ?,
                            pdf_ai_content_type = ?,
                            pdf_ai_confidence = ?,
                            pdf_quality_check_status = 'AI_CHECKED'
-                       WHERE id = ?""",
+                       WHERE id = ?
+                         AND pdf_quality_check_status IS NOT 'HUMAN_CONFIRMED'""",
                     (lang, ctype, conf, pid),
-                )
+                ).rowcount
                 conn.commit()
+                if not written:
+                    logger.info("  %s: confirmed by a person during this run; "
+                                "classification not stored", ee)
 
             stats["checked"] += 1
             timed_out = []
````

## INT-j12-10

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md (it has no dated note):

> | INT-j12-10 | A paper whose AI check failed (or never ran) is on no section of the quality review page; "Export Final" still enables | 1 | P4 (the read-out's cell: "1 / P4 (2 if the gate is ruled advisory)") R600: "every other "may weigh" alternative (rows 7, 9, 13, 16, 17(a), 23, 30, 31, 49) stands as the lead entered it; the owning package's Phase A may move the class." Pre-tag: closes on its minimum loud-failure fix (R601); full fix: requirement note on J1. | R599; R600; R601 | `12j_review_w2.md` row 13 (L10-C4; `engine/acquisition/pdf_quality_check.py::run_quality_check`; `engine/acquisition/pdf_quality_html.py::_query_section1/2/3`, `generate_quality_html`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

> | INT-j12-10 | P4 — R599, R600, R601 |

From the ruling on this row (R906(c)):

> What is ruled: option A. The row's minimum loud-failure fix (R601) is: the page
> states how many papers have a PDF and no AI classification that a person has not
> confirmed, lists them, counts every paper with a PDF in its Total, and keeps Export
> Final off while that number is above zero. No disposition is offered for such a
> paper from the page; that, with the full fix, stays a requirement note on J1. The
> architect's reading under it, not put to the PI: a paper whose stored language or
> content type is NULL has no classification, and a paper a person has confirmed is
> counted as confirmed whatever its classification.

### INT-j12-10: test commit 308eb9e786d642b2ca2522e0d22e6ecfbf85e055

````diff
diff --git a/tests/test_pdf_quality_html.py b/tests/test_pdf_quality_html.py
new file mode 100644
index 0000000..0bd651d
--- /dev/null
+++ b/tests/test_pdf_quality_html.py
@@ -0,0 +1,158 @@
+"""Every paper with a PDF is on the quality review page (INT-j12-10).
+
+A paper whose AI check failed or never ran matched none of the page's sections,
+was not in its Total, and did not hold Export Final back.
+
+These tests read the HTML the generator writes. They run no JavaScript: what
+they say about the Export Final button is read from the page's script text.
+"""
+
+import re
+import sqlite3
+from html import unescape
+from types import SimpleNamespace
+
+import pytest
+
+from engine.acquisition import pdf_quality_html as qh
+from engine.core.database import ReviewDatabase
+from engine.search.models import Citation
+
+REVIEW = "quality_page"
+GROUP = "Papers With a PDF and No AI Classification"
+
+
+@pytest.fixture()
+def review(tmp_path, monkeypatch):
+    """`add(...)` puts in one paper with a PDF path and gives its id; `page()` makes the page and
+    gives its HTML and the stats."""
+    monkeypatch.setattr(qh, "DATA_ROOT", tmp_path)
+    ReviewDatabase(REVIEW, data_root=tmp_path).close()
+    path = tmp_path / REVIEW / "review.db"
+
+    def add(title, check=None, language=None, content_type=None, status="PDF_ACQUIRED"):
+        n = _one("SELECT COUNT(*) FROM papers") + 1
+        db = ReviewDatabase(REVIEW, data_root=tmp_path)
+        db.add_papers([Citation(title=title, source="pubmed", pmid=str(n))])
+        db.close()
+        pid = _one("SELECT MAX(id) FROM papers")
+        _one("""UPDATE papers SET ee_identifier = ?, status = ?, pdf_local_path = ?,
+                       pdf_quality_check_status = ?, pdf_ai_language = ?,
+                       pdf_ai_content_type = ?, pdf_ai_confidence = ?
+                WHERE id = ? RETURNING id""",
+             (f"EE-{n:03d}", status, f"/pdfs/{n}.pdf", check, language, content_type,
+              0.9 if check == "AI_CHECKED" else None, pid))
+        return pid
+
+    def _one(sql, args=()):
+        conn = sqlite3.connect(path)
+        try:
+            value = conn.execute(sql, args).fetchone()[0]
+            conn.commit()
+            return value
+        finally:
+            conn.close()
+
+    def page():
+        out, stats = qh.generate_quality_html(REVIEW, output_path=str(tmp_path / "page.html"))
+        return out.read_text(encoding="utf-8"), stats
+
+    return SimpleNamespace(add=add, page=page, one=_one, out=tmp_path / "cli.html")
+
+
+def _group(html):
+    """(the count the group's heading states, its rows as lists of cell texts)"""
+    m = re.search(rf"<h2[^>]*>\s*{GROUP} \((\d+)\)\s*</h2>(.*?)<h2", html, re.S)
+    assert m, "the page has no group for papers with a PDF and no AI classification"
+    rows = [[unescape(re.sub(r"<[^>]+>", "", c)).strip()
+             for c in re.findall(r"<td[^>]*>(.*?)</td>", row, re.S)]
+            for row in re.findall(r"<tr[^>]*data-pid[^>]*>(.*?)</tr>", m.group(2), re.S)]
+    return int(m.group(1)), rows
+
+
+def _total(html):
+    return int(re.search(r"Total: <span[^>]*>(\d+)</span>", html).group(1))
+
+
+def _names(rows, pid, title):
+    return sum(str(pid) in row and title in row for row in rows)
+
+
+def test_a_paper_never_classified_is_named_in_a_group_of_its_own(review):
+    pid = review.add("Never Checked Paper")
+    review.add("Passed Paper", "AI_CHECKED", "English", "full_manuscript")
+
+    html, _ = review.page()
+
+    count, rows = _group(html)
+    assert count == len(rows) == 1
+    assert _names(rows, pid, "Never Checked Paper") == 1
+
+
+def test_a_paper_checked_with_no_language_is_in_the_same_group(review):
+    """`AI_CHECKED` with a NULL language holds no classification, whatever its type; it is
+    named once on the page, in the group."""
+    full = review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")
+    abstract = review.add("No Language Abstract", "AI_CHECKED", None, "abstract_only")
+
+    html, _ = review.page()
+
+    count, rows = _group(html)
+    assert count == len(rows) == 2
+    assert _names(rows, full, "No Language Paper") == 1
+    assert _names(rows, abstract, "No Language Abstract") == 1
+    assert len(re.findall(rf'<tr[^>]*data-pid="{abstract}"', html)) == 1
+
+
+def test_the_total_counts_every_paper_with_a_pdf(review, monkeypatch, capsys):
+    review.add("Never Checked Paper")
+    review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")
+    review.add("Confirmed Without Classification", "HUMAN_CONFIRMED")
+    review.add("Confirmed German", "HUMAN_CONFIRMED", "German", "full_manuscript")
+    review.add("Passed Paper", "AI_CHECKED", "English", "full_manuscript")
+    review.add("Flagged Paper", "AI_CHECKED", "German", "full_manuscript")
+    review.add("Excluded Paper", "AI_CHECKED", "German", "full_manuscript", "PDF_EXCLUDED")
+    with_pdf = review.one("SELECT COUNT(*) FROM papers WHERE pdf_local_path IS NOT NULL")
+
+    html, stats = review.page()
+
+    assert _total(html) == stats["total"] == with_pdf == 7
+    assert _group(html)[0] == 2, "the confirmed paper is not in the group"
+    assert stats["finalized_confirmed"] == 2, "it is counted as confirmed"
+
+    monkeypatch.setattr("sys.argv", ["pdf_quality_html", "--review", REVIEW,
+                                     "--output", str(review.out)])
+    qh.main()
+    printed = capsys.readouterr().out
+    assert re.search(r"No AI classification:\s+2\b", printed)
+    assert re.search(r"Total:\s+7\b", printed)
+
+
+def _export_final_terms(html):
+    """The operands of the one statement that sets the button's `disabled`, each
+    `NAME > 0`, as {name: the number a `const NAME = n;` line gives it, else None}."""
+    script = html[html.index("<script>"):]
+    found = re.findall(r"getElementById\('finalBtn'\)\.disabled = \((.*?)\);", script)
+    assert len(found) == 1, "one statement decides the button"
+    terms = {}
+    for term in found[0].split("||"):
+        name = re.fullmatch(r"\s*(\w+) > 0\s*", term).group(1)
+        const = re.search(rf"^const {name} = (\d+);$", script, re.M)
+        terms[name] = int(const.group(1)) if const else None
+    return terms
+
+
+def test_export_final_stays_off_while_a_paper_is_unclassified(review):
+    review.add("Never Checked Paper")
+    review.add("No Language Paper", "AI_CHECKED", None, "full_manuscript")
+
+    html, _ = review.page()
+
+    assert re.search(r'<button[^>]*id="finalBtn"[^>]*\sdisabled>', html), "off as the page opens"
+    terms = _export_final_terms(html)
+    assert 2 in terms.values(), f"the group's count does not hold the button off: {terms}"
+    assert "needs" in terms, "an open disposition still holds it off"
+
+    review.one("UPDATE papers SET pdf_quality_check_status = 'HUMAN_CONFIRMED' RETURNING id")
+    html, _ = review.page()
+    assert set(_export_final_terms(html).values()) == {None, 0}
````

### INT-j12-10: fix commit 331a3f706a62fb969ea4f89f08b99a0a362c8f20

````diff
diff --git a/docs/inventory/entry_points.json b/docs/inventory/entry_points.json
index ecca8e1..3f13b84 100644
--- a/docs/inventory/entry_points.json
+++ b/docs/inventory/entry_points.json
@@ -3238,7 +3238,7 @@
           {
             "default": "unset",
             "dest": null,
-            "line": 719,
+            "line": 787,
             "names": [
               "--review"
             ],
@@ -3247,7 +3247,7 @@
           {
             "default": "'quality_check'",
             "dest": null,
-            "line": 720,
+            "line": 788,
             "names": [
               "--mode"
             ],
@@ -3256,7 +3256,7 @@
           {
             "default": "None",
             "dest": null,
-            "line": 725,
+            "line": 793,
             "names": [
               "--output"
             ],
@@ -3270,7 +3270,7 @@
         "path_construction": [
           {
             "kind": "f-string",
-            "line": 378,
+            "line": 409,
             "role": "code",
             "text": "f'''<!DOCTYPE html>\\n<html lang=\"en\">\\n<head>\\n<meta charset=\"utf-8\">\\n<meta name=\"viewport\" content=\"width=device-width, initial-scale=1\">\\n<title>PDF Acqui..."
           }
@@ -6644,7 +6644,7 @@
     "throwaway_copies": []
   },
   "meta": {
-    "generated_at_commit": "247ee7c4f113258486b2b33ff22aebcb43a9efd6",
+    "generated_at_commit": "308eb9e786d642b2ca2522e0d22e6ecfbf85e055",
     "scan_roots": [
       "engine",
       "scripts",
diff --git a/docs/inventory/entry_points.md b/docs/inventory/entry_points.md
index e038cb2..4a22640 100644
--- a/docs/inventory/entry_points.md
+++ b/docs/inventory/entry_points.md
@@ -1,7 +1,7 @@
 # Entry-point and authority-reader inventory
 
 **GENERATED — DO NOT EDIT.** Regenerate with `python -m engine.tools.inventory --write`.
-Generated at commit `247ee7c4f113258486b2b33ff22aebcb43a9efd6` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
+Generated at commit `308eb9e786d642b2ca2522e0d22e6ecfbf85e055` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
 A drift test at the standard gate fails if this file's JSON twin stops matching the tree.
 
 ## Summary
@@ -173,7 +173,7 @@ Strings carrying `review_specs`, `data/` or `.yaml` outside docstrings, argparse
 | `analysis/paper1/human_import.py` | 307 | literal | `extraction_codebook.yaml` |
 | `analysis/paper1/judge_loader.py` | 338 | literal | `extraction_codebook.yaml` |
 | `analysis/paper1/pi_audit_sampler_v2.py` | 124 | literal | `data/surgical_autonomy/exports/disagreement_pairs_3arm.csv` |
-| `engine/acquisition/pdf_quality_html.py` | 378 | f-string | `f'''<!DOCTYPE html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width, initial-scale=1">\n<title>PDF Acqui...` |
+| `engine/acquisition/pdf_quality_html.py` | 409 | f-string | `f'''<!DOCTYPE html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n<meta name="viewport" content="width=device-width, initial-scale=1">\n<title>PDF Acqui...` |
 | `engine/adjudication/categorizer.py` | 21 | literal | `adjudication_categories.yaml` |
 | `engine/adjudication/screening_adjudicator.py` | 28 | literal | `data/surgical_autonomy/expanded_search` |
 | `engine/adjudication/workflow.py` | 69 | literal | `Create or update adjudication_categories.yaml for this review.
diff --git a/engine/acquisition/pdf_quality_html.py b/engine/acquisition/pdf_quality_html.py
index 9906d81..27c90e7 100644
--- a/engine/acquisition/pdf_quality_html.py
+++ b/engine/acquisition/pdf_quality_html.py
@@ -54,7 +54,8 @@ def _query_section1(conn: sqlite3.Connection) -> list[dict]:
 def _query_section2(conn: sqlite3.Connection) -> list[dict]:
     """Papers with AI quality flags that still need review.
 
-    Excludes already-finalized papers (PDF_EXCLUDED, HUMAN_CONFIRMED).
+    Excludes already-finalized papers (PDF_EXCLUDED, HUMAN_CONFIRMED), and papers
+    whose language or content type is NULL: those are `_query_unclassified`'s.
     """
     rows = conn.execute("""
         SELECT p.id, p.ee_identifier, p.authors, p.year, p.title, p.doi,
@@ -62,6 +63,7 @@ def _query_section2(conn: sqlite3.Connection) -> list[dict]:
         FROM papers p
         WHERE p.pdf_quality_check_status = 'AI_CHECKED'
           AND (p.pdf_ai_language != 'English' OR p.pdf_ai_content_type != 'full_manuscript')
+          AND p.pdf_ai_language IS NOT NULL AND p.pdf_ai_content_type IS NOT NULL
           AND p.status != 'PDF_EXCLUDED'
         ORDER BY p.ee_identifier
     """).fetchall()
@@ -82,13 +84,42 @@ def _query_section3(conn: sqlite3.Connection) -> list[dict]:
     return [dict(r) for r in rows]
 
 
+def _query_unclassified(conn: sqlite3.Connection) -> list[dict]:
+    """Papers with a PDF and no AI classification that no person has confirmed.
+
+    The check failed on them, never ran, or stored no language or no content type.
+    They belong to none of the three sections, so the page names them on their own
+    and Export Final waits for them (INT-j12-10). Each paper once, however many
+    asset rows it has. PDF_EXCLUDED papers are finalized and counted there.
+    """
+    rows = conn.execute("""
+        SELECT p.id, p.ee_identifier, p.authors, p.year, p.title, p.doi,
+               p.status, p.pdf_quality_check_status
+        FROM papers p
+        WHERE (p.pdf_local_path IS NOT NULL
+               OR EXISTS (SELECT 1 FROM full_text_assets ft
+                          WHERE ft.paper_id = p.id AND ft.pdf_path IS NOT NULL))
+          AND p.status != 'PDF_EXCLUDED'
+          AND p.pdf_quality_check_status IS NOT 'HUMAN_CONFIRMED'
+          AND (p.pdf_quality_check_status IS NOT 'AI_CHECKED'
+               OR p.pdf_ai_language IS NULL OR p.pdf_ai_content_type IS NULL)
+        ORDER BY p.ee_identifier, p.id
+    """).fetchall()
+    return [dict(r) for r in rows]
+
+
 def _query_finalized(conn: sqlite3.Connection) -> dict:
-    """Count already-finalized papers (not shown in sections)."""
+    """Count already-finalized papers (not shown in sections).
+
+    A confirmed paper counts whatever its classification, a NULL one included;
+    the ones Section 3 lists are left to it.
+    """
     confirmed = conn.execute(
         """SELECT COUNT(*) FROM papers
            WHERE pdf_quality_check_status = 'HUMAN_CONFIRMED'
              AND status != 'PDF_EXCLUDED'
-             AND (pdf_ai_language != 'English' OR pdf_ai_content_type != 'full_manuscript')"""
+             AND (pdf_ai_language IS NOT 'English'
+                  OR pdf_ai_content_type IS NOT 'full_manuscript')"""
     ).fetchone()[0]
     excluded = conn.execute(
         "SELECT COUNT(*) FROM papers WHERE status = 'PDF_EXCLUDED'"
@@ -486,14 +517,30 @@ def generate_quality_html(
     s1 = _query_section1(conn)
     s2 = _query_section2(conn)
     s3 = _query_section3(conn)
+    unclassified = _query_unclassified(conn)
     finalized = _query_finalized(conn)
     conn.close()
 
-    # Total includes visible sections + finalized (already done, not shown)
-    total_visible = len(s1) + len(s2) + len(s3)
+    # Total includes the unclassified, visible sections + finalized (already done, not shown)
+    total_visible = len(unclassified) + len(s1) + len(s2) + len(s3)
     total_all = total_visible + finalized["confirmed"] + finalized["excluded"]
     generated = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
 
+    # Build the unclassified rows: named, with no disposition offered
+    unclassified_rows = []
+    for p in unclassified:
+        pid = p["id"]
+        unclassified_rows.append(f"""<tr data-section="unclassified" data-pid="{pid}">
+  <td class="ee">{_esc(p['ee_identifier'])}</td>
+  <td>{pid}</td>
+  <td>{_esc(_first_author(p['authors']))}</td>
+  <td>{_esc(str(p['year']) if p['year'] else '—')}</td>
+  <td class="title-cell" title="{_esc(p['title'])}">{_esc(p['title'])}</td>
+  {_links_cell(p['title'], p['doi'])}
+  <td>{_esc(p['status'])}</td>
+  <td class="flag">{_esc(p['pdf_quality_check_status'] or 'not checked')}</td>
+</tr>""")
+
     # Build section 1 rows
     s1_rows = []
     for p in s1:
@@ -584,6 +631,7 @@ def generate_quality_html(
   <div>
     <span class="stat">Ready to proceed: <span class="count-ok" id="countReady">0</span></span>
     <span class="stat">Needs disposition: <span class="count-warn" id="countNeeds">0</span></span>
+    <span class="stat">No AI classification: <span class="count-warn">{len(unclassified)}</span></span>
     <span class="stat">Excluded: <span class="count" id="countExcluded">0</span></span>
     <span class="stat">Will attempt: <span style="font-weight:600" id="countAttempt">0</span></span>
     <span class="stat">Already finalized: <span style="font-weight:600">{finalized['confirmed'] + finalized['excluded']}</span></span>
@@ -591,6 +639,24 @@ def generate_quality_html(
   </div>
 </div>
 
+<!-- ── Unclassified: PDF, no AI classification ─────────────────── -->
+<h2>Papers With a PDF and No AI Classification ({len(unclassified)})</h2>
+<div class="section-desc">
+  The AI check failed on these papers, never ran on them, or stored no language or content type.
+  They cannot be decided on this page, and <strong>Export Final stays off while any is listed
+  here</strong>. Once they are dealt with, generate this page again.
+</div>
+
+<table id="tableUnclassified">
+<thead><tr>
+  <th>EE-ID</th><th>DB ID</th><th>First Author</th><th>Year</th><th>Title</th><th>Links</th>
+  <th>Paper Status</th><th>AI Check</th>
+</tr></thead>
+<tbody>
+{''.join(unclassified_rows)}
+</tbody>
+</table>
+
 <!-- ── Section 1: No PDFs ──────────────────────────────────────── -->
 <h2>Section 1: Papers Without PDFs ({len(s1)})</h2>
 <div class="section-desc">
@@ -654,6 +720,7 @@ const MODE = "{mode}";
 const S3_IDS = {json.dumps([p['id'] for p in s3])};
 const FINALIZED_CONFIRMED = {finalized['confirmed']};
 const FINALIZED_EXCLUDED = {finalized['excluded']};
+const UNCLASSIFIED = {len(unclassified)};
 
 {_SHARED_JS}
 
@@ -670,7 +737,7 @@ function updateCounts() {{
   document.getElementById('countNeeds').textContent = needs;
   document.getElementById('countExcluded').textContent = excluded + FINALIZED_EXCLUDED;
   document.getElementById('countAttempt').textContent = attempt;
-  document.getElementById('finalBtn').disabled = (needs > 0);
+  document.getElementById('finalBtn').disabled = (needs > 0 || UNCLASSIFIED > 0);
 }}
 
 function toggleSection3() {{
@@ -702,6 +769,7 @@ highlightIncomplete();
         "section1": len(s1),
         "section2": len(s2),
         "section3": len(s3),
+        "unclassified": len(unclassified),
         "finalized_confirmed": finalized["confirmed"],
         "finalized_excluded": finalized["excluded"],
         "total": total_all,
@@ -742,6 +810,7 @@ def main():
         print(f"  Section 1 (no PDF):      {stats['section1']}  (needs disposition)")
         print(f"  Section 2 (AI flagged):  {stats['section2']}  (needs disposition)")
         print(f"  Section 3 (passed):      {stats['section3']}")
+        print(f"  No AI classification:    {stats['unclassified']}  (Export Final stays off while above 0)")
         print(f"  Already finalized:       {stats['finalized_confirmed']} confirmed + {stats['finalized_excluded']} excluded")
         print(f"  Total:                   {stats['total']}")
 
````

## INT-i12-17

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md (it has no dated note):

> | INT-i12-17 | Vision and PyMuPDF always emit `<!-- Page N -->` per page, so blank output is never 'empty'. A 1-page marker-only text PASSES the gate and the paper goes PARSED; at 2+ pages it is stored and excluded as SHATTERED instead of raising cascade-empty. The tests fake "  ", which the real functions cannot return. | 1 | P4 | R587 | `12i_review_w1.md` row 23 (L07-C1; pdf_parser.parse_with_vision, parse_with_pymupdf, parse_pdf judge loop; parse_quality.assess; evidence level: reproduced (gate half); code order (cascade half); trigger conditional on blank per-page output); `12i_review_w1/readers/L07.md` |

> | INT-i12-17 | P4 — R587 |

### INT-i12-17: test commit 9abe1b78bcbc11ff715670ac35050ea3fe291c77

````diff
diff --git a/tests/test_parse_failures.py b/tests/test_parse_failures.py
index 73f0b88..65e4c20 100644
--- a/tests/test_parse_failures.py
+++ b/tests/test_parse_failures.py
@@ -10,6 +10,7 @@ run_manifests row).
 from __future__ import annotations
 
 from pathlib import Path
+from types import SimpleNamespace
 from unittest.mock import patch
 
 import pytest
@@ -139,6 +140,34 @@ def test_T1_branch_17_cascade_empty(digital_pdf, db):
     assert _attempt_count(db, pid) >= 1, "Contract 7: the ledger survives total failure"
 
 
+@pytest.mark.parametrize("n_pages", [1, 2])
+def test_T1_branch_17_blank_pages_through_the_real_page_framing(tmp_path, db, n_pages):
+    """INT-i12-17: the fakes above return blank strings, which the real functions
+    cannot: they write a page marker for every page. Here `parse_with_vision` and
+    `parse_with_pymupdf` are the real ones on a blank PDF, the model answers with
+    an empty string, and the OCR tier is the autouse stub."""
+    pdf = FPDF()
+    for _ in range(n_pages):
+        pdf.add_page()
+    blank = tmp_path / "blank.pdf"
+    pdf.output(str(blank))
+    pid = _add_paper(db, f"blank{n_pages}")
+    db.update_status(pid, "ABSTRACT_SCREENED_IN")
+    db.update_status(pid, "PDF_ACQUIRED")
+    answer = SimpleNamespace(message=SimpleNamespace(content=""), done_reason="stop")
+    with patch("engine.parsers.pdf_parser.ollama_chat", return_value=answer) as chat:
+        with pytest.raises(ParseFailed) as exc:
+            parse_pdf(str(blank), pid, "test_parse_fail", db, spec=PARSE_SPEC)
+    assert chat.call_count == n_pages, "the real parse_with_vision asked for every page"
+    assert exc.value.reason_code == PS.REASON_PARSE_CASCADE_EMPTY
+    for table in ("full_text_assets", "parsed_text_refs"):
+        assert db._conn.execute(
+            f"SELECT COUNT(*) FROM {table} WHERE paper_id = ?", (pid,)).fetchone()[0] == 0
+    stored = Path(db.db_path).parent / "parsed_text"
+    assert not list(stored.glob("*")), "no text is stored"
+    assert _attempt_count(db, pid) >= 1, "the attempts are still recorded"
+
+
 # ── T2 / T3: parse_all_pdfs under a run writes the event ──────────────
 
 
diff --git a/tests/test_parse_quality.py b/tests/test_parse_quality.py
index b2102f3..717fe17 100644
--- a/tests/test_parse_quality.py
+++ b/tests/test_parse_quality.py
@@ -401,6 +401,18 @@ def test_whitespace_only_fails_as_empty_not_as_segmentation():
     assert SHATTERED not in v.criteria
 
 
+@pytest.mark.parametrize("n_pages", [1, 2, 3])
+def test_page_markers_alone_are_empty_text(n_pages):
+    """INT-i12-17: PyMuPDF and vision write a marker for every page, blank ones
+    included, so a document with no text came back as one marker and passed, or
+    as several and read as SHATTERED."""
+    framed = "\n\n---\n\n".join(f"<!-- Page {i + 1} -->\n" for i in range(n_pages))
+    v = assess(framed)
+    assert v.passed is False
+    assert v.criteria == (EMPTY_TEXT,)
+    assert EMPTY_TEXT not in assess(framed + GOOD_PROSE).criteria, "text under a marker is text"
+
+
 def test_empty_text_returns_a_verdict_not_an_exception():
     assert isinstance(assess(""), Verdict)
     assert compute_metrics("")["is_empty"] is True
````

### INT-i12-17: fix commit cd659f9b248113b964899c8c3cdaf137fb5095e2

````diff
diff --git a/docs/inventory/entry_points.json b/docs/inventory/entry_points.json
index 3f13b84..f261240 100644
--- a/docs/inventory/entry_points.json
+++ b/docs/inventory/entry_points.json
@@ -5289,7 +5289,7 @@
           {
             "default": "unset",
             "dest": null,
-            "line": 1280,
+            "line": 1284,
             "names": [
               "--verify-hashes"
             ],
@@ -5298,7 +5298,7 @@
           {
             "default": "unset",
             "dest": null,
-            "line": 1282,
+            "line": 1286,
             "names": [
               "--review"
             ],
@@ -5313,7 +5313,7 @@
         "review_database": [
           {
             "data_root_passed": false,
-            "line": 1286,
+            "line": 1290,
             "scope": "main"
           }
         ],
@@ -6644,7 +6644,7 @@
     "throwaway_copies": []
   },
   "meta": {
-    "generated_at_commit": "308eb9e786d642b2ca2522e0d22e6ecfbf85e055",
+    "generated_at_commit": "9abe1b78bcbc11ff715670ac35050ea3fe291c77",
     "scan_roots": [
       "engine",
       "scripts",
diff --git a/docs/inventory/entry_points.md b/docs/inventory/entry_points.md
index 4a22640..981ff04 100644
--- a/docs/inventory/entry_points.md
+++ b/docs/inventory/entry_points.md
@@ -1,7 +1,7 @@
 # Entry-point and authority-reader inventory
 
 **GENERATED — DO NOT EDIT.** Regenerate with `python -m engine.tools.inventory --write`.
-Generated at commit `308eb9e786d642b2ca2522e0d22e6ecfbf85e055` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
+Generated at commit `9abe1b78bcbc11ff715670ac35050ea3fe291c77` by `engine/tools/inventory.py`, AST only — no scanned module is imported and no database is opened.
 A drift test at the standard gate fails if this file's JSON twin stops matching the tree.
 
 ## Summary
@@ -119,7 +119,7 @@ Two figures deliberately have no baseline row. **entry points** (79) counts anyt
 | `engine/migrations/012_codebook_provenance.py` | — | — | — | — |
 | `engine/migrations/013_drop_schema_hash_not_null.py` | — | — | — | — |
 | `engine/migrations/__main__.py` | `db_path`; `--apply-pending`; `--include-data` | — | — | — |
-| `engine/parsers/pdf_parser.py` | `--verify-hashes`; `--review` required | — | 1286 | — |
+| `engine/parsers/pdf_parser.py` | `--verify-hashes`; `--review` required | — | 1290 | — |
 | `engine/tools/db_fingerprint.py` | `database`; `--out`; `--compare` | — | — | — |
 | `engine/tools/inventory.py` | `--write`; `--check` | — | — | — |
 | `engine/utils/ollama_preflight.py` | `--review` required; `--spec`=None; `--models` required; `--timeout`=30 | load_spec_for | — | — |
diff --git a/engine/parsers/parse_quality.py b/engine/parsers/parse_quality.py
index ad7c715..97234e4 100644
--- a/engine/parsers/parse_quality.py
+++ b/engine/parsers/parse_quality.py
@@ -223,6 +223,12 @@ def compute_metrics(text: str) -> dict[str, Any]:
     output against `sweep.jsonl` to the digit.
     """
     raw = text
+    # `parse_with_pymupdf` and `parse_with_vision` write a `<!-- Page N -->` line
+    # for every page, blank ones included, and `---` between pages. That framing
+    # is the engine's, not the paper's: what is left without it decides
+    # `is_empty`, and nothing else (INT-i12-17).
+    unframed = re.sub(r"^[ \t]*(?:<!-- Page \d+ -->|---)[ \t]*$", "", raw,
+                      flags=re.MULTILINE)
     lines = raw.splitlines()
     nonblank = [ln for ln in lines if ln.strip()]
     units = sentences(raw)
@@ -296,7 +302,7 @@ def compute_metrics(text: str) -> dict[str, Any]:
         "long_token_share_pct": (
             round(100.0 * glued_tokens / alpha_tokens, 3) if alpha_tokens else 0.0
         ),
-        "is_empty": not raw.strip(),
+        "is_empty": not unframed.strip(),
     }
 
 
diff --git a/engine/parsers/pdf_parser.py b/engine/parsers/pdf_parser.py
index 73ea206..1714101 100644
--- a/engine/parsers/pdf_parser.py
+++ b/engine/parsers/pdf_parser.py
@@ -852,6 +852,10 @@ def parse_pdf(
             exposure, audit_json = _audit_for_attempt(pdf_path, markdown, paper_id)
             verdict = assess(markdown, thresholds,
                              font_exposure_per_kchar=exposure)
+            # Page markers with nothing under them are not blank to `strip()`, but
+            # the gate reads them as empty, and an empty text is never selected.
+            if EMPTY_TEXT in verdict.criteria:
+                unusable.add(parser_used)
             judged += 1
             attempts.append(ParseAttempt(
                 attempt_index=len(attempts) + 1,
````

## The form of the answer

You may read the repository at the branch's tip (it is the tree checked out). Change nothing in it. For each of the three rows,
by name, in the order above, a heading that is the row's id, then exactly four lines, each beginning with its label:

- `Fix:` yes, no or partly: does the fix address the problem the row states; with the line that shows it.
- `Test:` yes, no or partly: does the test check it, and would it have failed before the fix; with the line.
- `Else:` what else changed in those commits, or nothing.
- `Reservations:` none, or each one stated.

Write each label plainly at the start of its line (no bullet, no bold), with the answer word straight after it.

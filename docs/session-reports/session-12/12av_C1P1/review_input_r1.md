# Review input: two rows

You work in /home/ankitsarin/scratch/12av-c1p1-r1/review_tree/ only. It is a copy of the code with both rows' changes in it.
Read and search nothing outside it but this file, and change nothing in it.

## INT-j12-9

The row's text (it has no dated note):

> | INT-j12-9 | A human PROCEED is erased by the next quality-check run | 1 | P4 | R599 | `12j_review_w2.md` row 12 (L10-C3; `engine/acquisition/pdf_quality_check.py` — `_get_papers_to_check`, `run_quality_check`; `pdf_quality_import.import_dispositions`; evidence level: reproduced; re-derived by lead: Y code+rerun); `12j_review_w2/readers/L10.md` |

> | INT-j12-9 | P4 — R599 |

### INT-j12-9: the diff of its test commit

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

### INT-j12-9: the diff of its fix commit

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

## INT-i12-17

The row's text (it has no dated note):

> | INT-i12-17 | Vision and PyMuPDF always emit `<!-- Page N -->` per page, so blank output is never 'empty'. A 1-page marker-only text PASSES the gate and the paper goes PARSED; at 2+ pages it is stored and excluded as SHATTERED instead of raising cascade-empty. The tests fake "  ", which the real functions cannot return. | 1 | P4 | R587 | `12i_review_w1.md` row 23 (L07-C1; pdf_parser.parse_with_vision, parse_with_pymupdf, parse_pdf judge loop; parse_quality.assess; evidence level: reproduced (gate half); code order (cascade half); trigger conditional on blank per-page output); `12i_review_w1/readers/L07.md` |

> | INT-i12-17 | P4 — R587 |

### INT-i12-17: the diff of its test commit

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

### INT-i12-17: the diff of its fix commit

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

For each row, by its id, give five lines, each beginning with its label.
Fix: yes, no or partly. Does the fix address the problem the row states? Give the line that shows it.
Test: yes, no or partly. Does the test check that problem, and would it have failed before the fix? Give the line.
Else: what else changed in those commits, or nothing.
Doubts: none, or each doubt numbered. A doubt is a reason to think this fix does not address the row's problem, is wrong, or breaks something that worked before it; or a reason to think this test would not have failed before the fix or does not check the problem. Put nothing else on this line.
Observations: none, or each numbered. Everything else you noticed: older behaviour the commits did not change, code they did not touch, cases the tests do not cover, things a later change should look at.

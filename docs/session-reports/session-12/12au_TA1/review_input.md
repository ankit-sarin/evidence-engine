# Review input: branch fast/12au-ta1, four rows

## HK-12C

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md:

> | HK-12C | The 12c notes | 3 | P7 | the 12e closure's "Next" |

The line of "The 12c notes" the row points to, from the same file:

> - `analysis/eval/run_local_ab.py` and `analysis/eval/smoke_regression01.py` cannot be imported: both import `MODEL` from `engine.agents.extractor`, removed at `1cd80a4` (MANIFEST-01). Pre-existing; touched by C41 only for `cfg=`.

The PI ruled the two scripts retired (R901(c)).

### HK-12C: test commit 0efca995bb9346d81233fbaa736fd82bb332d380

````diff
diff --git a/tests/test_analysis_imports_resolve.py b/tests/test_analysis_imports_resolve.py
new file mode 100644
index 0000000..ef4536d
--- /dev/null
+++ b/tests/test_analysis_imports_resolve.py
@@ -0,0 +1,78 @@
+"""Every name a file under analysis/ imports from this repository is defined
+where the import says it is.
+
+HK-12C: two evaluation scripts imported `MODEL` from `engine.agents.extractor`
+after that constant was removed, so neither could be imported, and no test saw
+it: `test_api_parity.py` looks at `scripts/*.py` only. This one reads syntax
+trees and imports nothing, so it runs no script and needs no provider library.
+"""
+
+import ast
+from pathlib import Path
+
+REPO = Path(__file__).resolve().parent.parent
+ROOTS = ("engine", "analysis", "scripts")
+
+
+def _module_file(module: str) -> Path | None:
+    base = REPO.joinpath(*module.split("."))
+    for candidate in (base.with_suffix(".py"), base / "__init__.py"):
+        if candidate.is_file():
+            return candidate
+    return None
+
+
+def _is_module(module: str) -> bool:
+    return _module_file(module) is not None or REPO.joinpath(*module.split(".")).is_dir()
+
+
+def _module_level_names(path: Path) -> set[str]:
+    """The names bound at module level, inside `if`, `try` and `with` too."""
+    names: set[str] = set()
+
+    def visit(node):
+        for child in ast.iter_child_nodes(node):
+            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
+                names.add(child.name)
+                continue
+            if isinstance(child, (ast.Lambda, ast.ListComp, ast.SetComp, ast.DictComp,
+                                  ast.GeneratorExp)):
+                continue
+            if isinstance(child, (ast.Import, ast.ImportFrom)):
+                names.update(a.asname or a.name.split(".")[0] for a in child.names)
+            elif isinstance(child, ast.Name) and isinstance(child.ctx, ast.Store):
+                names.add(child.id)
+            visit(child)
+
+    visit(ast.parse(path.read_text(encoding="utf-8"), filename=str(path)))
+    return names
+
+
+def _unresolved(path: Path) -> list[str]:
+    package = path.relative_to(REPO).with_suffix("").parts[:-1]
+    out = []
+    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"), filename=str(path))):
+        if isinstance(node, ast.Import):
+            out += [f"line {node.lineno}: no module {a.name}" for a in node.names
+                    if a.name.split(".")[0] in ROOTS and not _is_module(a.name)]
+        elif isinstance(node, ast.ImportFrom):
+            parts = package[:len(package) - node.level + 1] if node.level else ()
+            module = ".".join([*parts, *([node.module] if node.module else [])])
+            if module.split(".")[0] not in ROOTS:
+                continue
+            if not _is_module(module):
+                out.append(f"line {node.lineno}: no module {module}")
+                continue
+            source = _module_file(module)
+            defined = _module_level_names(source) if source else set()
+            out += [f"line {node.lineno}: {module} defines no {a.name}" for a in node.names
+                    if a.name != "*" and a.name not in defined
+                    and not _is_module(f"{module}.{a.name}")]
+    return out
+
+
+def test_every_name_analysis_imports_from_the_repository_is_defined():
+    files = sorted((REPO / "analysis").rglob("*.py"))
+    assert files, "no .py file under analysis/: the test is looking in the wrong place"
+    broken = {str(f.relative_to(REPO)): u for f in files if (u := _unresolved(f))}
+    assert broken == {}, broken
````

### HK-12C: fix commit b45763658e2915f22035db0361b0ebcea61aa025

````diff
diff --git a/analysis/eval/run_local_ab.py b/analysis/eval/run_local_ab.py
deleted file mode 100644
index 247c8d0..0000000
--- a/analysis/eval/run_local_ab.py
+++ /dev/null
@@ -1,189 +0,0 @@
-"""SCHEMA-EVAL-01 local arm runner: unconstrained (A) vs constrained (B).
-
-Both conditions use the byte-identical production prompt from
-`build_extraction_prompt` and the identical two-pass flow. The only difference
-is whether Pass 2 passes `format=<schema>` to Ollama.
-
-Writes to the eval store only — never to review.db's extraction tables. The
-production `extract_paper()` is deliberately NOT used, because it stores.
-
-Holds the OPS-GUARD-01 experiment lock for the whole run, so the health cron
-and any foreign restart stand down.
-
-Usage:
-    PYTHONPATH=. python -m analysis.eval.run_local_ab --review surgical_autonomy
-"""
-
-from __future__ import annotations
-
-import argparse
-import json
-import logging
-import sys
-import time
-from pathlib import Path
-
-from analysis.eval.schema_eval import (
-    CONDITION_A,
-    CONDITION_B,
-    CallResult,
-    select_sample,
-    write_results,
-)
-from engine.agents.extractor import (
-    MODEL,
-    build_extraction_prompt,
-    extract_pass1_reasoning,
-)
-from engine.agents.models import ExtractionOutput
-from engine.core.completeness import check_completeness, expected_field_names
-from engine.core.effective_config import stage_config
-from engine.core.review_paths import load_spec_for
-from engine.utils.ollama_client import ollama_chat
-from engine.utils.ollama_lock import hold_experiment_lock
-
-logger = logging.getLogger(__name__)
-
-
-def _pass2_messages(prompt: str, reasoning_trace: str) -> list[dict]:
-    """Byte-identical to extract_pass2_structured's message list."""
-    return [
-        {
-            "role": "system",
-            "content": (
-                "You are a systematic review data extractor. "
-                "Use your prior reasoning to produce accurate structured output. "
-                "Respond ONLY with the requested JSON."
-            ),
-        },
-        {"role": "user", "content": prompt},
-        {
-            "role": "user",
-            "content": (
-                f"Here is your prior analysis of this paper:\n\n"
-                f"{reasoning_trace}\n\n"
-                f"Now output the structured extraction as JSON matching the schema. "
-                f"Include all fields from the extraction schema."
-            ),
-        },
-    ]
-
-
-def _parse_unconstrained(raw: str) -> tuple[list[dict], str]:
-    """Parse an unconstrained response with the same salvage ladder the cloud
-    path uses, so condition A is not penalised for shape alone.
-
-    Returns (spans, parse_path) where parse_path names which branch succeeded —
-    the shape-tax measurement.
-    """
-    import re
-
-    text = (raw or "").strip()
-    if text.startswith("```"):
-        text = re.sub(r"^```(?:json)?\s*", "", text)
-        text = re.sub(r"\s*```\s*$", "", text)
-    try:
-        payload = json.loads(text)
-    except json.JSONDecodeError:
-        return [], "unparseable"
-
-    if isinstance(payload, list):
-        return [s for s in payload if isinstance(s, dict) and "field_name" in s], "bare_list"
-    if not isinstance(payload, dict):
-        return [], "unrecognized"
-    for key in ("fields", "extractions", "extracted_fields", "data", "results"):
-        if isinstance(payload.get(key), list):
-            return payload[key], f"wrapped:{key}"
-    if "field_name" in payload:
-        return [payload], "single_span_dict"
-    if payload and all(isinstance(v, dict) for v in payload.values()):
-        return [{"field_name": k, **v} for k, v in payload.items()], "flat_field_dict"
-    if payload and all(isinstance(v, str) for v in payload.values()):
-        # {"study_type": "Original Research", ...} — values only, no evidence.
-        return ([{"field_name": k, "value": v, "source_snippet": "",
-                  "confidence": 0.0, "tier": 1} for k, v in payload.items()],
-                "flat_value_dict")
-    return [], "unrecognized"
-
-
-def run_paper(paper_id: int, stratum: str, paper_text: str, spec, expected,
-              condition: str) -> CallResult:
-    prompt = build_extraction_prompt(paper_text, spec)
-    t0 = time.time()
-    try:
-        trace = extract_pass1_reasoning(prompt, cfg=stage_config("extract_pass1", spec))
-        kwargs = {"options": {"temperature": 0}, "think": False}
-        if condition == CONDITION_B:
-            kwargs["format"] = ExtractionOutput.model_json_schema()
-
-        resp = ollama_chat(model=MODEL, messages=_pass2_messages(prompt, trace), **kwargs)
-        raw = resp.message.content or ""
-
-        if condition == CONDITION_B:
-            try:
-                spans = [s.model_dump() for s in
-                         ExtractionOutput.model_validate_json(raw).fields]
-                parse_path = "schema_valid"
-            except Exception:
-                spans, parse_path = _parse_unconstrained(raw)
-                parse_path = f"schema_invalid:{parse_path}"
-        else:
-            spans, parse_path = _parse_unconstrained(raw)
-
-        chk = check_completeness(spans, expected)
-        return CallResult(
-            arm=MODEL, condition=condition, paper_id=paper_id, stratum=stratum,
-            ok=True, n_spans=len(spans), fields_expected=len(expected),
-            missing=list(chk.missing), complete=chk.complete,
-            latency_s=round(time.time() - t0, 2),
-            finish_reason=getattr(resp, "done_reason", None),
-            think_chars=len(trace or ""), parse_path=parse_path,
-            spans=spans, raw_content=raw,
-        )
-    except Exception as exc:
-        logger.exception("Paper %d (%s) failed", paper_id, condition)
-        return CallResult(
-            arm=MODEL, condition=condition, paper_id=paper_id, stratum=stratum,
-            ok=False, n_spans=0, fields_expected=len(expected),
-            latency_s=round(time.time() - t0, 2), error=str(exc)[:400],
-        )
-
-
-def main(argv: list[str] | None = None) -> int:
-    p = argparse.ArgumentParser(description="Local A/B: unconstrained vs constrained")
-    p.add_argument("--review", required=True)
-    p.add_argument("--data-root", default="data")
-    p.add_argument("--spec", default=None, help="Override the Review Spec path. Defaults to review_specs/<review>.yaml; an override must carry the same review_id.")
-    p.add_argument("--n-papers", type=int, default=10)
-    args = p.parse_args(argv)
-
-    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
-    review_dir = Path(args.data_root) / args.review
-    spec = load_spec_for(args.review, args.spec)
-    expected = expected_field_names(spec, review_dir / "extraction_codebook.yaml")
-
-    local_sample, _ = select_sample(review_dir, n_local=args.n_papers)
-    logger.info("Sample: %s", [(s.paper_id, s.stratum, s.chars) for s in local_sample])
-    logger.info("Expected fields: %d", len(expected))
-
-    results: list[CallResult] = []
-    with hold_experiment_lock():
-        logger.info("Experiment lock acquired — health cron will stand down")
-        for i, sp in enumerate(local_sample, 1):
-            files = sorted((review_dir / "parsed_text").glob(f"{sp.paper_id}_v*.md"),
-                           key=lambda f: int(f.stem.rsplit("_v", 1)[1]))
-            text = files[-1].read_text()
-            for condition in (CONDITION_A, CONDITION_B):
-                logger.info("[%d/%d] paper %d (%s) — %s",
-                            i, len(local_sample), sp.paper_id, sp.stratum, condition)
-                r = run_paper(sp.paper_id, sp.stratum, text, spec, expected, condition)
-                logger.info("    spans=%d complete=%s parse=%s %.1fs",
-                            r.n_spans, r.complete, r.parse_path, r.latency_s)
-                results.append(r)
-
-    write_results(review_dir, results, "local_ab")
-    return 0
-
-
-if __name__ == "__main__":
-    sys.exit(main())
diff --git a/analysis/eval/smoke_regression01.py b/analysis/eval/smoke_regression01.py
deleted file mode 100644
index 9174dab..0000000
--- a/analysis/eval/smoke_regression01.py
+++ /dev/null
@@ -1,102 +0,0 @@
-"""REGRESSION-01 smoke: 3 papers through the fixed production path.
-
-Compares post-fix snippets against Run 6 (pre-regression, Ollama 0.17.7) and
-against SCHEMA-EVAL-01's condition B (post-regression, same code path, Ollama
-0.21.0, before the fix) on the same papers.
-
-The check is direction plus character: snippets should be verbatim quotes from
-the paper again rather than authored prose. Exact recovery of Run 6's rate is not
-expected at n=3.
-
-Writes to the eval store only. Holds the experiment lock. Never touches
-review.db's extraction tables.
-"""
-
-from __future__ import annotations
-
-import argparse
-import json
-import logging
-import sys
-import time
-from datetime import datetime, timezone
-from pathlib import Path
-
-from analysis.eval.schema_eval import CallResult, store_path, write_results
-from analysis.provenance import classifier as C
-from engine.agents.extractor import (
-    MODEL,
-    _LAST_PASS1_TELEMETRY,
-    build_extraction_prompt,
-    extract_pass1_reasoning,
-    extract_pass2_structured,
-)
-from engine.core.completeness import check_completeness, expected_field_names
-from engine.core.effective_config import stage_config
-from engine.core.review_paths import load_spec_for
-from engine.utils.ollama_lock import hold_experiment_lock
-
-logger = logging.getLogger(__name__)
-
-SMOKE_PAPERS = (39, 466, 629)  # from the SCHEMA-EVAL-01 sample: long, collapse, ordinary
-
-
-def main(argv: list[str] | None = None) -> int:
-    p = argparse.ArgumentParser(description="REGRESSION-01 post-fix smoke")
-    p.add_argument("--review", required=True)
-    p.add_argument("--data-root", default="data")
-    p.add_argument("--spec", default=None, help="Override the Review Spec path. Defaults to review_specs/<review>.yaml; an override must carry the same review_id.")
-    args = p.parse_args(argv)
-
-    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
-    review_dir = Path(args.data_root) / args.review
-    spec = load_spec_for(args.review, args.spec)
-    expected = expected_field_names(spec, review_dir / "extraction_codebook.yaml")
-    models = spec.extraction_models
-    logger.info("think policy: pass1=%s pass2=%s", models.pass1_think, models.pass2_think)
-
-    results: list[CallResult] = []
-    with hold_experiment_lock():
-        for pid in SMOKE_PAPERS:
-            files = sorted((review_dir / "parsed_text").glob(f"{pid}_v*.md"),
-                           key=lambda f: int(f.stem.rsplit("_v", 1)[1]))
-            text = files[-1].read_text()
-            prompt = build_extraction_prompt(text, spec)
-            t0 = time.time()
-            try:
-                trace = extract_pass1_reasoning(prompt, cfg=stage_config("extract_pass1", spec))
-                res = extract_pass2_structured(prompt, trace, spec, pid)
-                spans = [s.model_dump() for s in res.fields]
-                chk = check_completeness(spans, expected)
-                paper = C.PaperIndex.build(pid, text)
-                classes = [C.classify_span(s.get("source_snippet"), s.get("value"), paper)
-                           .taxonomy_class for s in spans]
-                anchored = sum(1 for c in classes if c == C.ANCHORED)
-                logger.info(
-                    "p%d: spans=%d complete=%s ANCHORED=%d/%d branch=%s think_chars=%s %.1fs",
-                    pid, len(spans), chk.complete, anchored, len(spans),
-                    _LAST_PASS1_TELEMETRY.get("parse_branch"),
-                    _LAST_PASS1_TELEMETRY.get("thinking_chars"), time.time() - t0,
-                )
-                results.append(CallResult(
-                    arm=MODEL, condition="POSTFIX", paper_id=pid, stratum="smoke",
-                    ok=True, n_spans=len(spans), fields_expected=len(expected),
-                    missing=list(chk.missing), complete=chk.complete,
-                    latency_s=round(time.time() - t0, 2),
-                    think_chars=_LAST_PASS1_TELEMETRY.get("thinking_chars"),
-                    parse_path=_LAST_PASS1_TELEMETRY.get("parse_branch"),
-                    spans=spans,
-                ))
-            except Exception as exc:
-                logger.exception("p%d failed", pid)
-                results.append(CallResult(
-                    arm=MODEL, condition="POSTFIX", paper_id=pid, stratum="smoke",
-                    ok=False, n_spans=0, fields_expected=len(expected),
-                    latency_s=round(time.time() - t0, 2), error=str(exc)[:400]))
-
-    write_results(review_dir, results, "regression01_smoke")
-    return 0
-
-
-if __name__ == "__main__":
-    sys.exit(main())
diff --git a/tests/test_review_paths.py b/tests/test_review_paths.py
index 2d155ed..819778e 100644
--- a/tests/test_review_paths.py
+++ b/tests/test_review_paths.py
@@ -165,7 +165,8 @@ def test_run_pipeline_takes_the_review_first_and_the_spec_as_override():
 # read-out, 25 after the retirements noted inline (measured 2026-09-24 by
 # len(SPEC_BEARING_ENTRY_POINTS) and by collection, R135); 16 after the 2026-10-13
 # retirement (22 before it, measured the same way); 15 after the 2026-11-23
-# retirement (16 before it, measured the same way). Pinned as a list so
+# retirement (16 before it, measured the same way); 13 after the 2026-12-22
+# retirement (15 before it, measured the same way). Pinned as a list so
 # a new one cannot join them quietly on a hand-built path.
 SPEC_BEARING_ENTRY_POINTS = [
     # The ELICIT-DESIGN-01 smoke retired 2026-09-25 (I18, 9b-2e/f): no run manifest.
@@ -174,10 +175,11 @@ SPEC_BEARING_ENTRY_POINTS = [
     # analysis/eval/run_cloud_strict.py retired 2026-09-22 under R72 (R31): an
     # ungated off-box path, edited after its last run. Its three parametrized
     # cases retire with it (R47).
-    "analysis/eval/run_local_ab.py",
+    # analysis/eval/run_local_ab.py and smoke_regression01.py retired 2026-12-22 under
+    # R901(c) (HK-12C, R31): neither could be imported since `MODEL` left
+    # engine/agents/extractor.py. Their six parametrized cases retire with them (R47).
     "analysis/eval/run_local_abc.py",
     "analysis/eval/run_qualgap01.py",
-    "analysis/eval/smoke_regression01.py",
     "analysis/paper1/export_disagreement_pairs.py",
     "engine/acquisition/check_oa.py",
     "engine/acquisition/manual_list.py",
````

## INT-m12-5

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md:

> | INT-m12-5 | docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. | 3 | P7 | R627(a) | `12m_U12_RET.md` §6, RET-F2 (READ; `docs/architecture/modules.md`, nine rows marked retired by hand at `954796e`). R627(a): "RET-F2 (12m_U12_RET.md): docs/architecture/modules.md is hand-written and nothing checks it against the tree, so its script tables go stale at each retirement unless the retiring commit edits them. New row INT-m12-5, Class 3, P7." |

> | INT-m12-5 | P7 — R627(a) |

### INT-m12-5: test commit 8c011a9c331102282ca6ce6e880b18f57ac81753

````diff
diff --git a/tests/test_architecture_modules_doc.py b/tests/test_architecture_modules_doc.py
new file mode 100644
index 0000000..b59b01e
--- /dev/null
+++ b/tests/test_architecture_modules_doc.py
@@ -0,0 +1,58 @@
+"""docs/architecture/modules.md against the tree (INT-m12-5).
+
+The document is written by hand, so a script added or retired without an edit
+there leaves it wrong. Two things are checked: every file under scripts/ has an
+entry, and every entry not marked retired names a file that exists. An entry is
+a table row whose first cell names a file, or a `###` heading that does. Its
+name is read relative to the directory its `##` section is titled with.
+
+That engine/, analysis/ and tests/ are covered only in part is not checked: the
+document says so itself.
+"""
+
+import re
+from pathlib import Path
+
+REPO = Path(__file__).resolve().parent.parent
+DOC = REPO / "docs" / "architecture" / "modules.md"
+
+SECTION = re.compile(r"^## (\S+/) ")
+FILE_NAME = re.compile(r"`([\w./-]+\.(?:py|sh))`")
+RETIRED = re.compile(r"\*\*retired\b|— retired with", re.IGNORECASE)
+
+
+def _entries() -> list[tuple[int, str, bool]]:
+    """(line number, path from the repository root, marked retired)."""
+    out, section = [], None
+    for number, line in enumerate(DOC.read_text(encoding="utf-8").splitlines(), 1):
+        if line.startswith("## "):
+            match = SECTION.match(line)
+            section = match.group(1) if match else None
+            continue
+        if line.startswith("| "):
+            name = FILE_NAME.search(line.split("|")[1])
+        elif line.startswith("### "):
+            name = FILE_NAME.search(line)
+        else:
+            continue
+        if name:
+            assert section, f"line {number}: an entry outside a directory's section"
+            out.append((number, section + name.group(1), bool(RETIRED.search(line))))
+    return out
+
+
+def test_every_script_has_an_entry():
+    scripts = {str(p.relative_to(REPO)) for p in (REPO / "scripts").rglob("*")
+               if p.is_file() and "__pycache__" not in p.parts}
+    assert scripts, "no file under scripts/: the test is looking in the wrong place"
+    listed = {path for _, path, retired in _entries() if not retired}
+    missing = sorted(scripts - listed)
+    assert missing == [], missing
+
+
+def test_every_entry_not_marked_retired_names_a_file_that_exists():
+    entries = _entries()
+    assert entries, "no entry read: the document's form has changed"
+    gone = [(number, path) for number, path, retired in entries
+            if not retired and not (REPO / path).is_file()]
+    assert gone == [], gone
````

### INT-m12-5: fix commit bad87fde53e2823e474c9a18065cc9e0f753c93c

````diff
diff --git a/docs/architecture/modules.md b/docs/architecture/modules.md
index 6bc5dc7..ea603f7 100644
--- a/docs/architecture/modules.md
+++ b/docs/architecture/modules.md
@@ -3,7 +3,7 @@
 > **Corrected 2026-09-22 (READERS-01 Phase 2a/2b).** The entries below were written against the pre-event-store engine. Where a reader now goes through `engine/core/effective.py`, the text says so and names the ruling.
 
 
-Complete inventory of every Python file under `engine/`, `scripts/`, `analysis/`, and `tests/` with purpose, key functions/classes, and dependencies.
+This document is a hand-written description of modules under `engine/`, `scripts/`, `analysis/` and `tests/`: what each is for and, where given, its key functions, classes and arguments. It holds an entry for every file under `scripts/`; for the other three directories it is partial, and a file without an entry there is not described here. An entry marked retired is kept as a record of a file that is gone. `tests/test_architecture_modules_doc.py` checks the `scripts/` entries, and that every entry not marked retired names a file that exists. The generated record is `docs/inventory/` (entry points and authority readers, written by `python -m engine.tools.inventory --write`).
 
 ---
 
@@ -470,16 +470,32 @@ Adds model_digest + auditor_model_digest columns to extractions table. Idempoten
 | `q8_validation.py` | **Retired 2026-10-13** (R625(a)(6), 12m-U12-RET) — recoverable at `9cf9318` |
 | `q8_validation_fast.py` | **Retired 2026-10-13** (R625(a)(6), 12m-U12-RET) — recoverable at `9cf9318` |
 
+### One-off Reports (Paper 1 judge, Pass 2 smoke runs)
+
+| Script | Purpose |
+|--------|---------|
+| `_pass2_delta.py` | Before/after verdict table for the two Pass 2 smoke runs of 2026-04-21, as markdown |
+| `_pass2_eyeball.py` | The 28 UNSUPPORTED verdicts of the first Pass 2 smoke run beside each arm's value, as markdown |
+
 ### Legacy (scripts/pdf_acquisition/)
 
 5 scripts (step1–step4) for single-strategy PDF acquisition. Superseded by `engine/acquisition/` cascade.
 
+| Script | Purpose |
+|--------|---------|
+| `pdf_acquisition/step1_export_citations.py` | Export DOI, PMID and title of every paper to CSV |
+| `pdf_acquisition/step2_unpaywall_check.py` | Rank papers by priority and look up open-access PDFs on Unpaywall |
+| `pdf_acquisition/step3_download_oa_pdfs.py` | Download the open-access PDFs found for priority 1 and 2 papers |
+| `pdf_acquisition/step3b_retry_failed.py` | Retry failed downloads: PubMed Central, IEEE stamp page, DOI redirect |
+| `pdf_acquisition/step4_manual_download_list.py` | List the papers still without a PDF, as HTML and CSV |
+
 ### Shell Scripts
 
 | Script | Purpose |
 |--------|---------|
 | `run_expanded_screen_and_verify.sh` | **Retired 2026-10-13** (R625(a)(6), 12m-U12-RET) — recoverable at `9cf9318` |
 | `watch_run4.sh` | Poll DB every 5 min for extraction progress |
+| `nightly_tests.sh` | The nightly run of the standard test gate (cron, 09:00 UTC); writes its log and durations under `logs/` |
 
 ---
 
@@ -492,7 +508,7 @@ Adds model_digest + auditor_model_digest columns to extractions table. Idempoten
 | `test_adjudication.py` | Abstract screening adjudication export/import |
 | `test_adjudication_pairs.py` | Concordance AMBIGUOUS pair export |
 | `test_api_parity.py` | Cloud extractor API compatibility |
-| `test_audit_adjudication.py` | Audit review export; the import path's refusal, and the dropped table's absence (R32) |
+| `test_audit_adjudication.py` | **Retired 2026-09-25** (R162, R47) — recoverable at `9d5fccf` |
 | `test_auditor.py` | Grep verify, semantic verify, audit_span, LOW_YIELD |
 | `test_background.py` | tmux background launcher |
 | `test_cloud_extraction.py` | Cloud extractor base, store_result, parse_response |
@@ -519,7 +535,7 @@ Adds model_digest + auditor_model_digest columns to extractions table. Idempoten
 | `test_prisma_reconciliation.py` | PRISMA count reconciliation |
 | `test_progress.py` | Progress reporter formatting |
 | `test_pubmed.py` | PubMed search + query building |
-| `test_retry_failed.py` | Download retry strategies |
+| `test_retry_failed.py` | **Retired 2026-09-25** (R113, 9b cut-over) — recoverable at `4756bd2` |
 | `test_review_spec.py` | ReviewSpec loading, validation, hashing |
 | `test_screener.py` | Abstract screening dual-pass + verification |
 | *(`test_trace_exporter.py` — retired with its module, R46/R47)* | — |
````

## INT-p12-1

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md:

> | INT-p12-1 | six test directories per run each hold a full copy of the live review.db, about 806 MB of the 1.37 GB per run, made by shutil.copy2(LIVE_DB, …) in test_codebook_staleness.py. INFERRED: test_codebook_provenance.py does the same. | 3 | P7 | R648(c) | 12p-OPEN report (resumed), section (7) item 1; `~/scratch/12p-open/` host_after and the temp-root read; `tests/test_codebook_staleness.py:95` |

### INT-p12-1: test commit ebd9b2415fedc9fe4b6a2727874fc7e3ac5459d7

````diff
diff --git a/tests/test_live_copies_per_run.py b/tests/test_live_copies_per_run.py
new file mode 100644
index 0000000..2e42e4c
--- /dev/null
+++ b/tests/test_live_copies_per_run.py
@@ -0,0 +1,52 @@
+"""How often two test files copy the live database (INT-p12-1).
+
+`test_codebook_staleness.py` and `test_codebook_provenance.py` run migrations on
+a copy of the live review.db. Made in a fixture of the default scope, the copy
+was made again for every test: six of about 134 MB each per run. Read from the
+two files' syntax trees; nothing is copied or opened here.
+"""
+
+import ast
+from pathlib import Path
+
+import pytest
+
+TESTS = Path(__file__).resolve().parent
+FILES = ("test_codebook_staleness.py", "test_codebook_provenance.py")
+COPIERS = {"copy", "copy2", "copyfile", "copyfileobj", "backup", "auto_backup"}
+
+
+def _fixture_scope(func: ast.FunctionDef) -> str | None:
+    """The scope of a pytest fixture, or None if the function is not one."""
+    for decorator in func.decorator_list:
+        call = decorator if isinstance(decorator, ast.Call) else None
+        if ast.unparse(call.func if call else decorator) not in ("pytest.fixture", "fixture"):
+            continue
+        for keyword in call.keywords if call else ():
+            if keyword.arg == "scope":
+                return ast.literal_eval(keyword.value)
+        return "function"
+    return None
+
+
+def _live_copies(path: Path) -> list[tuple[str, str | None]]:
+    """(function, fixture scope) of each call that copies LIVE_DB whole."""
+    out = []
+    for func in ast.parse(path.read_text(encoding="utf-8")).body:
+        if not isinstance(func, ast.FunctionDef):
+            continue
+        for node in ast.walk(func):
+            if (isinstance(node, ast.Call)
+                    and ast.unparse(node.func).split(".")[-1] in COPIERS
+                    and any(isinstance(n, ast.Name) and n.id == "LIVE_DB"
+                            for a in node.args for n in ast.walk(a))):
+                out.append((func.name, _fixture_scope(func)))
+    return out
+
+
+@pytest.mark.parametrize("name", FILES)
+def test_the_live_database_is_copied_at_most_once_per_run(name):
+    copies = _live_copies(TESTS / name)
+    per_test = [c for c in copies if c[1] not in ("module", "package", "session")]
+    assert per_test == [], f"{name}: copied again for each test by {per_test}"
+    assert len(copies) <= 1, f"{name}: {copies}"
````

### INT-p12-1: fix commit 6f876026b47c037a405bdb126148dfbbaa7f367e

````diff
diff --git a/tests/test_codebook_provenance.py b/tests/test_codebook_provenance.py
index 8ba33b7..2f8bb48 100644
--- a/tests/test_codebook_provenance.py
+++ b/tests/test_codebook_provenance.py
@@ -21,12 +21,15 @@ REPO_ROOT = Path(__file__).resolve().parent.parent
 LIVE_DB = REPO_ROOT / "data" / "surgical_autonomy" / "review.db"
 
 
-@pytest.fixture
-def db_copy(tmp_path):
-    """A copy. The live database is never opened by this suite."""
+@pytest.fixture(scope="module")
+def db_copy(tmp_path_factory):
+    """A copy. The live database is never opened by this suite.
+
+    One for this file's run, shared by the three tests that take it
+    (INT-p12-1): each holds whatever ran before it."""
     if not LIVE_DB.exists():
         pytest.skip("live review.db not present")
-    dest = tmp_path / "review.db"
+    dest = tmp_path_factory.mktemp("live_copy") / "review.db"
     shutil.copy2(LIVE_DB, dest)
     return dest
 
diff --git a/tests/test_codebook_staleness.py b/tests/test_codebook_staleness.py
index 39a7d96..c55348d 100644
--- a/tests/test_codebook_staleness.py
+++ b/tests/test_codebook_staleness.py
@@ -87,11 +87,14 @@ def test_parity_reports_null_as_none_recorded(tmp_path):
 # ── T6: migration 013 on a temp copy ─────────────────────────────────
 
 
-@pytest.fixture
-def db_copy(tmp_path):
+@pytest.fixture(scope="module")
+def db_copy(tmp_path_factory):
+    """One whole copy of live for this file's run, shared by the three tests
+    that take it (INT-p12-1). The one that compares the rows before and after
+    comes first; the other two hold whatever ran before them."""
     if not LIVE_DB.exists():
         pytest.skip("live review.db not present")
-    dest = tmp_path / "review.db"
+    dest = tmp_path_factory.mktemp("live_copy") / "review.db"
     shutil.copy2(LIVE_DB, dest)
     return dest
 
````

## INT-ad12-3

The row's text in docs/plan/ENGINE_REFACTOR_PLAN.md:

> | INT-ad12-3 | The suite writes into the real `data/` tree: `tests/test_background.py:100` (`test_log_path_in_tmux_command`) takes `tmp_path`, does not use it, and `log_dir.mkdir` runs for real (`data/my_review`, `data/myreview` and `data/review/logs` exist on disk). Not a database, so the live guard does not see it. Independent of U23. | 3 | P7 | R781(i) | `12ad_U23B.md` §3 and §7 F4 |

### INT-ad12-3: test commit 6ad52a1120373474c2331b1f75ae416c39ab2591

````diff
diff --git a/tests/test_background.py b/tests/test_background.py
index eee715f..190de6b 100644
--- a/tests/test_background.py
+++ b/tests/test_background.py
@@ -1,6 +1,7 @@
 """Tests for the tmux background utility."""
 
 import os
+import shlex
 import shutil
 import sys
 from pathlib import Path
@@ -11,6 +12,11 @@ import pytest
 from engine.utils.background import maybe_background
 
 
+def _log_path(tmux_cmd: str) -> Path:
+    """The file the re-launched command tees its output to."""
+    return Path(shlex.split(tmux_cmd)[-1])
+
+
 class TestMaybeBackground:
     """Unit tests for maybe_background() — no actual tmux spawning."""
 
@@ -73,6 +79,7 @@ class TestMaybeBackground:
             assert call_args[3] == "-s"
             session_name = call_args[4]
             assert session_name.startswith("ee_screening_")
+            assert _log_path(call_args[-1]).is_relative_to(tmp_path)
         finally:
             sys.argv = original
 
@@ -94,6 +101,7 @@ class TestMaybeBackground:
             session_name = mock_run.call_args[0][0][4]
             pattern = r"^ee_extraction_\d{8}_\d{6}$"
             assert re.match(pattern, session_name), f"Bad session name: {session_name}"
+            assert _log_path(mock_run.call_args[0][0][-1]).is_relative_to(tmp_path)
         finally:
             sys.argv = original
 
@@ -114,6 +122,7 @@ class TestMaybeBackground:
             tmux_cmd = mock_run.call_args[0][0][-1]
             assert "data/my_review/logs/ee_pipeline_" in tmux_cmd
             assert "| tee" in tmux_cmd
+            assert _log_path(tmux_cmd).is_relative_to(tmp_path)
         finally:
             sys.argv = original
 
@@ -132,6 +141,7 @@ class TestMaybeBackground:
 
             tmux_cmd = mock_run.call_args[0][0][-1]
             assert "--background" not in tmux_cmd
+            assert _log_path(tmux_cmd).is_relative_to(tmp_path)
         finally:
             sys.argv = original
 
````

### INT-ad12-3: fix commit ce9520f7d61d813706d0834ce0b434c18bd45297

````diff
diff --git a/tests/test_background.py b/tests/test_background.py
index 190de6b..8bfdcfe 100644
--- a/tests/test_background.py
+++ b/tests/test_background.py
@@ -64,7 +64,8 @@ class TestMaybeBackground:
                 os.environ.pop("TMUX", None)
                 mock_run = MagicMock()
                 with patch("shutil.which", return_value="/usr/bin/tmux"):
-                    with patch("subprocess.run", mock_run):
+                    with patch("subprocess.run", mock_run), \
+                         patch("engine.utils.background.DATA_ROOT", tmp_path / "data"):
                         with pytest.raises(SystemExit) as exc_info:
                             maybe_background("screening", review_name="myreview")
 
@@ -94,7 +95,8 @@ class TestMaybeBackground:
                 os.environ.pop("TMUX", None)
                 mock_run = MagicMock()
                 with patch("shutil.which", return_value="/usr/bin/tmux"):
-                    with patch("subprocess.run", mock_run):
+                    with patch("subprocess.run", mock_run), \
+                         patch("engine.utils.background.DATA_ROOT", tmp_path / "data"):
                         with pytest.raises(SystemExit):
                             maybe_background("extraction", review_name="test_review")
 
@@ -114,7 +116,8 @@ class TestMaybeBackground:
                 os.environ.pop("TMUX", None)
                 mock_run = MagicMock()
                 with patch("shutil.which", return_value="/usr/bin/tmux"):
-                    with patch("subprocess.run", mock_run):
+                    with patch("subprocess.run", mock_run), \
+                         patch("engine.utils.background.DATA_ROOT", tmp_path / "data"):
                         with pytest.raises(SystemExit):
                             maybe_background("pipeline", review_name="my_review")
 
@@ -135,7 +138,8 @@ class TestMaybeBackground:
                 os.environ.pop("TMUX", None)
                 mock_run = MagicMock()
                 with patch("shutil.which", return_value="/usr/bin/tmux"):
-                    with patch("subprocess.run", mock_run):
+                    with patch("subprocess.run", mock_run), \
+                         patch("engine.utils.background.DATA_ROOT", tmp_path / "data"):
                         with pytest.raises(SystemExit):
                             maybe_background("test")
 
````

## The inventory commit

d65db0c47634ba1f10a1ea6cfb8439ca14ceafcf

```
 docs/inventory/entry_points.json | 145 ++-------------------------------------
 docs/inventory/entry_points.md   |  24 +++----
 2 files changed, 17 insertions(+), 152 deletions(-)
```

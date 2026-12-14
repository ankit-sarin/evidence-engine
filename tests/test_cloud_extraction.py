"""Tests for cloud extraction module — all API calls mocked."""

import csv
import json
import shutil
import sqlite3
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import anthropic
import openai
import pytest

from engine.cloud.schema import init_cloud_tables
from engine.cloud.base import CloudExtractorBase
from engine.cloud.openai_extractor import OpenAIExtractor
from engine.cloud.anthropic_extractor import AnthropicExtractor
from engine.core.codebook import load_codebook_for
from _parsed_text_fixture import write_parsed

CBK = load_codebook_for("surgical_autonomy")

BACKUP_DB = Path(__file__).resolve().parent.parent / "data" / "surgical_autonomy" / "review_backup_v1_schema.db"
SPEC_PATH = Path(__file__).resolve().parent.parent / "review_specs" / "surgical_autonomy.yaml"
LIVE_CODEBOOK = (Path(__file__).resolve().parent.parent
                 / "data" / "surgical_autonomy" / "extraction_codebook.yaml")

def _price(provider: str):
    """The spec's declared price for its one arm of `provider` (C20: prices are
    spec data, never module constants)."""
    from engine.core.review_spec import load_review_spec
    spec = load_review_spec(SPEC_PATH)
    (name,) = [a.name for a in spec.arms if a.provider == provider]
    return spec.cloud.prices[name]


pytestmark = pytest.mark.skipif(
    not BACKUP_DB.exists() or not SPEC_PATH.exists(),
    reason="Backup database or spec not available",
)

# ── Shared fixtures ──────────────────────────────────────────────────


@pytest.fixture()
def test_db(tmp_path):
    """Copy backup DB to temp dir so tests don't modify the original."""
    db_copy = tmp_path / "review.db"
    shutil.copy2(BACKUP_DB, db_copy)
    # A review directory carries a codebook. The real one, because these tests
    # exercise the real schema (CODEBOOK-AUTH-01: it is read, never written).
    shutil.copy2(LIVE_CODEBOOK, tmp_path / "extraction_codebook.yaml")
    # Also copy parsed_text dir structure with a minimal test file
    parsed_dir = tmp_path / "parsed_text"
    parsed_dir.mkdir()
    # Create a fake parsed text for the first paper that has an extraction
    conn = sqlite3.connect(str(db_copy))
    conn.row_factory = sqlite3.Row
    # Migrate legacy AUDITED status to AI_AUDIT_COMPLETE
    conn.execute("UPDATE papers SET status = 'AI_AUDIT_COMPLETE' WHERE status = 'AUDITED'")
    conn.commit()
    row = conn.execute(
        "SELECT paper_id FROM extractions ORDER BY paper_id LIMIT 1"
    ).fetchone()
    first_pid = row[0] if row else 1
    conn.close()
    _first_text = "# Test Paper\n\nThis is a test paper about surgical robotics."
    # B5 (READERS-01 Phase 2a). `CloudExtractorBase.get_pending_papers` and
    # `.get_progress` read the corpus from the ELIGIBILITY axis now, not from a
    # `papers.status` allowlist (A9, S3h). The backup this fixture copies
    # predates the event store, so the store is created and seeded from the same
    # statuses — which is what migration 017 did on live.
    _seed_corpus_events(db_copy)
    write_parsed(db_copy, first_pid, _first_text, version=1)
    # The backup's cloud tables are in an older shape, and the constructor no longer
    # changes them (U35, R855(b)(4)): brought to the current shape here.
    init_cloud_tables(str(db_copy))
    return str(db_copy)


def _seed_corpus_events(db_path) -> None:
    from tests._event_store_fixture import ensure_event_store, seed_pre_manifest_paper_event

    ensure_event_store(db_path)
    conn = sqlite3.connect(str(db_path))
    try:
        corpus = ("FT_ELIGIBLE", "EXTRACTED", "AI_AUDIT_COMPLETE",
                  "HUMAN_AUDIT_COMPLETE")
        for (pid,) in conn.execute(
            f"SELECT id FROM papers WHERE status IN "
            f"({', '.join('?' * len(corpus))}) ORDER BY id", corpus
        ).fetchall():
            seed_pre_manifest_paper_event(conn, pid)
        conn.commit()
    finally:
        conn.close()


@pytest.fixture()
def spec_path():
    return str(SPEC_PATH)


# Sample valid extraction JSON matching ExtractionOutput schema
SAMPLE_FIELDS = [
    {
        "field_name": "study_type",
        "value": "Original Research",
        "source_snippet": "This is an original research study.",
        "confidence": 0.9,
        "tier": 1,
    },
    {
        "field_name": "robot_platform",
        "value": "da Vinci",
        "source_snippet": "Using the da Vinci surgical system.",
        "confidence": 0.85,
        "tier": 1,
    },
]

SAMPLE_RESPONSE = {"fields": SAMPLE_FIELDS}


def _complete_fields():
    """Every field the prompt asks for, so store-path tests clear the
    INSTRUMENT-01 completeness guard.

    Derived from the spec rather than hardcoded: a codebook that gains a field
    moves these fixtures with it, exactly as it moves the guard.
    """
    from engine.core.review_spec import load_review_spec

    spec = load_review_spec(str(SPEC_PATH))
    out = []
    for tier in (1, 2, 3, 4):
        for f in CBK.fields_by_tier(tier):
            out.append({
                "field_name": f["name"],
                "value": "Original Research" if f["name"] == "study_type" else "NR",
                "source_snippet": f"Snippet for {f['name']}.",
                "confidence": 0.9,
                "tier": f["tier"],
            })
    return out


COMPLETE_FIELDS = _complete_fields()
COMPLETE_RESPONSE = {"fields": COMPLETE_FIELDS}


def _cloud_run(db_path, provider: str):
    """U40 (R798(d), (f)): the cloud run a store writes its claims under, opened as
    `scripts/run_cloud_extraction.run_arm` opens it — `rm.open_run(…, cloud_arms=[arm])`
    on a spec copy beside the database whose `enabled_arms` names the spec's one arm of
    `provider`, the tree patched clean — which registers and pins the arm. Returns
    (run_id, arm)."""
    from engine.core import run_manifest as rm
    from engine.core.codebook import load_codebook
    from engine.core.review_spec import load_review_spec

    (arm,) = [a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider]
    text = SPEC_PATH.read_text()
    assert text.count("enabled_arms: []") == 1
    spec_copy = Path(db_path).parent / "spec_cloud_run.yaml"
    spec_copy.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
    conn = sqlite3.connect(str(db_path))
    try:
        with patch.object(rm, "git_state",
                          lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)):
            handle = rm.open_run(conn, load_review_spec(spec_copy), kind="extraction", stages=(),
                                 codebook=load_codebook(Path(db_path).parent / "extraction_codebook.yaml"),
                                 cloud_arms=[arm], payload_description="test")
        conn.commit()
    finally:
        conn.close()
    return handle.run_id, arm


class _ProviderInstance(OpenAIExtractor):
    """U29 (R800(g)): a cloud instance with a provider, in the form of U40's acceptance file —
    the OpenAI transport with only `CloudExtractorBase.__init__` run (no SDK client) and its
    provider seam, `_create`, answering one complete response in the SDK's shape."""

    def __init__(self, db_path, spec_path):
        CloudExtractorBase.__init__(self, db_path, spec_path)

    def _create(self, **payload):
        from openai.types.chat import ChatCompletion
        return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                 "choices": [{"index": 0, "finish_reason": "stop",
                                              "message": {"role": "assistant", "content": "{}"}}]})


def _give_reference_and_chain(base, pid: int) -> None:
    """U40 (R798(d)(i), (ii)): what a transport's run gives the instance before its store —
    the paper's text loaded through `load_parsed_text` (which keeps its reference) and the
    paper's request-hash chain, which the instance's own `send` keeps (U29, R800(g): a
    provider instance sends instead of a hash set at the chain's attribute)."""
    write_parsed(base._conn, pid, "Paper text.")
    base.load_parsed_text(pid)
    base.send(pid, "prompt text")


# ── init_cloud_tables ────────────────────────────────────────────────


class TestInitCloudTables:
    def test_creates_tables(self, test_db):
        init_cloud_tables(test_db)

        conn = sqlite3.connect(test_db)
        tables = [
            r[0] for r in conn.execute(
                "SELECT name FROM sqlite_master WHERE type='table'"
            ).fetchall()
        ]
        conn.close()

        assert "cloud_extractions" in tables
        assert "cloud_evidence_spans" in tables

    def test_tables_have_expected_columns(self, test_db):
        init_cloud_tables(test_db)

        conn = sqlite3.connect(test_db)
        ext_cols = [
            r[1] for r in conn.execute("PRAGMA table_info(cloud_extractions)").fetchall()
        ]
        span_cols = [
            r[1] for r in conn.execute("PRAGMA table_info(cloud_evidence_spans)").fetchall()
        ]
        conn.close()

        assert "paper_id" in ext_cols
        assert "arm" in ext_cols
        assert "model_string" in ext_cols
        assert "cost_usd" in ext_cols
        assert "reasoning_tokens" in ext_cols

        assert "cloud_extraction_id" in span_cols
        assert "field_name" in span_cols
        assert "tier" in span_cols

    def test_idempotent(self, test_db):
        init_cloud_tables(test_db)
        init_cloud_tables(test_db)  # Should not raise

        conn = sqlite3.connect(test_db)
        count = conn.execute(
            "SELECT COUNT(*) FROM sqlite_master WHERE name='cloud_extractions'"
        ).fetchone()[0]
        conn.close()
        assert count == 1


# ── CloudExtractorBase ───────────────────────────────────────────────


class TestCloudExtractorBase:
    def test_get_pending_papers(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        pending = base.get_pending_papers("openai_o3_mini_high")

        # Should have papers (all EXTRACTED/AI_AUDIT_COMPLETE, none with cloud extractions yet)
        assert len(pending) > 0
        assert all("paper_id" in p for p in pending)
        base.close()

    def test_get_pending_excludes_completed(self, test_db, spec_path):
        run_id, arm = _cloud_run(test_db, "openai")
        base = _ProviderInstance(test_db, spec_path)  # U29, R800(g)
        base.run_id = run_id
        pending_before = base.get_pending_papers(arm)

        # Store a result for the first paper
        if pending_before:
            pid = pending_before[0]["paper_id"]
            _give_reference_and_chain(base, pid)
            base.store_result(
                paper_id=pid,
                arm=arm,
                model_string="o3-mini",
                extracted_data=COMPLETE_RESPONSE,
                reasoning_trace="test trace",
                prompt_text="test prompt",
                input_tokens=100,
                output_tokens=200,
                reasoning_tokens=50,
                cost_usd=0.001,
                spans=COMPLETE_FIELDS,
            )
            pending_after = base.get_pending_papers(arm)
            assert len(pending_after) == len(pending_before) - 1

        base.close()

    def test_parse_response_valid_json(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        spans = base.parse_response_to_spans(SAMPLE_RESPONSE)

        assert len(spans) == 2
        assert spans[0]["field_name"] == "study_type"
        assert spans[0]["value"] == "Original Research"
        assert spans[0]["tier"] == 1
        base.close()

    def test_parse_response_malformed_json(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)

        # String that isn't JSON
        spans = base.parse_response_to_spans("not json at all")
        assert spans == []

        # Dict with no 'fields' key
        spans = base.parse_response_to_spans({"study_type": "RCT"})
        assert spans == []

        base.close()

    def test_parse_response_bare_list(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        spans = base.parse_response_to_spans(SAMPLE_FIELDS)
        assert len(spans) == 2
        base.close()

    def test_parse_response_data_extraction_key(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        spans = base.parse_response_to_spans({"data_extraction": SAMPLE_FIELDS})
        assert len(spans) == 2
        assert spans[0]["field_name"] == "study_type"
        base.close()

    def test_parse_response_recovers_from_raw(self, test_db, spec_path):
        import json
        base = CloudExtractorBase(test_db, spec_path)
        raw_json = "```json\n" + json.dumps(SAMPLE_FIELDS) + "\n```"
        spans = base.parse_response_to_spans({"fields": [], "raw": raw_json})
        assert len(spans) == 2
        base.close()

    def test_store_result_rejects_empty_spans(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        pending = base.get_pending_papers("test_arm")
        if not pending:
            base.close()
            pytest.skip("No pending papers")

        pid = pending[0]["paper_id"]
        with pytest.raises(ValueError, match="0 spans"):
            base.store_result(
                paper_id=pid,
                arm="test_arm",
                model_string="test-model",
                extracted_data={"fields": []},
                reasoning_trace="",
                prompt_text="",
                input_tokens=0,
                output_tokens=0,
                reasoning_tokens=0,
                cost_usd=0.0,
                spans=[],
            )

        # Verify nothing was written
        row = base._conn.execute(
            "SELECT COUNT(*) FROM cloud_extractions WHERE paper_id = ? AND arm = 'test_arm'",
            (pid,),
        ).fetchone()
        assert row[0] == 0
        base.close()

    def test_store_result_atomic(self, test_db, spec_path):
        run_id, arm = _cloud_run(test_db, "openai")
        base = _ProviderInstance(test_db, spec_path)  # U29, R800(g)
        base.run_id = run_id
        pending = base.get_pending_papers(arm)
        if not pending:
            base.close()
            pytest.skip("No pending papers")

        pid = pending[0]["paper_id"]
        _give_reference_and_chain(base, pid)
        ext_id = base.store_result(
            paper_id=pid,
            arm=arm,
            model_string="test-model",
            extracted_data=COMPLETE_RESPONSE,
            reasoning_trace="test trace",
            prompt_text="test prompt",
            input_tokens=100,
            output_tokens=200,
            reasoning_tokens=50,
            cost_usd=0.001,
            spans=COMPLETE_FIELDS,
        )

        # Verify extraction row
        row = base._conn.execute(
            "SELECT * FROM cloud_extractions WHERE id = ?", (ext_id,)
        ).fetchone()
        assert row is not None
        assert row["arm"] == arm
        assert row["cost_usd"] == 0.001

        # Verify span rows
        span_rows = base._conn.execute(
            "SELECT * FROM cloud_evidence_spans WHERE cloud_extraction_id = ?",
            (ext_id,),
        ).fetchall()
        assert len(span_rows) == len(COMPLETE_FIELDS)
        base.close()

    def test_get_progress(self, test_db, spec_path):
        base = CloudExtractorBase(test_db, spec_path)
        progress = base.get_progress("openai_o3_mini_high")

        assert "total_papers" in progress
        assert "completed" in progress
        assert "remaining" in progress
        assert "total_cost_usd" in progress
        assert progress["completed"] == 0
        assert progress["remaining"] == progress["total_papers"]
        base.close()


# ── OpenAIExtractor (mocked) ────────────────────────────────────────


class TestOpenAIExtractor:
    def _make_mock_response(self, content_json, input_toks=1000, output_toks=500, reasoning_toks=200):
        """Build a mock OpenAI API response."""
        details = SimpleNamespace(reasoning_tokens=reasoning_toks)
        usage = SimpleNamespace(
            prompt_tokens=input_toks,
            completion_tokens=output_toks,
            completion_tokens_details=details,
        )
        message = SimpleNamespace(
            content=json.dumps(content_json),
            reasoning_content="This is the reasoning trace about the paper.",
        )
        choice = SimpleNamespace(message=message, finish_reason="stop")  # U35: inside a run the response is read (R800(e))
        return SimpleNamespace(choices=[choice], usage=usage)

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_extract_paper(self, mock_openai_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client
        mock_client.chat.completions.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE
        )

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")  # U35, R855(c)

        # Get a real paper ID
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")
        pid = pending[0]["paper_id"]

        result = extractor.extract_paper(pid, "Test paper text about surgery.")

        assert result["paper_id"] == pid
        assert len(result["spans"]) == len(COMPLETE_FIELDS)
        assert result["input_tokens"] == 1000
        assert result["output_tokens"] == 500
        assert result["reasoning_tokens"] == 200
        assert result["reasoning_trace"] == "This is the reasoning trace about the paper."
        extractor.close()

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_cost_calculation(self, mock_openai_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client
        mock_client.chat.completions.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE, input_toks=1_000_000, output_toks=1_000_000,
        )

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(
            pending[0]["paper_id"], "Test paper text."
        )

        price = _price("openai")
        expected_cost = price.input_per_m + price.output_per_m  # 1M each
        assert abs(result["cost_usd"] - expected_cost) < 0.01
        extractor.close()


# ── AnthropicExtractor (mocked) ─────────────────────────────────────


class TestAnthropicExtractor:
    def _make_mock_response(self, content_json, input_toks=2000, output_toks=1000):
        """Build a mock Anthropic API response."""
        thinking_block = SimpleNamespace(
            type="thinking",
            thinking="Let me analyze this paper step by step...",
        )
        text_block = SimpleNamespace(
            type="text",
            text=json.dumps(content_json),
        )
        usage = SimpleNamespace(
            input_tokens=input_toks,
            output_tokens=output_toks,
        )
        return SimpleNamespace(content=[thinking_block, text_block], usage=usage)

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_extract_paper(self, mock_anthropic_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client
        mock_client.messages.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE
        )

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")
        pid = pending[0]["paper_id"]

        result = extractor.extract_paper(pid, "Test paper text about surgery.")

        assert result["paper_id"] == pid
        assert len(result["spans"]) == len(COMPLETE_FIELDS)
        assert result["input_tokens"] == 2000
        assert result["output_tokens"] == 1000
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_reasoning_trace_from_thinking_blocks(self, mock_anthropic_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client
        mock_client.messages.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE
        )

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(
            pending[0]["paper_id"], "Test paper text."
        )

        assert "analyze this paper" in result["reasoning_trace"]
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_json_extracted_from_text_blocks(self, mock_anthropic_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client
        mock_client.messages.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE
        )

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(
            pending[0]["paper_id"], "Test paper text."
        )

        assert "fields" in result["extracted_data"]
        assert len(result["extracted_data"]["fields"]) == len(COMPLETE_FIELDS)
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_cost_calculation(self, mock_anthropic_cls, test_db, spec_path):
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        price = _price("anthropic")
        A_IN, A_OUT = price.input_per_m, price.output_per_m

        mock_client.messages.create.return_value = self._make_mock_response(
            COMPLETE_RESPONSE, input_toks=1_000_000, output_toks=1_000_000,
        )

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(
            pending[0]["paper_id"], "Test paper text."
        )

        expected_cost = A_IN + A_OUT  # 1M each
        assert abs(result["cost_usd"] - expected_cost) < 0.01
        extractor.close()


# ── CLI tests ────────────────────────────────────────────────────────


class TestCLI:
    def test_progress_no_api_calls(self, test_db, spec_path):
        """--progress should not instantiate any API client."""
        from scripts.run_cloud_extraction import show_progress
        # This should work without API keys since it only reads the DB
        show_progress(test_db, spec_path)

    def test_dry_run_no_api_calls(self, test_db, spec_path):
        """--dry-run should not instantiate any API client."""
        from scripts.run_cloud_extraction import dry_run
        # This should work without API keys
        dry_run(test_db, spec_path, ["openai_o4_mini_2025_04_16_high",
                                     "anthropic_claude_sonnet_4_6"])


# ── Empty-string normalization (Anthropic) ────────────────────────


class TestSonnetEmptyStringNormalization:
    """What the Anthropic transport does with an empty, a null and a normal value. The class keeps its
    name; the step it was named for — an empty string turned into null with an annotation — was removed
    under R839(b), so `extract_paper` returns the parser's spans unchanged."""

    def _make_mock_response(self, content_json, input_toks=2000, output_toks=1000):
        thinking_block = SimpleNamespace(
            type="thinking",
            thinking="Analyzing the paper...",
        )
        text_block = SimpleNamespace(
            type="text",
            text=json.dumps(content_json),
        )
        usage = SimpleNamespace(
            input_tokens=input_toks,
            output_tokens=output_toks,
        )
        return SimpleNamespace(content=[thinking_block, text_block], usage=usage)

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_an_empty_value_is_refused_at_the_write_boundary(self, mock_anthropic_cls, test_db, spec_path):
        """An empty value is refused at the cloud write boundary and the paper is counted
        failed, with nothing stored for it (R794(f)): store_result runs the local legacy
        boundary's citation guard, which reads an empty value with a snippet as BLANK_VALUE."""
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        # study_type carries the empty string under test; the remaining fields are
        # present so the extraction clears the completeness guard and reaches the
        # citation guard.
        fields_with_empty = {"fields": (
            [{"field_name": "study_type", "value": "", "source_snippet": "snippet",
              "confidence": 0.9, "tier": 1}]
            + [f for f in COMPLETE_FIELDS if f["field_name"] != "study_type"]
        )}
        mock_client.messages.create.return_value = self._make_mock_response(fields_with_empty)

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        pid = pending[0]["paper_id"]
        write_parsed(test_db, pid, "Test text.")
        stats = extractor.run(max_papers=1)

        assert stats["failed"] == 1
        assert stats["extracted"] == 0
        assert extractor._conn.execute(
            "SELECT COUNT(*) FROM cloud_extractions WHERE paper_id = ? AND arm = ?",
            (pid, extractor.arm_name),
        ).fetchone()[0] == 0
        extractor.close()


    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_null_converted_to_nr(self, mock_anthropic_cls, test_db, spec_path):
        """Null value from Sonnet is converted to 'NR' before Pydantic validation.

        After Fix 2, null values are converted to 'NR' in parse_response_to_spans,
        so they survive Pydantic validation. `extract_paper` adds nothing to a span: the
        empty-string step it once had is removed (R839(b)).
        """
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        fields_with_null = {"fields": [
            {"field_name": "study_type", "value": None, "source_snippet": "snippet", "confidence": 0.9, "tier": 1},
            {"field_name": "sample_size", "value": "42", "source_snippet": "n=42", "confidence": 0.8, "tier": 1},
        ]}
        mock_client.messages.create.return_value = self._make_mock_response(fields_with_null)

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(pending[0]["paper_id"], "Test text.")
        # Both spans survive now — null was converted to "NR". This test never
        # stores, so the completeness guard is not in play and a 2-field payload
        # is the right fixture.
        assert len(result["spans"]) == 2
        nr_span = [s for s in result["spans"] if s["field_name"] == "study_type"][0]
        assert nr_span["value"] == "NR"
        assert nr_span["source_snippet"] == ""
        # No annotation: the transport adds no "notes" key to any span (R839(b))
        assert nr_span.get("notes") is None
        # Non-null span unchanged
        num_span = [s for s in result["spans"] if s["field_name"] == "sample_size"][0]
        assert num_span["value"] == "42"
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_nonempty_string_unchanged(self, mock_anthropic_cls, test_db, spec_path):
        """Non-empty string value is left as-is, no annotation."""
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        fields_normal = {"fields": [
            {"field_name": "study_type", "value": "RCT", "source_snippet": "snippet", "confidence": 0.9, "tier": 1},
        ]}
        mock_client.messages.create.return_value = self._make_mock_response(fields_normal)

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        result = extractor.extract_paper(pending[0]["paper_id"], "Test text.")
        span = result["spans"][0]
        assert span["value"] == "RCT"
        assert span.get("notes") is None
        extractor.close()


# ── Rate limit backoff (Anthropic) ────────────────────────────────


class TestSonnetRateLimitBackoff:
    """Verify 429 responses trigger longer backoff than generic errors."""

    @patch("engine.cloud.anthropic_extractor.time.sleep")
    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_429_triggers_30s_plus_backoff(self, mock_anthropic_cls, mock_sleep, test_db, spec_path):
        """Rate limit error uses 30s+ exponential backoff, not the 2s/4s default."""
        import anthropic as anthropic_mod

        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        # Build a mock 429 response
        mock_response = MagicMock()
        mock_response.status_code = 429
        mock_response.headers = {}

        rate_err = anthropic_mod.RateLimitError(
            message="rate limit exceeded",
            response=mock_response,
            body={"error": {"type": "rate_limit_error", "message": "rate limit"}},
        )

        # First two calls raise 429, third succeeds
        thinking_block = SimpleNamespace(type="thinking", thinking="ok")
        text_block = SimpleNamespace(type="text", text=json.dumps(COMPLETE_RESPONSE))
        usage = SimpleNamespace(input_tokens=100, output_tokens=50)
        success_resp = SimpleNamespace(content=[thinking_block, text_block], usage=usage)

        mock_client.messages.create.side_effect = [rate_err, rate_err, success_resp]

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        # Create parsed text file
        parsed_dir = Path(test_db).parent / "parsed_text"
        pid = pending[0]["paper_id"]
        write_parsed(test_db, pid, "Test paper text.")

        extractor.run(max_papers=1)

        # Verify sleep was called with 30s+ values (not 2/4)
        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert len(sleep_calls) == 2
        assert sleep_calls[0] >= 30  # first retry: 30s
        assert sleep_calls[1] >= 60  # second retry: 60s
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.time.sleep")
    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_429_uses_retry_after_header(self, mock_anthropic_cls, mock_sleep, test_db, spec_path):
        """If retry-after header is present, use that value."""
        import anthropic as anthropic_mod

        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.status_code = 429
        mock_response.headers = {"retry-after": "45"}

        rate_err = anthropic_mod.RateLimitError(
            message="rate limit exceeded",
            response=mock_response,
            body={"error": {"type": "rate_limit_error", "message": "rate limit"}},
        )

        thinking_block = SimpleNamespace(type="thinking", thinking="ok")
        text_block = SimpleNamespace(type="text", text=json.dumps(COMPLETE_RESPONSE))
        usage = SimpleNamespace(input_tokens=100, output_tokens=50)
        success_resp = SimpleNamespace(content=[thinking_block, text_block], usage=usage)

        mock_client.messages.create.side_effect = [rate_err, success_resp]

        extractor = AnthropicExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        parsed_dir = Path(test_db).parent / "parsed_text"
        pid = pending[0]["paper_id"]
        write_parsed(test_db, pid, "Test paper text.")

        extractor.run(max_papers=1)

        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert len(sleep_calls) == 1
        assert sleep_calls[0] == 45  # from retry-after header
        extractor.close()


# ── C2: store_result crash protection ──────────────────────────────


class TestStoreResultCrashProtection:
    """Paper-outcome store_result failures are caught per-paper; run continues."""

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_openai_store_failure_continues_run(self, mock_openai_cls, test_db, spec_path):
        """If store_result raises on paper 1, paper 2 is still processed."""
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        # Both papers return valid extraction
        details = SimpleNamespace(reasoning_tokens=10)
        usage = SimpleNamespace(
            prompt_tokens=100, completion_tokens=50,
            completion_tokens_details=details,
        )
        msg = SimpleNamespace(
            content=json.dumps(COMPLETE_RESPONSE),
            reasoning_content="trace",
        )
        choice = SimpleNamespace(message=msg, finish_reason="stop")  # U29: the SDK type's required field (R800(e))
        resp = SimpleNamespace(choices=[choice], usage=usage)
        mock_client.chat.completions.create.return_value = resp

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")
        pending = extractor.get_pending_papers(extractor.arm_name)
        if len(pending) < 2:
            extractor.close()
            pytest.skip("Need at least 2 pending papers")

        # Create parsed text for first 2 papers
        parsed_dir = Path(test_db).parent / "parsed_text"
        for p in pending[:2]:
            write_parsed(test_db, p["paper_id"], "Paper text.")

        # Make store_result fail on first call, succeed on second
        original_store = extractor.store_result
        call_count = [0]

        def _failing_store(*args, **kwargs):
            call_count[0] += 1
            if call_count[0] == 1:
                raise ValueError("simulated 0-span refusal")
            return original_store(*args, **kwargs)

        extractor.store_result = _failing_store

        stats = extractor.run(max_papers=2)

        assert stats["failed"] == 1
        assert stats["extracted"] == 1
        extractor.close()

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_distribution_collapse_not_caught(self, mock_openai_cls, test_db, spec_path):
        """DistributionCollapseError propagates — not caught by store_result handler."""
        from engine.validators.distribution_monitor import DistributionCollapseError

        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")  # U35, R855(c)

        # Mock run_distribution_check to raise
        def _raise_collapse(stats):
            raise DistributionCollapseError([{"field_name": "study_type"}])

        extractor.run_distribution_check = _raise_collapse

        # Need at least one paper to get past the empty-pending check
        # but the error should fire after the loop, not per-paper
        with pytest.raises(DistributionCollapseError):
            extractor.run(max_papers=0)

        extractor.close()


# ── H2: Auth error immediate abort ─────────────────────────────────


class TestAuthErrorAbort:

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_openai_401_aborts_immediately(self, mock_openai_cls, test_db, spec_path):
        """OpenAI AuthenticationError aborts run — no retries, no subsequent papers."""
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_client.chat.completions.create.side_effect = openai.AuthenticationError(
            message="Incorrect API key provided",
            response=MagicMock(status_code=401, headers={}),
            body={"error": {"message": "Incorrect API key"}},
        )

        extractor = OpenAIExtractor(test_db, spec_path, api_key="bad-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        parsed_dir = Path(test_db).parent / "parsed_text"
        for p in pending[:2]:
            write_parsed(test_db, p["paper_id"], "Paper text.")

        with pytest.raises(openai.AuthenticationError):
            extractor.run(max_papers=2)

        # Should have called API only once (first paper, no retry)
        assert mock_client.chat.completions.create.call_count == 1
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_anthropic_401_aborts_immediately(self, mock_anthropic_cls, test_db, spec_path):
        """Anthropic AuthenticationError aborts run immediately."""
        mock_client = MagicMock()
        mock_anthropic_cls.return_value = mock_client

        mock_client.messages.create.side_effect = anthropic.AuthenticationError(
            message="Invalid API key",
            response=MagicMock(status_code=401, headers={}),
            body={"error": {"type": "authentication_error", "message": "Invalid API key"}},
        )

        extractor = AnthropicExtractor(test_db, spec_path, api_key="bad-key")
        extractor.run_id, _ = _cloud_run(test_db, "anthropic")  # U35, R855(c)
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        parsed_dir = Path(test_db).parent / "parsed_text"
        for p in pending[:2]:
            write_parsed(test_db, p["paper_id"], "Paper text.")

        with pytest.raises(anthropic.AuthenticationError):
            extractor.run(max_papers=2)

        assert mock_client.messages.create.call_count == 1
        extractor.close()


# ── H3: OpenAI 429 rate limit backoff ──────────────────────────────


class TestOpenAIRateLimitBackoff:

    @patch("engine.cloud.openai_extractor.time.sleep")
    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_429_triggers_30s_plus_backoff(self, mock_openai_cls, mock_sleep, test_db, spec_path):
        """OpenAI rate limit uses 30s+ exponential backoff, not the 2/4/8s default."""
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.status_code = 429
        mock_response.headers = {}

        rate_err = openai.RateLimitError(
            message="rate limit exceeded",
            response=mock_response,
            body={"error": {"message": "rate limit exceeded"}},
        )

        # Two 429s then success
        details = SimpleNamespace(reasoning_tokens=10)
        usage = SimpleNamespace(
            prompt_tokens=100, completion_tokens=50,
            completion_tokens_details=details,
        )
        msg = SimpleNamespace(
            content=json.dumps(COMPLETE_RESPONSE),
            reasoning_content="trace",
        )
        choice = SimpleNamespace(message=msg, finish_reason="stop")  # U29: the SDK type's required field (R800(e))
        success_resp = SimpleNamespace(choices=[choice], usage=usage)

        mock_client.chat.completions.create.side_effect = [rate_err, rate_err, success_resp]

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        parsed_dir = Path(test_db).parent / "parsed_text"
        pid = pending[0]["paper_id"]
        write_parsed(test_db, pid, "Test paper text.")

        extractor.run(max_papers=1)

        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert len(sleep_calls) == 2
        assert sleep_calls[0] >= 30  # first retry: 30s
        assert sleep_calls[1] >= 60  # second retry: 60s
        extractor.close()

    @patch("engine.cloud.openai_extractor.time.sleep")
    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_429_uses_retry_after_header(self, mock_openai_cls, mock_sleep, test_db, spec_path):
        """OpenAI rate limit respects retry-after header."""
        mock_client = MagicMock()
        mock_openai_cls.return_value = mock_client

        mock_response = MagicMock()
        mock_response.status_code = 429
        mock_response.headers = {"retry-after": "45"}

        rate_err = openai.RateLimitError(
            message="rate limit exceeded",
            response=mock_response,
            body={"error": {"message": "rate limit exceeded"}},
        )

        details = SimpleNamespace(reasoning_tokens=10)
        usage = SimpleNamespace(
            prompt_tokens=100, completion_tokens=50,
            completion_tokens_details=details,
        )
        msg = SimpleNamespace(
            content=json.dumps(COMPLETE_RESPONSE),
            reasoning_content="trace",
        )
        choice = SimpleNamespace(message=msg, finish_reason="stop")  # U29: the SDK type's required field (R800(e))
        success_resp = SimpleNamespace(choices=[choice], usage=usage)

        mock_client.chat.completions.create.side_effect = [rate_err, success_resp]

        extractor = OpenAIExtractor(test_db, spec_path, api_key="test-key")
        extractor.run_id, _ = _cloud_run(test_db, "openai")
        pending = extractor.get_pending_papers(extractor.arm_name)
        if not pending:
            extractor.close()
            pytest.skip("No pending papers")

        parsed_dir = Path(test_db).parent / "parsed_text"
        pid = pending[0]["paper_id"]
        write_parsed(test_db, pid, "Test paper text.")

        extractor.run(max_papers=1)

        sleep_calls = [c.args[0] for c in mock_sleep.call_args_list]
        assert len(sleep_calls) == 1
        assert sleep_calls[0] == 45
        extractor.close()


# ── M16: Spec-driven model names and cost rates ───────────────────


class TestSpecDrivenConfig:
    """B5 rewrite (MANIFEST-01 Phase 2a, C20/S3g). These pinned the retired
    `cloud_models` block and a module-constant fallback model and price. The arm,
    its model and its price are spec data now; there is no fallback."""

    @staticmethod
    def _custom_spec(tmp_path, mutate):
        import yaml
        with open(SPEC_PATH) as f:
            data = yaml.safe_load(f)
        mutate(data)
        path = tmp_path / "custom_spec.yaml"
        path.write_text(yaml.dump(data))
        return str(path)

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_openai_reads_from_spec(self, mock_openai_cls, test_db, tmp_path):
        def mutate(d):
            for a in d["arms"]:
                if a["provider"] == "openai":
                    a["name"], a["model"] = "openai_custom", "o4-mini-custom"
            d["model_lineage"]["o4-mini-custom"] = "openai"  # R703(d): every named model, R704(d)
            d["cloud"]["prices"] = {"openai_custom": {"input_per_m": 2.0, "output_per_m": 8.0}}
        mock_openai_cls.return_value = MagicMock()
        extractor = OpenAIExtractor(test_db, self._custom_spec(tmp_path, mutate), api_key="k")
        assert extractor.arm_name == "openai_custom"
        assert extractor.model_string == "o4-mini-custom"
        assert (extractor.cost_input_per_m, extractor.cost_output_per_m) == (2.0, 8.0)
        extractor.close()

    @patch("engine.cloud.anthropic_extractor.anthropic.Anthropic")
    def test_anthropic_reads_from_spec(self, mock_anthropic_cls, test_db, tmp_path):
        def mutate(d):
            for a in d["arms"]:
                if a["provider"] == "anthropic":
                    a["name"], a["model"] = "anthropic_custom", "claude-custom-model"
            d["model_lineage"]["claude-custom-model"] = "anthropic"  # R703(d), R704(d)
            d["cloud"]["prices"] = {"anthropic_custom": {"input_per_m": 5.0, "output_per_m": 25.0}}
        mock_anthropic_cls.return_value = MagicMock()
        extractor = AnthropicExtractor(test_db, self._custom_spec(tmp_path, mutate), api_key="k")
        assert extractor.arm_name == "anthropic_custom"
        assert extractor.model_string == "claude-custom-model"
        assert (extractor.cost_input_per_m, extractor.cost_output_per_m) == (5.0, 25.0)
        extractor.close()

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_no_default_price(self, mock_openai_cls, test_db, tmp_path):
        """An arm with no declared price is refused — there is no fallback price."""
        mock_openai_cls.return_value = MagicMock()
        path = self._custom_spec(tmp_path, lambda d: d["cloud"].update(prices={}))
        with pytest.raises(ValueError, match="no price"):
            OpenAIExtractor(test_db, path, api_key="k")

    @patch("engine.cloud.openai_extractor.openai.OpenAI")
    def test_no_default_arm(self, mock_openai_cls, test_db, tmp_path):
        """With no openai arm declared there is no class-constant arm to fall back on."""
        mock_openai_cls.return_value = MagicMock()
        def mutate(d):
            d["arms"] = [a for a in d["arms"] if a["provider"] != "openai"]
            d["cloud"]["prices"] = {k: v for k, v in d["cloud"]["prices"].items()
                                    if not k.startswith("openai")}
        with pytest.raises(ValueError, match="name the openai arm"):
            OpenAIExtractor(test_db, self._custom_spec(tmp_path, mutate), api_key="k")

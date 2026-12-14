"""U32 (INT-j12-19; R839(b)): both cloud transports store one response the same way.

R839(b): the Anthropic transport's empty-string step is removed, so its `extract_paper` returns the
parser's spans unchanged, as the OpenAI transport's does. "Equal stored values" means, for one body through
each transport: whether anything is stored; the spans row's value, snippet and notes; the asserted claim's
value and snippet; and, where nothing is stored, the refusal's code and the number of sends.
`extracted_data` is not compared (the fence difference is row INT-ak12-2's).

The row's finding has not been true since U28 (`24ce26b`, R794(f)): the cloud store's citation guard
refuses an empty value on both transports. So the entry's test (case 1) and its neighbours (case 2) are
pins, green on the parent by construction (R736(c)). What the removal changes is on the way to the store:
case 3 compares the spans each transport hands to `store_result`, and case 4 reads the Anthropic
transport's own return; both are fail-first for an empty value.

Every case drives `scripts/run_cloud_extraction.run_arm` itself (case 4: `extract_paper` alone) on a fresh
scratch review (one paper with an eligibility event and one recorded parsed text; the tracked codebook
beside it; a spec copy whose `enabled_arms` names the arm under test), in the manner of
`12ak_U32A/fake_probe_u32a.py`. Each transport is the real class with a placeholder key; its module's SDK
class is a fake whose create returns the SDK's own response type (`ChatCompletion`;
`anthropic.types.Message`, a thinking block and a text block, as `tests/test_u29_cloud_call_record.py`
builds one). No SDK client is constructed, and `httpx.Client.send` and `socket.connect` are refusing
recorders, asserted untouched for both providers. The sentinel is read from the codebook.
"""
from __future__ import annotations

import copy
import json
import shutil
import socket
import sqlite3
from pathlib import Path

import httpx
import pytest
from anthropic.types import Message
from openai.types.chat import ChatCompletion

from engine.cloud import anthropic_extractor as ae
from engine.cloud import openai_extractor as oe
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from scripts import run_cloud_extraction as cli
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

REPO = Path(__file__).resolve().parent.parent
SPEC_PATH = REPO / "review_specs" / "surgical_autonomy.yaml"
CODEBOOK = REPO / "data" / "surgical_autonomy" / "extraction_codebook.yaml"
pytestmark = pytest.mark.skipif(not CODEBOOK.exists(), reason="codebook not available")

PROVIDERS = ("openai", "anthropic")
TARGET = "sample_size"
OTHER = "study_type"
SNIPPET = "Forty patients were enrolled."
OTHER_SNIPPET = "Snippet for study_type."


def _codebook():
    return load_codebook(CODEBOOK)


def _tier(name: str) -> int:
    cbk = _codebook()
    return next(t for t in (1, 2, 3, 4) for f in cbk.fields_by_tier(t) if f["name"] == name)


def _response(target_span: dict) -> dict:
    """The codebook's fields, one span each: OTHER a cited value, TARGET the span given, every other
    field the codebook's sentinel with an empty snippet."""
    cbk = _codebook()
    fields = []
    for tier in (1, 2, 3, 4):
        for f in cbk.fields_by_tier(tier):
            name = f["name"]
            if name == TARGET:
                fields.append({"field_name": TARGET, "confidence": 0.9, "tier": tier, **target_span})
            elif name == OTHER:
                fields.append({"field_name": name, "value": "Original Research", "source_snippet": OTHER_SNIPPET,
                               "confidence": 0.9, "tier": tier})
            else:
                fields.append({"field_name": name, "value": cbk.canonical_absence_sentinel, "source_snippet": "",
                               "confidence": 0.9, "tier": tier})
    return {"fields": fields}


def _bodies() -> dict[str, dict]:
    """The read-out's six bodies (`12ak_U32A/12ak_U32A.md`, Q2), each TARGET's span in a complete response."""
    return {
        "A_empty_string_with_a_snippet": {"value": "", "source_snippet": SNIPPET},
        "B_empty_string_no_snippet_key": {"value": ""},
        "C_whitespace_only": {"value": "   ", "source_snippet": SNIPPET},
        "D_json_null": {"value": None, "source_snippet": SNIPPET},
        "E_normal_value": {"value": "40", "source_snippet": SNIPPET},
        "F_the_sentinel_as_a_string": {"value": _codebook().canonical_absence_sentinel, "source_snippet": ""},
    }


ENTRY_BODIES = ["A_empty_string_with_a_snippet", "D_json_null", "E_normal_value"]
NEIGHBOURS = ["B_empty_string_no_snippet_key", "C_whitespace_only", "F_the_sentinel_as_a_string"]
ALL_BODIES = sorted(ENTRY_BODIES + NEIGHBOURS)


@pytest.fixture
def no_network(monkeypatch):
    rec = {"httpx": 0, "socket": 0}

    def send(self, *a, **k):
        rec["httpx"] += 1
        raise RuntimeError("no network")

    def connect(self, *a, **k):
        rec["socket"] += 1
        raise RuntimeError("no network")
    monkeypatch.setattr(httpx.Client, "send", send)
    monkeypatch.setattr(socket.socket, "connect", connect)
    monkeypatch.setattr(rm, "git_state", lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None))
    monkeypatch.setattr(oe.time, "sleep", lambda s: None)
    monkeypatch.setattr(ae.time, "sleep", lambda s: None)
    yield rec
    assert rec == {"httpx": 0, "socket": 0}


def _fake_sdk(provider: str, body: str, sent: list, made: list):
    """A fake SDK class for `provider` whose create returns `body` in the SDK's own response type."""
    if provider == "openai":
        def create(**payload):
            sent.append(body)
            return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                     "choices": [{"index": 0, "finish_reason": "stop",
                                                  "message": {"role": "assistant", "content": body}}],
                                     "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})

        class FakeOpenAI:
            def __init__(self, **kw):
                made.append(kw)
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
        return FakeOpenAI

    def create(**payload):
        sent.append(body)
        return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                          "content": [{"type": "thinking", "thinking": "t", "signature": "sig"},
                                      {"type": "text", "text": body}],
                          "stop_reason": "end_turn", "stop_sequence": None,
                          "usage": {"input_tokens": 1, "output_tokens": 1}})

    class FakeAnthropic:
        def __init__(self, **kw):
            made.append(kw)
            self.messages = type("M", (), {"create": staticmethod(create)})()
    return FakeAnthropic


TRANSPORT = {"openai": oe.OpenAIExtractor, "anthropic": ae.AnthropicExtractor}


def _scratch(tmp_path, provider):
    """A scratch review for `provider` under its own directory: (db_path, spec_path, arm, paper id)."""
    root = tmp_path / provider
    root.mkdir()
    db = ReviewDatabase("u32b", data_root=root)
    db.add_papers([Citation(title="P1", source="pubmed", pmid="1")])
    [pid] = [r["id"] for r in db.get_papers_by_status("INGESTED")]
    seed_eligibility(db._conn, pid)
    write_parsed(db, pid, f"Paper {pid}.\n\n{OTHER_SNIPPET}\n\n{SNIPPET}\n", version=1)
    db._conn.commit(); db_path = Path(db.db_path); db.close()
    shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
    arm = next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)
    text = SPEC_PATH.read_text()
    assert text.count("enabled_arms: []") == 1
    spec_path = root / "spec.yaml"
    spec_path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
    return db_path, spec_path, arm, pid


def _patch_sdk(monkeypatch, provider, fake):
    monkeypatch.setattr(oe.openai if provider == "openai" else ae.anthropic,
                        "OpenAI" if provider == "openai" else "Anthropic", fake)


@pytest.fixture
def through(tmp_path, monkeypatch, no_network):
    """Returns `run(provider, response)`: one `run_arm` on a fresh scratch review, the transport real, its SDK
    class the fake. It returns what the store was handed for TARGET, the refusal if any, the sends, and the rows."""
    def run(provider, response):
        db_path, spec_path, arm, pid = _scratch(tmp_path, provider)
        sent, made, seen = [], [], {"handed": None, "refusal": None}

        class Probe(TRANSPORT[provider]):
            def __init__(self, *a, **k):
                k["api_key"] = "placeholder-not-a-credential"
                super().__init__(*a, **k)

            def store_result(self, **kw):
                # Recorded at the call; the store then runs unchanged.
                seen["handed"] = [copy.deepcopy(s) for s in kw["spans"] if s.get("field_name") == TARGET]
                try:
                    return super().store_result(**kw)
                except Exception as exc:
                    seen["refusal"] = tuple(code for name, code in getattr(exc, "offenders", ()) if name == TARGET) \
                        or (type(exc).__name__,)
                    raise

        _patch_sdk(monkeypatch, provider, _fake_sdk(provider, json.dumps(response), sent, made))
        monkeypatch.setitem(cli.EXTRACTORS, provider, Probe)
        cli.run_arm(arm, str(db_path), str(spec_path), None, None)
        assert made and all(kw.get("api_key") == "placeholder-not-a-credential" for kw in made)
        c = sqlite3.connect(db_path)
        try:
            n_ext = c.execute("SELECT COUNT(*) FROM cloud_extractions WHERE arm = ? AND paper_id = ?", (arm, pid)).fetchone()[0]
            span = c.execute("SELECT s.value, s.source_snippet, s.notes FROM cloud_evidence_spans s JOIN cloud_extractions e "
                             "ON e.id = s.cloud_extraction_id WHERE e.arm = ? AND e.paper_id = ? AND s.field_name = ?",
                             (arm, pid, TARGET)).fetchall()
            claim = c.execute("SELECT value, source_snippet FROM field_events WHERE arm = ? AND paper_id = ? AND field_name = ? "
                              "AND event_type = 'asserted'", (arm, pid, TARGET)).fetchall()
        finally:
            c.close()
        stored = {"anything_stored": n_ext > 0, "span": span, "claim": claim,
                  "refusal": None if n_ext else seen["refusal"], "sends": None if n_ext else len(sent)}
        return {"handed": seen["handed"], "stored": stored}
    return run


def _assert_equal_stored_values(through, body):
    response = _response(_bodies()[body])
    openai_run, anthropic_run = through("openai", response), through("anthropic", response)
    assert openai_run["stored"] == anthropic_run["stored"]
    return openai_run["stored"]


@pytest.mark.parametrize("body", ENTRY_BODIES)
def test_both_transports_store_the_same_response_identically(through, body):
    """Case 1, U32's acceptance test (INT-j12-19; R839(b)): one response body — an empty string, a JSON
    null, a normal value — driven through both transports yields equal stored values. A pin: green on the
    parent since U28, whose citation guard refuses an empty value on both transports."""
    stored = _assert_equal_stored_values(through, body)
    if body.startswith("A_"):
        assert stored == {"anything_stored": False, "span": [], "claim": [], "refusal": ("BLANK_VALUE",), "sends": 1}
    elif body.startswith("D_"):
        sentinel = _codebook().canonical_absence_sentinel
        assert stored == {"anything_stored": True, "span": [(sentinel, "", None)], "claim": [(sentinel, None)],
                          "refusal": None, "sends": None}
    else:
        assert stored == {"anything_stored": True, "span": [("40", SNIPPET, None)], "claim": [("40", SNIPPET)],
                          "refusal": None, "sends": None}


@pytest.mark.parametrize("body", NEIGHBOURS)
def test_2_the_neighbouring_bodies_are_stored_identically_too(through, body):
    """Case 2 (R839(b)): the same comparison for an empty string with no snippet key, a whitespace-only
    value and the sentinel given as a string. A pin."""
    stored = _assert_equal_stored_values(through, body)
    if body.startswith("B_"):
        assert stored["refusal"] == ("VALUE_WITHOUT_CITATION",) and stored["sends"] == 1 and not stored["anything_stored"]
    elif body.startswith("C_"):
        assert stored["refusal"] == ("BLANK_VALUE",) and stored["sends"] == 1 and not stored["anything_stored"]
    else:
        sentinel = _codebook().canonical_absence_sentinel
        assert stored["span"] == [(sentinel, "", None)] and stored["claim"] == [(sentinel, None)]


@pytest.mark.parametrize("body", ALL_BODIES)
def test_3_both_transports_hand_the_store_equal_spans(through, body):
    """Case 3 (R839(b)): for each body, the spans each transport hands to `store_result` are equal, key for
    key and value for value — recorded at the call, which then runs unchanged. Fail-first for the two
    empty-string bodies: on the parent the Anthropic transport hands on `value None` and a `notes` key."""
    response = _response(_bodies()[body])
    handed_openai, handed_anthropic = through("openai", response)["handed"], through("anthropic", response)["handed"]
    assert handed_openai is not None and len(handed_openai) == 1
    assert handed_anthropic == handed_openai


def test_4_the_anthropic_transport_returns_an_empty_value_as_the_parser_returns_it(tmp_path, monkeypatch, no_network):
    """Case 4 (R839(b)): the Anthropic transport's `extract_paper`, given a response whose one field holds
    an empty string, returns that span as the parser returns it — its value the empty string, and no
    "notes" key. Fail-first: on the parent the step made the value None and added the key."""
    db_path, spec_path, arm, pid = _scratch(tmp_path, "anthropic")
    response = _response(_bodies()["A_empty_string_with_a_snippet"])
    sent, made = [], []
    _patch_sdk(monkeypatch, "anthropic", _fake_sdk("anthropic", json.dumps(response), sent, made))
    ex = ae.AnthropicExtractor(str(db_path), str(spec_path), api_key="placeholder-not-a-credential", arm_name=arm)
    try:
        # U35 (R855(b)(1), (c)): a send is made only inside an open run that names the arm — opened as run_arm opens it.
        ex.run_id = rm.open_run(ex._conn, load_review_spec(spec_path), kind="extraction", stages=(),
                                codebook=load_codebook(db_path.parent / "extraction_codebook.yaml"),
                                cloud_arms=[arm], payload_description="test").run_id
        result = ex.extract_paper(pid, "Paper text.")
        parsed = ex.parse_response_to_spans(copy.deepcopy(response))
    finally:
        ex.close()
    assert len(sent) == 1 and len(made) == 1
    [span] = [s for s in result["spans"] if s["field_name"] == TARGET]
    assert span["value"] == ""
    assert "notes" not in span
    assert result["spans"] == parsed

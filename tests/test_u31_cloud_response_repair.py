"""U31 (INT-j12-18, INT-ak12-1; R828(c)–(i)): the cloud response parser stops writing a value the model
did not give, and the stored response is the response.

R828: (c) a span with no `value` key is dropped before validation, so its field reads missing and is
re-asked, and is never completed with the sentinel; an explicit null still yields the codebook's canonical
sentinel; (d) a list, a dict or a bool is dropped the same way, bool tested before any numeric test, and a
list of strings is not joined; (e) an int or a finite float keeps `str()`, a non-finite float is dropped;
(f) the two snippet patches stay — a missing `source_snippet` key becomes the empty string, and the snippet
beside an explicit null is cleared; (h) the parser works on a copy, so `extracted_data` holds the response
as received; (i) a response is not refused for being truncated.

Cases 1–7 drive `CloudExtractorBase.parse_response_to_spans` alone, in the manner of
`12aj_U31A/12aj_U31A.md` §7.12: a provider-less `CloudExtractorBase` on a `tmp_path` review, no transport,
no client. Cases 8–11 drive `scripts/run_cloud_extraction.run_arm` itself on a fresh scratch review (one
paper with an eligibility event and one recorded parsed text; the tracked codebook beside it; a spec copy
whose `enabled_arms` names the openai arm), in `12aj_U31A/fake_probe_u31a.py`'s manner: the transport is
the real `OpenAIExtractor` with a placeholder key, and its module's `openai.OpenAI` is a fake whose `create`
returns a response in the SDK's shape (`ChatCompletion`). No SDK client is constructed, and
`httpx.Client.send` and `socket.connect` are refusing recorders, asserted untouched. The sentinel is read
from the codebook, never written as a literal.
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
from openai.types.chat import ChatCompletion

from engine.cloud import openai_extractor as oe
from engine.cloud.base import CloudExtractorBase
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.completeness import MAX_COMPLETENESS_ATTEMPTS, check_completeness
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

#: The field whose span each case changes, and a second one for a second shape in the same response.
TARGET = "sample_size"
OTHER = "study_type"
SNIPPET = "Forty patients were enrolled."
OTHER_SNIPPET = "Snippet for study_type."


def _codebook():
    return load_codebook(CODEBOOK)


def _sentinel() -> str:
    return _codebook().canonical_absence_sentinel


def _fields(**spans) -> list[dict]:
    """The codebook's fields, one span each: OTHER a cited value, every other field the codebook's
    sentinel with an empty snippet. A keyword replaces that field's span with the dict given (its
    `field_name` added); `None` leaves the field out of the response."""
    cbk = _codebook()
    names = [f["name"] for f in cbk.fields]
    assert TARGET in names and OTHER in names
    out = []
    for tier in (1, 2, 3, 4):
        for f in cbk.fields_by_tier(tier):
            name = f["name"]
            if name in spans:
                if spans[name] is None:
                    continue
                out.append({"field_name": name, **spans[name]})
            elif name == OTHER:
                out.append({"field_name": name, "value": "Original Research", "source_snippet": OTHER_SNIPPET,
                            "confidence": 0.9, "tier": tier})
            else:
                out.append({"field_name": name, "value": cbk.canonical_absence_sentinel, "source_snippet": "",
                            "confidence": 0.9, "tier": tier})
    return out


def _tier(name: str) -> int:
    cbk = _codebook()
    return next(t for t in (1, 2, 3, 4) for f in cbk.fields_by_tier(t) if f["name"] == name)


def _span(**keys) -> dict:
    """A TARGET span's keys beside its field name: confidence and tier, and whatever the case gives."""
    return {"confidence": 0.9, "tier": _tier(TARGET), **keys}


def _of(spans, name):
    return [s for s in spans if s["field_name"] == name]


#: Case 1's response: complete but for TARGET's `value` key; the snippet is sent.
def _no_value_key() -> dict:
    return {"fields": _fields(**{TARGET: _span(source_snippet=SNIPPET)})}


@pytest.fixture
def parser(tmp_path):
    """A provider-less CloudExtractorBase on a tmp_path review: no arm, no transport, no SDK."""
    db = ReviewDatabase("u31b", data_root=tmp_path)
    db_path = Path(db.db_path)
    db.close()
    shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
    base = CloudExtractorBase(str(db_path), str(SPEC_PATH))
    yield base
    base.close()


# ── the entry's three statements (cases 1, 2 and 3) ──────────────────────────


def _statement_i(base):
    """(i) A span with no `value` key is not completed: no span of that field comes back, with the
    sentinel or with anything, and the completeness check names the field missing (R828(c))."""
    spans = base.parse_response_to_spans(_no_value_key())
    assert _of(spans, TARGET) == []
    assert not any(s["value"] == _sentinel() and s["field_name"] == TARGET for s in spans)
    check = check_completeness(spans, base.expected_fields)
    assert check.missing == (TARGET,)
    assert not check.complete


NON_SCALARS = [["40", "38"], ["40", 38, None], {"n": 40}, True, False]


def _statement_ii(base):
    """(ii) A list of strings, a mixed list, a dict, true and false are not repaired: no span of that
    field comes back — in particular neither `str()` of the value nor "1" or "0" (R828(d))."""
    for value in NON_SCALARS:
        spans = base.parse_response_to_spans({"fields": _fields(**{TARGET: _span(value=value, source_snippet=SNIPPET)})})
        assert _of(spans, TARGET) == [], value
        assert not any(s["value"] in (str(value), "1", "0") for s in spans if s["field_name"] == TARGET), value
        assert check_completeness(spans, base.expected_fields).missing == (TARGET,), value


def _statement_iii(base):
    """(iii) An explicit null with a snippet beside it yields the codebook's canonical sentinel, the
    snippet cleared (R828(c), (f))."""
    spans = base.parse_response_to_spans({"fields": _fields(**{TARGET: _span(value=None, source_snippet=SNIPPET)})})
    [span] = _of(spans, TARGET)
    assert span["value"] == _sentinel()
    assert span["source_snippet"] == ""
    assert check_completeness(spans, base.expected_fields).complete


def test_a_span_with_no_value_key_or_a_non_scalar_value_is_not_repaired(parser):
    """U31's acceptance test (INT-j12-18; `12aj_U31A/12aj_U31A.md` §7.12), the entry's three statements:
    a span with no value key is reported missing and never completed with the sentinel; a list, dict or
    bool is not stored as its `str()`; an explicit null still yields the canonical sentinel."""
    _statement_i(parser)
    _statement_ii(parser)
    _statement_iii(parser)


def test_1_a_span_with_no_value_key_is_dropped_and_its_field_reads_missing(parser):
    """Case 1 (R828(c)). A span with no value key, a snippet sent, in an otherwise complete response: no
    span of that field comes back, and check_completeness names the field missing."""
    _statement_i(parser)


def test_2_a_list_a_dict_or_a_bool_is_dropped_not_stored_as_its_repr(parser):
    """Case 2 (R828(d)). A list of strings, a mixed list, a dict, true and false, each as one field's
    value with a snippet beside it: no span of that field comes back."""
    _statement_ii(parser)


def test_3_an_explicit_null_yields_the_canonical_sentinel_with_the_snippet_cleared(parser):
    """Case 3 (R828(c), (f); a pin, green on the parent by construction). An explicit null with a
    snippet beside it: the codebook's canonical sentinel, the snippet cleared."""
    _statement_iii(parser)


@pytest.mark.parametrize("value", [40, 40.5])
def test_4_an_int_or_a_finite_float_keeps_its_str_and_its_snippet(parser, value):
    """Case 4 (R828(e); a pin). An int and a finite float: `str()` of each, the snippet kept."""
    spans = parser.parse_response_to_spans({"fields": _fields(**{TARGET: _span(value=value, source_snippet=SNIPPET)})})
    [span] = _of(spans, TARGET)
    assert span["value"] == str(value)
    assert span["source_snippet"] == SNIPPET
    assert check_completeness(spans, parser.expected_fields).complete


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")], ids=["nan", "inf", "-inf"])
def test_5_a_non_finite_float_is_dropped(parser, value):
    """Case 5 (R828(e)). A float that is NaN, positive infinity or negative infinity, given as a parsed
    object: no span of that field comes back."""
    spans = parser.parse_response_to_spans({"fields": _fields(**{TARGET: _span(value=value, source_snippet=SNIPPET)})})
    assert _of(spans, TARGET) == []
    assert check_completeness(spans, parser.expected_fields).missing == (TARGET,)


def test_6_a_string_value_with_no_snippet_key_comes_back_with_an_empty_snippet(parser):
    """Case 6 (R828(f); a pin). A string value with no source_snippet key: the span comes back with an
    empty snippet."""
    spans = parser.parse_response_to_spans({"fields": _fields(**{TARGET: _span(value="40")})})
    [span] = _of(spans, TARGET)
    assert span["value"] == "40"
    assert span["source_snippet"] == ""


def _five_shapes() -> dict:
    """One response holding a span with no value key, an explicit null with a snippet, a span with no
    source_snippet key, an int and a list — each on a field of its own."""
    cbk = _codebook()
    names = [f["name"] for f in cbk.fields if f["name"] not in (TARGET, OTHER)][:4]
    assert len(names) == 4
    t = {n: _tier(n) for n in names}
    return {"fields": _fields(**{
        TARGET: _span(source_snippet=SNIPPET),
        names[0]: {"value": None, "source_snippet": SNIPPET, "confidence": 0.9, "tier": t[names[0]]},
        names[1]: {"value": cbk.canonical_absence_sentinel, "confidence": 0.9, "tier": t[names[1]]},
        names[2]: {"value": 40, "source_snippet": SNIPPET, "confidence": 0.9, "tier": t[names[2]]},
        names[3]: {"value": ["40", "38"], "source_snippet": SNIPPET, "confidence": 0.9, "tier": t[names[3]]},
    })}


def test_7_the_object_given_to_the_parser_is_unchanged_by_it(parser):
    """Case 7 (R828(h)). The object given to the parser equals, after the call, a deep copy taken
    before it — for one response holding a span with no value key, an explicit null with a snippet, a
    span with no source_snippet key, an int and a list; and for a response the parser refuses whole (a
    span that fails validation, beside a null and a span with no source_snippet key)."""
    response = _five_shapes()
    before = copy.deepcopy(response)
    parser.parse_response_to_spans(response)
    assert response == before

    refused = {"fields": _fields(**{TARGET: _span(value=None, source_snippet=SNIPPET),
                                    OTHER: {"value": "Original Research", "confidence": 0.9, "tier": "not a tier"}})}
    before = copy.deepcopy(refused)
    assert parser.parse_response_to_spans(refused) == []
    assert refused == before


# ── through run_arm (cases 8–11) ─────────────────────────────────────────────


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
    yield rec
    assert rec == {"httpx": 0, "socket": 0}


@pytest.fixture
def arm_case(tmp_path, monkeypatch, no_network):
    """Returns `make(responses, finish="stop")`: builds the scratch review (one paper) and runs `run_arm`
    once. `responses` is the list of response objects the fake returns, one per send, the last repeated.
    It returns (what left run_arm, db_path, arm, paper id, spec_path, the texts sent back per send)."""
    def make(responses, finish="stop"):
        db = ReviewDatabase("u31b", data_root=tmp_path)
        db.add_papers([Citation(title="P1", source="pubmed", pmid="1")])
        [pid] = [r["id"] for r in db.get_papers_by_status("INGESTED")]
        seed_eligibility(db._conn, pid)
        write_parsed(db, pid, f"Paper {pid}.\n\n{OTHER_SNIPPET}\n\n{SNIPPET}\n", version=1)
        db._conn.commit(); db_path = Path(db.db_path); db.close()
        shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
        arm = next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == "openai")
        text = SPEC_PATH.read_text()
        assert text.count("enabled_arms: []") == 1
        spec_path = tmp_path / "spec.yaml"
        spec_path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
        bodies = [json.dumps(r) for r in responses]
        made, sent = [], []

        def create(**payload):
            body = bodies[min(len(sent), len(bodies) - 1)]
            sent.append(body)
            return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                     "choices": [{"index": 0, "finish_reason": finish,
                                                  "message": {"role": "assistant", "content": body}}],
                                     "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}})

        class FakeOpenAI:
            def __init__(self, **kw):
                made.append(kw)
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()

        class Probe(oe.OpenAIExtractor):
            def __init__(self, *a, **k):
                k["api_key"] = "placeholder-not-a-credential"
                super().__init__(*a, **k)

        monkeypatch.setattr(oe.openai, "OpenAI", FakeOpenAI)
        monkeypatch.setitem(cli.EXTRACTORS, "openai", Probe)
        try:
            cli.run_arm(arm, str(db_path), str(spec_path), None, None)
            left = None
        except BaseException as e:  # noqa: BLE001 — the case reports what left run_arm
            left = e
        assert made and all(kw.get("api_key") == "placeholder-not-a-credential" for kw in made)
        return left, db_path, arm, pid, spec_path, sent
    return make


def _rows(db_path, sql, *args):
    c = sqlite3.connect(db_path)
    try:
        return c.execute(sql, args).fetchall()
    finally:
        c.close()


def _stored(db_path, arm, pid) -> dict:
    q = lambda s: _rows(db_path, s, arm, pid)[0][0]
    return {"cloud_extractions": q("SELECT COUNT(*) FROM cloud_extractions WHERE arm = ? AND paper_id = ?"),
            "spans": q("SELECT COUNT(*) FROM cloud_evidence_spans s JOIN cloud_extractions e ON e.id = s.cloud_extraction_id "
                       "WHERE e.arm = ? AND e.paper_id = ?"),
            "field_events": q("SELECT COUNT(*) FROM field_events WHERE arm = ? AND paper_id = ?"),
            "claim_inputs": q("SELECT COUNT(*) FROM claim_inputs WHERE arm = ? AND paper_id = ?")}


NOTHING = {"cloud_extractions": 0, "spans": 0, "field_events": 0, "claim_inputs": 0}


def _span_row(db_path, arm, pid, name):
    return _rows(db_path, "SELECT s.value, s.source_snippet FROM cloud_evidence_spans s JOIN cloud_extractions e "
                          "ON e.id = s.cloud_extraction_id WHERE e.arm = ? AND e.paper_id = ? AND s.field_name = ?", arm, pid, name)


def _claims(db_path, arm, pid, name):
    return _rows(db_path, "SELECT value, source_snippet FROM field_events WHERE arm = ? AND paper_id = ? AND field_name = ? "
                          "AND event_type = 'asserted'", arm, pid, name)


def _pending(db_path, spec_path, arm):
    base = CloudExtractorBase(str(db_path), str(spec_path))
    try:
        return [p["paper_id"] for p in base.get_pending_papers(arm)]
    finally:
        base.close()


def test_8_a_response_that_never_gives_the_value_is_re_asked_and_nothing_is_stored(arm_case):
    """Case 8 (R828(c); I3). Through run_arm, every send returning case 1's response: nothing is stored
    for the paper, the paper is still pending, and the request was sent more than once — as many times
    as MAX_COMPLETENESS_ATTEMPTS, read from completeness.py."""
    left, db_path, arm, pid, spec_path, sent = arm_case([_no_value_key()])
    assert left is None
    assert _stored(db_path, arm, pid) == NOTHING
    assert _pending(db_path, spec_path, arm) == [pid]
    assert len(sent) > 1
    assert len(sent) == MAX_COMPLETENESS_ATTEMPTS


def test_9_a_second_complete_response_is_the_one_stored(arm_case):
    """Case 9 (R828(c)). Through run_arm, the first send returning case 1's response and the second a
    complete one: the paper is stored from the second, the stored value of that field is the second's,
    and there are two run_calls rows for the paper (the review's one paper)."""
    complete = {"fields": _fields(**{TARGET: _span(value="40", source_snippet=SNIPPET)})}
    left, db_path, arm, pid, spec_path, sent = arm_case([_no_value_key(), complete])
    assert left is None
    assert len(sent) == 2
    assert _stored(db_path, arm, pid)["cloud_extractions"] == 1
    assert _span_row(db_path, arm, pid, TARGET) == [("40", SNIPPET)]
    assert _claims(db_path, arm, pid, TARGET) == [("40", SNIPPET)]
    assert _rows(db_path, "SELECT COUNT(*) FROM run_calls")[0][0] == 2
    assert json.loads(_rows(db_path, "SELECT extracted_data FROM cloud_extractions WHERE arm = ? AND paper_id = ?",
                            arm, pid)[0][0]) == complete


def test_10_the_stored_extracted_data_is_the_response_as_received(arm_case):
    """Case 10 (R828(h); INT-ak12-1). Through run_arm, a storable response that holds an explicit null
    with a snippet and a sentinel span with no source_snippet key: the stored extracted_data, read back
    as JSON, equals the response as the fake returned it — the null still null with its snippet, the key
    still absent — while the spans table and the claims hold the sentinel and no snippet (the spans
    table the empty string; the claim NULL, the form `legacy_record` gives an empty snippet)."""
    cbk = _codebook()
    keyless = next(f["name"] for f in cbk.fields if f["name"] not in (TARGET, OTHER))
    response = {"fields": _fields(**{
        TARGET: _span(value=None, source_snippet=SNIPPET),
        keyless: {"value": cbk.canonical_absence_sentinel, "confidence": 0.9, "tier": _tier(keyless)}})}
    left, db_path, arm, pid, spec_path, sent = arm_case([response])
    assert left is None
    assert len(sent) == 1
    assert _stored(db_path, arm, pid)["cloud_extractions"] == 1
    data = json.loads(_rows(db_path, "SELECT extracted_data FROM cloud_extractions WHERE arm = ? AND paper_id = ?",
                            arm, pid)[0][0])
    assert data == json.loads(sent[0]) == response
    by_name = {s["field_name"]: s for s in data["fields"]}
    assert by_name[TARGET]["value"] is None and by_name[TARGET]["source_snippet"] == SNIPPET
    assert "source_snippet" not in by_name[keyless]
    sentinel = cbk.canonical_absence_sentinel
    for name in (TARGET, keyless):
        assert _span_row(db_path, arm, pid, name) == [(sentinel, "")]
        assert _claims(db_path, arm, pid, name) == [(sentinel, None)]


def test_11_a_whole_response_the_provider_calls_truncated_is_stored_as_now(arm_case):
    """Case 11 (R828(i); a pin). Through run_arm, a response whose text is whole and complete and whose
    finish the provider gives as truncated (`finish_reason: "length"`): it is stored, as now, its one
    run_calls row reading error / truncated."""
    left, db_path, arm, pid, spec_path, sent = arm_case([{"fields": _fields(**{TARGET: _span(value="40", source_snippet=SNIPPET)})}],
                                                        finish="length")
    assert left is None
    assert len(sent) == 1
    assert _stored(db_path, arm, pid)["cloud_extractions"] == 1
    assert _span_row(db_path, arm, pid, TARGET) == [("40", SNIPPET)]
    assert _rows(db_path, "SELECT outcome, outcome_detail FROM run_calls") == [("error", "truncated: finish_reason=length")]

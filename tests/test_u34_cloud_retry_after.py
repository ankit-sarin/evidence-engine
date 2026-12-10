"""U34 (INT-j12-32; R850(b), (c)): a rate-limit error's `retry-after` header never aborts a cloud run.

R850(b): a `retry-after` is usable when its text, with surrounding white space removed, is one or more
ASCII digits and its value is from 1 to 60 whole seconds; the wait is then that value. Everything else —
a fraction, a date, a word, zero, a negative value, a value above 60, an empty value, no header, an
exception that carries no response — falls back to the handler's own backoff, 30 * (2 ** attempt) seconds.
The rule lives once, in a helper of `CloudExtractorBase` that never raises on a header's text; both
transports' rate-limit clauses call it on every attempt, the third included; the rate-limit log line says
where the wait came from. Nothing else of the two loops changes: three attempts, a wait on the first two
only, the third attempt's failure of the paper.

Every case drives each transport's own `run()` through `scripts/run_cloud_extraction.run_arm` on a fresh
scratch review of three papers, in the manner of `tests/test_u33_cloud_max_cost.py` and
`12am_U34A/fake_probe_u34a.py`: each paper with an eligibility event and one recorded parsed text; the
tracked codebook beside it; a spec copy whose `enabled_arms` names the arm under test. Each transport is
the real class with a placeholder key; its module's SDK class is a fake whose create returns the SDK's own
response type, complete, or raises the pinned SDK's own `RateLimitError`, built as the SDK's
`_make_status_error` builds it — `RateLimitError(message, response=<httpx.Response>, body=None)` — around
an `httpx.Response(429, headers=…)` that carries the headers under test and is never sent. The fake counts
the calls made and the calls it raised. `time.sleep` in the transport module is a recorder, so nothing
waits and every value asked for is kept. No SDK client is constructed, and `httpx.Client.send` and
`socket.connect` are refusing recorders, asserted untouched for both providers.

"First attempt": the first paper's first call raises and every later call returns complete. "Third
attempt": the first paper's three calls all raise.
"""
from __future__ import annotations

import json
import logging
import shutil
import socket
import sqlite3
from pathlib import Path
from types import SimpleNamespace

import anthropic
import httpx
import openai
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
SDK = {"openai": openai, "anthropic": anthropic}
URL = {"openai": "https://fake.invalid/v1/chat/completions", "anthropic": "https://fake.invalid/v1/messages"}
LOGGER = {"openai": "engine.cloud.openai_extractor", "anthropic": "engine.cloud.anthropic_extractor"}
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
N_PAPERS = 3
# The header forms are the read-out's (12am_U34A/12am_U34A.md, Q2 and Q3), taken from what the pinned SDKs'
# own parser accepts — a fraction of a second, and an HTTP date in each of RFC 9110's three forms.
FRACTION = "1.5"
DATES = ("Wed, 21 Oct 2026 07:28:00 GMT", "Wednesday, 21-Oct-26 07:28:00 GMT", "Wed Oct 21 07:28:00 2026")
NON_INTEGER = (FRACTION, *DATES)
NO_RESPONSE = object()    # a RateLimitError whose response is None, built outside its constructor (H12)


def dict_headers(**headers):
    """A marker: build the error outside its constructor around a response whose headers are a plain dict."""
    return ("plain-dict", dict(headers))


def _complete_body() -> str:
    cbk = load_codebook(CODEBOOK)
    sentinel = cbk.canonical_absence_sentinel
    order = [f for tier in (1, 2, 3, 4) for f in cbk.fields_by_tier(tier)]

    def span(f):
        if f["name"] == "study_type":
            return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.",
                    "confidence": 0.9, "tier": f["tier"]}
        return {"field_name": f["name"], "value": sentinel, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}

    return json.dumps({"fields": [span(f) for f in order]})


def rate_limit_error(provider: str, headers):
    """The pinned SDK's own RateLimitError. `headers` is a dict for an `httpx.Response` (the SDK's own
    construction), NO_RESPONSE, or `dict_headers(...)`; the last two are objects the constructor refuses,
    built outside it as the read-out's probe built H12."""
    cls = SDK[provider].RateLimitError
    if headers is NO_RESPONSE or (isinstance(headers, tuple) and headers[0] == "plain-dict"):
        e = cls.__new__(cls)
        Exception.__init__(e, "rate limited (fake, built outside the constructor)")
        e.message, e.body = "rate limited (fake, built outside the constructor)", None
        e.response = None if headers is NO_RESPONSE else SimpleNamespace(status_code=429, headers=headers[1])
        return e
    response = httpx.Response(429, headers=headers, request=httpx.Request("POST", URL[provider]))
    return cls("rate limited (fake)", response=response, body=None)


class Seams:
    """One scratch review and the fakes' record: the script of each call, calls returned and raised,
    constructions, the waits asked for, and the two refusing network recorders."""

    def __init__(self, tmp_path: Path, monkeypatch):
        self.tmp = tmp_path
        self.returned = {p: 0 for p in PROVIDERS}
        self.raised = {p: 0 for p in PROVIDERS}
        self.constructed = {p: 0 for p in PROVIDERS}
        self.sleeps: list = []
        self.net = {"httpx_send": 0, "socket_connect": 0}
        self.stats: list = []
        self.real = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}
        self.body = _complete_body()
        self.script: list = []      # per call: the headers of a rate-limit error to raise; past its end, complete
        self.counter = [0]

        def refuse(kind):
            def f(*a, **k):
                self.net[kind] += 1
                raise RuntimeError("no network in this test")
            return f

        monkeypatch.setattr(httpx.Client, "send", refuse("httpx_send"))
        monkeypatch.setattr(socket.socket, "connect", refuse("socket_connect"))
        monkeypatch.setattr(oe.time, "sleep", lambda s: self.sleeps.append(s))   # oe.time is the time module: nothing waits
        monkeypatch.setattr(rm, "git_state", lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None))
        monkeypatch.setattr(oe.openai, "OpenAI", self._fake("openai"))
        monkeypatch.setattr(ae.anthropic, "Anthropic", self._fake("anthropic"))
        seams = self

        def probe_of(cls):
            class Probe(cls):
                def __init__(self, *a, **k):
                    k["api_key"] = "placeholder-not-a-credential"
                    super().__init__(*a, **k)

                def run(self, **kw):
                    stats = super().run(**kw)
                    seams.stats.append(dict(stats))
                    return stats
            return Probe

        monkeypatch.setitem(cli.EXTRACTORS, "openai", probe_of(oe.OpenAIExtractor))
        monkeypatch.setitem(cli.EXTRACTORS, "anthropic", probe_of(ae.AnthropicExtractor))

    def review(self, provider: str):
        d = self.tmp / "case"
        d.mkdir()
        db = ReviewDatabase("u34test", data_root=d)
        db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, N_PAPERS + 1)])
        pids = [r["id"] for r in db.get_papers_by_status("INGESTED")]
        for pid in pids:
            seed_eligibility(db._conn, pid)
            write_parsed(db, pid, PAPER_TEXT, version=1)
        db._conn.commit()
        db_path = Path(db.db_path)
        db.close()
        shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
        arm = next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)
        text = SPEC_PATH.read_text()
        assert text.count("enabled_arms: []") == 1
        spec_path = d / "spec.yaml"
        spec_path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
        return arm, db_path, spec_path, pids

    def _fake(self, provider: str):
        seams = self

        def create(**payload):
            k = seams.counter[0]
            seams.counter[0] += 1
            if k < len(seams.script):
                seams.raised[provider] += 1
                raise rate_limit_error(provider, seams.script[k])
            seams.returned[provider] += 1
            if provider == "openai":
                return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                         "choices": [{"index": 0, "finish_reason": "stop",
                                                      "message": {"role": "assistant", "content": seams.body}}],
                                         "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "total_tokens": 1100}})
            return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                              "content": [{"type": "thinking", "thinking": "t", "signature": "sig"},
                                          {"type": "text", "text": seams.body}],
                              "stop_reason": "end_turn", "stop_sequence": None,
                              "usage": {"input_tokens": 1000, "output_tokens": 100}})

        class Fake:
            def __init__(self, **kw):
                seams.constructed[provider] += 1
                if provider == "openai":
                    self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
                else:
                    self.messages = type("M", (), {"create": staticmethod(create)})()
        return Fake

    def run(self, provider: str, script: list):
        """One run_arm call under the fakes. Returns (what run() returned, the stored paper ids, the pending
        paper ids in order). An exception leaving run_arm is not caught: on the parent that is the red."""
        arm, db_path, spec_path, pids = self.review(provider)
        self.script = list(script)
        cli.run_arm(arm, str(db_path), str(spec_path), None, None)
        c = sqlite3.connect(db_path)
        try:
            stored = [r[0] for r in c.execute("SELECT paper_id FROM cloud_extractions WHERE arm = ? ORDER BY paper_id", (arm,))]
        finally:
            c.close()
        return self.stats[-1], stored, pids

    def no_network(self, provider: str) -> bool:
        other = next(p for p in PROVIDERS if p != provider)
        return (self.net == {"httpx_send": 0, "socket_connect": 0}
                and openai.OpenAI is not self.real["openai"] and anthropic.Anthropic is not self.real["anthropic"]
                and self.constructed[provider] == 1 and self.constructed[other] == 0
                and self.returned[other] == 0 and self.raised[other] == 0)


@pytest.fixture()
def seams(tmp_path, monkeypatch):
    return Seams(tmp_path, monkeypatch)


# ── 1. the entry's test ──────────────────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("value", NON_INTEGER)
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_non_integer_retry_after_falls_back_to_backoff(provider, value, seams):
    """Case 1 (R850(b)(1), (c)): a rate-limit error whose `retry-after` is `1.5`, or an HTTP date in each of
    the three forms, on the first attempt. The run does not raise; the wait asked for is the backoff, 30;
    the first paper is extracted on the next call; all three papers are stored; `calls_raised` equals the
    fake's count of raised calls."""
    stats, stored, pids = seams.run(provider, [{"retry-after": value}])
    assert seams.sleeps == [30]
    assert stored == pids and stats["extracted"] == 3 and stats["failed"] == 0
    assert seams.raised[provider] == 1 and stats["calls_raised"] == seams.raised[provider]
    assert seams.returned[provider] == 3 and stats["calls_returned"] == 3
    assert seams.no_network(provider)


# ── 2. the same values on the third attempt ──────────────────────────────────────────────────────────────
@pytest.mark.parametrize("value", NON_INTEGER)
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_non_integer_retry_after_on_the_third_attempt_fails_the_paper_and_not_the_run(provider, value, seams):
    """Case 2 (R850(b)(4)): the first paper's three calls all raise a rate-limit error carrying the header.
    The helper is called on the third attempt too, where no wait follows, and does not raise: the waits
    asked for are the backoff's [30, 60]; the first paper is counted failed with nothing stored; the second
    and third papers are stored."""
    stats, stored, pids = seams.run(provider, [{"retry-after": value}] * 3)
    assert seams.sleeps == [30, 60]
    assert stats["failed"] == 1 and stats["extracted"] == 2
    assert stored == pids[1:]
    assert seams.raised[provider] == 3 and stats["calls_raised"] == 3
    assert seams.no_network(provider)


# ── 3. values that are not usable ────────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("value", ["soon", "-1", "0", "61", "9999999999", "9" * 5000])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_retry_after_that_is_not_usable_falls_back_to_backoff(provider, value, seams):
    """Case 3 (R850(b)(2)): a word, a negative value, zero, a value above 60 and a ten-digit value, on the
    first attempt: the run does not raise and the wait asked for is the backoff, 30 — zero is no longer an
    immediate retry and a long wait is not taken as sent. The last value, five thousand digits, is this
    file's addition: the conversion raises for no header text of any length (Python's own `int()` refuses a
    digit string that long)."""
    stats, stored, pids = seams.run(provider, [{"retry-after": value}])
    assert seams.sleeps == [30]
    assert stored == pids and stats["extracted"] == 3 and stats["failed"] == 0
    assert seams.no_network(provider)


# ── 4. pins: green on the parent and after ───────────────────────────────────────────────────────────────
PINS = [
    ("45", {"retry-after": "45"}, [45]),
    ("1", {"retry-after": "1"}, [1]),
    ("60", {"retry-after": "60"}, [60]),
    ("Retry-After-45", {"Retry-After": "45"}, [45]),
    ("surrounding-white-space", {"retry-after": " 45 "}, [45]),     # this file's addition (R850(b)(2)'s own words)
    ("leading-zeros", {"retry-after": "0045"}, [45]),               # this file's addition: digits whose value is 45
    ("empty", {"retry-after": ""}, [30]),
    ("no-header", {}, [30]),
    ("retry-after-ms-only", {"retry-after-ms": "1500"}, [30]),
    ("response-None", NO_RESPONSE, [30]),
    ("plain-dict-45", dict_headers(**{"retry-after": "45"}), [45]),
]


@pytest.mark.parametrize("label,headers,waits", PINS, ids=[p[0] for p in PINS])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_usable_retry_after_is_waited_for_and_no_header_takes_the_backoff(provider, label, headers, waits, seams):
    """Case 4, pins (R736(c); R850(b)(2)): a whole number of seconds from 1 to 60 is the wait — 45, 1, 60,
    under the name `Retry-After`, and from a plain dict of headers; an empty value, no header, a response
    carrying only `retry-after-ms`, and an error whose response is None each take the backoff, 30. The run
    returns and every paper is stored."""
    stats, stored, pids = seams.run(provider, [headers])
    assert seams.sleeps == waits
    assert stored == pids and stats["extracted"] == 3 and stats["failed"] == 0
    assert seams.no_network(provider)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_three_rate_limit_errors_with_no_header_fail_the_paper_after_30_and_60(provider, seams):
    """Case 4, pin (R850(b), "Nothing else of the two loops changes"): no header on all three attempts gives
    the waits [30, 60], the first paper failed with nothing stored, and the other papers stored."""
    stats, stored, pids = seams.run(provider, [{}] * 3)
    assert seams.sleeps == [30, 60]
    assert stats["failed"] == 1 and stats["extracted"] == 2 and stored == pids[1:]
    assert seams.no_network(provider)


# ── 5. the log line ──────────────────────────────────────────────────────────────────────────────────────
LINES = [
    ("header-45", {"retry-after": "45"}, "waiting 45s (retry-after header)"),
    ("no-header", {}, "waiting 30s (backoff: no retry-after header)"),
    ("soon", {"retry-after": "soon"}, "waiting 30s (backoff: retry-after header not usable: 'soon')"),
]


@pytest.mark.parametrize("label,headers,tail", LINES, ids=[x[0] for x in LINES])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_the_rate_limit_log_line_says_where_the_wait_came_from(provider, label, headers, tail, seams, caplog):
    """Case 5 (R850(b)(5)): on the first attempt the rate-limit line is logged once and ends with its
    source in brackets — the header; the backoff because no header was sent; or the backoff because the
    header was not usable, with the header's text as received."""
    caplog.set_level(logging.INFO, logger=LOGGER[provider])
    stats, stored, pids = seams.run(provider, [headers])
    lines = [r.getMessage() for r in caplog.records if r.name == LOGGER[provider] and "rate limited (attempt" in r.getMessage()]
    assert lines == [f"Paper {pids[0]}: rate limited (attempt 1/3) — {tail}"]
    assert stored == pids
    assert seams.no_network(provider)

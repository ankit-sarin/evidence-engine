"""U33 (INT-j12-31; R843(b), (c)): `--max-cost` counts every paid attempt.

R843(b): a cloud run keeps a paid figure — the cost of every provider call that returned, whatever became
of the response — and makes no provider call once that figure is greater than the ceiling; calls that
raise are counted and not priced; a ceiling not above zero is refused; the figure is per arm and per
invocation; `run()` returns `paid_cost`, `calls_returned` and `calls_raised` beside its present keys and
prints one line stating them when it ends; nothing new is stored, and the `--progress` line names its
figure as the stored extractions' cost.

Every case drives each transport's own `run()` through `scripts/run_cloud_extraction.run_arm` (case 6:
`run()` directly and the script's `main`; case 10: `show_progress`) on a fresh scratch review, in the
manner of `tests/test_u32_cloud_transports_agree.py` and `12al_U33A/fake_probe_u33a.py`: several papers,
each with an eligibility event and one recorded parsed text; the tracked codebook beside it; a spec copy
whose `enabled_arms` names the arm(s) under test and whose two cloud price lines are rewritten to 1.00 /
1.00 per million. Each transport is the real class with a placeholder key; its module's SDK class is a
fake whose create returns the SDK's own response type with one fixed usage (1,000,000 input tokens, no
output tokens), so every call that returns costs $1.00 by the transport's own formula, or raises one of
the SDK's own error classes built on an `httpx.Response` that is never sent. The fake counts the calls
made and the calls it raised. `time.sleep` is a recorder, so nothing waits. No SDK client is constructed,
and `httpx.Client.send` and `socket.connect` are refusing recorders, asserted untouched for both providers.
"""
from __future__ import annotations

import json
import math
import shutil
import socket
import sqlite3
import sys
from pathlib import Path

import anthropic
import httpx
import openai
import pytest
from anthropic.types import Message
from openai.types.chat import ChatCompletion

from engine.cloud import anthropic_extractor as ae
from engine.cloud import openai_extractor as oe
from engine.cloud.base import CloudExtractorBase
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.extraction_telemetry import read_calls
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
SNIPPET = "Forty patients were enrolled."
PAPER_TEXT = f"A paper.\n\nSnippet for study_type.\n\n{SNIPPET}\n"
IN_TOK, OUT_TOK = 1_000_000, 0
CALL_COST = 1.0          # 1,000,000 input tokens at 1.00 per million, by each transport's own formula
BETWEEN_ONE_AND_TWO = 1.5  # a ceiling between one call's cost and two
CEILING_LINE = "Cost ceiling $1.50 exceeded — stopping"


def _bodies() -> dict:
    cbk = load_codebook(CODEBOOK)
    sentinel = cbk.canonical_absence_sentinel
    order = [f for tier in (1, 2, 3, 4) for f in cbk.fields_by_tier(tier)]

    def span(f):
        if f["name"] == "study_type":
            return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.",
                    "confidence": 0.9, "tier": f["tier"]}
        return {"field_name": f["name"], "value": sentinel, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}

    complete = {"fields": [span(f) for f in order]}
    incomplete = {"fields": [span(f) for f in order if f["name"] != TARGET]}
    emptyval = {"fields": [({"field_name": TARGET, "value": "", "source_snippet": SNIPPET, "confidence": 0.9, "tier": f["tier"]}
                            if f["name"] == TARGET else span(f)) for f in order]}
    return {"complete": json.dumps(complete), "incomplete": json.dumps(incomplete), "emptyval": json.dumps(emptyval),
            "notjson": "this is not JSON", "truncated": json.dumps(complete)[:200], "refused": None}


class Seams:
    """One scratch review and the fakes' record: calls returned and raised per provider, constructions,
    sleeps asked for, and the two refusing network recorders."""

    def __init__(self, tmp_path: Path, monkeypatch):
        self.tmp, self.mp = tmp_path, monkeypatch
        self.returned = {p: 0 for p in PROVIDERS}
        self.raised = {p: 0 for p in PROVIDERS}
        self.unreadable = {p: 0 for p in PROVIDERS}
        self.constructed = {p: 0 for p in PROVIDERS}
        self.sleeps: list = []
        self.net = {"httpx_send": 0, "socket_connect": 0}
        self.stats: list = []
        self.real = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}
        self.bodies = _bodies()
        self.pattern: list = ["complete"]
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
        monkeypatch.setattr(oe.openai, "OpenAI", self._fake_openai())
        monkeypatch.setattr(ae.anthropic, "Anthropic", self._fake_anthropic())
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

        self.probe = {"openai": probe_of(oe.OpenAIExtractor), "anthropic": probe_of(ae.AnthropicExtractor)}
        monkeypatch.setitem(cli.EXTRACTORS, "openai", self.probe["openai"])
        monkeypatch.setitem(cli.EXTRACTORS, "anthropic", self.probe["anthropic"])

    # -- the scratch review
    def review(self, providers, n_papers: int):
        d = self.tmp / f"case_{len(list(self.tmp.iterdir()))}"
        d.mkdir()
        db = ReviewDatabase("u33test", data_root=d)
        db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, n_papers + 1)])
        pids = [r["id"] for r in db.get_papers_by_status("INGESTED")]
        for pid in pids:
            seed_eligibility(db._conn, pid)
            write_parsed(db, pid, PAPER_TEXT, version=1)
        db._conn.commit()
        db_path = Path(db.db_path)
        db.close()
        shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
        spec = load_review_spec(SPEC_PATH)
        arms = [next(a.name for a in spec.arms if a.provider == p) for p in providers]
        text = SPEC_PATH.read_text()
        assert text.count("enabled_arms: []") == 1
        text = text.replace("enabled_arms: []", f"enabled_arms: [{', '.join(arms)}]")
        for a in spec.arms:
            if a.provider in PROVIDERS:
                old = next(l for l in text.splitlines() if l.strip().startswith(f"{a.name}: {{input_per_m"))
                text = text.replace(old, f"    {a.name}: {{input_per_m: 1.0, output_per_m: 1.0}}")
        spec_path = d / "spec.yaml"
        spec_path.write_text(text)
        return arms, db_path, spec_path, pids

    # -- the fakes
    def _behave(self, provider: str):
        kind = self.pattern[self.counter[0] % len(self.pattern)]
        self.counter[0] += 1
        url = "https://fake.invalid/v1"
        if kind in ("raise", "ratelimit", "auth", "interrupt"):
            self.raised[provider] += 1
            if kind == "raise":
                raise RuntimeError("generic provider error (fake)")
            if kind == "interrupt":
                raise KeyboardInterrupt()
            sdk = openai if provider == "openai" else anthropic
            cls, code = (sdk.RateLimitError, 429) if kind == "ratelimit" else (sdk.AuthenticationError, 401)
            raise cls(f"{kind} (fake)", response=httpx.Response(code, request=httpx.Request("POST", url)), body=None)
        if kind == "unreadable":
            self.unreadable[provider] += 1   # the provider returned something; the transport cannot read it
            return kind, None
        self.returned[provider] += 1
        return kind, self.bodies[kind]

    def _fake_openai(self):
        seams = self

        def create(**payload):
            kind, content = seams._behave("openai")
            if kind == "unreadable":
                return "response"   # not a ChatCompletion: read_response raises AttributeError
            finish = {"truncated": "length", "refused": "content_filter"}.get(kind, "stop")
            return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                     "choices": [{"index": 0, "finish_reason": finish, "message": {"role": "assistant", "content": content}}],
                                     "usage": {"prompt_tokens": IN_TOK, "completion_tokens": OUT_TOK, "total_tokens": IN_TOK + OUT_TOK}})

        class FakeOpenAI:
            def __init__(self, **kw):
                seams.constructed["openai"] += 1
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
        return FakeOpenAI

    def _fake_anthropic(self):
        seams = self

        def create(**payload):
            kind, content = seams._behave("anthropic")
            if kind == "unreadable":
                return "response"   # not a Message: read_response raises AttributeError
            stop = {"truncated": "max_tokens", "refused": "refusal"}.get(kind, "end_turn")
            blocks = [{"type": "thinking", "thinking": "t", "signature": "sig"}]
            if content is not None:
                blocks.append({"type": "text", "text": content})
            return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"], "content": blocks,
                              "stop_reason": stop, "stop_sequence": None, "usage": {"input_tokens": IN_TOK, "output_tokens": OUT_TOK}})

        class FakeAnthropic:
            def __init__(self, **kw):
                seams.constructed["anthropic"] += 1
                self.messages = type("M", (), {"create": staticmethod(create)})()
        return FakeAnthropic

    # -- driving and reading
    def run_arm(self, arm, db_path, spec_path, pattern, max_cost, *, fresh_counter=True):
        self.pattern = pattern
        if fresh_counter:
            self.counter = [0]
        self.stats.clear()
        cli.run_arm(arm, str(db_path), str(spec_path), None, max_cost)
        return self.stats[-1]

    def calls(self, provider):
        return self.returned[provider] + self.raised[provider]

    def no_network(self):
        """No SDK client was constructed and nothing reached the network, for both providers."""
        assert self.net == {"httpx_send": 0, "socket_connect": 0}
        assert openai.OpenAI is not self.real["openai"] and anthropic.Anthropic is not self.real["anthropic"]
        return True


def _db(db_path, sql, *params):
    c = sqlite3.connect(db_path)
    try:
        return c.execute(sql, params).fetchall()
    finally:
        c.close()


def _stored(db_path, arm):
    return _db(db_path, "SELECT paper_id, cost_usd FROM cloud_extractions WHERE arm = ? ORDER BY paper_id", arm)


def _reached(db_path):
    return [r[0] for r in _db(db_path, "SELECT DISTINCT paper_id FROM run_calls ORDER BY paper_id")]


def _pending(provider, seams, db_path, spec_path, arm):
    ex = seams.probe[provider](str(db_path), str(spec_path), arm_name=arm)
    try:
        return [p["paper_id"] for p in ex.get_pending_papers(arm)]
    finally:
        ex.close()


@pytest.fixture
def seams(tmp_path, monkeypatch):
    return Seams(tmp_path, monkeypatch)


# ── 1. the entry's acceptance test ───────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("provider", PROVIDERS)
def test_max_cost_counts_every_paid_attempt(provider, seams, capsys):
    """Case 1, the entry's test (R843(b)(1), (3), (4); R843(c)): every response incomplete at a fixed cost,
    three papers, a ceiling between one call's cost and two. The run makes two calls and no third; the
    returned paid figure equals the sum over every call made; the ceiling line is printed once; the first
    paper has nothing stored, is still pending and is not counted failed; the second and third papers are
    not reached; the last telemetry row's outcome is incomplete_ceiling."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, ["incomplete"], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert seams.calls(provider) == 2 and seams.raised[provider] == 0
    assert stats["paid_cost"] == seams.calls(provider) * CALL_COST == 2.0
    assert stats["calls_returned"] == 2
    assert out.count(CEILING_LINE) == 1
    assert _stored(db_path, arm) == []
    assert stats["failed"] == 0 and stats["extracted"] == 0 and stats["total_cost"] == 0.0
    assert _pending(provider, seams, db_path, spec_path, arm) == pids      # the first paper is still pending
    assert _reached(db_path) == [pids[0]]                                  # the second and third were not reached
    rows = read_calls(db_path.parent)
    assert [r["outcome"] for r in rows] == ["incomplete_retry", "incomplete_ceiling"]
    assert seams.no_network()


# ── 2. a complete result that passes the ceiling is stored, then the run stops ───────────────────────────
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_complete_result_that_passes_the_ceiling_is_stored_and_the_run_then_stops(provider, seams, capsys):
    """Case 2 (R843(b)(3), (7)): incomplete then complete, a ceiling between one call's cost and two. Two
    calls; the first paper stored; paid is two calls' cost and total_cost one call's; no third call."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, ["incomplete", "complete"], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert seams.calls(provider) == 2
    assert _stored(db_path, arm) == [(pids[0], CALL_COST)]
    assert stats["paid_cost"] == 2 * CALL_COST and stats["total_cost"] == CALL_COST
    assert stats["extracted"] == 1 and stats["failed"] == 0
    assert out.count(CEILING_LINE) == 1
    assert seams.no_network()


# ── 3. a refusal at the store counts and stops ───────────────────────────────────────────────────────────
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_response_the_store_refuses_is_paid_for_and_stops_the_run(provider, seams, capsys):
    """Case 3 (R843(b)(1), (3)): every response complete but refused at the store (an empty value), a
    ceiling between one call's cost and two. Two calls; two papers failed; nothing stored; paid is two
    calls' cost; no third call."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, ["emptyval"], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert seams.calls(provider) == 2
    assert stats["failed"] == 2 and stats["extracted"] == 0
    assert _stored(db_path, arm) == []
    assert stats["paid_cost"] == 2 * CALL_COST and stats["total_cost"] == 0.0
    assert out.count(CEILING_LINE) == 1
    assert seams.no_network()


# ── 4. truncated, refused, not JSON ──────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("kind", ["truncated", "refused", "notjson"])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_truncated_refused_or_unparsed_response_counts_as_an_incomplete_one_does(provider, kind, seams, capsys):
    """Case 4 (R843(b)(1)): a truncated response, a refused one and one that is not JSON, each as the
    provider marks it, count as case 1's responses do: the same two calls and the same stop."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, [kind], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert seams.calls(provider) == 2
    assert stats["paid_cost"] == 2 * CALL_COST and stats["calls_returned"] == 2
    assert stats["failed"] == 0 and _stored(db_path, arm) == []
    assert _reached(db_path) == [pids[0]]
    assert out.count(CEILING_LINE) == 1
    assert [r["outcome"] for r in read_calls(db_path.parent)] == ["incomplete_retry", "incomplete_ceiling"]
    assert seams.no_network()


# ── 5. raised calls ──────────────────────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("kind", ["raise", "ratelimit"])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_raised_call_is_counted_and_not_priced(provider, kind, seams, capsys):
    """Case 5 (R843(b)(2)): a generic error, or the SDK's own rate-limit error, then a complete response.
    The count of raised calls equals the fake's; paid equals the returned calls' cost and holds nothing
    for a raised one; with a ceiling between one call's cost and two the run stops after the second
    stored paper. The waits the loops ask for are recorded and not waited."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, [kind, "complete"], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert seams.raised[provider] == 2 and seams.returned[provider] == 2
    assert stats["calls_raised"] == seams.raised[provider]
    assert stats["calls_returned"] == seams.returned[provider]
    assert stats["paid_cost"] == seams.returned[provider] * CALL_COST
    assert [p for p, _ in _stored(db_path, arm)] == pids[:2] and stats["extracted"] == 2
    assert out.count(CEILING_LINE) == 1
    assert len(seams.sleeps) == 2
    assert seams.no_network()


@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_returned_response_the_transport_cannot_read_is_counted_with_the_raised_calls(provider, seams):
    """Case 5b (R844(d)): a returned object the transport's accessor cannot read, inside a run, in the manner of
    tests/test_u29_cloud_call_record.py::test_an_unreadable_response_is_an_error_row_and_raises — a call that
    may have been paid and whose cost the run does not know. It is counted with the raised calls: after it
    calls_raised has gone up by one, and paid_cost and calls_returned hold nothing for it (the complete
    response that follows is the one returned call). send's row for it is what U29 asserts: error, no
    digest, `AttributeError: <message>`."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 1)
    stats = seams.run_arm(arm, db_path, spec_path, ["unreadable", "complete"], None)
    assert seams.unreadable[provider] == 1 and seams.returned[provider] == 1 and seams.raised[provider] == 0
    assert stats["calls_raised"] == 1
    assert stats["calls_returned"] == 1 and stats["paid_cost"] == CALL_COST
    rows = _db(db_path, "SELECT outcome, response_digest, outcome_detail FROM run_calls ORDER BY call_id")
    assert [r[0] for r in rows] == ["error", "completed"]
    assert rows[0][1] is None and rows[0][2].startswith("AttributeError: ")
    assert [p for p, _ in _stored(db_path, arm)] == pids
    assert seams.no_network()


# ── 6. a ceiling not above zero ──────────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("ceiling", [0, 0.0, -1.0, math.nan])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_run_refuses_a_ceiling_that_is_not_above_zero(provider, ceiling, seams):
    """Case 6 (R843(b)(5)): run() given 0, a negative value or a NaN raises before any provider call: the
    fake's count is zero and nothing is stored."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 2)
    ex = seams.probe[provider](str(db_path), str(spec_path), arm_name=arm)
    try:
        with pytest.raises(ValueError):
            ex.run(max_cost_usd=ceiling)
    finally:
        ex.close()
    assert seams.calls(provider) == 0
    assert _stored(db_path, arm) == []
    assert seams.no_network()


@pytest.mark.parametrize("value", ["0", "-1", "nan"])
def test_the_script_refuses_a_ceiling_that_is_not_above_zero(value, seams, monkeypatch, capsys):
    """Case 6 (R843(b)(5)): the script given --max-cost 0 (or a negative value, or a NaN) exits 2 at its
    argument, before any spec is loaded and before any database or run is opened."""
    opened = []
    monkeypatch.setattr(cli, "load_spec_for", lambda *a, **k: opened.append("spec"))
    monkeypatch.setattr(cli, "run_arm", lambda *a, **k: opened.append("run_arm"))
    monkeypatch.setattr(cli, "show_progress", lambda *a, **k: opened.append("progress"))
    monkeypatch.setattr(sys, "argv", ["run_cloud_extraction.py", "--review", "u33test", "--arm", "x", f"--max-cost={value}"])
    with pytest.raises(SystemExit) as ei:
        cli.main()
    assert ei.value.code == 2
    assert opened == []
    assert seams.calls("openai") == 0 and seams.calls("anthropic") == 0
    assert seams.no_network()


# ── 7. the report ────────────────────────────────────────────────────────────────────────────────────────
def _report_line(arm, paid, returned, raised, stored_cost):
    return (f"{arm}: paid ${paid:.2f} over {returned} returned call(s); {raised} call(s) raised, cost not known; "
            f"stored extractions' cost ${stored_cost:.2f}")


@pytest.mark.parametrize("provider", PROVIDERS)
def test_the_report_line_is_printed_when_run_returns(provider, seams, capsys):
    """Case 7 (R843(b)(7)): when run() returns, the one line stating the paid figure, the returned calls,
    the raised calls and the stored extractions' cost is printed, and run() returns the three figures."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, ["incomplete", "complete"], BETWEEN_ONE_AND_TWO)
    out = capsys.readouterr().out
    assert (stats["paid_cost"], stats["calls_returned"], stats["calls_raised"]) == (2.0, 2, 0)
    assert out.count(_report_line(arm, 2.0, 2, 0, 1.0)) == 1
    assert seams.no_network()


@pytest.mark.parametrize("ending", ["auth", "interrupt"])
@pytest.mark.parametrize("provider", PROVIDERS)
def test_the_report_line_is_printed_when_run_does_not_return(provider, ending, seams, capsys):
    """Case 7 (R843(b)(7)): the line is also printed when run() ends by an exception — the SDK's own
    authentication error, and an interrupt, each raised by the fake after one returned call — and the
    exception still propagates unchanged."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    sdk = openai if provider == "openai" else anthropic
    expected = sdk.AuthenticationError if ending == "auth" else KeyboardInterrupt
    seams.pattern, seams.counter = ["incomplete", ending], [0]
    with pytest.raises(expected) as ei:
        cli.run_arm(arm, str(db_path), str(spec_path), None, None)
    out = capsys.readouterr().out
    assert type(ei.value) is expected
    assert seams.returned[provider] == 1 and seams.raised[provider] == 1
    assert out.count(_report_line(arm, 1.0, 1, 1, 0.0)) == 1
    assert _stored(db_path, arm) == []
    assert seams.no_network()


# ── 8. a pin: no ceiling ─────────────────────────────────────────────────────────────────────────────────
@pytest.mark.parametrize("provider", PROVIDERS)
def test_with_no_ceiling_every_paper_is_reached_and_stored_as_before(provider, seams):
    """Case 8, a pin (R736(c); R843(b)(5): no ceiling is None, as now): with max_cost None every paper is
    reached and stored, and extracted, failed and total_cost are what the parent returns. The new keys
    are not read here."""
    (arm,), db_path, spec_path, pids = seams.review([provider], 3)
    stats = seams.run_arm(arm, db_path, spec_path, ["complete"], None)
    assert seams.calls(provider) == 3
    assert _stored(db_path, arm) == [(p, CALL_COST) for p in pids]
    assert (stats["extracted"], stats["failed"], stats["total_cost"]) == (3, 0, 3.0)
    assert seams.no_network()


# ── 9. a pin: per arm ────────────────────────────────────────────────────────────────────────────────────
def test_the_ceiling_is_per_arm_of_one_invocation(seams):
    """Case 9, a pin (R736(c); R843(b)(6)): two arms in one invocation through the script's run_arm, each
    complete at its first attempt with a ceiling between one call's cost and two: each arm makes two
    calls. The new keys are not read here."""
    arms, db_path, spec_path, pids = seams.review(list(PROVIDERS), 3)
    for provider, arm in zip(PROVIDERS, arms):
        seams.run_arm(arm, db_path, spec_path, ["complete"], BETWEEN_ONE_AND_TWO)
        assert seams.calls(provider) == 2
        assert [p for p, _ in _stored(db_path, arm)] == pids[:2]
    assert seams.no_network()


# ── 10. the progress line ────────────────────────────────────────────────────────────────────────────────
def test_the_progress_line_names_its_figure_as_the_stored_extractions_cost(seams, capsys):
    """Case 10 (R843(b)(8)): show_progress prints the stored figure followed by "cost of stored
    extractions (not total spend)" and does not print "spent"."""
    (arm,), db_path, spec_path, pids = seams.review(["openai"], 2)
    seams.run_arm(arm, db_path, spec_path, ["complete"], None)
    capsys.readouterr()
    cli.show_progress(str(db_path), str(spec_path))
    out = capsys.readouterr().out
    line = next(l for l in out.splitlines() if l.startswith(f"{arm}:"))
    assert line.endswith("$2.00 cost of stored extractions (not total spend)")
    assert "spent" not in out
    assert seams.no_network()

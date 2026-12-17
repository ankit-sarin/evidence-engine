"""U35 (INT-j12-33; R855(b), (c), (d); R856(b); R857(b)): opt-in and the manifest are enforced by the extractor classes.

Seams: tests/test_u29_cloud_call_record.py's and 12an_U35A/fake_probe_u35a.py's. Every database is a scratch `ReviewDatabase` under
tmp_path, built by the engine's own migrations, under the tracked review id (when U35 landed the prompt's codebook was read from
data/<review_id>/, the read-out's §7.8; since U36, R862(b)(1), from beside the database) with the tracked codebook copied beside it
and a spec copy whose `enabled_arms` the case sets. The transport classes are the real ones, with a placeholder key handed in;
`openai.OpenAI` and `anthropic.Anthropic` are fakes that count their constructions
and their calls and answer in the pinned SDKs' own response types; `os` in each transport module is a proxy that answers for the two
provider key names itself and records the ask, so the process's environment is never read for either; `httpx.Client.send` and
`socket.socket.connect` are refusing recorders; `rm.git_state` is patched clean except where a case says dirty. The `bench` fixture
asserts at teardown, for both providers: no real client constructed, no httpx send, no socket connect, neither key name in the environment.

"Refused" means `rm.CloudSendOutsideRun` is raised and the fake's call count is 0. Cases, by the 12an-U35B brief's 2c numbering
(15 and 16 from its two resumes); the pins (green on the parent and after) are 5, 7, 9, 12, 14, 15 and 16:
   1  the entry's test: an arm not enabled, no run — run(), extract_paper and extract_with_completeness refused, nothing written
   2  the same with the arm enabled and no run
   3  a run id set by hand: no row; a closed run; an open run of the other arm; an open run with no cloud arm
   4  inside run(): the refusal ends the run at once
   5  pin: run_arm with the arm enabled, two papers
   6  run_arm on a dirty tree, and for an arm not enabled: refused before an extractor exists
   7  pin: open_run's DirtyTree and CloudArmNotEnabled, class and message
   8  show_progress, dry_run and main's two flags on a missing path, a database without the cloud tables, and the older shape
   9  pin: what the two read paths print on a fresh database
  10  the two read paths open one read-only connection and build no class
  11  the constructors create no file and no table
  12  pin: a constructor on a fresh database
  13  the manifest's spec_source
  14  pin: a manifest's keys without the new parameter
  15  pin: open_run given its cloud arms as a one-shot iterable
  16  pin: open_run's calls of ollama_host
"""

from __future__ import annotations

import json
import os
import socket
import sqlite3
import sys
import time
from pathlib import Path

import anthropic
import httpx
import openai
import pytest
from anthropic.types import Message
from openai.types.chat import ChatCompletion

from engine.cloud import anthropic_extractor as ae
from engine.cloud import base as cb
from engine.cloud import openai_extractor as oe
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from engine.tools.db_fingerprint import fingerprint
from engine.utils import background as bg
from engine.utils import ollama_client
from scripts import run_cloud_extraction as cli
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

REPO = Path(__file__).resolve().parent.parent
REVIEW = "surgical_autonomy"
SPEC_PATH = REPO / "review_specs" / "surgical_autonomy.yaml"
CODEBOOK = REPO / "data" / "surgical_autonomy" / "extraction_codebook.yaml"
PROVIDERS = ["openai", "anthropic"]
KEYS = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")
CLS = {"openai": oe.OpenAIExtractor, "anthropic": ae.AnthropicExtractor}
OTHER = {"openai": "anthropic", "anthropic": "openai"}
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
PLACEHOLDER = "placeholder-not-a-credential"
COMMIT = "b" * 40

pytestmark = pytest.mark.skipif(not CODEBOOK.exists() or not SPEC_PATH.exists(), reason="codebook or spec not available")


class _NotThere(Exception):
    """Stands for a name U35 adds, on a tree that does not have it yet (fail-first): never raised by the engine."""


#: U35's names. On the parent they do not exist, so a case that expects one fails on its assertion, not at collection.
REFUSED = getattr(rm, "CloudSendOutsideRun", _NotThere)
TABLES_MISSING = getattr(cb, "CloudTablesMissing", _NotThere)

LINE_NO_DATABASE = "refused: no database at {path}. Nothing was created."
LINE_NO_TABLES = ("refused: {path} holds no cloud tables (cloud_extractions, cloud_evidence_spans); migration 014 creates them. "
                  "Nothing was changed.")

#: Case 7, captured on the parent (7abb920): open_run's messages for a dirty tree and for a cloud arm that is not enabled.
DIRTY_MESSAGE = ("run refused: the working tree has uncommitted changes, so the commit "
                 "bbbbbbbbbbbb is not the code that would run. Commit or stash, then retry.")
NOT_ENABLED_MESSAGE = ("run refused: cloud arm(s) ['{arm}'] are not in the spec's "
                       "cloud.enabled_arms [] — nothing leaves the machine "
                       "that the spec does not enable (S3g, R6).")
#: Case 14, captured on the parent: the keys of a cloud run's manifest opened without the new parameter.
PARENT_MANIFEST_KEYS = ["cloud_arms", "codebook", "engine_state", "git", "host", "libraries", "ollama_host", "payload_description",
                        "pins", "review_id", "run_kind", "run_uid", "spec_hash", "stages", "started_at"]
#: Case 16, captured on the parent: open_run's calls of ollama_host for a run that opens.
PARENT_OLLAMA_HOST_CALLS = 3


def _arm(provider: str) -> str:
    return next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)


def _complete() -> str:
    cbk = load_codebook(CODEBOOK)
    fields = []
    for tier in (1, 2, 3, 4):
        for f in cbk.fields_by_tier(tier):
            cited = f["name"] == "study_type"
            fields.append({"field_name": f["name"], "value": "Original Research" if cited else cbk.canonical_absence_sentinel,
                           "source_snippet": "Snippet for study_type." if cited else "", "confidence": 0.9, "tier": f["tier"]})
    return json.dumps({"fields": fields})


def _fp(path) -> str:
    return fingerprint(Path(path))["overall_sha256"]


def _count(db_path, table: str) -> int:
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    finally:
        conn.close()


def _rows(db_path, sql: str):
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        return conn.execute(sql).fetchall()
    finally:
        conn.close()


def _manifests(db_path) -> list[dict]:
    return [json.loads(r[0]) for r in _rows(db_path, "SELECT manifest_json FROM run_manifests ORDER BY run_id")]


WRITTEN = ("run_calls", "run_manifests", "cloud_extractions", "cloud_evidence_spans", "field_events", "paper_events")


def _written(db_path) -> dict:
    return {t: _count(db_path, t) for t in WRITTEN}


class Bench:
    """The seams of one test: the fakes and their counts, the scratch reviews, the runs."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp, self.mp = tmp_path, monkeypatch
        self.constructed = {p: 0 for p in PROVIDERS}
        self.calls = {p: 0 for p in PROVIDERS}
        self.key_asks: list[str] = []
        self.key = PLACEHOLDER          # what the proxy answers for a provider key name; None for the no-key case
        self.net = {"httpx": 0, "socket": 0}
        self.inits: list[str] = []      # every entry of a constructor of the three classes, by class name
        self.sleeps: list[float] = []
        self.content = _complete()
        self.n = 0
        bench = self

        def create(provider):
            def _create(**payload):
                bench.calls[provider] += 1
                if provider == "openai":
                    return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                             "choices": [{"index": 0, "finish_reason": "stop",
                                                          "message": {"role": "assistant", "content": bench.content}}],
                                             "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "total_tokens": 1100}})
                return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                                  "content": [{"type": "thinking", "thinking": "t", "signature": "sig"},
                                              {"type": "text", "text": bench.content}],
                                  "stop_reason": "end_turn", "stop_sequence": None,
                                  "usage": {"input_tokens": 1000, "output_tokens": 100}})
            return _create

        class FakeOpenAI:
            def __init__(self, **kw):
                bench.constructed["openai"] += 1
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create("openai"))})()})()

        class FakeAnthropic:
            def __init__(self, **kw):
                bench.constructed["anthropic"] += 1
                self.messages = type("M", (), {"create": staticmethod(create("anthropic"))})()

        self.fakes = {"openai": FakeOpenAI, "anthropic": FakeAnthropic}
        monkeypatch.setattr(openai, "OpenAI", FakeOpenAI)
        monkeypatch.setattr(anthropic, "Anthropic", FakeAnthropic)

        class _Environ:
            def get(self, name, default=None):
                if name in KEYS:
                    bench.key_asks.append(name)
                    return bench.key
                return os.environ.get(name, default)

        class _Os:
            environ = _Environ()

            def __getattr__(self, name):
                return getattr(os, name)

        monkeypatch.setattr(oe, "os", _Os())
        monkeypatch.setattr(ae, "os", _Os())
        for name in KEYS:
            monkeypatch.delenv(name, raising=False)

        def refuse(kind):
            def f(self_, *a, **k):
                bench.net[kind] += 1
                raise RuntimeError("no network in this test")
            return f

        monkeypatch.setattr(httpx.Client, "send", refuse("httpx"))
        monkeypatch.setattr(socket.socket, "connect", refuse("socket"))
        monkeypatch.setattr(time, "sleep", lambda s: bench.sleeps.append(s))
        monkeypatch.setattr(bg, "DATA_ROOT", tmp_path / "background_data_root")
        self.clean()
        real_init = cb.CloudExtractorBase.__init__

        def init(self_, *a, **k):
            bench.inits.append(type(self_).__name__)
            return real_init(self_, *a, **k)

        monkeypatch.setattr(cb.CloudExtractorBase, "__init__", init)

    # -- the tree
    def clean(self):
        self.mp.setattr(rm, "git_state", lambda *a, **k: rm.GitState(commit=COMMIT, dirty=False, tag=None))

    def dirty(self):
        self.mp.setattr(rm, "git_state", lambda *a, **k: rm.GitState(commit=COMMIT, dirty=True, tag=None))

    # -- scratch reviews
    def spec(self, directory: Path, enabled: list[str], name: str = "spec.yaml") -> Path:
        text = SPEC_PATH.read_text()
        assert text.count("enabled_arms: []") == 1
        path = directory / name
        path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{', '.join(enabled)}]"))
        return path

    def review(self, enabled=(), papers: int = 2):
        """(db_path, spec_path, paper ids): a fresh scratch review whose spec copy enables the arms of the providers named."""
        self.n += 1
        d = self.tmp / f"case{self.n}"
        d.mkdir()
        db = ReviewDatabase(REVIEW, data_root=d)
        pids = []
        if papers:
            db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, papers + 1)])
            pids = [r["id"] for r in db.get_papers_by_status("INGESTED")]
            for pid in pids:
                seed_eligibility(db._conn, pid)
                write_parsed(db, pid, PAPER_TEXT, version=1)
        db._conn.commit()
        db_path = Path(db.db_path)
        db.close()
        (db_path.parent / "extraction_codebook.yaml").write_text(CODEBOOK.read_text())
        return db_path, self.spec(d, [_arm(p) for p in enabled]), pids

    def extractor(self, provider, db_path, spec_path):
        return CLS[provider](str(db_path), str(spec_path), api_key=PLACEHOLDER, arm_name=_arm(provider))

    def open_run(self, conn, db_path, spec_path, cloud_arms, **kw):
        """A run opened as `scripts/run_cloud_extraction.run_arm` opens it, on `conn`, committed."""
        handle = rm.open_run(conn, load_review_spec(spec_path), kind="extraction", stages=(),
                             codebook=load_codebook(Path(db_path).parent / "extraction_codebook.yaml"),
                             cloud_arms=cloud_arms, payload_description=cb.PAYLOAD_DESCRIPTION, **kw)
        conn.commit()
        return handle

    def provider_calls(self) -> int:
        return sum(self.calls.values())


@pytest.fixture
def bench(tmp_path, monkeypatch):
    b = Bench(tmp_path, monkeypatch)
    yield b
    assert openai.OpenAI is b.fakes["openai"] and anthropic.Anthropic is b.fakes["anthropic"], "a real SDK class was in place"
    assert b.net == {"httpx": 0, "socket": 0}, f"a network send or connect was attempted: {b.net}"
    assert not any(name in os.environ for name in KEYS), "a provider key name is in the environment"


def _three_calls(inst, pid):
    text = inst.load_parsed_text(pid)
    return [("run()", lambda: inst.run()),
            ("extract_paper", lambda: inst.extract_paper(pid, text)),
            ("extract_with_completeness", lambda: inst.extract_with_completeness(pid, text))]


def _assert_nothing_sent_or_written(bench, db_path, before):
    assert bench.provider_calls() == 0
    assert _written(db_path) == before
    # The scratch review's own seeding holds one manifest and its paper events (the fixture's); nothing else is there.
    assert before["run_calls"] == 0 and before["cloud_extractions"] == 0
    assert before["cloud_evidence_spans"] == 0 and before["field_events"] == 0
    assert not (Path(db_path).parent / "telemetry").exists(), "a telemetry file was written for a call that was refused"


# ── 1, 2: no run on the instance ─────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_an_extractor_refuses_to_send_outside_an_open_run_of_an_enabled_arm(bench, provider):
    """Case 1, R855(b)(1), the entry's test: an extractor for an arm that is declared and priced and not in enabled_arms, with no
    run set — run(), extract_paper and extract_with_completeness are each refused; no provider call, no run_calls row, no manifest
    row, no row of either cloud table, no event row and no telemetry file after."""
    db_path, spec_path, pids = bench.review(enabled=())
    assert _arm(provider) not in load_review_spec(spec_path).cloud.enabled_arms
    inst = bench.extractor(provider, db_path, spec_path)
    try:
        before = _written(db_path)
        for label, call in _three_calls(inst, pids[0]):
            with pytest.raises(REFUSED) as got:
                call()
            assert _arm(provider) in str(got.value) and "Nothing was sent" in str(got.value), label
        _assert_nothing_sent_or_written(bench, db_path, before)
    finally:
        inst.close()


@pytest.mark.parametrize("provider", PROVIDERS)
def test_an_extractor_for_an_enabled_arm_refuses_to_send_with_no_run(bench, provider):
    """Case 2, R855(b)(1): the same three calls with the arm enabled in the spec and no run set on the instance: each refused,
    nothing sent and nothing written. The spec's enabling an arm is not a run."""
    db_path, spec_path, pids = bench.review(enabled=[provider])
    assert _arm(provider) in load_review_spec(spec_path).cloud.enabled_arms
    inst = bench.extractor(provider, db_path, spec_path)
    try:
        before = _written(db_path)
        for label, call in _three_calls(inst, pids[0]):
            with pytest.raises(REFUSED) as got:
                call()
            assert "run_id is None" in str(got.value), label
        _assert_nothing_sent_or_written(bench, db_path, before)
    finally:
        inst.close()


# ── 3: a run id set by hand ──────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("condition", ["no_row", "closed", "other_arm", "no_cloud_arm"])
def test_a_run_id_that_is_not_an_open_run_of_the_arm_is_refused_with_its_condition(bench, provider, condition):
    """Case 3, R855(b)(1): a run id set on the instance by hand is refused, with the failed condition named in the message, when it
    is an integer that is no row of run_manifests; a run opened as run_arm opens it and then closed; an open run whose cloud arms
    name the other transport's arm and not this one's; an open run with no cloud arm."""
    db_path, spec_path, pids = bench.review(enabled=PROVIDERS)
    inst = bench.extractor(provider, db_path, spec_path)
    try:
        if condition == "no_row":
            inst.run_id, says = 987654, "names no row of run_manifests"
        elif condition == "closed":
            handle = bench.open_run(inst._conn, db_path, spec_path, [_arm(provider)])
            rm.close_run(inst._conn, handle.run_id, "completed")
            inst._conn.commit()
            inst.run_id, says = handle.run_id, "is closed"
        elif condition == "other_arm":
            handle = bench.open_run(inst._conn, db_path, spec_path, [_arm(OTHER[provider])])
            inst.run_id, says = handle.run_id, "do not hold this arm"
        else:
            handle = rm.open_run(inst._conn, load_review_spec(spec_path), kind="extraction", stages=(),
                                 codebook=load_codebook(db_path.parent / "extraction_codebook.yaml"))
            inst._conn.commit()
            assert _rows(db_path, f"SELECT cloud_arms_json FROM run_manifests WHERE run_id = {handle.run_id}") == [("[]",)]
            inst.run_id, says = handle.run_id, "do not hold this arm"
        calls_before = _count(db_path, "run_calls")
        with pytest.raises(REFUSED) as got:
            inst.extract_paper(pids[0], inst.load_parsed_text(pids[0]))
        message = str(got.value)
        assert says in message and str(inst.run_id) in message and _arm(provider) in message and "Nothing was sent" in message
        assert bench.provider_calls() == 0
        assert _count(db_path, "run_calls") == calls_before == 0
        assert inst.last_request_hash is None and inst._request_chain is None
    finally:
        inst.close()


# ── 4: inside run() ──────────────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_the_refusal_ends_run_at_once(bench, provider, capsys):
    """Case 4, R855(b)(1): inside run() the refusal propagates — no wait is asked for, no paper is counted failed, and U33's report
    line still prints, with 0 returned calls."""
    db_path, spec_path, pids = bench.review(enabled=[provider])
    inst = bench.extractor(provider, db_path, spec_path)
    try:
        handle = bench.open_run(inst._conn, db_path, spec_path, [_arm(provider)])
        rm.close_run(inst._conn, handle.run_id, "completed")
        inst._conn.commit()
        inst.run_id = handle.run_id
        seen = {}
        finish = inst.finish_cost_accounting

        def finishing(stats):
            finish(stats)
            seen.update(stats)

        inst.finish_cost_accounting = finishing
        with pytest.raises(REFUSED):
            inst.run()
        assert bench.sleeps == []
        assert seen["failed"] == 0 and seen["extracted"] == 0
        assert seen["calls_returned"] == 0 and seen["calls_raised"] == 0
        assert f"{_arm(provider)}: paid $0.00 over 0 returned call(s); 0 call(s) raised" in capsys.readouterr().out
        assert bench.provider_calls() == 0
        assert _count(db_path, "run_calls") == 0 and _count(db_path, "cloud_extractions") == 0
    finally:
        inst.close()


# ── 5: pin, the reference ────────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_run_arm_with_the_arm_enabled_sends_records_and_stores(bench, provider):
    """Case 5, pin (R855(b)): through run_arm with the arm enabled, two papers — two provider calls, two run_calls rows completed,
    one manifest completed, both papers stored, forty claim events: the read-out's reference row."""
    db_path, spec_path, pids = bench.review(enabled=[provider])
    cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
    assert bench.calls[provider] == 2 and bench.constructed[provider] == 1
    assert _rows(db_path, "SELECT outcome, COUNT(*) FROM run_calls GROUP BY outcome") == [("completed", 2)]
    assert _rows(db_path, "SELECT run_kind, end_status, cloud_arms_json FROM run_manifests WHERE cloud_arms_json <> '[]'") == [
        ("extraction", "completed", json.dumps([_arm(provider)]))]
    assert _rows(db_path, "SELECT paper_id FROM cloud_extractions ORDER BY paper_id") == [(p,) for p in pids]
    assert _count(db_path, "field_events") == 40
    assert (db_path.parent / "telemetry" / "extraction_calls.jsonl").exists()


# ── 6: run_arm refuses before an extractor exists ────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("why", ["dirty_tree", "arm_not_enabled"])
def test_run_arm_refuses_before_an_extractor_exists(bench, provider, why):
    """Case 6, R855(b)(2): run_arm with the tree dirty raises DirtyTree, and run_arm for an arm that is not in enabled_arms raises
    CloudArmNotEnabled; in both no transport constructor is entered, the key is not asked for, no manifest row is written and the
    database's fingerprint is unchanged."""
    db_path, spec_path, _ = bench.review(enabled=[provider] if why == "dirty_tree" else ())
    expected = rm.DirtyTree if why == "dirty_tree" else rm.CloudArmNotEnabled
    if why == "dirty_tree":
        bench.dirty()
    before, manifests = _fp(db_path), _count(db_path, "run_manifests")
    with pytest.raises(expected):
        cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
    assert bench.inits == [], "a constructor of the cloud classes was entered before the refusal"
    assert bench.constructed == {p: 0 for p in PROVIDERS}
    assert bench.key_asks == []
    assert _count(db_path, "run_manifests") == manifests
    assert _fp(db_path) == before
    assert bench.provider_calls() == 0


# ── 7: pin, open_run's own refusals ──────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_open_run_refuses_a_dirty_tree_and_an_arm_not_enabled_as_before(bench, provider):
    """Case 7, pin (R855(b)(2)): open_run called directly refuses a dirty tree and a cloud arm that is not enabled with the same
    class and the same message text as on the parent, where the two messages were captured."""
    db_path, spec_path, _ = bench.review(enabled=())
    manifests = _count(db_path, "run_manifests")
    conn = sqlite3.connect(str(db_path))
    try:
        with pytest.raises(rm.CloudArmNotEnabled) as got:
            bench.open_run(conn, db_path, spec_path, [_arm(provider)])
        assert type(got.value) is rm.CloudArmNotEnabled and str(got.value) == NOT_ENABLED_MESSAGE.format(arm=_arm(provider))
        bench.dirty()
        with pytest.raises(rm.DirtyTree) as got:
            bench.open_run(conn, db_path, spec_path, [_arm(provider)])
        assert type(got.value) is rm.DirtyTree and str(got.value) == DIRTY_MESSAGE
        assert conn.execute("SELECT COUNT(*) FROM run_manifests").fetchone()[0] == manifests
    finally:
        conn.close()


# ── 8, 9, 10: the two read paths ─────────────────────────────────────

def _read_path(which, db_path, spec_path, arm):
    """Call one of the four read entries; return its status (the function's return value, or main's)."""
    if which == "show_progress":
        return cli.show_progress(str(db_path), str(spec_path))
    if which == "dry_run":
        return cli.dry_run(str(db_path), str(spec_path), [arm])
    flags = ["--progress"] if which == "main --progress" else ["--dry-run", "--arm", arm]
    argv = ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path)] + flags
    old = sys.argv
    sys.argv = argv
    try:
        return cli.main()
    finally:
        sys.argv = old


READ_PATHS = ["show_progress", "dry_run", "main --progress", "main --dry-run"]


def _older_shape(db_path):
    """The read-out's Q2(iii)(d): cloud_evidence_spans with confidence and tier nullable, one row with both NULL."""
    conn = sqlite3.connect(str(db_path))
    conn.execute("DROP TABLE cloud_evidence_spans")
    conn.execute("CREATE TABLE cloud_evidence_spans (id INTEGER PRIMARY KEY, cloud_extraction_id INTEGER NOT NULL REFERENCES "
                 "cloud_extractions(id), field_name TEXT NOT NULL, value TEXT, source_snippet TEXT, confidence REAL, tier INTEGER, "
                 "notes TEXT, UNIQUE(cloud_extraction_id, field_name))")
    pid = conn.execute("SELECT id FROM papers ORDER BY id").fetchone()[0]
    conn.execute("INSERT INTO cloud_extractions (paper_id, arm, model_string, extracted_at) VALUES (?, 'older_shape_arm', 'm', 'x')", (pid,))
    conn.execute("INSERT INTO cloud_evidence_spans (cloud_extraction_id, field_name, value, confidence, tier) VALUES (1, 'f2', 'v', NULL, NULL)")
    conn.commit()
    conn.close()


def _drop_cloud_tables(db_path):
    conn = sqlite3.connect(str(db_path))
    conn.execute("DROP TABLE cloud_evidence_spans")
    conn.execute("DROP TABLE cloud_extractions")
    conn.commit()
    conn.close()


@pytest.mark.parametrize("which", READ_PATHS)
def test_a_read_path_on_a_path_that_does_not_exist_creates_nothing(bench, which, capsys):
    """Case 8, R855(b)(3): show_progress, dry_run, and main with --progress and with --dry-run --arm, against a path that does not
    exist in an existing directory: no file after, the one line on stderr, status 2."""
    db_path, spec_path, _ = bench.review(enabled=["openai"])
    missing = db_path.parent / "absent" / "review.db"
    missing.parent.mkdir()
    listing = sorted(p.name for p in missing.parent.iterdir())
    status = _read_path(which, missing, spec_path, _arm("openai"))
    assert not missing.exists() and sorted(p.name for p in missing.parent.iterdir()) == listing == []
    assert status == 2
    assert capsys.readouterr().err.splitlines() == [LINE_NO_DATABASE.format(path=missing)]
    assert bench.inits == []


@pytest.mark.parametrize("which", READ_PATHS)
def test_a_read_path_on_a_database_without_the_cloud_tables_changes_nothing(bench, which, capsys):
    """Case 8, R855(b)(3): against a database without the two cloud tables — fingerprint unchanged, no table created, the second
    line on stderr and status 2."""
    db_path, spec_path, _ = bench.review(enabled=["openai"])
    _drop_cloud_tables(db_path)
    before, tables = _fp(db_path), _rows(db_path, "SELECT name FROM sqlite_master ORDER BY name")
    status = _read_path(which, db_path, spec_path, _arm("openai"))
    assert _fp(db_path) == before and _rows(db_path, "SELECT name FROM sqlite_master ORDER BY name") == tables
    assert status == 2
    assert capsys.readouterr().err.splitlines() == [LINE_NO_TABLES.format(path=db_path)]
    assert bench.inits == []


@pytest.mark.parametrize("which", READ_PATHS)
def test_a_read_path_on_the_older_shape_rebuilds_nothing(bench, which):
    """Case 8, R855(b)(3): against a database whose cloud_evidence_spans is in the older shape (the read-out's Q2(iii)(d)) —
    fingerprint unchanged, the table's declaration and its NULLs as they were: no rebuild."""
    db_path, spec_path, _ = bench.review(enabled=["openai"])
    _older_shape(db_path)
    declared = "SELECT sql FROM sqlite_master WHERE name = 'cloud_evidence_spans'"
    spans = "SELECT field_name, confidence, tier FROM cloud_evidence_spans ORDER BY id"
    before, sql0, rows0 = _fp(db_path), _rows(db_path, declared), _rows(db_path, spans)
    _read_path(which, db_path, spec_path, _arm("openai"))
    assert _fp(db_path) == before
    assert _rows(db_path, declared) == sql0 and _rows(db_path, spans) == rows0 == [("f2", None, None)]
    assert bench.inits == []


def _progress_lines():
    arms = sorted(_arm(p) for p in PROVIDERS)
    return [f"{a}: 0/2 papers (2 remaining) — $0.00 cost of stored extractions (not total spend)" for a in arms]


def _dry_run_lines(arm):
    return ["", f"{arm}: 2 papers pending", "  Paper 1: P1", "  Paper 2: P2"]


@pytest.mark.parametrize("which", READ_PATHS)
def test_pin_a_read_path_on_a_fresh_database_prints_what_it_printed(bench, which, capsys):
    """Case 9, pin (R855(b)(3)): against a database fresh from the migrations, show_progress and dry_run — and main with each flag —
    print what they print on the parent, where the lines were captured, with the fingerprint unchanged and a status that exits 0
    (None, as on the parent)."""
    db_path, spec_path, _ = bench.review(enabled=["openai"])
    before = _fp(db_path)
    status = _read_path(which, db_path, spec_path, _arm("openai"))
    out = capsys.readouterr()
    expected = _progress_lines() if "progress" in which else _dry_run_lines(_arm("openai"))
    assert out.out.splitlines() == expected
    assert status is None
    assert _fp(db_path) == before
    assert bench.provider_calls() == 0 and sum(bench.constructed.values()) == 0


@pytest.mark.parametrize("which", ["show_progress", "dry_run"])
def test_a_read_path_opens_one_read_only_connection_and_builds_no_class(bench, which, monkeypatch):
    """Case 10, R855(b)(3): each read path opens one connection, read-only, and enters no constructor of the three classes."""
    db_path, spec_path, _ = bench.review(enabled=["openai"])
    opens = []
    real = sqlite3.connect

    def connect(database, *a, **k):
        opens.append((str(database), bool(k.get("uri"))))
        return real(database, *a, **k)

    monkeypatch.setattr(sqlite3, "connect", connect)
    _read_path(which, db_path, spec_path, _arm("openai"))
    monkeypatch.setattr(sqlite3, "connect", real)
    assert len(opens) == 1, opens
    database, uri = opens[0]
    assert uri and database.startswith("file:") and database.endswith("?mode=ro") and str(db_path) in database
    assert bench.inits == []


# ── 11, 12: the constructors ─────────────────────────────────────────

def _construct(kind, db_path, spec_path, key=PLACEHOLDER):
    if kind == "base":
        return cb.CloudExtractorBase(str(db_path), str(spec_path))
    return CLS[kind](str(db_path), str(spec_path), api_key=key, arm_name=_arm(kind))


CONSTRUCTORS = ["base", "openai", "anthropic"]


@pytest.mark.parametrize("kind", CONSTRUCTORS)
def test_a_constructor_on_a_path_that_does_not_exist_creates_no_file(bench, kind):
    """Case 11, R855(b)(4): the base constructor and both transports', on a path that does not exist (its directory and the
    codebook beside it do) — an exception, and no file after."""
    db_path, spec_path, _ = bench.review(enabled=())
    missing = db_path.parent / "absent.db"
    listing = sorted(p.name for p in db_path.parent.iterdir())
    with pytest.raises(Exception):
        _construct(kind, missing, spec_path)
    assert not missing.exists() and sorted(p.name for p in db_path.parent.iterdir()) == listing
    assert sum(bench.constructed.values()) == 0


@pytest.mark.parametrize("kind", CONSTRUCTORS)
def test_a_constructor_on_a_database_without_the_cloud_tables_refuses_and_changes_nothing(bench, kind):
    """Case 11, R855(b)(4): on a database without the two cloud tables the constructor refuses, naming both tables and migration
    014 and saying nothing was changed; the fingerprint is unchanged and no table is created."""
    db_path, spec_path, _ = bench.review(enabled=())
    _drop_cloud_tables(db_path)
    before, tables = _fp(db_path), _rows(db_path, "SELECT name FROM sqlite_master ORDER BY name")
    with pytest.raises(TABLES_MISSING) as got:
        _construct(kind, db_path, spec_path)
    message = str(got.value)
    assert "cloud_extractions" in message and "cloud_evidence_spans" in message and "014" in message
    assert "Nothing was changed" in message
    assert _fp(db_path) == before and _rows(db_path, "SELECT name FROM sqlite_master ORDER BY name") == tables
    assert sum(bench.constructed.values()) == 0


@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_transport_with_no_key_on_a_path_that_does_not_exist_creates_no_file(bench, provider):
    """Case 11, R855(b)(4): with no key given and none in the environment, a transport's constructor on a path that does not exist
    leaves no file."""
    db_path, spec_path, _ = bench.review(enabled=())
    missing = db_path.parent / "absent.db"
    bench.key = None
    with pytest.raises(Exception):
        _construct(provider, missing, spec_path, key=None)
    assert not missing.exists()
    assert sum(bench.constructed.values()) == 0


@pytest.mark.parametrize("kind", CONSTRUCTORS)
def test_pin_a_constructor_on_a_fresh_database_succeeds_and_leaves_it_unchanged(bench, kind):
    """Case 12, pin (R855(b)(4)): a constructor on a database fresh from the migrations succeeds and leaves its fingerprint
    unchanged."""
    db_path, spec_path, _ = bench.review(enabled=())
    before = _fp(db_path)
    inst = _construct(kind, db_path, spec_path)
    inst.close()
    assert _fp(db_path) == before
    assert bench.inits == [type(inst).__name__]


# ── 13, 14: the manifest's spec record ───────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_cloud_runs_manifest_records_its_spec_file(bench, provider, monkeypatch):
    """Case 13, R855(b)(5): with spec_path_for answering a scratch spec file, run_arm given that file writes spec_source with
    override false; run_arm given another file writes it with override true and that file's resolved path."""
    db_path, spec_path, _ = bench.review(enabled=[provider])
    monkeypatch.setattr(cli, "spec_path_for", lambda review_id: spec_path)
    cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
    assert _manifests(db_path)[-1].get("spec_source") == {"path": str(spec_path.resolve()), "override": False}

    db2, spec2, _ = bench.review(enabled=[provider])
    other = bench.spec(db2.parent, [_arm(provider)], name="another_spec.yaml")
    cli.run_arm(_arm(provider), str(db2), str(other), None, None)
    assert _manifests(db2)[-1].get("spec_source") == {"path": str(other.resolve()), "override": True}
    assert bench.calls[provider] == 4


def test_main_with_a_spec_override_runs_as_before_and_records_the_override(bench):
    """Case 13, R855(b)(5): main with --spec naming an override that enables the arm runs as on the parent — two calls, two rows
    stored, status 0 — and its manifest carries spec_source with override true (the review's own spec file is the tracked one)."""
    db_path, spec_path, pids = bench.review(enabled=["openai"])
    old = sys.argv
    sys.argv = ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path), "--arm", _arm("openai")]
    try:
        status = cli.main()
    finally:
        sys.argv = old
    assert status == 0 and bench.calls["openai"] == 2
    assert _rows(db_path, "SELECT paper_id FROM cloud_extractions ORDER BY paper_id") == [(p,) for p in pids]
    assert _rows(db_path, "SELECT end_status FROM run_manifests WHERE cloud_arms_json <> '[]'") == [("completed",)]
    assert _manifests(db_path)[-1].get("spec_source") == {"path": str(spec_path.resolve()), "override": True}


@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_open_run_without_the_parameter_writes_the_parents_manifest_keys(bench, provider):
    """Case 14, pin (R855(b)(5)): open_run without the new parameter writes a manifest with no spec_source key, and its keys are
    those the parent writes, captured there."""
    db_path, spec_path, _ = bench.review(enabled=[provider])
    conn = sqlite3.connect(str(db_path))
    try:
        bench.open_run(conn, db_path, spec_path, [_arm(provider)])
    finally:
        conn.close()
    manifest = _manifests(db_path)[-1]
    assert "spec_source" not in manifest
    assert sorted(manifest) == PARENT_MANIFEST_KEYS


# ── 15, 16: open_run as its callers meet it ──────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_open_run_takes_its_cloud_arms_as_a_one_shot_iterable(bench, provider):
    """Case 15, pin (R856(b)): open_run given its cloud arms as a generator that yields one enabled arm opens the run as on the
    parent: the manifest's cloud_arms holds that arm and the run's stages hold its cloud stage."""
    db_path, spec_path, _ = bench.review(enabled=[provider])
    arm = _arm(provider)
    conn = sqlite3.connect(str(db_path))
    try:
        handle = bench.open_run(conn, db_path, spec_path, (a for a in [arm]))
    finally:
        conn.close()
    manifest = _manifests(db_path)[-1]
    assert manifest["cloud_arms"] == [arm]
    assert _rows(db_path, f"SELECT cloud_arms_json FROM run_manifests WHERE run_id = {handle.run_id}") == [(json.dumps([arm]),)]
    assert _rows(db_path, f"SELECT stage FROM run_stage_configs WHERE run_id = {handle.run_id}") == [(f"cloud:{arm}",)]
    assert list(manifest["stages"]) == [f"cloud:{arm}"]


@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_open_run_calls_ollama_host_as_often_as_before(bench, provider, monkeypatch):
    """Case 16, pin (R857(b)): with ollama_host of engine.utils.ollama_client replaced by a function that returns the value the
    real one returns and counts its calls, open_run opens a run, its manifest's ollama_host holds that value, and the replacement
    was called as many times as on the parent, where the count was captured."""
    db_path, spec_path, _ = bench.review(enabled=[provider])
    real = ollama_client.ollama_host
    value, calls = real(), []

    def counted():
        calls.append(1)
        return real()

    monkeypatch.setattr(ollama_client, "ollama_host", counted)
    conn = sqlite3.connect(str(db_path))
    try:
        bench.open_run(conn, db_path, spec_path, [_arm(provider)])
    finally:
        conn.close()
    manifest = _manifests(db_path)[-1]
    assert manifest["ollama_host"] == value
    assert len(calls) == PARENT_OLLAMA_HOST_CALLS

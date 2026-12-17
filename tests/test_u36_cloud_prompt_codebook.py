"""U36 (INT-i12-10, N36; R862(b), (c)): a cloud arm's prompt is built from the codebook its run's manifest hashed, and the cloud
script's two read paths refuse a database with no codebook of its review beside it.

Seams: tests/test_u35_cloud_opt_in.py's bench and 12ao_U36A/fake_probe_u36a.py's. Every database is a scratch `ReviewDatabase` under
tmp_path, built by the engine's own migrations, with a spec copy and a codebook beside it; the codebook is the tracked one copied, or
a copy of it changed as the case says. The transport classes are the real ones, with a placeholder key handed in; `openai.OpenAI` and
`anthropic.Anthropic` are fakes that count their constructions and their calls and keep each prompt they receive; `os` in each
transport module is a proxy that answers for the two provider key names itself, so the process's environment is never read for
either; `httpx.Client.send` and `socket.socket.connect` are refusing recorders; `rm.git_state` is patched clean. The `bench` fixture
asserts at teardown, for both providers: no real client constructed, no httpx send, no socket connect, neither key name in the
environment; and that nothing under data/ was created or written (the tracked codebook's bytes and data/'s entries unchanged).

"The four read entries" are show_progress and dry_run called directly, and main with --progress and with --dry-run --arm. "Line 1"
and "line 2" are U36's two lines (R862(b)(4); the 12ao-U36B brief's 2d). Cases, by that brief's 2c numbering; the pins (green on the
parent and after) are 4, the run_arm halves of 5 and 6, and 8:
   1  the entry's test: a marked copy beside the database — the prompt sent is built from it and hashes to the manifest's
   2  field sets: a copy lacking one field, and one with a field more — the prompt names that file's fields
   3  a review under its own id, no data/<id>/ (R235's layout): the prompt is built and the papers are stored
   4  pin: a byte-equal copy — the prompts are the tracked file's bytes; load_codebook returns the constructor's object
   5  a codebook beside that declares another review: the read entries refuse (line 2); pin: run_arm refuses
   6  no codebook beside a database that exists: the read entries refuse (line 1); pin: run_arm raises the loader's error
   7  a codebook the loader refuses: the read entries raise the loader's error and open nothing
   8  pin: R235's layout is not refused — a database another review's run wrote to, this review's codebook beside it
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import socket
import sqlite3
import sys
import time
from pathlib import Path

import anthropic
import httpx
import openai
import pytest
import yaml
from anthropic.types import Message
from openai.types.chat import ChatCompletion

from engine.agents.extractor import build_extraction_prompt
from engine.cloud import anthropic_extractor as ae
from engine.cloud import base as cb
from engine.cloud import openai_extractor as oe
from engine.core import codebook as cbmod
from engine.core import effective_config as ec
from engine.core import review_paths
from engine.core import run_manifest as rm
from engine.core.codebook import CodebookError, load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from engine.tools.db_fingerprint import fingerprint
from engine.utils import background as bg
from scripts import run_cloud_extraction as cli
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

REPO = Path(__file__).resolve().parent.parent
REVIEW = "surgical_autonomy"
SPEC_PATH = REPO / "review_specs" / "surgical_autonomy.yaml"
CODEBOOK = REPO / "data" / "surgical_autonomy" / "extraction_codebook.yaml"
DATA = REPO / "data"
PROVIDERS = ["openai", "anthropic"]
KEYS = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")
CLS = {"openai": oe.OpenAIExtractor, "anthropic": ae.AnthropicExtractor}
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
PLACEHOLDER = "placeholder-not-a-credential"
COMMIT = "b" * 40
MARK = "U36B-MARK-BESIDE-THE-DATABASE"
OWN_ID = "u36bown"          # a review id with no directory under data/, before or after
OTHER_ID = "u36bother"      # the review another codebook, or an earlier run, belongs to
EXTRA_FIELD = "u36b_extra_field"
CODEBOOK_FILE = "extraction_codebook.yaml"
FIELD_RE = re.compile(r"^- \*\*([A-Za-z0-9_]+)\*\* \(", re.M)   # a field block's header line (extractor._build_field_block)

LINE_1 = "refused: no codebook beside {path} (extraction_codebook.yaml). The database was not opened."
LINE_2 = "refused: the codebook beside {path} declares review {declared}, not {review}. The database was not opened."
U35_LINE_2 = ("refused: {path} holds no cloud tables (cloud_extractions, cloud_evidence_spans); migration 014 creates them. "
              "Nothing was changed.")

pytestmark = pytest.mark.skipif(not CODEBOOK.exists() or not SPEC_PATH.exists(), reason="codebook or spec not available")


def _arm(provider: str) -> str:
    return next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)


def _sha(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _fp(path) -> str:
    return fingerprint(Path(path))["overall_sha256"]


def _rows(db_path, sql: str, params=()):
    conn = sqlite3.connect(f"file:{db_path}?mode=ro", uri=True)
    try:
        return conn.execute(sql, params).fetchall()
    finally:
        conn.close()


def codebook_text(review: str = REVIEW, variant: str | None = None) -> str:
    """The tracked codebook's text with its review line set (R235: that line and nothing else), or a variant: 'mark' — the first
    field's definition carries MARK; 'lack' — the mark and the last field removed; 'extra' — the mark and one field more (a copy of
    the last field under EXTRA_FIELD); 'refused' — the required top-level key `version` removed."""
    t = CODEBOOK.read_text()
    assert t.count('review: "surgical_autonomy"') == 1
    t = t.replace('review: "surgical_autonomy"', f'review: "{review}"')
    if variant is None:
        return t
    doc = yaml.safe_load(t)
    if variant == "refused":
        del doc["version"]
        return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)
    doc["fields"][0]["definition"] = doc["fields"][0]["definition"].rstrip() + " " + MARK
    if variant == "lack":
        doc["fields"] = doc["fields"][:-1]
    elif variant == "extra":
        new = json.loads(json.dumps(doc["fields"][-1]))
        new["name"] = EXTRA_FIELD
        doc["fields"].append(new)
    else:
        assert variant == "mark", variant
    return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)


def spec_text(enabled: list[str], review: str = REVIEW) -> str:
    """The tracked spec's text with enabled_arms set and its review_id set (R235: that line and nothing else)."""
    t = SPEC_PATH.read_text()
    assert t.count("enabled_arms: []") == 1 and t.count("review_id: surgical_autonomy") == 1
    return t.replace("enabled_arms: []", f"enabled_arms: [{', '.join(enabled)}]").replace(
        "review_id: surgical_autonomy", f"review_id: {review}")


def complete_for(cbk) -> str:
    """One span for each field of `cbk`: study_type cited from the paper, every other field the canonical absence sentinel."""
    fields = []
    for tier in (1, 2, 3, 4):
        for f in cbk.fields_by_tier(tier):
            cited = f["name"] == "study_type"
            fields.append({"field_name": f["name"], "value": "Original Research" if cited else cbk.canonical_absence_sentinel,
                           "source_snippet": "Snippet for study_type." if cited else "", "confidence": 0.9, "tier": f["tier"]})
    return json.dumps({"fields": fields})


class Bench:
    """The seams of one test: the fakes and their counts, the prompts they received, the scratch reviews."""

    def __init__(self, tmp_path, monkeypatch):
        self.tmp, self.mp = tmp_path, monkeypatch
        self.constructed = {p: 0 for p in PROVIDERS}
        self.prompts = {p: [] for p in PROVIDERS}     # the user turn of every payload each fake received, in order
        self.key_asks: list[str] = []
        self.net = {"httpx": 0, "socket": 0}
        self.instances: list = []                     # every instance of the three classes whose constructor was entered
        self.content = complete_for(load_codebook(CODEBOOK))
        self.n = 0
        bench = self

        def create(provider):
            def _create(**payload):
                user = payload["messages"][-1]["content"] if provider == "openai" else payload["messages"][0]["content"]
                bench.prompts[provider].append(user)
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
                    return PLACEHOLDER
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
        monkeypatch.setattr(time, "sleep", lambda s: None)
        monkeypatch.setattr(bg, "DATA_ROOT", tmp_path / "background_data_root")
        monkeypatch.setattr(rm, "git_state", lambda *a, **k: rm.GitState(commit=COMMIT, dirty=False, tag=None))
        real_init = cb.CloudExtractorBase.__init__

        def init(self_, *a, **k):
            bench.instances.append(self_)
            return real_init(self_, *a, **k)

        monkeypatch.setattr(cb.CloudExtractorBase, "__init__", init)

    def review(self, *, review: str = REVIEW, enabled=(), papers: int = 2, codebook: str | None = None):
        """(db_path, spec_path, paper ids): a fresh scratch review under tmp_path whose spec copy declares `review` and enables the
        arms of the providers named; beside the database, `codebook` (text), or no codebook at all when it is None."""
        self.n += 1
        d = self.tmp / f"case{self.n}"
        d.mkdir()
        db = ReviewDatabase(review, data_root=d)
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
        beside = db_path.parent / CODEBOOK_FILE
        beside.unlink(missing_ok=True)   # tests/conftest.py's placeholder; the case decides what lies beside the database
        if codebook is not None:
            beside.write_text(codebook)
        spec_path = d / "spec.yaml"
        spec_path.write_text(spec_text([_arm(p) for p in enabled], review))
        return db_path, spec_path, pids

    def run_arm(self, provider, db_path, spec_path):
        cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
        return self.instances[-1]


@pytest.fixture
def bench(tmp_path, monkeypatch):
    data_before = (_sha(CODEBOOK), sorted(p.name for p in DATA.iterdir()))
    b = Bench(tmp_path, monkeypatch)
    yield b
    assert openai.OpenAI is b.fakes["openai"] and anthropic.Anthropic is b.fakes["anthropic"], "a real SDK class was in place"
    assert b.net == {"httpx": 0, "socket": 0}, f"a network send or connect was attempted: {b.net}"
    assert not any(name in os.environ for name in KEYS), "a provider key name is in the environment"
    assert (_sha(CODEBOOK), sorted(p.name for p in DATA.iterdir())) == data_before, "something under data/ was created or written"
    assert not (DATA / OWN_ID).exists() and not (DATA / OTHER_ID).exists()


def _stage_hash(db_path, arm: str) -> str:
    rows = _rows(db_path, "SELECT prompt_hash FROM run_stage_configs WHERE stage = ?", (f"{ec.CLOUD_STAGE_PREFIX}{arm}",))
    assert len(rows) == 1, rows
    return rows[0][0]


def _hash_of_messages(monkeypatch, spec, arm: str, messages: list[dict]) -> str:
    """The resolver's prompt hash of `messages`, as the read-out's probe hashed the prompt sent: E's prompt_hash for the arm's stage
    with its render_messages answering `messages`."""
    stage = f"{ec.CLOUD_STAGE_PREFIX}{arm}"
    cfg = ec.stage_config(stage, spec)
    with monkeypatch.context() as m:
        m.setattr(ec, "render_messages", lambda *a, **k: messages)
        return ec.prompt_hash(stage, spec, cfg)


# ── 1: the entry's test ──────────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_cloud_prompt_is_built_from_the_codebook_the_manifest_hashed(bench, provider, monkeypatch):
    """Case 1, R862(b)(1), (c), the entry's test: a scratch review under the tracked review id with, beside its database, a marked
    copy of the tracked codebook with the same field set (the read-out's case ii); through run_arm with the arm enabled, two papers.
    Every prompt the fake received carries the mark, equals build_extraction_prompt's prompt from the file beside the database and
    differs from its prompt from the tracked file; the prompt stored with each extraction carries the mark; the messages the instance
    builds for E's sentinel text, hashed as the probe hashed the prompt sent, give the prompt hash the manifest records for the arm's
    stage, and so does the prompt sent rebuilt on that text; the manifest's codebook hashes and those stored with each extraction are
    the beside file's."""
    db_path, spec_path, pids = bench.review(enabled=[provider], codebook=codebook_text(variant="mark"))
    beside = db_path.parent / CODEBOOK_FILE
    spec = load_review_spec(spec_path)
    arm = _arm(provider)
    inst = bench.run_arm(provider, db_path, spec_path)
    sent = bench.prompts[provider]
    assert len(sent) == len(pids) == 2
    from_beside = build_extraction_prompt(PAPER_TEXT, spec, beside)
    from_tracked = build_extraction_prompt(PAPER_TEXT, spec, CODEBOOK)
    assert from_beside != from_tracked
    for prompt in sent:
        assert MARK in prompt
        assert prompt == from_beside and prompt != from_tracked
    stored = _rows(db_path, "SELECT prompt_text, codebook_hash, codebook_sha256 FROM cloud_extractions ORDER BY paper_id")
    assert len(stored) == 2 and all(MARK in r[0] for r in stored)
    stage_hash = _stage_hash(db_path, arm)
    built = cb.outbound_messages(inst.build_prompt(ec.SENTINEL_TEXT))
    assert _hash_of_messages(monkeypatch, spec, arm, built) == stage_hash
    for prompt in sent:
        assert prompt.count(PAPER_TEXT) == 1
        rebuilt = cb.outbound_messages(prompt.replace(PAPER_TEXT, ec.SENTINEL_TEXT, 1))
        assert _hash_of_messages(monkeypatch, spec, arm, rebuilt) == stage_hash
    beside_cb = load_codebook(beside)
    assert _rows(db_path, "SELECT codebook_hash, codebook_sha256 FROM run_manifests WHERE cloud_arms_json <> '[]'") == [
        (beside_cb.semantic_hash, beside_cb.sha256)]
    assert all((r[1], r[2]) == (beside_cb.semantic_hash, beside_cb.sha256) for r in stored)
    assert _rows(db_path, "SELECT end_status FROM run_manifests WHERE cloud_arms_json <> '[]'") == [("completed",)]


# ── 2: field sets ────────────────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
@pytest.mark.parametrize("variant", ["lack", "extra"])
def test_the_prompt_names_the_fields_of_the_codebook_beside_the_database(bench, provider, variant):
    """Case 2, R862(b)(1): through run_arm, beside the database a copy of the tracked codebook that lacks one of its fields, and
    apart a copy with one field more (the read-out's case iii). Each prompt the fake received names every field of the file beside
    the database and no field that file lacks. For the copy that lacks a field, with the fake answering one span for each field of
    that copy, each paper is sent once and stored with nothing dropped."""
    db_path, spec_path, pids = bench.review(enabled=[provider], codebook=codebook_text(variant=variant))
    beside_cb = load_codebook(db_path.parent / CODEBOOK_FILE)
    tracked = load_codebook(CODEBOOK)
    assert set(beside_cb.field_names) != set(tracked.field_names)
    bench.content = complete_for(beside_cb)
    bench.run_arm(provider, db_path, spec_path)
    sent = bench.prompts[provider]
    assert sent
    for prompt in sent:
        assert set(FIELD_RE.findall(prompt)) == set(beside_cb.field_names)
    if variant == "lack":
        assert len(sent) == len(pids)
        stored = _rows(db_path, "SELECT ce.paper_id, s.field_name FROM cloud_extractions ce "
                                "JOIN cloud_evidence_spans s ON s.cloud_extraction_id = ce.id")
        for pid in pids:
            assert {f for p, f in stored if p == pid} == set(beside_cb.field_names)


# ── 3: a review under its own id ─────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_a_review_under_its_own_id_with_no_data_directory_is_extracted(bench, provider):
    """Case 3, R862(b)(1): a spec copy and a codebook copy whose review id has no directory under data/, before or after (R235's
    layout, under tmp_path); through run_arm, two papers — two provider calls, both papers stored, the manifest completed. On the
    parent the prompt could not be built (the read-out's case iv): no call, no paper stored."""
    assert not (DATA / OWN_ID).exists()
    db_path, spec_path, pids = bench.review(review=OWN_ID, enabled=[provider], codebook=codebook_text(OWN_ID))
    bench.run_arm(provider, db_path, spec_path)
    assert len(bench.prompts[provider]) == 2
    assert _rows(db_path, "SELECT paper_id FROM cloud_extractions ORDER BY paper_id") == [(p,) for p in pids]
    assert _rows(db_path, "SELECT review_id, end_status FROM run_manifests WHERE cloud_arms_json <> '[]'") == [(OWN_ID, "completed")]
    assert not (DATA / OWN_ID).exists()


# ── 4: pins ──────────────────────────────────────────────────────────

@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_a_byte_equal_copy_gives_the_tracked_files_prompts_and_hash(bench, provider, monkeypatch):
    """Case 4(a), pin (R862(b)(1); the read-out's Q5): through run_arm with a byte-equal copy of the tracked codebook beside the
    database, the prompt for the sentinel text and for each paper's text is byte-equal to build_extraction_prompt's from the tracked
    file, and the sentinel messages hash to the manifest's stage prompt hash."""
    db_path, spec_path, pids = bench.review(enabled=[provider], codebook=codebook_text())
    assert _sha(db_path.parent / CODEBOOK_FILE) == _sha(CODEBOOK)
    spec = load_review_spec(spec_path)
    arm = _arm(provider)
    inst = bench.run_arm(provider, db_path, spec_path)
    assert bench.prompts[provider] == [build_extraction_prompt(PAPER_TEXT, spec, CODEBOOK)] * len(pids)
    sentinel_prompt = inst.build_prompt(ec.SENTINEL_TEXT)
    assert sentinel_prompt == build_extraction_prompt(ec.SENTINEL_TEXT, spec, CODEBOOK)
    assert _hash_of_messages(monkeypatch, spec, arm, cb.outbound_messages(sentinel_prompt)) == _stage_hash(db_path, arm)


@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_load_codebook_returns_the_constructors_object(bench, provider):
    """Case 4(b), pin (I2; R862(b)(1)): load_codebook for the path beside the database returns, by identity, the object the
    constructor holds — after construction, and after a run through run_arm."""
    db_path, spec_path, _ = bench.review(enabled=[provider], codebook=codebook_text())
    beside = db_path.parent / CODEBOOK_FILE
    inst = CLS[provider](str(db_path), str(spec_path), api_key=PLACEHOLDER, arm_name=_arm(provider))
    try:
        assert load_codebook(beside) is inst._codebook
    finally:
        inst.close()
    ran = bench.run_arm(provider, db_path, spec_path)
    assert ran is not inst
    assert load_codebook(beside) is ran._codebook


# ── 5–8: the read paths ──────────────────────────────────────────────

READ_PATHS = ["show_progress", "dry_run", "main --progress", "main --dry-run"]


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


def _counting_connects(monkeypatch):
    """sqlite3.connect wrapped to record each open; returns the list."""
    opens = []
    real = sqlite3.connect

    def connect(database, *a, **k):
        opens.append(str(database))
        return real(database, *a, **k)

    monkeypatch.setattr(sqlite3, "connect", connect)
    return opens


def _drop_cloud_tables(db_path):
    conn = sqlite3.connect(str(db_path))
    conn.execute("DROP TABLE cloud_evidence_spans")
    conn.execute("DROP TABLE cloud_extractions")
    conn.commit()
    conn.close()


@pytest.mark.parametrize("which", READ_PATHS)
def test_a_read_path_refuses_a_codebook_that_declares_another_review(bench, which, capsys):
    """Case 5, R862(b)(4): a database with, beside it, a codebook that declares a review other than the spec's. Each of the four read
    entries: line 2 and no other line on stderr, status 2, no sqlite3 connection opened, the database's fingerprint unchanged."""
    db_path, spec_path, _ = bench.review(enabled=["openai"], codebook=codebook_text(OTHER_ID))
    before = _fp(db_path)
    capsys.readouterr()
    with pytest.MonkeyPatch.context() as m:
        opens = _counting_connects(m)
        status = _read_path(which, db_path, spec_path, _arm("openai"))
    assert opens == []
    assert status == 2
    assert capsys.readouterr().err.splitlines() == [LINE_2.format(path=db_path, declared=OTHER_ID, review=REVIEW)]
    assert _fp(db_path) == before
    assert bench.instances == []


@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_run_arm_refuses_a_codebook_that_declares_another_review(bench, provider):
    """Case 5, pin (R862(b)(4): a run already refuses it, unchanged): run_arm on a database whose codebook declares another review
    raises CodebookReviewMismatch with no transport constructor entered, no key asked for and no manifest row written."""
    db_path, spec_path, _ = bench.review(enabled=[provider], codebook=codebook_text(OTHER_ID))
    manifests = _rows(db_path, "SELECT COUNT(*) FROM run_manifests")
    with pytest.raises(rm.CodebookReviewMismatch):
        cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
    assert bench.instances == [] and bench.constructed == {p: 0 for p in PROVIDERS}
    assert bench.key_asks == []
    assert _rows(db_path, "SELECT COUNT(*) FROM run_manifests") == manifests


@pytest.mark.parametrize("which", READ_PATHS)
@pytest.mark.parametrize("tables", ["with the cloud tables", "without the cloud tables"])
def test_a_read_path_refuses_a_database_with_no_codebook_beside_it(bench, which, tables, capsys):
    """Case 6, R862(b)(4): no codebook beside a database that exists. Each of the four read entries: line 1 and no other line on
    stderr, status 2, no sqlite3 connection opened, the fingerprint unchanged; the same when that database also lacks the cloud
    tables — line 1, and not U35's second line."""
    db_path, spec_path, _ = bench.review(enabled=["openai"], codebook=None)
    assert db_path.is_file() and not (db_path.parent / CODEBOOK_FILE).exists()
    if tables == "without the cloud tables":
        _drop_cloud_tables(db_path)
    before = _fp(db_path)
    capsys.readouterr()
    with pytest.MonkeyPatch.context() as m:
        opens = _counting_connects(m)
        status = _read_path(which, db_path, spec_path, _arm("openai"))
    assert opens == []
    assert status == 2
    err = capsys.readouterr().err.splitlines()
    assert err == [LINE_1.format(path=db_path)]
    assert U35_LINE_2.format(path=db_path) not in err
    assert _fp(db_path) == before
    assert bench.instances == []


@pytest.mark.parametrize("provider", PROVIDERS)
def test_pin_run_arm_raises_the_loaders_error_with_no_codebook_beside_the_database(bench, provider):
    """Case 6, pin (R862(b)(4): a run already refuses it, unchanged): run_arm on a database with no codebook beside it raises the
    loader's CodebookError with no transport constructor entered and no manifest row written."""
    db_path, spec_path, _ = bench.review(enabled=[provider], codebook=None)
    manifests = _rows(db_path, "SELECT COUNT(*) FROM run_manifests")
    with pytest.raises(CodebookError):
        cli.run_arm(_arm(provider), str(db_path), str(spec_path), None, None)
    assert bench.instances == [] and bench.constructed == {p: 0 for p in PROVIDERS}
    assert _rows(db_path, "SELECT COUNT(*) FROM run_manifests") == manifests


@pytest.mark.parametrize("which", ["show_progress", "dry_run"])
def test_a_read_path_raises_the_loaders_error_for_a_codebook_it_refuses(bench, which, monkeypatch):
    """Case 7, R862(b)(4): beside the database a codebook the loader refuses (the required top-level key `version` removed).
    show_progress and dry_run, called directly, each raise the loader's CodebookError, and no sqlite3 connection is opened."""
    db_path, spec_path, _ = bench.review(enabled=["openai"], codebook=codebook_text(variant="refused"))
    opens = _counting_connects(monkeypatch)
    with pytest.raises(CodebookError):
        _read_path(which, db_path, spec_path, _arm("openai"))
    assert opens == []


#: Case 8, captured on the parent (7ef77d1): what the four read entries print and return on R235's layout.
R235_STATUS = {"show_progress": None, "dry_run": None, "main --progress": None, "main --dry-run": None}
_R235_PROGRESS = ["anthropic_claude_sonnet_4_6: 0/1 papers (1 remaining) — $0.00 cost of stored extractions (not total spend)",
                  "openai_o4_mini_2025_04_16_high: 1/1 papers (0 remaining) — $0.00 cost of stored extractions (not total spend)"]
_R235_DRY_RUN = ["", "openai_o4_mini_2025_04_16_high: 0 papers pending"]
R235_OUT = {"show_progress": _R235_PROGRESS, "dry_run": _R235_DRY_RUN,
            "main --progress": _R235_PROGRESS, "main --dry-run": _R235_DRY_RUN}


def _r235_layout(bench):
    """A database another review's (OTHER_ID's) completed cloud run wrote to — one paper, its extraction stored — and then this
    review's spec copy and codebook beside it (R235's layout; the read-out's case v(b)). The earlier run's data root is redirected to
    the case's own directory for that run only, so its prompt is built from the codebook beside its database on any tree."""
    db_path, other_spec, _ = bench.review(review=OTHER_ID, enabled=["openai"], papers=1, codebook=codebook_text(OTHER_ID))
    with pytest.MonkeyPatch.context() as m:
        m.setattr(review_paths, "DATA_ROOT", db_path.parent.parent)
        cli.run_arm(_arm("openai"), str(db_path), str(other_spec), None, None)
    assert _rows(db_path, "SELECT review_id, end_status FROM run_manifests WHERE cloud_arms_json <> '[]'") == [(OTHER_ID, "completed")]
    assert len(_rows(db_path, "SELECT id FROM cloud_extractions")) == 1
    (db_path.parent / CODEBOOK_FILE).write_text(codebook_text())
    cbmod.clear_cache()   # load_codebook caches by resolved path, and this file was rewritten in this process
    this_spec = db_path.parent / "this_spec.yaml"
    this_spec.write_text(spec_text([_arm("openai")]))
    return db_path, this_spec


@pytest.mark.parametrize("which", READ_PATHS)
def test_pin_r235s_layout_is_not_refused(bench, which, capsys):
    """Case 8, pin (R862(b)(4)): a database that holds another review's completed cloud run and its stored extraction, with this
    review's spec and codebook beside it (the read-out's case v(b)), is R235's layout and is not refused: the four read entries end
    with the status and the lines they give on the parent, where they were captured, and the fingerprint is unchanged."""
    db_path, spec_path = _r235_layout(bench)
    before = _fp(db_path)
    capsys.readouterr()
    status = _read_path(which, db_path, spec_path, _arm("openai"))
    out = capsys.readouterr()
    assert status == R235_STATUS[which]
    assert out.err == ""
    assert out.out.splitlines() == R235_OUT[which]
    assert _fp(db_path) == before

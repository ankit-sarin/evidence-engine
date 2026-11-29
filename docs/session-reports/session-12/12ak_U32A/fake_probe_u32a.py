"""12ak-U32A — FAKE probe for U32's Phase A ("Both transports store one response the same way"; INT-j12-19), on
12aj_U31A/fake_probe_u31a.py's scratch setup, extended to the Anthropic transport: `scripts/run_cloud_extraction.run_arm` itself,
driven on a fresh scratch database per case, each transport's SDK class replaced by a fake that returns a response in the SDK's own
shape (`ChatCompletion`; `anthropic.types.Message`, built as tests/test_u29_cloud_call_record.py's `an` builds it — a thinking block
and a text block).
At HEAD:
  PART 1  six bodies, each as the `sample_size` span of an otherwise complete twenty-field response, through BOTH transports: what
          `parse_response_to_spans` returns for the field; the span as the transport hands it to `store_result` (after anything the
          transport does to it); what the store does (stored, or the exception it raised); the number of sends; and the rows that
          result — the stored extracted_data's own span, cloud_evidence_spans (value, source_snippet, notes), the asserted claim in
          field_events (value, source_snippet), and the claim_inputs count.
  PART 2  one table: body by transport, stored form or refusal, and whether the two agree.
  PART 3  the acceptance test's statement ("equal stored values") evaluated for the entry's three bodies.
  PART 4  Q6's neighbours: one complete response wrapped in a markdown fence, and the trace and token columns of a stored paper,
          through both transports.
Seams: a fresh scratch ReviewDatabase per case under a temp directory (one paper, with an eligibility event and one recorded parsed
text); the tracked codebook beside it; a spec copy whose `enabled_arms: []` names the arm under test; rm.git_state patched clean;
`cli.EXTRACTORS[provider]` a thin subclass of the real transport passing a placeholder key (never reading the environment) and
recording what reaches `store_result`; each transport module's SDK class replaced by the fake; `time.sleep` in each transport a no-op
recorder; httpx.Client.send and socket.socket.connect refusing recorders. No server, no provider, no key, no network, no live database.
usage, from the repository root: .venv/bin/python fake_probe_u32a.py <tmp dir>"""
import copy, json, logging, shutil, socket, sqlite3, sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path.cwd())); sys.path.insert(0, str(Path.cwd() / "tests"))
logging.disable(logging.CRITICAL)
import httpx, openai, anthropic
from openai.types.chat import ChatCompletion
from anthropic.types import Message
from engine.cloud import openai_extractor as oe, anthropic_extractor as ae
from engine.cloud.base import CloudExtractorBase
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from scripts import run_cloud_extraction as cli
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

TMP = Path(sys.argv[1]); TMP.mkdir(parents=True, exist_ok=True)
SPEC_PATH = Path("review_specs/surgical_autonomy.yaml"); CODEBOOK = Path("data/surgical_autonomy/extraction_codebook.yaml")
CBK = load_codebook(CODEBOOK); SENTINEL = CBK.canonical_absence_sentinel
REC = {"constructors": {"openai": [], "anthropic": []}, "creates": {"openai": 0, "anthropic": 0}, "sleeps": 0, "httpx_send": 0, "socket_connect": 0}
REAL = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}
FIELD = "sample_size"; QUOTE = "Forty patients were enrolled."
PAPER_TEXT = f"A paper.\n\nSnippet for study_type.\n\n{QUOTE}\n"
ORDER = [f for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier)]
PROVIDERS = ["openai", "anthropic"]
SEEN = {}   # what the transport handed to store_result, and what the store did, for the case under way


def base_span(f):
    if f["name"] == "study_type":
        return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.", "confidence": 0.9, "tier": f["tier"]}
    return {"field_name": f["name"], "value": SENTINEL, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}


def response_with(shape_span):
    return {"fields": [copy.deepcopy(shape_span) if f["name"] == FIELD else base_span(f) for f in ORDER]}


S = lambda **kw: {"field_name": FIELD, "confidence": 0.9, "tier": 1, **kw}
BODIES = [
    ("A empty string, snippet sent",        S(value="", source_snippet=QUOTE)),
    ("B empty string, no snippet key",      S(value="")),
    ("C whitespace only, snippet sent",     S(value="   ", source_snippet=QUOTE)),
    ("D JSON null, snippet sent",           S(value=None, source_snippet=QUOTE)),
    ("E normal value '40', snippet sent",   S(value="40", source_snippet=QUOTE)),
    ("F the sentinel as a string, empty snippet", S(value=SENTINEL, source_snippet="")),
]
ENTRY = {"an empty string": ["A empty string, snippet sent", "B empty string, no snippet key"], "a JSON null": ["D JSON null, snippet sent"],
         "a normal value": ["E normal value '40', snippet sent"]}


def make_case(name, provider):
    d = TMP / name; d.mkdir()
    db = ReviewDatabase("u32aprobe", data_root=d)
    db.add_papers([Citation(title="P1", source="pubmed", pmid="1")])
    pid = [r["id"] for r in db.get_papers_by_status("INGESTED")][0]
    seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
    db._conn.commit(); db_path = Path(db.db_path); db.close()
    shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
    arm = next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)
    text = SPEC_PATH.read_text(); assert text.count("enabled_arms: []") == 1
    spec_path = d / "spec.yaml"; spec_path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
    return arm, db_path, spec_path, pid


def fake_openai(content):
    def create(**payload):
        REC["creates"]["openai"] += 1
        return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                 "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": content}}],
                                 "usage": {"prompt_tokens": 100, "completion_tokens": 50, "total_tokens": 150}})

    class FakeOpenAI:
        def __init__(self, **kw):
            REC["constructors"]["openai"].append(sorted(kw))
            self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
    return FakeOpenAI


def fake_anthropic(content):
    def create(**payload):
        REC["creates"]["anthropic"] += 1
        return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                          "content": [{"type": "thinking", "thinking": "t", "signature": "sig"}, {"type": "text", "text": content}],
                          "stop_reason": "end_turn", "stop_sequence": None, "usage": {"input_tokens": 100, "output_tokens": 50}})

    class FakeAnthropic:
        def __init__(self, **kw):
            REC["constructors"]["anthropic"].append(sorted(kw))
            self.messages = type("M", (), {"create": staticmethod(create)})()
    return FakeAnthropic


def probe_of(cls):
    class Probe(cls):
        def __init__(self, *a, **k):
            k["api_key"] = "placeholder-not-a-credential"
            super().__init__(*a, **k)

        def store_result(self, **kw):
            SEEN["handed"] = [copy.deepcopy(s) for s in kw["spans"] if s.get("field_name") == FIELD]
            try:
                out = super().store_result(**kw)
            except Exception as exc:
                SEEN["store"] = f"refused — {type(exc).__name__}: {str(exc)[:150]}"
                raise
            SEEN["store"] = "stored"
            return out
    return Probe


PROBE = {"openai": probe_of(oe.OpenAIExtractor), "anthropic": probe_of(ae.AnthropicExtractor)}
FAKE = {"openai": fake_openai, "anthropic": fake_anthropic}


def short(v, n=90):
    s = repr(v); return s if len(s) <= n else s[:n] + "…"


def state(db_path, arm, pid):
    c = sqlite3.connect(db_path); c.row_factory = sqlite3.Row
    try:
        ext = c.execute("SELECT id, extracted_data, reasoning_trace, input_tokens, output_tokens, reasoning_tokens, cost_usd FROM cloud_extractions "
                        "WHERE arm = ? AND paper_id = ?", (arm, pid)).fetchall()
        span = [tuple(r) for r in c.execute("SELECT s.value, s.source_snippet, s.notes FROM cloud_evidence_spans s JOIN cloud_extractions e "
                                            "ON e.id = s.cloud_extraction_id WHERE e.arm = ? AND e.paper_id = ? AND s.field_name = ?", (arm, pid, FIELD))]
        claim = [tuple(r) for r in c.execute("SELECT event_type, value, source_snippet FROM field_events WHERE arm = ? AND paper_id = ? AND field_name = ?", (arm, pid, FIELD))]
        ci = c.execute("SELECT COUNT(*) FROM claim_inputs WHERE arm = ? AND paper_id = ?", (arm, pid)).fetchone()[0]
        calls = [tuple(r) for r in c.execute("SELECT outcome, outcome_detail FROM run_calls")]
        manifest = [tuple(r) for r in c.execute("SELECT end_status, end_reason FROM run_manifests WHERE cloud_arms_json != '[]' ORDER BY run_id DESC LIMIT 1")]
    finally:
        c.close()
    data = json.loads(ext[0]["extracted_data"]) if ext else None
    return {"extractions": len(ext), "data": data, "ext": dict(ext[0]) if ext else None, "span": span, "claim": claim, "claim_inputs": ci,
            "calls": calls, "manifest": manifest}


def run_case(name, provider, content):
    arm, db_path, spec_path, pid = make_case(name, provider)
    SEEN.clear(); before = REC["creates"][provider]
    with patch.object(oe.openai, "OpenAI", FAKE["openai"](content)), patch.object(ae.anthropic, "Anthropic", FAKE["anthropic"](content)), \
            patch.dict(cli.EXTRACTORS, {provider: PROBE[provider]}), \
            patch.object(rm, "git_state", lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)):
        try:
            cli.run_arm(arm, str(db_path), str(spec_path), None, None); left = None
        except BaseException as e:  # noqa: BLE001
            left = f"{type(e).__name__}: {e}"
    st = state(db_path, arm, pid); st["sends"] = REC["creates"][provider] - before; st["left"] = left
    st["handed"] = SEEN.get("handed"); st["store"] = SEEN.get("store", "store_result not reached")
    return st, (arm, db_path, spec_path, pid)


def field_of(data):
    if not isinstance(data, dict) or not isinstance(data.get("fields"), list):
        return f"(no fields list; keys {sorted(data) if isinstance(data, dict) else type(data).__name__})"
    return [s for s in data["fields"] if isinstance(s, dict) and s.get("field_name") == FIELD]


def main():
    out = []; P = out.append
    P(f"canonical sentinel (from the codebook): {SENTINEL!r}; field under test: {FIELD}; MAX sends are whatever the run makes (counted)")
    # a provider-less base for the parser alone
    arm0, db0, spec0, pid0 = make_case("parser_only", "openai")
    base = CloudExtractorBase(str(db0), str(spec0))
    summary = {}
    P("\n=== PART 1 — six bodies through both transports (FAKE)")
    for label, shape in BODIES:
        resp = response_with(shape)
        parsed = [s for s in base.parse_response_to_spans(copy.deepcopy(resp)) if s["field_name"] == FIELD]
        P(f"\n--- {label}")
        P(f"  sent span: {short(shape, 150)}")
        P(f"  parse_response_to_spans → {[(s['value'], s['source_snippet']) for s in parsed]}")
        for prov in PROVIDERS:
            st, _ = run_case(f"{label[0]}_{prov}", prov, json.dumps(resp))
            handed = [(s.get("value"), s.get("source_snippet"), s.get("notes")) for s in (st["handed"] or [])]
            P(f"  [{prov}] handed to store_result (value, snippet, notes): {handed}")
            P(f"  [{prov}] store: {st['store']}")
            P(f"  [{prov}] sends {st['sends']}; run_calls {st['calls']}; run closed {st['manifest']}; left run_arm: {st['left']}")
            P(f"  [{prov}] cloud_extractions rows {st['extractions']}; extracted_data's span: {short(field_of(st['data']), 160) if st['data'] is not None else '—'}")
            P(f"  [{prov}] cloud_evidence_spans (value, snippet, notes): {st['span']}; field_events (type, value, snippet): {st['claim']}; claim_inputs {st['claim_inputs']}")
            reason = st["store"].split(":", 1)[0] if st["store"] != "stored" else None
            code = None
            if st["store"] != "stored":
                import re
                m = re.search(r"\((BLANK_VALUE|VALUE_WITHOUT_CITATION|[A-Z_]+)\)", st["store"]); code = m.group(1) if m else st["store"][:60]
            summary[(label, prov)] = {"stored": st["store"] == "stored", "span": st["span"], "claim": st["claim"], "code": code, "sends": st["sends"],
                                      "handed": handed, "claim_inputs": st["claim_inputs"]}
    base.close()
    P("\n=== PART 2 — body by transport")
    P("body | openai | anthropic | agree")
    for label, _ in BODIES:
        cells = []
        for prov in PROVIDERS:
            s = summary[(label, prov)]
            cells.append(f"stored: span {s['span']}, claim {s['claim']}" if s["stored"] else f"nothing stored — {s['code']}, {s['sends']} send(s)")
        a, b = summary[(label, "openai")], summary[(label, "anthropic")]
        agree = (a["stored"], a["span"], a["claim"], a["code"], a["sends"]) == (b["stored"], b["span"], b["claim"], b["code"], b["sends"])
        P(f"{label} | {cells[0]} | {cells[1]} | {agree}")
        if a["handed"] != b["handed"]:
            P(f"    (handed to the store differently: openai {a['handed']}; anthropic {b['handed']})")
    P("\n=== PART 3 — the acceptance test's statement at HEAD: 'One response body … driven through both transports yields equal stored values'")
    for what, labels in ENTRY.items():
        for label in labels:
            a, b = summary[(label, "openai")], summary[(label, "anthropic")]
            eq = (a["stored"], a["span"], a["claim"]) == (b["stored"], b["span"], b["claim"])
            P(f"  {what} ({label}): equal stored values {eq} — openai {'stored' if a['stored'] else 'nothing'}, anthropic {'stored' if b['stored'] else 'nothing'}")
    P("\n=== PART 4 — Q6's neighbours (FAKE)")
    resp = response_with(S(value="40", source_snippet=QUOTE)); fenced = "```json\n" + json.dumps(resp) + "\n```"
    for prov in PROVIDERS:
        st, _ = run_case(f"fence_{prov}", prov, fenced)
        d = st["data"]
        P(f"  fenced complete response [{prov}]: store {st['store']}; sends {st['sends']}; extracted_data top-level keys "
          f"{sorted(d) if isinstance(d, dict) else type(d).__name__}; fields held in it {len(d['fields']) if isinstance(d, dict) and isinstance(d.get('fields'), list) else '—'}; "
          f"span row {st['span']}")
    for prov in PROVIDERS:
        st, _ = run_case(f"cols_{prov}", prov, json.dumps(resp))
        e = st["ext"]
        P(f"  stored paper's other columns [{prov}]: reasoning_trace {e['reasoning_trace']!r}; input_tokens {e['input_tokens']}; output_tokens {e['output_tokens']}; "
          f"reasoning_tokens {e['reasoning_tokens']}; cost_usd {e['cost_usd']}")
    P("\n=== the record")
    P(f"fake constructions: openai {len(REC['constructors']['openai'])}, anthropic {len(REC['constructors']['anthropic'])}; keyword sets {sorted({tuple(k) for v in REC['constructors'].values() for k in v})}")
    P(f"provider creates: {REC['creates']}; sleeps {REC['sleeps']}; httpx sends {REC['httpx_send']}; socket connects {REC['socket_connect']}")
    P(f"the real SDK classes were never constructed: openai.OpenAI is the real class outside each case: {openai.OpenAI is REAL['openai']}; anthropic.Anthropic: {anthropic.Anthropic is REAL['anthropic']}; "
      f"every construction above was of a fake (each case patches both module attributes)")
    print("\n".join(out))


def refuse(kind):
    def f(self, *a, **k):
        REC[kind] += 1; raise RuntimeError("no network")
    return f


def nosleep(s):
    REC["sleeps"] += 1


with patch.object(httpx.Client, "send", refuse("httpx_send")), patch.object(socket.socket, "connect", refuse("socket_connect")), \
        patch.object(oe.time, "sleep", nosleep), patch.object(ae.time, "sleep", nosleep):
    main()

"""12al-U33A — FAKE probe for U33's Phase A ("--max-cost counts every paid attempt"; INT-j12-31), on
12ak_U32A/fake_probe_u32a.py's scratch setup and fake SDK classes: `scripts/run_cloud_extraction.run_arm` itself, driven on a fresh
scratch database per case, each transport's SDK class replaced by a fake that returns a response in the SDK's own shape
(`ChatCompletion`; `anthropic.types.Message`) or raises one of the SDK's own exception classes.
Every returned response carries one fixed usage (1,000,000 input tokens, 0 output tokens) and the scratch spec's prices for both cloud
arms are rewritten to 1.00 / 1.00 per million, so by each transport's own formula every call that returns costs $1.00. A call that
raises returns no usage: its cost is not known to the engine or to this probe, and it is counted apart ("raised").
At HEAD:
  PART 1  eleven scenarios (S1–S11) through BOTH transports, each with a ceiling the paid total passes: the calls made (the fake's own
          count, split returned / raised), the run_calls rows by outcome, the sum of cost over every call that returned, the figure
          run() returned (stats["total_cost"]), SUM(cost_usd) in cloud_extractions, what get_progress reports, the papers reached of the
          papers pending, whether a "Cost ceiling" line was printed, and the sleeps asked for.
  PART 2  one table: scenario by transport — paid, counted, stored, stopped or not.
  PART 3  the acceptance test's two statements evaluated at HEAD for S2.
Seams: a fresh scratch ReviewDatabase per case under a temp directory (N papers, each with an eligibility event and one recorded parsed
text); the tracked codebook beside it; a spec copy whose `enabled_arms` names the arm(s) under test and whose two price lines are
rewritten; rm.git_state patched clean; `cli.EXTRACTORS[provider]` a thin subclass of the real transport passing a placeholder key
(never reading the environment) and keeping what run() returns; each transport module's SDK class replaced by the fake; `time.sleep`
a no-op recorder that keeps each requested wait; httpx.Client.send and socket.socket.connect refusing recorders. No server, no provider,
no key, no network, no live database, no wait.
usage, from the repository root: .venv/bin/python fake_probe_u33a.py <tmp dir>"""
import contextlib, copy, io, json, logging, shutil, socket, sqlite3, sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path.cwd())); sys.path.insert(0, str(Path.cwd() / "tests"))
logging.disable(logging.CRITICAL)
import httpx, openai, anthropic
from openai.types.chat import ChatCompletion
from anthropic.types import Message
from engine.cloud import openai_extractor as oe, anthropic_extractor as ae
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.completeness import MAX_COMPLETENESS_ATTEMPTS
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from scripts import run_cloud_extraction as cli
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

TMP = Path(sys.argv[1]); TMP.mkdir(parents=True, exist_ok=True)
SPEC_PATH = Path("review_specs/surgical_autonomy.yaml"); CODEBOOK = Path("data/surgical_autonomy/extraction_codebook.yaml")
CBK = load_codebook(CODEBOOK); SENTINEL = CBK.canonical_absence_sentinel
REC = {"constructors": {"openai": [], "anthropic": []}, "returned": {"openai": 0, "anthropic": 0}, "raised": {"openai": 0, "anthropic": 0},
       "sleeps": [], "httpx_send": 0, "socket_connect": 0}
REAL = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}
FIELD = "sample_size"; QUOTE = "Forty patients were enrolled."
PAPER_TEXT = f"A paper.\n\nSnippet for study_type.\n\n{QUOTE}\n"
ORDER = [f for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier)]
PROVIDERS = ["openai", "anthropic"]
IN_TOK, OUT_TOK, PRICE_IN, PRICE_OUT = 1_000_000, 0, 1.0, 1.0
CALL_COST = IN_TOK * PRICE_IN / 1_000_000 + OUT_TOK * PRICE_OUT / 1_000_000   # each transport's own formula on the fake's usage
SEEN = {}


def base_span(f):
    if f["name"] == "study_type":
        return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.", "confidence": 0.9, "tier": f["tier"]}
    return {"field_name": f["name"], "value": SENTINEL, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}


COMPLETE = {"fields": [base_span(f) for f in ORDER]}
INCOMPLETE = {"fields": [base_span(f) for f in ORDER if f["name"] != FIELD]}                 # one field missing: re-asked
EMPTYVAL = {"fields": [({"field_name": FIELD, "value": "", "source_snippet": QUOTE, "confidence": 0.9, "tier": f["tier"]}
                        if f["name"] == FIELD else base_span(f)) for f in ORDER]}             # complete, refused at the store
BODY = {"complete": json.dumps(COMPLETE), "incomplete": json.dumps(INCOMPLETE), "emptyval": json.dumps(EMPTYVAL),
        "notjson": "this is not JSON", "truncated": json.dumps(COMPLETE)[:200], "refused": None}


def make_case(name, providers, n_papers):
    d = TMP / name; d.mkdir()
    db = ReviewDatabase("u33aprobe", data_root=d)
    db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, n_papers + 1)])
    pids = [r["id"] for r in db.get_papers_by_status("INGESTED")]
    for pid in pids:
        seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
    db._conn.commit(); db_path = Path(db.db_path); db.close()
    shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
    spec = load_review_spec(SPEC_PATH)
    arms = [next(a.name for a in spec.arms if a.provider == p) for p in providers]
    text = SPEC_PATH.read_text(); assert text.count("enabled_arms: []") == 1
    text = text.replace("enabled_arms: []", f"enabled_arms: [{', '.join(arms)}]")
    for a in spec.arms:
        if a.provider in PROVIDERS:
            old = next(l for l in text.splitlines() if l.strip().startswith(f"{a.name}: {{input_per_m"))
            text = text.replace(old, f"    {a.name}: {{input_per_m: {PRICE_IN}, output_per_m: {PRICE_OUT}}}")
    spec_path = d / "spec.yaml"; spec_path.write_text(text)
    return arms, db_path, spec_path, pids


def rate_limit(cls, url):
    return cls("rate limited (fake)", response=httpx.Response(429, request=httpx.Request("POST", url)), body=None)


def behave(provider, kind):
    """What the fake does for one call: returns (content, finish) or raises."""
    if kind == "raise":
        REC["raised"][provider] += 1; raise RuntimeError("generic provider error (fake)")
    if kind == "ratelimit":
        REC["raised"][provider] += 1
        raise (rate_limit(openai.RateLimitError, "https://fake.invalid/v1/chat/completions") if provider == "openai"
               else rate_limit(anthropic.RateLimitError, "https://fake.invalid/v1/messages"))
    REC["returned"][provider] += 1
    return BODY[kind]


def fake_openai(pattern, counter):
    def create(**payload):
        kind = pattern[counter[0] % len(pattern)]; counter[0] += 1
        content = behave("openai", kind)
        finish = {"truncated": "length", "refused": "content_filter"}.get(kind, "stop")
        return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                 "choices": [{"index": 0, "finish_reason": finish, "message": {"role": "assistant", "content": content}}],
                                 "usage": {"prompt_tokens": IN_TOK, "completion_tokens": OUT_TOK, "total_tokens": IN_TOK + OUT_TOK}})

    class FakeOpenAI:
        def __init__(self, **kw):
            REC["constructors"]["openai"].append(sorted(kw))
            self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
    return FakeOpenAI


def fake_anthropic(pattern, counter):
    def create(**payload):
        kind = pattern[counter[0] % len(pattern)]; counter[0] += 1
        content = behave("anthropic", kind)
        stop = {"truncated": "max_tokens", "refused": "refusal"}.get(kind, "end_turn")
        blocks = [{"type": "thinking", "thinking": "t", "signature": "sig"}] + ([{"type": "text", "text": content}] if content is not None else [])
        return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"], "content": blocks,
                          "stop_reason": stop, "stop_sequence": None, "usage": {"input_tokens": IN_TOK, "output_tokens": OUT_TOK}})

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

        def run(self, **kw):
            SEEN.setdefault("run_kwargs", []).append(dict(kw))
            stats = super().run(**kw)
            SEEN.setdefault("stats", []).append(copy.deepcopy(stats))
            return stats
    return Probe


PROBE = {"openai": probe_of(oe.OpenAIExtractor), "anthropic": probe_of(ae.AnthropicExtractor)}
FAKE = {"openai": fake_openai, "anthropic": fake_anthropic}


def state(db_path, arm):
    c = sqlite3.connect(db_path)
    try:
        ext = c.execute("SELECT paper_id, cost_usd FROM cloud_extractions WHERE arm = ? ORDER BY paper_id", (arm,)).fetchall()
        calls = c.execute("SELECT c.outcome, COUNT(*), COUNT(DISTINCT c.paper_id) FROM run_calls c JOIN run_manifests m ON m.run_id = c.run_id "
                          "WHERE m.cloud_arms_json LIKE ? GROUP BY c.outcome ORDER BY c.outcome", (f'%"{arm}"%',)).fetchall()
        reached = c.execute("SELECT COUNT(DISTINCT c.paper_id) FROM run_calls c JOIN run_manifests m ON m.run_id = c.run_id WHERE m.cloud_arms_json LIKE ?",
                            (f'%"{arm}"%',)).fetchone()[0]
        details = [r[0] for r in c.execute("SELECT DISTINCT substr(COALESCE(c.outcome_detail, ''), 1, 60) FROM run_calls c JOIN run_manifests m ON m.run_id = c.run_id "
                                           "WHERE m.cloud_arms_json LIKE ? AND c.outcome = 'error'", (f'%"{arm}"%',))]
        runs = c.execute("SELECT run_id, end_status FROM run_manifests WHERE cloud_arms_json LIKE ? ORDER BY run_id", (f'%"{arm}"%',)).fetchall()
    finally:
        c.close()
    return {"stored": ext, "sum_cost": sum(r[1] for r in ext), "calls": [(o, n) for o, n, _ in calls], "reached": reached, "details": details, "runs": runs}


def progress_of(db_path, spec_path, arm):
    from engine.cloud.base import CloudExtractorBase
    b = CloudExtractorBase(str(db_path), str(spec_path))
    try: return b.get_progress(arm)
    finally: b.close()


def drive(arm, provider, db_path, spec_path, pattern, counter, max_papers, max_cost):
    """One run_arm call under the fakes; returns (stats run() returned or None, printed Cost-ceiling lines, how run_arm was left)."""
    SEEN.clear(); out = io.StringIO()
    with patch.object(oe.openai, "OpenAI", FAKE["openai"](pattern, counter)), patch.object(ae.anthropic, "Anthropic", FAKE["anthropic"](pattern, counter)), \
            patch.dict(cli.EXTRACTORS, {provider: PROBE[provider]}), \
            patch.object(rm, "git_state", lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)), contextlib.redirect_stdout(out):
        try:
            cli.run_arm(arm, str(db_path), str(spec_path), max_papers, max_cost); left = None
        except BaseException as e:  # noqa: BLE001
            left = f"{type(e).__name__}: {str(e)[:100]}"
    stats = SEEN["stats"][-1] if SEEN.get("stats") else None
    return stats, [l for l in out.getvalue().splitlines() if "Cost ceiling" in l], left, SEEN.get("run_kwargs")


SCENARIOS = [  # label, pattern (cycled over the calls of the case), papers, ceiling
    ("S1 every paper complete at its first attempt", ["complete"], 3, 1.5),
    ("S2 every attempt incomplete, to exhaustion", ["incomplete"], 3, 1.5),
    ("S3 incomplete, then complete", ["incomplete", "complete"], 4, 2.5),
    ("S4 a generic error, then complete", ["raise", "complete"], 3, 1.5),
    ("S5 a rate-limit error (no retry-after), then complete", ["ratelimit", "complete"], 3, 1.5),
    ("S6a every response truncated", ["truncated"], 3, 1.5),
    ("S6b every response refused", ["refused"], 3, 1.5),
    ("S7 every response not JSON", ["notjson"], 3, 1.5),
    ("S8 complete response the store refuses (an empty value)", ["emptyval"], 3, 1.5),
    ("S9 a ceiling of 0, every paper complete", ["complete"], 3, 0.0),
    ("S10 two papers, the first alone passes the ceiling", ["complete"], 2, 0.5),
]


def main():
    out = []; P = out.append; table = []
    P(f"fixed usage per returned call: {IN_TOK} input tokens, {OUT_TOK} output tokens; scratch prices {PRICE_IN} / {PRICE_OUT} per million for both cloud arms; "
      f"so each call that returns costs ${CALL_COST:.2f} by each transport's formula. MAX_COMPLETENESS_ATTEMPTS = {MAX_COMPLETENESS_ATTEMPTS}; the outer loop is range(3).")
    P("\n=== PART 1 — the scenarios through both transports (FAKE)")
    for label, pattern, n, ceiling in SCENARIOS:
        P(f"\n--- {label}: {n} papers pending, --max-cost {ceiling}")
        for prov in PROVIDERS:
            key = label.split()[0]
            arms, db_path, spec_path, pids = make_case(f"{key}_{prov}", [prov], n); arm = arms[0]
            r0, x0, s0 = REC["returned"][prov], REC["raised"][prov], len(REC["sleeps"])
            stats, printed, left, kw = drive(arm, prov, db_path, spec_path, pattern, [0], None, ceiling)
            st = state(db_path, arm); ret, rai = REC["returned"][prov] - r0, REC["raised"][prov] - x0
            paid = ret * CALL_COST; prog = progress_of(db_path, spec_path, arm)
            counted = stats["total_cost"] if stats else None
            P(f"  [{prov}] run() was given {kw}; left run_arm: {left}")
            P(f"  [{prov}] calls made {ret + rai} (returned {ret}, raised {rai}); run_calls rows {st['calls']}; error details {st['details']}")
            P(f"  [{prov}] paid = sum of cost over every call that returned: ${paid:.2f}" + (f" (+ {rai} raised call(s) of unknown cost)" if rai else ""))
            P(f"  [{prov}] run() returned extracted {stats['extracted'] if stats else '—'}, failed {stats['failed'] if stats else '—'}, total_cost {counted}")
            P(f"  [{prov}] cloud_extractions rows (paper, cost_usd) {st['stored']}; SUM(cost_usd) {st['sum_cost']}; get_progress total_cost_usd {prog['total_cost_usd']}")
            P(f"  [{prov}] papers reached {st['reached']} of {n}; printed: {printed or 'no Cost-ceiling line'}; sleeps asked for in this case {REC['sleeps'][s0:]}")
            table.append((key, prov, paid, rai, counted, len(st["stored"]), st["reached"], n, bool(printed)))
    # S11a — one arm run twice on one database
    P("\n--- S11a one arm run twice on one database (4 papers, every call complete, --max-cost 1.5 both times)")
    for prov in PROVIDERS:
        arms, db_path, spec_path, pids = make_case(f"S11a_{prov}", [prov], 4); arm = arms[0]; counter = [0]
        for k in (1, 2):
            r0 = REC["returned"][prov]
            stats, printed, left, kw = drive(arm, prov, db_path, spec_path, ["complete"], counter, None, 1.5)
            st = state(db_path, arm); ret = REC["returned"][prov] - r0
            P(f"  [{prov}] invocation {k}: calls {ret}, paid ${ret * CALL_COST:.2f}; run() returned total_cost {stats['total_cost']}, extracted {stats['extracted']}; "
              f"SUM(cost_usd) on the database now {st['sum_cost']}; printed {printed or 'no Cost-ceiling line'}")
            table.append((f"S11a.{k}", prov, ret * CALL_COST, 0, stats["total_cost"], len(st["stored"]), st["reached"], 4, bool(printed)))
    # S11b — two arms in one invocation, as main() loops run_arm over them with the one args.max_cost
    P("\n--- S11b two arms in one invocation (run_arm once per arm with the same --max-cost 1.5, as main()'s loop calls it; 3 papers, every call complete)")
    arms, db_path, spec_path, pids = make_case("S11b_both", PROVIDERS, 3); total_paid = 0.0
    for prov, arm in zip(PROVIDERS, arms):
        r0 = REC["returned"][prov]
        stats, printed, left, kw = drive(arm, prov, db_path, spec_path, ["complete"], [0], None, 1.5)
        st = state(db_path, arm); ret = REC["returned"][prov] - r0; total_paid += ret * CALL_COST
        P(f"  [{prov}] arm {arm}: calls {ret}, paid ${ret * CALL_COST:.2f}; run() returned total_cost {stats['total_cost']}; papers reached {st['reached']} of 3; printed {printed or 'no Cost-ceiling line'}")
        table.append(("S11b", prov, ret * CALL_COST, 0, stats["total_cost"], len(st["stored"]), st["reached"], 3, bool(printed)))
    P(f"  the invocation's paid total over both arms: ${total_paid:.2f} against one --max-cost of 1.5")
    P("\n=== PART 2 — scenario by transport")
    P("scenario | transport | paid (returned calls) | raised calls | counted (stats.total_cost) | stored papers | papers reached / pending | Cost-ceiling line printed")
    for key, prov, paid, rai, counted, stored, reached, n, stopped in table:
        P(f"{key} | {prov} | ${paid:.2f} | {rai} | {counted} | {stored} | {reached} / {n} | {stopped}")
    P("\n=== PART 3 — the acceptance test's two statements at HEAD, for S2 (every response incomplete, at a fixed cost)")
    for key, prov, paid, rai, counted, stored, reached, n, stopped in table:
        if key == "S2":
            P(f"  [{prov}] 'the run stops once paid cost passes the ceiling': {stopped and reached < n} — paid ${paid:.2f} against a ceiling of 1.5, papers reached {reached} of {n}, Cost-ceiling line printed {stopped}")
            P(f"  [{prov}] 'the reported total equals the sum over every call made': {counted == paid} — reported {counted}, sum over every call made ${paid:.2f}")
    P("\n=== the record")
    P(f"fake constructions: openai {len(REC['constructors']['openai'])}, anthropic {len(REC['constructors']['anthropic'])}; keyword sets {sorted({tuple(k) for v in REC['constructors'].values() for k in v})}")
    P(f"provider calls: returned {REC['returned']}, raised {REC['raised']}; httpx sends {REC['httpx_send']}; socket connects {REC['socket_connect']}")
    P(f"sleeps: time.sleep was replaced for the whole probe; it was asked {len(REC['sleeps'])} time(s) for {sorted(set(REC['sleeps']))} seconds and waited for none")
    P(f"the real SDK classes were never constructed: openai.OpenAI is the real class outside each case: {openai.OpenAI is REAL['openai']}; anthropic.Anthropic: {anthropic.Anthropic is REAL['anthropic']}; "
      f"every construction above was of a fake (each case patches both module attributes)")
    print("\n".join(out))


def refuse(kind):
    def f(self, *a, **k):
        REC[kind] += 1; raise RuntimeError("no network")
    return f


def nosleep(s):
    REC["sleeps"].append(s)


with patch.object(httpx.Client, "send", refuse("httpx_send")), patch.object(socket.socket, "connect", refuse("socket_connect")), \
        patch.object(oe.time, "sleep", nosleep), patch.object(ae.time, "sleep", nosleep):
    main()

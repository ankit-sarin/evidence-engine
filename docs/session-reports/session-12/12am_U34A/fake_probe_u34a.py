"""12am-U34A — FAKE probe for U34's Phase A ("A non-integer `retry-after` does not abort the run"; INT-j12-32), on
12al_U33A/fake_probe_u33a.py's scratch setup and fake SDK classes: `scripts/run_cloud_extraction.run_arm` itself, driven on a fresh
scratch database per case (three papers pending), each transport's SDK class replaced by a fake whose call returns a complete response
in the SDK's own shape (`ChatCompletion`; `anthropic.types.Message`) or raises one of the pinned SDK's own exception classes, built
the way the SDK's own `_make_status_error` builds it: `<Class>(err_msg, response=<httpx.Response>, body=<body>)` around an
`httpx.Response` made in memory that carries the header under test (a response object in memory is not a client and not a request).
At HEAD:
  PART 0  what the pinned SDKs' own parser (`BaseClient._parse_retry_after_header`, called as a plain function with no client) returns
          for each header set, beside what `int()` does with the retry-after value; what the real `time.sleep` does with -1 (it raises
          at once or returns at once; it cannot wait); whether each SDK's RateLimitError can be constructed with response=None.
  PART 1  each header value H1–H12 on the FIRST attempt of the first paper, every later call complete, through BOTH transports.
  PART 2  the third attempt of three: two rate-limit errors with no retry-after, then one carrying the header (H1 as the control, H2,
          each H3 form, H9 as the control).
  PART 3  beside the row (Q6): another status error of the pinned SDK that carries retry-after "45" (a 503; for anthropic a 529 too).
  PART 4  one table: header value by transport — returned or raised, waits requested, papers attempted.
  PART 5  the acceptance test's statement, "does not raise out of the run", at HEAD for H2 and for each H3 form.
Seams (the form's): a fresh scratch ReviewDatabase per case under a temp directory; the tracked codebook beside it; a spec copy whose
`enabled_arms` names the arm under test; rm.git_state patched clean; `cli.EXTRACTORS[provider]` a thin subclass of the real transport
passing a placeholder key (never reading the environment) and keeping what run() returned or raised; each transport module's SDK class
replaced by the fake; httpx.Client.send and socket.socket.connect refusing recorders. `time.sleep` in both transport modules is a
recorder that keeps every value it is given and waits for none; for a NEGATIVE value only it then calls the real `time.sleep`, which on
this Python raises without waiting (PART 0 shows it), so the run meets what the real function would do. No server, no provider, no
key, no network, no live database, no wait.
usage, from the repository root: .venv/bin/python fake_probe_u34a.py <tmp dir>"""
import contextlib, io, json, logging, shutil, socket, sqlite3, sys, time
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path.cwd())); sys.path.insert(0, str(Path.cwd() / "tests"))
logging.disable(logging.CRITICAL)
import importlib.metadata as md
import httpx, openai, anthropic
from openai.types.chat import ChatCompletion
from anthropic.types import Message
from openai._base_client import BaseClient as OBase
from anthropic._base_client import BaseClient as ABase
from engine.cloud import openai_extractor as oe, anthropic_extractor as ae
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
REAL = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}; REAL_SLEEP = time.sleep
REC = {"constructors": {"openai": 0, "anthropic": 0}, "returned": 0, "raised": 0, "sleeps": [], "real_sleep_negative": [], "httpx_send": 0, "socket_connect": 0}
PROVIDERS = ["openai", "anthropic"]; N_PAPERS = 3
ORDER = [f for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier)]
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
URL = {"openai": "https://fake.invalid/v1/chat/completions", "anthropic": "https://fake.invalid/v1/messages"}
SDK = {"openai": openai, "anthropic": anthropic}; PARSER = {"openai": OBase._parse_retry_after_header, "anthropic": ABase._parse_retry_after_header}
SEEN = {}


def span(f):
    if f["name"] == "study_type":
        return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.", "confidence": 0.9, "tier": f["tier"]}
    return {"field_name": f["name"], "value": SENTINEL, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}


COMPLETE = json.dumps({"fields": [span(f) for f in ORDER]})
# the three HTTP-date forms of RFC 9110 §5.6.7, each for one fixed instant in the past (so the SDK's parser returns a negative number of seconds)
DATES = {"IMF-fixdate": "Wed, 21 Oct 2026 07:28:00 GMT", "rfc850": "Wednesday, 21-Oct-26 07:28:00 GMT", "asctime": "Wed Oct 21 07:28:00 2026"}
# label -> the response's headers (None = a RateLimitError whose response is None, built outside its constructor: H12)
HEADERS = {
    "H1 retry-after '45'": {"retry-after": "45"},
    "H2 retry-after '1.5'": {"retry-after": "1.5"},
    **{f"H3 retry-after HTTP date, {k} '{v}'": {"retry-after": v} for k, v in DATES.items()},
    "H4 retry-after '0'": {"retry-after": "0"},
    "H5 retry-after '-1'": {"retry-after": "-1"},
    "H6 retry-after '' (empty)": {"retry-after": ""},
    "H7 retry-after 'soon'": {"retry-after": "soon"},
    "H8 retry-after '9999999999'": {"retry-after": "9999999999"},
    "H9 no retry-after header": {},
    "H10 'Retry-After: 45' (other letter case)": {"Retry-After": "45"},
    "H11a retry-after-ms '1500', no retry-after": {"retry-after-ms": "1500"},
    "H11b x-should-retry 'false', no retry-after": {"x-should-retry": "false"},
    "H12 RateLimitError with response None (built outside its constructor)": None,
}


def status_error(provider, cls_name, status, headers):
    """The SDK's own class, built as its _make_status_error builds it (PART 0 quotes the constructor's refusal of response=None)."""
    cls = getattr(SDK[provider]._exceptions, cls_name)   # the SDK's own module of exception classes (a 529's class is not re-exported at the package top)
    if headers is None:
        e = cls.__new__(cls); Exception.__init__(e, "rate limited (fake, response None)"); e.response = None; e.body = None; e.message = "rate limited (fake, response None)"
        return e
    resp = httpx.Response(status, headers=headers, request=httpx.Request("POST", URL[provider]))
    return cls(f"status {status} (fake)", response=resp, body=None)


def make_case(name, provider):
    d = TMP / name; d.mkdir()
    db = ReviewDatabase("u34aprobe", data_root=d)
    db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, N_PAPERS + 1)])
    pids = [r["id"] for r in db.get_papers_by_status("INGESTED")]
    for pid in pids:
        seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
    db._conn.commit(); db_path = Path(db.db_path); db.close()
    shutil.copy2(CODEBOOK, db_path.parent / "extraction_codebook.yaml")
    spec = load_review_spec(SPEC_PATH); arm = next(a.name for a in spec.arms if a.provider == provider)
    text = SPEC_PATH.read_text(); assert text.count("enabled_arms: []") == 1
    spec_path = d / "spec.yaml"; spec_path.write_text(text.replace("enabled_arms: []", f"enabled_arms: [{arm}]"))
    return arm, db_path, spec_path


def fake_client(provider, script, counter):
    """script: a list of exceptions-to-raise (or None = return complete) for calls 1..n; every call after it returns complete."""
    def create(**payload):
        k = counter[0]; counter[0] += 1
        exc = script[k] if k < len(script) else None
        if exc is not None:
            REC["raised"] += 1; raise exc
        REC["returned"] += 1
        if provider == "openai":
            return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                     "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": COMPLETE}}],
                                     "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "total_tokens": 1100}})
        return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                          "content": [{"type": "thinking", "thinking": "t", "signature": "sig"}, {"type": "text", "text": COMPLETE}],
                          "stop_reason": "end_turn", "stop_sequence": None, "usage": {"input_tokens": 1000, "output_tokens": 100}})

    class Fake:
        def __init__(self, **kw):
            REC["constructors"][provider] += 1
            if provider == "openai":
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
            else:
                self.messages = type("M", (), {"create": staticmethod(create)})()
    return Fake


def probe_of(cls):
    class Probe(cls):
        def __init__(self, *a, **k):
            k["api_key"] = "placeholder-not-a-credential"; super().__init__(*a, **k)

        def run(self, **kw):
            try:
                stats = super().run(**kw)
            except BaseException as e:  # noqa: BLE001
                SEEN["run"] = ("raised", f"{type(e).__name__}: {str(e)[:110]}"); raise
            SEEN["run"] = ("returned", dict(stats)); return stats
    return Probe


PROBE = {"openai": probe_of(oe.OpenAIExtractor), "anthropic": probe_of(ae.AnthropicExtractor)}


def state(db_path):
    c = sqlite3.connect(db_path)
    try:
        calls = c.execute("SELECT outcome, COUNT(*) FROM run_calls GROUP BY outcome ORDER BY outcome").fetchall()
        papers = [r[0] for r in c.execute("SELECT DISTINCT paper_id FROM run_calls ORDER BY paper_id")]
        details = [r[0] for r in c.execute("SELECT DISTINCT substr(COALESCE(outcome_detail, ''), 1, 50) FROM run_calls WHERE outcome = 'error'")]
        runs = c.execute("SELECT end_status, substr(COALESCE(end_reason, ''), 1, 120) FROM run_manifests ORDER BY run_id").fetchall()
        stored = c.execute("SELECT COUNT(*) FROM cloud_extractions").fetchone()[0]
    finally:
        c.close()
    return calls, papers, details, runs, stored


def drive(name, provider, script):
    arm, db_path, spec_path = make_case(name, provider)
    SEEN.clear(); out = io.StringIO(); s0 = len(REC["sleeps"]); counter = [0]
    with patch.object(oe.openai, "OpenAI", fake_client("openai", script, counter)), patch.object(ae.anthropic, "Anthropic", fake_client("anthropic", script, counter)), \
            patch.dict(cli.EXTRACTORS, {provider: PROBE[provider]}), \
            patch.object(rm, "git_state", lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)), contextlib.redirect_stdout(out):
        try:
            cli.run_arm(arm, str(db_path), str(spec_path), None, None); left = "returned"
        except BaseException as e:  # noqa: BLE001
            left = f"raised {type(e).__name__}: {str(e)[:90]}"
    calls, papers, details, runs, stored = state(db_path)
    report = [l for l in out.getvalue().splitlines() if l.startswith(arm + ": paid")]
    return {"run": SEEN.get("run"), "run_arm": left, "sleeps": REC["sleeps"][s0:], "calls_made": counter[0], "run_calls": calls, "papers": papers,
            "details": details, "manifest": runs, "stored": stored, "report": report}


def show(P, prov, r):
    kind, val = r["run"]
    P(f"  [{prov}] run() {kind}" + (f" {val}" if kind == "raised" else f": extracted {val['extracted']}, failed {val['failed']}, paid_cost {val['paid_cost']:.6f}, "
                                                                        f"calls_returned {val['calls_returned']}, calls_raised {val['calls_raised']}"))
    P(f"  [{prov}] time.sleep was given {r['sleeps']}; provider calls made {r['calls_made']}; papers attempted {len(r['papers'])} of {N_PAPERS} {r['papers']}; stored {r['stored']}")
    P(f"  [{prov}] run_arm {r['run_arm']}; the run's manifest (end_status, end_reason) {r["manifest"][-1]}; manifests on the scratch database {len(r["manifest"])} (the first is the fixture's seed, never closed)")
    P(f"  [{prov}] run_calls rows {r['run_calls']}; error details {r['details']}; report line {r['report']}")


def main():
    out = []; P = out.append; table = []
    P("installed (importlib.metadata): " + ", ".join(f"{p} {md.version(p)}" for p in ("openai", "anthropic", "httpx")))
    P("\n=== PART 0 — the pinned SDKs' own parser on each header set, beside int() on the retry-after value (no client; the parser is called as a plain function)")
    for label, h in HEADERS.items():
        if h is None: continue
        hh = httpx.Headers(h); ra = hh.get("retry-after")
        try: i = repr(int(ra)) if ra else f"not called (value {ra!r} is falsy: the handlers take their backoff)"
        except ValueError as e: i = f"ValueError: {e}"
        got = {}
        for prov in PROVIDERS:
            v = PARSER[prov](None, hh); got[prov] = "None" if v is None else ("a negative float (date in the past, minus now)" if "HTTP date" in label else repr(v))
        P(f"  {label}: headers.get('retry-after') -> {ra!r}; int() -> {i}; SDK parser -> openai {got['openai']}; anthropic {got['anthropic']}")
    P(f"  httpx.Headers is case-insensitive: httpx.Headers({{'Retry-After': '45'}}).get('retry-after') -> {httpx.Headers({'Retry-After': '45'}).get('retry-after')!r}; type(exc.response.headers) "
      f"-> {type(status_error('openai', 'RateLimitError', 429, {}).response.headers).__module__}.{type(status_error('openai', 'RateLimitError', 429, {}).response.headers).__name__}")
    t0 = time.monotonic()
    try: REAL_SLEEP(-1); neg = "returned at once"
    except Exception as e: neg = f"raised {type(e).__name__}: {e}"
    P(f"  the real time.sleep(-1) on Python {sys.version.split()[0]}: {neg} (elapsed {time.monotonic() - t0:.4f} s)")
    for prov in PROVIDERS:
        try: SDK[prov].RateLimitError("x", response=None, body=None); c = "constructed"
        except Exception as e: c = f"refused by its constructor: {type(e).__name__}: {e}"
        P(f"  {prov}.RateLimitError('x', response=None, body=None): {c}")

    P("\n=== PART 1 — each header on the FIRST attempt of the first paper, every later call complete (FAKE)")
    for label, h in HEADERS.items():
        P(f"\n--- {label}")
        for prov in PROVIDERS:
            key = label.split()[0]
            r = drive(f"p1_{key}_{len(table)}_{prov}", prov, [status_error(prov, "RateLimitError", 429, h)])
            show(P, prov, r); table.append((label, "first attempt", prov, r))
    P("\n=== PART 2 — the THIRD attempt of three: two rate-limit errors with no retry-after, then one carrying the header (FAKE)")
    third = ["H1 retry-after '45'", "H2 retry-after '1.5'", *[k for k in HEADERS if k.startswith("H3")], "H9 no retry-after header"]
    for label in third:
        P(f"\n--- {label}, on attempt 3 of 3")
        for prov in PROVIDERS:
            script = [status_error(prov, "RateLimitError", 429, {}), status_error(prov, "RateLimitError", 429, {}), status_error(prov, "RateLimitError", 429, HEADERS[label])]
            r = drive(f"p2_{label.split()[0]}_{len(table)}_{prov}", prov, script)
            show(P, prov, r); table.append((label, "third attempt", prov, r))
    P("\n=== PART 3 — beside the row: another status error of the pinned SDK carrying retry-after '45' on the first attempt (FAKE); it reaches the sibling `except Exception`")
    for prov, cls_name, status in [("openai", "InternalServerError", 503), ("anthropic", "InternalServerError", 503), ("anthropic", "OverloadedError", 529)]:
        P(f"\n--- {prov}.{cls_name} ({status}) with retry-after '45'")
        r = drive(f"p3_{cls_name}_{status}_{prov}", prov, [status_error(prov, cls_name, status, {"retry-after": "45"})])
        show(P, prov, r)
    P("\n=== PART 4 — header value by transport")
    P("header | attempt | transport | run() | waits requested (time.sleep's arguments) | papers attempted of 3 | run_arm closed the run")
    for label, att, prov, r in table:
        kind, val = r["run"]
        P(f"{label} | {att} | {prov} | {kind}{' ' + val.split(':')[0] if kind == 'raised' else ''} | {r['sleeps']} | {len(r['papers'])} | {r['manifest'][-1][0] if r['manifest'] else '—'}")
    P("\n=== PART 5 — the acceptance test's statement at HEAD: 'A rate-limit error whose header is `1.5`, or an HTTP date, does not raise out of the run'")
    for label, att, prov, r in table:
        if label.startswith(("H2", "H3")):
            P(f"  [{prov}] {label}, {att}: does not raise out of the run: {r['run'][0] == 'returned'} — run() {r['run'][0]}{'' if r['run'][0] == 'returned' else ' ' + r['run'][1]}")
    P("\n=== the record")
    P(f"fake constructions: {REC['constructors']}; provider calls returned {REC['returned']}, raised {REC['raised']}; httpx sends {REC['httpx_send']}; socket connects {REC['socket_connect']}")
    P(f"sleeps: time.sleep in both transport modules was replaced for the whole probe; it was asked {len(REC['sleeps'])} time(s), for the values {sorted(set(REC['sleeps']))}, and waited for none")
    P(f"the real time.sleep was called by the recorder for negative values only: {REC['real_sleep_negative']}")
    P(f"the real SDK classes were never constructed: openai.OpenAI is the real class outside each case: {openai.OpenAI is REAL['openai']}; anthropic.Anthropic: {anthropic.Anthropic is REAL['anthropic']}; "
      f"every construction above was of a fake (each case patches both module attributes)")
    print("\n".join(out))


def refuse(kind):
    def f(self, *a, **k):
        REC[kind] += 1; raise RuntimeError("no network")
    return f


def nosleep(s):
    REC["sleeps"].append(s)
    if isinstance(s, (int, float)) and s < 0:
        t0 = time.monotonic()
        try:
            REAL_SLEEP(s)   # a negative value: the real function raises at once or returns at once; it cannot wait
        except BaseException as e:  # noqa: BLE001
            REC["real_sleep_negative"].append((s, f"raised {type(e).__name__}", round(time.monotonic() - t0, 4))); raise
        REC["real_sleep_negative"].append((s, "returned", round(time.monotonic() - t0, 4)))


with patch.object(httpx.Client, "send", refuse("httpx_send")), patch.object(socket.socket, "connect", refuse("socket_connect")), \
        patch.object(oe.time, "sleep", nosleep), patch.object(ae.time, "sleep", nosleep):
    main()

"""Shared Ollama client with HTTP-level timeouts and wall-clock watchdog.

All batch runners (FT screener, extractor, auditor, screener, PDF parser)
should call `ollama_chat(...)` instead of `ollama.chat(...)` directly.
This provides:
  1. HTTP-level connect/read timeouts via httpx
  2. Wall-clock watchdog via concurrent.futures: the point at which a request is
     late. No request is sent while the previous one is alive (U21, R761(c))
  3. Retry logic with configurable attempts and delay, for a request that ended in
     an error other than a read timeout; a read timeout goes to the recovery restart
  4. Structured WARNING logging on every timeout event
  5. An input-fit guard on every call (INPUT-FIT-01): an input that cannot fit
     the model's context is refused before it is sent, and an input the
     runtime truncated or silently dropped part of fails loudly after the call
"""

import contextvars
import ipaddress
import json
import logging
import os
import re
import shlex
import subprocess
import time
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor, TimeoutError as FuturesTimeoutError
from pathlib import Path
from urllib.parse import urlsplit

import httpx
import ollama
from ollama._client import _parse_host

from engine.utils.ollama_lock import foreign_lock_held

logger = logging.getLogger(__name__)

# Opt-out for harnesses that must never restart the service — a runtime-version
# A/B talking to a second Ollama on another port, say, where restarting the
# systemd unit would neither help nor be in scope. QUALGAP-01 achieved this by
# monkeypatching `_restart_ollama_and_retry` from the outside; this is the
# supported switch that replaces that.
RESTART_OPT_OUT_ENV = "EVIDENCE_ENGINE_NO_OLLAMA_RESTART"


def restart_disabled() -> bool:
    """True if the last-resort service restart has been switched off explicitly."""
    return os.environ.get(RESTART_OPT_OUT_ENV, "").strip().lower() not in ("", "0", "false", "no")

# ── HTTP-level timeouts (Layer 1) ────────────────────────────────────

_HTTP_CONNECT_TIMEOUT = 30.0   # seconds to establish TCP connection
_HTTP_READ_TIMEOUT = 900.0     # permissive — prompt eval on 32K+ chars can take
                               # several minutes with no bytes; this ends a request
                               # (U21, R761(c)(i)), the watchdog only marks it late

_httpx_timeout = httpx.Timeout(
    connect=_HTTP_CONNECT_TIMEOUT,
    read=_HTTP_READ_TIMEOUT,
    write=30.0,
    pool=30.0,
)

# How long after its send a request can still be running by its own timeouts. The wait
# after the watchdog runs to here, past the read timeout's own clock, which starts only
# after connect and write, so the read timeout is what ends a silent request (N23). A
# worker alive beyond this is the sixth ending (R762(c)).
_REQUEST_BOUND = _httpx_timeout.pool + _httpx_timeout.connect + _httpx_timeout.write + _httpx_timeout.read

# ── The one Ollama host (U18, R721(b)) ───────────────────────────────
# Read once, at first import, as the library reads it: `OLLAMA_HOST`, else the
# library's default. Every engine read of the server uses this host — the chat
# client below, the digest read and the preflight's ps (both through that
# client), and the restart poll. `open_run` refuses a host that is not loopback
# (R721(c)). A client rebound in-process after import is not a supported path
# and is not refused (R722(c)); `analysis/eval/run_qualgap01.py` is the one site
# that does it.

_OLLAMA_HOST = _parse_host(os.getenv("OLLAMA_HOST"))
_SERVICE_PORT = urlsplit(_parse_host(None)).port


def ollama_host() -> str:
    """The Ollama server every engine read uses, resolved at import."""
    return _OLLAMA_HOST


def _build_client(**kwargs) -> ollama.Client:
    """The engine client, on the resolved host. `kwargs` reach httpx (a test's transport)."""
    return ollama.Client(host=ollama_host(), timeout=_httpx_timeout, **kwargs)


def is_loopback_host(host: str) -> bool:
    """True for a loopback address on any port: `localhost`, 127.0.0.0/8 or ::1."""
    name = urlsplit(_parse_host(host)).hostname or ""
    if name == "localhost":
        return True
    try:
        return ipaddress.ip_address(name).is_loopback
    except ValueError:
        return False


def is_local_service_host(host: str) -> bool:
    """True for the local systemd service: loopback, on the library's default port."""
    return is_loopback_host(host) and urlsplit(_parse_host(host)).port == _SERVICE_PORT


_client = _build_client()

# ── Wall-clock watchdog limits (Layer 2) ─────────────────────────────
# Keyed by regex pattern matched against model name.
# Order matters: first match wins.

MODEL_TIMEOUTS: dict[str, float] = {
    r"8b":  300.0,   # 5 min for 8B models
    r"27b": 600.0,   # 10 min for 27B models
    r"32b": 900.0,   # 15 min for 32B models
    r"70b": 1200.0,  # 20 min for 70B models
}

_DEFAULT_WALL_TIMEOUT = 600.0  # fallback if no pattern matches

# ── Retry defaults ───────────────────────────────────────────────────

DEFAULT_MAX_RETRIES = 2
DEFAULT_RETRY_DELAY = 30  # seconds

# ── Input fit (INPUT-FIT-01) ─────────────────────────────────────────
#
# PROVISIONAL under CONST-PROV-01. Both ratios are tokens per character of
# message text, from one measurement on this host: the 418 screening calls of
# SCREEN-AUTH-01 Phase 2f (committed outputs, 8a7dc4f), their request text
# rebuilt offline and divided into Ollama's own prompt_eval_count. Observed
# range 0.1917 (gemma3:27b) to 0.2586 (qwen3:8b), median ~0.21 (INPUT-FIT-01
# Phase 2 stop report). Ollama reported identical counts for 172 of 172
# identical request pairs, so the prompt cache does not lower the count.
#
# RATIO_MIN answers "can this input possibly fit?". It is the smallest ratio
# observed, rounded down, so chars x RATIO_MIN is a LOW estimate: an input
# refused at it cannot fit however favourably it tokenizes. It is deliberately
# not a worst-case ratio — at ~0.43 the pre-call check refused 97 of 415 judge
# Pass-2 prompts that do fit. The post-call check is the guarantee that nothing
# was cut.
#
# Measured on marked Pass-1 text in 12g (12g_RA-B.md RB-5; 12g_RB-A.md §7): 0.258
# tokens per request character at the median, 0.297 at most, both above
# RATIO_MIN (A-8, R564).
RATIO_MIN = 0.19

# RATIO_DROP answers "did the model see all of it?". Half the observed minimum:
# a count below chars x RATIO_DROP means roughly half the text or more never
# reached the model — the silent middle-message drop that logs no truncation
# WARN (INPUT-FIT-01 Phase 1, extractor Pass 2). No observed call comes near it.
RATIO_DROP = 0.10

# Ollama 0.21.0's default context when neither OLLAMA_CONTEXT_LENGTH nor
# options.num_ctx is set, before it is clamped to the model's trained context.
# A runtime property, not a model property: observed in the journal's load lines
# as `msg="requested context size too large for model" num_ctx=262144` and as
# `KvSize:262144` for models trained on 262,144 tokens. Re-verify on any Ollama
# version change.
SERVER_DEFAULT_CTX = 262_144

# Where the local service's OLLAMA_CONTEXT_LENGTH would be set. Read as files —
# the drop-in is where this host keeps Ollama's environment — never through
# systemctl, which the test suite's service-call fence refuses by design.
SERVICE_UNIT_FILE = Path("/etc/systemd/system/ollama.service")
SERVICE_DROPIN_DIR = Path("/etc/systemd/system/ollama.service.d")

_CEILING_CACHE: dict[tuple[str, str], tuple[int, int | None]] = {}

#: The digest `ollama_chat`'s per-call check just read for this call (U18 commit 2),
#: set around the input-fit read so the trained-context cache is keyed by the model
#: the call will reach, not by the server it is on. `None` outside a run.
_CALL_DIGEST: contextvars.ContextVar = contextvars.ContextVar("call_digest", default=None)


class InputFitError(Exception):
    """Base class of the input-fit guard's refusals (INPUT-FIT-01).

    Deliberately an `Exception`, not a `RuntimeError`: `ollama_chat` turns a
    RuntimeError from its restart path into a TimeoutError, and an input that
    does not fit is not a timeout. It is raised outside the retry handlers, so
    it is never retried — the same input gets the same answer.

    Every field is available both as an attribute and in `fields`.
    """

    def __init__(self, message: str, **fields):
        super().__init__(message)
        self.fields = fields
        for name, value in fields.items():
            setattr(self, name, value)


class CeilingUnavailable(InputFitError):
    """The model's trained context could not be read, so no call is made."""

    def __init__(self, *, model: str, reason: str):
        super().__init__(
            f"cannot resolve the context ceiling for {model}: {reason}. The call "
            "was not sent; a guard that cannot read its ceiling must not guess one.",
            model=model, reason=reason,
        )


class InputOverflow(InputFitError):
    """Refused before the call: even the low estimate reaches the ceiling."""

    def __init__(self, *, model: str, chars: int, estimate_low: float, ceiling: int):
        super().__init__(
            f"input cannot fit {model}: at least {estimate_low:,.0f} tokens "
            f"({chars:,} characters x {RATIO_MIN}) against a ceiling of {ceiling:,}. "
            "Nothing was sent.",
            model=model, chars=chars, estimate_low=estimate_low, ceiling=ceiling,
        )


class InputTruncated(InputFitError):
    """After the call: the runtime evaluated a full window, so it cut the input."""

    def __init__(self, *, model: str, count: int, ceiling: int, chars: int):
        super().__init__(
            f"input truncated by the runtime for {model}: prompt_eval_count "
            f"{count:,} reached the ceiling of {ceiling:,} ({chars:,} characters "
            "sent). done_reason cannot report this.",
            model=model, count=count, ceiling=ceiling, chars=chars,
        )


class InputDropped(InputFitError):
    """After the call: far fewer tokens were evaluated than the text could hold."""

    def __init__(self, *, model: str, count: int, chars: int, floor: float, ceiling: int):
        super().__init__(
            f"input partly dropped for {model}: prompt_eval_count {count:,} is below "
            f"the floor of {floor:,.0f} ({chars:,} characters x {RATIO_DROP}); "
            "part of the request never reached the model.",
            model=model, count=count, chars=chars, floor=floor, ceiling=ceiling,
        )


def clear_ceiling_cache() -> None:
    """Forget every cached trained-context read (tests; a model re-pulled mid-process)."""
    _CEILING_CACHE.clear()


def _client_host() -> str:
    base = getattr(getattr(_client, "_client", None), "base_url", None)
    return str(base).rstrip("/") if base is not None else ""


def _modelfile_num_ctx(model: str, parameters) -> int | None:
    """The `num_ctx` line of a `/api/show` `parameters` string, or None if it has none.

    The string is newline-separated, each name padded to offset 31, its value after
    (12aa_U20P/show/, R743(b)). A `num_ctx` line whose value is not a positive integer,
    or a second one, is a ceiling the guard cannot read (R743(c)).
    """
    if not isinstance(parameters, str):
        return None
    values = []
    for line in parameters.splitlines():
        tokens = line.split(None, 1)
        if tokens and tokens[0] == "num_ctx":
            values.append(tokens[1].strip() if len(tokens) > 1 else "")
    if not values:
        return None
    if len(values) > 1 or not re.fullmatch(r"[1-9][0-9]*", values[0]):
        raise CeilingUnavailable(
            model=model, reason=f"expected one positive integer num_ctx parameter, found {values!r}"
        )
    return int(values[0])


def _model_context(model: str) -> tuple[int, int | None]:
    """The model's trained context length and its Modelfile `num_ctx` (None if it sets
    none), both from one `show`, read once per model digest.

    Read through the module's `_client`, so a caller that rebinds the client to
    another server (run_qualgap01) reads that server's value. Under a run the
    cache is keyed by the digest the per-call check just read (U18 commit 2), so a
    tag replaced mid-process cannot keep its old ceiling; outside a run there is no
    digest and it is keyed by the client's host, as before.
    """
    digest = _CALL_DIGEST.get()
    key = (digest, model) if digest else (_client_host(), model)
    if key in _CEILING_CACHE:
        return _CEILING_CACHE[key]
    try:
        info = _client.show(model)
    except Exception as exc:
        raise CeilingUnavailable(model=model, reason=f"show failed: {exc}") from exc
    modelinfo = getattr(info, "modelinfo", None)
    if not isinstance(modelinfo, Mapping):
        raise CeilingUnavailable(model=model, reason="show returned no model_info")
    values = [
        v for k, v in modelinfo.items()
        if isinstance(k, str) and k.endswith(".context_length")
    ]
    if len(values) != 1 or isinstance(values[0], bool) or not isinstance(values[0], int) or values[0] <= 0:
        raise CeilingUnavailable(
            model=model, reason=f"expected one positive *.context_length, found {values!r}"
        )
    entry = (values[0], _modelfile_num_ctx(model, getattr(info, "parameters", None)))
    _CEILING_CACHE[key] = entry
    return entry


def n_ctx_train(model: str) -> int:
    """The model's trained context length."""
    return _model_context(model)[0]


def parse_environment_line(value: str) -> dict[str, str]:
    """A systemd `Environment=` value as a map: `shlex`-split, so a quoted value with a
    space is one token, then each `NAME=VALUE` token split at its first `=`; a token
    with no `=` is skipped and a later NAME wins. The one parser for that line, used by
    `server_context_length` and by `ollama_preflight.read_ollama_env` (U19, R734(d)(ii),
    N26). Raises ValueError on an unbalanced quote."""
    env: dict[str, str] = {}
    for token in shlex.split(value):
        name, sep, raw = token.partition("=")
        if sep:
            env[name] = raw
    return env


def server_context_length() -> int | None:
    """OLLAMA_CONTEXT_LENGTH as the local systemd service sets it, or None.

    Only for the local service: a client rebound to another server cannot learn
    that server's environment this way, so the term is omitted for it. The unit
    file is read first and drop-ins in lexical order after it, later values
    winning, which is systemd's own order. Only `*.conf` drop-ins count.
    """
    if not is_local_service_host(_client_host()):
        return None
    files = [SERVICE_UNIT_FILE]
    try:
        files += sorted(SERVICE_DROPIN_DIR.glob("*.conf"))
    except OSError:
        pass
    value = None
    for path in files:
        try:
            text = path.read_text()
        except OSError:
            continue
        for line in text.splitlines():
            line = line.strip()
            if not line.startswith("Environment="):
                continue
            try:
                env = parse_environment_line(line[len("Environment="):])
            except ValueError:
                continue
            if "OLLAMA_CONTEXT_LENGTH" in env:
                value = env["OLLAMA_CONTEXT_LENGTH"]
    try:
        parsed = int(value) if value is not None else 0
    except ValueError:
        return None
    return parsed if parsed > 0 else None


def _option(options, name: str) -> int | None:
    if options is None:
        return None
    value = options.get(name) if isinstance(options, Mapping) else getattr(options, name, None)
    if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
        return None
    return value


def effective_ceiling(model: str, options=None) -> int:
    """The token count at which the runtime starts cutting this call's input.

    An explicit options.num_ctx is what the runtime loads, clamped only by the
    model's trained context: min(n_ctx_train, num_ctx). Without one, the
    runtime's default applies: min(n_ctx_train, the Modelfile's num_ctx if it sets
    one, OLLAMA_CONTEXT_LENGTH if the local service sets it, SERVER_DEFAULT_CTX).
    INPUT-FIT-01 rulings R-D and R-3; reproduced against every load line in the
    journal on this host. The Modelfile term is R743(c); no installed model sets
    one (12aa-U20A F3), so it has not been reproduced against a load line.
    """
    trained, modelfile = _model_context(model)
    num_ctx = _option(options, "num_ctx")
    if num_ctx is not None:
        return min(trained, num_ctx)
    terms = [trained, SERVER_DEFAULT_CTX]
    if modelfile is not None:
        terms.append(modelfile)
    env = server_context_length()
    if env is not None:
        terms.append(env)
    return min(terms)


def message_chars(messages) -> int:
    """Characters of text content across the messages. Images are not counted."""
    total = 0
    for message in messages or ():
        content = message.get("content") if isinstance(message, Mapping) else getattr(message, "content", None)
        if isinstance(content, str):
            total += len(content)
    return total


def _check_input_fits(model: str, messages, options, paper_label: str) -> dict:
    """Pre-call: refuse only an input that certainly cannot fit."""
    ceiling = effective_ceiling(model, options)
    chars = message_chars(messages)
    estimate_low = chars * RATIO_MIN
    fit = {"model": model, "ceiling": ceiling, "chars": chars, "estimate_low": round(estimate_low)}
    if estimate_low >= ceiling:
        logger.error("input_fit REFUSED %s %s", paper_label, json.dumps(fit, sort_keys=True))
        raise InputOverflow(model=model, chars=chars, estimate_low=round(estimate_low, 1), ceiling=ceiling)
    return fit


def _check_loaded_context(model: str, digest: str, fit: dict) -> dict:
    """Post-call, under a run: the context the server loaded must be the ceiling the call
    was checked against (U20 commit 2, R744(c)). Returns the fit with `loaded_context`, or
    raises `LoadedContextMismatch` naming the value, "absent" or the failed read."""
    from engine.core.run_manifest import LoadedContextMismatch
    try:
        loaded = [m.get("context_length") for m in server_ps().get("models", [])
                  if m.get("name") == model and m.get("digest") == digest]
    except Exception as exc:
        raise LoadedContextMismatch.at(model, fit["ceiling"], f"error: {exc}") from exc
    read = loaded[0] if loaded else "absent"
    if read != fit["ceiling"]:
        raise LoadedContextMismatch.at(model, fit["ceiling"], read)
    return {**fit, "loaded_context": read}


def _check_input_was_read(response, fit: dict, paper_label: str):
    """Post-call: the count must be under the ceiling and above the drop floor."""
    count = getattr(response, "prompt_eval_count", None)
    if isinstance(count, bool) or not isinstance(count, int):
        count = None
    done_reason = getattr(response, "done_reason", None)
    # U22 (INT-g12-6, R768(b)(i)): the output count, read as `count` is; no
    # `num_predict` key — the extract stages send none, and the stage row already
    # records a request-side absence.
    eval_count = getattr(response, "eval_count", None)
    if isinstance(eval_count, bool) or not isinstance(eval_count, int):
        eval_count = None
    chars, ceiling, model = fit["chars"], fit["ceiling"], fit["model"]
    telemetry = {
        **fit,
        "count": count,
        "ratio": round(count / chars, 4) if count is not None and chars else None,
        "done_reason": done_reason if isinstance(done_reason, str) else None,
        "eval_count": eval_count,
    }
    logger.info("input_fit %s %s", paper_label, json.dumps(telemetry, sort_keys=True))
    if count is None:
        logger.warning(
            "input_fit UNVERIFIED %s: the response carries no prompt_eval_count, "
            "so truncation and dropping cannot be checked (model=%s)", paper_label, model,
        )
        return response
    if count >= ceiling:
        logger.error("input_fit TRUNCATED %s %s", paper_label, json.dumps(telemetry, sort_keys=True))
        raise InputTruncated(model=model, count=count, ceiling=ceiling, chars=chars)
    floor = chars * RATIO_DROP
    if count < floor:
        logger.error("input_fit DROPPED %s %s", paper_label, json.dumps(telemetry, sort_keys=True))
        raise InputDropped(model=model, count=count, chars=chars, floor=round(floor, 1), ceiling=ceiling)
    return response


# `get_model_digest` was retired in MANIFEST-01 Phase 2a (row C15, R57): it read
# /api/show, which does not expose the digest, and returned None on every call —
# which is why `extractions.model_digest` is NULL on all 190 rows. The digest is
# `fetch_model_digest` below (/api/tags), which raises rather than returning None.


# ── Strict digest fetch (every run manifest; the judge)  ───────────────────────────────

_DIGEST_RE = re.compile(r"^[0-9a-f]{64}$")


class ModelDigestError(RuntimeError):
    """Raised by fetch_model_digest when the digest cannot be verified.

    No silent fallback to the model-name string — callers should treat this
    as a hard failure. Used by the Paper 1 judge orchestrator so every
    judge_runs row stores a verifiable content digest, not a tag.
    """


def fetch_model_digest(
    model_name: str,
    *,
    timeout: float = 5.0,
) -> str:
    """Return the SHA-256 manifest digest for `model_name` via /api/tags.

    The digest is not exposed on /api/show in current Ollama versions; the
    canonical structured field is models[].digest on /api/tags. This
    function performs the HTTP GET, filters by exact name match, and
    asserts the result is a 64-char lowercase hex string.

    The GET goes through the engine client's own keep-alive connection, so
    the digest comes from the server the chat calls go to (U18, R721(b)).

    Raises
    ------
    ModelDigestError
        On any of: non-200 response, unparseable JSON, missing models key,
        zero or multiple entries matching model_name, or a digest that
        does not match ^[0-9a-f]{64}$.
    """
    url = f"{_client_host()}/api/tags"
    try:
        resp = _client._client.get("/api/tags", timeout=timeout)
    except httpx.HTTPError as exc:
        raise ModelDigestError(
            f"fetch_model_digest: HTTP error calling {url}: {exc}"
        ) from exc

    if resp.status_code != 200:
        raise ModelDigestError(
            f"fetch_model_digest: non-200 from {url}: "
            f"status={resp.status_code} body={resp.text[:200]!r}"
        )

    try:
        payload = resp.json()
    except ValueError as exc:
        raise ModelDigestError(
            f"fetch_model_digest: response not JSON: {exc}"
        ) from exc

    models = payload.get("models") if isinstance(payload, dict) else None
    if not isinstance(models, list):
        raise ModelDigestError(
            f"fetch_model_digest: 'models' key missing or not a list in "
            f"response: keys={sorted(payload.keys()) if isinstance(payload, dict) else type(payload).__name__}"
        )

    matches = [m for m in models if isinstance(m, dict) and m.get("name") == model_name]
    if len(matches) == 0:
        available = [m.get("name") for m in models if isinstance(m, dict)]
        raise ModelDigestError(
            f"fetch_model_digest: no entry for model_name={model_name!r} "
            f"in /api/tags; available={available}"
        )
    if len(matches) > 1:
        raise ModelDigestError(
            f"fetch_model_digest: ambiguous — {len(matches)} entries "
            f"match model_name={model_name!r} in /api/tags"
        )

    digest = matches[0].get("digest")
    if not isinstance(digest, str) or not _DIGEST_RE.fullmatch(digest):
        raise ModelDigestError(
            f"fetch_model_digest: malformed digest for {model_name!r}: "
            f"{digest!r} (expected 64 lowercase hex chars)"
        )

    return digest


def server_ps():
    """The server's resident models (`/api/ps`), through the engine client (U18).

    Not `ollama.ps()`: that is the library's own module client, bound at
    `import ollama` and not moved by anything the engine does."""
    return _client.ps()


def _utcnow() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def _wall_timeout_for_model(model: str) -> float:
    """Return wall-clock timeout in seconds for a given model name."""
    for pattern, timeout in MODEL_TIMEOUTS.items():
        if re.search(pattern, model, re.IGNORECASE):
            return timeout
    return _DEFAULT_WALL_TIMEOUT


class _WorkerStillAlive(Exception):
    """The wait after the watchdog reached `_REQUEST_BOUND` with the worker alive."""


class _RestartEnded(RuntimeError):
    """`_restart_ollama_and_retry` ended without a response. `detail` is one of
    `run_manifest.RUN_CALL_ENDING_DETAILS`; `ollama_chat` records it (R761(c)(iv))."""

    def __init__(self, message: str, detail: str):
        super().__init__(message)
        self.detail = detail


def _await_request(future, effective_timeout, t0, model, paper_label, attempt, attempts):
    """The request's response and how late it was (None if on time), or what the worker
    raised. No request is sent meanwhile (U21, R761(c)(i)): when the watchdog fires it is
    logged and the same future is waited on, up to `_REQUEST_BOUND`.

    On this interpreter `FuturesTimeoutError` is the builtin `TimeoutError`, so a worker
    that raised one is told apart from a wait that ran out by `future.done()`.
    """
    try:
        return future.result(timeout=effective_timeout), None
    except FuturesTimeoutError:
        if future.done():
            raise
    logger.warning(
        "Ollama wall-clock timeout: model=%s, %s, elapsed=%.0fs, "
        "limit=%.0fs, attempt=%d/%d; waiting on the same request",
        model, paper_label, time.monotonic() - t0, effective_timeout, attempt, attempts,
    )
    try:
        response = future.result(timeout=max(0.0, _REQUEST_BOUND - (time.monotonic() - t0)))
    except FuturesTimeoutError:
        if future.done():
            raise
        raise _WorkerStillAlive(
            f"the worker is alive {_REQUEST_BOUND:.0f}s after the send (model={model}, {paper_label})"
        ) from None
    return response, time.monotonic() - t0 - effective_timeout


def ollama_chat(
    *,
    model: str,
    messages: list[dict],
    paper_id: int | None = None,
    max_retries: int = DEFAULT_MAX_RETRIES,
    retry_delay: float = DEFAULT_RETRY_DELAY,
    wall_timeout: float | None = None,
    stage: str | None = None,
    return_request_hash: bool = False,
    **kwargs,
):
    """Call Ollama chat with HTTP timeouts, wall-clock watchdog, and retries.

    Parameters
    ----------
    model : str
        Ollama model name.
    messages : list[dict]
        Chat messages in Ollama format.
    paper_id : int | None
        Paper ID for logging context (optional).
    max_retries : int
        Number of retries after the initial attempt (default 2 → 3 total).
    retry_delay : float
        Seconds to wait between retries.
    wall_timeout : float | None
        Override wall-clock timeout, the point at which a request is late. If None,
        auto-detected from model name. It does not bound the call: the read timeout does.
    stage : str | None
        The resolver stage this call serves (`EffectiveConfig.kwargs()` passes
        it). Consumed here, never sent. Inside `run_manifest.active_run` the call
        is recorded in `run_calls` against it (S3b).
    return_request_hash : bool
        R224a: when True, a successful call returns `(response, request_hash)`
        instead of the bare response — the same hash `run_calls.request_hash`
        records for this call, computed once and handed to the recorder rather
        than recomputed. Default False returns the response alone, unchanged
        for every caller that does not opt in.
    **kwargs
        Passed through to ollama.Client.chat() (format, options, think, etc.).

    Input fit (INPUT-FIT-01)
    ------------------------
    The guard reads `messages` and `options` and changes nothing it sends.
    Before the call it resolves the effective ceiling (`effective_ceiling`) and
    refuses the input if even `chars x RATIO_MIN` reaches it. After the call it
    compares Ollama's `prompt_eval_count`: at or above the ceiling the runtime
    truncated the input; below `chars x RATIO_DROP` part of the request never
    reached the model. One structured `input_fit` line is logged per call.

    Only text content is counted. Image-bearing callers (the vision parser, the
    PDF quality check) are therefore under-estimated before the call and rely
    on the post-call check, which sees the image tokens in the count.

    Returns
    -------
    ollama response object, or `(response, request_hash)` if
    `return_request_hash` is True.

    Raises
    ------
    UndeclaredCall
        Before the call, under an active run whose manifest did not declare
        this stage with this model (C54). Nothing is sent or recorded.
    InputOverflow
        Before the call, if the input cannot fit. Nothing is sent.
    LoadedContextMismatch
        After the call and before the checks below, under a run, if `/api/ps` does not
        report the ceiling for the call's model and digest (U20 commit 2, R744(c)).
    InputTruncated, InputDropped
        After the call, if the runtime cut or dropped part of the input.
    CeilingUnavailable
        Before the call, if the model's trained context cannot be read.
    TimeoutError
        If a request ended by the read timeout and the recovery restart was refused or
        failed, or its final attempt failed; or if a worker outlived `_REQUEST_BOUND`.
        `run_calls.outcome_detail` names which (R761(c)(iv), R762(c)).
    Exception
        If all retries exhausted on an error other than a read timeout.
    """
    effective_timeout = wall_timeout or _wall_timeout_for_model(model)
    paper_label = f"paper_id={paper_id}" if paper_id is not None else "paper_id=unknown"
    started_at = _utcnow()
    request = {"model": model, "messages": messages, **kwargs}
    # R224a(3): computed once, here — every recording site and the opt-in
    # return both use this value; neither recomputes it.
    from engine.core.run_manifest import request_hash as _compute_request_hash
    req_hash = _compute_request_hash(request)

    def _record(outcome: str, *, response=None, exc: BaseException | None = None,
                note: str | None = None) -> None:
        """R216/C24: one row per call under an active manifest, whatever its
        outcome. A no-op outside a run (`record_active_ollama_call` itself
        checks) — B3/10a-C2-P0-P1-A4 is unchanged by this function existing."""
        from engine.core.run_manifest import record_active_ollama_call
        detail = None if exc is None else f"{type(exc).__name__}: {exc}"
        if note:
            detail = note if detail is None else f"{note}: {detail}"
        record_active_ollama_call(stage, request, paper_id, response, started_at,
                                  outcome=outcome, outcome_detail=detail,
                                  request_hash=req_hash)

    def _finish(response, *, late_by=None, restarted=False):
        """Post-call: the only place a checked response and its raw response
        both exist, so this is where 'completed', 'refused_input_truncated'
        and 'refused_input_dropped' are recorded (R216) — one site, not
        three, because they share this one calling point. A `LoadedContextMismatch`
        raised here is recorded 'error' by the outer handler (R745(d)). A response after
        the watchdog fired is a completion, its lateness in the detail (R761(c)(ii)); so
        is a restart that recovered (R761(c)(iv))."""
        checked_fit = fit if call_digest is None else _check_loaded_context(model, call_digest, fit)
        try:
            checked = _check_input_was_read(response, checked_fit, paper_label)
        except InputTruncated as exc:
            _record("refused_input_truncated", response=response, exc=exc)
            raise
        except InputDropped as exc:
            _record("refused_input_dropped", response=response, exc=exc)
            raise
        from engine.core.run_manifest import DETAIL_RESTART_RECOVERED, LATE_COMPLETION_DETAIL
        notes = [DETAIL_RESTART_RECOVERED] if restarted else []
        if late_by is not None:
            notes.append(LATE_COMPLETION_DETAIL.format(late_by=late_by, limit=effective_timeout))
        _record("completed", response=checked, note="; ".join(notes) or None)
        return (checked, req_hash) if return_request_hash else checked

    # C54: under an active run, a call the manifest did not declare is refused
    # here — before the input-fit read and the send, so nothing reaches the
    # server, and unrecorded, because nothing was sent. A no-op outside a run.
    from engine.core.run_manifest import check_call_digest, check_declared_call
    check_declared_call(stage, model)
    # U18 commit 2 (R721(b)): the model's digest now must be the one the manifest
    # recorded for this stage, or ModelDigestChanged — before the input-fit read
    # and the send, unrecorded like C54's refusal. A no-op outside a run.
    call_digest = check_call_digest(stage, model)
    digest_token = _CALL_DIGEST.set(call_digest)

    try:
        fit = _check_input_fits(model, messages, kwargs.get("options"), paper_label)
    except InputOverflow as exc:
        _record("refused_input_overflow", exc=exc)
        raise
    except CeilingUnavailable as exc:
        _record("refused_ceiling_unavailable", exc=exc)
        raise
    finally:
        _CALL_DIGEST.reset(digest_token)

    try:
        for attempt in range(1 + max_retries):
            t0 = time.monotonic()
            executor = ThreadPoolExecutor(max_workers=1)
            try:
                future = executor.submit(
                    _client.chat,
                    model=model,
                    messages=messages,
                    **kwargs,
                )
                response, late_by = _await_request(
                    future, effective_timeout, t0, model, paper_label, attempt + 1, 1 + max_retries,
                )

            except _WorkerStillAlive as exc:
                # R762(c): nothing may be sent while it lives and it has not ended, so
                # neither the restart nor another attempt runs.
                from engine.core.run_manifest import DETAIL_WORKER_ALIVE
                error = TimeoutError(f"Ollama call timed out: {exc}")
                error.run_call_detail = DETAIL_WORKER_ALIVE
                raise error from exc

            except httpx.ReadTimeout as exc:
                # The request has ended (R761(c)(iii)); only now may the restart run.
                logger.warning(
                    "Ollama HTTP read timeout: model=%s, %s, elapsed=%.0fs, "
                    "error=%s, attempt=%d/%d",
                    model, paper_label, time.monotonic() - t0, exc,
                    attempt + 1, 1 + max_retries,
                )
                late = []
                try:
                    response = _restart_ollama_and_retry(
                        model=model, messages=messages,
                        paper_label=paper_label,
                        effective_timeout=effective_timeout,
                        max_retries=max_retries,
                        stage=stage,
                        late=late,
                        **kwargs,
                    )
                except RuntimeError as ended:
                    detail = getattr(ended, "detail", None)
                    no_restart = _NO_RESTART_ATTEMPTED.get(detail)
                    if no_restart is None:
                        error = TimeoutError(
                            f"Ollama call timed out after {attempt + 1} attempts + restart "
                            f"(model={model}, {paper_label}, limit={effective_timeout}s)"
                        )
                    else:
                        # R819(e): no restart was attempted, so the text does not say one was.
                        error = TimeoutError(
                            f"Ollama call timed out after {attempt + 1} attempts; {no_restart} "
                            f"(model={model}, {paper_label}, limit={effective_timeout}s)"
                        )
                    error.run_call_detail = detail
                    raise error from ended
                return _finish(response, late_by=late[0] if late else None, restarted=True)

            except (httpx.TimeoutException, httpx.ConnectError) as exc:
                elapsed = time.monotonic() - t0
                logger.warning(
                    "Ollama HTTP timeout: model=%s, %s, elapsed=%.0fs, "
                    "error=%s, attempt=%d/%d",
                    model, paper_label, elapsed, exc,
                    attempt + 1, 1 + max_retries,
                )
                if attempt < max_retries:
                    time.sleep(retry_delay)
                else:
                    raise

            except Exception as exc:
                elapsed = time.monotonic() - t0
                logger.warning(
                    "Ollama call failed: model=%s, %s, elapsed=%.0fs, "
                    "error=%s, attempt=%d/%d",
                    model, paper_label, elapsed, exc,
                    attempt + 1, 1 + max_retries,
                )
                if attempt < max_retries:
                    time.sleep(retry_delay)
                else:
                    raise

            else:
                # Outside the handlers above on purpose: an input-fit failure is
                # neither retried nor converted into a timeout.
                return _finish(response, late_by=late_by)

            finally:
                executor.shutdown(wait=False, cancel_futures=True)  # N24
    except (InputTruncated, InputDropped):
        raise  # already recorded inside _finish — never double-recorded
    except Exception as exc:
        # Every OTHER way this call can end after the request hash exists: a read
        # timeout whose restart path ended without a response, a worker alive past
        # the bound (both TimeoutError, the detail naming which), an HTTP-level
        # timeout/connect failure exhausted, or any other exception from the client
        # exhausted. One site, because none of these carry a response object to
        # record against — 10a-C3 Phase A A3.
        _record("error", exc=exc, note=getattr(exc, "run_call_detail", None))
        raise


# ── Ollama restart recovery (Layer 3) ────────────────────────────────

#: The recovery endings in which no restart was attempted, each with the words the
#: TimeoutError uses for it (R819(e)). Keyed by `run_manifest`'s detail strings.
_NO_RESTART_ATTEMPTED = {
    "restart_refused_opt_out": "recovery refused by the opt-out variable",
    "restart_not_enabled": "recovery not enabled for this call",
    "restart_refused_foreign_lock": "recovery refused: another process holds the experiment lock",
}


def _restart_ollama_and_retry(
    *, model, messages, paper_label, effective_timeout, max_retries, stage=None, late=None, **kwargs,
):
    """Restart the Ollama service and attempt one final call.

    Returns the response on success; raises RuntimeError if recovery is refused
    or fails, which `ollama_chat` converts to TimeoutError, its `detail` naming the
    ending. If the final attempt was late, its lateness is appended to `late`.

    Before the final attempt the digest and the environment are checked again, through
    the functions a first send uses (F7, R734(e), R762(b)). A refusal they raise is a
    `RunRefused`, not a RuntimeError, so it reaches the run as itself.

    Three gates run before the restart, each of which makes this branch refuse
    rather than proceed (OPSFIX-01; U41), in this order: the opt-out variable, the
    run's request, the experiment flock (R819(e)):

    * **The run's request (U41, R819(d)).** Only a call inside a run whose manifest
      records `ollama_restarts.on_read_timeout` true may restart; any other call ends
      `restart_not_enabled`.

    * **The experiment flock (OPS-GUARD-01).** This is the same predicate
      `extractor.restart_ollama` uses, and deliberately the narrower
      `foreign_lock_held()` rather than `check_experiment_lock()`: a process
      holding the lock for its own long run must still be able to recover, but
      restarting the service out from under *someone else's* multi-hour
      experiment destroys it. That is not hypothetical — an unguarded restart on
      this box killed the inference-determinism Arm P rerun.
    * **An explicit opt-out env var**, for harnesses pointed at a different
      server entirely.

    Refusing is always safe. The restart is a last-resort mitigation for a hung
    server, not a correctness requirement; the caller has already exhausted its
    retries and will surface a TimeoutError either way.
    """
    from engine.core.run_manifest import (
        DETAIL_POST_RESTART_FAILED, DETAIL_RESTART_COMMAND_FAILED, DETAIL_RESTART_NOT_ENABLED,
        DETAIL_RESTART_REFUSED_LOCK, DETAIL_RESTART_REFUSED_OPT_OUT, DETAIL_WORKER_ALIVE,
        check_call_digest, check_call_env, restart_on_read_timeout_enabled,
    )
    if restart_disabled():
        raise _RestartEnded(
            f"Ollama restart refused: {RESTART_OPT_OUT_ENV} is set "
            f"(model={model}, {paper_label}). Recovery is disabled for this process.",
            DETAIL_RESTART_REFUSED_OPT_OUT,
        )
    # U41, R819(d), (e): only a run whose manifest asked for it; a call outside any run never.
    if not restart_on_read_timeout_enabled():
        raise _RestartEnded(
            f"Ollama recovery not enabled: no active run recorded "
            f"ollama_restarts.on_read_timeout true (model={model}, {paper_label}).",
            DETAIL_RESTART_NOT_ENABLED,
        )
    if foreign_lock_held():
        raise _RestartEnded(
            f"Ollama restart refused: another process holds the experiment lock "
            f"(model={model}, {paper_label}). Restarting would destroy its run; "
            f"see OPS-GUARD-01.",
            DETAIL_RESTART_REFUSED_LOCK,
        )

    logger.warning(
        "Request ended by the read timeout — restarting Ollama service (model=%s, %s)",
        model, paper_label,
    )
    try:
        subprocess.run(
            ["sudo", "-n", "systemctl", "restart", "ollama"],
            timeout=30,
            check=True,
            capture_output=True,
        )
    except Exception as restart_exc:
        raise _RestartEnded(
            f"Ollama restart failed: {restart_exc} — cannot recover",
            DETAIL_RESTART_COMMAND_FAILED,
        ) from restart_exc

    logger.info("Ollama restarted — waiting 10s for stabilization")
    time.sleep(10)

    # F7: outside the try below, whose `except Exception` would swallow a RunRefused.
    check_call_digest(stage, model)
    check_call_env(stage)

    # One final attempt after restart
    executor = ThreadPoolExecutor(max_workers=1)
    t0 = time.monotonic()
    try:
        future = executor.submit(
            _client.chat,
            model=model,
            messages=messages,
            **kwargs,
        )
        result, late_by = _await_request(future, effective_timeout, t0, model, paper_label, 1, 1)
        if late_by is not None and late is not None:
            late.append(late_by)
        logger.info(
            "Post-restart call succeeded (model=%s, %s)", model, paper_label,
        )
        return result
    except _WorkerStillAlive as post_exc:
        raise _RestartEnded(
            f"Post-restart Ollama call failed: {post_exc} — cannot recover "
            f"(model={model}, {paper_label})",
            DETAIL_WORKER_ALIVE,
        ) from post_exc
    except Exception as post_exc:
        raise _RestartEnded(
            f"Post-restart Ollama call failed: {post_exc} — cannot recover "
            f"(model={model}, {paper_label})",
            DETAIL_POST_RESTART_FAILED,
        ) from post_exc
    finally:
        executor.shutdown(wait=False, cancel_futures=True)  # N24

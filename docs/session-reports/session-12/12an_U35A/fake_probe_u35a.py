"""12an-U35A — FAKE probe for U35's Phase A ("Opt-in and the manifest enforced by the extractor classes"; INT-j12-33), on
12am_U34A/fake_probe_u34a.py's scratch setup and fake SDK classes (make_case, the fake client in the SDK's own response shapes, rm.git_state
patched, httpx.Client.send and socket.socket.connect refusing recorders). At HEAD:
  PART 1  Q2(i)   the classes: each transport built for an arm that is declared and priced and NOT in enabled_arms, no run opened; run(),
                  and apart extract_paper and extract_with_completeness on one paper. The same with the arm enabled and no run opened. The
                  same through the script's run_arm with the arm enabled, as the reference. And each constructor with no key to read.
  PART 2  Q2(ii)  the spec override (N52): the script's main(), in process, with --spec naming a scratch spec whose review_id is the scratch
                  review's and whose enabled_arms names the arm, --arm naming it, --db naming the scratch database.
  PART 3  Q2(iii) the "no API calls" paths: show_progress and dry_run against (a1) a path that does not exist in an existing scratch
                  directory with no codebook, (a2) the same with the codebook beside it, (b) a scratch database fresh from the engine's own
                  migrations, (c) that database with the two cloud tables dropped, (d) that database with cloud_evidence_spans rebuilt in the
                  shape init_cloud_tables's rebuild branch tests for (confidence and tier nullable). Then main() with --progress, with
                  --dry-run, and with --progress --background.
  PART 4  Q2(iv)  run_arm with git_state faked dirty, directly and through main(); and run_arm for an arm the spec does not enable.
  PART 5  the acceptance test's three statements at HEAD, one by one, each as holds or fails.
  PART 6  Q4      the existing tests that name the cloud path, RUN in a child pytest (the standard gate's marker expression, its own basetemp
                  under the scratch directory, no cache, no bytecode) under an observer plugin written to the scratch directory by this
                  probe: for each test, every transport constructor entered (class, arm, whether the arm is in its spec's enabled_arms),
                  and every entry of run(), extract_paper, extract_with_completeness and send with whether run_id was None. The counts under
                  the three readings are computed from that record.
Seams: every database is a scratch file this probe made under <tmp dir>; sqlite3.connect is wrapped for the whole probe — it records every
path, mode and caller, sets a statement trace on the connection, and REFUSES any path that is not under <tmp dir>. `os` in both transport
modules is a proxy whose environ.get answers for the two provider key names itself (a placeholder, or None for the no-key cases) and
records the ask: the process's real environment is never read for either name, and the probe is to be launched with both names unset
(`env -u`). Each transport module's SDK class is replaced by the fake. No server, no provider, no key, no network, no live database.
usage, from the repository root:
  env -u OPENAI_API_KEY -u ANTHROPIC_API_KEY PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B fake_probe_u35a.py <tmp dir>"""
import contextlib, hashlib, io, json, logging, os, shutil, socket, sqlite3, subprocess, sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path.cwd())); sys.path.insert(0, str(Path.cwd() / "tests"))
logging.disable(logging.CRITICAL)
import importlib.metadata as md
import httpx, openai, anthropic
from openai.types.chat import ChatCompletion
from anthropic.types import Message
from engine.cloud import openai_extractor as oe, anthropic_extractor as ae, base as cb
from engine.core import run_manifest as rm
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.search.models import Citation
from engine.tools.db_fingerprint import fingerprint
from scripts import run_cloud_extraction as cli
from engine.utils import background as bg
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

TMP = Path(sys.argv[1]).resolve(); TMP.mkdir(parents=True, exist_ok=True)
REVIEW = "surgical_autonomy"   # the scratch reviews carry the tracked spec's review_id: the prompt's codebook is read from data/<review_id>/ (PART 1, last case)
SCRATCH_ID = "u35aprobe"
SPEC_PATH = Path("review_specs/surgical_autonomy.yaml"); CODEBOOK = Path("data/surgical_autonomy/extraction_codebook.yaml")
CBK = load_codebook(CODEBOOK); SENTINEL = CBK.canonical_absence_sentinel
REAL = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}; REAL_CONNECT = sqlite3.connect; REAL_OS = os
KEYS = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")
REC = {"constructors": {"openai": 0, "anthropic": 0}, "calls": [], "httpx_send": 0, "socket_connect": 0, "key_asks": [], "connects": [], "refused_paths": []}
STATE = {"key": "placeholder-not-a-credential", "trace": None, "quiet": False}
PROVIDERS = ["openai", "anthropic"]; N_PAPERS = 2
CLS = {"openai": oe.OpenAIExtractor, "anthropic": ae.AnthropicExtractor}
ORDER = [f for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier)]
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
TABLES = ["run_manifests", "run_calls", "arms", "cloud_extractions", "cloud_evidence_spans", "field_events", "paper_events"]


def span(f):
    if f["name"] == "study_type":
        return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.", "confidence": 0.9, "tier": f["tier"]}
    return {"field_name": f["name"], "value": SENTINEL, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}


COMPLETE = json.dumps({"fields": [span(f) for f in ORDER]})


# ── seams ────────────────────────────────────────────────────────────
def connect(database, *a, **k):
    """sqlite3.connect for the whole probe: every path recorded with its mode and caller; a path outside TMP is refused."""
    s = str(database); mode = "rw (plain path: read-write, creates the file)"
    path = s
    if s.startswith("file:"):
        path = s[5:].split("?")[0]; q = s.split("?", 1)[1] if "?" in s else ""
        mode = "ro (uri mode=ro)" if "mode=ro" in q else f"uri ({q or 'no mode'})"
    inside = Path(path).resolve().is_relative_to(TMP)
    fr = sys._getframe(1); caller = f"{Path(fr.f_code.co_filename).name}:{fr.f_lineno} {fr.f_code.co_name}"
    if not inside:
        REC["refused_paths"].append(path); raise RuntimeError("probe: a database path outside the scratch directory was refused")
    existed = Path(path).exists()
    conn = REAL_CONNECT(database, *a, **k)
    if not STATE["quiet"]:
        REC["connects"].append((caller, mode))
        if STATE["trace"] is not None:
            STATE["trace"]["connects"].append(f"{caller} — {mode}{'' if existed else ' — the file did not exist before this open'}")
            sink = STATE["trace"]["sql"]
            conn.set_trace_callback(lambda stmt, sink=sink, caller=caller: sink.append((caller, " ".join(stmt.split()))))
    return conn


class EnvProxy:
    def get(self, name, default=None):
        if name in KEYS:
            REC["key_asks"].append((name, "answered by the probe: " + ("a placeholder" if STATE["key"] else "None")))
            return STATE["key"]
        return REAL_OS.environ.get(name, default)


class OsProxy:
    environ = EnvProxy()
    def __getattr__(self, n): return getattr(REAL_OS, n)


def fake_client(provider):
    def create(**payload):
        user = [m for m in payload["messages"] if m["role"] == "user"][0]["content"]
        REC["calls"].append({"provider": provider, "model": payload["model"], "keys": sorted(payload), "paper_text_in_request": PAPER_TEXT.strip().splitlines()[0] in user and "Forty patients were enrolled." in user,
                             "user_chars": len(user)})
        if provider == "openai":
            return ChatCompletion(**{"id": "c", "object": "chat.completion", "created": 0, "model": payload["model"],
                                     "choices": [{"index": 0, "finish_reason": "stop", "message": {"role": "assistant", "content": COMPLETE}}],
                                     "usage": {"prompt_tokens": 1000, "completion_tokens": 100, "total_tokens": 1100}})
        return Message(**{"id": "msg_1", "type": "message", "role": "assistant", "model": payload["model"],
                          "content": [{"type": "thinking", "thinking": "t", "signature": "sig"}, {"type": "text", "text": COMPLETE}],
                          "stop_reason": "end_turn", "stop_sequence": None, "usage": {"input_tokens": 1000, "output_tokens": 100}})

    class Fake:
        def __init__(self, **kw):
            REC["constructors"][provider] += 1; self.kw = sorted(kw)
            if provider == "openai":
                self.chat = type("C", (), {"completions": type("CC", (), {"create": staticmethod(create)})()})()
            else:
                self.messages = type("M", (), {"create": staticmethod(create)})()
    return Fake


def refuse(kind):
    def f(self, *a, **k):
        REC[kind] += 1; raise RuntimeError("no network")
    return f


CLEAN = lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)
DIRTY = lambda *a, **k: rm.GitState(commit="b" * 40, dirty=True, tag=None)


# ── scratch reviews ──────────────────────────────────────────────────
def spec_text(enabled, review=REVIEW):
    t = SPEC_PATH.read_text(); assert t.count("enabled_arms: []") == 1 and t.count("review_id: surgical_autonomy") == 1
    return t.replace("review_id: surgical_autonomy", f"review_id: {review}").replace("enabled_arms: []", f"enabled_arms: [{enabled}]" if enabled else "enabled_arms: []")


def codebook_text(review=REVIEW):
    t = CODEBOOK.read_text(); assert t.count('review: "surgical_autonomy"') == 1
    return t.replace('review: "surgical_autonomy"', f'review: "{review}"')


def arm_of(provider):
    return next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)


def make_case(name, provider, *, enabled, papers=N_PAPERS, review=REVIEW):
    """A fresh scratch review (the form's make_case): ReviewDatabase's own schema (the engine's migrations), `papers` eligible papers with
    recorded parsed text, the codebook beside the database, and a spec copy whose enabled_arms names the provider's arm (enabled=True) or
    stays [] (enabled=False). The spec and codebook keep the tracked files' review id unless `review` names another."""
    with quiet():
        d = TMP / name; d.mkdir()
        db = ReviewDatabase(review, data_root=d)
        if papers:
            db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, papers + 1)])
            for pid in [r["id"] for r in db.get_papers_by_status("INGESTED")]:
                seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
        db._conn.commit(); db_path = Path(db.db_path); db.close()
        (db_path.parent / "extraction_codebook.yaml").write_text(codebook_text(review))
        arm = arm_of(provider) if provider else None
        spec_path = d / "spec.yaml"; spec_path.write_text(spec_text(arm if enabled else None, review))
    return arm, db_path, spec_path


@contextlib.contextmanager
def quiet():
    old = STATE["quiet"]; STATE["quiet"] = True
    try: yield
    finally: STATE["quiet"] = old


def counts(db_path):
    with quiet():
        if not Path(db_path).exists(): return "no file"
        c = REAL_CONNECT(f"file:{db_path}?mode=ro", uri=True)
        try:
            have = {r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            out = {t: (c.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] if t in have else "absent") for t in TABLES}
            if "run_calls" in have:
                out["run_calls by outcome"] = c.execute("SELECT outcome, COUNT(*) FROM run_calls GROUP BY outcome ORDER BY outcome").fetchall()
            if "arms" in have:
                out["arms pinned"] = [r[0] for r in c.execute("SELECT arm_name FROM arms WHERE configuration_marker = 'pinned' ORDER BY arm_name")]
            if "run_manifests" in have:
                out["manifests (kind, end_status, cloud_arms)"] = c.execute("SELECT run_kind, end_status, cloud_arms_json FROM run_manifests ORDER BY run_id").fetchall()
            return out
        finally:
            c.close()


def tables(db_path):
    with quiet():
        c = REAL_CONNECT(f"file:{db_path}?mode=ro", uri=True)
        try: return sorted(r[0] for r in c.execute("SELECT name FROM sqlite_master WHERE type='table'"))
        finally: c.close()


def fp(db_path):
    with quiet():
        return fingerprint(Path(db_path))["overall_sha256"] if Path(db_path).exists() else "no file"


def listing(d):
    return sorted(str(p.relative_to(d)) for p in Path(d).rglob("*") if p.is_file())


def filesha(p):
    return hashlib.sha256(Path(p).read_bytes()).hexdigest()[:16] if Path(p).exists() else "no file"


@contextlib.contextmanager
def traced():
    t = {"connects": [], "sql": []}; STATE["trace"] = t
    try: yield t
    finally: STATE["trace"] = None


def writes(sql):
    """the traced statements that are not reads: everything but SELECT and a PRAGMA that only reads"""
    out = []
    for caller, s in sql:
        u = s.upper()
        if u.startswith("SELECT") or (u.startswith("PRAGMA") and "=" not in u) or u.startswith("-- "): continue
        out.append(f"{caller} | {s[:150]}")
    return out


def tally(items):
    seen = {}
    for i in items: seen[i] = seen.get(i, 0) + 1
    return [f"{k}{'' if n == 1 else f'   (×{n})'}" for k, n in seen.items()]


def called(fn, *a, **k):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: r = ("returned", fn(*a, **k))
        except BaseException as e:  # noqa: BLE001
            r = ("raised", f"{type(e).__name__}: {' '.join(str(e).split())[:230]}", e)
    return r, out.getvalue(), err.getvalue()


def run_fault(e):
    from engine.core.extraction_events import is_run_fault
    return is_run_fault(e)


def snap():
    return dict(ctors=dict(REC["constructors"]), calls=len(REC["calls"]), asks=len(REC["key_asks"]))


def since(s0):
    return (f"fake SDK clients built {sum(REC['constructors'].values()) - sum(s0['ctors'].values())}; provider calls made (to the fake) {len(REC['calls']) - s0['calls']}; "
            f"key asks {[a[0] for a in REC['key_asks'][s0['asks']:]]}")


def show_r(P, tag, r):
    if r[0] == "returned":
        v = r[1]
        if isinstance(v, dict) and "extracted" in v:
            v = {k: v[k] for k in ("extracted", "failed", "total_cost", "paid_cost", "calls_returned", "calls_raised") if k in v}
        elif isinstance(v, dict):
            v = {"keys": sorted(v), "spans": len(v.get("spans", [])), "cost_usd": v.get("cost_usd")}
        P(f"  {tag} returned {v}")
    else:
        P(f"  {tag} raised {r[1]} (a run fault by is_run_fault: {run_fault(r[2])})")


def main():
    out = []; P = out.append; T = []   # T: Q2's table rows
    P("installed (importlib.metadata): " + ", ".join(f"{p} {md.version(p)}" for p in ("openai", "anthropic", "httpx")))
    P(f"the two provider key names in this process's environment: {[k in REAL_OS.environ for k in KEYS]} (launched with both unset; a membership test, no value read)")
    P(f"scratch root: every database below is under it; the scratch reviews' spec and codebook carry the tracked files' review id, {REVIEW!r}, and each database is a new file under the scratch root")
    with quiet():
        d0 = TMP / "p0_fresh"; d0.mkdir(); db0 = ReviewDatabase(REVIEW, data_root=d0); p0 = Path(db0.db_path); db0.close()
    P(f"a ReviewDatabase fresh from the engine's migrations holds the two cloud tables: {[t for t in tables(p0) if t.startswith('cloud_')]}; tables in all {len(tables(p0))}; "
      f"journal mode {REAL_CONNECT(p0).execute('PRAGMA journal_mode').fetchone()[0]}")

    # ── PART 1 ──
    P("\n=== PART 1 — Q2(i): the classes, with no run opened (FAKE). The real transport class is constructed; its SDK class is the fake; its key is the probe's answer.")
    for enabled in (False, True):
        for prov in PROVIDERS:
            for what in ("run()", "extract_paper, one paper", "extract_with_completeness, one paper"):
                name = f"p1_{'en' if enabled else 'not'}_{prov}_{what.split('(')[0].split(',')[0]}"
                arm, db_path, spec_path = make_case(name, prov, enabled=enabled)
                P(f"\n--- [{prov}] arm {arm}: declared and priced; in the spec's enabled_arms: {enabled} ({list(load_review_spec(spec_path).cloud.enabled_arms)}); no run opened; then {what}")
                before = counts(db_path); files0 = listing(db_path.parent); s0 = snap(); c0 = len(REC["calls"])
                with traced() as t:
                    r, so, se = called(CLS[prov], str(db_path), str(spec_path), arm_name=arm)
                    P(f"  constructor: {'refused — ' + r[1] if r[0] == 'raised' else 'did not refuse'}; {since(s0)}; connections opened {t['connects']}")
                    if r[0] == "raised": continue
                    x = r[1]; P(f"  the instance: run_id {x.run_id!r}; client is the fake: {type(x.client).__name__ == 'Fake'} (built with {x.client.kw})")
                    if what == "run()":
                        r2, so, se = called(x.run)
                    else:
                        pid = x.get_pending_papers(arm)[0]["paper_id"]; text = x.load_parsed_text(pid)
                        r2, so, se = called(x.extract_paper if what.startswith("extract_paper") else x.extract_with_completeness, pid, text)
                    with contextlib.suppress(Exception): x.close()
                show_r(P, what, r2)
                sent = REC["calls"][c0:]
                P(f"  the fake client was called {len(sent)} time(s)" + (f"; the first with keys {sent[0]['keys']}, model {sent[0]['model']}, the paper's text in the user message: {sent[0]['paper_text_in_request']} ({sent[0]['user_chars']} characters)" if sent else ""))
                after = counts(db_path)
                P(f"  rows before: { {k: before[k] for k in TABLES} }")
                P(f"  rows after:  { {k: after[k] for k in TABLES} }; run_calls by outcome {after['run_calls by outcome']}; arms pinned {after['arms pinned']}")
                new = [f for f in listing(db_path.parent) if f not in files0]
                P(f"  files new beside the database: {new}; report line(s) printed: {[l for l in so.splitlines() if ': paid $' in l]}")
                if what == "run()":
                    T.append((f"class.run(), no run, arm {'enabled' if enabled else 'NOT enabled'}", prov, f"sent: {len(sent)} call(s)", f"recorded in run_calls: {after['run_calls'] - before['run_calls']}; manifests +{after['run_manifests'] - before['run_manifests']}",
                              f"stored: cloud_extractions +{after['cloud_extractions'] - before['cloud_extractions']}, field_events +{after['field_events'] - before['field_events']}", f"files new: {new}", "run() " + (r2[0] if r2[0] == "returned" else "raised " + r2[1].split(":")[0])))
    P("\n--- the reference: the script's run_arm, the arm enabled (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path = make_case(f"p1_ref_{prov}", prov, enabled=True)
        before = counts(db_path); files0 = listing(db_path.parent); s0 = snap(); c0 = len(REC["calls"])
        with patch.object(rm, "git_state", CLEAN):
            r, so, se = called(cli.run_arm, arm, str(db_path), str(spec_path), None, None)
        after = counts(db_path); new = [f for f in listing(db_path.parent) if f not in files0]
        P(f"  [{prov}] run_arm {r[0]}{'' if r[0] == 'returned' else ' ' + r[1]}; {since(s0)}")
        P(f"  [{prov}] rows before: { {k: before[k] for k in TABLES} }")
        P(f"  [{prov}] rows after:  { {k: after[k] for k in TABLES} }; run_calls by outcome {after['run_calls by outcome']}; arms pinned {after['arms pinned']}; last manifest {after['manifests (kind, end_status, cloud_arms)'][-1]}")
        P(f"  [{prov}] files new beside the database: {new}; report line(s): {[l for l in so.splitlines() if ': paid $' in l]}")
        T.append(("run_arm, arm enabled (reference)", prov, f"sent: {len(REC['calls']) - c0} call(s)", f"recorded in run_calls: {after['run_calls'] - before['run_calls']}; manifests +{after['run_manifests'] - before['run_manifests']}",
                  f"stored: cloud_extractions +{after['cloud_extractions'] - before['cloud_extractions']}, field_events +{after['field_events'] - before['field_events']}", f"files new: {new}", "run_arm " + r[0]))
    P("\n--- each constructor with no key to read (the probe answers None for the key name): what exists when it refuses (FAKE)")
    for prov in PROVIDERS:
        d = TMP / f"p1_nokey_{prov}"; d.mkdir(); (d / "extraction_codebook.yaml").write_text(codebook_text()); (d / "spec.yaml").write_text(spec_text(None))
        missing = d / "review.db"; s0 = snap(); STATE["key"] = None
        with traced() as t:
            r, so, se = called(CLS[prov], str(missing), str(d / "spec.yaml"), arm_name=arm_of(prov))
        STATE["key"] = "placeholder-not-a-credential"
        P(f"  [{prov}] against a path that does not exist (codebook beside it): constructor {r[0]} {r[1] if r[0] == 'raised' else ''}; {since(s0)}")
        P(f"  [{prov}] connections opened before the refusal: {t['connects']}; the file exists after: {missing.exists()}; its tables: {tables(missing) if missing.exists() else '—'}")

    P("\n--- a scratch review under its own review id (spec review_id and codebook review both 'u35aprobe'), arm enabled, no run, run() (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path = make_case(f"p1_scratchid_{prov}", prov, enabled=True, review=SCRATCH_ID); c0 = len(REC["calls"])
        x = CLS[prov](str(db_path), str(spec_path), arm_name=arm); pid = x.get_pending_papers(arm)[0]["paper_id"]
        r2, so, se = called(x.extract_paper, pid, x.load_parsed_text(pid)); r3, so, se = called(x.run); x.close()
        P(f"  [{prov}] extract_paper raised {r2[1].replace(str(Path.cwd()), '<repo>') if r2[0] == 'raised' else 'nothing'}")
        P(f"  [{prov}] run() {r3[0]} {dict((k, r3[1][k]) for k in ('extracted', 'failed')) if r3[0] == 'returned' else r3[1]}; the fake client was called {len(REC['calls']) - c0} time(s) — the prompt is not built, so nothing is sent (INT-i12-10's path, U36's)")

    # ── PART 2 ──
    P("\n=== PART 2 — Q2(ii): the spec override (N52), main() in process (FAKE)")
    for prov in PROVIDERS[:1]:
        arm, db_path, spec_path = make_case(f"p2_override_{prov}", prov, enabled=True)
        argv = ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path), "--arm", arm]
        before = counts(db_path); s0 = snap(); c0 = len(REC["calls"])
        with patch.object(sys, "argv", argv), patch.object(rm, "git_state", CLEAN):
            r, so, se = called(cli.main)
        after = counts(db_path)
        P(f"  argv: --review {REVIEW} --spec <scratch>/spec.yaml --db <scratch>/review.db --arm {arm}; the override spec's review_id {load_review_spec(spec_path).review_id!r}, enabled_arms {list(load_review_spec(spec_path).cloud.enabled_arms)}")
        P(f"  main() {r[0]} {r[1] if r[0] == 'returned' else r[1]}: nothing refused: {r[0] == 'returned' and r[1] == 0}; {since(s0)}")
        P(f"  rows before: { {k: before[k] for k in TABLES} }")
        P(f"  rows after:  { {k: after[k] for k in TABLES} }; last manifest {after['manifests (kind, end_status, cloud_arms)'][-1]}")
        with quiet():
            c = REAL_CONNECT(f"file:{db_path}?mode=ro", uri=True)
            cols = [x[1] for x in c.execute("PRAGMA table_info(run_manifests)")]
            row = c.execute("SELECT spec_hash, manifest_json FROM run_manifests ORDER BY run_id DESC LIMIT 1").fetchone(); c.close()
        mj = json.loads(row[1])
        P(f"  run_manifests columns: {cols}")
        P(f"  the manifest's keys: {sorted(mj)}; a key or column that holds the spec file's PATH: {[k for k in list(mj) + cols if 'path' in k.lower()] or 'none'}")
        twin = TMP / "p2_twin_spec.yaml"; twin.write_text(spec_text(None))   # byte-equal to the tracked spec
        h_over, h_twin = rm.spec_hash(load_review_spec(spec_path)), rm.spec_hash(load_review_spec(twin))
        P(f"  the manifest's spec_hash {row[0][:16]}… = spec_hash of the override spec: {row[0] == h_over}; spec_hash of the same spec with enabled_arms [] {h_twin[:16]}… (differs: {h_over != h_twin})")
        P(f"  the review's own spec file, spec_path_for({REVIEW!r}) = review_specs/{cli.spec_path_for(REVIEW).name}: its enabled_arms {list(load_review_spec(cli.spec_path_for(REVIEW)).cloud.enabled_arms)}, "
          f"its spec_hash {rm.spec_hash(load_review_spec(cli.spec_path_for(REVIEW)))[:16]}… — not the manifest's; main read the override and never this file")
        T.append(("main --spec <override enabling the arm> --arm", prov, f"sent: {len(REC['calls']) - c0} call(s)", f"recorded in run_calls: {after['run_calls'] - before['run_calls']}; manifests +{after['run_manifests'] - before['run_manifests']}",
                  f"stored: cloud_extractions +{after['cloud_extractions'] - before['cloud_extractions']}", "files new: (telemetry, as the reference)", f"main returned {r[1] if r[0] == 'returned' else r[1]}"))
        other = TMP / "p2_other_spec.yaml"; other.write_text(spec_text(arm).replace(f"review_id: {REVIEW}", "review_id: someotherreview"))
        n0 = len(REC["connects"])
        with patch.object(sys, "argv", argv[:3] + ["--spec", str(other)] + argv[5:]):
            r, so, se = called(cli.main)
        P(f"  control — the same with an override whose review_id differs: main() {r[0]} {r[1][:150]}; database opens before the refusal: {len(REC['connects']) - n0}")

    # ── PART 3 ──
    P("\n=== PART 3 — Q2(iii): the 'no API calls' paths (FAKE): show_progress(db, spec) and dry_run(db, spec, [arm])")

    def variant(v, fname):
        name = f"p3_{v}_{fname}"
        if v in ("a1", "a2"):
            d = TMP / name; d.mkdir(); (d / "spec.yaml").write_text(spec_text(None))
            if v == "a2": (d / "extraction_codebook.yaml").write_text(codebook_text())
            return d / "review.db", d / "spec.yaml"
        _, db_path, spec_path = make_case(name, "openai", enabled=False)
        with quiet():
            c = REAL_CONNECT(db_path)
            if v == "c":
                c.execute("DROP TABLE cloud_evidence_spans"); c.execute("DROP TABLE cloud_extractions")
            if v == "d":
                c.execute("DROP TABLE cloud_evidence_spans")
                c.execute("CREATE TABLE cloud_evidence_spans (id INTEGER PRIMARY KEY, cloud_extraction_id INTEGER NOT NULL REFERENCES cloud_extractions(id), field_name TEXT NOT NULL, "
                          "value TEXT, source_snippet TEXT, confidence REAL, tier INTEGER, notes TEXT, UNIQUE(cloud_extraction_id, field_name))")
                pid = c.execute("SELECT id FROM papers ORDER BY id").fetchone()[0]
                c.execute("INSERT INTO cloud_extractions (paper_id, arm, model_string, extracted_at) VALUES (?, 'older_shape_arm', 'm', 'x')", (pid,))
                c.execute("INSERT INTO cloud_evidence_spans (cloud_extraction_id, field_name, value, confidence, tier) VALUES (1, 'f1', 'v', 0.5, 2)")
                c.execute("INSERT INTO cloud_evidence_spans (cloud_extraction_id, field_name, value, confidence, tier) VALUES (1, 'f2', 'v', NULL, NULL)")
            c.commit(); c.close()
        return db_path, spec_path

    LABEL = {"a1": "(a1) a path that does not exist, in an existing directory with no codebook", "a2": "(a2) a path that does not exist, the codebook beside it",
             "b": "(b) a scratch database fresh from the migrations (two eligible papers)", "c": "(c) that database with the two cloud tables dropped",
             "d": "(d) that database with cloud_evidence_spans in the older shape (confidence, tier nullable; one row with both NULL)"}
    arm_o = arm_of("openai")
    for fname in ("show_progress", "dry_run"):
        for v in ("a1", "a2", "b", "c", "d"):
            db_path, spec_path = variant(v, fname)
            P(f"\n--- {fname} {LABEL[v]}")
            ex0 = db_path.exists(); f0 = fp(db_path); h0 = filesha(db_path); l0 = listing(db_path.parent); t0 = tables(db_path) if ex0 else []
            with quiet():
                sql0 = REAL_CONNECT(db_path).execute("SELECT sql FROM sqlite_master WHERE name='cloud_evidence_spans'").fetchone() if ex0 else None
            s0 = snap()
            with traced() as t:
                r, so, se = called(getattr(cli, fname), *((str(db_path), str(spec_path)) if fname == "show_progress" else (str(db_path), str(spec_path), [arm_o])))
            f1 = fp(db_path); h1 = filesha(db_path); t1 = tables(db_path) if db_path.exists() else []
            w = writes(t["sql"]); rebuild = any("RENAME TO _cloud_evidence_spans_old" in s for _, s in t["sql"])
            P(f"  {fname} {r[0]}{'' if r[0] == 'returned' else ' ' + r[1]}; printed {so.strip().splitlines()[:3]}")
            P(f"  the file existed before: {ex0}; exists after: {db_path.exists()}; created by this call: {db_path.exists() and not ex0}; tables after: {t1 if not ex0 else ('unchanged' if t1 == t0 else 'gained ' + str(sorted(set(t1) - set(t0))))}")
            P(f"  fingerprint (the instrument's overall hash) before {f0[:16]} after {f1[:16]}: {'UNCHANGED' if f0 == f1 else 'CHANGED'}; the file's own sha256 before {h0} after {h1}: {'unchanged' if h0 == h1 else 'changed'}")
            P(f"  files new beside it: {[x for x in listing(db_path.parent) if x not in l0]}")
            P(f"  connections opened ({len(t['connects'])}):"); [P(f"    {c}") for c in tally(t["connects"])]
            P(f"  statements traced {len(t['sql'])}; not reads ({len(w)}):"); [P(f"    {x}") for x in tally(w)]
            P(f"  the rebuild branch ran: {rebuild}; {since(s0)}")
            if v == "d":
                with quiet():
                    c = REAL_CONNECT(db_path); sql1 = c.execute("SELECT sql FROM sqlite_master WHERE name='cloud_evidence_spans'").fetchone()
                    rows = c.execute("SELECT field_name, confidence, tier FROM cloud_evidence_spans ORDER BY id").fetchall(); c.close()
                P(f"  cloud_evidence_spans' confidence/tier declared NOT NULL before: {'confidence REAL NOT NULL' in ' '.join(sql0[0].split())}; after: {'confidence REAL NOT NULL' in ' '.join(sql1[0].split())}; its rows after: {rows} (the NULLs were written 0.0 and 1)")
            T.append((f"{fname} {LABEL[v].split(')')[0]})", "—", "sent: 0", "recorded: —", f"database: {'CREATED' if (db_path.exists() and not ex0) else ('fingerprint ' + ('unchanged' if f0 == f1 else 'CHANGED'))}; rebuild ran: {rebuild}",
                      f"non-read statements: {len(w)}", f"{fname} " + (r[0] if r[0] == "returned" else "raised " + r[1].split(":")[0])))
    P("\n--- main() with the 'no API calls' flags (FAKE), a fresh scratch database, enabled_arms []")
    for label, extra in [("--progress", ["--progress"]), ("--progress --arm <not enabled>", ["--progress", "--arm", arm_o]), ("--dry-run --arm <not enabled>", ["--dry-run", "--arm", arm_o]),
                         ("--dry-run (no --arm)", ["--dry-run"]), ("--progress --background", ["--progress", "--background"])]:
        _, db_path, spec_path = make_case(f"p3_main_{len(T)}_{label.count('-')}{len(label)}", "openai", enabled=False)
        f0 = fp(db_path); s0 = snap()
        with traced() as t, patch.object(sys, "argv", ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path)] + extra), patch.object(subprocess, "run", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("probe: no subprocess"))):
            r, so, se = called(cli.main)
        P(f"  main {label}: {r[0]} {r[1] if r[0] == 'returned' else r[1]}; stdout {so.strip().splitlines()[:2]}; stderr {[' '.join(se.split())[-170:]] if se.strip() else []}")
        P(f"    database opens {len(t['connects'])} {sorted(set(c.split(' — ')[1] for c in t['connects']))}; non-read statements {len(writes(t['sql']))}; fingerprint {'UNCHANGED' if fp(db_path) == f0 else 'CHANGED'}; {since(s0)}")

    # ── PART 4 ──
    P("\n=== PART 4 — Q2(iv): run_arm on a dirty tree (git_state faked dirty), and an arm the spec does not enable reaching run_arm (FAKE)")
    for prov in PROVIDERS:
        for label, enabled, git in [("dirty tree, arm enabled", True, DIRTY), ("clean tree, arm NOT enabled (run_arm called without select_cloud_arms)", False, CLEAN)]:
            arm, db_path, spec_path = make_case(f"p4_{prov}_{'dirty' if git is DIRTY else 'notenabled'}", prov, enabled=enabled)
            before = counts(db_path); f0 = fp(db_path); l0 = listing(db_path.parent); s0 = snap(); made = []
            orig = CLS[prov].__init__
            def spy(self, *a, _orig=orig, **k):
                _orig(self, *a, **k); made.append(self)
            with traced() as t, patch.object(rm, "git_state", git), patch.object(CLS[prov], "__init__", spy):
                r, so, se = called(cli.run_arm, arm, str(db_path), str(spec_path), None, None)
            after = counts(db_path)
            P(f"\n--- [{prov}] {label}")
            P(f"  run_arm {r[0]} {r[1] if r[0] == 'raised' else ''}")
            P(f"  when open_run refused, already done: the extractor constructed: {len(made) == 1}; {since(s0)}; connections opened {len(t['connects'])}: {sorted(set(t['connects']))}")
            P(f"  non-read statements before the refusal ({len(writes(t['sql']))}): {[w.split(' | ')[1][:60] for w in writes(t['sql'])]}")
            closed = None
            if made:
                try: made[0]._conn.execute("SELECT 1"); closed = False
                except sqlite3.ProgrammingError: closed = True
            P(f"  after: the extractor's connection closed (run_arm's finally): {closed}; manifests {before['run_manifests']} -> {after['run_manifests']}; run_calls {before['run_calls']} -> {after['run_calls']}; arms pinned {after['arms pinned']}; "
              f"fingerprint {'UNCHANGED' if fp(db_path) == f0 else 'CHANGED'}; files new {[x for x in listing(db_path.parent) if x not in l0]}")
            T.append((f"run_arm, {label.split(' (')[0]}", prov, "sent: 0", f"recorded: manifests +{after['run_manifests'] - before['run_manifests']}", f"database: fingerprint {'unchanged' if fp(db_path) == f0 else 'CHANGED'}",
                      f"extractor and client built first: {len(made) == 1}", "run_arm raised " + r[1].split(":")[0]))
    arm, db_path, spec_path = make_case("p4_main_dirty", "openai", enabled=True)
    with patch.object(sys, "argv", ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path), "--arm", arm]), patch.object(rm, "git_state", DIRTY):
        r, so, se = called(cli.main)
    P(f"\n--- main() --arm <enabled> on a dirty tree: main {r[0]} {r[1]}; stdout {so.strip().splitlines()[-2:]}; main has no handler for it (it returns no status: the exception leaves main)")

    # ── PART 4b: Q2's table ──
    P("\n=== Q2's table — path by condition")
    P("path / condition | transport | sent | recorded | stored or database | files / other | outcome")
    for row in T: P(" | ".join(row))

    # ── PART 5 ──
    P("\n=== PART 5 — the acceptance test's three statements at HEAD")
    s1 = [row for row in T if row[0].startswith("class.run()")]
    P(f"  1. 'An extractor with no run raises before any send': {'HOLDS' if all(row[2] == 'sent: 0 call(s)' for row in s1) else 'FAILS'} — " + "; ".join(f"[{row[1]}, {row[0].split('arm ')[1]}] {row[2]}, {row[6]}" for row in s1))
    s2a = [row for row in T if row[0].startswith(("show_progress (a", "dry_run (a"))]; s2b = [row for row in T if row[0].startswith(("show_progress (b", "show_progress (c", "show_progress (d", "dry_run (b", "dry_run (c", "dry_run (d"))]
    P(f"  2a. '`--progress` and `--dry-run` against a missing path create no file': {'HOLDS' if not any('CREATED' in row[4] for row in s2a) else 'FAILS'} — " + "; ".join(f"{row[0]}: {row[4].split(';')[0]}" for row in s2a))
    P(f"  2b. '… and against an existing database leave its fingerprint unchanged': " + "; ".join(f"{row[0]}: {row[4]}" for row in s2b))
    s3 = [row for row in T if row[0].startswith("run_arm, dirty tree")]
    P(f"  3. '`run_arm` on a dirty tree refuses before an extractor exists': {'HOLDS' if not any('True' in row[5] for row in s3) else 'FAILS'} — " + "; ".join(f"[{row[1]}] {row[5]}; {row[6]}" for row in s3))

    # ── PART 6 ──
    P("\n=== PART 6 — Q4: the existing tests that name the cloud path, run under an observer (TESTS RUN; nothing under tests/ is edited)")
    part6(P)

    P("\n=== the record")
    P(f"fake SDK client constructions: {REC['constructors']}; provider calls made to the fake: {len(REC['calls'])}; httpx sends {REC['httpx_send']}; socket connects {REC['socket_connect']}")
    P(f"the real SDK classes were never constructed by the probe: for its whole length openai.OpenAI and anthropic.Anthropic were the fakes (is the real class: {openai.OpenAI is REAL['openai']}, {anthropic.Anthropic is REAL['anthropic']}); every construction above was of a fake")
    P(f"provider key names asked of the environment by the transports: {len(REC['key_asks'])} ask(s), every one answered by the probe's proxy ({sorted(set(REC['key_asks']))}); "
      f"the process's real environment held neither name: {[k in REAL_OS.environ for k in KEYS]}")
    P(f"sqlite3.connect was wrapped for the whole probe: {len(REC['connects'])} recorded open(s), every path under the scratch root; paths refused as outside it: {len(REC['refused_paths'])}")
    print("\n".join(out))


PLUGIN = r'''
"""observer plugin written by fake_probe_u35a.py (PART 6): records, per test, what the cloud classes were asked to do. It changes no behaviour:
each wrapper records and calls the original."""
import functools, json, os
import pytest
from engine.cloud import base as cb, openai_extractor as oe, anthropic_extractor as ae
REC = {}; CUR = [None]; OUT = os.environ["U35A_OBSERVER_OUT"]

def note(kind, **k):
    if CUR[0] is not None: REC.setdefault(CUR[0], {"events": [], "outcome": {}})["events"].append(dict(kind=kind, **k))

def wrap(cls, name, kind):
    orig = cls.__dict__[name]
    @functools.wraps(orig)
    def w(self, *a, **k):
        note(kind, cls=type(self).__name__, provider=getattr(self, "PROVIDER", None), run_id_none=getattr(self, "run_id", None) is None,
             built_by_init=getattr(self, "_u35a_init", False))
        return orig(self, *a, **k)
    setattr(cls, name, w)

_init = cb.CloudExtractorBase.__init__
@functools.wraps(_init)
def init(self, *a, **k):
    self._u35a_init = True
    try:
        _init(self, *a, **k)
    except BaseException as e:
        note("init", cls=type(self).__name__, provider=getattr(self, "PROVIDER", None), raised=type(e).__name__, arm=None, enabled=None); raise
    arm = getattr(self, "arm_name", None)
    note("init", cls=type(self).__name__, provider=self.PROVIDER, raised=None, arm=arm, enabled=arm in list(self.spec.cloud.enabled_arms))
cb.CloudExtractorBase.__init__ = init
import openai, anthropic
SDK = {"openai.OpenAI": 0, "anthropic.Anthropic": 0}
for label, c in (("openai.OpenAI", openai.OpenAI), ("anthropic.Anthropic", anthropic.Anthropic)):
    o = c.__init__
    def counted(self, *a, _o=o, _l=label, **k):
        SDK[_l] += 1; return _o(self, *a, **k)
    c.__init__ = counted
wrap(cb.CloudExtractorBase, "send", "send"); wrap(cb.CloudExtractorBase, "extract_with_completeness", "extract_with_completeness")
for m in (oe.OpenAIExtractor, ae.AnthropicExtractor):
    wrap(m, "run", "run"); wrap(m, "extract_paper", "extract_paper")

@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item, nextitem):
    CUR[0] = item.nodeid; REC.setdefault(item.nodeid, {"events": [], "outcome": {}})
    yield
    CUR[0] = None

def pytest_runtest_logreport(report):
    REC.setdefault(report.nodeid, {"events": [], "outcome": {}})["outcome"][report.when] = report.outcome

def pytest_sessionfinish(session, exitstatus):
    json.dump({"tests": REC, "real_sdk_constructions": SDK, "key_names_in_env": [k in os.environ for k in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")]}, open(OUT, "w"))
'''


def part6(P):
    names = ("OpenAIExtractor", "AnthropicExtractor", "CloudExtractorBase", "run_cloud_extraction", "engine.cloud")
    files = sorted(str(p) for p in Path("tests").rglob("test_*.py") if any(n in p.read_text(encoding="utf-8") for n in names))
    plug = TMP / "p6_plugin"; plug.mkdir(); (plug / "u35a_observer.py").write_text(PLUGIN); outp = TMP / "p6_observed.json"
    env = {k: v for k, v in os.environ.items() if k not in KEYS}
    env.update(PYTHONPATH=str(plug), PYTHONDONTWRITEBYTECODE="1", U35A_OBSERVER_OUT=str(outp))
    cmd = [sys.executable, "-B", "-m", "pytest", *files, "-q", "-p", "u35a_observer", "-p", "no:cacheprovider", "--basetemp", str(TMP / "p6_basetemp"),
           "-m", "not network and not ollama and not integration"]
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    P(f"  test files that hold one of {names} (text): {len(files)}")
    for f in files: P(f"    {f}")
    P(f"  child pytest: -m 'not network and not ollama and not integration' -p u35a_observer -p no:cacheprovider --basetemp <scratch>/p6_basetemp; exit {r.returncode}; last line: {r.stdout.strip().splitlines()[-1] if r.stdout.strip() else r.stderr.strip()[-300:]}")
    whole = json.load(open(outp)); rec = whole["tests"]
    P(f"  in the child: real SDK client constructions (the real classes' __init__ counted) {whole['real_sdk_constructions']}; the two provider key names in its environment {whole['key_names_in_env']}")
    fn = lambda nid: nid.split("[")[0]
    ran = {n: v for n, v in rec.items() if v["outcome"].get("call") or v["outcome"].get("setup")}
    oc = {}
    for n, v in ran.items():
        o = "failed" if "failed" in v["outcome"].values() else ("skipped" if "skipped" in v["outcome"].values() else "passed"); oc[o] = oc.get(o, 0) + 1
    P(f"  test ids observed: {len(ran)} ({oc}); distinct test functions: {len({fn(n) for n in ran})}")
    def having(pred): return sorted(n for n, v in ran.items() if any(pred(e) for e in v["events"]))
    def line(label, ids):
        P(f"  {label}: {len(ids)} test id(s), {len({fn(i) for i in ids})} test function(s), in {len({i.split('::')[0] for i in ids})} file(s)")
        byf = {}
        for i in ids: byf.setdefault(i.split("::")[0], set()).add(fn(i))
        for f in sorted(byf): P(f"      {f}: {len(byf[f])} function(s)")
        return ids
    transport = lambda e: e.get("provider") in ("openai", "anthropic")
    P("  — what the tests do today")
    built = line("tests in which a transport class's constructor is entered", having(lambda e: e["kind"] == "init" and transport(e)))
    line("  of those, the arm it names is NOT in its spec's enabled_arms", having(lambda e: e["kind"] == "init" and transport(e) and e["raised"] is None and e["enabled"] is False))
    line("  of those, the arm it names IS in its spec's enabled_arms", having(lambda e: e["kind"] == "init" and transport(e) and e["raised"] is None and e["enabled"] is True))
    line("tests in which the base class alone (PROVIDER '') is constructed", having(lambda e: e["kind"] == "init" and not transport(e)))
    line("tests in which a method is entered on an instance the constructor never built (object.__new__ or the like)", having(lambda e: e["kind"] != "init" and not e["built_by_init"]))
    line("tests in which run() is entered with a run id set", having(lambda e: e["kind"] == "run" and not e["run_id_none"]))
    line("tests in which send is entered with a run id set", having(lambda e: e["kind"] == "send" and not e["run_id_none"]))
    P("  — the three readings of 'An extractor with no run raises before any send' (a test is counted when it enters the place with run_id None, so it would meet the refusal)")
    a = line("READING 1, a refusal in send without a run id", having(lambda e: e["kind"] == "send" and e["run_id_none"]))
    b = line("READING 2, a refusal in run() without a run id", having(lambda e: e["kind"] == "run" and e["run_id_none"]))
    c = line("READING 3, a refusal in the constructor (no constructor is given a run today, so every test that enters a transport constructor)", built)
    line("  (beside reading 2: tests that enter extract_paper or extract_with_completeness with run_id None and never enter run() so)", sorted(set(having(lambda e: e["kind"] in ("extract_paper", "extract_with_completeness") and e["run_id_none"])) - set(b)))
    line("  (beside reading 1: tests that enter run(), extract_paper or extract_with_completeness with run_id None and do not reach send so — send is replaced or the call fails first)",
         sorted(set(having(lambda e: e["kind"] in ("run", "extract_paper", "extract_with_completeness") and e["run_id_none"])) - set(a)))
    line("the union of the three readings", sorted(set(a) | set(b) | set(c)))
    P("  — the tests whose stated purpose is the behaviour outside a run (name or docstring text 'outside a run' / 'outside_a_run' / 'no run on the instance'), with their record")
    import ast
    for f in files:
        src = Path(f).read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(src)):
            if isinstance(node, ast.FunctionDef) and node.name.startswith("test_"):
                doc = ast.get_docstring(node) or ""
                if any(s in node.name for s in ("outside_a_run", "without_a_run", "no_run")) or any(s in doc for s in ("outside a run", "no run on the instance", "Outside a run")):
                    ids = [n for n in ran if n.split("::")[0] == f and fn(n).split("::")[-1] == node.name]
                    ev = sorted({(e["kind"], "run_id None" if e.get("run_id_none") else ("run id set" if "run_id_none" in e else "")) for n in ids for e in ran[n]["events"]})
                    P(f"    {f}:{node.lineno} {node.name} — in reading 1: {any(i in a for i in ids)}; 2: {any(i in b for i in ids)}; 3: {any(i in c for i in ids)}; observed {ev}")


with patch.object(httpx.Client, "send", refuse("httpx_send")), patch.object(socket.socket, "connect", refuse("socket_connect")), \
        patch.object(sqlite3, "connect", connect), patch.object(oe, "os", OsProxy()), patch.object(ae, "os", OsProxy()), \
        patch.object(oe.openai, "OpenAI", fake_client("openai")), patch.object(ae.anthropic, "Anthropic", fake_client("anthropic")), \
        patch.object(bg, "DATA_ROOT", TMP / "background_data_root"):
    main()

"""12ao-U36A — FAKE probe for U36's Phase A ("The cloud prompt is built from the codebook the manifest hashed"; INT-i12-10), on
12an_U35A/fake_probe_u35a.py's scratch setup, seams and fake SDK classes (make_case on ReviewDatabase's own migrations, the fake client in
the SDK's own response shapes, rm.git_state patched clean, httpx.Client.send and socket.socket.connect refusing recorders, the
sqlite3.connect guard, an os proxy that answers the two provider key names itself). At HEAD:
  GUARD    the connect guard's negative control: one open of a path outside the scratch root, which must raise; printed first.
  CASE i   one file: the layout a defaulted --db gives, driven through main() with no --db and the data root REDIRECTED in process to a
           scratch directory by patching every loaded module attribute named DATA_ROOT (the census's list), shown complete first.
  CASE ii  two files, one field set: the database under the scratch root, beside it a MARKED copy of the tracked codebook whose first
           field's definition carries a mark and nothing else differs; run_arm.
  CASE iii two files, two field sets: a marked copy lacking one field the tracked codebook has; apart, one with a field it lacks; run_arm.
  CASE iv  one file absent: a scratch review under an id of its own (no directory under data/), through run_arm; apart, a database
           directory with no codebook beside it.
  CASE v   another review (N36): a codebook beside the database that declares another review (run_arm, show_progress, dry_run, and main()
           with --progress and with --dry-run); apart, a scratch database an earlier scratch run of another review id wrote to (that run
           made with the data root redirected, as in case i), then run for this review with this review's codebook put beside it.
  SCHEMA   Q6: every table and column of a fresh scratch database whose name holds "review", and review_identities' rows.
  ACCEPT   the acceptance test's two statements at HEAD, each as holds or fails with the line that decides it.
  PART 6   Q4: the existing tests that name the cloud classes, RUN in a child pytest under an observer plugin (written to the scratch
           root): for each test, every build_prompt entered, with whether the database's directory is the data root of its spec's review
           id at that moment and whether the codebook beside the database is byte-equal to the tracked one.
Every provider call goes to a fake; the fake answers with one span per field of the TRACKED codebook (the field set the prompt asks for
when the prompt is rendered from it). time.sleep in both transport modules is a no-op (their retry waits). No server, no provider, no key,
no network, no live database; nothing under data/ is created or written (the tracked codebook is read, and copied into scratch).
usage, from the repository root:
  env -u OPENAI_API_KEY -u ANTHROPIC_API_KEY PYTHONDONTWRITEBYTECODE=1 .venv/bin/python -B fake_probe_u36a.py <tmp dir>"""
import contextlib, hashlib, io, json, logging, os, socket, sqlite3, subprocess, sys
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, str(Path.cwd())); sys.path.insert(0, str(Path.cwd() / "tests"))
logging.disable(logging.CRITICAL)
import importlib.metadata as md
import httpx, openai, anthropic, yaml
from openai.types.chat import ChatCompletion
from anthropic.types import Message
from engine.cloud import openai_extractor as oe, anthropic_extractor as ae, base as cb
from engine.core import run_manifest as rm, effective_config as ec, codebook as cbmod, review_paths as rp, database as dbmod
from engine.core.codebook import load_codebook
from engine.core.database import ReviewDatabase
from engine.core.review_spec import load_review_spec
from engine.agents.extractor import build_extraction_prompt
from engine.search.models import Citation
from scripts import run_cloud_extraction as cli
from engine.utils import background as bg
from _event_store_fixture import seed_eligibility
from _parsed_text_fixture import write_parsed

TMP = Path(sys.argv[1]).resolve(); TMP.mkdir(parents=True, exist_ok=True)
REVIEW = "surgical_autonomy"; OWN_ID = "u36aprobe"; OTHER_ID = "u36aother"
SPEC_PATH = Path("review_specs/surgical_autonomy.yaml"); CODEBOOK = Path("data/surgical_autonomy/extraction_codebook.yaml")
REAL_DATA_ROOT = dbmod.DATA_ROOT
CBK = load_codebook(CODEBOOK); SENTINEL = CBK.canonical_absence_sentinel
REAL = {"openai": openai.OpenAI, "anthropic": anthropic.Anthropic}; REAL_CONNECT = sqlite3.connect; REAL_OS = os
KEYS = ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")
REC = {"constructors": {"openai": 0, "anthropic": 0}, "calls": [], "httpx_send": 0, "socket_connect": 0, "key_asks": [], "connects": [], "refused_paths": []}
STATE = {"key": "placeholder-not-a-credential", "quiet": False}
PROVIDERS = ["openai", "anthropic"]
CLS = {"openai": oe.OpenAIExtractor, "anthropic": ae.AnthropicExtractor}
ORDER = [f for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier)]
PAPER_TEXT = "A paper.\n\nSnippet for study_type.\n\nForty patients were enrolled.\n"
MARK = "U36A-MARK-BESIDE-THE-DATABASE"
TRACKED_SHA = lambda: hashlib.sha256(CODEBOOK.read_bytes()).hexdigest()


def span(f):
    if f["name"] == "study_type":
        return {"field_name": "study_type", "value": "Original Research", "source_snippet": "Snippet for study_type.", "confidence": 0.9, "tier": f["tier"]}
    return {"field_name": f["name"], "value": SENTINEL, "source_snippet": "", "confidence": 0.9, "tier": f["tier"]}


COMPLETE = json.dumps({"fields": [span(f) for f in ORDER]})


# ── seams (the form's) ───────────────────────────────────────────────
def connect(database, *a, **k):
    """sqlite3.connect for the whole probe: every path recorded; a path outside TMP is REFUSED by raising, before it is opened."""
    s = str(database); path = s[5:].split("?")[0] if s.startswith("file:") else s
    if path != ":memory:" and not Path(path).resolve().is_relative_to(TMP):
        REC["refused_paths"].append(path); raise RuntimeError("probe: a database path outside the scratch directory was refused")
    if not STATE["quiet"]:
        fr = sys._getframe(1); REC["connects"].append((f"{Path(fr.f_code.co_filename).name}:{fr.f_lineno}", path))
    return REAL_CONNECT(database, *a, **k)


class EnvProxy:
    def get(self, name, default=None):
        if name in KEYS:
            REC["key_asks"].append(name); return STATE["key"]
        return REAL_OS.environ.get(name, default)


class OsProxy:
    environ = EnvProxy()
    def __getattr__(self, n): return getattr(REAL_OS, n)


def fake_client(provider):
    def create(**payload):
        user = [m for m in payload["messages"] if m["role"] == "user"][0]["content"]
        REC["calls"].append({"provider": provider, "payload": payload, "user": user})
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


def refuse(kind):
    def f(self, *a, **k):
        REC[kind] += 1; raise RuntimeError("no network")
    return f


CLEAN = lambda *a, **k: rm.GitState(commit="b" * 40, dirty=False, tag=None)


@contextlib.contextmanager
def quiet():
    old = STATE["quiet"]; STATE["quiet"] = True
    try: yield
    finally: STATE["quiet"] = old


# ── scratch reviews ──────────────────────────────────────────────────
def spec_text(enabled, review=REVIEW):
    t = SPEC_PATH.read_text(); assert t.count("enabled_arms: []") == 1 and t.count("review_id: surgical_autonomy") == 1
    return t.replace("review_id: surgical_autonomy", f"review_id: {review}").replace("enabled_arms: []", f"enabled_arms: [{enabled}]" if enabled else "enabled_arms: []")


def codebook_text(review=REVIEW, variant=None):
    """the tracked codebook's text with its review line set, and (variant) 'mark': the first field's definition carries MARK;
    'lack': the mark and the last field removed; 'extra': the mark and one field added (a copy of the last field under a new name)."""
    t = CODEBOOK.read_text(); assert t.count('review: "surgical_autonomy"') == 1
    t = t.replace('review: "surgical_autonomy"', f'review: "{review}"')
    if variant is None: return t
    doc = yaml.safe_load(t)
    doc["fields"][0]["definition"] = doc["fields"][0]["definition"].rstrip() + " " + MARK
    if variant == "lack":
        doc["fields"] = doc["fields"][:-1]
    elif variant == "extra":
        new = json.loads(json.dumps(doc["fields"][-1])); new["name"] = "u36a_extra_field"; doc["fields"].append(new)
    return yaml.safe_dump(doc, sort_keys=False, allow_unicode=True)


def arm_of(provider):
    return next(a.name for a in load_review_spec(SPEC_PATH).arms if a.provider == provider)


def make_case(name, provider, *, enabled=True, review=REVIEW, variant=None, codebook=True, papers=1, cb_review=None):
    """A fresh scratch review: ReviewDatabase's own schema under <TMP>/<name>/<review>/, `papers` eligible papers with recorded parsed text,
    a codebook beside the database (the tracked text, its review line set to cb_review or review, and its variant), and a spec copy."""
    with quiet():
        d = TMP / name; d.mkdir()
        db = ReviewDatabase(review, data_root=d)
        db.add_papers([Citation(title=f"P{i}", source="pubmed", pmid=str(i)) for i in range(1, papers + 1)])
        for pid in [r["id"] for r in db.get_papers_by_status("INGESTED")]:
            seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
        db._conn.commit(); db_path = Path(db.db_path); db.close()
        if codebook: (db_path.parent / "extraction_codebook.yaml").write_text(codebook_text(cb_review or review, variant))
        arm = arm_of(provider)
        spec_path = d / "spec.yaml"; spec_path.write_text(spec_text(arm if enabled else None, review))
    return arm, db_path, spec_path, d


def called(fn, *a, **k):
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        try: r = ("returned", fn(*a, **k))
        except BaseException as e:  # noqa: BLE001
            r = ("raised", f"{type(e).__name__}: {' '.join(str(e).split())[:260]}", e)
    return r, out.getvalue(), err.getvalue()


def ro(db_path):
    return REAL_CONNECT(f"file:{db_path}?mode=ro", uri=True)


def record(db_path):
    """what the run left: manifest(s), the cloud stage row(s), the arm pin(s), run_calls, cloud_extractions, spans and claim events"""
    with quiet():
        c = ro(db_path); c.row_factory = sqlite3.Row
        try:
            out = {}
            out["manifests"] = [dict(r) for r in c.execute("SELECT run_id, run_kind, review_id, end_status, end_reason, codebook_hash, codebook_sha256, manifest_json FROM run_manifests ORDER BY run_id")]
            for m in out["manifests"]:
                mj = json.loads(m.pop("manifest_json")); m["manifest.codebook"] = mj.get("codebook"); m["manifest.spec_source"] = mj.get("spec_source")
            out["stage_rows"] = [dict(r) for r in c.execute("SELECT run_id, stage, prompt_hash FROM run_stage_configs ORDER BY run_id, stage")]
            out["arms"] = [dict(r) for r in c.execute("SELECT arm_name, configuration_marker, pinned_run_id, configuration_json FROM arms WHERE configuration_marker = 'pinned' ORDER BY arm_name")]
            for a in out["arms"]:
                cj = json.loads(a.pop("configuration_json") or "{}"); a["pin.codebook_hash"] = cj.get("codebook_hash")
                a["pin.cloud prompt_hash"] = {k: v.get("prompt_hash") for k, v in (cj.get("stages") or {}).items()}
            out["run_calls"] = [dict(r) for r in c.execute("SELECT run_id, stage, paper_id, request_hash, outcome FROM run_calls ORDER BY rowid")]
            out["cloud_extractions"] = [dict(r) for r in c.execute("SELECT id, paper_id, arm, codebook_hash, codebook_sha256, length(prompt_text) AS prompt_chars, instr(prompt_text, ?) > 0 AS mark_in_prompt_text FROM cloud_extractions ORDER BY id", (MARK,))]
            out["span_fields"] = [r[0] for r in c.execute("SELECT field_name FROM cloud_evidence_spans ORDER BY id")]
            out["claim_events"] = tuple(c.execute("SELECT COUNT(*), COUNT(DISTINCT field_name) FROM field_events WHERE event_type IN ('asserted', 'declined', 'contract_unmet')").fetchone())
            return out
        finally:
            c.close()


def sent_check(P, spec_path, arm, calls, beside, tracked=CODEBOOK):
    """for the prompts the fake received: which file's text (the mark); equality with the builder's output from each file; and the prompt
    as sent, rebuilt on the resolver's sentinel text, hashed by the resolver's own prompt_hash (its render_messages answered with it)"""
    spec = load_review_spec(spec_path); stage = f"{ec.CLOUD_STAGE_PREFIX}{arm}"; cfg = ec.stage_config(stage, spec)
    res = {}
    for i, call in enumerate(calls):
        u = call["user"]
        from_tracked = u == build_extraction_prompt(PAPER_TEXT, spec, tracked)
        from_beside = beside.exists() and u == build_extraction_prompt(PAPER_TEXT, spec, beside)
        s = u.replace(PAPER_TEXT, ec.SENTINEL_TEXT, 1) if u.count(PAPER_TEXT) == 1 else None
        h = None
        if s is not None:
            with patch.object(ec, "render_messages", lambda *a, **k: cb.outbound_messages(s)):
                h = ec.prompt_hash(stage, spec, cfg)
        res[i] = {"mark in the prompt sent": MARK in u, "equals the builder's prompt from the tracked file": from_tracked,
                  "equals the builder's prompt from the file beside the database": from_beside, "sentinel rebuild hash": h,
                  "request hash (sha256_canonical of the payload)": ec.sha256_canonical(call["payload"])}
    h_tracked = ec.prompt_hash(stage, spec, cfg, codebook_path=tracked)
    h_beside = ec.prompt_hash(stage, spec, cfg, codebook_path=beside) if beside.exists() else None
    return res, h_tracked, h_beside


def drive_run_arm(P, tag, prov, arm, db_path, spec_path, beside, extra=None):
    c0 = len(REC["calls"])
    with patch.object(rm, "git_state", CLEAN):
        r, so, se = called(cli.run_arm, arm, str(db_path), str(spec_path), None, None)
    calls = REC["calls"][c0:]
    P(f"  [{prov}] run_arm {r[0]}{'' if r[0] == 'returned' else ' — ' + r[1].replace(str(Path.cwd()), '<repo>').replace(str(TMP), '<scratch>')}")
    P(f"  [{prov}] provider calls to the fake: {len(calls)}")
    rec = record(db_path) if db_path.exists() else {}
    return r, calls, rec


def report_split(P, prov, arm, db_path, spec_path, calls, rec, beside):
    res, h_tr, h_bs = sent_check(P, spec_path, arm, calls, beside)
    stage = f"{ec.CLOUD_STAGE_PREFIX}{arm}"
    man = rec["manifests"][-1] if rec.get("manifests") else {}
    srow = [s for s in rec.get("stage_rows", []) if s["stage"] == stage]
    bcb = load_codebook(beside) if beside.exists() else None
    P(f"  [{prov}] the manifest: review_id {man.get('review_id')!r}; end_status {man.get('end_status')!r}; codebook_hash {str(man.get('codebook_hash'))[:16]}…, codebook_sha256 {str(man.get('codebook_sha256'))[:16]}…")
    P(f"  [{prov}]   = the file beside the database's (semantic {str(bcb.semantic_hash)[:16] if bcb else '-'}…, sha256 {str(bcb.sha256)[:16] if bcb else '-'}…): "
      f"{bool(bcb) and man.get('codebook_hash') == bcb.semantic_hash and man.get('codebook_sha256') == bcb.sha256}; = the tracked file's (semantic {CBK.semantic_hash[:16]}…, sha256 {CBK.sha256[:16]}…): "
      f"{man.get('codebook_hash') == CBK.semantic_hash and man.get('codebook_sha256') == CBK.sha256}")
    P(f"  [{prov}] the cloud stage's prompt hash in run_stage_configs: {srow[0]['prompt_hash'][:16] if srow else '-'}…; the resolver's hash over the file beside the database "
      f"{str(h_bs)[:16]}… (equal: {bool(srow) and srow[0]['prompt_hash'] == h_bs}); over the tracked file {h_tr[:16]}… (equal: {bool(srow) and srow[0]['prompt_hash'] == h_tr})")
    for i, v in res.items():
        P(f"  [{prov}] prompt sent #{i + 1}: mark present {v['mark in the prompt sent']}; = the builder's prompt from the tracked file {v['equals the builder' + chr(39) + 's prompt from the tracked file']}; "
          f"= from the file beside the database {v['equals the builder' + chr(39) + 's prompt from the file beside the database']}; rebuilt on the sentinel text and hashed by prompt_hash: "
          f"{str(v['sentinel rebuild hash'])[:16]}… = the manifest's stage prompt hash: {bool(srow) and v['sentinel rebuild hash'] == srow[0]['prompt_hash']}; = the tracked file's: {v['sentinel rebuild hash'] == h_tr}")
    rcs = [c for c in rec.get("run_calls", [])]
    P(f"  [{prov}] run_calls: {[(c['stage'], c['outcome'], c['request_hash'][:12] if c['request_hash'] else None) for c in rcs]}; each request hash = sha256_canonical of the payload the fake received: "
      f"{[c['request_hash'] == res[i]['request hash (sha256_canonical of the payload)'] for i, c in enumerate(rcs) if i in res]}")
    pins = [a for a in rec.get("arms", []) if a["arm_name"] == arm]
    if pins:
        p = pins[0]; P(f"  [{prov}] the arm pin: codebook_hash {str(p['pin.codebook_hash'])[:16]}… = the file beside the database's: {bool(bcb) and p['pin.codebook_hash'] == bcb.semantic_hash}; = the tracked file's: {p['pin.codebook_hash'] == CBK.semantic_hash}; its stage prompt hash(es) {dict((k, str(v)[:16]) for k, v in p['pin.cloud prompt_hash'].items())}")
    for ce in rec.get("cloud_extractions", []):
        P(f"  [{prov}] cloud_extractions id {ce['id']}: codebook_hash = beside's {bool(bcb) and ce['codebook_hash'] == bcb.semantic_hash}, = tracked's {ce['codebook_hash'] == CBK.semantic_hash}; codebook_sha256 = beside's {bool(bcb) and ce['codebook_sha256'] == bcb.sha256}; mark in its stored prompt_text {bool(ce['mark_in_prompt_text'])}")
    P(f"  [{prov}] cloud_evidence_spans fields stored: {len(rec.get('span_fields', []))}; claim events (count, distinct fields): {rec.get('claim_events')}")
    return res, h_tr, h_bs, srow


def main():
    out = []; P = out.append; T = []
    P("installed (importlib.metadata): " + ", ".join(f"{p} {md.version(p)}" for p in ("openai", "anthropic", "httpx")))
    P(f"the two provider key names in this process's environment: {[k in REAL_OS.environ for k in KEYS]} (launched with both unset; a membership test, no value read)")
    data_before = (TRACKED_SHA(), sorted(p.name for p in REAL_DATA_ROOT.iterdir()), REAL_DATA_ROOT.stat().st_mtime_ns)
    P(f"data/ before: the tracked codebook's sha256 {data_before[0]}; data/'s top-level entries {len(data_before[1])}; data/'s mtime_ns {data_before[2]}")
    # ── GUARD ──
    P("\n=== GUARD — the connect guard's negative control: one open of a path outside the scratch root")
    outside = TMP.parent / "u36a_guard_control_outside.db"
    r, so, se = called(sqlite3.connect, str(outside))
    P(f"  sqlite3.connect({str(outside).replace(str(TMP.parent), '<scratch parent>')}) {r[0]} {r[1] if r[0] == 'raised' else ''}; the file exists after: {outside.exists()}")
    if r[0] != "raised" or outside.exists():
        P("  STOP: the guard's negative control did not raise; no case is driven"); print("\n".join(out)); sys.exit(3)
    # ── CASE i ──
    P("\n=== CASE i — one file: the layout a defaulted --db gives, the data root REDIRECTED in process (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path, d = make_case(f"ci_{prov}", prov)
        names = []
        stack = contextlib.ExitStack()
        with stack:
            for mname, mod in sorted(list(sys.modules.items())):
                if mod is None or mname == "__main__": continue
                for k, v in list(getattr(mod, "__dict__", {}).items()):
                    if isinstance(v, Path) and v.resolve() == REAL_DATA_ROOT.resolve():
                        stack.enter_context(patch.object(mod, k, d)); names.append(f"{mname}.{k}")
            left = [f"{m}.{k}" for m, mod in list(sys.modules.items()) if mod is not None and m != "__main__" for k, v in list(getattr(mod, "__dict__", {}).items())
                    if isinstance(v, Path) and v.resolve() == REAL_DATA_ROOT.resolve()]
            P(f"  [{prov}] loaded module attributes (any name) equal to the real data root, each patched to the scratch root ({len(names)}): {names}")
            P(f"  [{prov}] loaded module attributes, of any name, still equal to the real data root after the patch (the probe's own REAL_DATA_ROOT apart): {left or 'none'}; data_root_for({REVIEW!r}) -> <scratch>/{rp.data_root_for(REVIEW).relative_to(TMP)}; "
              f"codebook_path_for -> <scratch>/{cbmod.codebook_path_for(REVIEW).relative_to(TMP)}; the database's directory is that data root: {db_path.parent == rp.data_root_for(REVIEW)}")
            complete = not left and rp.data_root_for(REVIEW) == db_path.parent and cbmod.codebook_path_for(REVIEW) == db_path.parent / "extraction_codebook.yaml"
            P(f"  [{prov}] the redirect is complete for the cloud path's resolvers: {complete}")
            if not complete:
                P(f"  [{prov}] NOT DRIVEN (the redirect could not be shown complete)"); continue
            c0 = len(REC["calls"])
            argv = ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--arm", arm]
            with patch.object(sys, "argv", argv), patch.object(rm, "git_state", CLEAN):
                r, so, se = called(cli.main)
            calls = REC["calls"][c0:]
            P(f"  [{prov}] main() --review {REVIEW} --spec <scratch spec, arm enabled> --arm {arm} (no --db): {r[0]} {r[1] if r[0] == 'returned' else r[1]}; provider calls {len(calls)}")
            beside = db_path.parent / "extraction_codebook.yaml"
            same = load_codebook(beside) is load_codebook(cbmod.codebook_path_for(REVIEW))
            P(f"  [{prov}] load_codebook(beside the database) and load_codebook(codebook_path_for(review)) are one cached object: {same}")
            rec = record(db_path)
            res, h_tr, h_bs, srow = sent_check(P, spec_path, arm, calls, beside, tracked=beside)[0], None, None, [s for s in rec["stage_rows"] if s["stage"].endswith(arm)]
            for i, v in res.items():
                P(f"  [{prov}] prompt sent #{i + 1}, rebuilt on the sentinel text and hashed by prompt_hash: = the manifest's cloud stage prompt hash: {bool(srow) and v['sentinel rebuild hash'] == srow[0]['prompt_hash']}")
            ok = bool(calls) and bool(srow) and all(v["sentinel rebuild hash"] == srow[0]["prompt_hash"] for v in res.values())
            T.append(("i one file (defaulted --db, data root redirected)", prov, "beside = data root", "beside = data root", "equal" if ok else "NOT equal", "no", f"stored {len(rec['cloud_extractions'])} extraction(s), end {rec['manifests'][-1]['end_status'] if rec['manifests'] else '-'}"))
    # ── CASE ii ──
    P("\n=== CASE ii — two files, one field set: a MARKED copy beside a database under the scratch root, the tracked file at data/<review_id>/ (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path, d = make_case(f"cii_{prov}", prov, variant="mark")
        beside = db_path.parent / "extraction_codebook.yaml"
        P(f"\n--- [{prov}] the marked copy differs from the tracked file: semantic hash {load_codebook(beside).semantic_hash != CBK.semantic_hash}; field names equal {load_codebook(beside).field_names == CBK.field_names}")
        r, calls, rec = drive_run_arm(P, "ii", prov, arm, db_path, spec_path, beside)
        res, h_tr, h_bs, srow = report_split(P, prov, arm, db_path, spec_path, calls, rec, beside)
        P(f"  [{prov}] anything refused or warned: run_arm {r[0]}; manifest end_status {rec['manifests'][-1]['end_status'] if rec['manifests'] else '-'}")
        v0 = res.get(0, {})
        T.append(("ii two files, one field set", prov, "tracked (no mark)" if calls and not v0.get("mark in the prompt sent") else ("beside (mark)" if calls else "no prompt"),
                  "beside" if rec["manifests"] and rec["manifests"][-1]["codebook_sha256"] == load_codebook(beside).sha256 else "?",
                  "equal" if srow and v0.get("sentinel rebuild hash") == srow[0]["prompt_hash"] else "NOT equal", "no" if r[0] == "returned" else "raised",
                  f"stored {len(rec['cloud_extractions'])} extraction(s), its codebook hashes the beside file's; end {rec['manifests'][-1]['end_status'] if rec['manifests'] else '-'}"))
    # ── CASE iii ──
    P("\n=== CASE iii — two files, two field sets (FAKE): the fake answers one span per field of the TRACKED codebook")
    for variant, label in (("lack", "the copy beside the database LACKS the tracked file's last field"), ("extra", "the copy beside the database HAS a field the tracked file lacks")):
        for prov in PROVIDERS:
            arm, db_path, spec_path, d = make_case(f"ciii_{variant}_{prov}", prov, variant=variant)
            beside = db_path.parent / "extraction_codebook.yaml"; bcb = load_codebook(beside)
            P(f"\n--- [{prov}] {label}: beside {len(bcb.field_names)} fields, tracked {len(CBK.field_names)}; only beside {sorted(set(bcb.field_names) - set(CBK.field_names))}, only tracked {sorted(set(CBK.field_names) - set(bcb.field_names))}")
            tel0 = sorted(p.name for p in db_path.parent.rglob("*") if p.is_file())
            r, calls, rec = drive_run_arm(P, "iii", prov, arm, db_path, spec_path, beside)
            res, h_tr, h_bs, srow = report_split(P, prov, arm, db_path, spec_path, calls, rec, beside)
            asked = [f["name"] for tier in (1, 2, 3, 4) for f in CBK.fields_by_tier(tier) if f"**{f['name']}**" in calls[0]["user"]] if calls else []
            P(f"  [{prov}] the prompt asked for {len(asked)} fields (names in the prompt sent, of the tracked file's); the class's expected field set held {len(bcb.field_names)} (the file beside the database's, expected_field_names over it)")
            tel = db_path.parent / "extraction_telemetry"
            rows = []
            for p in sorted(db_path.parent.rglob("*.jsonl")):
                for l in p.read_text().splitlines():
                    with contextlib.suppress(Exception):
                        j = json.loads(l); rows.append((j.get("attempt"), j.get("outcome"), j.get("missing_fields")))
            P(f"  [{prov}] the completeness check (telemetry rows: attempt, outcome, missing): {rows}")
            stored = set(rec["span_fields"])
            P(f"  [{prov}] the store: spans written for {len(stored)} field(s); dropped (sent, not stored) {sorted(set(CBK.field_names) - stored) if rec['cloud_extractions'] else '—'}; run closed {rec['manifests'][-1]['end_status'] if rec['manifests'] else '-'}")
            T.append((f"iii two field sets ({variant})", prov, f"tracked ({len(asked)} fields asked)", f"beside ({len(bcb.field_names)} fields expected)", "equal" if srow and res.get(0, {}).get("sentinel rebuild hash") == srow[0]["prompt_hash"] else "NOT equal",
                      "no" if r[0] == "returned" else "raised", f"sends {len(calls)}; stored {len(rec['cloud_extractions'])} extraction(s), {len(stored)} span field(s); end {rec['manifests'][-1]['end_status'] if rec['manifests'] else '-'}"))
    # ── CASE iv ──
    P("\n=== CASE iv — one file absent (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path, d = make_case(f"civ_ownid_{prov}", prov, review=OWN_ID)
        beside = db_path.parent / "extraction_codebook.yaml"
        P(f"\n--- [{prov}] a scratch review under its own id {OWN_ID!r}; data/{OWN_ID}/ exists: {(REAL_DATA_ROOT / OWN_ID).exists()}; the codebook beside the database declares {load_codebook(beside).review!r}")
        r, calls, rec = drive_run_arm(P, "iv", prov, arm, db_path, spec_path, beside)
        rcs = rec.get("run_calls", [])
        P(f"  [{prov}] written by then: manifests (run_kind, end_status, end_reason) {[(m['run_kind'], m['end_status'], m['end_reason']) for m in rec.get('manifests', [])]}; arms pinned {[a['arm_name'] for a in rec.get('arms', [])]}; run_calls {len(rcs)}; cloud_extractions {len(rec.get('cloud_extractions', []))}")
        tel = [l for p in sorted(db_path.parent.rglob('*.jsonl')) for l in p.read_text().splitlines()]
        P(f"  [{prov}] telemetry rows beside the database: {len(tel)}; data/{OWN_ID}/ exists after: {(REAL_DATA_ROOT / OWN_ID).exists()}")
        T.append(("iv own id, no data/<id>/", prov, "none (raised before)", "beside", "—", "raised in build_prompt, caught by run(): paper failed", f"manifest {rec['manifests'][-1]['end_status'] if rec.get('manifests') else '-'}; sends {len(calls)}"))
        arm2, db2, spec2, d2 = make_case(f"civ_nocb_{prov}", prov, codebook=False)
        P(f"--- [{prov}] a database directory with no codebook beside it")
        r2, calls2, rec2 = drive_run_arm(P, "iv-b", prov, arm2, db2, spec2, db2.parent / "extraction_codebook.yaml")
        P(f"  [{prov}] written by then: manifests {len(rec2.get('manifests', []))}; fake clients built {REC['constructors'][prov]} in all so far")
        T.append(("iv no codebook beside the database", prov, "none", "none", "—", "refused: " + (r2[1].split(":")[0] if r2[0] == "raised" else "no"), f"manifests {len(rec2.get('manifests', []))}"))
    # ── CASE v ──
    P("\n=== CASE v — another review (N36) (FAKE)")
    for prov in PROVIDERS:
        arm, db_path, spec_path, d = make_case(f"cv_otherdecl_{prov}", prov, cb_review=OTHER_ID)
        P(f"\n--- [{prov}] (a) the codebook beside the database declares {OTHER_ID!r}; the spec is {REVIEW!r}'s, the arm enabled")
        n0 = len(REC["connects"]); ctor0 = REC["constructors"][prov]
        r, calls, rec = drive_run_arm(P, "v-a", prov, arm, db_path, spec_path, db_path.parent / "extraction_codebook.yaml")
        P(f"  [{prov}] database opens before the refusal: {len(REC['connects']) - n0}; fake clients built: {REC['constructors'][prov] - ctor0}; manifests written {len(rec.get('manifests', []))}")
        T.append(("v(a) codebook beside declares another review: run_arm", prov, "none", "—", "—", "refused: " + (r[1].split(":")[0] if r[0] == "raised" else "NO"), f"opens {len(REC['connects']) - n0}"))
        for fname, args in (("show_progress", (str(db_path), str(spec_path))), ("dry_run", (str(db_path), str(spec_path), [arm]))):
            n0 = len(REC["connects"])
            r2, so, se = called(getattr(cli, fname), *args)
            P(f"  [{prov}] {fname}: {r2[0]} {r2[1] if r2[0] == 'returned' else r2[1]}; printed {so.strip().splitlines()[:2]}; database opens {len(REC['connects']) - n0}; refused: {r2[0] == 'raised' or r2[1] == 2}")
            T.append((f"v(a) the same: {fname}", prov, "none", "—", "—", "refused" if (r2[0] == "raised" or r2[1] == 2) else "NO (read)", f"opens {len(REC['connects']) - n0}"))
        for flag in (["--progress"], ["--dry-run", "--arm", arm]):
            n0 = len(REC["connects"])
            with patch.object(sys, "argv", ["run_cloud_extraction.py", "--review", REVIEW, "--spec", str(spec_path), "--db", str(db_path)] + flag):
                r3, so, se = called(cli.main)
            P(f"  [{prov}] main {' '.join(flag[:1])}: {r3[0]} {r3[1] if r3[0] == 'returned' else r3[1]}; printed {so.strip().splitlines()[:2]}; database opens {len(REC['connects']) - n0}")
        # (b) a database an earlier scratch run of another review id wrote to
        d = TMP / f"cv_shared_{prov}"; d.mkdir()
        with quiet():
            db = ReviewDatabase(OTHER_ID, data_root=d)
            db.add_papers([Citation(title="P1", source="pubmed", pmid="1")])
            for pid in [r_["id"] for r_ in db.get_papers_by_status("INGESTED")]:
                seed_eligibility(db._conn, pid); write_parsed(db, pid, PAPER_TEXT, version=1)
            db._conn.commit(); db_path = Path(db.db_path); db.close()
        (db_path.parent / "extraction_codebook.yaml").write_text(codebook_text(OTHER_ID))
        other_spec = d / "other_spec.yaml"; other_spec.write_text(spec_text(arm, OTHER_ID))
        this_spec = d / "this_spec.yaml"; this_spec.write_text(spec_text(arm, REVIEW))
        P(f"\n--- [{prov}] (b) the earlier run: review {OTHER_ID!r}, its database at <scratch>/{db_path.relative_to(TMP)}, its codebook beside it; the data root redirected to <scratch>/{d.relative_to(TMP)} for that run only")
        with contextlib.ExitStack() as st:
            for mname, mod in list(sys.modules.items()):
                if mod is not None and isinstance(getattr(mod, "__dict__", {}).get("DATA_ROOT"), Path) and mod.DATA_ROOT == REAL_DATA_ROOT:
                    st.enter_context(patch.object(mod, "DATA_ROOT", d))
            r, calls, rec = drive_run_arm(P, "v-b1", prov, arm, db_path, other_spec, db_path.parent / "extraction_codebook.yaml")
        P(f"  [{prov}] after the earlier run: manifests {[(m['review_id'], m['end_status']) for m in rec['manifests']]}; cloud_extractions {len(rec['cloud_extractions'])}; arm pinned {[a['arm_name'] for a in rec['arms']]}")
        (db_path.parent / "extraction_codebook.yaml").write_text(codebook_text(REVIEW))
        stale = load_codebook(db_path.parent / "extraction_codebook.yaml").review
        cbmod.clear_cache()   # load_codebook caches by resolved path (codebook.py:413-429): the file was rewritten in this process
        P(f"  [{prov}] (load_codebook's cache, keyed by resolved path, still answered {stale!r} for the rewritten file before clear_cache(); after it: {load_codebook(db_path.parent / 'extraction_codebook.yaml').review!r})")
        P(f"  [{prov}] then this review's codebook is put beside the same database, and {REVIEW!r}'s run is made on it (--spec <scratch copy for {REVIEW!r}>, arm enabled)")
        r, calls, rec = drive_run_arm(P, "v-b2", prov, arm, db_path, this_spec, db_path.parent / "extraction_codebook.yaml")
        P(f"  [{prov}] after: manifests (review_id, end_status) {[(m['review_id'], m['end_status']) for m in rec['manifests']]}; cloud_extractions {[(e['paper_id'], e['arm']) for e in rec['cloud_extractions']]}")
        T.append(("v(b) a database another review's run wrote to: run_arm", prov, "tracked (data/<review>/)" if calls else "none", "beside", "—", "refused: " + (r[1].split(":")[0] if r[0] == "raised" else "NO"),
                  f"manifests review_ids {[m['review_id'] for m in rec['manifests']]}; sends {len(calls)}"))
        for fname, args in (("show_progress", (str(db_path), str(this_spec))), ("dry_run", (str(db_path), str(this_spec), [arm]))):
            r2, so, se = called(getattr(cli, fname), *args)
            P(f"  [{prov}] {fname} on it for {REVIEW!r}: {r2[0]} {r2[1] if r2[0] == 'returned' else r2[1]}; printed {so.strip().splitlines()[:2]}")
    # ── SCHEMA ──
    P("\n=== SCHEMA — Q6: what a fresh scratch database holds of a review's id (the engine's migrations; never live)")
    with quiet():
        d = TMP / "schema_fresh"; d.mkdir(); db = ReviewDatabase(REVIEW, data_root=d); p0 = Path(db.db_path); db.close()
        c = ro(p0)
        for (t,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name"):
            cols = [x[1] for x in c.execute(f"PRAGMA table_info({t})")]
            hit = [x for x in cols if "review" in x.lower()]
            if "review" in t.lower() or hit: P(f"  table {t}: columns holding 'review' {hit}; all columns {cols}")
        P(f"  review_identities rows in a fresh database: {c.execute('SELECT COUNT(*) FROM review_identities').fetchone()[0]}")
        n_t = c.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
        P(f"  tables in all {n_t}")
        c.close()
    # ── TABLE ──
    P("\n=== Q2's table — case by transport")
    P("case | transport | the prompt's codebook | the manifest's codebook | prompt as sent (sentinel) vs the manifest's stage prompt hash | refused | stored / other")
    for row in T: P(" | ".join(row))
    # ── ACCEPT ──
    P("\n=== ACCEPT — the acceptance test's two statements at HEAD")
    s1 = [row for row in T if row[0].startswith("ii ")]
    P("  1. 'With a database under another directory whose codebook differs from data/<review_id>/'s, the cloud prompt carries that database's codebook and hashes to "
      f"the manifest's prompt hash': {'HOLDS' if s1 and all(row[2].startswith('beside') and row[4] == 'equal' for row in s1) else 'FAILS'} — " + "; ".join(f"[{row[1]}] prompt from {row[2]}, hash {row[4]}" for row in s1)
      + " — decided by engine/cloud/base.py:422 'return build_extraction_prompt(parsed_text, self.spec)' (no path)")
    s2 = [row for row in T if row[0].startswith("v(")]
    P("  2. '`--db` for a different review is refused (N36)': " + ("HOLDS" if all(row[5].startswith("refused") and "NO" not in row[5] for row in s2) else "FAILS") + " — "
      + "; ".join(f"[{row[1]}] {row[0]}: {row[5]}" for row in s2))
    # ── PART 6 ──
    P("\n=== PART 6 — Q4: the existing tests that name the cloud classes, run under an observer (TESTS RUN; nothing under tests/ is edited)")
    part6(P)
    # ── the record ──
    data_after = (TRACKED_SHA(), sorted(p.name for p in REAL_DATA_ROOT.iterdir()), REAL_DATA_ROOT.stat().st_mtime_ns)
    P("\n=== the record")
    P(f"fake SDK client constructions: {REC['constructors']}; provider calls made to the fake: {len(REC['calls'])}; httpx sends {REC['httpx_send']}; socket connects {REC['socket_connect']}")
    P(f"the real SDK classes were never constructed by the probe: for its whole length openai.OpenAI and anthropic.Anthropic in the transport modules were the fakes (oe.openai.OpenAI is the real class: {oe.openai.OpenAI is REAL['openai']}; ae.anthropic.Anthropic: {ae.anthropic.Anthropic is REAL['anthropic']})")
    P(f"provider key names asked of the environment by the transports: {len(REC['key_asks'])} ask(s), every one answered by the probe's proxy; the process's real environment held neither name: {[k in REAL_OS.environ for k in KEYS]}")
    P(f"sqlite3.connect was wrapped for the whole probe: {len(REC['connects'])} recorded open(s), every path under the scratch root: {all(Path(p).resolve().is_relative_to(TMP) for _, p in REC['connects'] if p != ':memory:')}; "
      f"paths refused as outside it: {len(REC['refused_paths'])} (the negative control's one)")
    P(f"data/ after: the tracked codebook's sha256 {data_after[0]} (unchanged: {data_after[0] == data_before[0]}); top-level entries unchanged: {data_after[1] == data_before[1]}; data/'s mtime_ns unchanged: {data_after[2] == data_before[2]}; "
      f"data/{OWN_ID} exists: {(REAL_DATA_ROOT / OWN_ID).exists()}; data/{OTHER_ID} exists: {(REAL_DATA_ROOT / OTHER_ID).exists()}")
    print("\n".join(out))


PLUGIN = r'''
"""observer plugin written by fake_probe_u36a.py (PART 6): records, per test, every build_prompt the cloud classes enter, with where the
database lies and the codebook beside it. It changes no behaviour: the wrapper records and calls the original."""
import functools, hashlib, json, os
from pathlib import Path
import pytest
from engine.cloud import base as cb
REC = {}; CUR = [None]; OUT = os.environ["U36A_OBSERVER_OUT"]; TRACKED = os.environ["U36A_TRACKED"]
TSHA = hashlib.sha256(Path(TRACKED).read_bytes()).hexdigest()
def note(**k):
    if CUR[0] is not None: REC.setdefault(CUR[0], {"events": [], "outcome": {}})["events"].append(k)
_bp = cb.CloudExtractorBase.build_prompt
@functools.wraps(_bp)
def bp(self, *a, **k):
    try:
        from engine.core.review_paths import data_root_for
        d = Path(getattr(self, "_review_dir", Path(getattr(self, "db_path", ".")).parent)).resolve()
        rid = getattr(getattr(self, "spec", None), "review_id", None)
        root = data_root_for(rid).resolve() if rid else None
        beside = d / "extraction_codebook.yaml"
        eq = beside.exists() and hashlib.sha256(beside.read_bytes()).hexdigest() == TSHA
        note(kind="build_prompt", provider=getattr(self, "PROVIDER", None), in_data_root=(root is not None and d == root), beside_exists=beside.exists(), beside_equal_tracked=eq)
    except Exception as e:
        note(kind="build_prompt", error=type(e).__name__)
    return _bp(self, *a, **k)
cb.CloudExtractorBase.build_prompt = bp
@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_protocol(item, nextitem):
    CUR[0] = item.nodeid; REC.setdefault(item.nodeid, {"events": [], "outcome": {}})
    yield
    CUR[0] = None
def pytest_runtest_logreport(report):
    REC.setdefault(report.nodeid, {"events": [], "outcome": {}})["outcome"][report.when] = report.outcome
def pytest_sessionfinish(session, exitstatus):
    json.dump({"tests": REC, "key_names_in_env": [k in os.environ for k in ("OPENAI_API_KEY", "ANTHROPIC_API_KEY")]}, open(OUT, "w"))
'''


def part6(P):
    names = ("OpenAIExtractor", "AnthropicExtractor", "CloudExtractorBase", "run_cloud_extraction", "engine.cloud")
    files = sorted(str(p) for p in Path("tests").rglob("test_*.py") if any(n in p.read_text(encoding="utf-8") for n in names))
    plug = TMP / "p6_plugin"; plug.mkdir(); (plug / "u36a_observer.py").write_text(PLUGIN); outp = TMP / "p6_observed.json"
    env = {k: v for k, v in os.environ.items() if k not in KEYS}
    env.update(PYTHONPATH=str(plug), PYTHONDONTWRITEBYTECODE="1", U36A_OBSERVER_OUT=str(outp), U36A_TRACKED=str(CODEBOOK.resolve()))
    cmd = [sys.executable, "-B", "-m", "pytest", *files, "-q", "-p", "u36a_observer", "-p", "no:cacheprovider", "--basetemp", str(TMP / "p6_basetemp"),
           "-m", "not network and not ollama and not integration"]
    r = subprocess.run(cmd, capture_output=True, text=True, env=env)
    P(f"  test files that hold one of {names} (text): {len(files)}")
    for f in files: P(f"    {f}")
    P(f"  child pytest: -m 'not network and not ollama and not integration' -p u36a_observer -p no:cacheprovider --basetemp <scratch>/p6_basetemp; exit {r.returncode}; last line: {r.stdout.strip().splitlines()[-1] if r.stdout.strip() else ''}")
    whole = json.load(open(outp)); rec = whole["tests"]
    P(f"  in the child: the two provider key names in its environment {whole['key_names_in_env']}")
    fn = lambda nid: nid.split("[")[0]
    ran = {n: v for n, v in rec.items() if v["outcome"].get("call") or v["outcome"].get("setup")}
    P(f"  test ids observed: {len(ran)}; distinct test functions: {len({fn(n) for n in ran})}")
    def line(label, pred):
        ids = sorted(n for n, v in ran.items() if any(e.get("kind") == "build_prompt" and pred(e) for e in v["events"]))
        P(f"  {label}: {len(ids)} test id(s), {len({fn(i) for i in ids})} test function(s)")
        byf = {}
        for i in ids: byf.setdefault(i.split("::")[0], set()).add(fn(i).split("::")[-1])
        for f in sorted(byf): P(f"      {f}: {sorted(byf[f])}")
        return ids
    line("tests that reach build_prompt", lambda e: True)
    line("  … on a database whose directory IS the data root of its spec's review id", lambda e: e.get("in_data_root") is True)
    line("  … on a database whose directory is NOT the data root of its spec's review id", lambda e: e.get("in_data_root") is False)
    line("      of those, the codebook beside the database byte-equal to the tracked one", lambda e: e.get("in_data_root") is False and e.get("beside_equal_tracked") is True)
    line("      of those, the codebook beside the database present and NOT byte-equal to the tracked one", lambda e: e.get("in_data_root") is False and e.get("beside_exists") and not e.get("beside_equal_tracked"))
    line("      of those, no codebook beside the database", lambda e: e.get("in_data_root") is False and not e.get("beside_exists"))
    line("  (the observer could not read the instance)", lambda e: "error" in e)


with patch.object(httpx.Client, "send", refuse("httpx_send")), patch.object(socket.socket, "connect", refuse("socket_connect")), \
        patch.object(sqlite3, "connect", connect), patch.object(oe, "os", OsProxy()), patch.object(ae, "os", OsProxy()), \
        patch.object(oe.openai, "OpenAI", fake_client("openai")), patch.object(ae.anthropic, "Anthropic", fake_client("anthropic")), \
        patch.object(oe.time, "sleep", lambda s: None), patch.object(ae.time, "sleep", lambda s: None), \
        patch.object(bg, "DATA_ROOT", TMP / "background_data_root"):
    main()

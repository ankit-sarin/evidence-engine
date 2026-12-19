#!/usr/bin/env python3
"""SL1's script (R869(c)), built to 12ap_OPENSCRIPT_A/12ap_OPENSCRIPT_A.md §2e as R870(b) rules it. Not adopted: until a ruling adopts it, an open and a
closeout are made by their forms and session_open_check.py stays in force (R870(c)).

usage, from anywhere:
  sl1_check.py --repo <checkout> --close-dir <last close directory> --values <values.json> --record <full record path under ~/scratch> [--only a,b,...]
               [--nightly-ref <directory> ...]

--nightly-ref names a further reference directory, repeatable: one holding an expected_nightly_*.md, a collected_ids_*.txt and a
diff_engine_since_*.txt whose first line names the HEAD its values were read at. Each nightly after --close-dir's last read is read against the first
of --close-dir and the directories so named, in that order, whose engine tree is the tree of the HEAD the nightly ran on; a nightly whose tree is none
of theirs is one difference and nothing more (R877(c), 12aq-SL1FIX C1-C4).

It runs the mechanical checks of an open and a closeout (12ap-OPENSCRIPT-A §2a, every SCRIPT step, and the kept mechanical checks of R870(b) G: the
fingerprint, the repository state of both repositories, leftover processes and units, the nightly and the health job, the database checks of record). The
gate is not run (G). Every expected value is read from a committed file of --close-dir or of the repository (R742(b)), except the five values the brief
supplies in --values (R870(b) I; sl1_values_template.json): the HEAD and parent expected, the ruling file and its hash, the block's metadata, the band of
record and the exceptions. Host locations it reads (the logs, claude-config, the retained copies, the probe scratch, Ollama's host) have defaults below,
each overridable by the values file's optional "paths" object, so the controls can point a check at a fixture.

Output (stdout): one line per difference, "DIFF <check> | expected <value> | source <file> | found <value>"; a difference in a check the values file
excuses is printed "EXCUSED" with its reason and not counted; a reading is printed "READING <check> | was <value> (<source>) | now <value>" only when it
differs from the close directory's; then one summary line. The full record (every check, every match, every reading) goes to --record and nowhere else
(R870(b) H). Exit: 0 nothing differs; 1 differences; 2 an input missing or refused before any check; 3 a crash, the traceback in the record and the
summary line saying so.

Never (R870(b) E, F; §2e): no git write of any kind (every git command is a read, run with GIT_OPTIONAL_LOCKS=0; the brief fetches first); no connection
to the live database but the fingerprint instrument and the database checks of record, both mode=ro; no model load and no Ollama request but GET
/api/version, /api/tags and /api/ps; no write outside the --record path and ~/scratch; no delete; no file of another lane opened (the health job's
script and the lane-model list are the dgx-infra lane's and are not read); a held file hashed where it lies and its content never read into output; no
lock taken; no sudo; no systemctl but show. sl1_check_controls.py scans this file for each of these.
"""
import argparse, datetime as dt, hashlib, importlib.util, json, os, re, shutil, subprocess, sys, traceback, urllib.request
from pathlib import Path

HOME = Path.home()
DEFAULT_PATHS = {
    "claude_config": str(HOME / "claude-config"),
    "nightly_logs": "logs",                       # under --repo
    "health_logs": str(HOME / "logs"),
    "scratch": str(HOME / "scratch"),
    "retention_root": str(HOME / "scratch" / "retained"),
    "probe_requests_dir": str(HOME / "scratch" / "12v-u37r" / "requests"),
    "probe_responses": [[str(HOME / "scratch" / "12v-u37r" / "out" / "responses"), "docs/session-reports/session-12/12v_U37R/responses"],
                        [str(HOME / "scratch" / "12v-u37r2" / "out" / "responses"), "docs/session-reports/session-12/12v_U37R2/responses"]],
    "probe_index": "docs/session-reports/session-12/12v_U37R/requests_index.json",
    "lock": str(HOME / ".ollama_experiment.lock"),
    "ollama_host": "http://127.0.0.1:11434",
    "transient": f"/run/user/{os.getuid()}/systemd/transient",
}
ENGINE_PATHS = ["engine", "tests", "scripts", "analysis", "review_specs"]
LANE = "evidence-engine"
CHECKS = ["values", "repo_state", "claude_config", "plan", "rules_files", "regeneration", "diffs", "codebook_spec", "fingerprint", "dbchecks",
          "pins", "retention", "probe_scratch", "stage", "held_files", "clones", "leftovers", "nightly", "health", "ollama", "host", "temp_root",
          "scratch_listing", "crontab", "snapshot_timer"]


class Refused(Exception):
    """an input missing or unreadable before any check: exit 2"""


class Run:
    def __init__(s, a):
        s.a = a; s.repo = Path(a.repo).resolve(); s.close = Path(a.close_dir).resolve(); s.rec = open(a.record, "w", encoding="utf-8")
        s.diffs = s.excused = s.readings = s.runs = 0; s.V = {}; s.P = dict(DEFAULT_PATHS)

    def log(s, line): s.rec.write(line + "\n"); s.rec.flush()

    def out(s, line): print(line); s.log(line)

    def diff(s, check, expected, source, found):
        ex = [e for e in s.V.get("exceptions", []) if e.get("check") == check]
        line = f"{check} | expected {expected} | source {source} | found {found}"
        if ex: s.excused += 1; s.out(f"EXCUSED {line} | reason {ex[0].get('reason', '')}")
        else: s.diffs += 1; s.out(f"DIFF {line}")

    def match(s, check, what, value): s.log(f"MATCH {check} | {what} | {value}")

    def eq(s, check, what, expected, source, found):
        (s.match(check, what, found) if expected == found else s.diff(check, f"{what} {expected!r}", source, repr(found)))

    def reading(s, check, was, source, now):
        if was == now: s.log(f"READING {check} | unchanged | {now}")
        else: s.readings += 1; s.out(f"READING {check} | was {was} ({source}) | now {now}")

    def note(s, check, text): s.log(f"RECORD {check} | {text}")

    # ---- read-only helpers
    def sh(s, *a, cwd=None, check=False):
        r = subprocess.run(list(a), capture_output=True, text=True, cwd=cwd, env={**os.environ, "GIT_OPTIONAL_LOCKS": "0", "LC_ALL": "C"})
        if check and r.returncode: raise RuntimeError(f"{a[:3]} rc {r.returncode}: {r.stderr[:300]}")
        return r

    def git(s, *a, repo=None): return s.sh("git", "-C", str(repo or s.repo), *a)

    def cf(s, name):
        p = s.close / name
        if not p.is_file(): raise Refused(f"the close directory has no {name}")
        return p.read_text(encoding="utf-8", errors="replace")

    def rp(s, p): return Path(p) if os.path.isabs(os.path.expanduser(p)) else s.repo / p

    def H(s, p):
        h = hashlib.sha256()
        with open(os.path.expanduser(str(p)), "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""): h.update(b)
        return h.hexdigest()

    def bytes_lines(s, p):
        n = l = 0
        with open(os.path.expanduser(str(p)), "rb") as f:
            for b in iter(lambda: f.read(1 << 20), b""): n += len(b); l += b.count(b"\n")
        return n, l


# ---------------------------------------------------------------- the checks
def c_values(r):
    v = r.V; rp = v["ruling"]["path"]; p = r.rp(rp)
    if p.is_file(): r.eq("values", f"sha256 of {rp}", v["ruling"]["sha256"], "values file (ruling)", r.H(p))
    else: r.note("values", f"ruling file {rp} not yet written (an open's item 0 writes it)")
    m = re.search(r"rounded inward: (\d+)–(\d+) s", r.cf("band_computation.txt"))
    r.eq("values", "the band of record equal to the closeout's computation", [v["band"]["low"], v["band"]["high"]],
         "values file (band of record)", [int(m.group(1)), int(m.group(2))] if m else f"no band line in {r.close.name}/band_computation.txt")
    b = v["block"]; plan = r.repo / "docs/plan/ENGINE_REFACTOR_PLAN.md"
    if f"\n**Block {b['number']}.**" in plan.read_text(encoding="utf-8") and p.is_file():
        meta = Path(r.a.record).with_suffix(f".block{b['number']}.json"); meta.write_text(json.dumps(b["metadata"], indent=1), encoding="utf-8")
        x = r.sh(sys.executable, "-I", "docs/session-reports/tools/transcribe_ruling.py", str(p), str(b["number"]), str(meta), "--check-plan", str(plan), cwd=r.repo)
        r.eq("values", f"Block {b['number']} by transcribe_ruling.py --check-plan", True, "values file (block metadata)", x.returncode == 0 and "byte-identical True" in x.stdout)
    else: r.note("values", f"Block {b['number']} not in the plan yet; its metadata is carried for item 0")


def engine_base(r, d=None):
    d = d or r.close
    m = re.search(r"HEAD ([0-9a-f]{40})", (d / next(f.name for f in sorted(d.glob("diff_engine_since_*.txt")))).read_text(encoding="utf-8", errors="replace"))
    if not m: raise Refused("no 'HEAD <sha>' in " + ("the close directory's" if d == r.close else f"{d.name}'s") + " diff_engine_since_*.txt")
    return m.group(1)


def c_repo_state(r):
    head = r.git("rev-parse", "HEAD").stdout.strip(); parent = r.git("rev-parse", "HEAD^").stdout.strip()
    r.eq("repo_state", "HEAD", r.V["expected_head"], "values file", head); r.eq("repo_state", "parent", r.V["expected_parent"], "values file", parent)
    for h in (r.V["expected_head"], r.V["expected_parent"]):
        r.eq("repo_state", f"cat-file -e {h[:12]}", 0, "R783(d)", r.git("cat-file", "-e", f"{h}^{{commit}}").returncode)
    r.eq("repo_state", "status --porcelain", [], "a clean tree", r.git("status", "--porcelain").stdout.splitlines())
    ab = r.git("rev-list", "--left-right", "--count", "HEAD...origin/main").stdout.split()
    r.eq("repo_state", "ahead/behind origin/main (as fetched by the brief)", ["0", "0"], "R370", ab)
    r.eq("repo_state", "worktrees", 1, "one worktree", len(r.git("worktree", "list").stdout.splitlines()))
    base = engine_base(r); d = r.git("diff", "--stat", base, "HEAD", "--", *ENGINE_PATHS).stdout
    r.eq("repo_state", f"engine tree diff from the close's HEAD {base[:7]}", "", f"{r.close.name}/diff_engine_since_*.txt header", d.strip())


def ledger_rows(text): return [l for l in text.splitlines() if l.startswith("| 20")]


def changed_lines(text):
    """a diff's removed and added lines, each with its sign, read by checklib.py's diff reader beside this file (R878(b)); a refusal of the reader
    raises, and the run ends as a crash (exit 3), never as a pass"""
    spec = importlib.util.spec_from_file_location("checklib", Path(__file__).resolve().parent / "checklib.py")
    lib = importlib.util.module_from_spec(spec); spec.loader.exec_module(lib)
    return [s + l for f in lib.read_diff(text) for s, L in (("-", f.removed), ("+", f.added)) for l in L]


def c_claude_config(r):
    C = Path(r.P["claude_config"]).expanduser(); g = lambda *a: r.git(*a, repo=C)
    ab = g("rev-list", "--left-right", "--count", "HEAD...origin/main").stdout.split()
    r.eq("claude_config", "ahead/behind origin/main (as fetched by the brief)", ["0", "0"], "R654(d)", ab)
    st = g("status", "--porcelain").stdout.splitlines()
    other = [l for l in st if l[3:] != "PROJECT_LEDGER.md"]
    r.eq("claude_config", "status but the ledger", [], "R654(d) (R862(a)'s reading of clean)", other)
    if any(l[3:] == "PROJECT_LEDGER.md" for l in st):
        dl = changed_lines(g("diff", "--", "PROJECT_LEDGER.md").stdout)
        bad = [l for l in dl if not (l.startswith("+| 20"))]
        r.eq("claude_config", "uncommitted ledger change is added rows only", [], "R654(d)", bad)
        r.note("claude_config", f"pending rows by lane: {sorted({l.split(' | ')[1] for l in dl if ' | ' in l})}")
    # the close's ledger commit: the row for the commit that first added the close directory
    if str(r.close).startswith(str(r.repo) + "/"): rel = str(r.close.relative_to(r.repo))
    else:
        c_ = sorted(str(x.relative_to(r.repo)) for x in (r.repo / "docs/session-reports").glob(f"*/{r.close.name}") if x.is_dir())
        rel = c_[0] if len(c_) == 1 else None; r.note("claude_config", f"close directory outside the repository: its name found as {rel}")
    first = r.git("log", "--diff-filter=A", "--format=%h", "--", rel).stdout.split()[-1] if rel else None
    if not first: raise Refused("cannot name the commit that added the close directory")
    lc = g("log", "--format=%H", "-S", f"| {first} |", "--", "PROJECT_LEDGER.md").stdout.split()
    if not lc: r.diff("claude_config", f"a ledger commit carrying the row of {first}", "PROJECT_LEDGER.md history", "none"); return
    base = lc[-1]; r.note("claude_config", f"the close {first}'s ledger commit {base}")
    old = ledger_rows(g("show", f"{base}:PROJECT_LEDGER.md").stdout); new = ledger_rows(g("show", "HEAD:PROJECT_LEDGER.md").stdout)
    gone = [l for l in old if f"| {LANE} |" in l and l not in new]
    r.eq("claude_config", f"this lane's ledger rows at {base[:7]} all present at HEAD", [], "R654(d)", gone)
    # this lane's lane lines (R834(b)): the close directory's lane-line file, its "+" and "−" lines, by content (R871(b)(i))
    ll = sorted(r.close.glob("lane_line_*.txt"))
    if len(ll) != 1: raise Refused(f"the close directory holds {len(ll)} lane_line_*.txt files, not one")
    LL = ll[0].read_text(encoding="utf-8").split("\n"); plus = [l[1:] for l in LL if l.startswith("+")]; lane = {l[1:] for l in LL if l[:1] in "+-" and len(l) > 1}
    for c in g("rev-list", "--reverse", f"{base}..HEAD").stdout.split():
        files = g("show", "--name-only", "--format=", c).stdout.split()
        lanes = sorted({l.split(" | ")[1] for l in g("show", "--format=", c, "--", "PROJECT_LEDGER.md").stdout.splitlines() if l.startswith("+| 20")})
        if files == ["PROJECT_LEDGER.md"]: kind = "ledger rows"
        elif "primer.md" in files:
            ch = [l[1:] for l in changed_lines(g("show", "--format=", c, "--", "primer.md").stdout)]
            kind = "this lane's lane-line commit" if any(l in lane for l in ch) else "another lane's primer change"
        else: kind = "another change"
        r.note("claude_config", f"{c[:7]} {kind}: files {files}; row lanes {lanes}; {g('log', '-1', '--format=%s', c).stdout.strip()[:100]}")
        if kind == "another change": r.reading("claude_config", "-", "R663(b): another lane's committed change", f"{c[:7]} {files}")
        if kind == "another lane's primer change": r.reading("claude_config", "-", "R663(b): another lane's primer change, this lane's lane lines untouched", f"{c[:7]} {files}")
    # the lane lines (R834(b)): the close directory's lane-line file's "+" lines, one run in primer.md, once
    pr = (C / "primer.md").read_text(encoding="utf-8").split("\n")
    runs = [i for i in range(len(pr) - len(plus) + 1) if pr[i:i + len(plus)] == plus]
    r.eq("claude_config", f"the five lane lines of {ll[0].name} as one run in primer.md, once", 1, "R834(b)", len(runs))
    if runs: r.note("claude_config", f"lane lines at primer.md:{runs[0] + 1}")


def c_plan(r):
    p = "docs/plan/ENGINE_REFACTOR_PLAN.md"; b = (r.repo / p).read_bytes()
    r.eq("plan", "working file equal to HEAD's blob", r.git("rev-parse", f"HEAD:{p}").stdout.strip(), "git HEAD", r.git("hash-object", p).stdout.strip())
    t = b.decode("utf-8"); tags = re.findall(r"^\*\*Block (\d+)\.\*\*.*?ruling (R\d+)", t, re.M)
    last = t.rstrip("\n").split("\n")[-1]
    r.eq("plan", "last line", f"The decision log in this file ends at {tags[-1][1]}.", f"Block {tags[-1][0]}'s header", last)
    r.note("plan", f"sha256 {hashlib.sha256(b).hexdigest()}, {len(b)} B, {b.count(b'\n')} lines; last block {tags[-1][0]} ({tags[-1][1]}); 'ends at' lines "
                   f"{sum(1 for l in t.split(chr(10)) if l.startswith('The decision log in this file ends at R'))}; '*Dated ' lines {sum(1 for l in t.split(chr(10)) if l.startswith('*Dated '))}")


def c_rules_files(r):
    f = (r.repo / "docs/plan/STANDING_RULES.md").read_text(encoding="utf-8")
    g = lambda k: re.search(rf"^- {k}: `([^`]+)`, sha256 `([0-9a-f]{{64}})`", f, re.M)
    for k in ("Generator", "Id list"):
        m = g(k); r.eq("rules_files", f"{k} sha256 in STANDING_RULES.md's header", m.group(2) if m else None, "STANDING_RULES.md header", r.H(r.repo / m.group(1)) if m else None)
    for x in ("docs/plan/STANDING_RULES.md", "docs/plan/standing_rules_ids.txt", "docs/plan/standing_rules_glosses.json"):
        r.eq("rules_files", f"{x} equal to HEAD's blob", r.git("rev-parse", f"HEAD:{x}").stdout.strip(), "git HEAD", r.git("hash-object", x).stdout.strip())
    for t in sorted((r.repo / "docs/session-reports/tools").glob("*")):
        if t.is_file(): r.note("rules_files", f"tool {t.name} sha256 {r.H(t)}")


def c_regeneration(r):
    out = Path(r.a.record).with_suffix(".STANDING_RULES.regen.md")
    x = r.sh(sys.executable, "-I", "docs/session-reports/tools/extract_rules.py", "--plan", "docs/plan/ENGINE_REFACTOR_PLAN.md", "--ids", "docs/plan/standing_rules_ids.txt",
             "--glosses", "docs/session-reports/session-12/12aa_SETUP/rules_glosses.json", "--glosses", "docs/plan/standing_rules_glosses.json",
             "--adopted", "R754", "--out", str(out), cwd=r.repo)
    if x.returncode: r.diff("regeneration", "exit 0", "extract_rules.py, the command of record", f"rc {x.returncode}: {x.stderr.strip()[:200]}"); return
    r.note("regeneration", x.stdout.strip())
    O = (r.repo / "docs/plan/STANDING_RULES.md").read_text(encoding="utf-8").split("\n"); N = out.read_text(encoding="utf-8").split("\n")
    ids = lambda l: [] if l == "Named by: none." else l[len("Named by: "):].rstrip(".").split(", ")
    if len(O) != len(N): r.diff("regeneration", f"{len(O)} lines", "STANDING_RULES.md", f"{len(N)} lines"); return
    other = []
    for o, n in zip(O, N):
        if o == n: continue
        if o.startswith("- Plan blob:") and n.startswith("- Plan blob:"): r.note("regeneration", "Plan blob line differs (the plan has moved since the regeneration)"); continue
        sel = lambda l: re.sub(r"of \d+ clauses in the log", "of N clauses in the log", l)
        if o.startswith("- Selection:") and sel(o) == sel(n): r.reading("regeneration", o, "STANDING_RULES.md (the log's clause count moves with each block)", n); continue
        if o.startswith("Named by: ") and n.startswith("Named by: ") and ids(n)[:len(ids(o))] == ids(o) and len(ids(n)) > len(ids(o)):
            r.reading("regeneration", o, "STANDING_RULES.md (R766(b): a 'Named by' line that only appends)", n); continue
        other.append((o, n))
    r.eq("regeneration", "differing lines beyond the Plan blob line and 'Named by' appends", [], "R766(b)", other[:3])


def c_diffs(r):
    for f in sorted(r.close.glob("diff_*since_*.txt")):
        L = f.read_text(encoding="utf-8").split("\n"); m = re.match(r"# git diff --stat (\S+) HEAD -- (.+?), at ", L[0])
        if not m: raise Refused(f"{f.name}'s first line is not the read's header")
        now = r.git("diff", "--stat", m.group(1), "HEAD", "--", *m.group(2).split()).stdout.rstrip("\n").split("\n")
        norm = lambda X: [re.sub(r"\s*\|\s*(\d+|Bin[^|]*)\s*[+-]*$", r" | \1", l.strip()) for l in X if l.strip()]
        r.eq("diffs", f"git diff --stat {m.group(1)} HEAD (paths, counts, summary; graph bars aside)", norm(L[1:]), f"{r.close.name}/{f.name}", norm(now))


def c_codebook_spec(r):
    for l in r.cf("codebook_spec_sha256.txt").splitlines():
        if l.strip(): h, p = l.split(); r.eq("codebook_spec", f"sha256 {p}", h, f"{r.close.name}/codebook_spec_sha256.txt", r.H(r.repo / p))


def c_fingerprint(r):
    m = re.search(r"compared against (\S+)", r.cf("fingerprint_close.txt"))
    if not m: raise Refused("fingerprint_close.txt names no record")
    x = r.sh(str(r.repo / ".venv/bin/python"), "-m", "engine.tools.db_fingerprint", "data/surgical_autonomy/review.db", "--compare", str(r.rp(m.group(1))), cwd=r.repo)
    r.log("RECORD fingerprint | " + x.stdout.strip().split("\n")[-1])
    r.eq("fingerprint", f"--compare {m.group(1)}", "IDENTICAL", f"{r.close.name}/fingerprint_close.txt", "IDENTICAL" if x.returncode == 0 and "IDENTICAL" in x.stdout else f"rc {x.returncode}")


def c_dbchecks(r):
    x = r.sh(str(r.repo / ".venv/bin/python"), "docs/session-reports/session-12/12f_repro/dbchecks.py", cwd=r.repo)
    ref = r.cf("dbchecks_close.txt")
    r.eq("dbchecks", "12f_repro/dbchecks.py output byte-equal (R711(c))", True, f"{r.close.name}/dbchecks_close.txt", x.returncode == 0 and x.stdout == ref)
    if x.stdout != ref: r.log("RECORD dbchecks | first differing line: " + next((f"{a!r} vs {b!r}" for a, b in zip(ref.split("\n"), x.stdout.split("\n")) if a != b), "lengths differ"))


def c_pins(r):
    cb = [l.split()[1] for l in r.cf("codebook_spec_sha256.txt").splitlines() if l.strip()]
    spec = next(p for p in cb if p.startswith("review_specs/")); code = next(p for p in cb if "codebook" in p)
    x = r.sh(str(r.repo / ".venv/bin/python"), "docs/session-reports/session-12/12l_U04/pin_tuples.py", spec, code, cwd=r.repo)
    r.eq("pins", "12l_U04/pin_tuples.py output byte-equal", True, f"{r.close.name}/pin_tuples_close.json", x.returncode == 0 and x.stdout == r.cf("pin_tuples_close.json"))


def retention_lines(r):
    L = [l for l in r.cf("retention_close.txt").splitlines() if not l.startswith("#") and " MATCH" in l]
    if any(len(l.split()) != 3 for l in L): raise Refused("a retention line is not three tokens")
    return L


def c_retention(r):
    L = retention_lines(r); root = Path(r.P["retention_root"]).expanduser(); bad = []
    for l in L:
        h, p, _ = l.split(); q = Path(p) if p.startswith("/") else (r.repo / p if p.startswith("data/") else root / p)
        if not (q.is_file() and r.H(q) == h): bad.append(p)
    m = re.search(r"# total: (\d+) MATCH", r.cf("retention_close.txt"))
    r.eq("retention", "MATCH / MISMATCH by file sha256, none opened", [int(m.group(1)) if m else None, 0], f"{r.close.name}/retention_close.txt", [len(L) - len(bad), len(bad)])
    for p in bad: r.log(f"RECORD retention | differs: {p}")


def c_probe_scratch(r):
    t = r.cf("retention_close.txt"); mq = re.search(r"requests: (\d+) of (\d+) equal", t); ms = re.search(r"responses: (\d+) files", t)
    idx = json.loads(r.rp(r.P["probe_index"]).read_text(encoding="utf-8")); R = Path(r.P["probe_requests_dir"]).expanduser()
    eq = sum(1 for k, x in idx.items() if (R / f"{k}.json").is_file() and r.H(R / f"{k}.json") == x["full_request_file_sha256"])
    r.eq("probe_scratch", "requests equal / indexed", [int(mq.group(1)), int(mq.group(2))] if mq else None, f"{r.close.name}/retention_close.txt", [eq, len(idx)])
    n = ne = ce = 0
    for sc, cm in r.P["probe_responses"]:
        d = Path(sc).expanduser()
        for f in sorted(os.listdir(d)):
            h = r.H(d / f); n += 1; ne += f.startswith(h); c = r.rp(cm) / f; ce += c.is_file() and r.H(c) == h
    k = int(ms.group(1)) if ms else None
    r.eq("probe_scratch", "responses files / name-equal / committed-equal", [k] * 3, f"{r.close.name}/retention_close.txt", [n, ne, ce])


def c_stage(r):
    m = re.search(r"^# (~/\S+/stage/): (.+)$", r.cf("retention_close.txt"), re.M)
    if not m: raise Refused("retention_close.txt names no stage directory")
    d = Path(os.path.expanduser(m.group(1)))
    r.eq("stage", f"{m.group(1)} entries", sorted(x.strip() for x in m.group(2).split(",")), f"{r.close.name}/retention_close.txt", sorted(os.listdir(d)) if d.is_dir() else None)


def c_held_files(r):
    rows = [l.split(" | ") for l in r.cf("held_files_close.txt").splitlines() if not l.startswith("#") and l.count(" | ") == 4]
    for ruling, p, h, b, n in rows:
        q = Path(os.path.expanduser(p))
        found = [r.H(q), *r.bytes_lines(q)] if q.is_file() else None   # hashed where it lies; nothing of its content is read into output
        r.eq("held_files", f"{p} sha256 / bytes / lines", [h, int(b), int(n)], f"{r.close.name}/held_files_close.txt ({ruling})", found)


def c_clones(r):
    t = (r.repo / "docs/plan/ENGINE_REFACTOR_PLAN.md").read_text(encoding="utf-8")
    blocks = [m.start() for m in re.finditer(r"^Expected values at session-\S+ open", t, re.M)]
    b = t[blocks[-1]:]; s = re.search(r"^- \*\*Scratch:\*\*(.*)$", b, re.M)
    if not s: raise Refused("the last expected-values block has no Scratch bullet")
    cl = re.findall(r"`(\d+[a-z]+-[a-z0-9-]+/[a-z_]+)`", s.group(1))
    root = Path(r.P["scratch"]).expanduser()
    missing = [x for x in cl if not (root / x / ".git").exists()]   # from outside: no git command inside a clone
    r.eq("clones", f"the {len(cl)} clones the expected-values block names, present", [], "the plan's last expected-values block, its Scratch bullet", missing)


def lane_procs(r):
    """processes of this lane: argv naming the repository's path or run_gate.sh, or pytest with its cwd in the repository (the open check's
    R750(b) kinds; a cwd alone does not count: an editor or a terminal opened in the repository is not a leftover). This run's ancestors and its
    own descendants are left out."""
    ppid = lambda d: int(open(f"/proc/{d}/stat").read().rsplit(")", 1)[1].split()[1])
    anc, p = set(), os.getpid()
    while p > 1: anc.add(p); p = ppid(p)
    found = []
    for d in os.listdir("/proc"):
        if not d.isdigit() or int(d) in anc: continue
        try:
            if os.stat(f"/proc/{d}").st_uid != os.getuid(): continue
            argv = open(f"/proc/{d}/cmdline", "rb").read().replace(b"\0", b" ").decode(errors="replace").strip()
            cwd = os.readlink(f"/proc/{d}/cwd"); q = int(d); mine = False
            while q > 1:
                q = ppid(q)
                if q == os.getpid(): mine = True; break
        except (OSError, ValueError): continue
        if mine: continue
        inrepo = cwd == str(r.repo) or cwd.startswith(str(r.repo) + "/")
        if str(r.repo) in argv or "run_gate.sh" in argv or ("pytest" in argv and inrepo): found.append(f"{d} {argv[:160]}")
    return found


def c_leftovers(r):
    f = lane_procs(r)
    r.eq("leftovers", "processes of this lane (argv naming the repository or run_gate.sh, or pytest run in it), outside this run", [], "R753(d)(iii)", f)
    tr = Path(r.P["transient"])
    units = sorted(f.name for f in tr.glob("gate-*")) if tr.is_dir() else []
    for u in units: r.note("leftovers", "unit " + " ".join(r.sh("systemctl", "--user", "show", u, "--property=ActiveState", "--property=LoadState").stdout.split()))
    r.eq("leftovers", "gate-* transient user units", [], "the gate's transient unit gone after its run", units)
    r.note("leftovers", f"run-* transient user units (any lane's, counted): {len(list(tr.glob('run-*'))) if tr.is_dir() else 0}")
    t = r.sh("tmux", "ls"); r.note("leftovers", f"tmux: {t.stdout.strip() or t.stderr.strip()}")


def day_files(r, prefix):
    ds = sorted(re.findall(rf"{prefix}_(\d{{8}})\.txt", " ".join(p.name for p in r.close.iterdir())))
    return ds[-1] if ds else None


REF_KINDS = ("expected_nightly_*.md", "collected_ids_*.txt", "diff_engine_since_*.txt")


def ref_dirs(r):
    """the reference directories (12aq-SL1FIX T2, C1): --close-dir, then each --nightly-ref in the order given"""
    return [r.close] + [Path(x).resolve() for x in (r.a.nightly_ref or [])]


def c_nightly(r):
    last = day_files(r, "nightly")
    if not last: raise Refused("the close directory has no nightly_<date>.txt read")
    logs = r.rp(r.P["nightly_logs"]); new = sorted(m.group(1) for f in logs.glob("nightly_test_*.log") if (m := re.match(r"nightly_test_(\d{8})\.log$", f.name)) and m.group(1) > last)
    r.note("nightly", f"last read {last}; logs after it: {new}")
    refs = []
    for d in ref_dirs(r):
        exp = sorted(d.glob("expected_nightly_*.md"))
        who = "the close directory" if d == r.close else d.name
        if not exp: raise Refused(f"{who} has no expected_nightly_*.md")
        ids_ref = sorted(d.glob("collected_ids_*.txt"))
        if not ids_ref: raise Refused(f"{who} has no collected_ids_*.txt")
        md = exp[-1].read_text(encoding="utf-8"); cells = {m.group(1).strip(): m.group(2) for m in re.finditer(r"^\| ([^|]+?) \| (.+?) \| [^|]* \|$", md, flags=re.M)}
        refs.append({"dir": d, "cells": cells, "ids_name": ids_ref[-1].name, "ref": set(ids_ref[-1].read_text(encoding="utf-8").split("\n")) - {""},
                     "src": f"{d.name}/{exp[-1].name}", "base": engine_base(r, d)})
    tick = lambda c, k: re.search(r"`([^`]+)`", c[k]).group(1)
    refl = r.git("reflog", "--date=iso-strict", "--format=%H %gd").stdout.split("\n")
    moves = [(x.split()[0], x.split("{")[1].rstrip("}")) for x in refl if "{" in x]
    for d in new:
        log = (logs / f"nightly_test_{d}.log").read_text(encoding="utf-8", errors="replace"); D = f"{d[:4]}-{d[4:6]}-{d[6:]}"
        run = re.search(r"^Run: (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) UTC", log, re.M); ran = None
        if run:
            t0 = run.group(1)
            before = [h for h, t in moves if dt.datetime.fromisoformat(t).astimezone(dt.timezone.utc).replace(tzinfo=None) <= dt.datetime.fromisoformat(t0)]
            ran = before[0] if before else None
        hits = [x for x in refs if ran and r.git("diff", "--quiet", x["base"], ran, "--", *ENGINE_PATHS).returncode == 0]
        if not hits:   # C3: one difference for that nightly, and nothing more
            tried = ", ".join(f"{x['dir'].name} ({x['base'][:7]})" for x in refs)
            r.diff("nightly", f"{D} engine tree of the HEAD it ran on ({(ran or '?')[:7]}, reflog) equal to a reference directory's", f"R877(c); tried {tried}",
                   "none" if ran else "the HEAD it ran on not found (no Run line, or no reflog entry before it)")
            continue
        x = hits[0]; cells, ref, src = x["cells"], x["ref"], x["src"]
        r.note("nightly", f"{D} read against {x['dir'].name} (the engine tree of {ran[:7]}); other reference directories whose tree also matched: {[y['dir'].name for y in hits[1:]]}")
        r.eq("nightly", f"{D} collection line", True, src, tick(cells, "Collection line") in log)
        r.eq("nightly", f"{D} summary line", True, src, tick(cells, "Summary line") in log)
        r.eq("nightly", f"{D} exit-code line last", tick(cells, "Exit-code line"), src, log.rstrip().split("\n")[-1])
        du = logs / f"nightly_durations_{d}.txt"; r.eq("nightly", f"{D} durations file present", True, src, du.is_file() and du.stat().st_size > 0)
        ids = {m.group(1) for m in re.finditer(r"^(tests/\S.*?::.*?)(?: (?:PASSED|FAILED|XFAIL|XPASS|SKIPPED|ERROR)\b.*)?$", log, re.M)}
        r.eq("nightly", f"{D} ids against {x['ids_name']}: only-nightly / only-ref", [0, 0], "R655(b)", [len(ids - ref), len(ref - ids)])
        a, b = re.search(r"(\d\d:\d\d)–(\d\d:\d\d)", next(k for k in cells if k.startswith("Ollama journal"))).groups()
        j = r.sh("journalctl", "-u", "ollama", "--utc", "--since", f"{D} {a}:00", "--until", f"{D} {b}:00", "--no-pager", "-q").stdout
        r.eq("nightly", f"{D} model loads in the journal {a}–{b}", 0, src, len([l for l in j.splitlines() if re.search(r"llama_context|starting runner|POST", l)]))
        r.eq("nightly", f"{D} engine tree of the HEAD it ran on ({ran[:7]}, reflog) equal to {x['dir'].name}'s", True, "R749(b)", True)
    cells, src = refs[0]["cells"], refs[0]["src"]   # C4: the lock-file line stays --close-dir's
    lock_key = next(k for k in cells if "lock file" in k)
    want = re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", cells[lock_key]).group(0)
    r.eq("nightly", "the real lock file's mtime (stat only)", want, src, dt.datetime.fromtimestamp(os.stat(r.P["lock"]).st_mtime, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))


def c_health(r):
    last = day_files(r, "health_job")
    if not last: raise Refused("the close directory has no health_job_<date>.txt read")
    H = Path(r.P["health_logs"]).expanduser()
    new = sorted(m.group(1) for f in H.glob("ollama_health_*.log") if (m := re.match(r"ollama_health_(\d{8})\.log$", f.name)) and m.group(1) > last)
    r.note("health", f"last read {last}; logs after it: {new}")
    for d in new:
        t = (H / f"ollama_health_{d}.log").read_text(encoding="utf-8", errors="replace"); day = dt.date(int(d[:4]), int(d[4:6]), int(d[6:]))
        mode = "full" if day.weekday() == 6 else "light"; m = re.search(r"^Mode: (\w+)", t, re.M)
        r.eq("health", f"{day} mode (by UTC day, R870(b) C)", mode, "R812(a) / R813(b)", m.group(1) if m else None)
        r.eq("health", f"{day} FAIL / TIMEOUT / ALERT lines", 0, "the health log", len(re.findall(r"FAIL|TIMEOUT|ALERT", t)))
        miss = [l for l in t.splitlines() if re.search(r"\bMISSING\b", l)]
        for l in miss: r.reading("health", "-", "a lane model missing, printed whole", l.strip())
        D = day.isoformat(); j = r.sh("journalctl", "-u", "ollama", "--utc", "--since", f"{D} 06:59:00", "--until", f"{D} {'10:35' if mode == 'full' else '07:12'}:00", "--no-pager", "-q").stdout
        loads = len(re.findall(r"starting runner", j))
        if mode == "light": r.eq("health", f"{day} model loads in the light check's journal window", 0, "R813(b)", loads)
        else: r.note("health", f"{day} sweep: {loads} runner starts")


def host_state(r): return r.cf("host_state_close.txt")


def c_ollama(r):
    t = r.cf("ollama_reads.txt").split("\n"); i = lambda ep: json.loads(t[t.index(next(l for l in t if l.endswith(ep))) + 1])
    get = lambda ep: json.loads(urllib.request.urlopen(urllib.request.Request(f"{r.P['ollama_host']}/api/{ep}", method="GET"), timeout=10).read())
    r.eq("ollama", "version", i("/api/version")["version"], f"{r.close.name}/ollama_reads.txt", get("version")["version"])
    want = i("/api/tags"); tags = {m["name"]: m["digest"] for m in get("tags")["models"]}
    for n, dg in sorted(want.items()): r.eq("ollama", f"digest {n}", dg, f"{r.close.name}/ollama_reads.txt", tags.get(n))
    r.note("ollama", f"tags served: {len(tags)} (the reference names {len(want)} lane models; the set served is not compared, R871(b)(ii))")
    r.reading("ollama", [m["name"] for m in i("/api/ps")["models"]], "ollama_reads.txt", [m["name"] for m in get("ps")["models"]])
    hs = host_state(r); nr = re.search(r"^NRestarts=(\d+)", hs, re.M)
    r.eq("ollama", "NRestarts", nr.group(1) if nr else None, f"{r.close.name}/host_state_close.txt", r.sh("systemctl", "show", "ollama", "--property=NRestarts", "--value").stdout.strip())
    sv = r.sh("systemctl", "show", "ollama", "--property=ExecMainStartTimestamp", "--property=MainPID").stdout.split("\n")
    was = re.search(r"ExecMainStartTimestamp=([^;]+); MainPID=(\d+)", hs)
    now = {l.split("=", 1)[0]: l.split("=", 1)[1] for l in sv if "=" in l}
    r.reading("ollama", f"{was.group(1)} / {was.group(2)}" if was else None, "host_state_close.txt (service start / MainPID)", f"{now.get('ExecMainStartTimestamp')} / {now.get('MainPID')}")


def c_host(r):
    hs = host_state(r); w = lambda k: (re.search(rf"^{re.escape(k)}: (.*)$", hs, re.M) or [None, None])[1]
    r.eq("host", "uname -r", w("uname -r"), f"{r.close.name}/host_state_close.txt", r.sh("uname", "-r").stdout.strip())
    r.eq("host", "python", w("python"), f"{r.close.name}/host_state_close.txt", r.sh("python3", "--version").stdout.strip())
    lib = r.sh("dpkg-query", "-W", "-f=${Version}", "libsqlite3-0:arm64").stdout.strip()
    r.eq("host", "libsqlite3-0 version", (w("libsqlite3-0") or "").split()[2] if w("libsqlite3-0") else None, f"{r.close.name}/host_state_close.txt", lib)
    nv = Path("/sys/module/nvidia/version"); r.eq("host", "nvidia driver", w("nvidia driver"), f"{r.close.name}/host_state_close.txt", nv.read_text().strip() if nv.is_file() else None)
    bid = re.search(r"boot id ([0-9a-f-]{36})", hs); r.reading("host", bid.group(1) if bid else None, "host_state_close.txt (boot id)", Path("/proc/sys/kernel/random/boot_id").read_text().strip())
    k = r.sh("journalctl", "-k", "-b", "--no-pager", "-q", "-o", "short-iso").stdout
    kills = len(re.findall(r"sending SIG(?:TERM|KILL) to", k)); r.eq("host", "earlyoom kill lines this boot (R684(d))", 0, "R666(c)", kills)
    nvm = re.search(r"NV_ERR_NO_MEMORY lines this boot: (\d+)", hs)
    r.reading("host", int(nvm.group(1)) if nvm else None, "host_state_close.txt (NV_ERR_NO_MEMORY this boot)", k.count("NV_ERR_NO_MEMORY"))


def c_temp_root(r):
    t = r.cf("temp_root_close.txt"); was = sorted(set(re.findall(r" (pytest-\w+)(?: ->|$)", t, re.M)))
    p = Path(f"/tmp/pytest-of-{os.environ.get('USER', HOME.name)}"); now = sorted(os.listdir(p)) if p.is_dir() else []
    r.reading("temp_root", was, f"{r.close.name}/temp_root_close.txt (R647(c); a reading, never matched)", now)


def c_scratch_listing(r):
    root = Path(r.P["scratch"]).expanduser(); r.note("scratch_listing", f"{len(os.listdir(root))} entries: {sorted(os.listdir(root))}")


def c_crontab(r):
    hs = host_state(r); m = re.search(r"health job crontab line: (.*)$", hs, re.M)
    cron = [l for l in r.sh("crontab", "-l").stdout.splitlines() if "ollama_health_check" in l]
    r.eq("crontab", "the health job's crontab line", [m.group(1)] if m else None, f"{r.close.name}/host_state_close.txt", cron)
    r.note("crontab", "the health job's script is the dgx-infra lane's file and is not opened (R870(b), never)")


def c_snapshot_timer(r):
    x = r.sh("systemctl", "show", "dgx-snapshot-user.timer", "--property=LastTriggerUSec", "--property=NextElapseUSecRealtime", "--property=ActiveState")
    r.note("snapshot_timer", " ".join(x.stdout.split()))


FN = {c: globals()[f"c_{c}"] for c in CHECKS}
NEEDED = ["band_computation.txt", "diff_engine_since_*.txt", "codebook_spec_sha256.txt", "fingerprint_close.txt", "dbchecks_close.txt", "pin_tuples_close.json",
          "retention_close.txt", "held_files_close.txt", "host_state_close.txt", "ollama_reads.txt", "temp_root_close.txt", "expected_nightly_*.md",
          "collected_ids_*.txt", "nightly_2*.txt", "health_job_*.txt", "lane_line_*.txt"]


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    for k in ("--repo", "--close-dir", "--values", "--record"): ap.add_argument(k, required=True)
    ap.add_argument("--only", default=",".join(CHECKS))
    ap.add_argument("--nightly-ref", action="append", default=[], help="a further reference directory for the nightly read (repeatable)")
    a = ap.parse_args()
    rec = Path(a.record).expanduser().resolve(); scr = Path(DEFAULT_PATHS["scratch"]).resolve()
    if not str(rec).startswith(str(scr) + "/"):
        print(f"REFUSED --record {rec} is not under {scr} (R870(b) H)"); print("SUMMARY checks run 0; differences 0; exit 2"); return 2
    try:
        r = Run(a)
    except OSError as e:
        print(f"REFUSED {e}"); print("SUMMARY checks run 0; differences 0; exit 2"); return 2
    try:
        if not Path(a.values).is_file(): raise Refused(f"--values {a.values} missing")
        r.V = json.loads(Path(a.values).read_text(encoding="utf-8"))
        for k in ("expected_head", "expected_parent", "ruling", "block", "band", "exceptions"):
            if k not in r.V: raise Refused(f"the values file has no '{k}'")
        r.P.update(r.V.get("paths", {}))
        for p in (r.repo / ".git", r.close):
            if not p.exists(): raise Refused(f"{p} missing")
        for g_ in NEEDED:
            n_ = len(list(r.close.glob(g_)))
            if n_ == 0 or (g_ == "lane_line_*.txt" and n_ != 1): raise Refused(f"the close directory holds {n_} file(s) {g_}")
        for d_ in a.nightly_ref:
            q_ = Path(d_).resolve()
            if not q_.is_dir(): raise Refused(f"--nightly-ref {q_} is not a directory")
            for g_ in REF_KINDS:
                if not list(q_.glob(g_)): raise Refused(f"--nightly-ref {q_} holds no {g_}")
        only = [c for c in a.only.split(",") if c]
        bad = [c for c in only if c not in FN]
        if bad: raise Refused(f"unknown check(s) {bad}")
        r.log(f"sl1_check {dt.datetime.now(dt.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')} repo {r.repo} close-dir {r.close} values {a.values} checks {only}")
    except (Refused, json.JSONDecodeError) as e:
        r.out(f"REFUSED {e}"); r.out("SUMMARY checks run 0; differences 0; exit 2"); return 2
    try:
        for c in only:
            if os.environ.get("SL1_CONTROLS") == "1" and os.environ.get("SL1_CONTROL_CRASH") == c: raise RuntimeError(f"planted crash in {c} (controls only)")
            r.log(f"== {c}"); r.runs += 1; FN[c](r)
    except Refused as e:
        r.out(f"REFUSED {e}"); r.out(f"SUMMARY checks run {r.runs}; differences {r.diffs}; exit 2"); return 2
    except Exception:
        r.log(traceback.format_exc())
        r.out(f"SUMMARY checks run {r.runs}; differences {r.diffs}; excused {r.excused}; readings changed {r.readings}; CRASH in {c}, traceback in the record; exit 3"); return 3
    code = 1 if r.diffs else 0
    r.out(f"SUMMARY checks run {r.runs}; differences {r.diffs}; excused {r.excused}; readings changed {r.readings}; exit {code}")
    return code


if __name__ == "__main__":
    sys.exit(main())

#!/usr/bin/env python3
"""The negative controls of sl1_check.py (12ap-OPENSCRIPT-B 2b; 12ap_OPENSCRIPT_A.md §2e as R870(b) rules it).

usage, from the repository root:
  sl1_check_controls.py --script <sl1_check.py> --values <values.json for today> --close-dir <last close directory> --work <empty directory under ~/scratch>

Every fixture and copy is made under --work: copies of the close directory (named as the original, so the script finds it by name), local clones of
the repository and of claude-config made there (git commands run only inside those clones), copies of logs, of the probe index and of the fingerprint
record. Nothing outside --work is written; no database is written (the fingerprint control compares the live database, read-only, against a copy of the
record with one table hash changed); the process control starts one process whose argv names the repository and stops it by its pid (R697(b)).

For each check: a baseline run on an unplanted copy (its line printed), then the planted run, which must print the planted difference for that check by
name. A planted run that prints no such line leaves its check UNPROVEN. Then: exit 2 (a missing --values), exit 2 (a --record outside ~/scratch), exit 3
(a crash planted by SL1_CONTROLS=1 SL1_CONTROL_CRASH=<check>, an environment pair the script honours only together), an excused difference, and the
"never" scan of the script's code (docstrings and comments left out). Writes <work>/controls.txt (the table) and prints it; exit 0 only if every
control holds and the scan finds nothing.
"""
import argparse, ast, hashlib, io, json, os, re, shutil, signal, subprocess, sys, tokenize
from pathlib import Path

ap = argparse.ArgumentParser()
for k in ("--script", "--values", "--close-dir", "--work"): ap.add_argument(k, required=True)
ap.add_argument("--nightly-ref", help="a reference directory (12aq-SL1FIX T2) on another engine tree than --close-dir's, for the new nightly controls")
ap.add_argument("--part", choices=("all", "new"), default="all", help="new: only the 12aq-SL1FIX controls, then the scan (3a)")
a = ap.parse_args()
REPO = Path.cwd().resolve(); S = Path(a.script).resolve(); CLOSE = Path(a.close_dir).resolve(); W = Path(a.work).expanduser().resolve()
assert str(W).startswith(str(Path.home() / "scratch") + "/") and (not W.exists() or not any(W.iterdir())), "--work must be an empty directory under ~/scratch"
W.mkdir(parents=True, exist_ok=True)
BASE = json.loads(Path(a.values).read_text(encoding="utf-8")); ENV = {**os.environ, "GIT_OPTIONAL_LOCKS": "0"}
rows = []; n = 0


def sha(p): return hashlib.sha256(Path(p).read_bytes()).hexdigest()


def git(*x, cwd): return subprocess.run(["git", *x], cwd=cwd, capture_output=True, text=True, check=True).stdout


def fixture(name, edit=None):
    d = W / name / CLOSE.name; shutil.copytree(CLOSE, d)
    if edit: edit(d)
    return d


def values(name, change=None):
    v = json.loads(json.dumps(BASE))
    if change: change(v)
    p = W / name / "values.json"; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(json.dumps(v, indent=1), encoding="utf-8"); return p


def run(name, check, close, vals, repo=REPO, env=None, record=None, extra=()):
    rec = record or (W / name / f"record_{check}.txt")
    r = subprocess.run([sys.executable, "-I", "-B", str(S), "--repo", str(repo), "--close-dir", str(close), "--values", str(vals), "--record", str(rec), "--only", check, *extra],
                       capture_output=True, text=True, env={**os.environ, **(env or {})})
    return r.returncode, r.stdout, rec


def control(name, check, plant, want, close_edit=None, vals_change=None, repo=REPO, env=None, kind="DIFF", before_plant=None, setup=None):
    """baseline (no plant) then the plant; PASS when the planted run prints a <kind> line for <check> that contains <want>"""
    global n; n += 1
    b_close = fixture(f"{name}_base", setup); b_vals = values(f"{name}_base")                   # the baseline: unplanted copy, today's values, the real repository
    if getattr(vals_change, "paths_only", False): p_vals = values(name, lambda v: v.update({"paths": vals_change(v)}))
    else: p_vals = values(name, vals_change)
    rc0, out0, _ = run(f"{name}_base", check, b_close, b_vals)
    p_close = fixture(name, (lambda d: (setup(d), close_edit(d))) if setup and close_edit else (setup or close_edit))
    if before_plant: before_plant()
    rc, out, rec = run(name, check, p_close, p_vals, repo=repo, env=env)
    hit = [l for l in out.splitlines() if l.startswith(f"{kind} {check} |") and want in l]
    base_hit = [l for l in out0.splitlines() if l.startswith(f"{kind} {check} |") and want in l]
    ok = bool(hit) and not base_hit
    rows.append((n, check, name, plant, (hit or [out.strip().splitlines()[-1] if out.strip() else f"rc {rc}"])[0], f"baseline rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}", "PASS" if ok else "UNPROVEN"))


def paths(fn):
    fn.paths_only = True; return fn


def sub(p, old, new, count=1):
    t = Path(p).read_text(encoding="utf-8"); assert t.count(old) >= 1, (p, old[:60]); Path(p).write_text(t.replace(old, new, count), encoding="utf-8")


def clone(name, src):
    d = W / name / "clone"; d.parent.mkdir(parents=True, exist_ok=True); git("clone", "-q", str(src), str(d), cwd=W); return d


# ---- 12aq-SL1FIX 3a: the new controls (R877(c) and R878(b) step 1). Each builds its fixtures under --work from this file's arguments and the files it
# reads; none holds a date, count, hash or file name of one close directory as a literal (R742(b)). They run alone with --part new.
ENGINE_PATHS = ["engine", "tests", "scripts", "analysis", "review_specs"]
NREF = Path(a.nightly_ref).resolve() if a.nightly_ref else None


def rgit(*x):
    """a read in the repository (GIT_OPTIONAL_LOCKS=0); its return code is kept"""
    return subprocess.run(["git", "-C", str(REPO), *x], capture_output=True, text=True, env=ENV)


def new_row(name, check, plant, fn):
    global n; n += 1
    try: ok, line, base = fn()
    except Exception as e: ok, line, base = False, f"control could not be built: {type(e).__name__}: {str(e)[:200]}", "-"
    rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))


def newest(d, pat): return sorted(d.glob(pat))[-1]


def dir_base(d):
    m = re.search(r"HEAD ([0-9a-f]{40})", sorted(d.glob("diff_engine_since_*.txt"))[0].read_text(encoding="utf-8").split("\n")[0]); return m.group(1)


def ran_on(log):
    """the HEAD a nightly ran on, as the script finds it: the log's Run line and the reflog"""
    import datetime as dt
    m = re.search(r"^Run: (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) UTC", log.read_text(encoding="utf-8", errors="replace"), re.M)
    if not m: return None
    t0 = dt.datetime.fromisoformat(m.group(1))
    for x in rgit("reflog", "--date=iso-strict", "--format=%H %gd").stdout.split("\n"):
        if "{" in x and dt.datetime.fromisoformat(x.split("{")[1].rstrip("}")).astimezone(dt.timezone.utc).replace(tzinfo=None) <= t0: return x.split()[0]
    return None


def same_tree(x, y): return rgit("diff", "--quiet", x, y, "--", *ENGINE_PATHS).returncode == 0


def last_read(d): return max(re.findall(r"nightly_(\d{8})\.txt", " ".join(p.name for p in d.iterdir())))


def iso(d): return f"{d[:4]}-{d[4:6]}-{d[6:]}"


def nightly_case(name, back=False):
    """a fixture close directory (its last read moved one nightly back when back is set) and a logs directory holding the nightly before or at the
    close's last read on the close's tree (when back) and the first nightly after it whose engine tree is --nightly-ref's and not the close's"""
    if NREF is None: raise RuntimeError("no --nightly-ref given")
    fc = fixture(name); last = last_read(fc); logs = REPO / "logs"; days = sorted(m.group(1) for f in logs.glob("nightly_test_*.log") if (m := re.match(r"nightly_test_(\d{8})\.log$", f.name)))
    cb, rb = dir_base(CLOSE), dir_base(NREF)
    d1 = next((d for d in days if d > last and (h := ran_on(logs / f"nightly_test_{d}.log")) and not same_tree(cb, h) and same_tree(rb, h)), None)
    if not d1: raise RuntimeError(f"no nightly after {last} on --nightly-ref's engine tree and not the close's")
    keep = [d1]
    if back:
        d0 = last; h0 = ran_on(logs / f"nightly_test_{d0}.log")
        if not (h0 and same_tree(cb, h0)): raise RuntimeError("the close's last-read nightly is not on the close's engine tree")
        prev = max(d for d in days if d < d0) if any(d < d0 for d in days) else str(int(d0) - 1)
        (fc / f"nightly_{d0}.txt").rename(fc / f"nightly_{prev}.txt"); keep = [d0, d1]
    NL = W / name / "logs"; NL.mkdir()
    for d in keep:
        for x in (f"nightly_test_{d}.log", f"nightly_durations_{d}.txt"): shutil.copy2(logs / x, NL / x)
    return fc, NL, keep


def nref_copy(name, edit=None):
    d = W / name / "nightly_ref" / NREF.name; shutil.copytree(NREF, d)
    if edit: edit(d)
    return d


def per_nightly(out, d): return [l for l in out.splitlines() if f"| expected {iso(d)} " in l]


def N1():
    fc, NL, (d1,) = nightly_case("N1")
    rc, out, rec = run("N1", "nightly", fc, values("N1", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})))
    L = per_nightly(out, d1); cnames = (newest(fc, "expected_nightly_*.md").name, newest(fc, "collected_ids_*.txt").name)
    c3 = [l for l in L if l.startswith("DIFF nightly |") and "equal to a reference directory's" in l and "tried" in l]
    vs_close = [l for l in L if any(c in l for c in cnames)]
    ok = len(L) == 1 and len(c3) == 1 and not vs_close
    return ok, f"{iso(d1)}: lines {len(L)}, C3's {len(c3)}, against {fc.name}'s files {len(vs_close)}" + (f" | {L[0][:220]}" if L else f" | rc {rc}: {out.strip().splitlines()[-1] if out.strip() else ''}"), f"close {fc.name}, no --nightly-ref"


def N2():
    fc, NL, (d0, d1) = nightly_case("N2", back=True); rd = nref_copy("N2")
    rc, out, rec = run("N2", "nightly", fc, values("N2", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})), extra=["--nightly-ref", str(rd)])
    R = Path(rec).read_text(encoding="utf-8") if Path(rec).is_file() else ""
    L0, L1 = per_nightly(out, d0), per_nightly(out, d1)
    c0 = f"{iso(d0)} read against {fc.name}" in R; c1 = f"{iso(d1)} read against {rd.name}" in R
    ok = rc in (0, 1) and not L0 and not L1 and c0 and c1
    return ok, (f"{iso(d0)}: lines {len(L0)}, read against {fc.name} {c0}; {iso(d1)}: lines {len(L1)}, read against {rd.name} {c1}"
                + f" | rc {rc}: {(out.strip().splitlines() or [''])[-1][:160] if out.strip() else ''}"), f"--nightly-ref {rd.name}"


def N3():
    def edit(d):
        f = newest(d, "expected_nightly_*.md"); t = f.read_text(encoding="utf-8")
        m = re.search(r"^\| Collection line \| [^`]*`([^`]+)`", t, re.M); f.write_text(t.replace(f"`{m.group(1)}`", f"`{m.group(1)} planted`", 1), encoding="utf-8")
    fc, NL, (d0, d1) = nightly_case("N3", back=True); rd = nref_copy("N3", edit); ef = newest(rd, "expected_nightly_*.md").name
    rc, out, rec = run("N3", "nightly", fc, values("N3", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})), extra=["--nightly-ref", str(rd)])
    hit = [l for l in per_nightly(out, d1) if l.startswith(f"DIFF nightly | expected {iso(d1)} collection line") and f"source {rd.name}/{ef} |" in l]
    return bool(hit) and rc == 1, (hit[0] if hit else f"rc {rc}: {out.strip()[:220]}"), f"{rd.name}/{ef}'s collection line changed"


def N4():
    rd = nref_copy("N4"); gone = newest(rd, "collected_ids_*.txt"); gone.unlink(); fc = fixture("N4")
    rc, out, rec = run("N4", "nightly", fc, values("N4"), extra=["--nightly-ref", str(rd)])
    hit = [l for l in out.splitlines() if l.startswith("REFUSED") and str(rd) in l and "collected_ids_" in l]
    return rc == 2 and bool(hit), (hit[0] if hit else f"rc {rc}: {(out.strip() or '(no stdout)')[:120]}"), f"{rd.name} without {gone.name}"


def cgit(c, *x): return git("-c", "user.name=control", "-c", "user.email=control@localhost", *x, cwd=c)


def L1():
    def build(name, remove):
        cc = clone(name, C); led = cc / "PROJECT_LEDGER.md"; t = led.read_text(encoding="utf-8")
        led.write_text(t + ("" if t.endswith("\n") else "\n") + "-- planted: a line that begins with two hyphens\n", encoding="utf-8"); cgit(cc, "commit", "-q", "-am", "planted setup")
        L = led.read_text(encoding="utf-8").split("\n"); row = [l for l in L if l.startswith("| 20")][-1].split(" | "); row[3] = "planted"; row = " | ".join(row)
        if remove: L = [l for l in L if not l.startswith("-- planted")]
        L.insert(len(L) - 1, row); led.write_text("\n".join(L), encoding="utf-8"); return cc
    want = "uncommitted ledger change is added rows only"
    cb = build("L1_base", False); rc0, out0, _ = run("L1_base", "claude_config", fixture("L1_base"), values("L1_base", lambda v: v.update({"paths": {"claude_config": str(cb)}})))
    cc = build("L1", True); rc, out, _ = run("L1", "claude_config", fixture("L1"), values("L1", lambda v: v.update({"paths": {"claude_config": str(cc)}})))
    hit = [l for l in out.splitlines() if l.startswith("DIFF claude_config |") and want in l]; base_hit = [l for l in out0.splitlines() if want in l]
    return bool(hit) and not base_hit, (hit[0] if hit else f"no '{want}' line; rc {rc}"), f"baseline (one row added, nothing removed) rc {rc0}: '{want}' lines {len(base_hit)}"


def L2():
    def build(name, hyphens):
        fc = fixture(name); ll_ = sorted(fc.glob("lane_line_*.txt"))[0]; LL = ll_.read_text(encoding="utf-8").split("\n")
        k = next(i for i, l in enumerate(LL) if l.startswith("+")); T = ("--" if hyphens else "") + LL[k][1:]
        if hyphens: LL[k] = "+" + T; ll_.write_text("\n".join(LL), encoding="utf-8")
        cc = clone(name, C); pr_ = cc / "primer.md"; P = pr_.read_text(encoding="utf-8").split("\n"); P.insert(1, T); pr_.write_text("\n".join(P), encoding="utf-8")
        cgit(cc, "commit", "-q", "-am", "planted setup: the lane line in primer.md")
        P = pr_.read_text(encoding="utf-8").split("\n"); P.remove(T); pr_.write_text("\n".join(P), encoding="utf-8"); cgit(cc, "commit", "-q", "-am", "planted: the lane line removed")
        return fc, cc, git("rev-parse", "--short=7", "HEAD", cwd=cc).strip()
    def classed(name, hyphens):
        fc, cc, B = build(name, hyphens)
        rc, out, rec = run(name, "claude_config", fc, values(name, lambda v: v.update({"paths": {"claude_config": str(cc)}})))
        R = Path(rec).read_text(encoding="utf-8"); k = next((l for l in R.splitlines() if l.startswith(f"RECORD claude_config | {B} ")), "")
        return B, f"{B} this lane's lane-line commit" in R, k
    B0, ok0, _ = classed("L2_base", False); B, ok, k = classed("L2", True)
    return ok and ok0, f"{B} classed this lane's lane-line commit {ok} | {k[:200]}", f"baseline (the same line without the two hyphens): {B0} classed this lane's {ok0}"


def new_controls():
    new_row("N1_no_ref", "nightly", "a nightly on --nightly-ref's engine tree, not the close's, read with --close-dir alone", N1)
    new_row("N2_ref_named", "nightly", "the close's last read moved back one nightly; that nightly (the close's tree) and the next (--nightly-ref's tree), with --nightly-ref named", N2)
    new_row("N3_ref_value", "nightly", "N2 with the collection line of --nightly-ref's expected-nightly file changed", N3)
    new_row("N4_ref_missing", "(exit 2)", "--nightly-ref names a copy without its collected_ids_*.txt", N4)
    new_row("L1_ledger_two_hyphens", "claude_config", "an uncommitted ledger change: one row added, a line beginning with two hyphens removed", L1)
    new_row("L2_lane_line_two_hyphens", "claude_config", "a lane line beginning with two hyphens, removed from primer.md by a commit", L2)


def finish():
    """the "never" scan of the script's code and of checklib.py beside it (docstrings and comments left out), the table, the exit"""
    scanned = [S] + ([S.parent / "checklib.py"] if (S.parent / "checklib.py").is_file() else [])
    hits = []; writes = []; ncode = 0
    for F in scanned:
        src = F.read_text(encoding="utf-8"); tree = ast.parse(src); doc = set()
        for node in ast.walk(tree):
            if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and node.body and isinstance(node.body[0], ast.Expr) and isinstance(getattr(node.body[0], "value", None), ast.Constant) and isinstance(node.body[0].value.value, str):
                doc.update(range(node.body[0].lineno, node.body[0].end_lineno + 1))
        code = {}
        for tok in tokenize.generate_tokens(io.StringIO(src).readline):
            if tok.type == tokenize.COMMENT or tok.start[0] in doc: continue
            code.setdefault(tok.start[0], []).append(tok.string)
        code = {k: " ".join(v) for k, v in code.items()}; ncode += len(code)
        hits += [(f"{F.name}: {name}", k, code[k][:120]) for k in sorted(code) for name, f in RULES if f(code[k])]
        writes += [(f"{F.name} line {k}", code[k][:120]) for k in sorted(code) if re.search(r'write_text|\.open\s*\(|open\s*\([^)]*"w"', code[k])]
    TAB = ["# sl1_check.py negative controls (12ap-OPENSCRIPT-B 2b/2c; 12aq-SL1FIX 3a/3d); script sha256 " + sha(S)
           + (f"; checklib.py sha256 {sha(S.parent / 'checklib.py')}" if len(scanned) > 1 else "; no checklib.py beside the script"),
           "n | check | control | planted difference | line the script printed | baseline | result"]
    TAB += [" | ".join(str(x) for x in r) for r in rows]
    TAB += ["", f"never scan of {', '.join(F.name for F in scanned)} ({ncode} code lines; docstrings and comments left out): {len(hits)} hit(s)"] + [f"  HIT {nm} at line {k}: {t}" for nm, k, t in hits]
    TAB += ["writes in the code scanned, each to the --record path or beside it under ~/scratch (listed, not hits):"] + [f"  {k}: {t}" for k, t in writes]
    res = [r[-1] for r in rows]
    TAB += ["", f"controls {len(rows)}: PASS {res.count('PASS')}, RECORD {res.count('RECORD')}, UNPROVEN {res.count('UNPROVEN')}; never-scan hits {len(hits)}"]
    (W / "controls.txt").write_text("\n".join(TAB) + "\n", encoding="utf-8"); print("\n".join(TAB))
    sys.exit(0 if not res.count("UNPROVEN") and not hits else 1)


WRITE = r"\b(fetch|commit|push|add|checkout|reset|merge|pull|gc|update-ref|tag|stash|rm|mv|clean|apply|am|rebase|cherry-pick|revert|init|clone|prune|repack)\b"
RULES = [("git write verb", lambda l: re.search(r'(git\s*\(|"git"\s*,)', l) and re.search(r'"' + WRITE[2:-2] + r'"', l)),
         ("git worktree add", lambda l: '"worktree"' in l and '"add"' in l),
         ("sqlite connection", lambda l: re.search(r"\bsqlite3\b|\.connect\s*\(", l)),
         ("review.db outside the fingerprint instrument", lambda l: "review.db" in l and "db_fingerprint" not in l),
         ("Ollama POST or a body", lambda l: re.search(r'"POST"|method\s*=\s*"(?!GET)|urlopen\s*\([^)]*data\s*=|/api/(generate|chat|pull|create|delete|push|copy|embed)', l)),
         ("delete", lambda l: re.search(r"\bunlink\b|\brmtree\b|os\s*\.\s*remove\b|\brmdir\b|\.rename\s*\(", l)),
         ("sudo", lambda l: re.search(r'"sudo"', l)),
         ("systemctl verb other than show", lambda l: '"systemctl"' in l and '"show"' not in l),
         ("experiment lock taken", lambda l: re.search(r"\bflock\b|fcntl|lockf", l))]
C = Path.home() / "claude-config"
if a.part == "new":
    new_controls(); finish()


# ---- values
control("values_ruling", "values", "the ruling file's sha256 in the values file changed", "sha256 of", vals_change=lambda v: v["ruling"].update({"sha256": "0" * 64}))
control("values_band", "values", "the band of record 999–1221 in the values file", "band of record", vals_change=lambda v: v["band"].update({"low": 999}))
control("values_block", "values", "the block metadata's report_short altered", "transcribe_ruling.py --check-plan",
        vals_change=lambda v: v["block"]["metadata"].update({"report_short": v["block"]["metadata"]["report_short"] + " x"}))
# ---- repo_state
control("repo_head", "repo_state", "the expected HEAD changed in the values file", "HEAD", vals_change=lambda v: v.update({"expected_head": "0" * 40}))
c = clone("repo_untracked", REPO); (c / "planted_untracked.txt").write_text("x\n")
control("repo_untracked", "repo_state", "an untracked file in a clone", "planted_untracked.txt", repo=c)
c = clone("repo_engine_commit", REPO); (c / "engine" / "planted_sl1_control.py").write_text("# planted\n"); git("add", "engine/planted_sl1_control.py", cwd=c)
git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-m", "planted", cwd=c)
control("repo_engine_commit", "repo_state", "a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed)", "engine tree diff", repo=c)
# ---- claude_config
C = Path.home() / "claude-config"
cc = clone("cc_lane_line", C); pr = cc / "primer.md"
ll = sorted(CLOSE.glob("lane_line_*.txt"))[0]; first_plus = next(l[1:] for l in ll.read_text(encoding="utf-8").split("\n") if l.startswith("+"))
sub(pr, first_plus, first_plus + " planted")
control("cc_lane_line", "claude_config", "one lane line edited in a claude-config clone's primer.md", "lane lines", vals_change=paths(lambda v: {"claude_config": str(cc)}))
cc2 = clone("cc_row_gone", C); led = cc2 / "PROJECT_LEDGER.md"; L = led.read_text(encoding="utf-8").split("\n")
first = git("log", "--diff-filter=A", "--format=%h", "--", str(CLOSE.relative_to(REPO)), cwd=REPO).split()[-1]
row = next(l for l in L if f"| {first} |" in l and "| evidence-engine |" in l); led.write_text("\n".join(x for x in L if x != row), encoding="utf-8")
git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=cc2)
control("cc_row_gone", "claude_config", f"this lane's ledger row for {first} removed by a commit in a claude-config clone", "ledger rows",
        vals_change=paths(lambda v: {"claude_config": str(cc2)}))
# ---- plan, rules files, regeneration
c = clone("plan_line", REPO); (c / "docs/plan/ENGINE_REFACTOR_PLAN.md").open("a", encoding="utf-8").write("planted\n")
control("plan_line", "plan", "a line appended to the plan in a clone, uncommitted", "plan", repo=c)
c = clone("rules_ids", REPO); (c / "docs/plan/standing_rules_ids.txt").open("a", encoding="utf-8").write("# planted\n")
control("rules_ids", "rules_files", "the id list edited in a clone, uncommitted", "Id list", repo=c)
c = clone("regen_gloss", REPO); f = c / "docs/plan/STANDING_RULES.md"; t = f.read_text(encoding="utf-8")
g = next(l for l in t.split("\n") if l.startswith("Gloss (CC's")); f.write_text(t.replace(g, g + " planted", 1), encoding="utf-8")
git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=c)
control("regen_gloss", "regeneration", "one gloss line of STANDING_RULES.md changed and committed in a clone", "differing lines", repo=c)
# ---- the close directory's references
control("diffs", "diffs", "one count of diff_since_977c499.txt changed (runner.py 6 -> 7)", "git diff --stat 977c499",
        close_edit=lambda d: sub(d / "diff_since_977c499.txt", "runner.py         |   6 +-", "runner.py         |   7 +-", 1))
control("codebook_spec", "codebook_spec", "one sha256 of codebook_spec_sha256.txt changed", "sha256",
        close_edit=lambda d: sub(d / "codebook_spec_sha256.txt", "89dbfa91", "00000000"))
fp_rec = re.search(r"compared against (\S+)", (CLOSE / "fingerprint_close.txt").read_text()).group(1); fpj = json.loads((REPO / fp_rec).read_text())
k0 = sorted(fpj["tables"])[0]; fpj["tables"][k0]["sha256"] = "0" * 64; fpc = W / "fingerprint_record_planted.json"; fpc.write_text(json.dumps(fpj, indent=1))
control("fingerprint", "fingerprint", f"a copy of the record with table {k0}'s sha256 changed (no database written)", "--compare",
        close_edit=lambda d: sub(d / "fingerprint_close.txt", f"compared against {fp_rec}", f"compared against {fpc}"))
control("dbchecks", "dbchecks", "one line of dbchecks_close.txt changed", "dbchecks.py",
        close_edit=lambda d: Path(d / "dbchecks_close.txt").write_text("planted\n" + (d / "dbchecks_close.txt").read_text()))
control("pins", "pins", "pin_tuples_close.json with one character changed", "pin_tuples",
        close_edit=lambda d: sub(d / "pin_tuples_close.json", "{", "{ ", 1))
control("retention", "retention", "one retention line's sha256 changed", "MATCH / MISMATCH",
        close_edit=lambda d: sub(d / "retention_close.txt", "31bb0ef5", "00000000"))
pidx = json.loads((REPO / "docs/session-reports/session-12/12v_U37R/requests_index.json").read_text()); k1 = sorted(pidx)[0]
pidx[k1]["full_request_file_sha256"] = "0" * 64; pc = W / "requests_index_planted.json"; pc.write_text(json.dumps(pidx))
control("probe_scratch", "probe_scratch", f"a copy of the probe index with {k1}'s hash changed", "requests equal",
        vals_change=paths(lambda v: {"probe_index": str(pc)}))
control("stage", "stage", "the stage line names one more entry", "entries",
        close_edit=lambda d: sub(d / "retention_close.txt", "stage/: RESTORE.txt", "stage/: RESTORE.txt, PLANTED.txt"))
control("held_files", "held_files", "one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content)", "sha256 / bytes / lines",
        close_edit=lambda d: sub(d / "held_files_close.txt", "7fd1a172", "00000000"))
(W / "empty_scratch").mkdir()
control("clones", "clones", "the scratch root pointed at an empty directory", "clones", vals_change=paths(lambda v: {"scratch": str(W / "empty_scratch")}))
# ---- leftovers: one planted process, stopped by its pid
PROC = []
def start(): PROC.append(subprocess.Popen(["bash", "-c", f"exec -a 'sl1-control-sleep {REPO}' sleep 300"], cwd=W))
try:
    control("leftovers_process", "leftovers", "a process started after the baseline, its argv naming the repository; stopped by its pid after the run", "sl1-control-sleep", before_plant=start)
finally:
    for p_ in PROC: os.kill(p_.pid, signal.SIGTERM); p_.wait(); rows[-1] = rows[-1][:3] + (rows[-1][3] + f" (pid {p_.pid}, stopped: rc {p_.returncode})",) + rows[-1][4:]
TU = W / "transient_planted"; TU.mkdir(); (TU / "gate-sl1_control.service").write_text("# planted\n")
control("leftovers_unit", "leftovers", "a gate-* unit file in a copy of the transient-unit directory", "gate-sl1_control.service",
        vals_change=paths(lambda v: {"transient": str(TU)}))
# ---- the jobs: the close directory's last read moved a day back, so the 2026-12-17 jobs are read again
def back_a_day(d):
    (d / "nightly_20261217.txt").rename(d / "nightly_20261216.txt"); (d / "health_job_20261217.txt").rename(d / "health_job_20261216.txt")
control("nightly_collection", "nightly", "the expected-nightly file's collection count changed (last read moved to 2026-12-16)", "collection line",
        setup=back_a_day, close_edit=lambda d: sub(d / "expected_nightly_20261217.md", "collected 3840 items", "collected 3841 items"))
def ids_edit(d):
    f = d / "collected_ids_12ao_close.txt"; L = f.read_text().split("\n"); L[0] = L[0] + "_planted"; f.write_text("\n".join(L))
control("nightly_ids", "nightly", "one id of collected_ids_12ao_close.txt changed (one only-nightly, one only-ref)", "only-nightly / only-ref", setup=back_a_day, close_edit=ids_edit)
NL = W / "nightly_logs"; NL.mkdir()
for x in ("nightly_test_20261217.log", "nightly_durations_20261217.txt"): shutil.copy2(REPO / "logs" / x, NL / x)
sub(NL / "nightly_test_20261217.log", "pytest exit code: 0", "pytest exit code: 1")
control("nightly_exit", "nightly", "a copy of the 2026-12-17 log with its exit line changed", "exit-code line",
        setup=back_a_day, vals_change=paths(lambda v: {"nightly_logs": str(NL)}))
control("nightly_tree", "nightly", "the close's engine HEAD named as 12f9437, an older engine tree (last read moved back)", "engine tree of the HEAD it ran on",
        setup=back_a_day, close_edit=lambda d: (sub(d / "diff_engine_since_12f9437.txt", "HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032", "HEAD " + git("rev-parse", "12f9437", cwd=REPO).strip())))
HL = W / "health_logs"; HL.mkdir(); shutil.copy2(Path.home() / "logs" / "ollama_health_20261217.log", HL / "ollama_health_20261217.log")
sub(HL / "ollama_health_20261217.log", "Mode: light", "Mode: full")
control("health_mode", "health", "a copy of the 2026-12-17 health log with its mode line changed", "mode",
        setup=back_a_day, vals_change=paths(lambda v: {"health_logs": str(HL)}))
HL2 = W / "health_logs_fail"; HL2.mkdir(); shutil.copy2(Path.home() / "logs" / "ollama_health_20261217.log", HL2 / "ollama_health_20261217.log")
(HL2 / "ollama_health_20261217.log").open("a").write("qwen3:8b FAIL planted\n")
control("health_fail", "health", "a FAIL line appended to a copy of the 2026-12-17 health log", "FAIL",
        setup=back_a_day, vals_change=paths(lambda v: {"health_logs": str(HL2)}))
# ---- R871(b)(i): the primer.md classing, on a claude-config clone (a scratch repository built for it, never the real one)
def custom(name, check, plant, fn):
    global n; n += 1
    ok, line, base = fn()
    rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))
def cc_classing():
    cc3 = clone("cc_primer_classing", C); pr3 = cc3 / "primer.md"; P3 = pr3.read_text(encoding="utf-8").split("\n")
    lane = {l[1:] for l in ll.read_text(encoding="utf-8").split("\n") if l[:1] in "+-" and len(l) > 1}
    k = next(i for i, l in enumerate(P3) if l.strip() and l not in lane); P3[k] = P3[k] + " planted-by-another-lane"; pr3.write_text("\n".join(P3), encoding="utf-8")
    gc = lambda m: (git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", m, cwd=cc3), git("rev-parse", "--short=7", "HEAD", cwd=cc3).strip())[1]
    A = gc("planted: another lane's primer change")
    P3 = pr3.read_text(encoding="utf-8").split("\n"); j = P3.index(first_plus); P3[j] = first_plus + " planted"; pr3.write_text("\n".join(P3), encoding="utf-8")
    Bc = gc("planted: this lane's lane line changed")
    rc0, out0, _ = run("cc_primer_classing_base", "claude_config", fixture("cc_primer_classing_base"), values("cc_primer_classing_base"))
    rc, out, rec = run("cc_primer_classing", "claude_config", fixture("cc_primer_classing"), values("cc_primer_classing", lambda v: v.update({"paths": {"claude_config": str(cc3)}})))
    R = Path(rec).read_text(encoding="utf-8")
    ra = [l for l in out.splitlines() if l.startswith("READING claude_config |") and A in l and "another lane" in l]
    a_this = f"{A} this lane" in R
    b_this = f"{Bc} this lane's lane-line commit" in R
    dl = [l for l in out.splitlines() if l.startswith("DIFF claude_config |") and "lane lines" in l]
    ok = bool(ra) and not a_this and b_this and bool(dl)
    line = f"A {A}: reading {'yes' if ra else 'no'}, classed this lane's {a_this}; B {Bc}: classed this lane's {b_this}; lane-line DIFF {'yes' if dl else 'no'}" + (f" | {ra[0][:150]}" if ra else "")
    return ok, line, f"baseline rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
custom("cc_primer_classing", "claude_config", "two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i))", cc_classing)
# ---- R871(b)(ii): the Ollama tag set, against a GET-only stub in this process (127.0.0.1, an ephemeral port), never the real server
import http.server, threading
RD = (CLOSE / "ollama_reads.txt").read_text(encoding="utf-8").split("\n"); rd = lambda ep: json.loads(RD[RD.index(next(l for l in RD if l.endswith(ep))) + 1])
LANE_TAGS = rd("/api/tags"); VERSION = rd("/api/version")
def stub(models):
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = {"/api/tags": {"models": [{"name": k, "digest": v} for k, v in models.items()]}, "/api/version": VERSION, "/api/ps": {"models": []}}.get(self.path)
            self.send_response(200 if body is not None else 404); self.end_headers(); self.wfile.write(json.dumps(body or {}).encode())
        def log_message(self, *x): pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start(); return srv
def ollama_tags():
    extra = {f"planted-extra-{i:02d}:latest": f"{i:064x}" for i in range(15)}
    s1 = stub({**LANE_TAGS, **extra}); h1 = f"http://127.0.0.1:{s1.server_address[1]}"
    rc0, out0, _ = run("ollama_tags_base", "ollama", fixture("ollama_tags_base"), values("ollama_tags_base"))
    rc, out, rec = run("ollama_tags", "ollama", fixture("ollama_tags"), values("ollama_tags", lambda v: v.update({"paths": {"ollama_host": h1}})))
    s1.shutdown(); s1.server_close()
    tagline = [l for l in out.splitlines() if l.startswith(("READING ollama", "DIFF ollama")) and "planted-extra" in l]
    names = sorted(LANE_TAGS); m_changed, m_gone = names[0], names[1]
    bad = {k: v for k, v in LANE_TAGS.items() if k != m_gone}; bad[m_changed] = "0" * 64
    s2 = stub({**bad, **extra}); h2 = f"http://127.0.0.1:{s2.server_address[1]}"
    rc2, out2, _ = run("ollama_tags_bad", "ollama", fixture("ollama_tags_bad"), values("ollama_tags_bad", lambda v: v.update({"paths": {"ollama_host": h2}})))
    s2.shutdown(); s2.server_close()
    d1 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_changed} ")]
    d2 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_gone} ") and l.endswith("found None")]
    ok = not tagline and bool(d1) and bool(d2)
    line = (f"(a) {len(LANE_TAGS)} lane models + 15 other tags: lines naming the tag set {len(tagline)}" + (f" ({tagline[0][:90]}…)" if tagline else "")
            + f"; (b) {m_changed} digest changed: {'DIFF' if d1 else 'none'}; {m_gone} removed: {'DIFF, found None' if d2 else 'none'}")
    return ok, line, f"baseline (the real server) rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
custom("ollama_tags", "ollama", "a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii))", ollama_tags)
# ---- Ollama, host, readings
control("ollama_digest", "ollama", "one digest in ollama_reads.txt changed", "digest", close_edit=lambda d: sub(d / "ollama_reads.txt", "a418f583", "00000000"))
control("ollama_version", "ollama", "the version in ollama_reads.txt changed", "version", close_edit=lambda d: sub(d / "ollama_reads.txt", '{"version": "0.21.0"}', '{"version": "0.0.0"}'))
control("ollama_nrestarts", "ollama", "NRestarts in host_state_close.txt changed", "NRestarts", close_edit=lambda d: sub(d / "host_state_close.txt", "\nNRestarts=0\n", "\nNRestarts=9\n"))
control("host_uname", "host", "the kernel release in host_state_close.txt changed", "uname -r", close_edit=lambda d: sub(d / "host_state_close.txt", "uname -r: ", "uname -r: planted-"))
control("crontab", "crontab", "the health job's crontab line in host_state_close.txt changed", "crontab line", close_edit=lambda d: sub(d / "host_state_close.txt", "0 7 * * * /bin/bash", "5 7 * * * /bin/bash"))
TR = W / "transient"; TR.mkdir()
control("temp_root", "temp_root", "temp_root_close.txt lists another directory (a reading: printed as changed)", "was ['pytest-1']", kind="READING",
        close_edit=lambda d: Path(d / "temp_root_close.txt").write_text("# planted\ndrwx------ 1 u u 1 2026-01-01 00:00:00 +0000 pytest-1\n"))
# ---- record-only checks: no expected value exists; the control is that each writes its record line
for chk in ("scratch_listing", "snapshot_timer"):
    n += 1; rc, out, rec = run(f"record_{chk}", chk, fixture(f"record_{chk}"), values(f"record_{chk}"))
    line = next((l for l in Path(rec).read_text().splitlines() if l.startswith(f"RECORD {chk} |")), "")
    shown = line.split(": [")[0] + (" (the names in the record only: another lane's entry is counted, not named)" if ": [" in line else "")
    rows.append((n, chk, f"record_{chk}", "none: a record-only reading (no expected value to plant)", shown[:200], f"rc {rc}", "RECORD" if line and rc == 0 else "UNPROVEN"))
# ---- exit codes, the exception, the record's place
n += 1; (W / "exit2").mkdir(); rc, out, _ = run("exit2", "plan", CLOSE, W / "no_such_values.json"); rows.append((n, "(exit 2)", "exit2", "--values names a missing file", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and "--values" in out and "missing" in out else "UNPROVEN"))
n += 1; rc, out, _ = run("exit2_record", "plan", CLOSE, values("exit2_record"), record=Path("/tmp/sl1_control_record_outside.txt"))
rows.append((n, "(exit 2)", "exit2_record", "--record outside ~/scratch", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and not Path("/tmp/sl1_control_record_outside.txt").exists() else "UNPROVEN"))
n += 1; rc, out, rec = run("exit3", "plan", fixture("exit3"), values("exit3"), env={"SL1_CONTROLS": "1", "SL1_CONTROL_CRASH": "plan"})
tb = "Traceback" in Path(rec).read_text(); rows.append((n, "(exit 3)", "exit3", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan", out.strip().splitlines()[-1], f"rc {rc}; traceback in the record {tb}", "PASS" if rc == 3 and tb and "CRASH" in out else "UNPROVEN"))
n += 1; rc, out, rec = run("exit3_one_flag", "plan", fixture("exit3_one_flag"), values("exit3_one_flag"), env={"SL1_CONTROL_CRASH": "plan"})
rows.append((n, "(exit 3)", "exit3_one_flag", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash", out.strip().splitlines()[-1], f"rc {rc}", "PASS" if rc != 3 else "UNPROVEN"))
n += 1; rc, out, rec = run("excused", "codebook_spec", fixture("excused", lambda d: sub(d / "codebook_spec_sha256.txt", "89dbfa91", "00000000")),
                           values("excused", lambda v: v.update({"exceptions": [{"check": "codebook_spec", "reason": "control: an excused difference"}]})))
rows.append((n, "(exceptions)", "excused", "the codebook_spec plant, excused in the values file", next((l for l in out.splitlines() if l.startswith("EXCUSED")), out.strip()), f"rc {rc}",
             "PASS" if rc == 0 and out.startswith("EXCUSED codebook_spec") else "UNPROVEN"))
# ---- the new controls (12aq-SL1FIX 3a), then the "never" scan of the script and of checklib.py beside it, and the table
new_controls(); finish()

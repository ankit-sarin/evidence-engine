#!/usr/bin/env python3
"""The negative controls of sl1_check.py (12ap-OPENSCRIPT-B 2b; 12ap_OPENSCRIPT_A.md §2e as R870(b) rules it).

usage, from the repository root:
  sl1_check_controls.py --script <sl1_check.py> --values <values.json for today> --close-dir <close directory> --work <empty directory under ~/scratch>
                        [--part all|old|new] [--nightly-ref <directory>]

--part old runs the forty-four controls of 12ap-OPENSCRIPT-B/C alone; new runs the six of 12aq-SL1FIX alone; all (the default) runs both. Each ends with
the "never" scan and the table.
The forty-four need: --close-dir a close directory the script reads whole (one lane_line_*.txt, a nightly_<date>.txt and a health_job_<date>.txt read
whose logs are on the box, the reference files of its NEEDED list) and --values a values file for today's HEAD. Every value they plant or look for is
read at run time from --close-dir, from --values, from the repository or from the file they plant in (12aq-CTRL C1): the day controls move the
fixture's last read of a kind one read back, whatever dates it holds, and plant in the day the script then reads again (C3); a fixture that cannot be
built makes its own control UNPROVEN with the reason, and the run goes on (C6); each plant is shown to change the lines it meant and no other (C2).
The six need: --close-dir and --nightly-ref two reference directories on different engine trees, and a nightly later than --close-dir's last read
that ran on --nightly-ref's tree (for example the 12ao and 12ap close directories); without such a nightly their rows are UNPROVEN with the reason.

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
ap.add_argument("--part", choices=("all", "old", "new"), default="all", help="old: the forty-four alone; new: the six of 12aq-SL1FIX alone; all: both (12aq-CTRL C7)")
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
    base_lines = [l for l in out0.splitlines() if l.startswith(f"{kind} {check} |")]   # C4: any line of the check the baseline printed, given whole
    base = f"baseline rc {rc0}: " + (" // ".join(base_lines) if base_lines else (out0.strip().splitlines()[-1] if out0.strip() else ""))
    note = C2NOTE.pop(name, None)
    rows.append((n, check, name, plant + (f" [C2: {note}]" if note else ""), (hit or [out.strip().splitlines()[-1] if out.strip() else f"rc {rc}"])[0], base, "PASS" if ok else "UNPROVEN"))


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


# ---- 12aq-CTRL: the forty-four re-based (R880(c)). Every value a control plants or looks for is read at run time from --close-dir, --values, the
# repository or the file it plants in (C1); each plant finds its place by the structure sl1_check.py reads and is shown to change the lines it meant and
# no other (C2); a fixture that cannot be built makes its own control UNPROVEN and the run goes on (C6).
import datetime as _dt, importlib.util as _ilu
_spec = _ilu.spec_from_file_location("sl1_check_under_control", S); _mod = _ilu.module_from_spec(_spec); _spec.loader.exec_module(_mod)
P = {**_mod.DEFAULT_PATHS, **BASE.get("paths", {})}          # the script's own default host locations, as the values file overrides them
C2NOTE = {}; CUR = [None]


def lines_of(p): return Path(p).read_text(encoding="utf-8", errors="replace").split("\n")


def c2(src, dst, changed=(), inserted=None):
    """C2: dst differs from src in the lines meant and in no other. changed: indices of src lines replaced one for one; inserted: (k, m), m lines
    inserted at index k. Raises if any other line differs; else records the note for the current control."""
    a, b = lines_of(src), lines_of(dst)
    if inserted:
        k, m = inserted; ok = len(b) == len(a) + m and b[:k] == a[:k] and b[k + m:] == a[k:]; note = f"{Path(dst).name}: {m} line(s) inserted at line {k + 1}, no other line differs"
    else:
        diff = [i for i in range(max(len(a), len(b))) if i >= len(a) or i >= len(b) or a[i] != b[i]]
        ok = len(a) == len(b) and diff == sorted(changed) and diff; note = f"{Path(dst).name}: line(s) {[i + 1 for i in diff]} changed, no other line differs"
    if not ok: raise AssertionError(f"C2: {Path(dst).name} differs from its source beyond the lines planted")
    C2NOTE[CUR[0]] = (C2NOTE[CUR[0]] + "; " if CUR[0] in C2NOTE else "") + note


def edit_line(d, name, pick, change):
    """one line of <d>/<name>, found by pick(lines) -> index, replaced by change(line); C2 against the close directory's own file"""
    f = d / name; L = lines_of(f); k = pick(L); new = change(L[k])
    if new == L[k]: raise AssertionError(f"the plant does not change line {k + 1} of {name}")
    L[k] = new; f.write_text("\n".join(L), encoding="utf-8"); c2(CLOSE / name, f, changed=[k])


def first(L, rx):
    k = next((i for i, l in enumerate(L) if re.search(rx, l)), None)
    if k is None: raise AssertionError(f"no line matching {rx!r}")
    return k


def zero8(h): return "0" * 8 + h[8:] if h[:8] != "0" * 8 else "1" * 8 + h[8:]


def guarded(fn):
    """C6: a control whose fixture cannot be built is UNPROVEN with the reason; its number is kept and the run goes on"""
    global n
    n0 = n; CUR[0] = fn.__name__[2:]
    try: fn()
    except Exception as e:
        n = n0 + 1
        if len(rows) < n: rows.append((n, getattr(fn, "check", "?"), CUR[0], getattr(fn, "plant", ""), f"control could not be built: {type(e).__name__}: {str(e)[:200]}", "-", "UNPROVEN"))
    C2NOTE.pop(CUR[0], None)


def ctl(check, plant):
    def wrap(fn): fn.check, fn.plant = check, plant; return fn
    return wrap


def lane_file():
    ll = sorted(CLOSE.glob("lane_line_*.txt"))
    if len(ll) != 1: raise AssertionError(f"the close directory holds {len(ll)} lane_line_*.txt files, not one")
    return ll[0], next(l[1:] for l in ll[0].read_text(encoding="utf-8").split("\n") if l.startswith("+"))


def kind_dates(d, kind): return sorted(re.findall(rf"(?<![\w]){kind}_(\d{{8}})\.txt(?![\w.])", " ".join(p.name for p in d.iterdir())))


def back_one_read(d):
    """C3: the fixture's last read of each kind the day controls need, moved one read back, whatever dates the directory holds: with more than one read
    of the kind, the newest read file is renamed out of the script's pattern; with one, it is renamed to the day before. Returns the day re-read per kind."""
    again = {}
    for kind in ("nightly", "health_job"):
        ds = kind_dates(d, kind)
        if not ds: raise AssertionError(f"the close directory holds no {kind}_<date>.txt read")
        last = ds[-1]; f = d / f"{kind}_{last}.txt"
        if len(ds) > 1: f.rename(d / f"read_moved_back.{kind}.{last}")
        else: f.rename(d / f"{kind}_{(_dt.date(int(last[:4]), int(last[4:6]), int(last[6:])) - _dt.timedelta(days=1)).strftime('%Y%m%d')}.txt")
        again[kind] = last
    return again


AGAIN = {}
def day_setup(d): AGAIN.update(back_one_read(d))
def again_iso(kind): x = AGAIN.get(kind) or kind_dates(CLOSE, kind)[-1]; return f"{x[:4]}-{x[4:6]}-{x[6:]}"
def again_day(kind): return (AGAIN.get(kind) or kind_dates(CLOSE, kind)[-1])


# ---- values
@ctl("values", "the ruling file's sha256 in the values file changed")
def k_values_ruling(): control("values_ruling", "values", k_values_ruling.plant, f"expected sha256 of {BASE['ruling']['path']} ", vals_change=lambda v: v["ruling"].update({"sha256": "0" * 64}))
@ctl("values", "the band of record's low value in the values file one less than the closeout's computation")
def k_values_band(): control("values_band", "values", k_values_band.plant, f"expected the band of record equal to the closeout's computation [{BASE['band']['low'] - 1}, ", vals_change=lambda v: v["band"].update({"low": v["band"]["low"] - 1}))
@ctl("values", "the block metadata's report_short altered")
def k_values_block(): control("values_block", "values", k_values_block.plant, f"expected Block {BASE['block']['number']} by transcribe_ruling.py --check-plan ",
                              vals_change=lambda v: v["block"]["metadata"].update({"report_short": v["block"]["metadata"]["report_short"] + " x"}))
# ---- repo_state
@ctl("repo_state", "the expected HEAD changed in the values file")
def k_repo_head(): control("repo_head", "repo_state", k_repo_head.plant, "expected HEAD '" + "0" * 40 + "'", vals_change=lambda v: v.update({"expected_head": "0" * 40}))
@ctl("repo_state", "an untracked file in a clone")
def k_repo_untracked():
    c = clone("repo_untracked", REPO); (c / "planted_untracked.txt").write_text("x\n")
    control("repo_untracked", "repo_state", k_repo_untracked.plant, "expected status --porcelain [] | source a clean tree | found ['?? planted_untracked.txt']", repo=c)
@ctl("repo_state", "a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed)")
def k_repo_engine_commit():
    c = clone("repo_engine_commit", REPO); (c / "engine" / "planted_sl1_control.py").write_text("# planted\n"); git("add", "engine/planted_sl1_control.py", cwd=c)
    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-m", "planted", cwd=c)
    control("repo_engine_commit", "repo_state", k_repo_engine_commit.plant, "planted_sl1_control.py", repo=c)
# ---- claude_config
@ctl("claude_config", "one lane line edited in a claude-config clone's primer.md")
def k_cc_lane_line():
    ll, first_plus = lane_file(); cc = clone("cc_lane_line", C); pr = cc / "primer.md"; L = lines_of(pr); k = L.index(first_plus)
    L[k] = first_plus + " planted"; pr.write_text("\n".join(L), encoding="utf-8"); c2(C / "primer.md", pr, changed=[k])
    control("cc_lane_line", "claude_config", k_cc_lane_line.plant, f"expected the five lane lines of {ll.name} as one run in primer.md, once 1 ", vals_change=paths(lambda v: {"claude_config": str(cc)}))
@ctl("claude_config", "this lane's ledger row for the commit that first added the close directory removed by a commit in a claude-config clone")
def k_cc_row_gone():
    cc2 = clone("cc_row_gone", C); led = cc2 / "PROJECT_LEDGER.md"; L = lines_of(led)
    first = git("log", "--diff-filter=A", "--format=%h", "--", str(CLOSE.relative_to(REPO)), cwd=REPO).split()[-1]
    k = next(i for i, l in enumerate(L) if f"| {first} |" in l and "| evidence-engine |" in l); row = L[k]
    led.write_text("\n".join(L[:k] + L[k + 1:]), encoding="utf-8")
    if lines_of(led) != L[:k] + L[k + 1:] or lines_of(C / "PROJECT_LEDGER.md")[:k] != L[:k]: raise AssertionError("C2: the ledger copy differs beyond the row removed")
    C2NOTE[CUR[0]] = f"PROJECT_LEDGER.md: line {k + 1} (the row of {first}) removed, no other line differs"
    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=cc2)
    control("cc_row_gone", "claude_config", k_cc_row_gone.plant + f" ({first})", f"{row.split(' | ', 1)[0].lstrip('| ')} | evidence-engine | main | {first} |", vals_change=paths(lambda v: {"claude_config": str(cc2)}))
# ---- plan, rules files, regeneration
@ctl("plan", "a line appended to the plan in a clone, uncommitted")
def k_plan_line():
    c = clone("plan_line", REPO); f = c / "docs/plan/ENGINE_REFACTOR_PLAN.md"; n0 = len(lines_of(f)); f.open("a", encoding="utf-8").write("planted\n")
    c2(REPO / "docs/plan/ENGINE_REFACTOR_PLAN.md", f, inserted=(n0 - 1, 1))
    control("plan_line", "plan", k_plan_line.plant, "expected working file equal to HEAD's blob ", repo=c)
@ctl("rules_files", "the id list edited in a clone, uncommitted")
def k_rules_ids():
    c = clone("rules_ids", REPO); f = c / "docs/plan/standing_rules_ids.txt"; n0 = len(lines_of(f)); f.open("a", encoding="utf-8").write("# planted\n")
    c2(REPO / "docs/plan/standing_rules_ids.txt", f, inserted=(n0 - 1, 1))
    control("rules_ids", "rules_files", k_rules_ids.plant, "expected Id list sha256 in STANDING_RULES.md's header ", repo=c)
@ctl("regeneration", "one gloss line of STANDING_RULES.md changed and committed in a clone")
def k_regen_gloss():
    c = clone("regen_gloss", REPO); f = c / "docs/plan/STANDING_RULES.md"; L = lines_of(f); k = first(L, r"^Gloss \(CC's")
    L[k] = L[k] + " planted"; f.write_text("\n".join(L), encoding="utf-8"); c2(REPO / "docs/plan/STANDING_RULES.md", f, changed=[k])
    git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", "planted", cwd=c)
    control("regen_gloss", "regeneration", k_regen_gloss.plant, " planted", repo=c)
# ---- the close directory's references
def diffs_pick():
    """the first diff_*since_*.txt of the close directory, by name, whose read equals today's (graph bars aside, as the script compares)"""
    norm = lambda X: [re.sub(r"\s*\|\s*(\d+|Bin[^|]*)\s*[+-]*$", r" | \1", l.strip()) for l in X if l.strip()]
    for f in sorted(CLOSE.glob("diff_*since_*.txt")):
        L = lines_of(f); m = re.match(r"# git diff --stat (\S+) HEAD -- (.+?), at ", L[0])
        if m and norm(L[1:]) == norm(git("diff", "--stat", m.group(1), "HEAD", "--", *m.group(2).split(), cwd=REPO).rstrip("\n").split("\n")): return f.name, m.group(1)
    raise AssertionError("no diff file of the close directory equals today's read")
@ctl("diffs", "one count of a diff file of the close directory, one that equals today's read, changed by one")
def k_diffs():
    name, rev = diffs_pick(); bump = lambda l: re.sub(r"\|(\s*)(\d+)", lambda m: f"|{m.group(1)}{int(m.group(2)) + 1}", l, count=1)
    control("diffs", "diffs", k_diffs.plant + f" ({name})", f"| source {CLOSE.name}/{name} |",
            close_edit=lambda d: edit_line(d, name, lambda L: first(L[1:], r"\|\s*\d+") + 1, bump))
def codebook_plant(d): edit_line(d, "codebook_spec_sha256.txt", lambda L: first(L, r"^[0-9a-f]{64}\s"), lambda l: zero8(l.split()[0]) + l[64:])
@ctl("codebook_spec", "one sha256 of codebook_spec_sha256.txt changed")
def k_codebook_spec():
    p = next(l.split()[1] for l in lines_of(CLOSE / "codebook_spec_sha256.txt") if l.strip())
    control("codebook_spec", "codebook_spec", k_codebook_spec.plant, f"expected sha256 {p} ", close_edit=codebook_plant)
@ctl("fingerprint", "a copy of the record with one table's sha256 changed (no database written)")
def k_fingerprint():
    fp_rec = re.search(r"compared against (\S+)", (CLOSE / "fingerprint_close.txt").read_text()).group(1); fpj = json.loads((REPO / fp_rec).read_text())
    k0 = sorted(fpj["tables"])[0]; fpj["tables"][k0]["sha256"] = "0" * 64; fpc = W / "fingerprint_record_planted.json"; fpc.write_text(json.dumps(fpj, indent=1))
    control("fingerprint", "fingerprint", k_fingerprint.plant + f" (table {k0})", f"expected --compare {fpc} ",
            close_edit=lambda d: edit_line(d, "fingerprint_close.txt", lambda L: first(L, re.escape(f"compared against {fp_rec}")), lambda l: l.replace(f"compared against {fp_rec}", f"compared against {fpc}")))
@ctl("dbchecks", "one line inserted at the head of dbchecks_close.txt")
def k_dbchecks():
    def plant(d):
        f = d / "dbchecks_close.txt"; f.write_text("planted\n" + f.read_text()); c2(CLOSE / "dbchecks_close.txt", f, inserted=(0, 1))
    control("dbchecks", "dbchecks", k_dbchecks.plant, "expected 12f_repro/dbchecks.py output byte-equal (R711(c)) ", close_edit=plant)
@ctl("pins", "pin_tuples_close.json with one character changed")
def k_pins(): control("pins", "pins", k_pins.plant, "expected 12l_U04/pin_tuples.py output byte-equal ",
                      close_edit=lambda d: edit_line(d, "pin_tuples_close.json", lambda L: first(L, r"\{"), lambda l: l.replace("{", "{ ", 1)))
@ctl("retention", "one retention line's sha256 changed")
def k_retention(): control("retention", "retention", k_retention.plant, "expected MATCH / MISMATCH by file sha256, none opened ",
                           close_edit=lambda d: edit_line(d, "retention_close.txt", lambda L: next(i for i, l in enumerate(L) if not l.startswith("#") and " MATCH" in l), lambda l: zero8(l.split()[0]) + l[len(l.split()[0]):]))
@ctl("probe_scratch", "a copy of the probe index with one request's hash changed")
def k_probe_scratch():
    pidx = json.loads((REPO / P["probe_index"]).read_text()); k1 = sorted(pidx)[0]
    pidx[k1]["full_request_file_sha256"] = "0" * 64; pc = W / "requests_index_planted.json"; pc.write_text(json.dumps(pidx))
    control("probe_scratch", "probe_scratch", k_probe_scratch.plant + f" ({k1})", "expected requests equal / indexed ", vals_change=paths(lambda v: {"probe_index": str(pc)}))
@ctl("stage", "the stage line names one more entry")
def k_stage():
    st = re.search(r"^# (~/\S+/stage/): (.+)$", (CLOSE / "retention_close.txt").read_text(), re.M).group(1)
    control("stage", "stage", k_stage.plant, f"expected {st} entries ", close_edit=lambda d: edit_line(d, "retention_close.txt", lambda L: first(L, r"^# ~/\S+/stage/: "), lambda l: l + ", PLANTED.txt"))
@ctl("held_files", "one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content)")
def k_held_files():
    row = next(l for l in lines_of(CLOSE / "held_files_close.txt") if not l.startswith("#") and l.count(" | ") == 4).split(" | ")
    def ch(l): c = l.split(" | "); c[2] = zero8(c[2]); return " | ".join(c)
    control("held_files", "held_files", k_held_files.plant, f"expected {row[1]} sha256 / bytes / lines ",
            close_edit=lambda d: edit_line(d, "held_files_close.txt", lambda L: next(i for i, l in enumerate(L) if not l.startswith("#") and l.count(" | ") == 4), ch))
@ctl("clones", "the scratch root pointed at an empty directory")
def k_clones():
    (W / "empty_scratch").mkdir()
    control("clones", "clones", k_clones.plant, "clones the expected-values block names, present [] ", vals_change=paths(lambda v: {"scratch": str(W / "empty_scratch")}))
# ---- leftovers: one planted process, stopped by its pid
PROC = []
def start(): PROC.append(subprocess.Popen(["bash", "-c", f"exec -a 'sl1-control-sleep {REPO}' sleep 300"], cwd=W))
@ctl("leftovers", "a process started after the baseline, its argv naming the repository; stopped by its pid after the run")
def k_leftovers_process():
    try:
        control("leftovers_process", "leftovers", k_leftovers_process.plant, "sl1-control-sleep", before_plant=start)
    finally:
        for p_ in PROC:
            os.kill(p_.pid, signal.SIGTERM); p_.wait()
            if rows and rows[-1][2] == "leftovers_process": rows[-1] = rows[-1][:3] + (rows[-1][3] + f" (pid {p_.pid}, stopped: rc {p_.returncode})",) + rows[-1][4:]
@ctl("leftovers", "a gate-* unit file in a copy of the transient-unit directory")
def k_leftovers_unit():
    TU = W / "transient_planted"; TU.mkdir(); (TU / "gate-sl1_control.service").write_text("# planted\n")
    control("leftovers_unit", "leftovers", k_leftovers_unit.plant, "gate-sl1_control.service", vals_change=paths(lambda v: {"transient": str(TU)}))
# ---- the jobs: the fixture's last read of each kind moved one read back (C3), so the script reads that day again
def ref_file(d, pat): return sorted(d.glob(pat))[-1]
@ctl("nightly", "the expected-nightly file's collection count changed by one (the last nightly read moved one read back)")
def k_nightly_collection():
    def plant(d):
        f = ref_file(d, "expected_nightly_*.md")
        edit_line(d, f.name, lambda L: first(L, r"^\| Collection line \| "), lambda l: re.sub(r"`([^`\d]*)(\d+)", lambda m: f"`{m.group(1)}{int(m.group(2)) + 1}", l, count=1))
    control("nightly_collection", "nightly", k_nightly_collection.plant, f"expected {again_iso('nightly')} collection line ", setup=day_setup, close_edit=plant)
@ctl("nightly", "one id of the collected-ids reference changed (one only-nightly, one only-ref)")
def k_nightly_ids():
    def plant(d): f = ref_file(d, "collected_ids_*.txt"); edit_line(d, f.name, lambda L: 0, lambda l: l + "_planted")
    control("nightly_ids", "nightly", k_nightly_ids.plant + f" ({ref_file(CLOSE, 'collected_ids_*.txt').name})", f"expected {again_iso('nightly')} ids against ", setup=day_setup, close_edit=plant)
@ctl("nightly", "a copy of the re-read day's nightly log with its exit-code line changed")
def k_nightly_exit():
    d0 = again_day("nightly"); NL = W / "nightly_logs"; NL.mkdir(); src = REPO / P["nightly_logs"]
    for x in (f"nightly_test_{d0}.log", f"nightly_durations_{d0}.txt"): shutil.copy2(src / x, NL / x)
    f = NL / f"nightly_test_{d0}.log"; L = lines_of(f); k = max(i for i, l in enumerate(L) if l.strip())
    L[k] = re.sub(r"(\d+)(\s*)$", lambda m: f"{int(m.group(1)) + 1}{m.group(2)}", L[k]); f.write_text("\n".join(L), encoding="utf-8"); c2(src / f.name, f, changed=[k])
    control("nightly_exit", "nightly", k_nightly_exit.plant + f" ({d0})", f"expected {again_iso('nightly')} exit-code line last ", setup=day_setup, vals_change=paths(lambda v: {"nightly_logs": str(NL)}))
@ctl("nightly", "the close's engine HEAD named as a commit whose engine tree differs, found from the close directory's own diff files (last read moved back)")
def k_nightly_tree():
    ef = sorted(CLOSE.glob("diff_engine_since_*.txt"))[0]; base = re.search(r"HEAD ([0-9a-f]{40})", lines_of(ef)[0]).group(1)
    revs = [m.group(1) for f in sorted(CLOSE.glob("diff_*since_*.txt")) if (m := re.match(r"# git diff --stat (\S+) HEAD", lines_of(f)[0]))]
    other = next((git("rev-parse", r_, cwd=REPO).strip() for r_ in revs if subprocess.run(["git", "-C", str(REPO), "diff", "--quiet", r_, base, "--", *ENGINE_PATHS]).returncode == 1), None)
    if not other: raise AssertionError("no commit named by the close directory's diff files has an engine tree other than the close's")
    control("nightly_tree", "nightly", k_nightly_tree.plant + f" ({other[:7]})", f"expected {again_iso('nightly')} engine tree of the HEAD it ran on ", setup=day_setup,
            close_edit=lambda d: edit_line(d, ef.name, lambda L: 0, lambda l: l.replace(f"HEAD {base}", f"HEAD {other}")))
def health_copy(name, change, inserted=False):
    d0 = again_day("health_job"); HL = W / name; HL.mkdir(); src = Path(P["health_logs"]).expanduser() / f"ollama_health_{d0}.log"; f = HL / src.name; shutil.copy2(src, f)
    L = lines_of(f)
    if inserted: k = len(L) - 1 if L[-1] == "" else len(L); L.insert(k, change); f.write_text("\n".join(L), encoding="utf-8"); c2(src, f, inserted=(k, 1))
    else: k = first(L, r"^Mode: \w+"); L[k] = change(L[k]); f.write_text("\n".join(L), encoding="utf-8"); c2(src, f, changed=[k])
    return HL
@ctl("health", "a copy of the re-read day's health log with its mode line changed to the other mode")
def k_health_mode():
    HL = health_copy("health_logs", lambda l: re.sub(r"^Mode: (\w+)", lambda m: "Mode: " + ("full" if m.group(1) == "light" else "light"), l))
    D = again_iso("health_job")
    control("health_mode", "health", k_health_mode.plant, f"expected {D} mode (by UTC day, R870(b) C) ", setup=day_setup, vals_change=paths(lambda v: {"health_logs": str(HL)}))
@ctl("health", "a FAIL line added to a copy of the re-read day's health log")
def k_health_fail():
    HL = health_copy("health_logs_fail", "planted FAIL line", inserted=True); D = again_iso("health_job")
    control("health_fail", "health", k_health_fail.plant, f"expected {D} FAIL / TIMEOUT / ALERT lines 0 ", setup=day_setup, vals_change=paths(lambda v: {"health_logs": str(HL)}))
# ---- R871(b)(i): the primer.md classing, on a claude-config clone (a scratch repository built for it, never the real one)
def custom(name, check, plant, fn):
    global n; n += 1
    ok, line, base = fn()
    rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))
def cc_classing():
    ll, first_plus = lane_file()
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
    bl = [l for l in out0.splitlines() if l.startswith(("DIFF claude_config |", "READING claude_config |"))]
    return ok, line, f"baseline rc {rc0}: " + (" // ".join(bl) if bl else (out0.strip().splitlines()[-1] if out0.strip() else ""))
@ctl("claude_config", "two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i))")
def k_cc_primer_classing(): custom("cc_primer_classing", "claude_config", k_cc_primer_classing.plant, cc_classing)
# ---- R871(b)(ii): the Ollama tag set, against a GET-only stub in this process (127.0.0.1, an ephemeral port), never the real server
import http.server, threading
def reads(): RD = lines_of(CLOSE / "ollama_reads.txt"); return lambda ep: json.loads(RD[RD.index(next(l for l in RD if l.endswith(ep))) + 1])
def stub(models, version):
    class H(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            body = {"/api/tags": {"models": [{"name": k, "digest": v} for k, v in models.items()]}, "/api/version": version, "/api/ps": {"models": []}}.get(self.path)
            self.send_response(200 if body is not None else 404); self.end_headers(); self.wfile.write(json.dumps(body or {}).encode())
        def log_message(self, *x): pass
    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start(); return srv
def ollama_tags():
    rd = reads(); LANE_TAGS = rd("/api/tags"); VERSION = rd("/api/version")
    extra = {f"planted-extra-{i:02d}:latest": f"{i:064x}" for i in range(15)}
    s1 = stub({**LANE_TAGS, **extra}, VERSION); h1 = f"http://127.0.0.1:{s1.server_address[1]}"
    rc0, out0, _ = run("ollama_tags_base", "ollama", fixture("ollama_tags_base"), values("ollama_tags_base"))
    rc, out, rec = run("ollama_tags", "ollama", fixture("ollama_tags"), values("ollama_tags", lambda v: v.update({"paths": {"ollama_host": h1}})))
    s1.shutdown(); s1.server_close()
    tagline = [l for l in out.splitlines() if l.startswith(("READING ollama", "DIFF ollama")) and "planted-extra" in l]
    names = sorted(LANE_TAGS); m_changed, m_gone = names[0], names[1]
    bad = {k: v for k, v in LANE_TAGS.items() if k != m_gone}; bad[m_changed] = "0" * 64
    s2 = stub({**bad, **extra}, VERSION); h2 = f"http://127.0.0.1:{s2.server_address[1]}"
    rc2, out2, _ = run("ollama_tags_bad", "ollama", fixture("ollama_tags_bad"), values("ollama_tags_bad", lambda v: v.update({"paths": {"ollama_host": h2}})))
    s2.shutdown(); s2.server_close()
    d1 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_changed} ")]
    d2 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_gone} ") and l.endswith("found None")]
    ok = not tagline and bool(d1) and bool(d2)
    line = (f"(a) {len(LANE_TAGS)} lane models + {len(extra)} other tags: lines naming the tag set {len(tagline)}" + (f" ({tagline[0][:90]}…)" if tagline else "")
            + f"; (b) {m_changed} digest changed: {'DIFF' if d1 else 'none'}; {m_gone} removed: {'DIFF, found None' if d2 else 'none'}")
    bl = [l for l in out0.splitlines() if l.startswith(("DIFF ollama |", "READING ollama |"))]
    return ok, line, f"baseline (the real server) rc {rc0}: " + (" // ".join(bl) if bl else (out0.strip().splitlines()[-1] if out0.strip() else ""))
@ctl("ollama", "a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii))")
def k_ollama_tags(): custom("ollama_tags", "ollama", k_ollama_tags.plant, ollama_tags)
# ---- Ollama, host, readings
def json_line(ep, change):
    def ed(d):
        edit_line(d, "ollama_reads.txt", lambda L: L.index(next(l for l in L if l.endswith(ep))) + 1, lambda l: json.dumps(change(json.loads(l))))
    return ed
@ctl("ollama", "one digest in ollama_reads.txt changed")
def k_ollama_digest():
    nm = sorted(reads()("/api/tags"))[0]
    control("ollama_digest", "ollama", k_ollama_digest.plant + f" ({nm})", f"expected digest {nm} ", close_edit=json_line("/api/tags", lambda j: {**j, nm: zero8(j[nm])}))
@ctl("ollama", "the version in ollama_reads.txt changed")
def k_ollama_version():
    nv = reads()("/api/version")["version"] + "-planted"
    control("ollama_version", "ollama", k_ollama_version.plant, f"expected version {nv!r} ", close_edit=json_line("/api/version", lambda j: {**j, "version": nv}))
@ctl("ollama", "NRestarts in host_state_close.txt changed by one")
def k_ollama_nrestarts():
    nr = int(re.search(r"^NRestarts=(\d+)", (CLOSE / "host_state_close.txt").read_text(), re.M).group(1)) + 1
    control("ollama_nrestarts", "ollama", k_ollama_nrestarts.plant, f"expected NRestarts '{nr}' ", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"^NRestarts=\d+$"), lambda l: f"NRestarts={nr}"))
@ctl("host", "the kernel release in host_state_close.txt changed")
def k_host_uname(): control("host_uname", "host", k_host_uname.plant, "expected uname -r 'planted-", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"^uname -r: "), lambda l: l.replace("uname -r: ", "uname -r: planted-", 1)))
@ctl("crontab", "the health job's crontab line in host_state_close.txt changed (its minute field moved by one)")
def k_crontab():
    def ch(l):
        i = l.index("health job crontab line: ") + len("health job crontab line: "); f = l[i:].split(" ", 1); return l[:i] + str((int(f[0]) + 1) % 60) + " " + f[1]
    control("crontab", "crontab", k_crontab.plant, "expected the health job's crontab line ", close_edit=lambda d: edit_line(d, "host_state_close.txt", lambda L: first(L, r"health job crontab line: \d+ "), ch))
TR = W / "transient"; TR.mkdir()
@ctl("temp_root", "temp_root_close.txt with one directory's name changed (a reading: printed as changed)")
def k_temp_root():
    def ch(l): m = re.search(r" (pytest-\w+)(?: ->|$)", l); return l[:m.start(1)] + "pytest-planted" + l[m.end(1):]
    control("temp_root", "temp_root", k_temp_root.plant, "pytest-planted", kind="READING",
            close_edit=lambda d: edit_line(d, "temp_root_close.txt", lambda L: first(L, r" (pytest-\w+)(?: ->|$)"), ch))
# ---- record-only checks: no expected value exists; the control is that each writes its record line
def record_only(chk):
    global n; n += 1; rc, out, rec = run(f"record_{chk}", chk, fixture(f"record_{chk}"), values(f"record_{chk}"))
    line = next((l for l in Path(rec).read_text().splitlines() if l.startswith(f"RECORD {chk} |")), "")
    shown = line.split(": [")[0] + (" (the names in the record only: another lane's entry is counted, not named)" if ": [" in line else "")
    rows.append((n, chk, f"record_{chk}", "none: a record-only reading (no expected value to plant)", shown[:200], f"rc {rc}", "RECORD" if line and rc == 0 else "UNPROVEN"))
@ctl("scratch_listing", "none: a record-only reading (no expected value to plant)")
def k_record_scratch_listing(): record_only("scratch_listing")
@ctl("snapshot_timer", "none: a record-only reading (no expected value to plant)")
def k_record_snapshot_timer(): record_only("snapshot_timer")
# ---- exit codes, the exception, the record's place
@ctl("(exit 2)", "--values names a missing file")
def k_exit2():
    global n; n += 1; (W / "exit2").mkdir(); rc, out, _ = run("exit2", "plan", CLOSE, W / "no_such_values.json")
    rows.append((n, "(exit 2)", "exit2", "--values names a missing file", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and "--values" in out and "missing" in out else "UNPROVEN"))
@ctl("(exit 2)", "--record outside ~/scratch")
def k_exit2_record():
    global n; n += 1; rc, out, _ = run("exit2_record", "plan", CLOSE, values("exit2_record"), record=Path("/tmp/sl1_control_record_outside.txt"))
    rows.append((n, "(exit 2)", "exit2_record", "--record outside ~/scratch", out.strip().splitlines()[0], f"rc {rc}", "PASS" if rc == 2 and not Path("/tmp/sl1_control_record_outside.txt").exists() else "UNPROVEN"))
@ctl("(exit 3)", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan")
def k_exit3():
    global n; n += 1; rc, out, rec = run("exit3", "plan", fixture("exit3"), values("exit3"), env={"SL1_CONTROLS": "1", "SL1_CONTROL_CRASH": "plan"})
    tb = "Traceback" in Path(rec).read_text(); rows.append((n, "(exit 3)", "exit3", "a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan", out.strip().splitlines()[-1], f"rc {rc}; traceback in the record {tb}", "PASS" if rc == 3 and tb and "CRASH" in out else "UNPROVEN"))
@ctl("(exit 3)", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash")
def k_exit3_one_flag():
    global n; n += 1; rc, out, rec = run("exit3_one_flag", "plan", fixture("exit3_one_flag"), values("exit3_one_flag"), env={"SL1_CONTROL_CRASH": "plan"})
    rows.append((n, "(exit 3)", "exit3_one_flag", "SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash", out.strip().splitlines()[-1], f"rc {rc}", "PASS" if rc != 3 else "UNPROVEN"))
@ctl("(exceptions)", "the codebook_spec plant, excused in the values file")
def k_excused():
    global n; n += 1; rc, out, rec = run("excused", "codebook_spec", fixture("excused", codebook_plant),
                                       values("excused", lambda v: v.update({"exceptions": [{"check": "codebook_spec", "reason": "control: an excused difference"}]})))
    rows.append((n, "(exceptions)", "excused", "the codebook_spec plant, excused in the values file", next((l for l in out.splitlines() if l.startswith("EXCUSED")), out.strip()), f"rc {rc}",
                 "PASS" if rc == 0 and out.startswith("EXCUSED codebook_spec") else "UNPROVEN"))
OLD = [k_values_ruling, k_values_band, k_values_block, k_repo_head, k_repo_untracked, k_repo_engine_commit, k_cc_lane_line, k_cc_row_gone, k_plan_line, k_rules_ids,
       k_regen_gloss, k_diffs, k_codebook_spec, k_fingerprint, k_dbchecks, k_pins, k_retention, k_probe_scratch, k_stage, k_held_files, k_clones,
       k_leftovers_process, k_leftovers_unit, k_nightly_collection, k_nightly_ids, k_nightly_exit, k_nightly_tree, k_health_mode, k_health_fail,
       k_cc_primer_classing, k_ollama_tags, k_ollama_digest, k_ollama_version, k_ollama_nrestarts, k_host_uname, k_crontab, k_temp_root,
       k_record_scratch_listing, k_record_snapshot_timer, k_exit2, k_exit2_record, k_exit3, k_exit3_one_flag, k_excused]
if a.part in ("all", "old"):
    for k in OLD: guarded(k)
# ---- the new controls (12aq-SL1FIX 3a), then the "never" scan of the script and of checklib.py beside it, and the table
if a.part in ("all", "new"): new_controls()
finish()

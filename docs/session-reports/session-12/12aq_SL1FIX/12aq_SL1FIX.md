# 12aq-SL1FIX — sl1_check.py reads each nightly against the reference whose engine tree it ran on (R877(c)), and reads its two diffs through checklib's reader (R878(b), step 1); not adopted

Two faults of `docs/session-reports/tools/sl1_check.py` are fixed before J's second run. Each fix is proved by a new control that fails on the script at `9a66262` and passes on the fixed script:

1. **The expected-nightly file (R877(c)).** The script read every nightly after the close directory's last read against that directory's one expected-nightly file and id list. It now reads each nightly against the first reference directory whose engine tree is the tree of the HEAD the nightly ran on. The reference directories are `--close-dir`, then each new `--nightly-ref`. A nightly that matches none of them prints one difference and nothing more.
2. **The diff filter (R878(b), step 1).** `c_claude_config` read two diffs with `l[:1] in "+-" and l[:3] not in ("+++", "---")` over `.splitlines()`. That filter drops a removed line that begins with two hyphens and an added line that begins with two plus signs. Both reads now go through `checklib.read_diff`, a new tools file, which reads the lines a hunk holds from the counts in its header.

The script is still not adopted (R870(c)). Every other file in `tools/` is unchanged, and so are the plan and the three rules files.

| File | sha256 at `9a66262` | sha256 now |
| --- | --- | --- |
| `sl1_check.py` | `86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b` | `6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162` |
| `sl1_check_controls.py` | `7c202801454c0ef2abe37ebcc5042f70f7f8f514e68a9524ceb352a3b304f513` | `898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da` |
| `checklib.py` | (new) | `2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1` |
| `checklib_controls.py` | (new) | `acaf75f5fc316cabf6dbb1e9f16de9a1538a8784f79377c2c71959e07cfe8ac4` |

## The reader (step 2)

**2a, the cases first.** `checklib_controls.py` builds seven cases, each a staged change in its own scratch repository, and reads each at `-U0` and at git's default width. The table below is its run before `checklib.py` existed, so the reader's column reads "not built". **I2 held on the box.** In case (ii), git's numstat counts two removed lines that begin with two hyphens, and F2 and F3 each return neither. F1 differs from numstat in every row, because it counts the `---`/`+++` file headers and the empty string that ends the split text.

```
# checklib.py diff-reader controls (12aq-SL1FIX 2a/2c); checklib.py sha256 not built; git 2.43.0
case | width | numstat (added, removed) | F1 returns | F2 returns (removed) | F3 returns | reader
i_one_line_replaced | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | not built
i_one_line_replaced | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | not built
ii_removed_two_hyphens | -U0 | +0 -2 | 5 incl. the empty string DIFFERS | -0 [] DIFFERS | +0 -0 DIFFERS | not built
ii_removed_two_hyphens | default | +0 -2 | 5 incl. the empty string DIFFERS | -0 [] DIFFERS | +0 -0 DIFFERS | not built
iii_added_two_plus | -U0 | +2 -0 | 5 incl. the empty string DIFFERS | -0 [] | +0 -0 DIFFERS | not built
iii_added_two_plus | default | +2 -0 | 5 incl. the empty string DIFFERS | -0 [] | +0 -0 DIFFERS | not built
iv_empty_lines | -U0 | +2 -1 | 6 incl. the empty string DIFFERS | -1 [''] | +2 -1 | not built
iv_empty_lines | default | +2 -1 | 6 incl. the empty string DIFFERS | -1 [''] | +2 -1 | not built
v_no_newline_at_end | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | not built
v_no_newline_at_end | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | not built
vi_two_files | -U0 | +2 -1 | 8 incl. the empty string DIFFERS | -1 ['b'] | +2 -1 | not built
vi_two_files | default | +2 -1 | 8 incl. the empty string DIFFERS | -1 ['b'] | +2 -1 | not built
vii_one_hyphen_one_plus | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['-'] | +1 -1 | not built
vii_one_hyphen_one_plus | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['-'] | +1 -1 | not built

filters differing from numstat, cases × widths of 14: F1 14, F2 2, F3 4

refusal | outcome
binary, 'Binary files … differ' | not built
binary, --binary 'GIT binary patch' | not built
combined (git show --cc of a merge) | not built
a hunk one line fewer than its header | not built
a hunk one line more than its header | not built
a hunk header with its body cut off at the end of the text | not built

checklib controls: DO NOT HOLD
```

**2b, the contract as built.** `checklib.read_diff(text)` returns one `FileDiff(path, removed, added)` for each file, in order:
- **Lines.** Each line is given without its sign. Which lines a hunk holds is decided by the counts in its `@@ -a,b +c,d @@` header. `\ No newline at end of file` is not a line. The text is split on `"\n"` only.
- **What comes before the first file.** Everything up to the first `diff ` line is skipped.
- **Refusals.** It raises `DiffRefused`, a `ValueError`, naming its reason, for any of these:
  - a binary patch, in either form git prints;
  - a combined diff (`diff --cc` / `diff --combined`, or an `@@@` hunk);
  - a hunk whose lines do not match its header's counts: fewer, more, or cut off by the end of the text;
  - a line after a file's last hunk that is not the next file;
  - a quoted path it cannot decode.
- **Never.** It never returns a partial reading. It runs no command, opens no file, writes nothing, and imports only `re` and `dataclasses`.

**2c.** The committed table, `checklib_controls_12aq_sl1fix.txt`, is the final run. On every case and width the reader's counts equal numstat's and its lines equal the case's. F1, F2 and F3 each differ from numstat on at least one case: 14, 2 and 4 of 14 rows. Every refusal raises. Exit 0.

```
# checklib.py diff-reader controls (12aq-SL1FIX 2a/2c); checklib.py sha256 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; git 2.43.0
case | width | numstat (added, removed) | F1 returns | F2 returns (removed) | F3 returns | reader
i_one_line_replaced | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | f.txt -1 +1 ['b']/['B'] EQUAL
i_one_line_replaced | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | f.txt -1 +1 ['b']/['B'] EQUAL
ii_removed_two_hyphens | -U0 | +0 -2 | 5 incl. the empty string DIFFERS | -0 [] DIFFERS | +0 -0 DIFFERS | f.txt -2 +0 ['--flag', '---']/[] EQUAL
ii_removed_two_hyphens | default | +0 -2 | 5 incl. the empty string DIFFERS | -0 [] DIFFERS | +0 -0 DIFFERS | f.txt -2 +0 ['--flag', '---']/[] EQUAL
iii_added_two_plus | -U0 | +2 -0 | 5 incl. the empty string DIFFERS | -0 [] | +0 -0 DIFFERS | f.txt -0 +2 []/['++a', '+++'] EQUAL
iii_added_two_plus | default | +2 -0 | 5 incl. the empty string DIFFERS | -0 [] | +0 -0 DIFFERS | f.txt -0 +2 []/['++a', '+++'] EQUAL
iv_empty_lines | -U0 | +2 -1 | 6 incl. the empty string DIFFERS | -1 [''] | +2 -1 | f.txt -1 +2 ['']/['', ''] EQUAL
iv_empty_lines | default | +2 -1 | 6 incl. the empty string DIFFERS | -1 [''] | +2 -1 | f.txt -1 +2 ['']/['', ''] EQUAL
v_no_newline_at_end | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | f.txt -1 +1 ['b']/['c'] EQUAL
v_no_newline_at_end | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['b'] | +1 -1 | f.txt -1 +1 ['b']/['c'] EQUAL
vi_two_files | -U0 | +2 -1 | 8 incl. the empty string DIFFERS | -1 ['b'] | +2 -1 | f.txt -1 +1 ['b']/['B']; g.txt -0 +1 []/['3'] EQUAL
vi_two_files | default | +2 -1 | 8 incl. the empty string DIFFERS | -1 ['b'] | +2 -1 | f.txt -1 +1 ['b']/['B']; g.txt -0 +1 []/['3'] EQUAL
vii_one_hyphen_one_plus | -U0 | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['-'] | +1 -1 | f.txt -1 +1 ['-']/['+'] EQUAL
vii_one_hyphen_one_plus | default | +1 -1 | 5 incl. the empty string DIFFERS | -1 ['-'] | +1 -1 | f.txt -1 +1 ['-']/['+'] EQUAL

filters differing from numstat, cases × widths of 14: F1 14, F2 2, F3 4

refusal | outcome
binary, 'Binary files … differ' | refused: a binary patch at line 3: 'Binary files a/b.bin and b/b.bin differ' | PASS
binary, --binary 'GIT binary patch' | refused: a binary patch at line 3: 'GIT binary patch' | PASS
combined (git show --cc of a merge) | refused: a combined diff at line 1: 'diff --cc f.txt' | PASS
a hunk one line fewer than its header | refused: the hunk at line 5 does not hold the lines its header counts: line 10 is '' with 0 old and 1 new to come | PASS
a hunk one line more than its header (default width) | refused: the hunk at line 5 does not hold the lines its header counts: line 11 is ' c' with 1 old and 0 new to come | PASS
a hunk one line more than its header (-U0, after its last line) | refused: the hunk at line 5 has more lines than its header says: line 9 is '+planted' | PASS
a hunk header with its body cut off at the end of the text | refused: the hunk at line 5 has fewer lines than its header says (text ends) | PASS

checklib controls: HOLD
```

## The script (step 3)

**3a, the new controls first.** Six controls were added to `sl1_check_controls.py`. They run on their own with `--part new`; this is CC's choice of selection argument (departure 1). On the unfixed script they fail as I3 predicts:
- **N1, L1 and L2 fail on behaviour.** N1 prints four lines for 2026-12-18 against 12ao_close's files and no C3 line. L1 prints no ledger difference. L2 classes the commit that removes the `--` lane line as another lane's primer change.
- **N2, N3 and N4 fail on the missing name** (R746(d)). The unfixed script ends with `sl1_check.py: error: unrecognized arguments: --nightly-ref docs/session-reports/session-12/12ap_close` (rc 2).

All six pass on the fixed script. The diff of `sl1_check_controls.py` against `9a66262`, whole:

```diff
diff --git a/docs/session-reports/tools/sl1_check_controls.py b/docs/session-reports/tools/sl1_check_controls.py
index b316f59..2698002 100755
--- a/docs/session-reports/tools/sl1_check_controls.py
+++ b/docs/session-reports/tools/sl1_check_controls.py
@@ -20,6 +20,8 @@ from pathlib import Path
 
 ap = argparse.ArgumentParser()
 for k in ("--script", "--values", "--close-dir", "--work"): ap.add_argument(k, required=True)
+ap.add_argument("--nightly-ref", help="a reference directory (12aq-SL1FIX T2) on another engine tree than --close-dir's, for the new nightly controls")
+ap.add_argument("--part", choices=("all", "new"), default="all", help="new: only the 12aq-SL1FIX controls, then the scan (3a)")
 a = ap.parse_args()
 REPO = Path.cwd().resolve(); S = Path(a.script).resolve(); CLOSE = Path(a.close_dir).resolve(); W = Path(a.work).expanduser().resolve()
 assert str(W).startswith(str(Path.home() / "scratch") + "/") and (not W.exists() or not any(W.iterdir())), "--work must be an empty directory under ~/scratch"
@@ -46,9 +48,9 @@ def values(name, change=None):
     p = W / name / "values.json"; p.parent.mkdir(parents=True, exist_ok=True); p.write_text(json.dumps(v, indent=1), encoding="utf-8"); return p
 
 
-def run(name, check, close, vals, repo=REPO, env=None, record=None):
+def run(name, check, close, vals, repo=REPO, env=None, record=None, extra=()):
     rec = record or (W / name / f"record_{check}.txt")
-    r = subprocess.run([sys.executable, "-I", "-B", str(S), "--repo", str(repo), "--close-dir", str(close), "--values", str(vals), "--record", str(rec), "--only", check],
+    r = subprocess.run([sys.executable, "-I", "-B", str(S), "--repo", str(repo), "--close-dir", str(close), "--values", str(vals), "--record", str(rec), "--only", check, *extra],
                        capture_output=True, text=True, env={**os.environ, **(env or {})})
     return r.returncode, r.stdout, rec
 
@@ -81,6 +83,205 @@ def clone(name, src):
     d = W / name / "clone"; d.parent.mkdir(parents=True, exist_ok=True); git("clone", "-q", str(src), str(d), cwd=W); return d
 
 
+# ---- 12aq-SL1FIX 3a: the new controls (R877(c) and R878(b) step 1). Each builds its fixtures under --work from this file's arguments and the files it
+# reads; none holds a date, count, hash or file name of one close directory as a literal (R742(b)). They run alone with --part new.
+ENGINE_PATHS = ["engine", "tests", "scripts", "analysis", "review_specs"]
+NREF = Path(a.nightly_ref).resolve() if a.nightly_ref else None
+
+
+def rgit(*x):
+    """a read in the repository (GIT_OPTIONAL_LOCKS=0); its return code is kept"""
+    return subprocess.run(["git", "-C", str(REPO), *x], capture_output=True, text=True, env=ENV)
+
+
+def new_row(name, check, plant, fn):
+    global n; n += 1
+    try: ok, line, base = fn()
+    except Exception as e: ok, line, base = False, f"control could not be built: {type(e).__name__}: {str(e)[:200]}", "-"
+    rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))
+
+
+def newest(d, pat): return sorted(d.glob(pat))[-1]
+
+
+def dir_base(d):
+    m = re.search(r"HEAD ([0-9a-f]{40})", sorted(d.glob("diff_engine_since_*.txt"))[0].read_text(encoding="utf-8").split("\n")[0]); return m.group(1)
+
+
+def ran_on(log):
+    """the HEAD a nightly ran on, as the script finds it: the log's Run line and the reflog"""
+    import datetime as dt
+    m = re.search(r"^Run: (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) UTC", log.read_text(encoding="utf-8", errors="replace"), re.M)
+    if not m: return None
+    t0 = dt.datetime.fromisoformat(m.group(1))
+    for x in rgit("reflog", "--date=iso-strict", "--format=%H %gd").stdout.split("\n"):
+        if "{" in x and dt.datetime.fromisoformat(x.split("{")[1].rstrip("}")).astimezone(dt.timezone.utc).replace(tzinfo=None) <= t0: return x.split()[0]
+    return None
+
+
+def same_tree(x, y): return rgit("diff", "--quiet", x, y, "--", *ENGINE_PATHS).returncode == 0
+
+
+def last_read(d): return max(re.findall(r"nightly_(\d{8})\.txt", " ".join(p.name for p in d.iterdir())))
+
+
+def iso(d): return f"{d[:4]}-{d[4:6]}-{d[6:]}"
+
+
+def nightly_case(name, back=False):
+    """a fixture close directory (its last read moved one nightly back when back is set) and a logs directory holding the nightly before or at the
+    close's last read on the close's tree (when back) and the first nightly after it whose engine tree is --nightly-ref's and not the close's"""
+    if NREF is None: raise RuntimeError("no --nightly-ref given")
+    fc = fixture(name); last = last_read(fc); logs = REPO / "logs"; days = sorted(m.group(1) for f in logs.glob("nightly_test_*.log") if (m := re.match(r"nightly_test_(\d{8})\.log$", f.name)))
+    cb, rb = dir_base(CLOSE), dir_base(NREF)
+    d1 = next((d for d in days if d > last and (h := ran_on(logs / f"nightly_test_{d}.log")) and not same_tree(cb, h) and same_tree(rb, h)), None)
+    if not d1: raise RuntimeError(f"no nightly after {last} on --nightly-ref's engine tree and not the close's")
+    keep = [d1]
+    if back:
+        d0 = last; h0 = ran_on(logs / f"nightly_test_{d0}.log")
+        if not (h0 and same_tree(cb, h0)): raise RuntimeError("the close's last-read nightly is not on the close's engine tree")
+        prev = max(d for d in days if d < d0) if any(d < d0 for d in days) else str(int(d0) - 1)
+        (fc / f"nightly_{d0}.txt").rename(fc / f"nightly_{prev}.txt"); keep = [d0, d1]
+    NL = W / name / "logs"; NL.mkdir()
+    for d in keep:
+        for x in (f"nightly_test_{d}.log", f"nightly_durations_{d}.txt"): shutil.copy2(logs / x, NL / x)
+    return fc, NL, keep
+
+
+def nref_copy(name, edit=None):
+    d = W / name / "nightly_ref" / NREF.name; shutil.copytree(NREF, d)
+    if edit: edit(d)
+    return d
+
+
+def per_nightly(out, d): return [l for l in out.splitlines() if f"| expected {iso(d)} " in l]
+
+
+def N1():
+    fc, NL, (d1,) = nightly_case("N1")
+    rc, out, rec = run("N1", "nightly", fc, values("N1", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})))
+    L = per_nightly(out, d1); cnames = (newest(fc, "expected_nightly_*.md").name, newest(fc, "collected_ids_*.txt").name)
+    c3 = [l for l in L if l.startswith("DIFF nightly |") and "equal to a reference directory's" in l and "tried" in l]
+    vs_close = [l for l in L if any(c in l for c in cnames)]
+    ok = len(L) == 1 and len(c3) == 1 and not vs_close
+    return ok, f"{iso(d1)}: lines {len(L)}, C3's {len(c3)}, against {fc.name}'s files {len(vs_close)}" + (f" | {L[0][:220]}" if L else f" | rc {rc}: {out.strip().splitlines()[-1] if out.strip() else ''}"), f"close {fc.name}, no --nightly-ref"
+
+
+def N2():
+    fc, NL, (d0, d1) = nightly_case("N2", back=True); rd = nref_copy("N2")
+    rc, out, rec = run("N2", "nightly", fc, values("N2", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})), extra=["--nightly-ref", str(rd)])
+    R = Path(rec).read_text(encoding="utf-8") if Path(rec).is_file() else ""
+    L0, L1 = per_nightly(out, d0), per_nightly(out, d1)
+    c0 = f"{iso(d0)} read against {fc.name}" in R; c1 = f"{iso(d1)} read against {rd.name}" in R
+    ok = rc in (0, 1) and not L0 and not L1 and c0 and c1
+    return ok, (f"{iso(d0)}: lines {len(L0)}, read against {fc.name} {c0}; {iso(d1)}: lines {len(L1)}, read against {rd.name} {c1}"
+                + f" | rc {rc}: {(out.strip().splitlines() or [''])[-1][:160] if out.strip() else ''}"), f"--nightly-ref {rd.name}"
+
+
+def N3():
+    def edit(d):
+        f = newest(d, "expected_nightly_*.md"); t = f.read_text(encoding="utf-8")
+        m = re.search(r"^\| Collection line \| [^`]*`([^`]+)`", t, re.M); f.write_text(t.replace(f"`{m.group(1)}`", f"`{m.group(1)} planted`", 1), encoding="utf-8")
+    fc, NL, (d0, d1) = nightly_case("N3", back=True); rd = nref_copy("N3", edit); ef = newest(rd, "expected_nightly_*.md").name
+    rc, out, rec = run("N3", "nightly", fc, values("N3", lambda v: v.update({"paths": {"nightly_logs": str(NL)}})), extra=["--nightly-ref", str(rd)])
+    hit = [l for l in per_nightly(out, d1) if l.startswith(f"DIFF nightly | expected {iso(d1)} collection line") and f"source {rd.name}/{ef} |" in l]
+    return bool(hit) and rc == 1, (hit[0] if hit else f"rc {rc}: {out.strip()[:220]}"), f"{rd.name}/{ef}'s collection line changed"
+
+
+def N4():
+    rd = nref_copy("N4"); gone = newest(rd, "collected_ids_*.txt"); gone.unlink(); fc = fixture("N4")
+    rc, out, rec = run("N4", "nightly", fc, values("N4"), extra=["--nightly-ref", str(rd)])
+    hit = [l for l in out.splitlines() if l.startswith("REFUSED") and str(rd) in l and "collected_ids_" in l]
+    return rc == 2 and bool(hit), (hit[0] if hit else f"rc {rc}: {(out.strip() or '(no stdout)')[:120]}"), f"{rd.name} without {gone.name}"
+
+
+def cgit(c, *x): return git("-c", "user.name=control", "-c", "user.email=control@localhost", *x, cwd=c)
+
+
+def L1():
+    def build(name, remove):
+        cc = clone(name, C); led = cc / "PROJECT_LEDGER.md"; t = led.read_text(encoding="utf-8")
+        led.write_text(t + ("" if t.endswith("\n") else "\n") + "-- planted: a line that begins with two hyphens\n", encoding="utf-8"); cgit(cc, "commit", "-q", "-am", "planted setup")
+        L = led.read_text(encoding="utf-8").split("\n"); row = [l for l in L if l.startswith("| 20")][-1].split(" | "); row[3] = "planted"; row = " | ".join(row)
+        if remove: L = [l for l in L if not l.startswith("-- planted")]
+        L.insert(len(L) - 1, row); led.write_text("\n".join(L), encoding="utf-8"); return cc
+    want = "uncommitted ledger change is added rows only"
+    cb = build("L1_base", False); rc0, out0, _ = run("L1_base", "claude_config", fixture("L1_base"), values("L1_base", lambda v: v.update({"paths": {"claude_config": str(cb)}})))
+    cc = build("L1", True); rc, out, _ = run("L1", "claude_config", fixture("L1"), values("L1", lambda v: v.update({"paths": {"claude_config": str(cc)}})))
+    hit = [l for l in out.splitlines() if l.startswith("DIFF claude_config |") and want in l]; base_hit = [l for l in out0.splitlines() if want in l]
+    return bool(hit) and not base_hit, (hit[0] if hit else f"no '{want}' line; rc {rc}"), f"baseline (one row added, nothing removed) rc {rc0}: '{want}' lines {len(base_hit)}"
+
+
+def L2():
+    def build(name, hyphens):
+        fc = fixture(name); ll_ = sorted(fc.glob("lane_line_*.txt"))[0]; LL = ll_.read_text(encoding="utf-8").split("\n")
+        k = next(i for i, l in enumerate(LL) if l.startswith("+")); T = ("--" if hyphens else "") + LL[k][1:]
+        if hyphens: LL[k] = "+" + T; ll_.write_text("\n".join(LL), encoding="utf-8")
+        cc = clone(name, C); pr_ = cc / "primer.md"; P = pr_.read_text(encoding="utf-8").split("\n"); P.insert(1, T); pr_.write_text("\n".join(P), encoding="utf-8")
+        cgit(cc, "commit", "-q", "-am", "planted setup: the lane line in primer.md")
+        P = pr_.read_text(encoding="utf-8").split("\n"); P.remove(T); pr_.write_text("\n".join(P), encoding="utf-8"); cgit(cc, "commit", "-q", "-am", "planted: the lane line removed")
+        return fc, cc, git("rev-parse", "--short=7", "HEAD", cwd=cc).strip()
+    def classed(name, hyphens):
+        fc, cc, B = build(name, hyphens)
+        rc, out, rec = run(name, "claude_config", fc, values(name, lambda v: v.update({"paths": {"claude_config": str(cc)}})))
+        R = Path(rec).read_text(encoding="utf-8"); k = next((l for l in R.splitlines() if l.startswith(f"RECORD claude_config | {B} ")), "")
+        return B, f"{B} this lane's lane-line commit" in R, k
+    B0, ok0, _ = classed("L2_base", False); B, ok, k = classed("L2", True)
+    return ok and ok0, f"{B} classed this lane's lane-line commit {ok} | {k[:200]}", f"baseline (the same line without the two hyphens): {B0} classed this lane's {ok0}"
+
+
+def new_controls():
+    new_row("N1_no_ref", "nightly", "a nightly on --nightly-ref's engine tree, not the close's, read with --close-dir alone", N1)
+    new_row("N2_ref_named", "nightly", "the close's last read moved back one nightly; that nightly (the close's tree) and the next (--nightly-ref's tree), with --nightly-ref named", N2)
+    new_row("N3_ref_value", "nightly", "N2 with the collection line of --nightly-ref's expected-nightly file changed", N3)
+    new_row("N4_ref_missing", "(exit 2)", "--nightly-ref names a copy without its collected_ids_*.txt", N4)
+    new_row("L1_ledger_two_hyphens", "claude_config", "an uncommitted ledger change: one row added, a line beginning with two hyphens removed", L1)
+    new_row("L2_lane_line_two_hyphens", "claude_config", "a lane line beginning with two hyphens, removed from primer.md by a commit", L2)
+
+
+def finish():
+    """the "never" scan of the script's code and of checklib.py beside it (docstrings and comments left out), the table, the exit"""
+    scanned = [S] + ([S.parent / "checklib.py"] if (S.parent / "checklib.py").is_file() else [])
+    hits = []; writes = []; ncode = 0
+    for F in scanned:
+        src = F.read_text(encoding="utf-8"); tree = ast.parse(src); doc = set()
+        for node in ast.walk(tree):
+            if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and node.body and isinstance(node.body[0], ast.Expr) and isinstance(getattr(node.body[0], "value", None), ast.Constant) and isinstance(node.body[0].value.value, str):
+                doc.update(range(node.body[0].lineno, node.body[0].end_lineno + 1))
+        code = {}
+        for tok in tokenize.generate_tokens(io.StringIO(src).readline):
+            if tok.type == tokenize.COMMENT or tok.start[0] in doc: continue
+            code.setdefault(tok.start[0], []).append(tok.string)
+        code = {k: " ".join(v) for k, v in code.items()}; ncode += len(code)
+        hits += [(f"{F.name}: {name}", k, code[k][:120]) for k in sorted(code) for name, f in RULES if f(code[k])]
+        writes += [(f"{F.name} line {k}", code[k][:120]) for k in sorted(code) if re.search(r'write_text|\.open\s*\(|open\s*\([^)]*"w"', code[k])]
+    TAB = ["# sl1_check.py negative controls (12ap-OPENSCRIPT-B 2b/2c; 12aq-SL1FIX 3a/3d); script sha256 " + sha(S)
+           + (f"; checklib.py sha256 {sha(S.parent / 'checklib.py')}" if len(scanned) > 1 else "; no checklib.py beside the script"),
+           "n | check | control | planted difference | line the script printed | baseline | result"]
+    TAB += [" | ".join(str(x) for x in r) for r in rows]
+    TAB += ["", f"never scan of {', '.join(F.name for F in scanned)} ({ncode} code lines; docstrings and comments left out): {len(hits)} hit(s)"] + [f"  HIT {nm} at line {k}: {t}" for nm, k, t in hits]
+    TAB += ["writes in the code scanned, each to the --record path or beside it under ~/scratch (listed, not hits):"] + [f"  {k}: {t}" for k, t in writes]
+    res = [r[-1] for r in rows]
+    TAB += ["", f"controls {len(rows)}: PASS {res.count('PASS')}, RECORD {res.count('RECORD')}, UNPROVEN {res.count('UNPROVEN')}; never-scan hits {len(hits)}"]
+    (W / "controls.txt").write_text("\n".join(TAB) + "\n", encoding="utf-8"); print("\n".join(TAB))
+    sys.exit(0 if not res.count("UNPROVEN") and not hits else 1)
+
+
+WRITE = r"\b(fetch|commit|push|add|checkout|reset|merge|pull|gc|update-ref|tag|stash|rm|mv|clean|apply|am|rebase|cherry-pick|revert|init|clone|prune|repack)\b"
+RULES = [("git write verb", lambda l: re.search(r'(git\s*\(|"git"\s*,)', l) and re.search(r'"' + WRITE[2:-2] + r'"', l)),
+         ("git worktree add", lambda l: '"worktree"' in l and '"add"' in l),
+         ("sqlite connection", lambda l: re.search(r"\bsqlite3\b|\.connect\s*\(", l)),
+         ("review.db outside the fingerprint instrument", lambda l: "review.db" in l and "db_fingerprint" not in l),
+         ("Ollama POST or a body", lambda l: re.search(r'"POST"|method\s*=\s*"(?!GET)|urlopen\s*\([^)]*data\s*=|/api/(generate|chat|pull|create|delete|push|copy|embed)', l)),
+         ("delete", lambda l: re.search(r"\bunlink\b|\brmtree\b|os\s*\.\s*remove\b|\brmdir\b|\.rename\s*\(", l)),
+         ("sudo", lambda l: re.search(r'"sudo"', l)),
+         ("systemctl verb other than show", lambda l: '"systemctl"' in l and '"show"' not in l),
+         ("experiment lock taken", lambda l: re.search(r"\bflock\b|fcntl|lockf", l))]
+C = Path.home() / "claude-config"
+if a.part == "new":
+    new_controls(); finish()
+
+
 # ---- values
 control("values_ruling", "values", "the ruling file's sha256 in the values file changed", "sha256 of", vals_change=lambda v: v["ruling"].update({"sha256": "0" * 64}))
 control("values_band", "values", "the band of record 999–1221 in the values file", "band of record", vals_change=lambda v: v["band"].update({"low": 999}))
@@ -253,33 +454,5 @@ n += 1; rc, out, rec = run("excused", "codebook_spec", fixture("excused", lambda
                            values("excused", lambda v: v.update({"exceptions": [{"check": "codebook_spec", "reason": "control: an excused difference"}]})))
 rows.append((n, "(exceptions)", "excused", "the codebook_spec plant, excused in the values file", next((l for l in out.splitlines() if l.startswith("EXCUSED")), out.strip()), f"rc {rc}",
              "PASS" if rc == 0 and out.startswith("EXCUSED codebook_spec") else "UNPROVEN"))
-# ---- the "never" scan of the script's code: docstrings and comments left out
-src = S.read_text(encoding="utf-8"); tree = ast.parse(src); doc = set()
-for node in ast.walk(tree):
-    if isinstance(node, (ast.Module, ast.FunctionDef, ast.ClassDef)) and node.body and isinstance(node.body[0], ast.Expr) and isinstance(getattr(node.body[0], "value", None), ast.Constant) and isinstance(node.body[0].value.value, str):
-        doc.update(range(node.body[0].lineno, node.body[0].end_lineno + 1))
-code = {}
-for tok in tokenize.generate_tokens(io.StringIO(src).readline):
-    if tok.type == tokenize.COMMENT or tok.start[0] in doc: continue
-    code.setdefault(tok.start[0], []).append(tok.string)
-code = {k: " ".join(v) for k, v in code.items()}
-WRITE = r"\b(fetch|commit|push|add|checkout|reset|merge|pull|gc|update-ref|tag|stash|rm|mv|clean|apply|am|rebase|cherry-pick|revert|init|clone|prune|repack)\b"
-RULES = [("git write verb", lambda l: re.search(r'(git\s*\(|"git"\s*,)', l) and re.search(r'"' + WRITE[2:-2] + r'"', l)),
-         ("git worktree add", lambda l: '"worktree"' in l and '"add"' in l),
-         ("sqlite connection", lambda l: re.search(r"\bsqlite3\b|\.connect\s*\(", l)),
-         ("review.db outside the fingerprint instrument", lambda l: "review.db" in l and "db_fingerprint" not in l),
-         ("Ollama POST or a body", lambda l: re.search(r'"POST"|method\s*=\s*"(?!GET)|urlopen\s*\([^)]*data\s*=|/api/(generate|chat|pull|create|delete|push|copy|embed)', l)),
-         ("delete", lambda l: re.search(r"\bunlink\b|\brmtree\b|os\s*\.\s*remove\b|\brmdir\b|\.rename\s*\(", l)),
-         ("sudo", lambda l: re.search(r'"sudo"', l)),
-         ("systemctl verb other than show", lambda l: '"systemctl"' in l and '"show"' not in l),
-         ("experiment lock taken", lambda l: re.search(r"\bflock\b|fcntl|lockf", l))]
-hits = [(name, k, code[k][:120]) for k in sorted(code) for name, f in RULES if f(code[k])]
-writes = [(k, code[k][:120]) for k in sorted(code) if re.search(r'write_text|\.open\s*\(|open\s*\([^)]*"w"', code[k])]
-TAB = ["# sl1_check.py negative controls (12ap-OPENSCRIPT-B 2b/2c); script sha256 " + sha(S), "n | check | control | planted difference | line the script printed | baseline | result"]
-TAB += [" | ".join(str(x) for x in r) for r in rows]
-TAB += ["", f"never scan of the script's code ({len(code)} code lines; docstrings and comments left out): {len(hits)} hit(s)"] + [f"  HIT {nm} at line {k}: {t}" for nm, k, t in hits]
-TAB += ["writes in the script's code, each to the --record path or beside it under ~/scratch (listed, not hits):"] + [f"  line {k}: {t}" for k, t in writes]
-res = [r[-1] for r in rows]
-TAB += ["", f"controls {len(rows)}: PASS {res.count('PASS')}, RECORD {res.count('RECORD')}, UNPROVEN {res.count('UNPROVEN')}; never-scan hits {len(hits)}"]
-(W / "controls.txt").write_text("\n".join(TAB) + "\n", encoding="utf-8"); print("\n".join(TAB))
-sys.exit(0 if not res.count("UNPROVEN") and not hits else 1)
+# ---- the new controls (12aq-SL1FIX 3a), then the "never" scan of the script and of checklib.py beside it, and the table
+new_controls(); finish()
```

**3c, the fix.** The diff of `sl1_check.py` against `9a66262`, whole:

```diff
diff --git a/docs/session-reports/tools/sl1_check.py b/docs/session-reports/tools/sl1_check.py
index 202866c..788d996 100755
--- a/docs/session-reports/tools/sl1_check.py
+++ b/docs/session-reports/tools/sl1_check.py
@@ -4,6 +4,12 @@ closeout are made by their forms and session_open_check.py stays in force (R870(
 
 usage, from anywhere:
   sl1_check.py --repo <checkout> --close-dir <last close directory> --values <values.json> --record <full record path under ~/scratch> [--only a,b,...]
+               [--nightly-ref <directory> ...]
+
+--nightly-ref names a further reference directory, repeatable: one holding an expected_nightly_*.md, a collected_ids_*.txt and a
+diff_engine_since_*.txt whose first line names the HEAD its values were read at. Each nightly after --close-dir's last read is read against the first
+of --close-dir and the directories so named, in that order, whose engine tree is the tree of the HEAD the nightly ran on; a nightly whose tree is none
+of theirs is one difference and nothing more (R877(c), 12aq-SL1FIX C1-C4).
 
 It runs the mechanical checks of an open and a closeout (12ap-OPENSCRIPT-A §2a, every SCRIPT step, and the kept mechanical checks of R870(b) G: the
 fingerprint, the repository state of both repositories, leftover processes and units, the nightly and the health job, the database checks of record). The
@@ -24,7 +30,7 @@ to the live database but the fingerprint instrument and the database checks of r
 script and the lane-model list are the dgx-infra lane's and are not read); a held file hashed where it lies and its content never read into output; no
 lock taken; no sudo; no systemctl but show. sl1_check_controls.py scans this file for each of these.
 """
-import argparse, datetime as dt, hashlib, json, os, re, shutil, subprocess, sys, traceback, urllib.request
+import argparse, datetime as dt, hashlib, importlib.util, json, os, re, shutil, subprocess, sys, traceback, urllib.request
 from pathlib import Path
 
 HOME = Path.home()
@@ -123,9 +129,10 @@ def c_values(r):
     else: r.note("values", f"Block {b['number']} not in the plan yet; its metadata is carried for item 0")
 
 
-def engine_base(r):
-    m = re.search(r"HEAD ([0-9a-f]{40})", r.cf(next(f.name for f in sorted(r.close.glob("diff_engine_since_*.txt")))))
-    if not m: raise Refused("no 'HEAD <sha>' in the close directory's diff_engine_since_*.txt")
+def engine_base(r, d=None):
+    d = d or r.close
+    m = re.search(r"HEAD ([0-9a-f]{40})", (d / next(f.name for f in sorted(d.glob("diff_engine_since_*.txt")))).read_text(encoding="utf-8", errors="replace"))
+    if not m: raise Refused("no 'HEAD <sha>' in " + ("the close directory's" if d == r.close else f"{d.name}'s") + " diff_engine_since_*.txt")
     return m.group(1)
 
 
@@ -145,6 +152,14 @@ def c_repo_state(r):
 def ledger_rows(text): return [l for l in text.splitlines() if l.startswith("| 20")]
 
 
+def changed_lines(text):
+    """a diff's removed and added lines, each with its sign, read by checklib.py's diff reader beside this file (R878(b)); a refusal of the reader
+    raises, and the run ends as a crash (exit 3), never as a pass"""
+    spec = importlib.util.spec_from_file_location("checklib", Path(__file__).resolve().parent / "checklib.py")
+    lib = importlib.util.module_from_spec(spec); spec.loader.exec_module(lib)
+    return [s + l for f in lib.read_diff(text) for s, L in (("-", f.removed), ("+", f.added)) for l in L]
+
+
 def c_claude_config(r):
     C = Path(r.P["claude_config"]).expanduser(); g = lambda *a: r.git(*a, repo=C)
     ab = g("rev-list", "--left-right", "--count", "HEAD...origin/main").stdout.split()
@@ -153,7 +168,7 @@ def c_claude_config(r):
     other = [l for l in st if l[3:] != "PROJECT_LEDGER.md"]
     r.eq("claude_config", "status but the ledger", [], "R654(d) (R862(a)'s reading of clean)", other)
     if any(l[3:] == "PROJECT_LEDGER.md" for l in st):
-        dl = [l for l in g("diff", "--", "PROJECT_LEDGER.md").stdout.splitlines() if l[:1] in "+-" and l[:3] not in ("+++", "---")]
+        dl = changed_lines(g("diff", "--", "PROJECT_LEDGER.md").stdout)
         bad = [l for l in dl if not (l.startswith("+| 20"))]
         r.eq("claude_config", "uncommitted ledger change is added rows only", [], "R654(d)", bad)
         r.note("claude_config", f"pending rows by lane: {sorted({l.split(' | ')[1] for l in dl if ' | ' in l})}")
@@ -179,7 +194,7 @@ def c_claude_config(r):
         lanes = sorted({l.split(" | ")[1] for l in g("show", "--format=", c, "--", "PROJECT_LEDGER.md").stdout.splitlines() if l.startswith("+| 20")})
         if files == ["PROJECT_LEDGER.md"]: kind = "ledger rows"
         elif "primer.md" in files:
-            ch = [l[1:] for l in g("show", "--format=", c, "--", "primer.md").stdout.splitlines() if l[:1] in "+-" and l[:3] not in ("+++", "---")]
+            ch = [l[1:] for l in changed_lines(g("show", "--format=", c, "--", "primer.md").stdout)]
             kind = "this lane's lane-line commit" if any(l in lane for l in ch) else "another lane's primer change"
         else: kind = "another change"
         r.note("claude_config", f"{c[:7]} {kind}: files {files}; row lanes {lanes}; {g('log', '-1', '--format=%s', c).stdout.strip()[:100]}")
@@ -367,37 +382,58 @@ def day_files(r, prefix):
     return ds[-1] if ds else None
 
 
+REF_KINDS = ("expected_nightly_*.md", "collected_ids_*.txt", "diff_engine_since_*.txt")
+
+
+def ref_dirs(r):
+    """the reference directories (12aq-SL1FIX T2, C1): --close-dir, then each --nightly-ref in the order given"""
+    return [r.close] + [Path(x).resolve() for x in (r.a.nightly_ref or [])]
+
+
 def c_nightly(r):
     last = day_files(r, "nightly")
     if not last: raise Refused("the close directory has no nightly_<date>.txt read")
     logs = r.rp(r.P["nightly_logs"]); new = sorted(m.group(1) for f in logs.glob("nightly_test_*.log") if (m := re.match(r"nightly_test_(\d{8})\.log$", f.name)) and m.group(1) > last)
     r.note("nightly", f"last read {last}; logs after it: {new}")
-    exp = sorted(r.close.glob("expected_nightly_*.md"))
-    if not exp: raise Refused("the close directory has no expected_nightly_*.md")
-    md = exp[-1].read_text(encoding="utf-8"); cells = {m.group(1).strip(): m.group(2) for m in re.finditer(r"^\| ([^|]+?) \| (.+?) \| [^|]* \|$", md, flags=re.M)}
-    tick = lambda k: re.search(r"`([^`]+)`", cells[k]).group(1)
-    ids_ref = sorted(r.close.glob("collected_ids_*.txt"))
-    if not ids_ref: raise Refused("the close directory has no collected_ids_*.txt")
-    ref = set(ids_ref[-1].read_text(encoding="utf-8").split("\n")) - {""}; src = f"{r.close.name}/{exp[-1].name}"; base = engine_base(r)
+    refs = []
+    for d in ref_dirs(r):
+        exp = sorted(d.glob("expected_nightly_*.md"))
+        who = "the close directory" if d == r.close else d.name
+        if not exp: raise Refused(f"{who} has no expected_nightly_*.md")
+        ids_ref = sorted(d.glob("collected_ids_*.txt"))
+        if not ids_ref: raise Refused(f"{who} has no collected_ids_*.txt")
+        md = exp[-1].read_text(encoding="utf-8"); cells = {m.group(1).strip(): m.group(2) for m in re.finditer(r"^\| ([^|]+?) \| (.+?) \| [^|]* \|$", md, flags=re.M)}
+        refs.append({"dir": d, "cells": cells, "ids_name": ids_ref[-1].name, "ref": set(ids_ref[-1].read_text(encoding="utf-8").split("\n")) - {""},
+                     "src": f"{d.name}/{exp[-1].name}", "base": engine_base(r, d)})
+    tick = lambda c, k: re.search(r"`([^`]+)`", c[k]).group(1)
+    refl = r.git("reflog", "--date=iso-strict", "--format=%H %gd").stdout.split("\n")
+    moves = [(x.split()[0], x.split("{")[1].rstrip("}")) for x in refl if "{" in x]
     for d in new:
         log = (logs / f"nightly_test_{d}.log").read_text(encoding="utf-8", errors="replace"); D = f"{d[:4]}-{d[4:6]}-{d[6:]}"
-        r.eq("nightly", f"{D} collection line", True, src, tick("Collection line") in log)
-        r.eq("nightly", f"{D} summary line", True, src, tick("Summary line") in log)
-        r.eq("nightly", f"{D} exit-code line last", tick("Exit-code line"), src, log.rstrip().split("\n")[-1])
+        run = re.search(r"^Run: (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) UTC", log, re.M); ran = None
+        if run:
+            t0 = run.group(1)
+            before = [h for h, t in moves if dt.datetime.fromisoformat(t).astimezone(dt.timezone.utc).replace(tzinfo=None) <= dt.datetime.fromisoformat(t0)]
+            ran = before[0] if before else None
+        hits = [x for x in refs if ran and r.git("diff", "--quiet", x["base"], ran, "--", *ENGINE_PATHS).returncode == 0]
+        if not hits:   # C3: one difference for that nightly, and nothing more
+            tried = ", ".join(f"{x['dir'].name} ({x['base'][:7]})" for x in refs)
+            r.diff("nightly", f"{D} engine tree of the HEAD it ran on ({(ran or '?')[:7]}, reflog) equal to a reference directory's", f"R877(c); tried {tried}",
+                   "none" if ran else "the HEAD it ran on not found (no Run line, or no reflog entry before it)")
+            continue
+        x = hits[0]; cells, ref, src = x["cells"], x["ref"], x["src"]
+        r.note("nightly", f"{D} read against {x['dir'].name} (the engine tree of {ran[:7]}); other reference directories whose tree also matched: {[y['dir'].name for y in hits[1:]]}")
+        r.eq("nightly", f"{D} collection line", True, src, tick(cells, "Collection line") in log)
+        r.eq("nightly", f"{D} summary line", True, src, tick(cells, "Summary line") in log)
+        r.eq("nightly", f"{D} exit-code line last", tick(cells, "Exit-code line"), src, log.rstrip().split("\n")[-1])
         du = logs / f"nightly_durations_{d}.txt"; r.eq("nightly", f"{D} durations file present", True, src, du.is_file() and du.stat().st_size > 0)
         ids = {m.group(1) for m in re.finditer(r"^(tests/\S.*?::.*?)(?: (?:PASSED|FAILED|XFAIL|XPASS|SKIPPED|ERROR)\b.*)?$", log, re.M)}
-        r.eq("nightly", f"{D} ids against {ids_ref[-1].name}: only-nightly / only-ref", [0, 0], "R655(b)", [len(ids - ref), len(ref - ids)])
+        r.eq("nightly", f"{D} ids against {x['ids_name']}: only-nightly / only-ref", [0, 0], "R655(b)", [len(ids - ref), len(ref - ids)])
         a, b = re.search(r"(\d\d:\d\d)–(\d\d:\d\d)", next(k for k in cells if k.startswith("Ollama journal"))).groups()
         j = r.sh("journalctl", "-u", "ollama", "--utc", "--since", f"{D} {a}:00", "--until", f"{D} {b}:00", "--no-pager", "-q").stdout
         r.eq("nightly", f"{D} model loads in the journal {a}–{b}", 0, src, len([l for l in j.splitlines() if re.search(r"llama_context|starting runner|POST", l)]))
-        run = re.search(r"^Run: (\d{4}-\d\d-\d\d \d\d:\d\d:\d\d) UTC", log, re.M)
-        if run:
-            t0 = run.group(1); refl = r.git("reflog", "--date=iso-strict", "--format=%H %gd").stdout.split("\n")
-            moves = [(x.split()[0], x.split("{")[1].rstrip("}")) for x in refl if "{" in x]
-            before = [h for h, t in moves if dt.datetime.fromisoformat(t).astimezone(dt.timezone.utc).replace(tzinfo=None) <= dt.datetime.fromisoformat(t0)]
-            ran = before[0] if before else None
-            same = ran and r.git("diff", "--quiet", base, ran, "--", *ENGINE_PATHS).returncode == 0
-            r.eq("nightly", f"{D} engine tree of the HEAD it ran on ({(ran or '?')[:7]}, reflog) equal to the close's", True, "R749(b)", bool(same))
+        r.eq("nightly", f"{D} engine tree of the HEAD it ran on ({ran[:7]}, reflog) equal to {x['dir'].name}'s", True, "R749(b)", True)
+    cells, src = refs[0]["cells"], refs[0]["src"]   # C4: the lock-file line stays --close-dir's
     lock_key = next(k for k in cells if "lock file" in k)
     want = re.search(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", cells[lock_key]).group(0)
     r.eq("nightly", "the real lock file's mtime (stat only)", want, src, dt.datetime.fromtimestamp(os.stat(r.P["lock"]).st_mtime, dt.timezone.utc).strftime("%Y-%m-%d %H:%M:%S"))
@@ -487,6 +523,7 @@ def main():
     ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
     for k in ("--repo", "--close-dir", "--values", "--record"): ap.add_argument(k, required=True)
     ap.add_argument("--only", default=",".join(CHECKS))
+    ap.add_argument("--nightly-ref", action="append", default=[], help="a further reference directory for the nightly read (repeatable)")
     a = ap.parse_args()
     rec = Path(a.record).expanduser().resolve(); scr = Path(DEFAULT_PATHS["scratch"]).resolve()
     if not str(rec).startswith(str(scr) + "/"):
@@ -506,6 +543,11 @@ def main():
         for g_ in NEEDED:
             n_ = len(list(r.close.glob(g_)))
             if n_ == 0 or (g_ == "lane_line_*.txt" and n_ != 1): raise Refused(f"the close directory holds {n_} file(s) {g_}")
+        for d_ in a.nightly_ref:
+            q_ = Path(d_).resolve()
+            if not q_.is_dir(): raise Refused(f"--nightly-ref {q_} is not a directory")
+            for g_ in REF_KINDS:
+                if not list(q_.glob(g_)): raise Refused(f"--nightly-ref {q_} holds no {g_}")
         only = [c for c in a.only.split(",") if c]
         bad = [c for c in only if c not in FN]
         if bad: raise Refused(f"unknown check(s) {bad}")
```

**3b beside 3d.** The committed controls file, read out of `9a66262` into scratch, was run once on the unfixed script (3b), with `--close-dir 12ao_close` and 12ap-OPENSCRIPT-C's values file with today's HEAD and parent. Later, the working controls file ran on the fixed script (3d). **Both runs stopped at control 7, `cc_lane_line`, before writing their tables.** Its fixture looks in a claude-config clone's primer.md for 12ao's first lane line, and primer.md now holds 12ap's lane lines (E1). The outcomes of controls 1–6 were judged again from the records each run left in its `--work` directory, by the file's own rule (departure 2). Control by control they are the same on both scripts: 3 PASS, 3 UNPROVEN. **I4 held.** Each UNPROVEN is an E1 reading, because its baseline already prints the planted line:
- **values_block:** Block 269 no longer checks byte-identical; the generated text is 6,505 B against 6,736 B in the plan. Not investigated.
- **repo_head and repo_engine_commit:** the baseline prints the engine tree's move past `f9f455e` (U42, `300d3b6`) and the work in progress. That line matches the strings these controls look for.

The tree control (`nightly_tree`) was not reached in either run. Its expected text needed no change, because C3's line keeps the words "engine tree of the HEAD it ran on". N1 measures C3 directly.

The table, `controls_12aq_sl1fix.txt`:

```
# sl1_check.py negative controls (12aq-SL1FIX 3a/3b/3d); script sha256 6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162; checklib.py sha256 2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1; sl1_check_controls.py sha256 898c362e620e585e6076496559bf37f3cdcb693b7e8867f5e21180fdb96858da; the unfixed script 86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b (9a66262)
n | check | control | planted difference | line the script printed (fixed) | baseline (fixed) | unfixed | result (fixed)
1 | values | values_ruling | the ruling file's sha256 in the values file changed | DIFF values | expected sha256 of docs/session-reports/session-12/12ap_open/r871.txt '0000000000000000000000000000000000000000000000000000000000000000' | source values file (ruling) | found 'a78dd275f4 | baseline SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS | PASS
2 | values | values_band | the band of record 999–1221 in the values file | DIFF values | expected the band of record equal to the closeout's computation [999, 1221] | source values file (band of record) | found [1000, 1221] | baseline SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS | PASS
3 | values | values_block | the block metadata's report_short altered | DIFF values | expected Block 269 by transcribe_ruling.py --check-plan True | source values file (block metadata) | found False | baseline SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | UNPROVEN | UNPROVEN
4 | repo_state | repo_head | the expected HEAD changed in the values file | DIFF repo_state | expected HEAD '0000000000000000000000000000000000000000' | source values file | found '74df889d8a5bc55966d315820c6d107f24854866' | baseline SUMMARY checks run 1; differences 2; excused 0; readings changed 0; exit 1 | UNPROVEN | UNPROVEN
5 | repo_state | repo_untracked | an untracked file in a clone | DIFF repo_state | expected status --porcelain [] | source a clean tree | found ['?? planted_untracked.txt'] | baseline SUMMARY checks run 1; differences 2; excused 0; readings changed 0; exit 1 | PASS | PASS
6 | repo_state | repo_engine_commit | a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed) | DIFF repo_state | expected engine tree diff from the close's HEAD f9f455e '' | source 12ao_close/diff_engine_since_*.txt header | found 'engine/core/locator.py              | 16 ++++++++--\n engine/pl | baseline SUMMARY checks run 1; differences 2; excused 0; readings changed 0; exit 1 | UNPROVEN | UNPROVEN
7 | claude_config | cc_lane_line | (the fixture) | STOPPED: the fixture's sub() found no 12ao lane line in a claude-config clone's primer.md (AssertionError); no later control ran | - | STOPPED | STOPPED
N1 | nightly | N1_no_ref | a nightly on --nightly-ref's engine tree, not the close's, read with --close-dir alone | 2026-12-18: lines 1, C3's 1, against 12ao_close's files 0 | DIFF nightly | expected 2026-12-18 engine tree of the HEAD it ran on (8282028, reflog) equal to a reference directory's | source R877(c); tried 12ao_close (f9f455e) | found none | close 12ao_close, no --nightly-ref | UNPROVEN (printed: 2026-12-18: lines 4, C3's 0, against 12ao_close's files 3 | DIFF nightly | expected 2026-12-18 collection line True | source 12ao_close/expected_nightly_20261217.md | found False) | PASS
N2 | nightly | N2_ref_named | the close's last read moved back one nightly; that nightly (the close's tree) and the next (--nightly-ref's tree), with --nightly-ref named | 2026-12-17: lines 0, read against 12ao_close True; 2026-12-18: lines 0, read against 12ap_close True | rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | --nightly-ref 12ap_close | UNPROVEN (printed: 2026-12-17: lines 0, read against 12ao_close False; 2026-12-18: lines 0, read against 12ap_close False | rc 2: ) | PASS
N3 | nightly | N3_ref_value | N2 with the collection line of --nightly-ref's expected-nightly file changed | DIFF nightly | expected 2026-12-18 collection line True | source 12ap_close/expected_nightly_20261218.md | found False | 12ap_close/expected_nightly_20261218.md's collection line changed | UNPROVEN (printed: rc 2: ) | PASS
N4 | (exit 2) | N4_ref_missing | --nightly-ref names a copy without its collected_ids_*.txt | REFUSED --nightly-ref /home/ankitsarin/scratch/12aq-sl1fix/3d_fixed_new/N4/nightly_ref/12ap_close holds no collected_ids_*.txt | 12ap_close without collected_ids_12ap_close.txt | UNPROVEN (printed: rc 2: (no stdout)) | PASS
L1 | claude_config | L1_ledger_two_hyphens | an uncommitted ledger change: one row added, a line beginning with two hyphens removed | DIFF claude_config | expected uncommitted ledger change is added rows only [] | source R654(d) | found ['--- planted: a line that begins with two hyphens'] | baseline (one row added, nothing removed) rc 1: 'uncommitted ledger change is added rows only' lines 0 | UNPROVEN (printed: no 'uncommitted ledger change is added rows only' line; rc 1) | PASS
L2 | claude_config | L2_lane_line_two_hyphens | a lane line beginning with two hyphens, removed from primer.md by a commit | 90d8bef classed this lane's lane-line commit True | RECORD claude_config | 90d8bef this lane's lane-line commit: files ['primer.md']; row lanes []; planted: the lane line removed | baseline (the same line without the two hyphens): b5e6ee4 classed this lane's True | UNPROVEN (printed: d970330 classed this lane's lane-line commit False | RECORD claude_config | d970330 another lane's primer change: files ['primer.md']; row lanes []; planted: the lane line removed) | PASS

never scan of sl1_check.py, checklib.py (625 code lines; docstrings and comments left out): 0 hit(s)
writes in the code scanned, each to the --record path or beside it under ~/scratch (listed, not hits):
  sl1_check.py line 64:          s . a = a ; s . repo = Path ( a . repo ) . resolve ( ) ; s . close = Path ( a . close_dir ) . resolve ( ) ; s .
  sl1_check.py line 126:          meta = Path ( r . a . record ) . with_suffix ( f" .block { b [ 'number' ] } .json " ) ; meta . write_text ( jso

new controls 6: unfixed PASS 0, UNPROVEN 6; fixed PASS 6, UNPROVEN 0
the committed file's controls: both runs stopped at control 7 (cc_lane_line, its fixture's 12ao lane line is no longer in primer.md; E1); of 1-6, 3b 3 PASS / 3 UNPROVEN, 3d 3 PASS / 3 UNPROVEN, control by control the same (I4)
```

**The "never" scan** reads `sl1_check.py` and `checklib.py`: 0 hits. The only writes it lists are the script's two writes of record, which are unchanged.

## The readings (step 4)

The runs were made at 19:43 UTC on Saturday 2026-12-19, outside the day's window, after a fetch of both repositories, with 3b's values file. In both repositories HEAD, the index, the refs and FETCH_HEAD were equal before and after. The records stay in scratch. They validate nothing (R870(c)), and they are not the read of the 2026-12-19 jobs. `sl1_reading_12aq_sl1fix.txt`:

```
## 4a — the fixed script, --only nightly, --close-dir 12ao_close, alone
DIFF nightly | expected 2026-12-18 engine tree of the HEAD it ran on (8282028, reflog) equal to a reference directory's | source R877(c); tried 12ao_close (f9f455e) | found none
DIFF nightly | expected 2026-12-19 engine tree of the HEAD it ran on (9a66262, reflog) equal to a reference directory's | source R877(c); tried 12ao_close (f9f455e) | found none
SUMMARY checks run 1; differences 2; excused 0; readings changed 0; exit 1
exit 1

## 4a — the fixed script, --only nightly, --close-dir 12ao_close --nightly-ref 12ap_close
SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0
exit 0

## 4b — the unfixed script, --only claude_config, --close-dir 12ao_close
READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now 47ff20f ['primer.md']
READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now 376e116 ['primer.md']
DIFF claude_config | expected the five lane lines of lane_line_12ao_r865.txt as one run in primer.md, once 1 | source R834(b) | found 0
SUMMARY checks run 1; differences 1; excused 0; readings changed 2; exit 1
exit 1

## 4b — the fixed script, --only claude_config, --close-dir 12ao_close
READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now 47ff20f ['primer.md']
READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now 376e116 ['primer.md']
DIFF claude_config | expected the five lane lines of lane_line_12ao_r865.txt as one run in primer.md, once 1 | source R834(b) | found 0
SUMMARY checks run 1; differences 1; excused 0; readings changed 2; exit 1
exit 1
```

**Classing.**
1. **4a alone.** The 2026-12-18 nightly ran on `8282028` and the 2026-12-19 nightly on `9a66262`, both on `300d3b6`'s engine tree. Each prints C3's one line, and neither prints any of the four differences the 12ap closeout's run printed. **E2's first half held.**
2. **4a with `--nightly-ref 12ap_close`.** There are no differences. The record notes "2026-12-18 read against 12ap_close (the engine tree of 8282028)" and the same for 2026-12-19. **E2's second half held** for 2026-12-18. The 2026-12-19 line is a reading only, and 12aq-OPEN owns that read (R5).
3. **4b.** The unfixed and the fixed script print the same three lines, and their records hold the same claude_config lines. **E3 held.**
   - Two readings, `47ff20f` and `376e116`: another lane's primer changes (R663(b)).
   - One difference: 12ao_close's lane lines are no longer one run in primer.md, because the 12ap wrap replaced them with 12ap's (`bc5a239`, which both scripts class as this lane's lane-line commit).

## Findings

1. **R4's quote stands, one line up.** "controls 44: PASS 42, RECORD 2, UNPROVEN 0; never-scan hits 0" is the second-to-last line of `controls_12ap_openscript_c.txt`. Its last line is "at b1a1f2c (sl1_check.py ad947279…), the same controls: …".
2. **R1's "nine files" are the tracked files.** `tools/` also holds an ignored `__pycache__/` directory (`.gitignore:3`).
3. **The quotes in R878's READ are in the plan with their wrapped lines joined.** Each of the four is found once.
4. **R878's INFERRED reproduced on the box with a two-line case.** Case (ii) removes two lines that begin with two hyphens. F2 and F3 each find neither of them, against numstat's two. The architect's case removed three lines, and each filter found one. The conclusion is the same, and I2 held.
5. **F1's fault is wider than the empty string.** Over a whole diff's text it also counts the `---`/`+++` file headers, so it differs from numstat in all 14 rows.
6. **F3 splits with `.splitlines()`,** which also breaks a line at a form feed or a line separator. The reader splits on `"\n"` only. No case in 2a's list covers it, so this is a reading.
7. **The committed controls file and 12ap_close.** What the file would need before it could be run against `12ap_close/`. Listed, not done:
   - **(a) A lane-line file.** 12ap_close has no `lane_line_*.txt`. The script refuses it as `--close-dir` (NEEDED) until 12aq-OPEN's item 0 adds one.
   - **(b) Literals that name 12ao or 2026-12-17, which `12ap_close/` does not hold:**
     - `back_a_day`'s `nightly_20261217.txt` and `health_job_20261217.txt`;
     - `expected_nightly_20261217.md` with "collected 3840 items";
     - `collected_ids_12ao_close.txt`;
     - `diff_engine_since_12f9437.txt` with "HEAD f9f455e10aeafc7ae6c0d418cdb3b15a6ff17032", and the revision `12f9437` (`nightly_tree`);
     - the copied logs `nightly_test_20261217.log` and `ollama_health_20261217.log`. Both still exist, but against 12ap_close the day moved back would be 2026-12-18's.
   - **(c) Literals that still hold in `12ap_close/`:**
     - `runner.py         |   6 +-` in `diff_since_977c499.txt`, `89dbfa91`, `31bb0ef5`, `stage/: RESTORE.txt` and `7fd1a172`;
     - `a418f583` and `{"version": "0.21.0"}`;
     - `NRestarts=0`, `uname -r: ` and `0 7 * * * /bin/bash`.
   - **(d) Baselines that print the planted line.** `cc_lane_line` stops on its fixture against any close directory whose lane lines are no longer in primer.md, so it runs only on the day of the lane line it names. `repo_head` and `repo_engine_commit` need a clean tree and an engine tree equal to the close's for their baselines to print nothing. `values_block` needs the block of the day's open.
8. **The tree control.** C3's line keeps the words `nightly_tree` looks for, so its expected text is unchanged. It was not reached in 3b or 3d.
9. **A fault of CC's own, caught by its own control before any commit.** The reader's first refusal text for a hunk with one line too many said "fewer" when read at the default width. It now reads "does not hold the lines its header counts". A `-U0` plant that reaches the "more lines" branch was added; both are in the table.

## Departures

1. **The selection argument.** `--part new` runs only the new controls and the scan, and `--nightly-ref` gives them the second reference directory. Both were added to the controls file (3a: "by a selection argument …, CC's choice, stated"). They are stated here and not before 3a ran.
2. **3b's and 3d's controls 1–6 were judged from their records.** The committed file stopped before its table, so each control it completed was judged again from the two records it left in `--work`, by its own rule. The helpers `~/scratch/12aq-sl1fix/helpers/reconstruct_3b.py` and `merge_controls.py` are scratch files, not committed. The committed file was run once (3b), as T1 has it.
3. **`engine_base` keeps today's choice of file.** It still takes the first `diff_engine_since_*.txt` by name, now for every reference directory, where T2 says "the newest by name, as today". Each directory of the record holds one such file, so the two readings agree today.
4. **The order of a nightly's checks changed.** The tree comparison is made first, to choose the directory. It stays in the record as a MATCH naming that directory, so a nightly's lines are in a new order in the record. The printed lines are unchanged when every nightly is on the close directory's tree (C4).
5. **C3 also covers a log with no `Run:` line.** Today the other checks still ran on such a log and the tree check was skipped. Now it is one difference, as C3's "or the HEAD it ran on cannot be found" reads.
6. **What changed beyond the two named places.** The script also changed in these:
   - `importlib.util` is imported;
   - `engine_base` takes a directory;
   - there are three new helpers: `changed_lines`, `ref_dirs` and `REF_KINDS`;
   - main has the N4 refusal and the argument.

   The refusal wording for `--close-dir` itself is kept as today's.
7. **The new nightly controls copy the script's rule for the HEAD a nightly ran on.** It is copied, not imported (`ran_on`), and used only to choose a fixture's nightly, never to judge a result. A copied predicate is the kind of divergence a later change could open. It is named here so a ruling can move it.
8. **2a's table is the first run of `checklib_controls.py`,** made before `checklib.py` existed, so the reader's column reads "not built". The committed table is the final run.

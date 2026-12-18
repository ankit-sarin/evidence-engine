# 12ap-OPENSCRIPT-C — two faults of sl1_check.py fixed (R871(b)); not adopted

R871(b) named two faults in `docs/session-reports/tools/sl1_check.py`. Both are fixed, and each fix is proved by a new control: it fails on the script at `b1a1f2c` and passes after the fix. Every earlier control still passes, and the "never" scan finds nothing (I3). One reading run followed, which validates nothing.

The script is still not adopted (R870(c)). `sl1_values_template.json` and every other file in `tools/` are unchanged.

| File | sha256 at `b1a1f2c` | sha256 now |
| --- | --- | --- |
| `sl1_check.py` | `ad947279b62f158f39c16e5a0f82eeab926ee1aab43f00d056f9c0c8cc048a85` | `86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b` |
| `sl1_check_controls.py` | `11ac7e01d55b64fdeaa1c40a67de65a8613d1e3cf60313c15dfe1b9054fc0965` | `7c202801454c0ef2abe37ebcc5042f70f7f8f514e68a9524ceb352a3b304f513` |

## The controls added first (2a)

**(i) `cc_primer_classing`.** The fixture is a local clone of claude-config made under `~/scratch/12ap-openscript-c/`, so the real repository is never used. Two commits are planted in it:
- **A** changes a primer.md line outside this lane's lane lines. The check must print A as another lane's change, a reading, and must not class it as this lane's.
- **B** changes one of this lane's lane lines. The check must class B as this lane's lane-line commit, and the broken run must print a difference.

**(ii) `ollama_tags`.** A GET-only stub runs inside the controls process, on 127.0.0.1 with an ephemeral port; the real server is never used for the plant. It runs in two forms:
- **(a)** It serves every lane model `ollama_reads.txt` names, with its digest, plus fifteen other tags. No line may name the tag set.
- **(b)** It serves the same with one lane model's digest changed and another model removed. Each must print as a `DIFF` by name.

**Results.** On the script at `b1a1f2c`:
- (i) printed no reading for A, and classed neither commit as this lane's.
- (ii)(a) printed the tag-set reading. Part (b) held at `b1a1f2c` already, because the per-model digest checks did not change.

Both controls fail there and pass on the fixed script.

The diff of `sl1_check_controls.py`, whole:

```diff
diff --git a/docs/session-reports/tools/sl1_check_controls.py b/docs/session-reports/tools/sl1_check_controls.py
index 92957de..b316f59 100755
--- a/docs/session-reports/tools/sl1_check_controls.py
+++ b/docs/session-reports/tools/sl1_check_controls.py
@@ -172,6 +172,60 @@ HL2 = W / "health_logs_fail"; HL2.mkdir(); shutil.copy2(Path.home() / "logs" / "
 (HL2 / "ollama_health_20261217.log").open("a").write("qwen3:8b FAIL planted\n")
 control("health_fail", "health", "a FAIL line appended to a copy of the 2026-12-17 health log", "FAIL",
         setup=back_a_day, vals_change=paths(lambda v: {"health_logs": str(HL2)}))
+# ---- R871(b)(i): the primer.md classing, on a claude-config clone (a scratch repository built for it, never the real one)
+def custom(name, check, plant, fn):
+    global n; n += 1
+    ok, line, base = fn()
+    rows.append((n, check, name, plant, line, base, "PASS" if ok else "UNPROVEN"))
+def cc_classing():
+    cc3 = clone("cc_primer_classing", C); pr3 = cc3 / "primer.md"; P3 = pr3.read_text(encoding="utf-8").split("\n")
+    lane = {l[1:] for l in ll.read_text(encoding="utf-8").split("\n") if l[:1] in "+-" and len(l) > 1}
+    k = next(i for i, l in enumerate(P3) if l.strip() and l not in lane); P3[k] = P3[k] + " planted-by-another-lane"; pr3.write_text("\n".join(P3), encoding="utf-8")
+    gc = lambda m: (git("-c", "user.name=control", "-c", "user.email=control@localhost", "commit", "-q", "-am", m, cwd=cc3), git("rev-parse", "--short=7", "HEAD", cwd=cc3).strip())[1]
+    A = gc("planted: another lane's primer change")
+    P3 = pr3.read_text(encoding="utf-8").split("\n"); j = P3.index(first_plus); P3[j] = first_plus + " planted"; pr3.write_text("\n".join(P3), encoding="utf-8")
+    Bc = gc("planted: this lane's lane line changed")
+    rc0, out0, _ = run("cc_primer_classing_base", "claude_config", fixture("cc_primer_classing_base"), values("cc_primer_classing_base"))
+    rc, out, rec = run("cc_primer_classing", "claude_config", fixture("cc_primer_classing"), values("cc_primer_classing", lambda v: v.update({"paths": {"claude_config": str(cc3)}})))
+    R = Path(rec).read_text(encoding="utf-8")
+    ra = [l for l in out.splitlines() if l.startswith("READING claude_config |") and A in l and "another lane" in l]
+    a_this = f"{A} this lane" in R
+    b_this = f"{Bc} this lane's lane-line commit" in R
+    dl = [l for l in out.splitlines() if l.startswith("DIFF claude_config |") and "lane lines" in l]
+    ok = bool(ra) and not a_this and b_this and bool(dl)
+    line = f"A {A}: reading {'yes' if ra else 'no'}, classed this lane's {a_this}; B {Bc}: classed this lane's {b_this}; lane-line DIFF {'yes' if dl else 'no'}" + (f" | {ra[0][:150]}" if ra else "")
+    return ok, line, f"baseline rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
+custom("cc_primer_classing", "claude_config", "two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i))", cc_classing)
+# ---- R871(b)(ii): the Ollama tag set, against a GET-only stub in this process (127.0.0.1, an ephemeral port), never the real server
+import http.server, threading
+RD = (CLOSE / "ollama_reads.txt").read_text(encoding="utf-8").split("\n"); rd = lambda ep: json.loads(RD[RD.index(next(l for l in RD if l.endswith(ep))) + 1])
+LANE_TAGS = rd("/api/tags"); VERSION = rd("/api/version")
+def stub(models):
+    class H(http.server.BaseHTTPRequestHandler):
+        def do_GET(self):
+            body = {"/api/tags": {"models": [{"name": k, "digest": v} for k, v in models.items()]}, "/api/version": VERSION, "/api/ps": {"models": []}}.get(self.path)
+            self.send_response(200 if body is not None else 404); self.end_headers(); self.wfile.write(json.dumps(body or {}).encode())
+        def log_message(self, *x): pass
+    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H); threading.Thread(target=srv.serve_forever, daemon=True).start(); return srv
+def ollama_tags():
+    extra = {f"planted-extra-{i:02d}:latest": f"{i:064x}" for i in range(15)}
+    s1 = stub({**LANE_TAGS, **extra}); h1 = f"http://127.0.0.1:{s1.server_address[1]}"
+    rc0, out0, _ = run("ollama_tags_base", "ollama", fixture("ollama_tags_base"), values("ollama_tags_base"))
+    rc, out, rec = run("ollama_tags", "ollama", fixture("ollama_tags"), values("ollama_tags", lambda v: v.update({"paths": {"ollama_host": h1}})))
+    s1.shutdown(); s1.server_close()
+    tagline = [l for l in out.splitlines() if l.startswith(("READING ollama", "DIFF ollama")) and "planted-extra" in l]
+    names = sorted(LANE_TAGS); m_changed, m_gone = names[0], names[1]
+    bad = {k: v for k, v in LANE_TAGS.items() if k != m_gone}; bad[m_changed] = "0" * 64
+    s2 = stub({**bad, **extra}); h2 = f"http://127.0.0.1:{s2.server_address[1]}"
+    rc2, out2, _ = run("ollama_tags_bad", "ollama", fixture("ollama_tags_bad"), values("ollama_tags_bad", lambda v: v.update({"paths": {"ollama_host": h2}})))
+    s2.shutdown(); s2.server_close()
+    d1 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_changed} ")]
+    d2 = [l for l in out2.splitlines() if l.startswith(f"DIFF ollama | expected digest {m_gone} ") and l.endswith("found None")]
+    ok = not tagline and bool(d1) and bool(d2)
+    line = (f"(a) {len(LANE_TAGS)} lane models + 15 other tags: lines naming the tag set {len(tagline)}" + (f" ({tagline[0][:90]}…)" if tagline else "")
+            + f"; (b) {m_changed} digest changed: {'DIFF' if d1 else 'none'}; {m_gone} removed: {'DIFF, found None' if d2 else 'none'}")
+    return ok, line, f"baseline (the real server) rc {rc0}: {out0.strip().splitlines()[-1] if out0.strip() else ''}"
+custom("ollama_tags", "ollama", "a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii))", ollama_tags)
 # ---- Ollama, host, readings
 control("ollama_digest", "ollama", "one digest in ollama_reads.txt changed", "digest", close_edit=lambda d: sub(d / "ollama_reads.txt", "a418f583", "00000000"))
 control("ollama_version", "ollama", "the version in ollama_reads.txt changed", "version", close_edit=lambda d: sub(d / "ollama_reads.txt", '{"version": "0.21.0"}', '{"version": "0.0.0"}'))
```

## The fix (2b)

The fix is limited to R871(b):
- **`c_claude_config`.** A commit that touches primer.md is classed as this lane's lane-line commit only when its primer.md diff changes a line that is one of this lane's lane lines. Those lines are the "+" and "−" lines of the close directory's lane-line file, compared by content (R834(b)). Any other primer.md change is another lane's, printed as a reading (R663(b)). To compare against those lines, the lane-line file is now read before the commit loop instead of after it; its refusal is unchanged.
- **`c_ollama`.** The set of served tags is no longer printed as a reading. The per-model digest checks are unchanged, and the count of tags served is written to the record as a note.

The diff of `sl1_check.py`, whole:

```diff
diff --git a/docs/session-reports/tools/sl1_check.py b/docs/session-reports/tools/sl1_check.py
index 8358057..202866c 100755
--- a/docs/session-reports/tools/sl1_check.py
+++ b/docs/session-reports/tools/sl1_check.py
@@ -170,16 +170,22 @@ def c_claude_config(r):
     old = ledger_rows(g("show", f"{base}:PROJECT_LEDGER.md").stdout); new = ledger_rows(g("show", "HEAD:PROJECT_LEDGER.md").stdout)
     gone = [l for l in old if f"| {LANE} |" in l and l not in new]
     r.eq("claude_config", f"this lane's ledger rows at {base[:7]} all present at HEAD", [], "R654(d)", gone)
+    # this lane's lane lines (R834(b)): the close directory's lane-line file, its "+" and "−" lines, by content (R871(b)(i))
+    ll = sorted(r.close.glob("lane_line_*.txt"))
+    if len(ll) != 1: raise Refused(f"the close directory holds {len(ll)} lane_line_*.txt files, not one")
+    LL = ll[0].read_text(encoding="utf-8").split("\n"); plus = [l[1:] for l in LL if l.startswith("+")]; lane = {l[1:] for l in LL if l[:1] in "+-" and len(l) > 1}
     for c in g("rev-list", "--reverse", f"{base}..HEAD").stdout.split():
         files = g("show", "--name-only", "--format=", c).stdout.split()
         lanes = sorted({l.split(" | ")[1] for l in g("show", "--format=", c, "--", "PROJECT_LEDGER.md").stdout.splitlines() if l.startswith("+| 20")})
-        kind = "ledger rows" if files == ["PROJECT_LEDGER.md"] else "lane lines / primer" if "primer.md" in files else "another change"
+        if files == ["PROJECT_LEDGER.md"]: kind = "ledger rows"
+        elif "primer.md" in files:
+            ch = [l[1:] for l in g("show", "--format=", c, "--", "primer.md").stdout.splitlines() if l[:1] in "+-" and l[:3] not in ("+++", "---")]
+            kind = "this lane's lane-line commit" if any(l in lane for l in ch) else "another lane's primer change"
+        else: kind = "another change"
         r.note("claude_config", f"{c[:7]} {kind}: files {files}; row lanes {lanes}; {g('log', '-1', '--format=%s', c).stdout.strip()[:100]}")
         if kind == "another change": r.reading("claude_config", "-", "R663(b): another lane's committed change", f"{c[:7]} {files}")
+        if kind == "another lane's primer change": r.reading("claude_config", "-", "R663(b): another lane's primer change, this lane's lane lines untouched", f"{c[:7]} {files}")
     # the lane lines (R834(b)): the close directory's lane-line file's "+" lines, one run in primer.md, once
-    ll = sorted(r.close.glob("lane_line_*.txt"))
-    if len(ll) != 1: raise Refused(f"the close directory holds {len(ll)} lane_line_*.txt files, not one")
-    plus = [l[1:] for l in ll[0].read_text(encoding="utf-8").split("\n") if l.startswith("+")]
     pr = (C / "primer.md").read_text(encoding="utf-8").split("\n")
     runs = [i for i in range(len(pr) - len(plus) + 1) if pr[i:i + len(plus)] == plus]
     r.eq("claude_config", f"the five lane lines of {ll[0].name} as one run in primer.md, once", 1, "R834(b)", len(runs))
@@ -425,7 +431,7 @@ def c_ollama(r):
     r.eq("ollama", "version", i("/api/version")["version"], f"{r.close.name}/ollama_reads.txt", get("version")["version"])
     want = i("/api/tags"); tags = {m["name"]: m["digest"] for m in get("tags")["models"]}
     for n, dg in sorted(want.items()): r.eq("ollama", f"digest {n}", dg, f"{r.close.name}/ollama_reads.txt", tags.get(n))
-    r.reading("ollama", sorted(want), "ollama_reads.txt", sorted(tags)) if set(tags) != set(want) else r.log("READING ollama | tags unchanged")
+    r.note("ollama", f"tags served: {len(tags)} (the reference names {len(want)} lane models; the set served is not compared, R871(b)(ii))")
     r.reading("ollama", [m["name"] for m in i("/api/ps")["models"]], "ollama_reads.txt", [m["name"] for m in get("ps")["models"]])
     hs = host_state(r); nr = re.search(r"^NRestarts=(\d+)", hs, re.M)
     r.eq("ollama", "NRestarts", nr.group(1) if nr else None, f"{r.close.name}/host_state_close.txt", r.sh("systemctl", "show", "ollama", "--property=NRestarts", "--value").stdout.strip())
```

## Every control, rerun (2c)

`controls_12ap_openscript_c.txt` is the fixed script's table, in the form of `controls_12ap_openscript_b.txt`. It adds a column for each control's result on the script at `b1a1f2c` (the same controls file, run there first). Its first line names the fixed script's sha256.

```
# sl1_check.py negative controls (12ap-OPENSCRIPT-B 2b/2c); script sha256 86ba16a02bc69f24508065be122b00cb3da24910eecdd9b5f74d744c81cb9b2b
n | check | control | planted difference | line the script printed | baseline | at b1a1f2c | result (fixed)
1 | values | values_ruling | the ruling file's sha256 in the values file changed | DIFF values | expected sha256 of docs/session-reports/session-12/12ap_open/r871.txt '0000000000000000000000000000000000000000000000000000000000000000' | source values file (ruling) | found 'a78dd275f45e1420053e7e56d4055414d9bc4af912c268c3a9b191cc49b02e14' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
2 | values | values_band | the band of record 999–1221 in the values file | DIFF values | expected the band of record equal to the closeout's computation [999, 1221] | source values file (band of record) | found [1000, 1221] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
3 | values | values_block | the block metadata's report_short altered | DIFF values | expected Block 269 by transcribe_ruling.py --check-plan True | source values file (block metadata) | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
4 | repo_state | repo_head | the expected HEAD changed in the values file | DIFF repo_state | expected HEAD '0000000000000000000000000000000000000000' | source values file | found 'd214e6b6d58b4bf659ac27462262a06dd036c4de' | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS | PASS
5 | repo_state | repo_untracked | an untracked file in a clone | DIFF repo_state | expected status --porcelain [] | source a clean tree | found ['?? planted_untracked.txt'] | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS | PASS
6 | repo_state | repo_engine_commit | a commit under engine/ in a clone (ahead 1, HEAD moved, engine tree changed) | DIFF repo_state | expected engine tree diff from the close's HEAD f9f455e '' | source 12ao_close/diff_engine_since_*.txt header | found 'engine/planted_sl1_control.py | 1 +\n 1 file changed, 1 insertion(+)' | baseline rc 1: SUMMARY checks run 1; differences 1; excused 0; readings changed 0; exit 1 | PASS | PASS
7 | claude_config | cc_lane_line | one lane line edited in a claude-config clone's primer.md | DIFF claude_config | expected the five lane lines of lane_line_12ao_r865.txt as one run in primer.md, once 1 | source R834(b) | found 0 | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS | PASS
8 | claude_config | cc_row_gone | this lane's ledger row for 84339c2 removed by a commit in a claude-config clone | DIFF claude_config | expected this lane's ledger rows at a6c0dd0 all present at HEAD [] | source R654(d) | found ['| 2026-12-17T01:47:19Z | evidence-engine | main | 84339c2 | docs(plan): 12ao-CLOSE — session 12ao closed; the closure; the 12ap expected values; 12ao_close/ |'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS | PASS
9 | plan | plan_line | a line appended to the plan in a clone, uncommitted | DIFF plan | expected working file equal to HEAD's blob '2508bb5b3a019326447e4dd6da0539f81e97c049' | source git HEAD | found '5c02de6ae1d13f9b5c63e757c33cb46eb4a25f9c' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
10 | rules_files | rules_ids | the id list edited in a clone, uncommitted | DIFF rules_files | expected Id list sha256 in STANDING_RULES.md's header 'ba38af046970252308f403073046ac4cd8c7637d25dbda099c48679c6eda9f06' | source STANDING_RULES.md header | found '82d37e489060a87c183fd168cea81c75df16f8511ca5f9f936f0939b44faae7c' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
11 | regeneration | regen_gloss | one gloss line of STANDING_RULES.md changed and committed in a clone | DIFF regeneration | expected differing lines beyond the Plan blob line and 'Named by' appends [] | source R766(b) | found [("Gloss (CC's, not ruled): The window with no live write to review.db is 07:00–10:35 UTC. planted", "Gloss (CC's, not ruled): The window with no live write to review.db is 07:00–10:35 UTC.")] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 4; exit 0 | PASS | PASS
12 | diffs | diffs | one count of diff_since_977c499.txt changed (runner.py 6 -> 7) | DIFF diffs | expected git diff --stat 977c499 HEAD (paths, counts, summary; graph bars aside) ['analysis/eval/elicit01/runner.py | 7', 'analysis/eval/run_capture01.py | 6', 'engine/acquisition/pdf_quality_check.py | 27', 'engine/agents/extractor.py | 12', 'engine/cloud/anthropic_extractor.py | 259', 'engine/cloud/base.py | 336', 'engine/cloud/openai_extractor.py | 239', 'engine/core/extraction_telemetry.py | 5', 'engine/core/review_spec.py | 6', 'engine/core/run_manifest.py | 165', 'engine/utils/ollama_client.py | 50', 'scripts/backfill_cloud_spans.py | 120', 'scripts/reparse_cloud_spans.py | 119', 'scripts/run_cloud_extraction.py | 223', 'scripts/run_pipeline.py | 54', 'tests/test_cloud_extraction.py | 27', 'tests/test_codebook_review_at_open.py | 2', 'tests/test_failed_close_reason.py | 8', 'tests/test_ollama_client.py | 144', 'tests/test_request_capture.py | 31', 'tests/test_restart_ollama_guard.py | 4', 'tests/test_restart_recovery_guard.py | 27', 'tests/test_review_paths.py | 8', 'tests/test_run_fault_predicate.py | 1', 'tests/test_selection_bound.py | 3', 'tests/test_u21_no_overlap.py | 58', 'tests/test_u29_cloud_call_record.py | 16', 'tests/test_u30_cloud_interrupt.py | 381', 'tests/test_u31_cloud_response_repair.py | 423', 'tests/test_u32_cloud_transports_agree.py | 298', 'tests/test_u33_cloud_max_cost.py | 495', 'tests/test_u34_cloud_retry_after.py | 335', 'tests/test_u35_cloud_opt_in.py | 767', 'tests/test_u36_cloud_prompt_codebook.py | 568', 'tests/test_u41_restart_opt_in.py | 517', '35 files changed, 4992 insertions(+), 748 deletions(-)'] | source 12ao_close/diff_since_977c499.txt | found ['analysis/eval/elicit01/runner.py | 6', 'analysis/eval/run_capture01.py | 6', 'engine/acquisition/pdf_quality_check.py | 27', 'engine/agents/extractor.py | 12', 'engine/cloud/anthropic_extractor.py | 259', 'engine/cloud/base.py | 336', 'engine/cloud/openai_extractor.py | 239', 'engine/core/extraction_telemetry.py | 5', 'engine/core/review_spec.py | 6', 'engine/core/run_manifest.py | 165', 'engine/utils/ollama_client.py | 50', 'scripts/backfill_cloud_spans.py | 120', 'scripts/reparse_cloud_spans.py | 119', 'scripts/run_cloud_extraction.py | 223', 'scripts/run_pipeline.py | 54', 'tests/test_cloud_extraction.py | 27', 'tests/test_codebook_review_at_open.py | 2', 'tests/test_failed_close_reason.py | 8', 'tests/test_ollama_client.py | 144', 'tests/test_request_capture.py | 31', 'tests/test_restart_ollama_guard.py | 4', 'tests/test_restart_recovery_guard.py | 27', 'tests/test_review_paths.py | 8', 'tests/test_run_fault_predicate.py | 1', 'tests/test_selection_bound.py | 3', 'tests/test_u21_no_overlap.py | 58', 'tests/test_u29_cloud_call_record.py | 16', 'tests/test_u30_cloud_interrupt.py | 381', 'tests/test_u31_cloud_response_repair.py | 423', 'tests/test_u32_cloud_transports_agree.py | 298', 'tests/test_u33_cloud_max_cost.py | 495', 'tests/test_u34_cloud_retry_after.py | 335', 'tests/test_u35_cloud_opt_in.py | 767', 'tests/test_u36_cloud_prompt_codebook.py | 568', 'tests/test_u41_restart_opt_in.py | 517', '35 files changed, 4992 insertions(+), 748 deletions(-)'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
13 | codebook_spec | codebook_spec | one sha256 of codebook_spec_sha256.txt changed | DIFF codebook_spec | expected sha256 data/surgical_autonomy/extraction_codebook.yaml '00000000b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | source 12ao_close/codebook_spec_sha256.txt | found '89dbfa91b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
14 | fingerprint | fingerprint | a copy of the record with table abstract_screening_adjudication's sha256 changed (no database written) | DIFF fingerprint | expected --compare /home/ankitsarin/scratch/12ap-openscript-c/controls_fixed/fingerprint_record_planted.json 'IDENTICAL' | source 12ao_close/fingerprint_close.txt | found 'rc 1' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
15 | dbchecks | dbchecks | one line of dbchecks_close.txt changed | DIFF dbchecks | expected 12f_repro/dbchecks.py output byte-equal (R711(c)) True | source 12ao_close/dbchecks_close.txt | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
16 | pins | pins | pin_tuples_close.json with one character changed | DIFF pins | expected 12l_U04/pin_tuples.py output byte-equal True | source 12ao_close/pin_tuples_close.json | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
17 | retention | retention | one retention line's sha256 changed | DIFF retention | expected MATCH / MISMATCH by file sha256, none opened [23, 0] | source 12ao_close/retention_close.txt | found [22, 1] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
18 | probe_scratch | probe_scratch | a copy of the probe index with 12g_p10/new's hash changed | DIFF probe_scratch | expected requests equal / indexed [10, 10] | source 12ao_close/retention_close.txt | found [9, 10] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
19 | stage | stage | the stage line names one more entry | DIFF stage | expected ~/scratch/12q-u13-build/stage/ entries ['PLANTED.txt', 'RESTORE.txt'] | source 12ao_close/retention_close.txt | found ['RESTORE.txt'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
20 | held_files | held_files | one held file's sha256 changed in the list (the file itself hashed where it lies, not opened for content) | DIFF held_files | expected ~/scratch/12aj-open/between_sessions_read.txt sha256 / bytes / lines ['000000004e3aa88b8cf341fba87a40f1f33de742849a1ffca44a0987d62d462b', 22029, 311] | source 12ao_close/held_files_close.txt (R832(f)) | found ['7fd1a1724e3aa88b8cf341fba87a40f1f33de742849a1ffca44a0987d62d462b', 22029, 311] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
21 | clones | clones | the scratch root pointed at an empty directory | DIFF clones | expected the 23 clones the expected-values block names, present [] | source the plan's last expected-values block, its Scratch bullet | found ['12ao-open/recount', '12ao-close/units_clone', '12ao-close/recount_clone', '12ai-open/recount', '12ai-u41b/clone', '12ai-u30b/clone', '12ai-clna/clone', '12ai-close/recount_clone', '12aj-open/recount', '12aj-u31r/clone', '12aj-close/recount_clone', '12ak-open/recount', '12ak-u32a/clone', '12ak-close/recount_clone', '12al-open/recount', '12al-close/units_clone', '12al-close/recount_clone', '12am-open/recount', '12am-close/units_clone', '12am-close/recount_clone', '12an-open/recount', '12an-close/units_clone', '12an-close/recount_clone'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
22 | leftovers | leftovers_process | a process started after the baseline, its argv naming the repository; stopped by its pid after the run (pid 3178381, stopped: rc -15) | DIFF leftovers | expected processes of this lane (argv naming the repository or run_gate.sh, or pytest run in it), outside this run [] | source R753(d)(iii) | found ['3178381 sl1-control-sleep /home/ankitsarin/projects/evidence-engine 300'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
23 | leftovers | leftovers_unit | a gate-* unit file in a copy of the transient-unit directory | DIFF leftovers | expected gate-* transient user units [] | source the gate's transient unit gone after its run | found ['gate-sl1_control.service'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
24 | nightly | nightly_collection | the expected-nightly file's collection count changed (last read moved to 2026-12-16) | DIFF nightly | expected 2026-12-17 collection line True | source 12ao_close/expected_nightly_20261217.md | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
25 | nightly | nightly_ids | one id of collected_ids_12ao_close.txt changed (one only-nightly, one only-ref) | DIFF nightly | expected 2026-12-17 ids against collected_ids_12ao_close.txt: only-nightly / only-ref [0, 0] | source R655(b) | found [1, 1] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
26 | nightly | nightly_exit | a copy of the 2026-12-17 log with its exit line changed | DIFF nightly | expected 2026-12-17 exit-code line last 'pytest exit code: 0' | source 12ao_close/expected_nightly_20261217.md | found 'pytest exit code: 1' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
27 | nightly | nightly_tree | the close's engine HEAD named as 12f9437, an older engine tree (last read moved back) | DIFF nightly | expected 2026-12-17 engine tree of the HEAD it ran on (84339c2, reflog) equal to the close's True | source R749(b) | found False | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
28 | health | health_mode | a copy of the 2026-12-17 health log with its mode line changed | DIFF health | expected 2026-12-17 mode (by UTC day, R870(b) C) 'light' | source R812(a) / R813(b) | found 'full' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
29 | health | health_fail | a FAIL line appended to a copy of the 2026-12-17 health log | DIFF health | expected 2026-12-17 FAIL / TIMEOUT / ALERT lines 0 | source the health log | found 1 | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
30 | claude_config | cc_primer_classing | two commits in a claude-config clone: A changes a primer.md line outside this lane's lane lines; B changes one of this lane's lane lines (R871(b)(i)) | A bb2f8ac: reading yes, classed this lane's False; B a58a41b: classed this lane's True; lane-line DIFF yes | READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now bb2f8ac ['primer.md'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | UNPROVEN | PASS
31 | ollama | ollama_tags | a GET-only stub: (a) every lane model of ollama_reads.txt with its digest plus fifteen other tags; (b) one lane model's digest changed and one removed (R871(b)(ii)) | (a) 5 lane models + 15 other tags: lines naming the tag set 0; (b) deepseek-r1:32b digest changed: DIFF; gemma3:27b removed: DIFF, found None | baseline (the real server) rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | UNPROVEN | PASS
32 | ollama | ollama_digest | one digest in ollama_reads.txt changed | DIFF ollama | expected digest gemma3:27b '000000008eaf7fe2cfe0a3046c8384b68ba43a4435542c942f9db00a5f342203' | source 12ao_close/ollama_reads.txt | found 'a418f5838eaf7fe2cfe0a3046c8384b68ba43a4435542c942f9db00a5f342203' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
33 | ollama | ollama_version | the version in ollama_reads.txt changed | DIFF ollama | expected version '0.0.0' | source 12ao_close/ollama_reads.txt | found '0.21.0' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
34 | ollama | ollama_nrestarts | NRestarts in host_state_close.txt changed | DIFF ollama | expected NRestarts '9' | source 12ao_close/host_state_close.txt | found '0' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
35 | host | host_uname | the kernel release in host_state_close.txt changed | DIFF host | expected uname -r 'planted-6.17.0-1032-nvidia' | source 12ao_close/host_state_close.txt | found '6.17.0-1032-nvidia' | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
36 | crontab | crontab | the health job's crontab line in host_state_close.txt changed | DIFF crontab | expected the health job's crontab line ['5 7 * * * /bin/bash /home/ankitsarin/scripts/ollama_health_check.sh >> /home/ankitsarin/logs/ollama_health_cron.log 2>&1'] | source 12ao_close/host_state_close.txt | found ['0 7 * * * /bin/bash /home/ankitsarin/scripts/ollama_health_check.sh >> /home/ankitsarin/logs/ollama_health_cron.log 2>&1'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | PASS | PASS
37 | temp_root | temp_root | temp_root_close.txt lists another directory (a reading: printed as changed) | READING temp_root | was ['pytest-1'] (12ao_close/temp_root_close.txt (R647(c); a reading, never matched)) | now ['pytest-231', 'pytest-234', 'pytest-336', 'pytest-337', 'pytest-338', 'pytest-current'] | baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 1; exit 0 | PASS | PASS
38 | scratch_listing | record_scratch_listing | none: a record-only reading (no expected value to plant) | RECORD scratch_listing | 235 entries (the names in the record only: another lane's entry is counted, not named) | rc 0 | RECORD | RECORD
39 | snapshot_timer | record_snapshot_timer | none: a record-only reading (no expected value to plant) | RECORD snapshot_timer | NextElapseUSecRealtime=Fri 2026-12-18 10:31:52 UTC LastTriggerUSec=Thu 2026-12-17 10:30:44 UTC ActiveState=active | rc 0 | RECORD | RECORD
40 | (exit 2) | exit2 | --values names a missing file | REFUSED --values /home/ankitsarin/scratch/12ap-openscript-c/controls_fixed/no_such_values.json missing | rc 2 | PASS | PASS
41 | (exit 2) | exit2_record | --record outside ~/scratch | REFUSED --record /tmp/sl1_control_record_outside.txt is not under /home/ankitsarin/scratch (R870(b) H) | rc 2 | PASS | PASS
42 | (exit 3) | exit3 | a crash planted in 'plan' by SL1_CONTROLS=1 SL1_CONTROL_CRASH=plan | SUMMARY checks run 0; differences 0; excused 0; readings changed 0; CRASH in plan, traceback in the record; exit 3 | rc 3; traceback in the record True | PASS | PASS
43 | (exit 3) | exit3_one_flag | SL1_CONTROL_CRASH alone, without SL1_CONTROLS=1: no crash | SUMMARY checks run 1; differences 0; excused 0; readings changed 0; exit 0 | rc 0 | PASS | PASS
44 | (exceptions) | excused | the codebook_spec plant, excused in the values file | EXCUSED codebook_spec | expected sha256 data/surgical_autonomy/extraction_codebook.yaml '00000000b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | source 12ao_close/codebook_spec_sha256.txt | found '89dbfa91b5033f2b3dff713e36c7ecd0aa086739b5832059948b6f55b29ead82' | reason control: an excused difference | rc 0 | PASS | PASS

never scan of the script's code (502 code lines; docstrings and comments left out): 0 hit(s)
writes in the script's code, each to the --record path or beside it under ~/scratch (listed, not hits):
  line 58:          s . a = a ; s . repo = Path ( a . repo ) . resolve ( ) ; s . close = Path ( a . close_dir ) . resolve ( ) ; s .
  line 120:          meta = Path ( r . a . record ) . with_suffix ( f" .block { b [ 'number' ] } .json " ) ; meta . write_text ( jso

controls 44: PASS 42, RECORD 2, UNPROVEN 0; never-scan hits 0
at b1a1f2c (sl1_check.py ad947279…), the same controls: controls 44: PASS 40, RECORD 2, UNPROVEN 2; never-scan hits 0

```

## The reading run (2d)

The run was made at 05:07 UTC on Friday 2026-12-18, outside the day's window. I fetched both repositories first.
- **Values:** HEAD `d214e6b` and parent `b1a1f2c`, R871's file at the architect's hash, Block 269's metadata as committed, the band 1000–1221 s of R865(b), and no exceptions.
- **Git state:** both repositories' index, HEAD, FETCH_HEAD and refs were equal before and after the run.
- **The record** stays in scratch.

Its printed lines and exit code, `sl1_reading_12ap_openscript_c.txt`:

```
DIFF repo_state | expected status --porcelain [] | source a clean tree | found [' M docs/session-reports/tools/sl1_check.py', ' M docs/session-reports/tools/sl1_check_controls.py', '?? docs/session-reports/session-12/12ap_OPENSCRIPT_C/controls_12ap_openscript_c.txt']
READING claude_config | was - (R663(b): another lane's primer change, this lane's lane lines untouched) | now 47ff20f ['primer.md']
READING regeneration | was - Selection: the id list: Tier A 95, Tier B 8, 103 of 2112 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 95, Tier B 8, 103 of 2120 clauses in the log.
READING regeneration | was Named by: R672(d), R678(d), R683(f), R691(d), R692(f), R693(b), R701(f), R702(b), R709(c), R709(f), R710(c), R717(a), R719(e), R726(b), R729(e), R730(d), R737(e), R738(e), R751(d), R758(d), R779(c), R784(c), R797(c), R804(d), R806(d), R809(d), R810(c), R826(c), R834(b), R834(d), R835(f), R836(d), R842(e), R846(c), R862(a), R866(b). (STANDING_RULES.md (R766(b): a 'Named by' line that only appends)) | now Named by: R672(d), R678(d), R683(f), R691(d), R692(f), R693(b), R701(f), R702(b), R709(c), R709(f), R710(c), R717(a), R719(e), R726(b), R729(e), R730(d), R737(e), R738(e), R751(d), R758(d), R779(c), R784(c), R797(c), R804(d), R806(d), R809(d), R810(c), R826(c), R834(b), R834(d), R835(f), R836(d), R842(e), R846(c), R862(a), R866(b), R871(b).
READING regeneration | was Named by: R748(e), R753(e), R765(h), R778(f), R783(g), R796(g), R803(g), R811(g), R816(g), R825(g), R833(g), R841(g). (STANDING_RULES.md (R766(b): a 'Named by' line that only appends)) | now Named by: R748(e), R753(e), R765(h), R778(f), R783(g), R796(g), R803(g), R811(g), R816(g), R825(g), R833(g), R841(g), R870(b), R870(c).
READING regeneration | was Named by: R835(f), R836(d), R836(g), R837(a), R840(f), R841(f), R841(g), R842(e), R846(c), R847(h), R853(g), R860(f), R865(g), R866(b), R866(d). (STANDING_RULES.md (R766(b): a 'Named by' line that only appends)) | now Named by: R835(f), R836(d), R836(g), R837(a), R840(f), R841(f), R841(g), R842(e), R846(c), R847(h), R853(g), R860(f), R865(g), R866(b), R866(d), R871(b).
READING temp_root | was ['pytest-220', 'pytest-221', 'pytest-222', 'pytest-current'] (12ao_close/temp_root_close.txt (R647(c); a reading, never matched)) | now ['pytest-231', 'pytest-234', 'pytest-336', 'pytest-337', 'pytest-338', 'pytest-current']
SUMMARY checks run 25; differences 1; excused 0; readings changed 6; exit 1
exit 1
```

**Classing of each line.**
1. **`DIFF repo_state`, status.** The two tools files this brief changes, and its controls table, not yet committed at the run. This brief's work, not a fault.
2. **`READING claude_config`, `47ff20f`.** It prints as another lane's primer change, with this lane's lane lines untouched (R663(b)). The record classes `4a87cd2` as this lane's lane-line commit. **2d's first expectation held.**
3. **`READING regeneration`, the Selection line's clause count, 2112 → 2120.** The clauses of Blocks 267 to 269.
4. **`READING regeneration`, three "Named by" lines that only append** (R766(b)'s kind):
   - R663(b) gains R871(b);
   - R747(b) gains R870(b) and R870(c);
   - R834(b) gains R871(b).

   These were computed by comparing the record's regenerated file with STANDING_RULES.md.
5. **`READING temp_root`.** A reading (R647(c)).

**No line names the tag set.** The record holds the note "tags served: 20 (the reference names 5 lane models; …)". **2d's second expectation held.**

The record shows no nightly or health job since the last read.

## Findings

1. **R871's two faults are fixed, and each fix is proved both ways.** The two new controls fail at `b1a1f2c` and pass after; every earlier control passes on both scripts.
2. **Part (b) of `ollama_tags` held on both scripts.** It guards the unchanged digest checks, so on its own it proves nothing about the fix; part (a) carries the control's failure at `b1a1f2c`.
3. **The controls table's first line still reads "12ap-OPENSCRIPT-B 2b/2c".** That is the harness's fixed label. The sha256 it names is the fixed script's.

## Departures

1. **The two new controls use a `custom` row.** Their assertions need the record and more than one output line, which the harness's single-line `control()` does not cover.
2. **The column for the result at `b1a1f2c` comes from a second run of the same controls file on that script.** The two tables were merged by control name by `~/scratch/12ap-openscript-c/helpers/merge_table.py`, a scratch helper that is not committed.
3. **The read-out holds the two diffs, the table and the printed lines whole.** They were joined into the file by a one-off command; nothing in them was retyped.

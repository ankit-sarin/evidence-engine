CLAUDE CODE

================================================================================
SECTION 1 — RULING TO TRANSCRIBE (R871, PI ruling 2026-12-18 UTC; not on disk)
================================================================================

R871 is transcribed at item 0 of the brief below, by
docs/session-reports/tools/transcribe_ruling.py, as the next block of the decision log
(Block 269).
The lines between the two marker lines, exclusive of the markers, are the byte content of
the file the markers name. Write the file from those lines exactly: same characters, same
line breaks, one trailing newline. Never retype a ruling. The architect's independent
hash:
  r871.txt: sha256 a78dd275f45e1420053e7e56d4055414d9bc4af912c268c3a9b191cc49b02e14,
            3983 bytes, 51 lines, one trailing newline.

===== BEGIN r871.txt =====
RULING [evidence-engine 12ap-R871] — 12ap-OPENSCRIPT-B accepted; two faults of sl1_check.py
  fixed under the brief below before any validation run (the claude-config classing and the
  Ollama tag reading); one reading explained; the script not adopted; no standing rule
STATUS: PI ruling, 2026-12-18 UTC, session 12ap, on architect recommendation, on the PI's
  words "fix brief" and the 12ap-OPENSCRIPT-B final report (item 0
  e301d9b59bb615720a873c3fd67d9a7786140b03; build
  b1a1f2c4e0aa03c020f0bcf35934b298d84b790c). Transcribe at item 0 of the 12ap-OPENSCRIPT-C
  brief below, by transcribe_ruling.py, in the block after R870's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ap-OPENSCRIPT-B final report, quoted; wrapped lines joined): "Item 0 is
    e301d9b (ledger 0eb9f5f): R870 as Block 268, and the brief file."; "The build is
    b1a1f2c (ledger 684f6b2): three new tools files and 12ap_OPENSCRIPT_B/."; "42 controls,
    40 PASS, 2 RECORD, 0 UNPROVEN. The "never" scan found no hit."; "E1 held only in part.
    The script compares the plan and the rules files with HEAD's own blobs, so the work
    committed since 12ao_close/ prints no difference."; "ollama_reads.txt records only the
    five lane digests, so the tag list always reads as "changed" against the twenty tags
    the box serves. The digests themselves matched."; "Another lane's change to primer.md
    (47ff20f) is classed with this lane's lane-line commit (4a87cd2).".
  READ (the architect's clone at origin main b1a1f2c): the two commits in a straight chain
    on 3b150d2; docs/session-reports/tools/sl1_check.py
    (ad947279b62f158f39c16e5a0f82eeab926ee1aab43f00d056f9c0c8cc048a85, 524 lines): in
    c_claude_config, "kind = "ledger rows" if files == ["PROJECT_LEDGER.md"] else "lane
    lines / primer" if "primer.md" in files else "another change"", and a reading only for
    "another change"; in c_ollama, the digest of each name in ollama_reads.txt compared,
    then "r.reading("ollama", sorted(want), "ollama_reads.txt", sorted(tags)) if set(tags)
    != set(want)".
  READ (the PI's message stamped 2026-12-18 04:58 UTC, and the architect's message it
    answers): his words in STATUS; the three findings and the fix as put.
  INFERRED: none that a clause below rests on.

R871(a) — The 12ap-OPENSCRIPT-B final report is accepted as printed: item 0 e301d9b, ledger
  0eb9f5f; the build b1a1f2c, ledger 684f6b2; I3 held on the committed bytes. CC's
  departures 1 to 6 are accepted. The two checks that would open the dgx-infra lane's files
  stay out of the script, and an open keeps reading those values as its form does. This
  report needed a fix, so it is accepted by this ruling and not by SL2's dated line, whose
  form waits for the first clean report.
R871(b) — Two faults are fixed before any validation run (R870(b), J), each with a control
  that fails on the script at b1a1f2c and passes after the fix: (i) c_claude_config classes
  a commit that touches primer.md as this lane's only when the commit's diff of primer.md
  changes a line of this lane's lane lines, found by content from the close directory's
  lane-line file (R834(b)); any other primer.md change is another lane's, printed as a
  reading (R663(b)); (ii) c_ollama prints no reading for the set of tags the box serves:
  the digest of each lane model ollama_reads.txt names is the check, a missing model reads
  as a difference through its digest, and the count of tags served is a note.
R871(c) — The report's finding 1 needs no fix. The script pins the plan and the rules files
  to HEAD's blobs, and HEAD is pinned by the values file; what changed since the last close
  is the item-0 check's to assert, as R870(b), A, leaves it.
R871(d) — This ruling states no standing rule and changes none: the id list, the glosses
  file and STANDING_RULES.md are untouched at the item 0 that transcribes it, asserted by
  content. Next: the fix (the brief below), which stops for the PI; then P1's read.
===== END r871.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ap-OPENSCRIPT-C] — fix two faults of sl1_check.py (R871(b)), each
  proved by a control that fails before the fix and passes after; rerun every control. Item 0:
  R871 as the next block; this brief committed as pasted. No adoption; no standing rule. STOP.
PURPOSE: A tools fix in docs/session-reports/tools/: sl1_check.py and sl1_check_controls.py
  change; nothing else there. No engine change, no gate, no model load, no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The session 12ap-OPENSCRIPT-B ran in. If this block as pasted does not end with the line
  STOP-12AP-OPENSCRIPT-C, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: the plan (Block 269 by the tool, nothing else); 12ap_open/r871.txt;
  docs/session-reports/tools/sl1_check.py and sl1_check_controls.py; a new directory
  12ap_OPENSCRIPT_C/; ~/scratch/12ap-openscript-c/ (new); the claude-config ledger; git push on
  both. STOP / DO NOT TOUCH: as the 12ap-OPENSCRIPT-B brief's list, with
  ~/scratch/12ap-openscript-c/ in its place, and every other file of
  docs/session-reports/tools/ (sl1_values_template.json included) not one byte.

FORM: 12ap_OPENSCRIPT_B/brief_12ap_OPENSCRIPT_B.md (sha256
  ac8bb73bb4b3fd79af72ab3dc56f4300c5c9d99eab1aea8a1df1214ca21dcd61, 243 lines) for step 0, item
  0, the controls and the commit; read its Section 2 whole before step 0. This brief governs
  where they differ.

TIMING: as the 12ap-TRACE brief's TIMING, with the issue time the PI's message stamp, Thursday
  2026-12-17 20:58 America/Los_Angeles (UTC−08:00), which is 04:58 UTC on Friday 2026-12-18.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ap-OPENSCRIPT-B final report, as R871 quotes it): HEAD
    b1a1f2c4e0aa03c020f0bcf35934b298d84b790c, parent e301d9b, pushed, level, clean;
    claude-config at the ledger commit 684f6b2 or an accepted descendant.
  READ (the architect's clone at b1a1f2c; re-read on the box):
    R1. The plan sha256 a3c097132b21dbcd1aa2be74f19d1fef3a039a460e5449c2043e42adcb53bc84,
        4399082 bytes, 27358 lines, last line "The decision log in this file ends at R870.",
        225 "ends at" lines. The rules files at the 12ap-OPENSCRIPT-B brief's R1 hashes.
        sl1_check.py ad947279b62f158f39c16e5a0f82eeab926ee1aab43f00d056f9c0c8cc048a85, 524
        lines, with c_claude_config at :148 and c_ollama at :422 as R871 quotes them;
        sl1_check_controls.py 11ac7e01d55b64fdeaa1c40a67de65a8613d1e3cf60313c15dfe1b9054fc0965,
        231 lines.
    R2. The architect's dry run in a scratch clone of b1a1f2c: Section 1's r871.txt as Block
        269, item "item 0 of the 12ap-OPENSCRIPT-C brief", beside "the brief file it orders",
        sentence model, followed "12ap-OPENSCRIPT-C brief", prev_ends R870: --append "+62",
        nothing removed; the plan 27420 lines, last line "The decision log in this file ends
        at R871."; --check-plan "byte-identical True".
  INFERRED — BLOCKING (verify; false = STOP):
    I1. claude-config at 684f6b2 or a descendant, as the 12ap-TRACE brief's I1.
    I2. --append only appends: the plan's "−" count read and matched to zero.
    I3. Each of 2a's two new controls fails on sl1_check.py at b1a1f2c and passes on the fixed
        script; every earlier control still passes on the fixed script; the "never" scan finds
        no hit. Any other outcome = STOP before step 3.

CONTRACT (evidence under ~/scratch/12ap-openscript-c/):
  STEP 0 — Pre-check, as the 12ap-OPENSCRIPT-B brief's step 0 with R1 and I1 above.
  STEP 1 — Item 0, as the 12ap-OPENSCRIPT-B item 0 (e301d9b): r871.txt from Section 1 hashed
    against Section 1's hash; block269.json with R2's values, transcribed the commit's UTC
    date, made_date 2026-12-18, report "the PI's words "fix brief" and the 12ap-OPENSCRIPT-B
    final report (item 0 `e301d9b59bb615720a873c3fd67d9a7786140b03`; build
    `b1a1f2c4e0aa03c020f0bcf35934b298d84b790c`)", report_short with short hashes and no
    backticks; render, compare with Block 268's order, --append; the brief file
    12ap_OPENSCRIPT_C/brief_12ap_OPENSCRIPT_C.md written once and hashed; the check made from
    e301d9b's by replacement, its diff printed whole ("ends at" 225 to 226; staged exactly the
    plan, 12ap_open/r871.txt and the brief file; the rest as e301d9b's); check && commit;
    fingerprint --compare before and after the push; level; the ledger row.
  STEP 2 — The fix.
    2a. Controls first, added to sl1_check_controls.py and run on the script at b1a1f2c, where
        each must fail: (i) a claude-config fixture (a scratch repository built for it, never
        the real one) whose history since the close's ledger commit holds one commit that
        changes a primer.md line outside this lane's lane lines; the check must print it as
        another lane's change, a reading, and must not class it as this lane's lane lines; and
        a second commit that changes one of this lane's lane lines, which must be classed as
        this lane's and, the run broken, a difference; (ii) an Ollama fixture (the host key
        pointed at a stub in scratch serving GET /api/tags, /api/version and /api/ps) that
        serves every lane model ollama_reads.txt names with its digest plus fifteen other
        tags: no line may report the tag set; then the same stub with one lane model's digest
        changed and one removed: each reported as a difference by name.
    2b. The fix, to R871(b): in c_claude_config, a commit touching primer.md is this lane's only
        when its primer.md diff changes a line that is one of this lane's lane lines (the
        close directory's lane-line file, its "+" and "−" lines, by content); otherwise it is
        another lane's primer change, printed as a reading; in c_ollama, no reading on the set
        of served tags, the per-model digest checks unchanged, the count of served tags a note.
        Nothing else in the script changes; its diff is printed whole.
    2c. All controls rerun on the fixed script, the two new ones included: I3. The table,
        controls_12ap_openscript_c.txt, in the form of controls_12ap_openscript_b.txt, with a
        column for the result at b1a1f2c.
    2d. One reading run, as the 12ap-OPENSCRIPT-B brief's step 3, outside the window; 47ff20f
        must print as another lane's primer change and the tag list must print nothing. It
        validates nothing.
  STEP 3 — Commit: the two tools files; 12ap_OPENSCRIPT_C/12ap_OPENSCRIPT_C.md (the two
    diffs, the controls table, the reading's printed lines and their classing, findings,
    departures); controls_12ap_openscript_c.txt; the reading's printed lines as
    sl1_reading_12ap_openscript_c.txt. Staged set exactly those (asserted); the staged
    sl1_check.py the bytes the controls ran on. The hold-out scan and its negative control as
    the 12ap-TRACE brief's step 3. Fingerprint IDENTICAL before and after the push; level; the
    ledger row.

ACCEPTANCE GATES:
  G1. Step 0 matched; I1 held. G2. Item 0 one commit that passed its check; ledger. G3. I3
  held. G4. The reading run's two expectations of 2d held, or each miss reported. G5. Nothing
  changed but item 0's three paths, the two tools files and the new directory; fingerprint
  IDENTICAL; ledger.

OUT OF SCOPE: any change to the script beyond R871(b); adoption; validation; any other tool;
  P1; any lane work; any gate; /wrap.

CONTRADICTION HANDLING: as the 12ap-OPENSCRIPT-B brief's, with I3 above in place of its I3.

HANDBACK: Stop and report. Await the next brief or ruling in this session.
  STOP-12AP-OPENSCRIPT-C

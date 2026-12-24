CLAUDE CODE

================================================================================
SECTION 1 — THE RULING (R917; not in the decision log)
================================================================================

R917 accepts the 12aw-U1B final report, carries the PI's rulings on its gate, on INT-j12-7
and on the close, and is transcribed at item 0 of the brief below, by
transcribe_ruling.py, as Block 315. Below are two marker lines, each a whole line: the
first begins "===== BEGIN" and the second begins "===== END", and each names r917.txt. The
lines between them, exclusive of those two, are the byte content of r917.txt. Write the
file by program from those lines exactly: same characters, same line breaks, one trailing
newline. Never retype it. The architect's independent hash (R684(e)): r917.txt: sha256
166698f74deb6a909aea33860bd6322a46161eadd700bc11ba76bcb066daa900, 7893 bytes with its
line ends, 101 lines, one trailing newline. The ruling holds six marker lines of its
own, inside R917(b), R917(c) and R917(d), each beginning with two spaces and five
hyphens; they are lines of the file, and neither of this section's two marker lines is
one of them.

===== BEGIN r917.txt =====
RULING [evidence-engine 12aw-R917] — the 12aw-U1B final report accepted; the PI's rulings:
  U1B's gate, 1159.15 s, enters the series with nothing beside it, and a reading of
  R864(a) for short service units is adopted; INT-j12-7 is marked closed; session 12aw
  closes now; two more errors of the architect's
STATUS: PI ruling, 2026-12-24 UTC, session 12aw, on architect recommendation, on the PI's
  words "Close the session now" and "1b 2 A" and the 12aw-U1B final report (item 0
  bfb6bf59fad6ddcd6bd38e27eac531925857292f; engine commit
  77677a051638188ae3d5f94d684cd3233782d818; evidence
  210e98128e46262e94a7351c38cc22c6d9e6ac02). Transcribe at item 0 of 12aw-CLOSE by
  transcribe_ruling.py, in the block after R916's.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12aw-U1B final report, quoted; wrapped lines joined):
    "U1B is built, its gate is green, and everything is pushed.";
    "Engine commit: 77677a051638188ae3d5f94d684cd3233782d818.";
    "Evidence commit: 210e98128e46262e94a7351c38cc22c6d9e6ac02, pushed and level.";
    "Ledger: dbb6ce0, 8616a63, 2c4c2a6, one row each and no foreign rows.";
    "Summary: 3855 passed, 17 deselected, 1 xfailed, 2 warnings in 1155.91s; exit 0.";
    "Ids: only-gate 9, the new file's M1 to M8 with M7 twice; only-ref 0.";
    "Wall time (E5 held): 1159.15 s, inside 1029–1257 s.";
    "Other lanes' 37 short service units began and ended inside the window, 9.8 s together.";
    "Ollama journal, launch to exit: no entries, so there are no requests to count by endpoint.";
    "Hold-out reads: 30 files, none held out, every control as required."
  READ (the architect's clone at origin main 210e98128e46262e94a7351c38cc22c6d9e6ac02): its
    parent 77677a051638188ae3d5f94d684cd3233782d818, whose parent is
    bfb6bf59fad6ddcd6bd38e27eac531925857292f, whose parent is
    300fa2d2e982783c06b326d58967a07a508679e5, a straight chain;
    12aw_U1B/brief_12aw_U1B.md byte-identical to the architect's copy, sha256
    412ff355689f9eab731cf8cbf25d5db21f3457d9c6bc541d8f96507d6fc93997;
    12aw_U1B/gate_12aw_u1b/gate_wall.txt reading "wall: 1159.150732067 s";
    engine/acquisition/verify_downloads.py holding, in _match_file_to_paper,
    "if paper and Path(filename).name == canonical_filename("; and CLAUDE.md and
    docs/architecture/ differing from 300fa2d in three files, four lines put in and
    four taken out.
  READ (the PI's messages of this architect session): his words quoted in STATUS, given
    in reply to the three decisions (b), (c) and (d) carry; and his terminal's lines,
    pasted, for (a)'s last sentence: ps for pid 2074882 printed
    "2074882 Thu Dec 24 07:25:33 2026 Tl   claude", and after his own
    "kill -TERM 2074882 && kill -CONT 2074882" the same ps printed its header alone.
  INFERRED: none that a clause below rests on.

R917(a) — The 12aw-U1B final report is accepted as committed: item 0 bfb6bf5 (Block 314;
  r916.txt; the brief file), ledger dbb6ce0; the engine commit 77677a0, ledger 8616a63;
  the evidence 210e981 (thirty files, none held out), ledger 2c4c2a6. Its five
  departures are accepted. Its findings 1 and 2 are readings: the first is noted on
  INT-j12-8 at the next item 0. Its finding 3 is an error of the architect's, the
  eighth of this session: three clauses of the documentation lines R916(e) carried
  are true in one reading only; no line is changed now, and the three are carried to
  the next wording package's read. The lane's timing as the report gives it: step 0
  at 20:16:38 UTC, the engine commit at 20:18:45, the gate from 20:19:12 to 20:38:32,
  the last commit at 20:39:21. The earlier process of this CC session, pid 2074882,
  started 2026-12-24 07:25:33 UTC, was found stopped and was ended by the PI himself,
  from his own terminal, before the U1B brief was pasted; no wrap looks for it.
R917(b) — The gate, and a reading of R864(a): the PI's ruling, in his words "1b 2 A", on
  decision 1 as put, each on one line:
  ----- BEGIN decision 1 as put -----
  - **A. Enter this gate with nothing beside it, this gate only.** I keep asking each time.
  - **B. The same, and adopt a standing reading so I stop asking (recommended).** Proposed wording: "Under R864(a), service units of other lanes that begin and end inside a gate's window do not make the gate confounded where their run time inside the window, summed, is under 60 s and the journal's text of none names pytest or an encode. Anything more goes to the PI."
  ----- END decision 1 as put -----
  In it "I" is the architect. What is ruled: option B. The 12aw-U1B gate, 1159.15 s,
  is a standard gate on main at 77677a0, 3856 tests selected, green, its ids
  accounted for by the unit's nine new ones, inside the band in force; no full suite,
  no encode and no test run of another lane was seen beside it, and it was not
  launched at a hold's bound. It enters this host state's series, its twenty-fourth
  member, with nothing beside it. The series has twenty-four members, ten confounded.
  The reading, in the words put and approved, stands from here: under R864(a),
  service units of other lanes that begin and end inside a gate's window do not make
  the gate confounded where their run time inside the window, summed, is under 60 s
  and the journal's text of none names pytest or an encode; anything more goes to the
  PI. It is a reading for the rulings that enter gates, made by the architect and
  said to be so; it changes no word of R864(a) and is not entered in the rules file,
  as R887(b) and R893(b) are not; a brief or ruling that needs it cites it. From here
  the gate of record for counts and ids is 12aw_U1B/gate_12aw_u1b/: 3873 collected,
  3856 selected, 3855 passed, 1 xfailed, 17 deselected.
R917(c) — INT-j12-7: the PI's ruling, in the same words, on decision 2 as put, each on
  one line:
  ----- BEGIN decision 2 as put -----
  - **A. Mark it CLOSED (recommended).** The list goes to 201 rows.
  - **B. Keep it open** until the later unit that compares a PDF with its paper.
  ----- END decision 2 as put -----
  What is ruled: option A. INT-j12-7 is marked closed on U1 and U1B, by a closing
  note at the item 0 of the brief below. With it, two dated notes there, the
  architect's texts: on INT-j12-8, which stays open, its first finding fixed and
  three standing; and on INT-i12-77, its read and its move to the slow lane
  (R915(b)). No other row is marked or noted.
R917(d) — The close: the PI's ruling, in his words "Close the session now", on decision
  3 as put, each on one line:
  ----- BEGIN decision 3 as put -----
  - **A. Close the session now (recommended).** One brief writes the row notes and runs the closeout with its recount. Tonight's 09:00 UTC nightly (01:00 Pacific) will run on the new engine tree, and a closeout issued after that must first write a file saying what that nightly should show.
  - **B. One more unit first (U2: what a replaced PDF does to a paper's other records).** It needs two more design decisions from you before I can write it, on older file records and on whether a replaced PDF clears a person's confirmation.
  ----- END decision 3 as put -----
  What is ruled: option A. Session 12aw closes by the brief below, the closeout made
  by SL1's script (R885(c)). The recount that the option as put names is not made:
  R883(b)'s clause 7 has the recount and the row count made at package close only, and
  no package closed in this session. That wording was an error of the architect's,
  the ninth of the session. The closure gives the rows by arithmetic on the 12av
  recount, as a reading. The wrap ruling follows the closeout's report.
R917(e) — The count for session 12aw: one stop, upheld; nine errors of the
  architect's; three gates, one confounded and two with nothing beside them; four
  rulings of the PI's. One reading is adopted, (b)'s; no clause of the rules file is
  stated or changed.
===== END r917.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12aw-CLOSE] — close session 12aw, the closeout made by SL1's script
  (R885(c)). Item 0 (R917 as Block 315; three row notes, one of them closing INT-j12-7;
  this brief committed as pasted); sl1_check.py once at the pinned bytes; then the
  closeout commit: 12aw_close/, the band, the closure and the 12ax expected-values
  block; the lane line drafted, not applied. No recount (D7). STOP for the architect;
  the wrap ruling follows the report.
PURPOSE: Record session 12aw, the first to work the slow lane under SL3 since P1 closed:
  one Phase A read and two units. Operational: two docs commits, git, reads. No engine,
  test, script, spec, codebook, tools or rules-file change. No gate, no pytest run, no
  model call, no live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12aw-U1B, continuing. If this block as pasted does not end
  with the line STOP-12AW-CLOSE, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: medium
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (three row lines each lengthened by one
  note, and Block 315 appended by the tool, at item 0; one run of lines put in above
  the line "## Decision log" at step 2; nothing else); 12aw_U1B/r917.txt (new); a new
  directory 12aw_CLOSE/ (brief_12aw_CLOSE.md, notes_12aw_close.py,
  notes_12aw_close.tsv); a new directory 12aw_close/; ~/scratch/12aw-close/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): as the form's list, with 12aw's names in
  place of 12ar's; and the three fast branches, here and on origin; and data/; and
  every file under ~/scratch/12aw-open/, ~/scratch/12aw-keyread/, ~/scratch/12aw-u1/ and
  ~/scratch/12aw-u1b/, the three held-out files of D12 among them, which are hashed
  where they lie and not opened.

PATHS: a name of the form 12xx_<name>/ is a directory of docs/session-reports/session-12/,
  and a tool is named by its file name under docs/session-reports/tools/. ~/scratch names
  are written whole. Every repository script is run with .venv/bin/python (R656(d)), and
  the script and every check with both provider key names removed from the environment
  (R896(c)). Every text this brief carries between markers, and the brief file, is
  written by a program from the session's transcript of this paste, never retyped
  (R887(a)). A chain in which a later command must not run after a failed one is joined
  with && throughout or is one script file under its own bash (R913(c)).

FORM (R784(g)(iv)): two files, each read whole before anything is composed, and the
  report says so before step 0.
  The closeout's form is 12ar_CLOSE/brief_12ar_CLOSE.md (sha256
  fe55e1d276669808a771e09f525cf8c0ded0e9c6be4a7325ecd3fb72df2092e6), its Section 2, and
  through it its own forms. The nearest brief written by that form in a session whose
  engine tree changed is 12av_CLOSE/brief_12av_CLOSE.md (sha256
  c369b637b895e5468a5832aff491698ecab066320a033f337c711d96e0d14be2), read with R911(b),
  R911(c), R912(b) and R912(c), which amended it; its worked example is the 12av
  closeout (2216d99e6de1b89466f45c699ea9a5201e8c09f5, 12av_close/), with the plan's
  paragraph that begins "Session 12av closed" and the block after it. What that brief
  orders for a recount does not apply (D7).
  Steps 0, 1S and 2a to 2h are the form's steps of the same names with 12aw's sources:
  where it says 12ar read 12aw, where it says 12aq read 12av, where it says 12as read
  12ax, and its R5 stands as it is. Step 1 is written here in full.
  Where this brief and a form differ this brief governs; a form's step with no 12aw
  source is reported as not done, with its reason. Where either disagrees with a tool or
  the record, the tool and the record govern and the difference is a finding (R732(a)).
  Read from the rules file before step 0, whole: R883(b), R885(c), R890(b), R890(c),
  R869(c), R864(a), R664(b) and R812(a).
  The deltas from the closeout's form:
  D1. Item 0: one block, R917 from Section 1 in the model form, and three row notes
      (1b). No dated line: R917(a) accepts the 12aw-U1B report. No row opened. No
      standing rule and no rules file: R917(b)'s reading is not entered there.
  D2. Units: two slow-lane units landed under SL3, U1 at
      da7131064344f57942f5a3f18b8aa98e6a3ef03d and U1B at
      77677a051638188ae3d5f94d684cd3233782d818, after one Phase A read
      (12aw_KEYREAD/). They are not fix units of P1: P1's fix units 41, done 41; P1
      closed; no dated units line is written. The engine tree changed twice: on the
      five engine paths, engine/acquisition/verify_downloads.py and
      tests/test_verify_downloads.py changed and two test files were added; beside
      them the two files of docs/inventory/, and four documentation lines in
      CLAUDE.md, docs/architecture/modules.md and docs/architecture/pipeline.md
      (R916(e)). No def changed is REACHED by the reach program's seeds
      (12aw_U1/reach_12aw_u1.txt, 12aw_U1B/reach_12aw_u1b.txt).
  D3. Rows: one CLOSED at this item 0, INT-j12-7 (R917(c)); INT-j12-8 and INT-i12-77
      noted there and OPEN; INT-i12-77 moved to the slow lane (R915(b)). None opened.
  D4. One stop in 12aw, the U1 brief's first paste at its TIMING, upheld (R916(a)).
      Nine errors of the architect's (R914(c), R915(a), R916(c), R917(a), R917(d)).
  D5. The reference gate for counts and ids is U1B's: collected_ids_12aw_close.txt is a
      copy of 12aw_U1B/gate_12aw_u1b/collected_ids.txt, cmp equal, set against
      12av_close/collected_ids_12av_close.txt in ids_vs_12av_close.txt, EXPECTED
      only-gate 21 and only-ref 0, the twelve ids U1 added and the nine U1B added,
      each listed. The durations the next gate is set against are that gate's, the
      last that entered with nothing beside it (R917(b)): durations_12aw_u1b.txt is a
      copy of 12aw_U1B/gate_12aw_u1b/durations_12aw_u1b.txt, cmp equal. It holds
      every test the tree collects, and the expected-values block says so.
  D6. The band (R864(a)): the series on this host state is twenty-four, the twenty-one
      of 12av_close/band_computation.txt, then 1189.69 (12aw-OPEN), confounded by
      R914(b), then 1175.99 (12aw-U1), entered with nothing beside it by R916(b), then
      1159.15 (12aw-U1B), entered with nothing beside it by R917(b). Ten are
      confounded. The four inputs are the last four that entered with nothing beside
      them: 1144.65 (R900(b)), 1144.90 (R905(b)), 1175.99 (R916(b)) and 1159.15
      (R917(b)), each from its gate_wall.txt at full precision. The line the next
      script reads is followed in its parentheses by the words between the markers,
      without the six leading spaces:
      ----- BEGIN the band line's parentheses -----
      the band for 12ax, computed under R864(a); the wrap ruling records it; the band in force for 12aw was 1029–1257 s (R913(b))
      ----- END the band line's parentheses -----
      Beside the series, as a reading: the gates of the mean selected 3,829, 3,828,
      3,847 and 3,856 tests.
  D7. No recount is made. R883(b)'s clause 7 has the recount and the row count made at
      package close only, and no package closed in 12aw; the option as R917(d) quotes
      it named a recount, which was the architect's error in the wording put, the
      ninth of the session, and is not followed. The form's 2c is not done. The rows
      are given in the closure as a reading and said to be one: 202 by the 12av
      recount (12av_close/recount_12av_close.json); one row closed since, INT-j12-7,
      Class 1 in P4 (R917(c)); 201 by that arithmetic, by class 67 / 33 / 101, P4
      holding 33; by lane 137 SLOW and 64 FAST with INT-j12-8, INT-j12-10, INT-av12-1
      and INT-i12-77 counted slow (R906(b), R907(c), R910(b), R915(b)), and 138 and 63
      with C38 counted slow as well (R901(d)). The next recount is the next package
      close's, and its out-set will hold INT-j12-7. Beside the reading, computed by
      this step and printed: the number of lines of the plan at the item-0 commit
      that hold the closing mark, EXPECTED 87, one more than at
      210e98128e46262e94a7351c38cc22c6d9e6ac02.
  D8. The jobs: exactly the health runs and nightlies that the script's run of 1S read.
  D9. The script's printed lines and their classing are committed in 12aw_close/ as
      sl1_printed_12aw_close.txt and sl1_explained_12aw_close.txt.
  D10. A new expected-nightly file, 12aw_close/expected_nightly_20261225.md, in the form
      of 12av_close/expected_nightly_20261224.md, from U1B's gate: it governs a nightly
      on the engine tree of this closeout's HEAD. The engine tree changed at da71310
      and at 77677a0, so 12av_close/'s file no longer governs a nightly that runs
      after them.
  D11. The diff files, with 2216d99, the 12av closeout, as the session's base:
      diff_engine_since_2216d99.txt, the two longer diffs from the same bases as
      12av_close/'s, and diff_tools_since_2216d99.txt. EXPECTED: the engine diff names
      the four files of D2 on the five engine paths and ends
      "4 files changed, 459 insertions(+), 55 deletions(-)"; the tools diff is its
      header alone.
  D12. The held files: the fourteen of 12av_close/held_files_close.txt and the twelve
      listed beside them, each found where it lies; and three more, held out in 12aw
      and listed in that file's form with their rulings, each hashed where it lies
      and not opened: ~/scratch/12aw-open/hold_snapshot.txt and
      ~/scratch/12aw-open/gate_12aw_open/host_snapshot_before_gate.txt (R914(a)), and
      ~/scratch/12aw-u1/b0_parent_acceptance.txt (R916(a)). Seventeen.
  D13. The rehearsal (the form's 2g2) is ordered again, task-only: the scratch copy is
      ~/scratch/12aw-close/rehearsal/12aw_close/, its stand-in a byte copy of
      12av_close/lane_line_12av_r913.txt, its printed lines
      12aw_close/sl1_rehearsal_12aw_close.txt. It is run only after the closure and
      the block are proved to be in the working plan (R911(c)). It passes if it exits
      0 and prints no line of difference, refusal or excuse; a reading it prints is
      classed in the committed file. Its failure is handled as the form's 2g2 says.
  D14. The hold-out scan of the form's 2h(v) uses the needle list
      ~/scratch/12ar-ctrl/needles_other_homes.txt and no other needle; a file whose hit
      token the record already holds is kept (R898(a)). Beside it, this brief's own
      term (R908(c)): every file 12aw_close/ would hold that is a host read (the
      host-state file, the health and nightly reads, the Ollama reads, the temp-root
      listing) is read by the second read of 12aw_open/brief_12aw_OPEN.md's 4a, as
      R914(c) reads it, with R911(b)'s pass, the two own roots being the repository's
      and ~/scratch/12aw-close written out in full, and its three controls each over a
      copy from which every line with a candidate that does not pass has been taken
      out; a file with a candidate that does not pass is not committed as it stands:
      it is reported by name, and the closeout commit waits for a ruling. By hand, and
      said to be by hand: a file this commit would add that names a unit, a worktree
      or a project of another lane which the record does not already hold has each
      such name reworded to its kind, by program, nothing else in the file changed,
      before the commit (R912(c)).
  D15. The closure and the block (the form's 2g), in the 12av block's element order with
      12aw's content, each figure from a committed file or a command's output. The
      closure line: closed on the closeout commit's UTC date; opened 2026-12-24 on
      2216d99, the 12av closeout, by the 12aw-OPEN brief, with its opening gate. The
      briefs in order, each with its ruling and its file's sha256: 12aw-OPEN (R911,
      R912 and R913, Blocks 309 to 311), 12aw-KEYREAD (R914, Block 312), 12aw-U1
      (R915, Block 313), 12aw-U1B (R916, Block 314), 12aw-CLOSE (R917, Block 315). The
      slow-lane paragraph, in the place of the form's package paragraph: the first
      Phase A and the first units under SL3 since P1 closed; the read of INT-i12-77
      with INT-j12-7 and INT-j12-8 (12aw_KEYREAD/: 56 paths in 35 files, one whose
      trigger under R596(c) is YES; eleven design choices; eight units proposed); the
      PI's rulings on three of the choices (R915(c), (d), (e)); U1 and U1B, each with
      tests that failed on the parent, one engine commit and one gate; the error in
      U1's contract that U1B corrected (R916(c)); the four documentation lines
      (R916(e)); the times the read and the two units took on the box, from R915(a),
      R916(a) and R917(a). Three gates: 12aw-OPEN's, its concurrent-jobs cell
      "confounded (R914(b)): an encode of about 4 s, test runs of other lanes 850 s summed and 334 s of wall, ten side-by-side runs that named 48 test files"
      ; U1's, its cell "nothing beside it (R916(b))"; and U1B's, its cell
      "nothing beside it (R917(b))". The rulings paragraph: R914 to R917 one line
      each; R917(b)'s reading of R864(a) for short service units, not entered in the
      rules file; R915(b), INT-i12-77 to the slow lane. The rows paragraph: one row
      CLOSED, INT-j12-7; no recount, and the rows as D7's reading has them. Carried
      forward: INT-j12-8's three standing findings, and the units the read proposes
      for them and for INT-i12-77, none made, with its design choices D3 to D9 and
      D11, none ruled; the findings of the read-out's section 8, each to be set
      beside the inventory before a disposition (R915(a)); the three clauses of the
      documentation lines for the next wording package's read (R917(a)); what R864(a)
      still leaves open, for the PI with the tools change: a series of units above
      R917(b)'s bound, a model another lane has loaded, and which of two measures its
      second test means (R914(b)); the launcher's snapshots, first on the tools
      list; the seventeen held files; INT-av12-1 for a lane read; INT-j12-10 with its
      question for the PI; and the items the 12av closure carried that 12aw did not
      touch. Its last line:
      "**Session 12aw closed.** Next: session 12ax, fresh."
      Then the block, its first line
      "Expected values at session-12ax open, as at this closeout (<the commit's UTC date>):",
      in the form of the block the 12av closeout wrote, with 12aw_close/'s files: HEAD
      the 12aw closeout commit; the decision log ending at R917, the wrap ruling at
      the next item 0; the script run with --close-dir
      docs/session-reports/session-12/12aw_close at R890(b)'s two pinned hashes; the
      engine tree 77677a0's on the five engine paths; the gate's counts and ids from
      U1B's gate, its wall time against the band 2d computes, its durations against
      12aw_close/durations_12aw_u1b.txt as D5 says; R917(b)'s reading beside the
      lines on what makes a gate confounded; the nightlies per
      12aw_close/expected_nightly_20261225.md; the pre-tag list as D7's reading has
      it, said not to be a recount; the other bullets as that block has them. Its
      Scratch bullet begins "- **Scratch:**" and names in backticks exactly four
      clones, `12aq-close/recount_clone`, `12at-close/recount_clone`,
      `12au-close/recount_clone` and `12av-close/recount_clone`; the 12aw scratch
      directories are named there with a trailing slash and no backticks. Then
      "12ax's first items, in this order": 12ax-OPEN, by the script; then what the PI
      rules next.
  D16. The lane line (the form's 2f), ~/scratch/12aw-close/lane_line_12aw.txt, in the
      form of 12av_close/lane_line_12av_r913.txt, its "+" lines' content the
      closure's: the closeout commit and its parent; the plan's sha256, bytes and
      lines; the log ending at R917; one Phase A read and two slow-lane units landed,
      one Class 1 row CLOSED, 201 rows by arithmetic on the 12av recount and not
      recounted; no def changed under engine/ REACHED; three gates, 1189.69 s
      confounded, 1175.99 s and 1159.15 s with nothing beside them; the series
      twenty-four, ten confounded; the band for 12ax; one stop and nine errors of the
      architect's; fix units 41, done 41; P1 closed; pins unchanged; seventeen held
      files in no backup; `12aw_close/expected_nightly_20261225.md` governs the
      nightlies while the engine tree is `77677a0`'s; next, 12ax-OPEN. Not applied.

TIMING: valid from issue. The issue time is the PI's message stamp, Thursday 2026-12-24
  12:42 America/Los_Angeles (UTC-08:00), which is 20:42 UTC on Thursday 2026-12-24; it
  is that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). At step 0, if the clock is inside a day's window or within 75 minutes before
  one opens: STOP, write nothing. At step 0, if the repository's logs/ holds a nightly
  log dated 2026-12-25 or later: STOP, write nothing, and say so; that nightly ran on
  the new engine tree, which no expected file yet governs, and the architect reissues
  this brief with it predicted. Within 15 minutes of an opening no commit is made: hold
  with the work on disk and report. Every date and opening is read from date -u. The
  block's transcribed date and the notes' date are the item-0 commit's UTC date; the
  block's made date is the ruling's own, 2026-12-24.

ASSUMPTION LEDGER (load-bearing only):
  READ (the architect's clone of origin main at 210e98128e46262e94a7351c38cc22c6d9e6ac02):
    R1. Its parent 77677a051638188ae3d5f94d684cd3233782d818. The plan: sha256
        a2a4fb0864e305ac5ce1581060505f605a60b78bb9298bcb34194f91795e9f4a, 5194664 bytes,
        32701 lines, last line "The decision log in this file ends at R916.", last block
        314; 86 of its lines hold the closing mark; 219 are six-cell rows whose first
        cell begins "INT-"; 37 begin "*Dated ", and 5 of those begin
        "*Dated line, no note (R869(c), SL2), ". The rows of INT-j12-7, INT-j12-8 and
        INT-i12-77 are each there once as a six-cell row, none with the closing mark.
    R2. The architect's dry run of item 0 on a copy, the date 2026-12-24, the brief file
        and the notes program and its output stand-ins, the three notes put in by the
        architect's own program: r917.txt written from Section 1's text hashed to
        Section 1's value; three lines differed in place and each was its old line
        with a note put in before its closing " |"; the lines holding the closing mark
        went from 86 to 87; the append printed "appended Block 315 (R917): +112" and
        --check-plan
        "Block 315 (R917): byte-identical True; generated 13867 B, plan 13867 B"; the plan
        then had 32813 lines and 5211339 bytes, the whole file with its line ends; git
        diff --numstat read 115 and 3. Its sha256 is not carried: it holds the date.
        Every term of 1e was run on it through checklib.py at the pinned bytes and
        held, (v) aside: O1 on the five paths; O2; (ii) by the architect's own lines;
        O4's append, 13867 B and 112 newlines; O5, 314 to 315, 271 to 272, 37 to 37, 5
        to 5, 219 to 219 and 1 to 1; O3 over seventy-eight files. The controls for O1,
        O4's append and O5 did not hold, as planted. NOT RUN: (v) and its control, and
        (vi)'s two controls on the notes.
    R3. The architect ran sl1_check.py's checks values, plan, rules_files, regeneration,
        diffs, codebook_spec and repo_state on that dry run, committed in a scratch
        clone, with --close-dir 12av_close and 1S's values. Together they printed:
        sixteen READING lines in regeneration, the first between the markers and
        fifteen that begin "READING regeneration | was Named by:" and only append ids
        of rulings after R905; three DIFF lines in diffs, one for each of the bases
        9c74930, 977c499 and f4a5586, because the engine paths changed at da71310 and
        at 77677a0; and one DIFF line in repo_state that begins as the second pair of
        markers has it, for the same reason. The sixteen regeneration lines, in order,
        each with its line end, hash to
        baedea6bdd7bd57ab80b7c2c5a2605ec97d4657e4571cdc64d82180429a0683b; they hold no
        date. The three diffs lines, each with its line end, were 937, 5482 and 10772
        bytes, sha256
        3d4ce6e50f7f91cbf5e7cf39b8242d7f99071511bcfc01365515be12597d50f7,
        f50842eb6dd219832c4dab6ec4c3e96d035e3c65d62e8a675169d02f08f4d877 and
        c75801c9024a2799575e2327dea8ba52ed8915319dd3cc523726cc9aca2804a7. A fifth DIFF
        line, ahead of origin, was the dry run's own, the clone not being pushed; the
        box will not print it. The other checks read the box, and the architect did
        not run them.
        ----- BEGIN the predicted Selection line -----
        READING regeneration | was - Selection: the id list: Tier A 102, Tier B 8, 110 of 2281 clauses in the log. (STANDING_RULES.md (the log's clause count moves with each block)) | now - Selection: the id list: Tier A 102, Tier B 8, 110 of 2344 clauses in the log.
        ----- END the predicted Selection line -----
        ----- BEGIN the start of the predicted repo_state line -----
        DIFF repo_state | expected engine tree diff from the close's HEAD 948138f '' | source 12av_close/diff_engine_since_*.txt header | found
        ----- END the start of the predicted repo_state line -----
    R4. 12av_close/ holds 32 files; there is no 12aw_CLOSE/ and no 12aw_close/; 12aw_U1B/
        holds thirty-one files and no r917.txt. The gate walls:
        12aw_open/gate_12aw_open/gate_wall.txt reads "wall: 1189.688434508 s",
        12aw_U1/gate_12aw_u1/gate_wall.txt "wall: 1175.994336160 s" and
        12aw_U1B/gate_12aw_u1b/gate_wall.txt "wall: 1159.150732067 s".
        12aw_U1B/gate_12aw_u1b/collected_ids.txt is
        54507709c13efd015e848d3790ef020afc24761c4951fa779966b991bffd2d50, 3856 lines,
        twenty-one ids more than 12av_close/collected_ids_12av_close.txt and none
        fewer; its durations_12aw_u1b.txt is
        e631da12de000fefc7e0667d09d85a0c994cfb9c4c6d65b048e7ecf5a38ac2f2. git diff --stat
        between 2216d99 and HEAD on the five engine paths ends
        "4 files changed, 459 insertions(+), 55 deletions(-)", and on
        docs/session-reports/tools it is empty.
    R5. The rows, D7's reading: the architect ran 12av_close/recount_12av_close.py on
        its nineteen plans in a scratch clone, where it reproduced its JSON (sha256
        3ae665524bf65a8ba57506f1807b12ec8654d178c395d1afcbcc5656741ccc73); and then its
        counting lines, its own expectation left out, on the dry run's plan. They
        gave: rows out one, INT-j12-7, Class 1 in P4; rows in none; of the 202 the 12av
        recount left, 201 left, by class 67 / 33 / 101, P4 holding 33. That run is the
        architect's and is no recount of record.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 210e98128e46262e94a7351c38cc22c6d9e6ac02 on main, proved by git cat-file
        -e (R783(d)), the tree clean and level with origin after a fetch, one worktree;
        the plan at R1's values; the tools at R890(b)'s pinned bytes; the two form
        files at FORM's hashes.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows (R862(a)); the commit the 12aw-U1B report gives as
        2c4c2a6 is HEAD or an ancestor of it, each commit after it classed by lane.
    B3. The needle list is present and holds at least one line.
    B4. The three rows are as R1 has them.
    B5. The three files of D12 are present where D12 names them. EXPECTED, a reading:
        their sha256, bytes and lines as R914 and R916 carry them from the reports,
        9b6b30616af212e55b1e7a629901b146de703196cfe0d3af5800b12c900e7643 at 2553 bytes and
        12 lines, 044078af81696534fbd9c279a1725073bf638dc39f750b7309fb3e323a8a1582 at
        3659 bytes and 41 lines, and
        544f6113b3adbf446d7d4320a3fce443d81997736e4d0b6a4e046bd265916449 at 26919 bytes
        and 502 lines; the list records what the box measures.
  INFERRED — expectation (report a mismatch, continue):
    X1. R2's and R3's figures, each beside the box's; the three diffs hashes of R3 are
        a reading, the box's git deciding the lines' exact text; with the commit on
        another UTC date the byte and line figures of R2 hold.
    X2. The band, from two-place figures, the full precision governing: mean 1156.17;
        x0.9 1040.556; x1.1 1271.791; inward 1041–1271 s. The reading beside it, the
        last four standard gates of every kind, 1284.23, 1189.69, 1175.99 and 1159.15:
        mean 1202.27; inward 1083–1322 s.
    X3. D7's figures: 87 lines with the closing mark at the item-0 commit; the six-cell
        INT- rows 219 at 2216d99 and at the item-0 commit.
    X4. D5's 21 and 0; D11's two expected results; retention 23 MATCH and 0 MISMATCH;
        dbchecks_close.txt, pin_tuples_close.json and codebook_spec_sha256.txt
        byte-identical to 12av_close/'s.
    X5. The rehearsal exits 0 and prints no line of difference, refusal or excuse.
    X6. The script reads the 2026-12-24 health run and nightly, the nightly against
        12av_close/expected_nightly_20261224.md, and prints nothing for either: that
        nightly ran before U1's engine commit.

CONTRACT (steps, in order; evidence under ~/scratch/12aw-close/):

  STEP 0 — As the form's step 0: date -u against TIMING; the nightly logs' dates against
    TIMING; pwd and the branch; git fetch in both repositories; B1 to B5; 12aw_CLOSE/,
    12aw_close/ and ~/scratch/12aw-close/ absent, the last then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12aw_U1B/r917.txt from Section 1's marker lines, by program, one write, hashed
        straight after (R738(b)) against Section 1's hash. A mismatch = STOP (R739(b)).
    1b. The three notes, composed by a program committed with its output as
        12aw_CLOSE/notes_12aw_close.py and 12aw_CLOSE/notes_12aw_close.tsv, made from
        12av_FL7/notes_12av_fl7.py where that serves, its diff against it printed. The
        note texts are read from the brief file of 1d, which is written first, never
        retyped. Each note is appended at the end of the last cell of its row, the
        six-cell row B4 found, a single space before it, the row's closing " |" after
        it; it holds no "|" (R656(b)). Before the plan is written, each note is printed
        beside its row id, and the most recent closed row of the same table is quoted
        with its note, so that the place and the form are the record's (R732(a));
        where the record's form differs from this step's, the record governs and the
        difference is a finding. <date> is the commit's UTC date. Each note is between
        its markers, without the eight leading spaces, on one line:
        ----- BEGIN the closing note of INT-j12-7 -----
        *Note <date> (12aw-CLOSE item 0, R917(c)):* **CLOSED** on the slow-lane unit U1 and its follow-up U1B (R915(f), R916(d)), each one engine commit that holds its tests and its fix, `da7131064344f57942f5a3f18b8aa98e6a3ef03d` and `77677a051638188ae3d5f94d684cd3233782d818`, by R917(c): the unit's cases for this row failed on the parent and pass after (`12aw_U1/12aw_U1.md`, K1 and K3; `tests/test_u1_verify_downloads_name_and_path.py`), and each engine commit has its gate, green (`12aw_U1/gate_12aw_u1/`, `12aw_U1B/gate_12aw_u1b/`). A PDF's canonical name is now built on the paper's own `papers.id`, so two papers no longer share one name or one stored path (R915(d)), and a name that begins with a number is read back as a paper's only where it is, whole, that paper's canonical name (R916(c)). Not this row's, and open: a file matched to a paper on the key alone, by a bare number or an `EE-` name (INT-j12-8, INT-i12-77). Class and package unchanged.
        ----- END the closing note of INT-j12-7 -----
        ----- BEGIN the dated note of INT-j12-8 -----
        *Note <date> (12aw-CLOSE item 0, R917(c)):* read by the slow lane's Phase A (`12aw_KEYREAD/12aw_KEYREAD.md`) and worked in part by the units U1 (`da7131064344f57942f5a3f18b8aa98e6a3ef03d`) and U1B (`77677a051638188ae3d5f94d684cd3233782d818`). Fixed, its first finding: the path stored for a paper is now that of a file the run validated, under the name the file has when the run ends; a name that is taken is never overwritten, and the conflict is reported (R915(e)); the summary's count of renames is now of renames made. Standing, each for a unit not yet made: a file matched to a paper on the key alone, by a bare number or an `EE-` name (R596(d)); the repointing of every `full_text_assets` row of a paper (R602); and a replaced PDF leaving `HUMAN_CONFIRMED` standing (R908(b)). A reading of U1B's report that opens no row: where a paper's author or year changes after its file was named and a second valid file is then saved under the bare number, the newer file is recorded and the older one is listed as unmatched, with no conflict reported (R917(a)). The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-j12-8 -----
        ----- BEGIN the dated note of INT-i12-77 -----
        *Note <date> (12aw-CLOSE item 0, R915(b)):* read by the slow lane's Phase A (`12aw_KEYREAD/12aw_KEYREAD.md`): 56 paths in 35 files, 29 that read a paper key and 27 that write one; R596(c)'s trigger is YES for one of them, `verify_downloads` reading an `EE-` file name on `ee_identifier`, and R596(d)'s cross-check is absent in 27 of the 29 that read. The class is not lowered (R915(b)). The row moves to the slow lane, whole (FL1), by R915(b); the lane list of record is not edited. `papers.ee_identifier` gets no writer, and no new join or name is built on it (R915(c)). The read's design choices D3 to D9 and D11 are not ruled, and none of the units it proposes for this row is made. The row stays OPEN. Class and package unchanged.
        ----- END the dated note of INT-i12-77 -----
        The plan as it stands after the notes is copied to
        ~/scratch/12aw-close/plan_after_notes.md and hashed.
    1c. ~/scratch/12aw-close/block315.json: tag R917; transcribed = the commit's UTC
        date; item "item 0 of the 12aw-CLOSE brief"; made_by PI; made_date 2026-12-24;
        session 12aw; sentence form model, followed "12aw-CLOSE brief"; prev_ends R916;
        and the three values between the markers, each without the eight leading
        spaces, on one line:
        ----- BEGIN 315 beside -----
        the three notes, r917.txt, the notes program and its output and the brief file it orders
        ----- END 315 beside -----
        ----- BEGIN 315 report -----
        the PI's words "Close the session now" and "1b 2 A" and the 12aw-U1B final report (item 0 `bfb6bf59fad6ddcd6bd38e27eac531925857292f`; engine commit `77677a051638188ae3d5f94d684cd3233782d818`; evidence `210e98128e46262e94a7351c38cc22c6d9e6ac02`)
        ----- END 315 report -----
        ----- BEGIN 315 report_short -----
        the PI's words "Close the session now" and "1b 2 A" and the 12aw-U1B final report (item 0 bfb6bf5; engine commit 77677a0; evidence 210e981)
        ----- END 315 report_short -----
        Render to stdout and read the header as one sentence; then --append; then
        --check-plan. A refusal = STOP, nothing committed.
    1d. 12aw_CLOSE/brief_12aw_CLOSE.md from this whole pasted block, "CLAUDE CODE" through
        the STOP-12AW-CLOSE line, one trailing newline, written once by program; sha256,
        bytes and lines straight after, reported (R784(g)(v)). It is written before
        1b's program runs, which reads it.
    1e. The item-0 check, from the library where an operation applies (R890(c)). Item 0
        changes three lines of the plan in place, appends one block and adds four
        files; it removes nothing.
        (i) O1: the staged set is exactly five: M the plan; A 12aw_U1B/r917.txt; A
            12aw_CLOSE/brief_12aw_CLOSE.md; A 12aw_CLOSE/notes_12aw_close.py; A
            12aw_CLOSE/notes_12aw_close.tsv. O2: nothing else, ignored files not
            examined.
        (ii) The notes, by hand where no operation applies: HEAD's plan and
            plan_after_notes.md have as many lines; exactly three lines differ in
            place, and for each the old line less its closing " |" is the start of the
            new line, what follows being a space, that row's note of 1b and " |"
            (R664(b)); no line is added or removed. The lines that hold the closing
            mark rise by exactly one, and the line that gains it is INT-j12-7's.
        (iii) O4's append: plan_after_notes.md is the start of the staged plan. O5,
            between HEAD's plan and the staged plan, each kind given as a tuple: lines
            beginning "**Block " change by one; lines beginning
            "The decision log in this file ends at R" by one; lines beginning "*Dated "
            by none; six-cell rows whose first cell begins "INT-" by none; the line
            "## Decision log" by none. By hand: the new block line is for 315 and R917;
            the last line is "The decision log in this file ends at R917."; --check-plan
            prints "byte-identical True" and exits 0; r917.txt has Section 1's sha256
            and the brief file 1d's; the numstat is read into the evidence (R772(c)).
        (iv) O3, by files: the three rules files, every tool,
            12aa_SETUP/rules_glosses.json, and every file 12aw_U1B/ and 12av_close/
            hold at HEAD, the list from git ls-tree at HEAD, have HEAD's blob ids.
        (v) O8, the whole-components rule, with B3's needle list and no other needle,
            over what item 0 adds: the three notes, the appended bytes, r917.txt, the
            brief file, the notes program and its output, and the five paths.
            EXPECTED, to be measured: no hit. A hit whose whole token the record does
            not hold = STOP.
        (vi) Negative controls on scratch copies: O1 given a sixth path does not hold;
            O4's append given plan_after_notes.md with one byte changed does not hold;
            O5 for "**Block " given a declared change of two does not hold; a copy of
            plan_after_notes.md with one note moved to the middle of its line fails
            (ii); a declared rise of two in the lines with the closing mark fails
            (ii); (v)'s read with one needle's own text planted reports a hit. One that
            does not fail = UNPROVEN = STOP.
    1f. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on ad9da8f70d578fe6336076956a7c5e8c72626ba7's (row notes, a
        block, the notes program and the brief file). Push; level. The ledger row in
        ~/claude-config: staged names printed first, PROJECT_LEDGER.md alone staged,
        subject and trailers (R680(b)), other lanes' rows it carries counted and named
        (R654(d)); push; level. A failing or crashing check = STOP, nothing committed
        (R705(d), R763(c)); the plan is put back to HEAD's bytes by git and proved
        equal, the work kept in scratch.

  STEP 1S — The script, once: the run of record (R883(b), R885(c), R890(b)). As the
    form's 1Sa to 1Sd, with: --close-dir docs/session-reports/session-12/12av_close; the
    values file ~/scratch/12aw-close/sl1_values_12aw_close.json, its expected_head the 1f
    commit's full hash, its expected_parent 210e98128e46262e94a7351c38cc22c6d9e6ac02, its
    ruling path docs/session-reports/session-12/12aw_U1B/r917.txt with Section 1's
    sha256, its block number 315 with block315.json's object, its band low 1029, high
    1257, source "R913(b)", its exceptions an empty list; the record
    ~/scratch/12aw-close/sl1_record_12aw_close.txt; stdout to
    ~/scratch/12aw-close/sl1_printed_12aw_close.txt. The form's P1 to P8 do not apply.
    Predicted here, each to be measured:
    P1. Sixteen READING lines in regeneration: R3's Selection line, and fifteen
        "Named by" lines that only append ids of rulings after R905. The sixteen, in
        the order printed, each with its line end, are hashed and set beside R3's
        hash; an unequal hash is a reading where every line is still of these two
        kinds, and the lines are then printed whole.
    P2. Three DIFF lines in diffs, one each for the bases 9c74930, 977c499 and f4a5586,
        and no other line in diffs: the engine paths changed at da71310 and at
        77677a0. X1's hashes.
    P3. One DIFF line in repo_state that begins as R3's second markers have it, its
        found text the --stat of the four files of D2, and no other DIFF line in
        repo_state.
    P4. One READING line in temp_root: the listing has moved since 12av_close/'s read.
    P5. READING lines of the kinds the 12aw-OPEN brief's P2, P4 and P5 name
        (claude_config, the NV_ERR count, the resident models), each only if it has
        moved; 12av_close/ollama_reads.txt holds one resident model of another lane.
    P6. The SUMMARY line with four differences; exit status 1.
    Every printed line is classed in ~/scratch/12aw-close/sl1_explained_12aw_close.txt.
    STOP before step 2 on any of these: a DIFF line that P2 and P3 do not name, a
    nightly's or a health run's among them; fewer than those four; an EXCUSED line; a
    READING line of a kind P1, P4 and P5 do not name; a REFUSED line; exit status 0, 2
    or 3. Item 0 stands and is reported. Among the leftovers the script lists, a claude
    process that is not this session's is reported with its pid, start time and state,
    and whether it is this lane's; it is not signalled.

  STEP 2 — The closeout commit, as the form's 2a to 2h with D2 to D16, its files under
    12aw_close/ in 12av_close/'s counterpart names and forms, with D5's durations file
    and D10's new file beside them; r913.txt, lane_line_12av_r913.txt and the three
    files of the 12av recount have no counterpart at this commit. In 2h: O3's files
    are the three rules files, every tool, and every file 12av_close/, 12aw_U1B/ and
    12aw_CLOSE/ hold at the item-0 commit; O5's kinds are lines beginning
    "Session 12aw closed " by one, "Expected values at session-12ax open" by one and
    "- **Scratch:**" by one, with "**Block ", "*Dated ",
    "The decision log in this file ends at R" and the six-cell "INT-" rows by none; the
    last line is still "The decision log in this file ends at R917."; --check-plan for
    Block 315 prints "byte-identical True"; the commit's message is in
    2216d99e6de1b89466f45c699ea9a5201e8c09f5's form. The plan's insertion is made by a
    program that is first run on a scratch copy and its result compared by line count
    with the item-0 commit's plan plus the run. A band input that no ruling entered as
    clean, or D14's own term = STOP before the closeout commit.

ACCEPTANCE GATES:
  G1. Item 0: one commit of the five paths that passed 1e in one chain, its six
      controls having failed as planted; r917.txt at the architect's hash; the three
      notes in their rows; pushed, level, its ledger row committed.
  G2. The script run once at the pinned bytes after item 0, every printed line classed,
      nothing on 1S's stop list.
  G3. The closeout commit: every element of the form's 2g in order with D15, or listed
      as not written with its reason; no recount, and D7's reading stated as one;
      12aw_close/ holding a file of every kind the form's R5 names but the lane-line
      file; the band as D6; the rehearsal as D13; 2h's check passed in one chain, its
      controls having failed as planted; pushed, level, fingerprint IDENTICAL, its
      ledger row committed.
  G4. The lane line drafted, pasted whole in the report, not applied.

OUT OF SCOPE: applying the lane line; /wrap; session 12ax; a recount; any row or note
  but 1b's three; any edit to the lane list; any rules file; any tool; deleting a
  branch; removing anything under data/; any gate or pytest run; any model call; a
  second run of record of the script; signalling any process.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12aw-close/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is
  a stop, and a corrected check runs only under a ruling (R705(d), R763(c)). No git
  command is run inside a kept clone (R822(e)). The rehearsal, D14's own term and the
  claude-process line of 1S are this closeout's only.

FINAL REPORT FORMAT: as the form's, with 12aw's names: plain sentences first; that the
  two form files were read whole; step 0's lines; item 0, with each note as written
  beside its row id and the record's form as quoted; 1S with every printed line classed
  and each prediction not printed, P1's hash beside R3's, and X6; 2a to 2e with their
  figures and X2 to X4 each as held or not; D7's reading and its count of lines with
  the closing mark; the band with its four inputs and the reading beside it; the
  rehearsal; 2h's check lines by operation and by hand, both scans' results and the
  controls; the closeout commit's hash and parent, its staged names, the plan's final
  sha256, bytes and lines, its ledger commit, the fingerprint line; this session's own
  process id and its start time, every earlier process of this session with its pid,
  start time and state, or "none", and 1S's claude-process line; the lane line pasted
  whole with its sha256, bytes and lines. Then findings and CC's own departures,
  numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B5 false, or TIMING's stop = STOP before item 0. A 1a
  mismatch, a refused render or append, or a check that fails, crashes or has an
  unproven control at 1e = STOP before the item-0 commit, the plan put back. A
  pinned-hash mismatch or anything on 1S's stop list = STOP before step 2; item 0
  stands. The band's stop condition, D14's own term, the rehearsal's stop condition as
  the form states it, or a check that fails, crashes or has an unproven control at 2h =
  STOP before the closeout commit; item 0 stands and the work is kept on disk. X1 to X6
  are reported and the run continues. A spec premise that does not survive contact with
  disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not apply the lane line and do not run /wrap. Await the
  wrap ruling in this session.
  STOP-12AW-CLOSE

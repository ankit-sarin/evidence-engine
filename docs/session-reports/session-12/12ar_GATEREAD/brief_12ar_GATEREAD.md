CLAUDE CODE

================================================================================
SECTION 1 — THE RULING TO TRANSCRIBE (R886; not in the decision log)
================================================================================

R886 is transcribed at item 0 of the brief below, by transcribe_ruling.py, as Block 284. The
lines between the two marker lines "===== BEGIN r886.txt =====" and "===== END r886.txt =====",
exclusive of those two, are its byte content. The architect's independent hash (R684(e)):
  r886.txt: sha256 cd7e16376d5da6d6bf3da4efd7f5227f7343d270311d7791727244d258e4ddb7,
            3955 bytes, 51 lines, one trailing newline.
The file ~/scratch/12ar-open/r886.txt, written under the 12ar-OPEN resume, holds these bytes.

===== BEGIN r886.txt =====
RULING [evidence-engine 12ar-R886] — the 12ar-OPEN stop at step 1a: correct; the fault is
  CC's, a transcription fault in its one write of r885.txt; the file cleared as R739(b)
  orders and written once more; item 0 resumes at 1a; the report's 0c lines are readings;
  one error of the architect's recorded; no standing rule
STATUS: PI ruling, 2026-12-20 UTC, session 12ar, on architect recommendation, on the
  12ar-OPEN stop report (step 1a; nothing committed). Not on disk: written by CC to
  ~/scratch/12ar-open/r886.txt now, and transcribed by transcribe_ruling.py at item 0 of
  the brief that follows 12ar-OPEN, in the block after R885's, not at 12ar-OPEN's item 0.

ASSUMPTIONS IN THIS RULING:
  MEASURED (the 12ar-OPEN stop report, quoted; wrapped lines joined): "Nothing is committed
    and nothing is staged."; "the written file's sha256 is
    c3de81f33734ba70cb356681d316a9706ba2941f93b58e247a49a3f167e30902, 8,645 bytes and 104
    lines."; "It stays on disk as the only change to the tree: ??
    docs/session-reports/session-12/12aq_close/r885.txt."; "The new directory
    ~/scratch/12ar-open/ holds only fingerprint_open.txt and regen_at_head.md."; "The step 0
    pre-check held throughout.".
  READ (docs/plan/STANDING_RULES.md in the architect's clone at origin main
    54f0b002cc7671d7fadfe5187093d080aa837568): R739(b), "The mismatched file is not edited
    and not deleted: it is moved by its path to" a scratch path, "its sha256 verified
    there", then "written once more" from the brief's Section 1 "and hashed immediately; a
    second mismatch is a stop."
  INFERRED — BLOCKING (verified before (b)'s move; false = STOP, nothing moved): the
    untracked file is still the one the report hashed, and the tree holds no other change.
  INFERRED — expectation (report a mismatch, continue): the CC session keeps its own
    transcript on disk, and the 12ar-OPEN paste can be read from it by a program.

R886(a) — The stop is correct (R738(b)): the file was hashed straight after its one write
  and not edited to reach a match. The fault is CC's: the text it wrote departs from
  Section 1 in R885(g)'s last lines. Nothing was staged or committed, and step 0 stands as
  reported. The count so far in 12ar: one stop, this one, CC's.
R886(b) — The file is cleared as R739(b) orders, not removed. It is moved by its path to
  ~/scratch/12ar-open/r885_first_write.txt and its sha256 verified there against the one
  the report gives. 12aq_close/r885.txt is then written once more from the 12ar-OPEN
  brief's Section 1 and hashed straight after against that section's hash. A second
  mismatch is a stop, and that file is then left where it lies. The write may be made by a
  program that copies the lines between the two markers out of the session's own
  transcript of the paste, if such a file is found; reading it is allowed, changing it is
  not, and the report says which way the write was made. The moved file is never staged.
R886(c) — Readings, no row. The report's 0c lines are as CC reads them: the Ollama reads
  before the launch and after the exit are the launcher's; the database checks, retention
  and the pins are the script's; inventory --check and the no-marker collection are not run
  at this open, because the engine tree is proved unchanged and R883(b)'s clause 2 does not
  list them. One error of the architect's, found by its own dry run and stopping nothing:
  the 12aq-CLOSE brief had the closeout write the line "(empty)" into
  12aq_close/diff_engine_since_9a66262.txt without setting that file beside the script's
  reader, which is the 12ar-OPEN brief's R5 and P1. The 12ar closeout's brief writes such a
  file with its header alone.
R886(d) — After (b), the 12ar-OPEN brief resumes at 1b and runs to its end as written. Its
  1f brief file is written from the 12ar-OPEN paste, not from the block that carries this
  ruling. This ruling states no standing rule and changes none.
===== END r886.txt =====

================================================================================
SECTION 2 — THE BRIEF
================================================================================

TASK [evidence-engine 12ar-GATEREAD] — read-only: what ran beside the 12ar-OPEN gate, and
  whether it was beside the 12aq-OPEN gate and the 2026-12-20 nightly. Item 0 first (R886 as
  Block 284; this brief committed as pasted). One read-out. STOP for the architect.
PURPOSE: The 12ar-OPEN report's finding 2 is a case R864(a)'s lines do not settle, and the
  PI's words on it are "Read first, rule after. A small read-only brief now, then one ruling
  for both gates". This brief measures; it rules nothing and recommends nothing. Operational:
  two docs commits and reads. No new engine code. No gate. No model call. No live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12ar-OPEN, continuing. If this block as pasted does not end with
  the line STOP-12AR-GATEREAD, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: docs/plan/ENGINE_REFACTOR_PLAN.md (Block 284 appended by the tool; nothing else);
  12ar_open/r886.txt (new); a new directory 12ar_GATEREAD/ (brief_12ar_GATEREAD.md at item 0;
  12ar_GATEREAD.md and gateread_12ar.tsv at step 3); ~/scratch/12ar-gateread/ (new); the
  claude-config ledger (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): the job under read and every other process
  (nothing signalled, reniced, attached to or traced; no strace, no gdb, no py-spy); every
  file of another lane, the job's working directory, its logs and its outputs (not listed,
  not opened); /proc/<pid>/environ of any process; the three rules files and every tool (not
  one byte); every earlier evidence directory; the held files (not opened); ollama.service
  (read only; no model call). No pytest run of any kind.

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/; a tool is named by its file name under
  docs/session-reports/tools/. The read-out's form is 12aq_CENSUS/12aq_CENSUS.md's (a
  read-only read-out with its table beside it), with the deltas this brief states. Every text
  this brief carries between markers, and the brief file itself, is written by a program
  from the session's transcript of this paste, as the 12ar-OPEN resume wrote its own; the
  transcript is read only and nothing else under its directory is opened.

TIMING: valid from issue. The issue time is the PI's message stamp, Sunday 2026-12-20 13:17
  America/Los_Angeles (UTC-08:00), which is 21:17 UTC on Sunday 2026-12-20; it is that stamp
  and not a reading of the box's clock. Valid outside the day's window (R812(a)). Inside a
  window, or within 30 minutes before one opens, at step 0: STOP, write nothing. Within 15
  minutes of an opening no commit is made: hold and resume after 10:35 UTC. The block's
  transcribed date is the item-0 commit's UTC date, read by date -u straight before the
  render and rendered again if the commit would land on another date; its made date is the
  ruling's own, 2026-12-20.

PUBLIC RECORD (task-only): the repository is public. Nothing this brief commits names a path,
  a project name, a command line or a file name of another lane. In committed files the job
  is "J", described by its kind, its pid, its start time and its measured figures. What
  names it goes to ~/scratch/12ar-gateread/job_detail.txt, which is not committed and is
  reported by its sha256, bytes and lines, and to the final report. Before the step-3 commit
  every file to be staged is read for the strings job_detail.txt holds (the job's working
  directory, its project name, each argument longer than three characters); a hit = that file
  is not staged and the commit waits for a ruling. Negative control: the same read over
  job_detail.txt itself must report a hit, else UNPROVEN = STOP.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12ar-OPEN final report, quoted; wrapped lines joined): "Commits:
    e01930c00b686acec1617eaabae8652051243653 (parent 96ec82e), and its ledger commit
    dab0abdfe6517059288e1a8d25f3bfab94ecc156. Both are pushed and level."; "r886.txt:
    ~/scratch/12ar-open/r886.txt, sha256
    cd7e16376d5da6d6bf3da4efd7f5227f7343d270311d7791727244d258e4ddb7, 3,955 bytes, 51 lines.";
    "Wall time and durations: 1163.77 s, inside 1022–1248 s."; and CC's own inference in
    finding 2, to be measured here and not taken as given: "ran from 2026-12-19 21:08 UTC
    through the gate's whole window. It used about 64% of one CPU in the after-snapshot's
    top." and "It had also started before the 12aq-OPEN gate".
  READ (the architect's clone of origin main at e01930c00b686acec1617eaabae8652051243653):
    its parent 96ec82e2a0e4051827b1279ae9b464839ff98845; the plan's sha256
    62772cc7de3c802b8bd4ece0439b7af4bdb8110969ed046a3ca3a725c4cd92c4, 28903 lines, last line
    "The decision log in this file ends at R885."; 12ar_open/ holds brief_12ar_OPEN.md,
    gate_12ar_open/ (nineteen files), gate_launcher_stdout.txt, hold_snapshot.txt,
    sl1_explained_12ar_open.txt and sl1_printed_12ar_open.txt, and no r886.txt; no file under
    12ar_open/ names J's project. The architect's dry run of item 0 on a copy of that tree:
    the append printed "appended Block 284 (R886): +62", --check-plan "Block 284 (R886):
    byte-identical True; generated 6611 B, plan 6611 B", and the plan then had 28965 lines
    and 4642883 bytes. Readings; the box's figures govern.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is e01930c00b686acec1617eaabae8652051243653, proved by git cat-file -e, the tree
        clean and level with origin after a fetch; the plan at the READ item's values.
    B2. ~/scratch/12ar-open/r886.txt has Section 1's sha256.
    B3. claude-config is level with its origin after a fetch and clean but for other lanes'
        pending ledger rows; dab0abdfe6517059288e1a8d25f3bfab94ecc156 is HEAD or an ancestor
        of it, and each commit after it is classed as the 12ar-OPEN brief's I2 classed them.
  INFERRED — expectation (report a mismatch, continue):
    X1. J is still alive. If it has ended, say so, skip step 2b's live samples, and make
        every other step from the record; the read-out then says what can no longer be
        measured.
    X2. The dry run's figures above.

CONTRACT (steps, in order; evidence under ~/scratch/12ar-gateread/):

  STEP 0 — date -u against TIMING; B1 to B3.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12ar_open/r886.txt, a byte copy of ~/scratch/12ar-open/r886.txt, hashed after the
        copy against Section 1's hash; and the lines between Section 1's markers, taken from
        this paste by program, hashed to the same value. Either mismatch = STOP (R738(b),
        R739(b)).
    1b. ~/scratch/12ar-gateread/block284.json: tag R886; transcribed = the commit's UTC date;
        item "item 0 of the 12ar-GATEREAD brief"; beside "the brief file it orders"; made_by
        PI; made_date 2026-12-20; session 12ar; sentence form model, followed "12ar-GATEREAD
        brief"; prev_ends R885; report and report_short both the one line between the
        markers, without the eight leading spaces:
        ----- BEGIN 284 report -----
        the 12ar-OPEN stop report (step 1a; nothing committed)
        ----- END 284 report -----
        Render to stdout and read the header as one sentence; --append; --check-plan. A
        refusal = STOP, nothing committed.
    1c. 12ar_GATEREAD/brief_12ar_GATEREAD.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AR-GATEREAD line, one trailing newline, written once; sha256,
        bytes and lines straight after (R784(g)(v)).
    1d. The item-0 check, written new from what this item 0 adds and removes: it appends one
        block to the plan and adds two files; it removes nothing and touches no rules file.
        Task terms as the 12ar-OPEN brief's 1g. (i) git diff --cached --name-status lists
        exactly three paths: M the plan; A 12ar_open/r886.txt; A
        12ar_GATEREAD/brief_12ar_GATEREAD.md; git status --porcelain shows those three and
        nothing else, ignored files not examined and said so. (ii) HEAD's plan is, byte for
        byte, the start of the staged plan; in the bytes after it one line begins "**Block ",
        for 284 and R886; no line begins "*Dated " and none is a six-cell "| INT-" row; the
        last line is "The decision log in this file ends at R886."; --check-plan prints
        "byte-identical True" and exits 0; the numstat read into the evidence. (iii) r886.txt
        has Section 1's sha256 and the brief file 1c's. (iv) the three rules files, every
        tool, and every file 12ar_open/ and 12aq_close/ hold at HEAD have HEAD's blob ids.
        (v) two negative controls on scratch copies: (ii)'s start test given HEAD's plan with
        one byte changed reports false; (i)'s set test given a fourth path reports false.
        One that does not fail = UNPROVEN = STOP.
    1e. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set, modelled on ba8436ba000519f4af26fea0bd55ad29bf8b47db's. Push; level. The
        ledger row in ~/claude-config: staged names printed first, PROJECT_LEDGER.md alone
        staged, subject and trailers (R680(b)), other lanes' rows it carries counted and
        named (R654(d)); push; level. A failing or crashing check = STOP (R705(d), R763(c)).

  STEP 2 — The reads. Nothing is written outside ~/scratch/12ar-gateread/. Every figure in the
    read-out is computed and quoted from a command's output; a classing made by eye is said
    to be CC's judgement.
    2a. J now: found by the pid and start time the 12ar-OPEN session saw, not by a name
        pattern alone. From ps and /proc/<pid>/ (stat, status, cmdline, cwd, io): pid, ppid,
        what holds it (a tmux pane, a systemd unit, a shell, by kind), start time in UTC,
        nice value, state, thread count, resident memory, CPU time used since its start and
        that time over its age as a share of one core, bytes read and written since its
        start. The same for each live descendant. Its kind in one line (interpreter, and
        what its arguments say it does, as CC's reading). Whether it or a descendant holds
        GPU memory (nvidia-smi's process list) or has a connection to Ollama's port (ss, by
        pid). What names it goes to job_detail.txt only.
    2b. Three live samples of 60 s, two minutes apart: for J's tree, CPU seconds used and
        bytes read and written over the sample; for the host, the number of cores, the load
        averages, available memory, and the GPU's utilisation and memory. No sample is taken
        while this lane runs anything else.
    2c. The four windows, each from the record's own files, the file and the line quoted:
        W0 the 2026-12-19 nightly; W1 the 12aq-OPEN gate (12aq_open/gate_12aq_open/); W2 the
        2026-12-20 nightly (12aq_close/nightly_20261220.txt and the log it names under
        ~/logs, the host's shared log directory); W3 the 12ar-OPEN gate
        (12ar_open/gate_12ar_open/). For each: its start, its end, its wall time, and whether
        J's start time lies before its end. A descendant of J that has since ended cannot be
        seen; say so.
    2d. What else was beside each window, from what the record and the host still hold: the
        hold and host snapshots where the window has them; the Ollama journal for the window
        (lines counted by kind; a load or a generate quoted); for W2, the Sunday sweep of
        2026-12-20: when the health job's log shows it ended, and the NV_ERR_NO_MEMORY line
        of 07:04:24 UTC beside it; the shared pytest temp root's directories whose times
        fall inside a window, by count and time, no path of another lane; and, if the host
        keeps sysstat's daily files, the CPU shares (user, nice, system, iowait) across each
        window from them. A source that does not exist is named as not available.
    2e. The gates' own timings. The five gates: W1 and W3, and the three earlier standard
        gates of the band's mean, 1114.82 s (R861(b)), 1142.38 s (R863(c)) and 1130.74 s
        (R876(a)), each found from its ruling in the plan and its evidence directory quoted.
        For each: wall time, tests selected, and the sum of its durations file by phase. Then
        the twenty tests whose time differs most between the mean of W1 and W3 and the mean
        of the three, each with the spread (largest less smallest) among the three beside
        it. For the two nightlies, W0 and W2: wall time, counts, and the same comparison if
        their logs carry durations; if they do not, say so.
    2f. What the snapshots can see. Quote the lines of launch_gate.sh and run_gate.sh's host
        snapshot that choose which processes are listed, and the command the 12ar-OPEN hold
        snapshot was made with. Then, from the process table now: processes of this user,
        outside this session's tree, older than one hour, that those patterns do not name,
        by kind and count only.
    2g. What this read cannot establish, listed.

  STEP 3 — The read-out (one evidence-engine commit, one ledger commit).
    12ar_GATEREAD/12ar_GATEREAD.md, sections in this order: (1) J now; (2) the live samples;
    (3) the four windows, a table; (4) what else was beside each; (5) the gates' timings;
    (6) what the snapshots can see; (7) what is not established. gateread_12ar.tsv holds
    (3)'s and (5)'s rows. No verdict on whether J confounds a gate and no recommendation:
    that is the ruling's. PUBLIC RECORD's read and its control before the commit. The step-3
    check: the staged set is exactly the two files, both A, nothing else modified or
    untracked; one negative control, the set test given a third path reports false.
    <check> && <commit>, one line, after one dry run; docs(session-reports) scope (R751(e)).
    Push; level; the fingerprint compared once, IDENTICAL, by the command
    12aq_close/fingerprint_close.txt records; the ledger row as at 1e.

ACCEPTANCE GATES:
  G1. Item 0: one commit that passed 1d in one chain, both controls having failed as planted;
      r886.txt at the architect's hash; pushed, level; the ledger row.
  G2. The read-out answers 2a to 2g, each figure with its command's output behind it in
      scratch, or names the source as not available.
  G3. Step 3: PUBLIC RECORD's control reported a hit on job_detail.txt and no hit on a staged
      file; pushed, level; fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: any ruling on the gates, the series or the band; any change to a snapshot's
  pattern, to launch_gate.sh or to any tool; a gate or any pytest run; stopping, slowing or
  asking anything of J or its lane; reading another lane's files; the check library's brief;
  any rules-file change; any dated line; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12ar-gateread/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, and a corrected check runs only under a ruling (R705(d), R763(c)). One wait per
  sample, no polling loop left running.

FINAL REPORT FORMAT: plain sentences first: what was done, whether anything stopped, and the
  read-out's answers in six lines or fewer. Then (0) step 0's lines. (1) item 0: the rendered
  header; r886.txt's and the brief file's sha256, bytes and lines; what the append and
  --check-plan printed beside the dry run's; the check's text, its outputs and its two
  controls; the plan's new sha256, bytes and lines; the commit, its staged names, its ledger
  commit. (2) the read-out's seven sections, in full, with J named as job_detail.txt names
  it; job_detail.txt's sha256, bytes and lines. (3) PUBLIC RECORD's control and read; the
  step-3 check; the commit and its ledger commit; the fingerprint line. Then findings and
  CC's own departures, numbered. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false = STOP before item 0. A 1a mismatch, a refused render
  or append, or a check that fails, crashes or has an unproven control = STOP before its
  commit. A PUBLIC RECORD hit on a staged file = that commit waits for a ruling. X1 or X2
  false, a source not available, and a finding outside these steps are reported and the run
  continues. A spec premise that does not survive contact with disk is a finding, not an
  obstacle.

HANDBACK: Stop and report. Do not start any other brief. Await the next brief or ruling in
  this session.
  STOP-12AR-GATEREAD

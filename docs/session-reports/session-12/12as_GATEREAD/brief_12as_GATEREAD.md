CLAUDE CODE

TASK [evidence-engine 12as-GATEREAD] — read-only: what ran beside the 12as-OPEN gate. Item
  0 first (this brief committed as pasted; no ruling to transcribe, no plan line). One
  read-out. STOP for the architect.
PURPOSE: The 12as-OPEN gate is green at 1207.10 s, inside the band. Its two host snapshots
  show four busy processes that the brief's own read of long jobs did not list, so how the
  gate enters the series cannot yet be stated. This brief measures; it rules nothing and
  recommends nothing. Operational: two docs commits and reads. No new engine code. No gate.
  No pytest run of any kind. No model call. No live write.
MACHINE: DGX    SESSION DIRECTORY: ~/projects/evidence-engine (also ~/claude-config)
  The CC session that made 12as-OPEN, continuing. If this block as pasted does not end
  with the line STOP-12AS-GATEREAD, it arrived cut off: write nothing and say so.
SKILL: none
PERMISSIONS: auto mode ON, commit steps included (R780(b)) | blast-radius: low
  Touched: a new directory 12as_GATEREAD/ (brief_12as_GATEREAD.md at item 0;
  12as_GATEREAD.md at step 3); ~/scratch/12as-gateread/ (new); the claude-config ledger
  (one commit per evidence-engine commit); git push on both.
  STOP / DO NOT TOUCH (beyond the global list): every process (nothing signalled, reniced,
  attached to or traced; no strace, no gdb, no py-spy); /proc/<pid>/environ of any process;
  every file of another lane, its working directories, logs and outputs (not listed, not
  opened); the plan, the three rules files and every tool (not one byte); every earlier
  evidence directory, 12as_open/ among them; ~/scratch/12as-open/ and
  ~/scratch/12ar-ctrl/ (read, never edited); the held files (not opened); ollama.service
  (read only; no model call).

PATHS and FORM: a name of the form 12xx_<name>/ is a directory of
  docs/session-reports/session-12/. The read-out's form is 12ar_GATEREAD/12ar_GATEREAD.md's,
  with the deltas this brief states; no table file is written beside it. The brief file is
  written by a program from the session's transcript of this paste, never retyped. Every
  repository script is run with .venv/bin/python (R656(d)).

TIMING: valid from issue. The issue time is the PI's message stamp, Monday 2026-12-21
  14:18 America/Los_Angeles (UTC-08:00), which is 22:18 UTC on Monday 2026-12-21; it is
  that stamp and not a reading of the box's clock. Valid outside the day's window
  (R812(a)). Inside a window, or within 30 minutes before one opens, at step 0: STOP, write
  nothing. Within 15 minutes of an opening no commit is made: hold and resume after 10:35
  UTC. Every date and opening is read from date -u.

PUBLIC RECORD (task-only): the repository is public. Nothing this brief commits names a
  path, a project name, a command line, a unit name or a file name of another lane. In the
  read-out a process is given by its pid, its start time, its kind (its comm name), its
  lane as "this lane" or "another lane", and its measured figures. What names a process of
  another lane goes to ~/scratch/12as-gateread/process_detail.txt only, which is not
  committed and is reported by its sha256, bytes and lines. A process of this lane, or of
  this session, is named in full in the read-out. Before the step-3 commit the read-out is read by O8, the
  whole-components rule, for the needles of ~/scratch/12ar-ctrl/needles_other_homes.txt
  and for every string process_detail.txt holds that is longer than three characters; a
  hit whose whole token no file tracked at HEAD holds = the read-out is not staged and the
  commit waits for a ruling. Negative control: the same read over process_detail.txt
  itself must report a hit, else UNPROVEN = STOP.

ASSUMPTION LEDGER (load-bearing only):
  MEASURED (the 12as-OPEN final report, quoted; wrapped lines joined):
    "Wall time: 1,207.10 s, inside 1,014–1,238 s.";
    "two reads 1,246.5 s apart. Nothing crossed a threshold, and no process older than 15 minutes was in only one read.";
    "The host averaged 2.15 busy cores of 20.";
    "the needle list is 251c969a…1612, 739 B, 23 lines"; "Ledger commit af2d4bd."
  READ (the architect's clone of origin main at 76aa2ef592fc8b9f715a6dfef9c30d2337b564af):
    R1. Its parent 995fe4483e7f1c027d8a4d4e735e8f3d521f1eaf, committed
        2026-12-21T21:49:28+00:00. The plan: sha256
        586cfc6c1ba4798d3ea26edb7124ae05b3cacc0eb11da51a71908550d5d06d8b, 29628 lines.
        12as_open/brief_12as_OPEN.md is
        7e3d148e92b8bfd7e95d19547a90d39f99cad50c3af8979129e02548c3f598cf, the architect's
        copy's hash. There is no 12as_GATEREAD/.
    R2. 12as_open/gate_12as_open/: gate_launch.txt begins "2026-12-21T21:51:30.060276546Z";
        gate_exit.txt reads "2026-12-21T22:11:37.163100640Z".
        host_snapshot_before_gate.txt, dated "Mon Dec 21 21:51:20 UTC 2026", has in its top
        lines three processes of this user, each named python, each state R: pid 682557 at
        100.0 %CPU with TIME+ 1:53.19, pid 682561 at 100.0 with 1:53.23, pid 682563 at 90.9
        with 1:53.24; its CPU line begins "%Cpu(s): 15.9 us".
        host_snapshot_after_gate.txt, dated "Mon Dec 21 22:11:37 UTC 2026", has one: pid
        745973, python, state D, 63.6 %CPU, TIME+ 2:00.18, resident 814324 KiB. None of
        the four is in either snapshot's concurrent-jobs list or its excluded pids.
    R3. 12as_open/long_jobs_12as_open.txt: read 1 at "Mon Dec 21 21:51:14 UTC 2026",
        "processes read 52"; read 2 at "Mon Dec 21 22:12:01 UTC 2026", "processes read 53";
        both of its lists are empty. The 12as-OPEN brief's 3a listed a process in one read
        only if it was more than 15 minutes old, and one in both reads only above a
        threshold: a young process is not listed by it. That gap is the architect's.
    R4. The before and after snapshots of the gates 12an-U35B, 12ao-OPEN, 12ao-U36B and
        12ap-U42, the four of the band's mean, show no process at 20 %CPU or more in their
        top lines; those of 12aq-OPEN and 12ar-OPEN show J alone among this user's.
    R5. The architect set 12as_open/gate_12as_open/durations_12as_open.txt beside
        12ap_close/durations_12ap_u42.txt: 2893 phases are in both; their sum is 75.4 s
        greater in the 12as gate; the phases that grew sum to 85.0 s and are many small
        setup and call phases, the largest single growth 0.51 s; of the 35 phases of 1 s or
        more the median ratio is 1.000. A reading: the box may recompute it.
  INFERRED — BLOCKING (verify at step 0; false = STOP before item 0):
    B1. HEAD is 76aa2ef592fc8b9f715a6dfef9c30d2337b564af, proved by git cat-file -e
        (R783(d)), the tree clean and level with origin after a fetch; the plan at R1's
        value.
    B2. claude-config is level with its origin after a fetch and clean but for other
        lanes' pending ledger rows; the commit the short hash af2d4bd names is HEAD or an
        ancestor of it, and each commit after it is classed as the 12as-OPEN brief's I2
        classed them.
    B3. The needle list is present, its sha256 the one the 12as-OPEN step 0i printed.
  INFERRED — expectation (report a mismatch, continue):
    X1. The data of 3a's two reads is still in ~/scratch/12as-open/ in a form that gives,
        for each pid, its start time and its figures at each read. If it is not, say so,
        and make each step from what the committed files and the live host still give.
    X2. The four processes of R2 have ended. One that is alive is read as 2a says.

CONTRACT (steps, in order; evidence under ~/scratch/12as-gateread/):

  STEP 0 — date -u against TIMING; pwd and the branch; git fetch in both repositories; B1
    to B3; 12as_GATEREAD/ and ~/scratch/12as-gateread/ absent, the second then made.

  STEP 1 — Item 0 (one evidence-engine commit, one ledger commit).
    1a. 12as_GATEREAD/brief_12as_GATEREAD.md from this whole pasted block, "CLAUDE CODE"
        through the STOP-12AS-GATEREAD line, one trailing newline, written once by
        program; sha256, bytes and lines straight after, reported (R784(g)(v)).
    1b. The item-0 check, from the library (R890(c)). Item 0 adds one file and changes
        nothing else. O1: the staged set is exactly one, A
        12as_GATEREAD/brief_12as_GATEREAD.md. O2 over that path: nothing else, ignored
        files not examined. O3 by files: the plan, the three rules files and every file
        docs/session-reports/tools/ and 12as_open/ hold at HEAD have HEAD's blob ids. By
        hand: the brief file has 1a's sha256. One negative control on a scratch copy of
        the declared list: O1 given a second path does not hold; if it holds = UNPROVEN =
        STOP.
    1c. <check> && <commit>, one line (R720(c)), after one dry run; the message from the
        staged set. Push; level. The ledger row in ~/claude-config: staged names printed
        first, PROJECT_LEDGER.md alone staged, subject and trailers (R680(b)), other
        lanes' rows it carries counted and named (R654(d)); push; level. A failing or
        crashing check = STOP, nothing committed (R705(d), R763(c)).

  STEP 2 — The reads. Nothing is written outside ~/scratch/12as-gateread/. Every figure in
    the read-out is computed and quoted from a command's output; a classing made by eye
    is said to be CC's judgement.
    2a. The four processes of R2, each by its pid. From the data of 3a's two reads (X1):
        whether it is in read 1 and in read 2; its start time in UTC; its state, nice
        value and threads; its CPU seconds and its bytes read and written at each read it
        is in; its kind; "this lane" or "another lane". From /proc now: whether a process
        with that pid and that start time is alive, and if it is, the same figures now,
        what holds it by kind (a shell, a systemd unit, a tmux pane, this session), and
        its live descendants. For one that has ended: the earliest and the latest time
        the record lets its end be placed, and the files that bound it.
    2b. Whether any of the four was this session's own. From this session's own
        transcript, read only: every command this session started between 21:46:00 and
        22:13:00 UTC on 2026-12-21 that ran or could start a Python process, each with
        its start time and what it was for; and for each of the four pids, whether it was
        a child of one of those commands, with the line that shows it. If one was this
        session's, say which step of the 12as-OPEN brief started it, whether it was still
        running at the gate's launch at 21:51:30 UTC, and when it ended.
    2c. Both reads again with no threshold and no age limit: every process of this user
        that is in one read and not the other, and the fifteen with the most CPU seconds
        between the reads among those in both, the gate's unit and this session's tree
        shown and marked as such. For each: pid, start time, kind, lane, CPU seconds and
        bytes read between the reads or at its one read.
    2d. The host's 2.15 busy cores: over the 1246.5 s between the reads, the CPU seconds
        of the gate's unit (the user journal's line for gate-12as_open.service that gives
        the CPU time it consumed, quoted), of this session's tree, and of every other
        process of this user that 2c can count, summed; and the remainder against 2.15
        cores, in CPU seconds and as a share of a core. Then what cannot be attributed
        from the record, said plainly: processes of other users were not read by 3a, and
        a process that started and ended between the reads was not seen.
    2e. The journals from 21:45:00 to 22:15:00 UTC on 2026-12-21, read only: in the user
        journal, each unit that started or stopped, by kind and time; in the system
        journal, each cron line of this user and each timer that fired, by kind and
        time; whether anything of them is this lane's. A unit or job of another lane is
        counted and given by kind, its name in process_detail.txt only.
    2f. R5 recomputed on the box from the two durations files, the figures beside the
        architect's; and the same sum for 12ar_open/gate_12ar_open/durations_12ar_open.txt
        against the same reference, for comparison.

  STEP 3 — The read-out, 12as_GATEREAD/12as_GATEREAD.md (one evidence-engine commit, one
    ledger commit). Its sections: (1) the four processes, a table from 2a, and one plain
    sentence each on what it was by kind and whose; (2) whether any was this session's
    own (2b); (3) both reads with no threshold (2c); (4) the host's busy cores, attributed
    and not (2d); (5) the journals (2e); (6) the durations (2f); (7) for R864(a)'s three
    tests and R887(b), the facts as measured: whether a full suite of another lane or an
    encode ran between 21:51:30 and 22:11:37 UTC; how long other lanes' test runs lasted
    in that window, together; whether the launch was at the bound of a hold; whether a
    long batch job of another lane ran through the whole window; and, beside those, each
    of the four processes with how much of the window it was alive for and what it used;
    (8) what could not be measured, and why. It gives no verdict on how the gate enters
    the series and makes no recommendation. PUBLIC RECORD's read and its control run
    first. The step-3 check, from the library: O1, the staged set is exactly one, A
    12as_GATEREAD/12as_GATEREAD.md; O2; one negative control, O1 given a second path does
    not hold. <check> && <commit>, one line, after one dry run; docs(session-reports)
    scope (R751(e)). Push; level. The fingerprint compared once after the push, by the
    command the 12as-OPEN step 4c used, IDENTICAL.
    The ledger row as at 1c.

ACCEPTANCE GATES:
  G1. Step 0: B1 to B3 held.
  G2. Step 1: one commit that passed 1b in one chain, its control having failed as
      planted; pushed, level; the ledger row.
  G3. Step 2: each of 2a to 2f made or said to be not possible, with its reason.
  G4. Step 3: PUBLIC RECORD's control reported its hit; the read-out committed with no
      name of another lane's; pushed, level, fingerprint IDENTICAL; the ledger row.

OUT OF SCOPE: any ruling, verdict or recommendation on the gate; a second gate or any
  pytest run; any edit to a tool, the launcher's snapshots and the 3a read among them;
  any plan line, dated line or block; any rules-file change; signalling, stopping or
  cleaning any process, unit or tmux session; any file of another lane; deleting or moving
  anything under ~/scratch; either primer; any model call; /wrap.

CONSTRAINTS (task-only; they expire with this brief): ~/scratch/12as-gateread/ is the one
  place a helper may write to or delete from (R658(c)). A check that fails or crashes is a
  stop, and a corrected check runs only under a ruling (R705(d), R763(c)). A figure the
  record cannot give is said to be not measurable; it is not estimated. A count arrived
  at by eye is said to be so.

FINAL REPORT FORMAT: plain sentences first: what the four processes were, whose they
  were, whether any was this session's own, and what still cannot be said. Then step 0's
  items as held or not; item 0's commit, the brief file's sha256, bytes and lines, the
  check's result lines and its control; then the read-out's sections (1) to (8) in short,
  each figure quoted from its output; process_detail.txt's sha256, bytes and lines;
  PUBLIC RECORD's read, its hits and its control; the step-3 commit, its staged name and
  its ledger commit; the fingerprint line. Then findings and CC's own departures,
  numbered, anything in R1 to R5 or X1 and X2 the box contradicts among them. Then STOP.

CONTRADICTION HANDLING: B1 to B3 false = STOP before item 0. A failing, crashing or
  unproven check = STOP before its commit. A PUBLIC RECORD hit the record does not hold =
  the read-out is not staged and the report says so. An expectation mismatch (X1, X2) and
  a read that is not possible are reported and the run continues. A spec premise that
  does not survive contact with disk is a finding, not an obstacle.

HANDBACK: Stop and report. Do not start the wording batch or any other brief. Await the
  next brief or ruling in this session.
  STOP-12AS-GATEREAD

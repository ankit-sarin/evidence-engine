"""12ap-OPENSCRIPT-A 2a and 2b. One line per step of the two form briefs (12ap_open/brief_12ap_OPEN.md, the last open; 12ao_CLOSE/brief_12ao_CLOSE.md, the
last closeout), with the wrap rows of 12ap_SORT/steps_12ap_sort.tsv beside them, each with: what it does; the clauses of STANDING_RULES.md that order or shape it,
each with a quoted line; SL1's disposition (KEEP, SCRIPT, PACKAGE, DROP or UNSURE) and the words of R869(c) or R869(d) it rests on.
Every quoted line is checked here against the clause's text in STANDING_RULES.md at the commit given (git show; whitespace-normalised, words verbatim,
R756(b)); a quote not found, an id not in the file, or a disposition outside the five = exit 1 and nothing written. 2b is computed from 2a's table.
Read-only on the repository. usage, repo root: python3 -I -B steps_openscript.py <commit> <out dir>
writes <out dir>/steps_12ap_openscript.tsv and <out dir>/clauses_12ap_openscript.tsv and prints the counts."""
import re, subprocess, sys
from collections import Counter, OrderedDict

C, OUT = sys.argv[1], sys.argv[2]
SR = subprocess.run(["git", "show", f"{C}:docs/plan/STANDING_RULES.md"], capture_output=True, text=True, check=True).stdout
N = lambda s: re.sub(r"\s+", " ", s).strip()
CL = OrderedDict()
L = SR.split("\n"); i = 0
while i < len(L):
    if L[i].startswith("## "):
        j = i + 1
        while not L[j].startswith("```text"): j += 1
        k = j + 1; body = []
        while not L[k].startswith("```"): body.append(L[k]); k += 1
        CL[L[i][3:]] = N(" ".join(body)); i = k
    i += 1

# the words of R869(c) and R869(d) a disposition rests on
MECH = ("R869(c)", "A validated script does the mechanical checks and prints only what differs from expected.")
SL1H = ("R869(c)", "- **SL1. Opens and closeouts.**")
STAY = ("R869(c)", "These stay at every open:")
FP = ("R869(c)", "- the fingerprint;")
REPO = ("R869(c)", "- the repository's state;")
LEFT = ("R869(c)", "- leftover processes;")
JOBS = ("R869(c)", "- the scheduled jobs read against the expected nightly;")
GATE = ("R869(c)", "- the gate, with its hold and band.")
PKG = ("R869(c)", "The recount and the row count happen at package close only.")
DROP = ("R869(c)", "Earlier briefs are no longer re-read whole at each open.")
RUL = ("R869(c)", "The open brief carries the ruling to transcribe and any exceptions.")
SL2 = ("R869(c)", "A clean report is accepted by one dated line in the plan")
SL4 = ("R869(c)", "- **SL4. Unchanged:** the live-database rules, the fingerprint, a full gate after every engine commit, the band and hold, the held files")
D510 = ("R869(d)", "In R510, \"Each close\" reads as each package close, a fast package's included; a session close records no row count.")
DAM = ("R869(d)", "Where a clause of the rules file orders a step at every open that SL1 removes, it stands until the ruling that adopts SL1's script names it and amends it.")

# (process, step, what it does, [(clause id, quoted line)], disposition, [basis], why)
S = [
 ("open", "FORM", "the form files hashed and their Section 2s read whole before step 0 (twelve at 12ap-OPEN)",
  [("R784(g)", "(iv) The form of a deliverable is named by the path of a committed read-out or brief, with the deltas stated, never by pasting the form.")],
  "DROP", [DROP], "the read whole of earlier briefs is what SL1 ends; the hashes of the form files are named by the brief's FORM paragraph, not by a clause of the file"),
 ("open", "0a", "list the 07:00 health runs and 09:00 nightlies run since the last read",
  [("R749(b)", "An open or closeout reads every scheduled job that has run on the current HEAD since the last recorded read, each against the expected file that governs it"),
   ("R812(a)", "the 09:00 nightly suite and the 10:30 snapshot timer")],
  "KEEP", [STAY, JOBS], "finding which jobs are owed a read is the first half of the jobs read"),
 ("open", "0b", "HEAD and parent by cat-file -e; clean; fetch; level; one worktree; the engine tree's diff from the last engine commit empty",
  [("R783(d)", "every brief's step-0 hash check uses the cat-file form"), ("R370", "sessions close pushed and measured at origin")],
  "KEEP", [STAY, REPO], ""),
 ("open", "0c", "the brief's clone readings re-read on the box: the plan's sha256, bytes, lines, last line and counts; the rules files; directory listings; the tools; the reference files",
  [("R751(c)", "the Status table, the latest closure paragraph and its \"Expected values\" block, the decision log's last block, and every block, row or read-out a brief names"),
   ("R784(g)", "(iii) The \"Expected values at session-N open\" block is quoted into an open brief only where a value gates a stop; the block is read whole by CC at its step 0."),
   ("R805(c)", "A quantity, a time or a line number the brief wants checked is a separate reading.")],
  "SCRIPT", [MECH], "hashes, counts and listings against stated values"),
 ("open", "0d", "claude-config: the last closeout's ledger commit resolved, every commit since classed by lane, status read as \"clean\" is read there, level",
  [("R654(d)", "A dirty claude-config for any other reason (edits to primer.md or any file other than PROJECT_LEDGER.md, a non-row change inside PROJECT_LEDGER.md, divergence from origin, this lane's rows missing) stays a STOP."),
   ("R663(b)", "a committed change by another lane to claude-config that leaves this lane's ledger rows and primer.md lines 41–45 intact is accepted as found and recorded by a dated note naming each commit by hash and author lane"),
   ("R834(b)", "the five lines the last wrap applied, found by content")],
  "UNSURE", [STAY, REPO, MECH], "SL1 keeps \"the repository's state\", one repository, and does not say whether claude-config is it; classing another lane's commit by lane is a reading of each commit, and whether it is mechanical the text does not settle"),
 ("open", "0e", "the lane-line file's five \"+\" lines found in ~/claude-config/primer.md by content, one run, once",
  [("R834(b)", "found by content: one contiguous run, in order, each line byte-equal, the run present once.")],
  "SCRIPT", [MECH], "a byte comparison by content"),
 ("open", "0f", "leftovers of the earlier CC session: processes, tmux, transient user units and timers, a later session of this lane",
  [("R753(d)", "(iii) an open's pre-check reads the process table and tmux for processes of the archived CC sessions it names, each inside a stated window, attributes every one found to its lane, and stops only on a survivor of this lane")],
  "KEEP", [STAY, LEFT], ""),
 ("open", "0g", "listings of ~/scratch, the earlier session's scratch directories and the temp root; the project primer's block",
  [("R647(c)", "states the temp root at the open as the nightly's basetemp directory (one pytest-N directory plus the pytest-current link), with the size as a reading not matched, never as \"empty\"."),
   ("R751(e)", "R647(c) stands — the root is read, never matched")],
  "SCRIPT", [MECH], "listings printed as readings"),
 ("open", "0h(i)", "the health job's crontab line and script sha256 against the last host-state file",
  [("R693(d)", "Open briefs stop asking it"), ("R737(c)", "a day's run is identified by mtime and tail")],
  "SCRIPT", [MECH], "a line and a hash against a committed file"),
 ("open", "0h(ii)", "the snapshot timer, a reading", [("R812(a)", "the 10:30 snapshot timer")],
  "SCRIPT", [MECH], "a reading"),
 ("open", "0h(iii)", "ollama.service: start, MainPID, NRestarts, restart interval, OLLAMA_KEEP_ALIVE, against the last host-state file", [],
  "SCRIPT", [MECH], "values against a committed file; no clause of the file orders the read"),
 ("open", "0h(iv)", "the kept clones under ~/scratch named and tested from outside, no git command inside one", [],
  "SCRIPT", [MECH], "presence by path; no clause of the file orders it"),
 ("open", "0h(v)", "the repository's refs read before the step's own fetch",
  [("R370", "sessions close pushed and measured at origin")],
  "KEEP", [STAY, REPO], ""),
 ("open", "0h(vi)", "how the open check's expected file is supplied: its model named with its sha256",
  [("R747(b)", "session_open_check.py is accepted for what it checks"),
   ("R742(b)", "a check script takes every value that varies by commit (ruling numbers, N, file names, expected hashes) from its arguments or from the files it checks")],
  "SCRIPT", [MECH], "the script's own input"),
 ("open", "0h(vii)", "the lane-model list read, beside the earlier reads' hashes", [],
  "SCRIPT", [MECH], "a reading and hashes; no clause of the file orders it"),
 ("open", "0h(viii)", "the held files and the files beside them hashed where they lie against the last held-files list, not opened", [],
  "SCRIPT", [MECH, SL4], "sha256, bytes and lines against a committed list; the held files are among SL4's unchanged items; no clause of the file orders the read"),
 ("open", "0i", "the regeneration command run at HEAD into scratch, the output compared with STANDING_RULES.md (an open whose item 0 regenerates)",
  [("R766(b)", "a pre-commit check classifies every changed line and allows the header's three hash and Selection lines, a new section for an id the list gained, and a \"Named by\" line that only appends ids")],
  "SCRIPT", [MECH], "a run and a line comparison"),
 ("open", "1a", "each 07:00 health job read: mode, loads, the NV_ERR_NO_MEMORY count, the journal",
  [("R749(b)", "each against the expected file that governs it"), ("R737(c)", "a day's run is identified by mtime and tail"),
   ("R747(b)", "the recount, the R510 count, the nightly's ids against the expected set and the health job's journal read stay explicit steps of an open until the script covers them")],
  "UNSURE", [STAY, JOBS, MECH], "SL1 keeps the scheduled jobs read \"against the expected nightly\"; the health job is a scheduled job with no expected nightly, read as readings, and the text does not say whether its read is kept or moves into the script"),
 ("open", "1b", "each nightly read line for line against the governing expected file; its ids against the reference set; the HEAD it ran on and its engine tree",
  [("R749(b)", "The readings themselves, the line-for-line match, the ids comparison (R655(b)) and the stop on a mismatch are unchanged."),
   ("R655(b)", "the set difference in both directions between the gate's collected ids and the file's ids: 0 ids added, 0 removed, computed on sorted lists."),
   ("R747(b)", "the nightly's ids against the expected set")],
  "KEEP", [STAY, JOBS], ""),
 ("open", "2a", "the ruling file written once from Section 1 and hashed straight after against the architect's hash",
  [("R738(b)", "an rNNN.txt is hashed immediately after its one write, before it is read back or edited"),
   ("R684(e)", "the ruling that accepts an item-0 transcription carries the architect's independently hashed copy of the ruling text"),
   ("R739(b)", "From here a ruling file that fails its hash is cleared this way, under a ruling.")],
  "UNSURE", [RUL, SL2], "SL1 keeps the ruling in the open brief; it is not one of the five kept checks, and SL1 does not say whether its write and hash are a mechanical check; under SL2 a clean report has a dated line and no ruling to transcribe"),
 ("open", "2b", "the block's metadata composed, rendered and compared with its model, appended by transcribe_ruling.py; the plan's \"−\" count read",
  [("R747(b)", "transcribe_ruling.py is accepted for every block from here."),
   ("R102", "decision-log rows otherwise remain append-only."),
   ("R664(b)", "a commit that carries no cell note (an appended block, a note paragraph after a closure, a new file) is verified by its \"−\" count alone, which must be 0.")],
  "UNSURE", [RUL, SL2], "as 2a"),
 ("open", "2c", "the last wrap's lane-line file copied into the last close directory", [],
  "UNSURE", [RUL], "a copy the wrap ruling orders; SL1 names neither it nor a wrap"),
 ("open", "2c2", "no counterpart in the form (no plan line but the block)", [],
  "UNSURE", [RUL], "the step has no action in the form; nothing for SL1 to place"),
 ("open", "2c3", "the id list changed and STANDING_RULES.md regenerated as a ruling orders (that open's only)",
  [("R766(b)", "a regeneration of STANDING_RULES.md after new blocks changes its \"Named by\" lines, which are derived")],
  "UNSURE", [RUL], "an item-0 change a ruling orders; SL1 does not place item-0 steps"),
 ("open", "2d", "the brief committed as pasted at its item 0 and hashed",
  [("R784(g)", "(v) Each brief is committed as pasted, at its own item 0, into the evidence directory it governs")],
  "UNSURE", [RUL], "a commit step, not a check; SL1 does not place it"),
 ("open", "2e", "the item-0 check written for the brief, its diff from its model printed, dry run",
  [("R742(b)", "a check script takes every value that varies by commit (ruling numbers, N, file names, expected hashes) from its arguments or from the files it checks"),
   ("R772(c)", "a pre-commit check asserts what a diff contains — the lines it must and must not carry — and reads its numstat into the evidence"),
   ("R705(d)", "From here a check command that fails is a stop, including when the check itself is at fault"),
   ("R763(c)", "a check that crashes is a check that failed"),
   ("R673(a)", "a plan commit's line count is the prior count plus its \"+\" lines minus its \"−\" lines")],
  "UNSURE", [MECH, RUL], "mechanical once written, but written per item 0 for the ruling it carries; whether SL1's script is meant to hold it the text does not settle"),
 ("open", "2f(i)", "check && commit; push; level; the ledger row committed",
  [("R706(e)", "a check and its commit run as one chain, the commit executing only on the check's exit 0 in the same invocation"),
   ("R720(c)", "the chain is <check> && <commit>, one line, links joined by && (R716(e))"),
   ("R680(b)", "from here a ledger commit carries both."), ("R661(e)", "hook commits carry the row's exact timestamp from here."),
   ("R780(b)", "a git commit and git push that a brief directs — the engine repository's commits on main, the evidence commits, and the commit of the hook-written ledger row in claude-config — is not a print-and-review step"),
   ("R654(d)", "they are committed by this lane's next ledger step, named in its message, and recorded in the session's closure.")],
  "UNSURE", [RUL], "a commit step, not a check; SL1 does not place it"),
 ("open", "2f(ii)", "the fingerprint --compare before and after the push", [],
  "KEEP", [STAY, FP], "no clause of the file orders the compare around a push; CLAUDE.md's database invariants do"),
 ("open", "3a", "the open check's expected file written from the last close's files and this run's measurements, its keys diffed against the model's",
  [("R742(b)", "no such value is carried as a literal from an earlier script."), ("R747(b)", "session_open_check.py is accepted for what it checks")],
  "SCRIPT", [MECH], "the script's input"),
 ("open", "3a2", "each reference file the tool parses read by that reader's rule before the tool runs", [],
  "SCRIPT", [MECH], "a parse by a fixed rule; no clause of the file orders it"),
 ("open", "3b", "session_open_check.py on the expected file: repositories, plan, fingerprint, hashes, pins, dbchecks, retention, probe scratch, stage, nightly, health, Ollama, temp root, CC sessions",
  [("R747(b)", "session_open_check.py is accepted for what it checks"),
   ("R711(c)", "12f_repro/dbchecks.py is the instrument from here."),
   ("R662(e)", "from here a staged or retained copy is read by file hash only, and a fingerprint of it is its own named step."),
   ("R675(b)", "One instrument for every never-opened copy."),
   ("R658(b)", "From here the check is written as `ls data/*/review.db` and expects one path.")],
  "SCRIPT", [MECH], "the existing tool; its fingerprint and repos sections are also KEEP items (2c)"),
 ("open", "3c", "the recount script run in a scratch clone",
  [("R672(f)", "the baseline recount runs on the plan at d7bafc4 by sha256, as the 12r script's header says — the chain form from here"),
   ("R678(f)", "the recount chain now runs 12q → 12r → 12s by sha256 and is the form from here, one script per ruling that opens rows"),
   ("R714(c)", "the chained recount script's fix_units_dated_lines field is a literal reading done 19, so the dated lines are the count of record (R701(c)) and the script is not edited (R678(f))."),
   ("R747(b)", "the recount, the R510 count, the nightly's ids against the expected set and the health job's journal read stay explicit steps of an open until the script covers them"),
   ("R753(d)", "(ii) a closed pre-tag row is counted on the list until P1 closes")],
  "PACKAGE", [PKG], ""),
 ("open", "3d", "R510: the six-cell INT- rows at the last closeout and at item 0, rows in and out",
  [("R510", "\"Each close records pre-tag rows in / out and counts by class.\""),
   ("R747(b)", "the recount, the R510 count, the nightly's ids against the expected set and the health job's journal read stay explicit steps of an open until the script covers them")],
  "PACKAGE", [PKG, D510], ""),
 ("open", "3e(hold)", "the gate's launch waits for another lane's full suite or an encode",
  [("R805(f)", "before a standard gate is launched, when the snapshot names another lane's full test suite or an encode, the launch waits for it — one wait, by pid, nothing signalled, bounded at sixty minutes and by the R86 clock."),
   ("R812(a)", "the clock that bounds the gate hold of R805(f), its \"R86 clock\", is the opening of the day's window.")],
  "KEEP", [STAY, GATE], ""),
 ("open", "3e(gate)", "the standard suite as a transient user unit; launch line, ids, durations, journal window, nineteen files",
  [("R731(b)", "from here every gate's evidence directory records the complete launch line, tmux wrapper included"),
   ("R808(d)", "every gate's evidence directory records the complete launch line as it was run, the launcher's own command included, whatever launches it."),
   ("R738(c)", "the launching step holds the launch line in one variable, writes the timestamp sentence and that variable's value into launch_line.txt, then executes that variable"),
   ("R738(d)", "gate_12aa_open/'s nineteen files (gate_c2's set: collected_ids.txt and tree_at_launch.txt included) are the gate-evidence set of record from here"),
   ("R660(b)", "the before-gate reads are made at least five seconds before the launch so the window starts empty."),
   ("R660(c)", "a gate's basetemp is read immediately after the gate, before any other pytest invocation"),
   ("R696(b)", "a load or a generate during the gate is the stop."),
   ("R746(c)", "a red at the gate caused by a census miss is class (c)"),
   ("R749(b)", "a gate must exit before 07:00 UTC."),
   ("R812(a)", "a gate exits before the day's window opens."),
   ("R702(b)", "a brief that waits on a background job starts one wait, and the report names its pid."),
   ("R704(e)", "one wait means one waiting process of any kind, foreground or background, for one job."),
   ("R680(c)", "The concurrent-jobs read excludes the snapshot shell's own PIDs from here"),
   ("R655(b)", "computed on sorted lists. Order is not compared.")],
  "KEEP", [STAY, GATE], ""),
 ("open", "3e(band)", "the gate's wall time against the band",
  [("R864(a)", "A gate outside the band is reported with its concurrent jobs, and with the number of tests it selected beside the numbers the gates of the mean selected; it is not adapted to."),
   ("R683(c)", "a gate outside it is reported with its concurrent jobs, not adapted to.")],
  "KEEP", [STAY, GATE], ""),
 ("open", "3f", "after the gate: collection count, one test file, the inventory check, three diffs against the last close's files",
  [("R703(j)", "any pytest run outside a standard gate passes --basetemp under its own scratch directory"),
   ("R676(d)", "an ad-hoc pytest run in a brief passes --basetemp under the session's scratch directory")],
  "SCRIPT", [MECH], "counts and diffs against committed files"),
 ("open", "4", "the evidence commit: the hold-out scan and its negative control, the copies, the check, the commit, push, fingerprint, ledger",
  [("R731(c)", "a session-open brief's step 3 commits its gate evidence under the session's open directory in a commit of its own"),
   ("R751(e)", "an evidence commit's scope is docs(session-reports) from here"),
   ("R706(e)", "a check and its commit run as one chain")],
  "UNSURE", [STAY, GATE], "SL1 keeps the gate; whether committing its evidence, and the hold-out scan, belong to the kept gate or are outside SL1 the text does not settle"),
 # the closeout
 ("closeout", "FORM", "the form brief and the forms it names read whole before anything is composed",
  [("R683(b)", "docs/session-reports/session-12/12t_close/ closeout_12s_found.txt is the on-disk record of the closeout block's element order that R678(a) governs, and a closeout brief names it."),
   ("R662(a)", "the on-disk form the one that governs."),
   ("R784(g)", "(iv) The form of a deliverable is named by the path of a committed read-out or brief, with the deltas stated, never by pasting the form.")],
  "UNSURE", [DROP, SL1H], "SL1's sentence on re-reading names \"each open\"; SL1's heading names closeouts too; whether a closeout's re-read ends the text does not settle"),
 ("closeout", "0(i)", "HEAD and parent by cat-file -e; clean; fetch; level; one worktree; the engine tree unchanged since the last engine commit",
  [("R783(d)", "every brief's step-0 hash check uses the cat-file form"), ("R370", "sessions close pushed and measured at origin")],
  "SCRIPT", [SL1H, MECH], "the five kept checks are named for \"every open\"; at a closeout this is a mechanical check"),
 ("closeout", "0(ii)", "claude-config: the measured commit or a descendant, every commit since classed, the lane lines by content, status read as \"clean\" is read there",
  [("R654(d)", "A dirty claude-config for any other reason (edits to primer.md or any file other than PROJECT_LEDGER.md, a non-row change inside PROJECT_LEDGER.md, divergence from origin, this lane's rows missing) stays a STOP."),
   ("R663(b)", "is accepted as found and recorded by a dated note naming each commit by hash and author lane; it is not a stop."),
   ("R834(b)", "found by content: one contiguous run, in order, each line byte-equal, the run present once.")],
  "UNSURE", [SL1H, MECH], "as the open's 0d"),
 ("closeout", "0(iii)", "the regeneration command at HEAD into scratch, every differing line classified (a closeout whose item 0 regenerates)",
  [("R766(b)", "The classification is written by the check into its own evidence file, never by eye.")],
  "SCRIPT", [SL1H, MECH], ""),
 ("closeout", "0(iv)", "no gate-* user unit loaded", [],
  "SCRIPT", [SL1H, MECH], "\"leftover processes\" is kept at every open; at a closeout this is a mechanical check; no clause of the file orders it"),
 ("closeout", "0(v)", "the fingerprint --compare", [],
  "KEEP", [SL4, FP], "SL4 keeps the fingerprint unchanged; no clause of the file orders this compare"),
 ("closeout", "1a", "the ruling files written once and hashed against Section 1",
  [("R738(b)", "an rNNN.txt is hashed immediately after its one write, before it is read back or edited"),
   ("R684(e)", "the ruling that accepts an item-0 transcription carries the architect's independently hashed copy of the ruling text")],
  "UNSURE", [RUL, SL2], "as the open's 2a"),
 ("closeout", "1b", "the blocks rendered, compared with their models, appended in order",
  [("R747(b)", "transcribe_ruling.py is accepted for every block from here."),
   ("R720(b)", "a brief that transcribes two rulings in one commit carries the pair's clause form, read by CC from the model pair and quoted before use"),
   ("R732(a)", "it names the pattern — the record's most recent commit that transcribed more than one block — and CC finds it in the log"),
   ("R737(c)", "Block 133's header sentence (finding 1) is the record's form for a ruling whose text first reached disk through a later brief's paste")],
  "UNSURE", [RUL, SL2], "as the open's 2b"),
 ("closeout", "1c", "a row CLOSED on its unit's commit, in the record's note form",
  [("R514", "A finding is closed when its own acceptance test passes"),
   ("R716(b)", "a note's target is the row with the named ID and an Evidence cell, matched by its cell count"),
   ("R735(c)", "a brief carries a note's label as \"the record's form, the sub-clause named\", not a literal."),
   ("R753(d)", "(ii) a closed pre-tag row is counted on the list until P1 closes")],
  "UNSURE", [SL1H], "a record edit a ruling orders, not a check; SL1 does not place it"),
 ("closeout", "1d", "the dated units line (fix units and done)",
  [("R714(c)", "the dated lines are the count of record (R701(c)) and the script is not edited (R678(f))."),
   ("R729(c)", "so the dated lines are the count of record again (R714(c))")],
  "UNSURE", [PKG, D510], "the dated line counts fix units, not rows; SL1 moves \"the recount and the row count\" to package close and R869(d) says a session close records no row count; whether the units line goes with them the text does not settle"),
 ("closeout", "1e", "a row opened in a table of its own, its class and package stated",
  [("R541", "a finding after this ruling enters only with its class and package stated (R509)."),
   ("R543", "A Class 3 item may ride with its subject; P7 holds the rest of the Class 3 batch.")],
  "UNSURE", [SL1H], "a record edit a ruling orders, not a check; SL1 does not place it"),
 ("closeout", "1f-1g", "dated notes on named rows",
  [("R716(b)", "a note's target is the row with the named ID and an Evidence cell, matched by its cell count"),
   ("R664(b)", "a plan commit that carries N dated notes inside table-row cells has exactly N \"−\" lines")],
  "UNSURE", [SL1H], "a record edit a ruling orders, not a check; SL1 does not place it"),
 ("closeout", "1h", "a standing rule's id line and gloss; STANDING_RULES.md regenerated",
  [("R766(b)", "a pre-commit check classifies every changed line and allows the header's three hash and Selection lines, a new section for an id the list gained, and a \"Named by\" line that only appends ids")],
  "UNSURE", [SL1H], "an item-0 change a ruling orders; SL1 does not place it"),
 ("closeout", "1i", "the brief committed as pasted and hashed",
  [("R784(g)", "(v) Each brief is committed as pasted, at its own item 0, into the evidence directory it governs")],
  "UNSURE", [SL1H], "a commit step, not a check"),
 ("closeout", "1j", "the item-0 check, its diff from its model printed, dry run",
  [("R742(b)", "a check script takes every value that varies by commit (ruling numbers, N, file names, expected hashes) from its arguments or from the files it checks"),
   ("R772(c)", "it matches a count only when a record supplies that count (a tool's own report, a prior run's figure), never a prediction of the diff's shape made before the diff exists."),
   ("R664(b)", "a plan commit that carries N dated notes inside table-row cells has exactly N \"−\" lines"),
   ("R673(a)", "a plan commit's line count is the prior count plus its \"+\" lines minus its \"−\" lines"),
   ("R705(d)", "From here a check command that fails is a stop, including when the check itself is at fault"),
   ("R763(c)", "a check that crashes is a check that failed")],
  "UNSURE", [MECH, SL1H], "as the open's 2e"),
 ("closeout", "1k", "check && commit; fingerprint around the push; level; the ledger row",
  [("R706(e)", "a check and its commit run as one chain"), ("R720(c)", "the chain is <check> && <commit>, one line, links joined by && (R716(e))"),
   ("R680(b)", "from here a ledger commit carries both."), ("R661(e)", "hook commits carry the row's exact timestamp from here."),
   ("R780(b)", "is not a print-and-review step")],
  "UNSURE", [SL1H, SL4], "a commit step; its fingerprint compare is SL4's \"the fingerprint\""),
 ("closeout", "2a(i)", "the diff files: the engine tree since the session's open and since two fixed commits", [],
  "SCRIPT", [SL1H, MECH], "git diff --stat against committed files; no clause of the file orders it"),
 ("closeout", "2a(ii)", "the gate's collected ids and durations copied as the next references, the ids set against the last references",
  [("R655(b)", "the set difference in both directions between the gate's collected ids and the file's ids: 0 ids added, 0 removed, computed on sorted lists.")],
  "SCRIPT", [SL1H, MECH], ""),
 ("closeout", "2a(iii)", "dbchecks, pins, codebook and spec hashes, compared with the last close's files",
  [("R711(c)", "12f_repro/dbchecks.py is the instrument from here."),
   ("R539", "a change to what the elicited run sends (unit construction, prompts, format schemas, stage set) lands before the freeze smoke records the binding pin.")],
  "SCRIPT", [SL1H, MECH], ""),
 ("closeout", "2a(iv)", "the host state: the four band values, boot, Ollama service, earlyoom, NVRM lines",
  [("R684(d)", "\"earlyoom kill lines this boot\" means, from here, kernel-journal lines matching the pattern sending SIG(TERM|KILL) to; startup configuration lines are not kills."),
   ("R666(c)", "a launch brief states these in its confounder statement (R650(d)) and records available memory and GPU memory at launch and at exit")],
  "SCRIPT", [SL1H, MECH], ""),
 ("closeout", "2a(v)", "the retention file: every never-opened copy by file sha256, in the form the open check reads",
  [("R662(e)", "from here a staged or retained copy is read by file hash only, and a fingerprint of it is its own named step."),
   ("R675(b)", "One instrument for every never-opened copy.")],
  "SCRIPT", [SL1H, MECH], ""),
 ("closeout", "2a(vi)", "the held files listed from disk with sha256, bytes and lines", [],
  "SCRIPT", [SL1H, MECH, SL4], "SL4 keeps the held files unchanged; no clause of the file orders the list"),
 ("closeout", "2b", "every job run since the last read, as the open's step 1",
  [("R749(b)", "An open or closeout reads every scheduled job that has run on the current HEAD since the last recorded read, each against the expected file that governs it")],
  "SCRIPT", [SL1H, MECH], "the jobs read is kept \"at every open\"; at a closeout it is a mechanical check against committed files; a health job is read as readings (the open's 1a)"),
 ("closeout", "2c", "the recount (a new script when a row opened) and R510",
  [("R510", "\"Each close records pre-tag rows in / out and counts by class.\""),
   ("R678(f)", "one script per ruling that opens rows"),
   ("R672(f)", "the baseline recount runs on the plan at d7bafc4 by sha256, as the 12r script's header says — the chain form from here"),
   ("R714(c)", "the chained recount script's fix_units_dated_lines field is a literal reading done 19, so the dated lines are the count of record (R701(c)) and the script is not edited (R678(f))."),
   ("R541", "The finish line is this list closed.")],
  "PACKAGE", [PKG, D510], ""),
 ("closeout", "2d", "the band computed under R864(a) from the gates their rulings entered as clean",
  [("R864(a)", "The closeout computes the band under this clause and writes beside it, as a reading, the figure from the last four standard gates of every kind. The wrap ruling records the band and does not choose it."),
   ("R683(c)", "cut from the last four standard gates on this host state")],
  "UNSURE", [GATE, SL4], "SL1 keeps the gate \"with its hold and band\" at every open and SL4 keeps \"the band and hold\"; the computation reads which gates the rulings entered as clean, and whether that is a script's the text does not settle"),
 ("closeout", "2e", "a new expected-nightly file when the engine tree changed, read by the open check's nightly reader before it is staged",
  [("R749(b)", "against the closeout's new expected file after a change.")],
  "UNSURE", [JOBS, MECH], "SL1 keeps the jobs read \"against the expected nightly\"; it does not say who writes the expected nightly; the reader test on it is mechanical"),
 ("closeout", "2f", "the lane line drafted for the global primer, not applied",
  [("R834(b)", "A wrap finds the five lines to replace by content, from the lane-line file's \"−\" lines, and not by line number.")],
  "UNSURE", [SL1H], "prose for the wrap ruling; SL1 does not place it"),
 ("closeout", "2g", "the closure paragraphs and the next session's expected-values block",
  [("R662(a)", "The block's element list (the 12q-CLOSE brief's step 9) is the closeout block's form from here"),
   ("R683(b)", "a closeout brief names it."),
   ("R729(c)", "the closeout block's element order of record is 12x's and 12y's as printed, with that element"),
   ("R647(c)", "every \"Expected values at session-N open\" block states the temp root at the open as the nightly's basetemp directory"),
   ("R751(c)", "the Status table, the latest closure paragraph and its \"Expected values\" block, the decision log's last block, and every block, row or read-out a brief names")],
  "UNSURE", [SL1H, D510], "prose; R869(d) takes the row count out of a session close; the expected-values block is what a script would read its values from (2d), and SL1 does not say whether it stays prose"),
 ("closeout", "2h", "the closeout check, the hold-out scan with its negative control, the commit, push, fingerprint, ledger",
  [("R706(e)", "a check and its commit run as one chain"), ("R720(c)", "the chain is <check> && <commit>, one line, links joined by && (R716(e))"),
   ("R370", "sessions close pushed and measured at origin")],
  "UNSURE", [SL1H, SL4], "a commit step; its fingerprint compare is SL4's \"the fingerprint\""),
]
# the wrap rows of 12ap_SORT/steps_12ap_sort.tsv: no form brief holds them
W = [("R865(g): the lane line approved, changed as ruled, applied by content", [("R834(b)", "A wrap finds the five lines to replace by content, from the lane-line file's \"−\" lines, and not by line number.")]),
     ("/wrap steps 0 and 1: the session identified; tasks it armed and queued messages", []),
     ("/wrap step 2: git: staged by name, committed, pushed when a fast-forward, measured at origin", [("R370", "sessions close pushed and measured at origin")]),
     ("/wrap step 4: the global primer proposed as a diff", []),
     ("/wrap step 4b: the ledger settled", [("R661(e)", "hook commits carry the row's exact timestamp from here."), ("R654(d)", "they are committed by this lane's next ledger step, named in its message, and recorded in the session's closure.")]),
     ("/wrap step 4c: the project primer written, its earlier state copied first", []),
     ("/wrap step 5: the closeout block and the verdict", [])]
for t, c in W:
    S.append(("wrap", t.split(":")[0], t.split(": ", 1)[1], c, "UNSURE", [SL1H], "SL1 names opens and closeouts; the wrap is neither, and no form brief of this read holds its steps (12ap_SORT/steps_12ap_sort.tsv does)"))

bad = []
for p, st, what, cl, d, basis, why in S:
    if d not in ("KEEP", "SCRIPT", "PACKAGE", "DROP", "UNSURE"): bad.append(f"{st}: disposition {d}")
    for cid, q in cl + basis:
        if cid not in CL: bad.append(f"{st}: {cid} not a section of the file")
        elif N(q) not in CL[cid]: bad.append(f"{st}: {cid} quote not found: {q[:70]}")
if bad: print("REFUSED:", *bad, sep="\n  "); sys.exit(1)
cell = lambda s: s.replace("\t", " ").replace("\n", " ")
with open(f"{OUT}/steps_12ap_openscript.tsv", "w", encoding="utf-8") as f:
    f.write("process\tstep\twhat it does\tclauses of STANDING_RULES.md that order or shape it (id: quoted line)\tSL1 disposition\tthe words it rests on (R869(c)/(d), quoted)\twhy, or what the text leaves open\n")
    for p, st, what, cl, d, basis, why in S:
        f.write("\t".join(cell(x) for x in (p, st, what, " ; ".join(f"{c}: \"{q}\"" for c, q in cl) or "none in the file",
                                             d, " … ".join(f"{c}: \"{q}\"" for c, q in basis), why or "-")) + "\n")
# 2b: every clause of the file the table cites, with its steps and what SL1 does to it, computed from the dispositions
by = OrderedDict()
for p, st, what, cl, d, basis, why in S:
    for c, q in cl: by.setdefault(c, []).append((p, st, d))
# of the clauses a removed open step cites, those whose words order the step (the rest only shape how it is done); read from each quoted line
ORD = {("open", "FORM"): set(), ("open", "3c"): {"R747(b)"}, ("open", "3d"): {"R510", "R747(b)"}}
def verdict(c, xs):
    if c == "R510": return "amended by R869(d) already (\"Each close\" reads as each package close)"
    removed = [f"{p} {s}" for p, s, d in xs if p == "open" and d in ("DROP", "PACKAGE") and c in ORD[(p, s)]]
    if removed: return "would need amending when the script is adopted (R869(d)): it orders " + ", ".join(removed) + ", which SL1 removes from the open"
    shaped = [f"{p} {s}" for p, s, d in xs if p == "open" and d in ("DROP", "PACKAGE")]
    if shaped:
        rest = {d for p, s, d in xs if f"{p} {s}" not in shaped}
        return ("shapes " + ", ".join(shaped) + ", which SL1 removes from the open, and orders none of it: it goes with the step (to package close, or out with the re-read)"
                + ("" if not rest else "; for its other steps: " + verdict_rest(rest)))
    return verdict_rest({d for p, s, d in xs})
def verdict_rest(ds):
    if "UNSURE" in ds: return "not settled: it governs a step whose disposition is UNSURE"
    if ds == {"KEEP"}: return "left standing: it governs kept steps only"
    if ds == {"SCRIPT"}: return "moves into the script: every step it governs is SCRIPT"
    if ds == {"PACKAGE"}: return "moves to package close: every step it governs is PACKAGE"
    return "left standing for its KEEP steps; moves into the script for its SCRIPT steps" if ds == {"KEEP", "SCRIPT"} else "mixed: " + ",".join(sorted(ds))
order = list(CL)
with open(f"{OUT}/clauses_12ap_openscript.tsv", "w", encoding="utf-8") as f:
    f.write("clause\tsteps it governs (process step: disposition)\tSL1, by its words\n")
    for c in sorted(by, key=order.index):
        f.write(f"{c}\t{'; '.join(f'{p} {s}: {d}' for p, s, d in by[c])}\t{verdict(c, by[c])}\n")
cnt = Counter((p, d) for p, st, w, cl, d, b, y in S)
print(f"STANDING_RULES.md at {C}: {len(CL)} sections; quotes checked: {sum(len(cl) + len(b) for _, _, _, cl, _, b, _ in S)}, all found")
print("steps by process:", dict(Counter(p for p, *_ in S)), "total", len(S))
for p in ("open", "closeout", "wrap"): print(p, {d: cnt[(p, d)] for d in ("KEEP", "SCRIPT", "PACKAGE", "DROP", "UNSURE") if cnt[(p, d)]})
print("all:", dict(Counter(d for _, _, _, _, d, _, _ in S)))
print("clauses cited:", len(by), "of", len(CL), "; not cited:", [c for c in CL if c not in by])
print("verdicts:", dict(Counter(verdict(c, by[c]).split(":")[0].split(" (")[0] for c in by)))
print("would need amending:", [c for c in by if verdict(c, by[c]).startswith("would need")])
print("shape a removed step only:", [c for c in by if verdict(c, by[c]).startswith("shapes")])

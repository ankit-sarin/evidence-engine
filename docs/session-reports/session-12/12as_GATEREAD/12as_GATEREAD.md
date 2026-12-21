# 12as-GATEREAD — what ran beside the 12as-OPEN gate

*Read-only read-out, session 12as, 2026-12-21 UTC. Item 0 `400b7a6` (the brief file). Nothing was run against any process. No gate, no pytest, no model call, no live write. Every figure below is quoted from a command's output, kept in `~/scratch/12as-gateread/`, which is not committed. A classing made by eye is marked as CC's judgement. This read-out gives no verdict on how the gate enters the series and makes no recommendation: that is the ruling's.*

**How other lanes appear here.** A process of another lane is given by its pid, its start time, its kind (its comm name, or a description where the comm name is a file name of that lane) and its measured figures. A unit of another lane is given by its kind and its times. What names them (their units, commands and working directories) is in `~/scratch/12as-gateread/process_detail.txt`, which is not committed (sha256 `44d38f3e7ae9dab77d25cc8841ea33344ccc3b90d23d2ee3a58bd989a4008073`, 5,256 B, 29 lines).

**The window.** The gate ran from 2026-12-21T21:51:30.060Z (`gate_launch.txt`) to 22:11:37.163Z (`gate_exit.txt`), 1207.10 s. The 3a reads were taken at 21:51:14 and 22:12:01 UTC, 1246.5 s apart (`12as_open/long_jobs_12as_open.txt`). Both bracket the window.

**Sources.** The data of the 12as-OPEN 3a reads, `~/scratch/12as-open/long_jobs_read{1,2}.json`, holds each process's pid, start time, state, nice value, threads, CPU seconds, bytes read and written, kind, lane, and whether it was in this session's tree or the gate's unit. It does not hold parent pids. The other sources are the user and system journals for 21:45:00–22:15:00 UTC, read with `journalctl`; the committed gate evidence `12as_open/gate_12as_open/`; and `/proc`, read at 22:27 UTC.

## (1) The four processes

| pid | start (UTC) | kind | lane | read 1 (21:51:14) | read 2 (22:12:01) | state, nice, threads | CPU s at its read | bytes read / written at its read | alive at 22:27 | end, as the record places it |
|---|---|---|---|---|---|---|---|---|---|---|
| 682557 | 21:49:26 | python | another lane | present | absent | R, 0, 1 | 107.16 | 2,435,727,360 / 757,334,016 | no | between 21:51:20 (the before snapshot shows it) and 21:59:14 (see below) |
| 682561 | 21:49:26 | python | another lane | present | absent | R, 0, 1 | 107.21 | 40,501,248 / 755,748,864 | no | as 682557 |
| 682563 | 21:49:26 | python | another lane | present | absent | R, 0, 1 | 107.23 | 0 / 755,748,864 | no | as 682557 |
| 745973 | 22:08:30 | python | another lane | absent | present | D, 0, 2 | 134.07 | 64,274,173,952 / 15,652,331,520 | no | 2026-12-21T22:17:49Z, killed by the kernel's OOM killer inside its own unit's memory cgroup (journal) |

- **682557, 682561, 682563.** Each was a single-threaded Python batch process of another lane, held by a transient systemd user unit. The user journal shows three such units started at 21:49:27, one second after the three processes' start time. Those three units ended at 21:51:51 (a stop), 21:52:21 and 21:59:14. Their journal CPU totals were 144.427 s, 173.910 s and 585.620 s, 903.957 s together. Which pid belonged to which unit is not recorded: 3a's reads hold no parent pid, and the processes have ended. As a set, then, one of the three was alive for 21 s of the gate's window, one for 51 s and one for 464 s. Together they used 582.357 CPU s between read 1 and their ends: the units' 903.957 s less the 321.60 s the three pids had used at read 1. That assumes each unit held only its one pid, which the record does not prove. No descendant of them is alive.
- **745973.** A Python batch process of another lane with two threads, in uninterruptible I/O wait (state D) at read 2. It was the main process of a transient user unit started at 22:08:31. A shell-script driver of that lane started that unit through `systemd-run` (pid 745972, start 22:08:30; the journal's "Running as unit" line from that pid). It was alive for the last 187 s of the gate's window. By read 2 it had used 134.07 CPU s and read 64.3 GB from storage in its 211 s of life. The kernel killed it at 22:17:49, 6 min 12 s after the gate's exit, with `constraint=CONSTRAINT_MEMCG`; the `oom_memcg` was its own unit's cgroup. No descendant of it is alive.

## (2) Whether any was this session's own

No. Every Bash command this session started between 21:46:00 and 22:13:00 UTC is listed, with its time and purpose, in `~/scratch/12as-gateread/session_commands.txt` (60 commands, from this session's transcript, read only).

- The commands that ran or could start a Python process before read 1 were:
  - the 12as-OPEN step 0 reads (python3 one-liners);
  - the item-0 render, append and check at 21:48:30, 21:48:33, 21:49:14 and 21:49:27;
  - the script run at 21:49:56;
  - the explained-file writer at 21:50:24;
  - the 3a and 3b reads at 21:51:14.
- No command of this session started at or within a second of 21:49:26. The commands either side of it began at 21:49:23.6 (a heredoc writing the commit message; no Python) and 21:49:27.6 (the item-0 check and commit).
- At read 1 the three pids were outside this session's tree, and their working directories were not this repository (3a's `own_tree` false, `lane` "another lane").
- The journal starts the three units at 21:49:27 from the user manager, not from this session.
- 745973 started at 22:08:30, while this session was waiting on the gate. Its only commands then were the bounded wait (started 21:51:33) and a one-second no-op (21:51:36).

## (3) Both reads with no threshold

From `reads_2c.py` (`reads_2c_out.txt`). The 3a read marked this session's tree as every descendant of this session's ancestors; see finding 3.

**In one read only: 25 processes.**

- **This session, read 1 only (9):**
  - the login's own processes: 679613 tailscaled, 679621 bash, 679637 sh and 679655 code-b0a88f1ae0, each started 21:46:28;
  - 679943 sh (21:46:32);
  - 681114 sh (21:47:54);
  - 682641 sleep (21:49:28);
  - 683639 bash and 683642 python3 (21:51:13), the 3a read itself.
  
  Each had at most 1.87 CPU s at read 1.
- **Another lane, read 1 only (3):** the three pids of section (1).
- **This session, read 2 only (4):**
  - 745577 bash (22:05:04), 0.03 CPU s;
  - 746264 sleep (22:11:54);
  - 746297 bash and 746299 python3 (22:12:00), the second 3a read.
- **Another lane, read 2 only (9):**
  - a second login's processes, each started 22:00:56: 685354 tailscaled, 685362 bash, 685378 sh and 685396 code-b0a88f1ae0 (0.75 CPU s). The system journal shows a login session scope started then. CC's judgement: a remote-editor login of the same user; the record does not say which lane.
  - 745563, a shell-script driver (22:05:02), 0.00 CPU s;
  - 745971, a shell script (22:08:30), 0.00 CPU s;
  - 745972 systemd-run (22:08:30), 0.00 CPU s;
  - 745973 python (section (1));
  - 746022 sleep (22:09:56).

**In both reads with one start time: 40 processes. The fifteen with the most CPU seconds between the reads:**

| pid | start (UTC) | kind | lane | CPU s between the reads | bytes read between the reads |
|---|---|---|---|---|---|
| 680975 | 2026-12-21T21:47:52 | MainThread | this session (the login's editor server; finding 3) | 67.61 | 0 |
| 2738 | 2026-11-30T01:01:23 | python | another lane | 16.11 | 0 |
| 4088265 | 2026-12-10T23:10:11 | python | another lane | 16.09 | 0 |
| 2744 | 2026-11-30T01:01:23 | python | another lane | 15.36 | 0 |
| 2573509 | 2026-12-20T08:05:40 | uvicorn | another lane | 13.85 | 0 |
| 2750 | 2026-11-30T01:01:23 | python | another lane | 9.54 | 0 |
| 681648 | 2026-12-21T21:48:06 | claude | this session | 6.66 | 2,360,483,840 |
| 2837 | 2026-11-30T01:01:23 | systemd (the user manager) | another lane, by 3a's rule | 3.99 | not readable |
| 680360 | 2026-12-21T21:46:41 | claude | this session | 3.74 | 80,711,680 |
| 679781 | 2026-12-21T21:46:30 | MainThread | this session (the login's editor server) | 2.52 | 0 |
| 680964 | 2026-12-21T21:47:52 | MainThread | this session (the login's editor server) | 2.23 | 7,155,712 |
| 679710 | 2026-12-21T21:46:28 | MainThread | this session (the login's editor server) | 2.00 | 4,096 |
| 681196 | 2026-12-21T21:47:54 | pet | this session (the login's editor server) | 1.34 | 0 |
| 3858002 | 2026-12-16T07:14:05 | an MCP server | another lane | 1.31 | 0 |
| 679947 | 2026-12-21T21:46:32 | pet | this session (the login's editor server) | 1.31 | 0 |

The gate's unit has no process in either read: its pytest started after read 1 and ended before read 2.

## (4) The host's busy cores

From `/proc/stat` in the two reads and the user journal (`attrib_2d.txt`). Busy time is all CPU time less idle and iowait, for every user: **2674.4 CPU s over 1246.5 s, 2.15 cores.**

| what | CPU s between the reads | source |
|---|---|---|
| the gate's unit | 212.314 | user journal: "gate-12as_open.service: Consumed 3min 32.314s CPU time, 1.6M memory peak, 0B memory swap peak." |
| this session's tree, as 3a marked it (claude and the login's editor server) | 90.55 | the reads |
| other processes of this user in both reads | 76.40 | the reads |
| other processes of this user in read 2 only, started after read 1 (745973's 134.07 among them) | 134.82 | the reads |
| another lane's transient units that started and ended between the reads: twelve | 1453.375 | user journal "Consumed" lines |
| the three units of section (1), after read 1 | 582.357 | user journal less the reads (section (1)) |
| **attributed** | **2549.8** | |
| **remainder** | **124.6 (0.100 of a core)** | |

Of the 2.15 cores, another lane's diagnostic units account for 2169.8 CPU s from the reads and the journal together, 1.74 cores on average. The gate's unit accounts for 212.3 CPU s, 0.17 of a core.

The record cannot attribute everything:

- 3a read the processes of this user only. Processes of other users (root, the Ollama service and system services) were not read and are inside the remainder.
- A process that started and ended between the reads was not seen by the reads. The twelve units above are counted from the journal's "Consumed" lines instead.
- Three further transient units of another lane started at 21:51:34. The journal in and after the window holds no "Consumed", stop or failure line for them, and no process of theirs is in read 2. Their CPU is not measurable from the record.

## (5) The journals, 21:45:00–22:15:00 UTC

**User journal** (448 lines; counted by program, `user_journal.txt`):

- **This lane:** `gate-12as_open.service` started at 21:51:30. Its "Consumed" line is at 22:11:43. No other unit of this lane started or stopped.
- **Another lane's long index-build unit** (J's unit; pid 1483450, started 2026-12-19T21:08:07Z, per 12ar-GATEREAD) was stopped at 21:45:35. That is 5 min 55 s before the gate's launch and 5 min 39 s before read 1. Its journal line gives 1d 10h 56min 46.547s of CPU over its life.
- **Another lane's diagnostic transient units: 20 started in the window**, by kind short Python batch jobs and one shell-script driver:
  - 3 at 21:49:27 (section (1));
  - 3 at 21:51:34 (no end line);
  - 4 at 21:51:51, each ending about 21:56:45 with 292–295 CPU s;
  - 9 in sequence from 21:59:46 to 22:08:31;
  - 1 driver at 22:05:03.
  
  Two of them were killed by the kernel's OOM killer, each inside its own unit's memory cgroup: one at 22:06:37, inside the gate's window (pid 745756, a Python process of that lane), and 745973 at 22:17:49. Both kills carry `constraint=CONSTRAINT_MEMCG` with `oom_memcg` the unit's own cgroup. The 22:06:37 kill was during the gate. earlyoom logged no kill in the window, and the kernel logged no `NV_ERR_NO_MEMORY` line in it.
- **A second lane's services:** 58 short activations (paired start and finish), the longest 1 s, 10 s together. None has a "Consumed" line. Its web service (pid 2573509) ran throughout, as in earlier gates' snapshots.

**System journal** (counted by program):

- 30 runs of the per-minute system activity collector (`sysstat-collect.service`);
- one run each of the APT news, ESM cache and PackageKit services at 22:01:24–22:01:26;
- 3 cron lines, all root's (`debian-sa1`);
- no cron line of this user;
- one `crontab` LIST by this user at 21:50:00, which is this lane's `sl1_check.py` reading the crontab (its crontab check, run at 21:49:56);
- two login session scopes of this user, at 21:46:29 (CC's judgement: the login hosting this session) and 22:00:57 (section (3)).

## (6) The durations

From `durations_2f.py` (`durations_2f_out.txt`) against `12ap_close/durations_12ap_u42.txt`.

| gate | phases | in both | sum, gate less reference | phases that grew, their growth | largest single growth | phases ≥1 s in the reference, median ratio | all phases, gate / reference |
|---|---|---|---|---|---|---|---|
| 12as-OPEN | 3000 | 2893 | +75.36 s | 1448, 85.03 s | 0.51 s | 35, 1.000 | 1194.33 / 1118.01 s |
| 12ar-OPEN | 2988 | 2890 | +33.15 s | 1142, 44.31 s | 0.26 s | 35, 1.000 | 1151.99 / 1118.01 s |

The architect's figures for 12as (2893; +75.4 s; 85.0 s; 0.51 s; 35, 1.000) are reproduced.

## (7) R864(a)'s three tests and R887(b): the facts as measured

Window: 21:51:30–22:11:37 UTC, 1207.10 s.

1. **A full test suite of another lane, or an encode, between launch and exit.**
   - Neither appears in the record. Both host snapshots list no pytest and no ffmpeg or nvenc process.
   - The units that started in the window are, by their commands, batch jobs, not test runs. This is CC's judgement from their command lines in `process_detail.txt`.
   - The second lane's 58 activations lasted at most 1 s each.
2. **Other lanes' test runs, together.** None seen: 0 s.
3. **Launched at the bound of a hold.** No. The hold snapshot says "not needed" (`12as_open/hold_snapshot.txt`).
4. **R887(b): a long batch job of another lane through the whole window.**
   - J's unit was stopped at 21:45:35, before the launch. J was absent at both reads.
   - No single process of another lane was alive from before the launch to after the exit, other than its long-lived services in the table of section (3) (2738, 2744, 2750, 4088265 and 2573509, at 9.5–16.1 CPU s each over the 1246.5 s).
   - Another lane's series of diagnostic batch units did run across the whole window, one unit after another. The first started at 21:49:27, before the launch. Units were running at the exit: 745973, which ended at 22:17:49, and the driver started at 22:05:03, which ended after the exit; the journal shows a unit of the same kind started again at 22:18:59. Together they used 2169.8 CPU s between the reads, 1.74 cores on average. Their storage figures are in section (1).
5. **Each of the four processes in the window:**
   - The three section (1) pids: as a set, 21 s, 51 s and 464 s of the window, 582.357 CPU s after read 1 together. Each was at 90.9–100.0 %CPU in the before snapshot.
   - 745973: the last 187 s of the window, 134.07 CPU s and 64.3 GB read by 22:12:01. It was at 63.6 %CPU in the after snapshot.

## (8) What could not be measured

- **Which of the three units each of 682557, 682561 and 682563 belonged to,** and so how long each pid was alive. 3a's reads hold no parent pid, and the processes have ended.
- **The CPU and storage use of three units started at 21:51:34.** No end line is in the journal and no process of theirs is in read 2.
- **Processes of other users,** which 3a did not read.
- **A process of this user that started and ended between the reads,** unless its unit's journal "Consumed" line counts it.
- **Storage contention in figures beyond the four processes' own counters:** no per-device I/O was sampled.
- **Whether the gate's own phases were slowed by any of this.** Section (6) is a comparison, not an attribution.

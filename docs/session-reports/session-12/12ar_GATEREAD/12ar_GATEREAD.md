# 12ar-GATEREAD — what ran beside the 12ar-OPEN gate, and whether it ran beside the 12aq-OPEN gate and the 2026-12-20 nightly

*Read-only read-out, session 12ar, 2026-12-20 UTC. Item 0 `26c5fd1` (R886 as Block 284, and the brief file). Nothing was run against J or its lane. No gate, no pytest, no model call, no live write. Every figure below is quoted from a command's output; that output is kept in `~/scratch/12ar-gateread/`, which is not committed. A classing made by eye is marked as CC's judgement. This read-out gives no verdict on whether J confounds any gate and makes no recommendation: that is the ruling's.*

**Who J is, in this record.** J is another lane's process: pid 1483450, started 2026-12-19T21:08:07Z, described below by its kind and its measured figures. What names it (its working directory, its command line, the unit that holds it) is in `~/scratch/12ar-gateread/job_detail.txt`, which is not committed. Other lanes' processes are likewise named by kind only.

`gateread_12ar.tsv`, beside this file, holds section (3)'s and section (5)'s rows. In its first block, `kind` is `gate` or `nightly`. Its later rows are `test` (all ids, an id absent from a durations file counted as 0) and `test_common` (ids listed in all five gates' durations files).

## (1) J now

Read at 2026-12-20T21:23:12Z from `/proc/1483450/{stat,status,cmdline,cwd,io,cgroup}`, `ps`, `nvidia-smi` and `ss -tnp` (`j_now.txt`, `j_ps.txt`).

- **Found by pid and start time:** the start time read from `/proc` is 2026-12-19T21:08:07Z. That equals the 12ar-OPEN session's reading ("start matches the 12ar-OPEN reading (2026-12-19T21:08:07Z): True").
- **What holds it:** its parent, pid 1483438, is a `bash` shell. That shell is the main process of a systemd user unit of another lane, under the user manager (pid 2837). The shell has one other child, pid 1483451, a `tee` that appends the job's output to that lane's own log file. All three run at nice 10. There is no tmux pane and no interactive shell in its ancestry.
- **State:**
  - nice 10; state R in `/proc` at the read, `DN` in `ps` a moment later; 1 thread; resident memory 631.2 MiB.
  - Since its start: 70,254.5 s of CPU over an age of 87,305 s, which is **0.805 of one core** on average.
  - Since its start: 45,768,162,410,496 bytes read from storage (`read_bytes`, about 45.8 TB) and 989,672,316,928 bytes written (`write_bytes`, about 0.99 TB).
- **Descendants:** none live ("live descendants: 0").
- **GPU and Ollama:** `nvidia-smi` lists 0 compute processes, so J holds no GPU memory. `ss -tnp` shows 0 connections from J's tree to port 11434.
- **Its kind (CC's reading of its arguments):** a Python interpreter running one long, single-threaded batch job that reads several large bibliographic data directories and writes an on-disk index under the lane's own data directory, through a temporary directory of its own.

## (2) The live samples

Three samples of 60 s each, their starts 180 s apart (`sample.py`, `samples.txt`). This lane ran nothing else while they were taken. The host has 20 cores (`os.cpu_count`).

| sample (UTC start) | J's CPU, s (share of one core) | J read, B (MB/s) | J written, B | load (1/5/15 min), start → end | MemAvailable at end | host CPU % user / nice / system / idle / iowait | GPU util, start → end |
|---|---|---|---|---|---|---|---|
| 21:23:36 | 38.4 (0.640) | 64,509,169,664 (1074.5) | 0 | 1.03 1.07 1.15 → 1.06 1.07 1.14 | 114,291,428 kB | 0.3 / 1.7 / 0.8 / 95.4 / 1.7 | 0 % → 0 % |
| 21:26:36 | 39.2 (0.653) | 67,619,139,584 (1126.4) | 0 | 1.06 1.07 1.13 → 1.02 1.06 1.12 | 114,310,664 kB | 0.3 / 2.6 / 1.0 / 94.3 / 1.7 | 0 % → 0 % |
| 21:29:36 | 38.3 (0.638) | 66,609,598,464 (1109.5) | 0 | 1.00 1.03 1.10 → 1.00 1.03 1.09 | 114,358,336 kB | 0.4 / 2.4 / 0.9 / 94.5 / 1.7 | 0 % → 0 % |

`nvidia-smi` reports GPU memory used and total as `[N/A]` on this host, so GPU memory could not be sampled.

## (3) The four windows

From the record's own files (`timings.py`, `timings.txt`). Gate times come from `gate_launch.txt` line 1 and `gate_exit.txt`, and wall time from `gate_wall.txt`. Nightly times come from the log's `Run:` line and the log's mtime, and wall time from the pytest summary line.

| window | source | start (UTC) | end (UTC) | wall, s | J started before its end |
|---|---|---|---|---|---|
| W0, the 2026-12-19 nightly | `logs/nightly_test_20261219.log` ("Run: 2026-12-19 09:00:01 UTC"; "3828 passed, 17 deselected, 1 xfailed, 2 warnings in 1132.55s") | 2026-12-19T09:00:01Z | 2026-12-19T09:18:56Z | 1132.55 | no |
| W1, the 12aq-OPEN gate | `12aq_open/gate_12aq_open/` | 2026-12-19T22:01:40Z | 2026-12-19T22:20:51Z | 1151.70 | yes (J was 53 min old at launch) |
| W2, the 2026-12-20 nightly | `logs/nightly_test_20261220.log` ("Run: 2026-12-20 09:00:01 UTC"; "… in 1327.61s"), and `12aq_close/nightly_20261220.txt` | 2026-12-20T09:00:01Z | 2026-12-20T09:22:11Z | 1327.61 | yes |
| W3, the 12ar-OPEN gate | `12ar_open/gate_12ar_open/` | 2026-12-20T20:22:03Z | 2026-12-20T20:41:27Z | 1163.77 | yes |

J is one process, alive from 2026-12-19T21:08:07Z to this read, so its start lies before the ends of W1, W2 and W3 and after the end of W0. J has no live descendant now. A descendant that ran and has since ended cannot be seen.

**A premise that did not survive contact with disk:** the nightly logs are not under `~/logs`. They are under the repository's own ignored `logs/` directory, which is where the nightly script writes them and where `sl1_check.py`'s `DEFAULT_PATHS` names them (`"nightly_logs": "logs"`, under `--repo`).

## (4) What else was beside each window

**Hold and host snapshots.** The two nightlies have none.

- **W1:**
  - The hold snapshot (2026-12-19 22:01:33) matched one process, another lane's long-running web service, which earlier clean gates' snapshots also name.
  - The before-gate host snapshot's `top` CPU line reads "5.1 us, 0.9 sy, 5.1 ni, 88.9 id". J is not among the 14 lines `top` prints there.
  - The after-gate snapshot (22:20:52) lists J in `top`: "1483450 … 30 10 … 1.0g … R 100.0 0.9 71:24.58 python". Load is 3.01, 2.71, 2.27.
  - The concurrent-jobs list in both snapshots names only the web service.
- **W3:**
  - The hold snapshot (20:21:50) matched only the same web service.
  - Before the gate, `top` reads "0.0 us, 1.4 sy, 3.3 ni, 93.5 id, 1.9 wa".
  - After the gate (20:41:27), `top` lists J at "R 63.6 … 19,04 python", nice 10. Load is 2.70, 2.55, 2.15.
  - The concurrent-jobs list names only the web service.

**The Ollama journal** (`journalctl -u ollama`, from each window's start to one second past its end; `ollama_windows.txt`):

| window | lines | GET | POST | chat / generate | load lines |
|---|---|---|---|---|---|
| W0 | 0 | 0 | 0 | 0 | 0 |
| W1 | 0 | 0 | 0 | 0 | 0 |
| W2 | 0 | 0 | 0 | 0 | 0 |
| W3 | 0 | 0 | 0 | 0 | 0 |

W3's after-gate read-only requests are logged at 20:41:33, after that bound.

**The Sunday sweep of 2026-12-20, beside W2** (`12aq_close/health_job_20261220.txt`, `12aq_close/nvrm_this_boot_20261220.txt`):
- The dated log's own line reads "Mode: full (Sunday (UTC) full sweep); Resident at start: none; Done: Sun Dec 20 07:05:09 AM UTC 2026". The log file's mtime is 2026-12-20 07:05:09.25 UTC.
- The journal window 06:59–07:12 holds "POST /api/generate x20" and "model loads (starting runner --model) 20".
- The NVRM line is "2026-12-20T07:04:24+00:00 … Out of memory [NV_ERR_NO_MEMORY]".
- The sweep ended 1 h 54 min 52 s before W2 started.

**The shared pytest temp root**, from the gates' own `temp_root_before.txt` and `temp_root_after.txt`, and the current listing:
- **W0:** one directory, the nightly's own (`pytest-current` created 2026-12-19 09:00:05, last change 09:18:55).
- **W1:** one directory, the gate's own (created 22:01:43, last change 22:20:50). No other directory's time falls inside.
- **W2:** one directory, the nightly's own (last change 09:22:10). The directory before it in the sequence was last changed at 08:04:34, before W2 started; when it was created cannot be read from what remains.
- **W3:** one directory, the gate's own (created 20:22:06, last change 20:41:26). No other directory's time falls inside.

**sysstat** (`sar -u` and `sar -d` over each window, from `/var/log/sysstat/saDD`; `sa16` was read from a copy of its `.xz` decompressed into scratch; `sysstat_windows.txt`). Averages across the window; the disk is `nvme0n1`, in sysstat 12.6.1's columns:

| window | J beside it | %user | %nice | %system | %iowait | %idle | tps | rkB/s | wkB/s | aqu-sz | await, ms | %util |
|---|---|---|---|---|---|---|---|---|---|---|---|---|
| G-861b (2026-12-16 06:15–06:34) | no | 0.95 | 0.00 | 0.31 | 3.43 | 95.32 | 838.58 | 1.15 | 10801.40 | 0.96 | 0.87 | 68.21 |
| G-863c (2026-12-17 00:05–00:26) | no | 0.96 | 0.00 | 0.28 | 3.36 | 95.40 | 815.44 | 33.76 | 10345.44 | 0.94 | 0.87 | 66.96 |
| G-876a (2026-12-18 06:30–06:55) | no | 0.84 | 0.00 | 0.28 | 2.66 | 96.22 | 653.67 | 0.83 | 8355.21 | 0.75 | 0.87 | 53.03 |
| W0 (2026-12-19 09:00–09:19) | no | 0.99 | 0.01 | 0.58 | 3.47 | 94.96 | 850.90 | 0.89 | 11176.80 | 0.99 | 0.88 | 69.17 |
| W1 (2026-12-19 22:00–22:21) | yes | 1.02 | 4.91 | 0.69 | 3.28 | 90.10 | 908.62 | 9248.15 | 15292.89 | 0.99 | 0.84 | 63.63 |
| W2 (2026-12-20 09:00–09:23) | yes | 0.94 | 3.28 | 1.51 | 4.38 | 89.89 | 4067.99 | 116134.66 | 209917.88 | 11.63 | 2.80 | 63.50 |
| W3 (2026-12-20 20:20–20:42) | yes | 0.92 | 1.96 | 1.12 | 5.29 | 90.71 | 6817.25 | 738240.44 | 9759.90 | 2.04 | 0.27 | 46.01 |

For reference, the hour before J started (2026-12-19 20:00–21:05) averages 0.00 %nice and 0.03 %iowait, with 760.45 rkB/s. sysstat keeps no per-process figures here, so these shares are the host's and are not attributed to J by the files themselves. Read as CC's judgement: the %nice share is the only niced work on the host (the process table holds no other niced process now; section 6), and on 20 cores 4.91 % is about one core.

## (5) The gates' timings

From each gate's `gate_wall.txt`, `gate.log` and durations file, and from the two nightlies' logs and `logs/nightly_durations_*.txt` (`timings.txt`, `timings_common.txt`). Each band gate's evidence directory was found from its ruling's wall time: `12ao_open/gate_12ao_open/` (R861(b), "wall: 1114.816801275 s"), `12ao_U36B/gate_u36b/` (R863(c), "wall: 1142.378439752 s") and `12ap_U42/gate_u42/` (R876(a)).

| run | wall, s | collected / deselected / selected | durations rows | call, s | setup, s | teardown, s | sum, s |
|---|---|---|---|---|---|---|---|
| G-861b | 1114.82 | 3806 / 17 / 3789 | 2857 | 434.14 | 653.07 | 0.67 | 1087.88 |
| G-863c | 1142.38 | 3840 / 17 / 3823 | 2883 | 448.22 | 657.22 | 0.79 | 1106.23 |
| G-876a | 1130.74 | 3846 / 17 / 3829 | 2881 | 445.48 | 648.82 | 0.69 | 1094.99 |
| W1 | 1151.70 | 3846 / 17 / 3829 | 2929 | 453.43 | 660.46 | 1.04 | 1114.93 |
| W3 | 1163.77 | 3846 / 17 / 3829 | 2938 | 453.22 | 673.62 | 1.19 | 1128.03 |
| W0 (nightly) | 1132.55 | 3846 / 17 / 3829 | 2878 | 447.70 | 650.59 | 0.70 | 1098.99 |
| W2 (nightly) | 1327.61 | 3846 / 17 / 3829 | 2964 | 506.65 | 777.25 | 1.44 | 1285.34 |

The two nightlies carry durations (a `logs/nightly_durations_<date>.txt` file beside each log), so they enter the comparison.

**The twenty tests, over all ids.** This compares the mean of W1 and W3 against the mean of the three. An id missing from a durations file counts as 0 there; the files hide rows under 0.005 s. All twenty are parametrisations from one test file, present in G-863c and G-876a but absent from G-861b, which selected 3,789 tests (G-863c 3,823, G-876a 3,829). Their differences (+0.23 to +0.41 s each, spread among the three 0.65 to 0.91 s) therefore measure that suite growth and not a slowdown. The twenty rows are in the table file. Totals: mean(W1, W3) 1121.48 s against mean(three) 1096.37 s, a difference of +25.11 s.

**The same comparison over the 1,964 ids that all five gates list** (`timings_common.txt`):

| run | sum over the common ids, s |
|---|---|
| G-861b | 1087.83 |
| G-863c | 1090.40 |
| G-876a | 1079.38 |
| W1 | 1098.71 |
| W3 | 1111.69 |
| W0 | 1082.60 |
| W2 | 1265.95 |

- The mean of the three is 1085.87 s, and their spread (largest less smallest) is 11.02 s. W1 is +12.84 s above that mean, and W3 is +25.82 s.
- The sum of the per-test differences, mean(W1, W3) against mean(three), is +19.33 s. Of the 1,622 ids whose difference is not zero, 1,052 are positive and 570 negative.
- The largest single differences are small: +0.15, +0.14 and +0.13 s, and −0.16 s for the longest test (27.36 s in W3). Each of the twenty is listed with its spread among the three in the table file.
- Against the mean of the three over the common ids, W0 is −3.27 s and W2 is +180.08 s.

## (6) What the snapshots can see

The host snapshot `launch_gate.sh` writes (and `run_gate.sh` re-runs after the gate) chooses its processes with these lines, quoted from `docs/session-reports/tools/launch_gate.sh`. One alternative of the pattern, which is another lane's project name, is replaced by a placeholder; the line in the tracked file is whole.

```text
date -u; uptime; top -b -n1 | head -14; free -m; …
… ps -eo pid=,lstart=,args= | grep -E "ffmpe[g]|nven[c]|<another lane's project name>|uvicor[n]|pytes[t]" | …
```

So the snapshot sees a process in two places: in the first 14 lines of `top` (the summary plus about seven processes, by CPU at that instant), and in the concurrent-jobs list if its command line matches one of five words. J's command line matches none of the five. J appears in W1's and W3's after-gate `top` only because it was the busiest process at that instant.

The 12ar-OPEN hold snapshot was made by a Python helper written in that session (not committed), which matched user processes' command lines against the same five words (`ffmpeg|nvenc|<the same project name>|uvicorn|pytest`) and printed the matches.

**The process table now** (`unseen_now.txt`): processes of this user, outside this session's tree, older than one hour, whose command line those patterns do not match. There are 33, by kind:

| kind | count |
|---|---|
| Python processes (J among them) | 7 |
| thread-named worker processes (`MainThread`) | 6 |
| shells (`bash` 3, `sh` 1) | 4 |
| desktop and session services (`systemd`, `(sd-pam)`, the session helper, `pipewire` 2, `pipewire-pulse`, `wireplumber`, `dbus-daemon`, two `xdg-*` portals) | 10 |
| editor and assistant tooling processes | 3 |
| a networking daemon | 1 |
| `tee` (beside J) | 1 |
| a server process of another lane | 1 |

Three of them run at nice above 0: J, its holder shell and the `tee` beside it. Several are long-lived by kind: the session and desktop services, and another lane's web service (matched by the pattern, so not counted here).

## (7) What this read cannot establish

- **What J was doing during W1, W2 and W3.** The samples in section 2 describe J now: read-heavy at about 1.1 GB/s, no writes, about 0.64 of one core. `/proc` gives only lifetime totals. Its write total (about 0.99 TB) shows it has had write phases, but not when they fell.
- **Whose I/O sysstat measured.** sysstat records the host, not processes. W2's 209,918 wkB/s and 116,135 rkB/s, and W3's 738,240 rkB/s, cannot be split between J, the window's own run and anything else from what is kept.
- **Anything that ended before this read.** A descendant of J, or any other process that ran inside a window and has since ended, cannot be seen. The two nightlies have no hold or host snapshot.
- **Whether the temp-root directory last changed at 08:04:34 on 2026-12-20** belonged to a run that started before W2 or overlapped it in any part. It was last changed before W2 began.
- **Causation.** Whether J's CPU or I/O lengthened any gate. The figures in sections 4 and 5 are co-occurrence only.
- **GPU memory.** It is not reported on this host (`[N/A]`).
- **Earlier gates in the series.** No gate in the series before W1 can be checked for J, because J did not exist before 2026-12-19T21:08:07Z. Whether another long job of this kind ran beside them cannot be read from their snapshots, for the reason section 6 gives.

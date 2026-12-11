# Expected values for the 09:00 UTC nightlies after the 12am closeout's read

This file is written under R749(b) and R851(e): the engine tree's five paths changed once during session 12am, at `c653598` (U34: one constant and one helper added to `engine/cloud/base.py`, the rate-limit clause of the two transports' `run()`, and the new test file `tests/test_u34_cloud_retry_after.py`), so no earlier file governs a nightly on that tree; `12al_close/expected_nightly_20261210.md` governed only while the tree stayed `43c1810`'s, and is not edited. The nightly of 2026-12-10 ran on `1004e81`, whose engine tree is `43c1810`'s, and matched that file (`12al_close/nightly_20261210.txt`, read at 12am-OPEN). No nightly had run on `c653598`'s tree when this closeout read (2026-12-11 04:09 UTC, before that day's 09:00 run). This file governs each nightly after this closeout's read on a tree equal to `c653598`'s, the first being 2026-12-11's, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-12-11.

The tree at this writing: HEAD the 12am closeout commit or its item-0 parent `b2a477a`, whose engine tree equals `c653598`'s; every commit after `c653598` touches `docs/` only (`git diff --stat c653598 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore the U34B gate's on the same code (3,725 passed / 1 xfailed / 17 deselected, collected 3,743, selected 3,726, exit 0; `12am_U34B/gate_u34b/durations_12am_u34b.txt`). Written at 12am-CLOSE step 2, before the 2026-12-11 nightly ran; the next open or brief after it runs checks the log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3743 items / 17 deselected / 3726 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3725 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12am_close/collected_ids_12am_close.txt` (3,726 ids, a copy of `12am_U34B/gate_u34b/collected_ids.txt`, cmp equal). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `c653598`'s is read against that tree's own gate.

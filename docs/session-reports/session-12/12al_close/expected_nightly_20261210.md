# Expected values for the 09:00 UTC nightlies after the 12al closeout's read

This file is written under R749(b) and R845(d): the engine tree's five paths changed once during session 12al, at `43c1810` (U33: `engine/cloud/base.py`, the two transports' `run()`, `engine/core/extraction_telemetry.py`, `scripts/run_cloud_extraction.py` and the new test file), so no earlier file governs a nightly on that tree; `12ak_close/expected_nightly_20261130.md` governed only while the tree stayed `911be78`'s, and is not edited. The nightlies of 2026-11-30 to 2026-12-08 ran on `820b451`, whose engine tree is `911be78`'s, and matched that file (`12ak_close/nightly_20261130.txt` to `nightly_20261208.txt`). The 2026-12-09 nightly ran after the engine commit, on `7b055d7`, whose engine tree is `43c1810`'s, and was read at this closeout against the U33B gate's counts and collected ids (R843(e), R844(f), R845(d); `12al_close/nightly_20261209.txt`). This file governs each nightly after this closeout's read on a tree equal to `43c1810`'s, the first being 2026-12-10's, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-12-10.

The tree at this writing: HEAD the 12al closeout commit or its item-0 parent `0fa9748`, whose engine tree equals `43c1810`'s; every commit after `43c1810` touches `docs/` only (`git diff --stat 43c1810 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore the U33B gate's on the same code (3,667 passed / 1 xfailed / 17 deselected, collected 3,685, selected 3,668, exit 0; `12al_U33B/gate_u33b/durations_12al_u33b.txt`). Written at 12al-CLOSE step 2, before the 2026-12-10 nightly ran; the next open or brief after it runs checks the log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3685 items / 17 deselected / 3668 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3667 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12al_close/collected_ids_12al_close.txt` (3,668 ids, a copy of `12al_U33B/gate_u33b/collected_ids.txt`, cmp equal). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `43c1810`'s is read against that tree's own gate.

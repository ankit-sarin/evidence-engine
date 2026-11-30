# Expected values for the 09:00 UTC nightlies from 2026-11-30

This file is written under R749(b) and R840: the engine tree's five paths changed twice during session 12ak, at `9cf683d` (U31: `engine/cloud/base.py` and its new test file) and at `911be78` (U32: `engine/cloud/anthropic_extractor.py`, its new test file and text in `tests/test_cloud_extraction.py`), so no earlier file governs a nightly on that tree; `12aj_close/expected_nightly_20261123.md` governed only while the tree stayed `30b7f16`'s, and is not edited. The nightlies of 2026-11-23 to 2026-11-28 ran on `478dc25` and 2026-11-29's on `1fb1929`, whose engine trees are `30b7f16`'s, and matched that file (`12aj_close/nightly_20261123.txt` to `nightly_20261129.txt`). No nightly ran on `9cf683d`'s tree: `911be78` landed the same day, before the next 09:00. This file governs each nightly on a tree equal to `911be78`'s, the first being 2026-11-30's, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-11-30.

The tree at this writing: HEAD the 12ak closeout commit or its item-0 parent `7265c08`, whose engine tree equals `911be78`'s; every commit after `911be78` touches `docs/` only (`git diff --stat 911be78 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore the U32B gate's on the same code (3,628 passed / 1 xfailed / 17 deselected, collected 3,646, selected 3,629, exit 0; `12ak_U32B/gate_u32b/durations_12ak_u32b.txt`). Written at 12ak-CLOSE step 2, before the 2026-11-30 nightly ran; the next open or brief after it runs checks the log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3646 items / 17 deselected / 3629 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3628 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12ak_close/collected_ids_12ak_close.txt` (3,629 ids, a copy of `12ak_U32B/gate_u32b/collected_ids.txt`, cmp equal). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `911be78`'s is read against that tree's own gate.

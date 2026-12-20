# Expected values for the 09:00 UTC nightlies on U42's engine tree, from the 12ap closeout's read

This file is written under R749(b) and R876(d): the engine tree's five paths changed once during session 12ap, at `300d3b6` (U42: `engine/core/locator.py` edited, the new test file `tests/test_u42_locator_raw_exact.py`, and the two version pins in `tests/test_locator.py` and `tests/test_audit_events.py` rewritten under their ids), so no earlier file governs a nightly on that tree; `12ao_close/expected_nightly_20261217.md` governed only while the tree stayed `7bfb5c8`'s, and is not edited. The nightly of 2026-12-17 ran on `84339c2`, whose engine tree is `7bfb5c8`'s, and matched that file (`12ao_close/nightly_20261217.txt`, read at 12ap-OPEN). The nightly of 2026-12-18 ran at 09:00 UTC on `8282028`, the 12ap closeout's item 0, whose engine tree is `300d3b6`'s; it is read at this closeout against this file and U42's gate (`12ap_close/nightly_20261218.txt`). This file governs every nightly on a tree equal to `300d3b6`'s, the first being 2026-12-18's, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-12-18.

The tree at this writing: HEAD the 12ap closeout's item 0, `8282028`, whose engine tree equals `300d3b6`'s; every commit after `300d3b6` touches `docs/` only (`git diff --stat 300d3b6 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore the U42 gate's on the same code (3,828 passed / 1 xfailed / 17 deselected, collected 3,846, selected 3,829, exit 0; `12ap_U42/gate_u42/durations_12ap_u42.txt`). Written at 12ap-CLOSE step 2, after the 2026-12-18 nightly ran; the next open or brief after a later nightly runs checks its log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3846 items / 17 deselected / 3829 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3828 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12ap_close/collected_ids_12ap_close.txt` (3,829 ids, a copy of `12ap_U42/gate_u42/collected_ids.txt`, cmp equal). Against the set before it, `12ao_close/collected_ids_12ao_close.txt`, it holds 6 ids more and none fewer (`12ap_close/ids_vs_12ao_close.txt`): the new file's 6. The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `300d3b6`'s is read against that tree's own gate.

# Expected values for the 09:00 UTC nightlies on the wording batch's engine tree, from the 12at closeout's read

This file is written under R749(b) and R876(d): the engine tree's five paths changed once during session 12at, at `ec4c5e4`, the tip of the branch `fast/12at-wb1`, to which main was fast-forwarded at 12at-FL7 (R897(b)): fifteen `.py` files, in comments and docstrings only, no test file among them and no working line changed (`12at_close/diff_engine_since_b546453.txt`; `12at_WB1/check_12at_wb1_out.txt`). No earlier file therefore governs a nightly on that tree; `12ap_close/expected_nightly_20261218.md` and its byte copies in `12aq_close/`, `12ar_close/` and `12as_close/` governed only while the tree stayed `300d3b6`'s, and are not edited. The last nightly on `300d3b6`'s tree is 2026-12-21's, on `af3c881`, which matched that file (`12as_close/nightly_20261221.txt`). No nightly had run on `ec4c5e4`'s tree when this file was written. This file governs every nightly on a tree equal to `ec4c5e4`'s, the first being 2026-12-22's if this closeout's commit, or its item 0, is HEAD at 09:00 UTC, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-12-22.

The tree at this writing: HEAD the 12at closeout's item 0, `cd7ef82`, whose engine tree equals `ec4c5e4`'s; every commit after `ec4c5e4` touches `docs/` only (`git diff --stat ec4c5e4 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore those of FL7's gate, on the same code (3,828 passed / 1 xfailed / 17 deselected, collected 3,846, selected 3,829, exit 0; `12at_FL7/gate_12at_fl7/durations_12at_fl7.txt`). Written at 12at-CLOSE step 2; the next open or brief after a nightly runs checks its log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3846 items / 17 deselected / 3829 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3828 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12at_close/collected_ids_12at_close.txt` (3,829 ids, a copy of `12at_FL7/gate_12at_fl7/collected_ids.txt`, cmp equal). Against the set before it, `12as_close/collected_ids_12as_close.txt`, it holds none more and none fewer (`12at_close/ids_vs_12as_close.txt`). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `ec4c5e4`'s is read against that tree's own gate.

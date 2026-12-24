# Expected values for the 09:00 UTC nightlies on the third fast package's engine tree, from the 12av closeout's read

This file is written under R749(b) and R876(d): the engine tree's five paths changed once during session 12av, at `e5433d2`, the tip of the branch `fast/12av-c1p1`, to which main was fast-forwarded at 12av-FL7 (R908(b)): three files under `engine/` changed, two test files changed and one test file added (`12av_close/diff_engine_since_9c74930.txt`; `12av_C1P1/check_package_12av_c1p1_r1.txt`). No earlier file therefore governs a nightly on that tree; `12au_close/expected_nightly_20261223.md` governed only while the tree stayed `3f00007`'s, and is not edited. The last nightly on `3f00007`'s tree is 2026-12-23's, on `84a8cd9`, which matched that file (`12av_close/nightly_20261223.txt`). No nightly had run on `e5433d2`'s tree when this file was written. This file governs every nightly on a tree equal to `e5433d2`'s, the first being 2026-12-24's if this closeout's commit, or its item 0, is HEAD at 09:00 UTC, with that date in the log and durations file names (R749(b)). Its name carries the date of the first nightly it is to govern, 2026-12-24; the read that wrote it is of 2026-12-23.

The tree at this writing: HEAD the 12av closeout's item 0, `948138f`, whose engine tree equals `e5433d2`'s; every commit after `e5433d2` touches `docs/` only (`git diff --stat e5433d2 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore those of FL7's gate, on the same code (3,834 passed / 1 xfailed / 17 deselected, collected 3,852, selected 3,835, exit 0; `12av_FL7/gate_12av_fl7/durations_12av_fl7.txt`); that gate is confounded for its wall time (R909(b)), and its counts and ids stand. Written at 12av-CLOSE step 2; the next open or brief after a nightly runs checks its log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3852 items / 17 deselected / 3835 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3834 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12av_close/collected_ids_12av_close.txt` (3,835 ids, a copy of `12av_FL7/gate_12av_fl7/collected_ids.txt`, cmp equal). Against the set before it, `12au_close/collected_ids_12au_close.txt`, it holds seven more, the package's new tests, and none fewer (`12av_close/ids_vs_12au_close.txt`). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `e5433d2`'s is read against that tree's own gate.

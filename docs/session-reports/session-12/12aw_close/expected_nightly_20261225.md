# Expected values for the 09:00 UTC nightlies on the engine tree of U1 and U1B, from the 12aw closeout's read

This file is written under R749(b) and R876(d): the engine tree's five paths changed twice during session 12aw, at `da71310`, U1's engine commit (R915(f)), and at `77677a0`, U1B's (R916(d)): one file under `engine/` changed, one test file changed and two test files added (`12aw_close/diff_engine_since_2216d99.txt`; `12aw_U1/12aw_U1.md`, `12aw_U1B/12aw_U1B.md`). No earlier file therefore governs a nightly on that tree; `12av_close/expected_nightly_20261224.md` governed only while the tree stayed `e5433d2`'s, and is not edited. The last nightly on `e5433d2`'s tree is 2026-12-24's, on `2be8bb1`, which matched that file (`12aw_close/nightly_20261224.txt`). No nightly had run on `da71310`'s tree or on `77677a0`'s when this file was written. This file governs every nightly on a tree equal to `77677a0`'s, the first being 2026-12-25's if this closeout's commit, or its item 0, is HEAD at 09:00 UTC, with that date in the log and durations file names (R749(b)). Its name carries the date of the first nightly it is to govern, 2026-12-25; the read that wrote it is of 2026-12-24.

The tree at this writing: HEAD the 12aw closeout's item 0, `ad25d3c`, whose engine tree equals `77677a0`'s; every commit after `77677a0` touches `docs/` only (`git diff --stat 77677a0 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore those of U1B's gate, on the same code (3,855 passed / 1 xfailed / 17 deselected, collected 3,873, selected 3,856, exit 0; `12aw_U1B/gate_12aw_u1b/durations_12aw_u1b.txt`); that gate entered the series with nothing beside it (R917(b)). Written at 12aw-CLOSE step 2; the next open or brief after a nightly runs checks its log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3873 items / 17 deselected / 3856 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3855 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12aw_close/collected_ids_12aw_close.txt` (3,856 ids, a copy of `12aw_U1B/gate_12aw_u1b/collected_ids.txt`, cmp equal). Against the set before it, `12av_close/collected_ids_12av_close.txt`, it holds twenty-one more, twelve of U1's new test file and nine of U1B's, and none fewer (`12aw_close/ids_vs_12av_close.txt`). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `77677a0`'s is read against that tree's own gate.

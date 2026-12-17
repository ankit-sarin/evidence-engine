# Expected values for the 09:00 UTC nightlies after the 12ao closeout's read

This file is written under R749(b) and R863(i): the engine tree's five paths changed once during session 12ao, at `7bfb5c8` (U36: `engine/cloud/base.py` and `scripts/run_cloud_extraction.py` edited, the new test file `tests/test_u36_cloud_prompt_codebook.py`, the one coupled test file `tests/test_u35_cloud_opt_in.py`, whose docstring only changed), so no earlier file governs a nightly on that tree; `12an_close/expected_nightly_20261215.md` governed only while the tree stayed `43c0fa3`'s, and is not edited. The nightlies of 2026-12-15 and 2026-12-16 ran on `12f9437` and `4523023`, whose engine trees are `43c0fa3`'s, and each matched that file (`12an_close/nightly_20261215.txt`, read at 12ao-OPEN; `12an_close/nightly_20261216.txt`, read at 12ao-U36B). No nightly had run on `7bfb5c8`'s tree when this closeout read (2026-12-17 01:40 UTC, before that day's 09:00 run). This file governs each nightly after this closeout's read on a tree equal to `7bfb5c8`'s, the first being 2026-12-17's, with that date in the log and durations file names (R749(b)). Its name carries the date of the read that wrote it, 2026-12-17.

The tree at this writing: HEAD the 12ao closeout commit or its item-0 parent `f9f455e`, whose engine tree equals `7bfb5c8`'s; every commit after `7bfb5c8` touches `docs/` only (`git diff --stat 7bfb5c8 HEAD -- engine tests scripts analysis review_specs` is empty). The values are therefore the U36B gate's on the same code (3,822 passed / 1 xfailed / 17 deselected, collected 3,840, selected 3,823, exit 0; `12ao_U36B/gate_u36b/durations_12ao_u36b.txt`). Written at 12ao-CLOSE step 2, before the 2026-12-17 nightly ran; the next open or brief after it runs checks the log against this table.

| Value | Expected | Where to read it |
| --- | --- | --- |
| Collection line | `collected 3840 items / 17 deselected / 3823 selected` | `logs/nightly_test_<date>.log` |
| Summary line | `3822 passed, 17 deselected, 1 xfailed, 2 warnings` | the same log |
| Exit-code line | `pytest exit code: 0`, the log's last line | the same log |
| Durations file | present, one line per test phase | `logs/nightly_durations_<date>.txt` |
| Ollama journal, 09:00–09:25 UTC | no entries (a read-only request is a reading, R696(b); a model load is not) | `journalctl -u ollama --utc` |
| The real lock file's mtime | unchanged (2026-07-27 23:22:08 UTC) | `stat` only |

The collected set is `12ao_close/collected_ids_12ao_close.txt` (3,823 ids, a copy of `12ao_U36B/gate_u36b/collected_ids.txt`, cmp equal). Against the set before it, `12an_close/collected_ids_12an_close.txt`, it holds 34 ids more and none fewer (`12ao_close/ids_vs_12an_close.txt`): the new file's 34; `tests/test_api_parity.py`'s parameters are unchanged as a set (R863(c)). The two warnings are sklearn's, from `tests/test_kappa.py::test_both_raters_constant_and_identical_is_undefined_not_one` (R641(c)). The HEAD each nightly ran on is found by the reflog method and read with the lock line (R779(c)); a nightly on a tree that is not `7bfb5c8`'s is read against that tree's own gate.

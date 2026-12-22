# Review: branch fast/12au-ta1, four rows

**Basis.** I read the input file whole, the diffs, and the code at the branch tip (`d65db0c`). I ran no pytest, no model, and opened nothing under `data/`. Where I say "checked", I ran read-only scripts on copies of the committed files in my scratchpad. For HK-12C and INT-p12-1 these called the new tests' own helper functions; for INT-m12-5 they repeated the test's logic. No result below comes from a test run.

**Summary**

| Row | Fix addresses the row | Test checks it | Would have failed before |
|---|---|---|---|
| HK-12C | yes | yes | yes |
| INT-m12-5 | yes for `scripts/` names; the text of an entry stays unchecked | partly | yes |
| INT-p12-1 | yes: six copies become two, not one | partly: static, easily evaded | yes |
| INT-ad12-3 | yes for the four launching tests | partly: it checks the path, not that `data/` is untouched | yes |

I found no defect that makes a fix wrong. The three findings that matter most:
1. The four fix commits before the inventory commit each leave the inventory drift test failing.
2. `docs/architecture/README.md` still makes the "every Python file" claim that `modules.md` just dropped.
3. The INT-p12-1 test passes if it finds no copy at all.

---

## HK-12C

**1. Fix: yes.** Both scripts are deleted (`deleted file mode 100644`, twice). Each imported `MODEL` from `engine.agents.extractor`, which defines no such name. No code in the tree refers to either file any more.

- One prose reference remains: `analysis/eval/prime01.py:30` still names `run_local_ab` as an eval runner, in the present tense.
- This is a retirement, not a repair. The input file says the PI ruled that.

**2. Test: checks it, yes. Failed before, yes.** The deciding line is `assert broken == {}, broken`, fed by `{module} defines no {a.name}`.

Checked at the test commit: it reports exactly two files, `run_local_ab.py` line 33 and `smoke_regression01.py` line 27, both "engine.agents.extractor defines no MODEL". At the fix commit it reports none, over 61 files.

Limits:
- It covers `analysis/` only. `test_api_parity.py` uses a non-recursive `glob("*.py")`, so `scripts/pdf_acquisition/` is covered by neither. The same resolver finds nothing broken in `engine/`, `scripts/` or `tests/` today.
- It checks `from x import name` and module existence. It does not see `module.NAME` attribute use on an imported module, missing third-party packages, or errors raised while a module loads. It shows that names resolve, not that a file can be imported.

**3. Anything else changed?** Yes, one necessary change, in `tests/test_review_paths.py`: two entries leave `SPEC_BEARING_ENTRY_POINTS` and the comments are updated. That removes six parametrized cases (two files, three tests). The count "13" in the comment is correct.

The commit does not regenerate `docs/inventory/`; see the last section.

---

## INT-m12-5

**1. Fix: yes for the row's main point, with limits.** Something now checks the document against the tree. The eight missing script entries are added, and two rows naming deleted tests are marked retired. Checked: at the tip no script lacks an entry and no unretired entry names a missing file. The two "recoverable at" commits do hold the files named.

Left wrong or unchecked:
- **`docs/architecture/README.md` still says of `modules.md`: "Complete module inventory — every Python file with purpose, exports, dependencies".** The fix removed that claim from `modules.md` because it is false, and left it in the index that points there.
- `modules.md` still says "38 test files, 934 total tests" and "Generated 2026-03-19 from commit e124b20". There are now 214 non-`__init__` `.py` files under `tests/`. The new introduction calls the document hand-written; the footer says "Generated".
- The `run_pipeline.py` row lists `--spec`, `--name`, `--skip-to`. The script's current flag is `--review`; `--name` is deprecated. The script tables can still go stale in this way with the test green.
- The new introduction does say that the other directories are partial. By my count 38 of 110 `engine/`, 52 of 55 `analysis/` and 181 of 214 `tests/` files have no entry.

**2. Test: checks it, partly. Failed before, yes.** The lines are `assert missing == [], missing` and `assert gone == [], gone`. Checked at the test commit: the first would list eight scripts, the second `tests/test_audit_adjudication.py` and `tests/test_retry_failed.py`. Both tests would fail.

"Partly" because it checks names, not purposes or arguments. Also:
- `RETIRED.search(line)` reads the whole line, so an existing file whose description contains `**retired` counts as retired. No entry is affected today.
- Outside `scripts/`, an entry marked retired whose file still exists is not reported. There are none today.
- Only the first file name in a cell or heading is read. No entry has two today.
- It lists the disk, not git, so any untracked file left under `scripts/` fails it.

**3. Anything else changed?** The test commit adds only the test. The fix commit changes only `modules.md`. Besides the entries, it rewrites the introduction, which the row did not ask for but which was false. The new descriptions of the `pdf_acquisition` scripts, the two `_pass2_*` scripts and `nightly_tests.sh` agree with those files' docstrings and headers. I did not read those scripts' full bodies.

---

## INT-p12-1

**1. Fix: yes.** `@pytest.fixture(scope="module")` with `tmp_path_factory.mktemp("live_copy")`, in both files. Three tests use the fixture in each file, so six copies become two per run. At the row's figures that is about 806 MB down to about 269 MB (my arithmetic, not a measurement). It also confirms the row's INFERRED part: `test_codebook_provenance.py` did the same.

- Two copies remain. One session-scoped copy for both files would be smaller but would couple them.
- **Cost: the tests now share one database that they modify.** `run_migration` opens it for writing, so each test sees what earlier ones did. The docstrings say so. By reading, each assertion still holds in any order, because both migrations are idempotent, and the test docstrings say live already has both. On a database that still needed migration 013, `test_013_lifts_not_null_preserving_every_row` would test the rebuild only if it ran first, and nothing enforces that. A separate test builds such a database and covers the rebuild there.

**2. Test: checks it, partly. Failed before, yes.** The line is `assert per_test == []`. Checked: before the fix the helper returns `('db_copy', 'function')` for both files, so both cases fail; after it, `('db_copy', 'module')`.

Weaknesses:
- **It passes when it finds nothing.** There is no assertion that a copy was found, only `len(copies) <= 1`. Rename `LIVE_DB` or move the copy into a helper module and it passes without checking anything.
- It misses simple variants. I gave the helper four per-test copies and it reported none: the path held in another variable, `connection.backup(...)`, keyword arguments (`src=LIVE_DB`), and a copy inside a test class. `"backup"` is in `COPIERS`, but the usual `source.backup(target)` call does not carry `LIVE_DB` in its arguments, so that entry does little.
- It covers two named files. A third file copying live would not be seen. `tests/analysis/paper1/test_judge_pass2.py` also copies the live database whole, per test; its test is marked `ollama` and `integration`, so the standard gate does not run it, and the row does not name it.
- The test name says "at most once per run"; what is checked is once per file.

**3. Anything else changed?** No. The test commit adds one file. The fix commit changes the two fixtures and their docstrings only.

---

## INT-ad12-3

**1. Fix: yes for the tests at fault.** `patch("engine.utils.background.DATA_ROOT", tmp_path / "data")` is added to all four tests that reach the launch. The patch target is right: `background.py` imports `DATA_ROOT` into its own namespace and uses it in `log_dir = DATA_ROOT / review_name / "logs"`. The row names one test; the fix covers the four that call `log_dir.mkdir`. The other tests in the file return before that line.

- The directories already made under the real `data/` are not removed by these commits. I did not look at `data/`.
- The row's first clause is general ("The suite writes into the real `data/` tree"). In the other tests, the uses of `maybe_background` I found are replaced by stubs. I did not establish that no other test writes a non-database file under `data/`.

**2. Test: checks it, partly. Failed before, yes.** The line is `assert _log_path(...).is_relative_to(tmp_path)`, once in each of the four tests. Before the fix `DATA_ROOT` was `REPO_ROOT / "data"`, so the path lay outside `tmp_path` and all four would fail.

"Partly" because the assertion reads the path in the `tee` command, not where the directory was made. The two agree only because `log_path` is built from `log_dir`. Nothing asserts that the real `data/` is unchanged, and no fence stops a new test from doing the same.

**3. Anything else changed?** No. Both commits touch only `tests/test_background.py`; the test commit also adds an `import shlex` and the `_log_path` helper. `engine/utils/background.py` is unchanged.

---

## The inventory commit (`d65db0c`)

It changes only `docs/inventory/entry_points.json` and `.md`. Checked:
- The JSON loses exactly the two retired files; no other file's record changes.
- The summary counts fall to match: 202 to 200 files scanned, 81 to 79 entry points, 16 to 14 with a spec flag, 56 to 54 with a review flag, 20 to 18 calling the resolver, 54 to 52 path sites.
- All 200 remaining records equal a fresh analysis of the tree.
- The commit stamp moves to `ce9520f`, its parent.

**Problem: it comes too late.** `tests/test_inventory.py::test_committed_inventory_is_in_sync_with_the_tree` compares the committed inventory with the tree, and `drift()` reports a file "in the committed inventory but gone from disk". From `b457636` to `ce9520f` the two scripts are gone and the inventory still lists them, so that test fails at every one of those commits, the four fix commits included. `CLAUDE.md` says "A commit is a green tree" (R40). The regeneration belonged in `b457636`. The tip is consistent.

Over the whole branch, `git diff --stat` from the parent of the first commit shows 12 files, all accounted for above. Nothing under `engine/` or `scripts/` changed.

---

## What I could not establish by reading

- That the tests pass at the tip, or that the full suite does.
- The disk space actually saved for INT-p12-1.
- That the live database already has migrations 012 and 013; I relied on the test docstrings.
- Whether other tests write into `data/`, and what is there now.
- Whether the retirement of the two scripts is entered in the retention ledger. These commits do not do it; the plan (R901(c)) puts it at a later step.

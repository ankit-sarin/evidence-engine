# 12aw-U1B: a name that begins with a number is a paper's only where it is that paper's own canonical name (R916(d))

U1B is a slow-lane unit under SL3. It narrows the name match U1 built (`12aw_U1/12aw_U1.md`, finding 1), corrects one count (its finding 3) and replaces four documentation lines (R916(e)). No row is marked here (R916(f)). `verify_downloads` was not run on the live review.

**Commits.**
- **Item 0:** `bfb6bf59fad6ddcd6bd38e27eac531925857292f` (Block 314; ledger `dbb6ce0`).
- **Engine commit:** `77677a051638188ae3d5f94d684cd3233782d818`, parent `bfb6bf5`, pushed after the gate (ledger `8616a63`).
- **This evidence commit:** in its own commit (R731(c)).

A name of the form `12xx_<name>/` is a directory of `docs/session-reports/session-12/`. Line numbers are those of `engine/acquisition/verify_downloads.py` at the engine commit.

## The contract, line by line

| line | what holds | where | tested by |
|---|---|---|---|
| N1 | the id form is read only where the whole name is the canonical name of the paper its leading number names | `_match_file_to_paper` :138, `if paper and Path(filename).name == canonical_filename(` | M1 to M5; U1's K2 |
| N2 | a file under a canonical name its paper no longer has is unmatched; file and rows stay | the same line | M6 |
| N3 | a paper has a PDF where the run records one, or it was at success | `verify_downloads` :359, `all_covered = set(recorded) \| already_success_pids` | M7 (a run and a dry run) |
| N4 | `conflicts` counts papers, `conflict_files` has one entry a file | :354, `n_conflicts = len({pid for _, pid, _ in conflicts})` | M8; U1's K7 |
| N5 | U1's C1 and C3 to C8 | not in the diff | U1's twelve ids and the 42 of `tests/test_verify_downloads.py` |

## 2a, the read before the edit (B2 held)

Read whole at the parent: the module, U1's test file and `12aw_U1/12aw_U1.md`. R3's reading holds, each line found as quoted:
- **N1, N2:** `id_match = re.match(r"^([0-9]+)_", stem)`, then `if pid in paper_index:`. The index already carries each paper's authors and year (`paper_index[p["id"]] = dict(p)`), so the canonical name can be built in the matcher.
- **N3:** `verified_pids = {pid for _, pid in valid}` and `all_covered = verified_pids | already_success_pids`. `recorded` is filled in a dry run too.
- **N4:** as built.

No line contradicts another, or U1's C1 and C3 to C8.

## 2b, the failing tests on the parent (B3 held)

`tests/test_u1b_verify_downloads_exact_name.py` has nine ids. `b0_parent_acceptance.txt`: 6 failed, 3 passed, each as predicted. It holds no path beginning with the home prefix: it was run with short tracebacks and without pytest's header or captured output, and the tests compare file names, not paths.

| case | predicted | parent | why it is red |
|---|---|---|---|
| M1 | red | red | `(464, 'id_prefixed')` |
| M2 | red | red | `(2020, 'id_prefixed')` |
| M3 | green | green | |
| M4 | red | red | the publisher's file is renamed to `1_Lukas_2020.pdf` |
| M5 | green | green | |
| M6 | red | red | the file is renamed to the new year's name |
| M7, a run and a dry run | red | red | still missing 0 and with a PDF 2, not 1 and 1 |
| M8 | green | green | |

## 2c, the census of pins

`census_u1b.txt`, taken before the edit. One pin, as E3 expected: `test_k2_a_name_that_begins_with_an_id_is_matched_to_that_paper`, whose index held an id alone. Its id and purpose are kept; the index now holds the paper's authors and year. Two comments and one docstring line of the changed file stated the old rule and are corrected.

## 2d, the fix

| file | added | removed |
|---|---|---|
| `engine/acquisition/verify_downloads.py` | 10 | 5 |
| `tests/test_u1b_verify_downloads_exact_name.py` | 143 | 0 |
| `tests/test_u1_verify_downloads_name_and_path.py` | 3 | 2 |
| `docs/architecture/modules.md` | 2 | 2 |
| `docs/architecture/pipeline.md` | 1 | 1 |
| `CLAUDE.md` | 1 | 1 |
| `docs/inventory/entry_points.json` | 5 | 5 |
| `docs/inventory/entry_points.md` | 2 | 2 |

- **Defs changed:** `_match_file_to_paper`, `verify_downloads`. **Defs added:** none.
- **`docs/inventory/`** was regenerated as `da71310` did it; `--check` prints "inventory in sync".
- **Before the commit, in one chain with it:** 9, 12 and 42 passed, and the two tests of `tests/test_architecture_modules_doc.py`.
- **E4:** `reach_12aw_u1b.txt` and `reach_12aw_u1b.tsv` read "no" for every def of the file under all three seeds.

## 2e, the four documentation lines

`doc_lines.txt` holds each old and new line; `doc_clauses.txt` sets each clause beside its code line. Each file differs from its parent in its replaced lines only, shown by a program: `modules.md` lines 184 and 185, `pipeline.md` line 107, `CLAUDE.md` line 143.

## 2f, the pin

`pin_statement_u1b.txt`: no element of R539's list changes, and the pin tuples are byte-identical to `12av_close/pin_tuples_close.json` (R608).

## 3, the gate

**The hold.** Not needed. `hold_snapshot.txt` names one process of another lane, a uvicorn service, which is neither a full suite nor an encode.

**The gate.** It ran as the transient user unit `gate-12aw_u1b`, launched by `launch_gate.sh` at 20:19:12 UTC on 2026-12-24 (`gate_launcher_stdout.txt`; Linger=yes), and ended at 20:38:32. Its nineteen files are in `gate_12aw_u1b/`, none held out.
- `collected 3873 items / 17 deselected / 3856 selected`.
- `3855 passed, 17 deselected, 1 xfailed, 2 warnings`; exit 0.
- **Counts:** 3864 + 9 = 3873 collected, 3847 + 9 = 3856 selected, 3846 + 9 = 3855 passed.
- **Ids against `12aw_U1/gate_12aw_u1/collected_ids.txt`:** only-gate 9, the nine of the new test file; only-ref 0.
- **Durations against that gate's:** no phase slower by more than 10 s; 2,953 phases against 3,007.
- **Wall time:** 1,159.15 s, inside 1029–1257 s.
- **The Ollama journal** has no entry between launch and exit: no load, no generate, no request.
- **The unit's start line** is in the user journal.
- **Beside it (`beside_12aw_u1b.txt`):** 228 reads of `/proc`, 5 s apart, saw no pytest run and no encode of another lane. Other lanes' 37 short units ran 9.8 s together. J was not present. No model was resident before the launch or after the exit. How the gate enters the series is the next ruling's.

## Findings

1. **N2 reaches the two-file rule of U1's C5.** Where a paper's recorded file bears an older canonical name and a second valid file is there under the bare number, the older file is now unmatched. The paper then has one file, which is renamed to the new canonical name and recorded in the older file's place, with no conflict reported; the older file is listed as unmatched. The contract orders this. No test covers it; a run on a throwaway database in scratch showed it.
2. **A file named by the rule but typed by a person must match exactly.** A name with another spelling of the author, or a padded number such as `047_Lukas_2020.pdf`, is unmatched. The bare number is the safe name, as the manual list instructs.
3. **Two phrases of the new documentation lines are true in one reading.**
   - "A file already under its stored `EE-` name is kept" holds for the whole name, `EE-002_Chen_2021.pdf`. A file named `EE-002.pdf` is still renamed (`test_ee_prefixed_match`).
   - "Two valid files" is two or more.

## Departures

1. **M7 also has a dry run and a second paper whose file is recorded,** so that both sides of N3 are seen.
2. **`tests/test_architecture_modules_doc.py`** was run in the engine commit's chain, beside the three files the brief names.
3. **`doc_lines.txt` and `doc_clauses.txt`** are added to the evidence files the form names.

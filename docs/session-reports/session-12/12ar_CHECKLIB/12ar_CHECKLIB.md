# 12ar-CHECKLIB — eight tested check operations added to checklib.py (R878(b) step 2, R884(c)), each with controls that fail as planted; not adopted

`docs/session-reports/tools/checklib.py` gains eight operations, O1 to O8, beside the diff reader of 12aq-SL1FIX. `checklib_controls.py` gains their controls. There are 93 rows: 24 of kind (g), 59 of kind (b) and 10 of kind (w). The controls also prove T1, T5 and T6.

The controls were written and run before any line of an operation existed (step 2). Every one of the 93 rows read "not built", the seven diff-reader cases and their refusals held as before, and the exit was 1. They were then run on the built library (step 4). Every row read as planted, and the exit was 0. Item 0 is `a8da8dd` (R887 as Block 285; the brief file).

The build stopped once, at step 4. One control's own case was wrongly built and crashed the run. The ruling R888 approved a correction of that one row and the resumption of the build; the correction is described under "The stop at step 4 and R888".

**Adoption.** R883(b), clause 4, says: "A change to either file suspends adoption until every control has failed as planted on the new bytes and a ruling names the new hashes." This commit changes `checklib.py`. From this commit on, `sl1_check.py` is not run as an open's or a closeout's check until that is done. This brief did not run `sl1_check_controls.py`, and it names no new pin. That is the next brief's work, and a ruling's. No standing rule is stated here, and no brief is required to use the library yet.

| File | sha256 at `a8da8dd` | sha256 now | bytes | lines |
| --- | --- | --- | --- | --- |
| `checklib.py` | `2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1` | `db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319` | 32,741 | 528 |
| `checklib_controls.py` | `acaf75f5fc316cabf6dbb1e9f16de9a1538a8784f79377c2c71959e07cfe8ac4` | `5af952662062fe462a04cee6e83bb7db6aaad8680a4518ddf9a5636284f78b6d` | 42,592 | 555 |

Every other file in `tools/` is unchanged, `sl1_check.py` and `sl1_check_controls.py` among them. The plan and the three rules files are unchanged too.

## The layout of checklib.py (T7)

- **Line 1:** the shebang, as at `a8da8dd`.
- **Then:** a rewritten module docstring. It describes all nine operations. It says of read_diff, O4, O5, O6 and O7 that they run no command, open no file and write nothing. It says of O1 to O3 that they run reading git commands only, and of O8 that it runs no command and opens one file only, the held list it is given.
- **Then:** every byte below the old docstring at `a8da8dd` (4,885 B, from `import re` to the end of `read_diff`), as one run, unchanged.
- **Then:** the new section. It holds `CheckRefused`, `Result`, the git helpers for O1 to O3, and the eight operations.

Every answer is a `Result`, with these fields:
- `holds`;
- `expected`, `found` and `difference`, each a tuple of lines;
- `notes`;
- `value`, the thing returned.

`.lines()` prints a result as lines fit for an evidence file (T4). What an operation cannot read exactly, it refuses by raising `CheckRefused` with its reason. It never returns a partial reading, and a git command that exits other than 0 is a refusal (T3).

## The eight operations: what each takes, returns and refuses

- **O1 `staged_set(repo, declared)`.**
  - **Takes:** the top of a repository and a list of (status, path) pairs.
  - **Holds when:** the staged pairs, read by `git diff-index --cached --no-renames --name-status -z HEAD` (renames not detected), equal the declared list. The difference is reported in both directions.
  - **Self-proof, at every call:** the declared list with one invented path more (a name holding a NUL, which no path can) must read "does not hold", else it refuses.
  - **Refuses:**
    - a directory that is not the top of a repository (`rev-parse --show-toplevel`, with `GIT_CEILING_DIRECTORIES` at its parent);
    - a staged status other than A, M, D or T;
    - a pair declared twice;
    - a path git prints that is not UTF-8.
- **O2 `nothing_else(repo, declared, *, ignored)`.**
  - **Does not hold when:**
    - anything is staged beyond the declared set;
    - any path at all differs between the index and the working tree, modified or deleted, declared or not;
    - anything is untracked beyond the declared set (every file is listed, never only its directory);
    - and, when ignored files are examined, any ignored file is beyond the declared set.
  - **Reading (R888(d)):** a declared path that is untracked is allowed. Missing staging is O1's to find.
  - **ignored:** a required argument, "examined" or "not examined". The result says which, and under "not examined" it says that files git ignores were not looked at.
  - **Git:** `diff-index --cached --no-renames --name-status -z HEAD`, `diff-files -z` (stat-only entries settled by `hash-object` without `-w`), `ls-files --others --exclude-standard -z`, and when examined `ls-files --others --ignored --exclude-standard -z`.
  - **Refuses:** a directory that is not a repository, an ignored value other than the two, and an unmerged path.
- **O3 `blobs_unchanged(repo, *, files, dirs, ignored, rev="HEAD")`.**
  - **Holds when:** each declared file, and every file under each declared directory, has in the index (`ls-files -s -z`) and in the working tree (`hash-object`, and the executable bit) the blob id and the mode rev has (`ls-tree -r -z --full-tree rev`).
  - **Does not hold on:**
    - a declared file rev lacks;
    - a file under a declared directory that rev lacks, whether in the index, untracked, or ignored when examined;
    - a deleted file.
  - git status is not used.
  - **Reading (R888(d)):** the ignored-files choice is a required argument.
  - **Refuses:** a symbolic link, an unmerged path, and a declared directory that holds no file at rev. It also refuses a directory that is not a repository, or nothing declared.
- **O4 `appended(old, new)` and `inserted(old, new, n)`.** Both take bytes, or both take str, and refuse a mix.
  - **appended:** holds when the old text is the start of the new; the value is the appended text. Otherwise it gives the first differing byte and its line.
    - An old text that does not end in a newline and is continued on its last line does not hold, with that reason.
    - **Reading (R888(d)):** an old text that the new text ends with a newline before its own lines holds.
  - **inserted:** holds when the new text is the old with one run of exactly n whole lines put in, and nothing else changed.
    - The value is every place the run can be, as (the lines put in, the line before or None, the line after or None, the index). Where equal neighbours allow more than one place, all are given, and the answer holds.
    - It refuses n below 1.
- **O5 `kind_count(old, new, kind, change)`.**
  - **Takes:** two str texts, split on "\n" only, and a declared change.
  - **The kind** is one of:
    - `("start", s)`, a whole-line start;
    - `("line", s)`, a whole line;
    - `("row", first-cell start, cells)`, a table row by the start of its first cell and its number of cells, where a pipe written `\|` inside a cell is not a cell's end (R656(b)).
  - **Holds when:** the new count less the old equals the declared change. The value is (old count, new count).
  - **Refuses:** a kind of no known form, or a change that is not an int.
- **O6 `find_row(text, first_cell, cells=None)`.**
  - **Finds:** the one table row whose whole first cell equals `first_cell` and, where declared, whose number of cells is `cells`. A start of a cell never matches: INT-i12-4 does not find INT-i12-41.
  - **Returns:** the row's text. A line number is never how the row is known.
  - **Refuses:** a count of rows other than one, giving the number found.
- **O7 `labelled_value(text, label, sep)`.**
  - **Finds:** the one line that starts with the whole label followed by the separator.
  - **Returns:** the rest of that line, less the separator and the line's end.
  - **Refuses:** none or more than one such line, giving the number found (R879), or an empty value.
- **O8 `scan(needles, rule, *, texts, paths)`, `held_paths(list_path)` and `scan_held(list_path, rule, *, texts, paths)`.**
  - **scan:** each needle is sought in each text (a dict of name to str) and each path given, under a required boundary rule:
    - "none";
    - "alnum": no letter or digit beside, so an underscore, a hyphen, a dot, a slash and the text's two ends are boundaries (R882);
    - "components": whole path components, so evidence-engine does not match evidence-engine-x (R5), and in a path list the needle's components must be a run of the path's.
  - **Reading (R888(d)):** under "components", a dot, an underscore, a hyphen and a tilde are a component's own characters.
  - **Holds when:** nothing is found. Every hit is the value, with its text and its line and column, or its path.
  - **Self-proof, at every call:** each needle is planted between two NULs and must be found. Under "alnum" and "components" it must also not be found inside "a…a". Else it refuses.
  - **Refuses:** an empty needle, a needle holding a NUL, a rule of no known form, and nothing to scan.
  - **held_paths:** reads a list in the record's row form ("ruling | path | sha256 | bytes | lines"; lines starting "#" skipped) and returns its paths. It opens the list and nothing else, and refuses a row of another form or a list with no row.
  - **scan_held:** uses those paths as needles.

## The controls

Run as `checklib_controls.py --work <empty directory under ~/scratch>`. O1 to O3 run git only in repositories the controls make under --work. The tables:
- **`controls_before_12ar_checklib.txt`:** the corrected controls file run on the library at `a8da8dd`, as copies beside each other in scratch. Every O-row reads "not built" and the exit is 1. It is byte-identical to step 2's table of record (`f4659197228bf656ff9c9ba0bcc2766bc179e2ff3b14f77f0906aad43fc0576a`, 133 lines).
- **`controls_12ar_checklib.txt`:** the built library. Every row reads AS PLANTED and the exit is 0 (`baa3e89e0fdc6617d19aac7bdf2e7fcf007bd8cb4980310bfdcc1baf01ab265a`, 167 lines).

### Rows by operation and kind

| op | g | b | w | b and w rows, with the fault each plants (by ruling) |
| --- | --- | --- | --- | --- |
| O1 | 1 | 9 | 1 | b: one path more; one fewer; wrong status, M for A (R5, --name-only); a deleted file declared M; a deleted file left out; a path with a space; a non-ASCII path; not a repository (R5, an unread exit); the self-proof with the comparison sabotaged (R5, a self-test that can be skipped). w: --name-only on the wrong-status input (R5). |
| O2 | 3 | 8 | 2 | b: untracked in a new directory; modified not staged; declared, staged, then changed again; deleted not staged; staged beyond the set; an ignored file when examined (R5, ls-files --others --exclude-standard); a wrong ignored value; not a repository (R5, an unread exit). w: the listing without ignored files (R5); git status --porcelain with its exit not read, printing nothing (R5). |
| O3 | 3 | 10 | 0 | b: working tree only; index only; added under a directory, untracked and staged; deleted; mode changed; a declared file changed; a declared file HEAD lacks; an ignored file when examined; not a repository. The no-write proof (R822) is on every call. |
| O4 | 6 | 8 | 1 | b: a byte changed in the old part (append and insert); an old last line continued; str with bytes; two runs; a run put in and a line removed; the wrong number of lines; n below 1. w: the appended text measured from the old text's length when a line above changed (R769). |
| O5 | 3 | 5 | 2 | b: an escaped pipe making a five-cell row (R656(b)); a "*Dated " line not of the longer declared start (R838); a change of two where one was declared; a whole line with a trailing space; a kind of no known form. w: cells by a plain split on the pipe (R656(b)); a typed total on a text one line longer (R742(b)). |
| O6 | 3 | 3 | 1 | b: an id that is the start of another, the shorter absent (R716(b)); one id on two rows, the count not declared (R716(b)); the id absent. w: the row sought at HEAD's line number after an insertion above (R838). |
| O7 | 2 | 5 | 1 | b: a different label present; a longer label present; the label on two lines (R879); the label mid-line; an empty value. w: a pattern search taking the first match on the two-line input (R879). |
| O8 | 3 | 11 | 2 | b: a needle beside an underscore (R882); a needle at a text's first and last characters; evidence-engine as a whole component (R5); a needle in double quotation marks, and in single and curly ones (R777); rule none inside a word; an empty needle; an unknown rule; the self-proof with the finder sabotaged (R5); the held list of the controls' own, with one listed path named in a text; a malformed held list. w: a word-boundary pattern on the underscore input (R882); an own-lane test by startswith with no boundary (R5). |

Totals: g 24, b 59, w 10, from the table's own line "rows by kind". Each (w) row shows its way passing on the bad input beside the operation's own answer. Cases marked "(added by CC)" in the table are CC's own, beyond the brief's least set; R888(d) lets them stand.

### The terms, and where each is shown

- **T1, standard library only, and nothing on import:**
  - shown by the table's T1 rows. The imports are `dataclasses`, `os`, `re` and `subprocess`, all of the standard library.
  - Importing the module under an audit hook ran no command and opened nothing beyond the interpreter's own files and `checklib.py`.
- **T2, every per-use value from the arguments:**
  - shown by the cases, which call the same operation with different arguments; the answers follow the arguments.
  - The (w) row "a typed total" shows what the term forbids.
- **T3, exact or refused:**
  - shown by the (b) rows that read "refused", including git's exit 128 on a directory that is not a repository, for O1, O2 and O3;
  - and by the self-proof rows of O1 and O8, which refuse when sabotaged.
- **T4, answers fit for an evidence file:** every row of the table prints from `Result.lines()`.
- **T5, no writes (R822):** the table's 31 T5 lines for O1 to O3 compare the bytes of `.git/index` and a listing of each case repository (paths, sizes, modes and mtimes), before and after each call. All are equal.
- **T6, no file opened that was not given:**
  - the table's T6 row finds one call that opens a file in `checklib.py`: the held list's read in `held_paths`.
  - O8's two recorder rows show that the only file opened or listed was the list itself. That holds for the controls' own list, whose listed paths do not exist, and for the list of record (23 rows). No listed path was opened, listed or stat'ed.
- **T7, the old code as one run:** shown by the step-6 check, which finds HEAD's bytes below the old docstring in the new file once, as one run.

## The trial (step 5)

In a clone under scratch, the tree was set to `a649ded`, and `a8da8dd`'s three paths were staged again with `git checkout a8da8dd -- <paths>`. Item 0's check (1d) was run there unchanged. Its output is byte-identical to its run of record: (i) to (iv) True, both controls False, ITEM0-CHECK PASS. 1d was then written a second time from the operations alone:

| 1d's assertion | 1d's answer | the operations' answer |
| --- | --- | --- |
| (i) the staged set is M plan, A r887.txt, A brief | True | O1: holds |
| (i) porcelain shows those three and nothing else; ignored not examined | True | O2: holds, "ignored files not examined" |
| (ii) HEAD's plan is the start of the staged plan | True | O4 appended: holds |
| (ii) one new line begins "**Block " | True (blocks 1) | O5 start "**Block ", change 1: holds; O5 start "**Block 285.**", change 1: holds |
| (ii) no new "*Dated " line | True (dated 0) | O5 start "*Dated ", change 0: holds |
| (ii) no new six-cell "\| INT-" row | True (int6 0) | O5 row "INT-", 6 cells, change 0: holds |
| (ii) the last line is "…ends at R887." | True | no operation (O5 line, change 1: holds; it counts the line, not its place) |
| (ii) the Block line names ruling R887 | True | no operation |
| (ii) --check-plan prints byte-identical True, exit 0 | True | no operation (a tool run with its printed line read) |
| (ii) the numstat read into the evidence | read | no operation |
| (iii) r887.txt's and the brief's sha256 | True | no operation (hashes against values) |
| (iv) the rules files, every tool, and every file 12ar_open/ and 12ar_GATEREAD/ hold at HEAD, with HEAD's blob ids (42 paths) | True | O3 by file, the two directories given as HEAD's file list: holds, 42 files |
| (v) control: HEAD's plan with one byte changed | False | O4 appended: does not hold |
| (v) control: a fourth path | False | O1: does not hold |

**Findings of the trial:**
1. Given 12ar_open/ and 12ar_GATEREAD/ as directories, O3 does not hold. It finds "in the index, not at HEAD: …/12ar_open/r887.txt", a file added under a declared directory. 1d's (iv) compares only the files the directories held at HEAD, so the two differ in form, not in result. O3 by file gives 1d's answer.
2. An extra assertion of CC's own, "the whole line '…ends at R886.', change −1", does not hold: old 1, new 1. The append leaves the earlier "ends at" line in place, inside the old text, so its count does not change. The expectation was CC's and was wrong; the operation read the text correctly.

## What the eight do not cover

- a tool run with its printed line read (`--check-plan`, `extract_rules.py`);
- the rules file's line pairs classed;
- hashes against values;
- values files (the census's four other operations).

Within their own scope:
- **O3:** refuses symbolic links. It compares the executable bit only, as git does with core.fileMode true.
- **O1 and O2:** compare against HEAD and refuse in a repository with no commit.
- **O5:** reads a table row only where the line starts with "|".
- **O8:** finds literal needles only, with no patterns. Its held-list form is the record's five-cell row.

No operation decides what a check should assert. A full or declared item-0 checker is out of scope.

## The stop at step 4 and R888

The first run of the controls on the built library crashed at the row for the list of record. That row passed `held_paths` through the row helper, which reads a result's `.holds`, but `held_paths` returns a tuple of paths by its contract. The fault was in that control's own case, not in the library.

The build stopped. Both built files were kept in scratch, and `checklib.py` and `checklib_controls.py` were restored to HEAD's bytes.

R888 approved the correction as proposed. It changes the one line that read the list of record into two lines that call `held_paths` directly and catch `CheckRefused`. The built files were put back by copy and hashed there and in place, and the corrected file was run on HEAD's library first. Its table equals step 2's table of record byte for byte (that is the table committed here as `controls_before_12ar_checklib.txt`). R888(c) allowed one trial run, which reached its last line, "checklib controls: HOLD", with exit 0.

R888(d) asked that each operation's docstring state its reading. The docstrings of O2, O3, O4(a) and O8 were extended to state them, which changed only docstring lines of `checklib.py`. Step 4 was then run on those final bytes, on a new empty --work, as the run of record committed here. The run on the bytes before those docstring lines gave the same table but for its first line (the library's sha256), the work path, and T6's line number (510, now 513).

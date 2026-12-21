# 12ar-CTRL — the fifty controls of sl1_check.py run on the new bytes of checklib.py (R883(b), clause 4, its first half); no tool edited, no pin named

The 12ar-CHECKLIB build (`b0b73f9`) changed `checklib.py`, one of the two files `sl1_check.py` is pinned to. Under R883(b), clause 4, that suspends the script's adoption: "A change to either file suspends adoption until every control has failed as planted on the new bytes and a ruling names the new hashes." This read-out records the first half. All fifty controls of `sl1_check_controls.py` were run once, as 12aq-CTRL ran them, on `sl1_check.py` as it stands and the new `checklib.py`. No tool was edited. Item 0 is `26830d9` (SL2's dated line for the 12ar-CHECKLIB final report; R888 as Block 286; the brief file).

| File | sha256 as run |
| --- | --- |
| `sl1_check.py` | `6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162` (unchanged since 12aq-SL1FIX) |
| `checklib.py` | `db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319` (new at `b0b73f9`; it was `2e414c878e57a210f55040cc6ae672137ba9991cca1cf71ff5e3664238fb9ab1`) |
| `sl1_check_controls.py` | `035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c` (unchanged since 12aq-CTRL) |

**Adoption.** The first half of clause 4 is met: every control failed as planted on the new bytes. Of the forty-four, 42 are PASS and 2 are RECORD (record-only readings with nothing to plant). Of the six, all 6 are PASS. None is UNPROVEN, and both "never" scans found 0 hits. The second half, a ruling that names the new hashes, is not made here. No pin is named, and nothing is adopted. Until that ruling, `sl1_check.py` is not run as an open's or a closeout's check.

## The runs (step 2)

Each run was made once:
- from the repository root, with the tree clean and both repositories fetched;
- with the repository's own `sl1_check_controls.py` (nothing is re-based here, so it is not a working copy) and `--script` the repository's `sl1_check.py`;
- with a new empty `--work` under `~/scratch/12ar-ctrl/`;
- with both provider key names removed from the environment (`~/scratch/12ar-ctrl/run_part.sh`; the run record counts them, 0).

B4's two hashes were printed straight before each run and after each one, the last included.

**2a_r1, the forty-four.** The values file was written from the 12ar-OPEN values file (`sl1_values_12ar_open.json`):
- `expected_head` is this brief's item-0 commit;
- `expected_parent` is `b0b73f9`;
- the rest is as the open had it: `12aq_close/r885.txt` with its hash, block 283 with `block283.json`'s metadata, the band 1022 to 1248, and no exception.

The band is 12aq_close's line "rounded inward", which `sl1_check.py` compares the values file's band with (R887(c)). `--close-dir` is `12aq_close`, because the primer now holds 12aq's lane lines (the brief's R5).

```
{
 "_about": "12ar-CTRL 2a: the open's values file (sl1_values_12ar_open.json) with expected_head this brief's item-0 commit and expected_parent b0b73f9; the rest as the open had it",
 "expected_head": "26830d97f0bb024a0d74b5d32e53cbd4364596cc",
 "expected_parent": "b0b73f9fceff3a79947bd98e921a0887558c8f1f",
 "ruling": {
  "path": "docs/session-reports/session-12/12aq_close/r885.txt",
  "sha256": "2a9a71c48f55f9fef23deffe47d1cd9720cdf84fe116b8e216f9d7155a4ef673"
 },
 "block": {
  "number": 283,
  "metadata": {
   "tag": "R885",
   "transcribed": "2026-12-20",
   "item": "item 0 of the 12ar-OPEN brief",
   "beside": "the id and gloss, the regenerated rules file, the lane-line copy and the brief file it orders",
   "made_by": "PI",
   "made_date": "2026-12-20",
   "session": "12aq",
   "report": "the PI's words \"Adopt it as the closeout's check. Write wrap\" and the 12aq-CLOSE final report (item 0 `f6ab0d4f5a2115224a0d017f0e4959c73ffd830b`; closeout `54f0b002cc7671d7fadfe5187093d080aa837568`)",
   "report_short": "the PI's words \"Adopt it as the closeout's check. Write wrap\" and the 12aq-CLOSE final report (item 0 f6ab0d4; closeout 54f0b00)",
   "sentence": {
    "form": "model",
    "followed": "12ar-OPEN brief"
   },
   "prev_ends": "R884"
  }
 },
 "band": {
  "low": 1022,
  "high": 1248,
  "source": "R885(b)"
 },
 "exceptions": []
}
```

```
# run 2a_r1 start 2026-12-21T04:34:38Z; HEAD 26830d97f0bb024a0d74b5d32e53cbd4364596cc; status lines 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319  docs/session-reports/tools/checklib.py
035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c  docs/session-reports/tools/sl1_check_controls.py
keys in environment: 0
command: python3 -I -B docs/session-reports/tools/sl1_check_controls.py --script docs/session-reports/tools/sl1_check.py --values /home/ankitsarin/scratch/12ar-ctrl/values_2a.json --close-dir docs/session-reports/session-12/12aq_close --work /home/ankitsarin/scratch/12ar-ctrl/work_2a_r1 --part old 
# run 2a_r1 end 2026-12-21T04:34:54Z; exit 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319  docs/session-reports/tools/checklib.py
status lines 0
```

**2b_r1, the six.** These ran as 12aq-CTRL's 4b ran them: `--close-dir 12ao_close` and `--nightly-ref 12ap_close`, with that run's values file given today's HEAD and parent:

```
{
 "expected_head": "26830d97f0bb024a0d74b5d32e53cbd4364596cc",
 "expected_parent": "b0b73f9fceff3a79947bd98e921a0887558c8f1f",
 "ruling": {
  "path": "docs/session-reports/session-12/12ap_open/r871.txt",
  "sha256": "a78dd275f45e1420053e7e56d4055414d9bc4af912c268c3a9b191cc49b02e14"
 },
 "block": {
  "number": 269,
  "metadata": {
   "tag": "R871",
   "transcribed": "2026-12-18",
   "item": "item 0 of the 12ap-OPENSCRIPT-C brief",
   "beside": "the brief file it orders",
   "made_by": "PI",
   "made_date": "2026-12-18",
   "session": "12ap",
   "report": "the PI's words \"fix brief\" and the 12ap-OPENSCRIPT-B final report (item 0 `e301d9b59bb615720a873c3fd67d9a7786140b03`; build `b1a1f2c4e0aa03c020f0bcf35934b298d84b790c`)",
   "report_short": "the PI's words \"fix brief\" and the 12ap-OPENSCRIPT-B final report (item 0 e301d9b; build b1a1f2c)",
   "sentence": {
    "form": "model",
    "followed": "12ap-OPENSCRIPT-C brief"
   },
   "prev_ends": "R870"
  }
 },
 "band": {
  "low": 1000,
  "high": 1221,
  "source": "R865(b)"
 },
 "exceptions": [],
 "_about": "12ar-CTRL 2b: 12aq-CTRL's values file for its 4b (values_4b.json) with today's HEAD and parent"
}
```

```
# run 2b_r1 start 2026-12-21T04:34:59Z; HEAD 26830d97f0bb024a0d74b5d32e53cbd4364596cc; status lines 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319  docs/session-reports/tools/checklib.py
035a2195090b0a77c86fa6a35898ca1a9a760a723082f11bb54353cd6751f77c  docs/session-reports/tools/sl1_check_controls.py
keys in environment: 0
command: python3 -I -B docs/session-reports/tools/sl1_check_controls.py --script docs/session-reports/tools/sl1_check.py --values /home/ankitsarin/scratch/12ar-ctrl/values_2b.json --close-dir docs/session-reports/session-12/12ao_close --work /home/ankitsarin/scratch/12ar-ctrl/work_2b_r1 --part new --nightly-ref docs/session-reports/session-12/12ap_close
# run 2b_r1 end 2026-12-21T04:35:03Z; exit 0
6a361bbfc57ee17340dd9c208364b9018e042ddf61f81ac0b950d2c133c2f162  docs/session-reports/tools/sl1_check.py
db57a2c3fd2f52f99dc33b7f666394c087adf8483db10c1958bc631b3a673319  docs/session-reports/tools/checklib.py
status lines 0
```

How long each part took, from its run record: 2a_r1 16 s (2026-12-21T04:34:38Z to 2026-12-21T04:34:54Z); 2b_r1 4 s (2026-12-21T04:34:59Z to 2026-12-21T04:35:03Z).

## The totals

The totals line of `controls_12ar_ctrl.txt`, beside the last run's (12aq-CTRL, the brief's R4):

```
12ar-CTRL: controls 50: the forty-four (2a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six (2b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0 and 0; each part run once, so no earlier run's UNPROVEN row
12aq-CTRL: controls 50: the forty-four (4a_r1) PASS 42, RECORD 2, UNPROVEN 0; the six (4b_r1) PASS 6, RECORD 0, UNPROVEN 0; never-scan hits 0 and 0; each part run once, so no earlier run's UNPROVEN row
```

Every row is PASS or RECORD. The two RECORD rows are 38 (`scratch_listing`) and 39 (`snapshot_timer`), record-only readings, as at 12aq-CTRL.

## The baseline of 2a beside the brief's R6

Each control's baseline is the script run without the plant. Every baseline of the forty-four printed no difference, except these:

- **The control `diffs` (row 12): the baseline printed two DIFF lines, both named by R6.** They are the "(empty)" line of `diff_engine_since_9a66262.txt` (R886(c)), and `diff_tools_since_9a66262.txt`, whose counts moved with the tools change at `b0b73f9`. No control's "want" holds either line. As printed:

```
DIFF diffs | expected git diff --stat 9a66262 HEAD (paths, counts, summary; graph bars aside) ['(empty)'] | source 12aq_close/diff_engine_since_9a66262.txt | found []
DIFF diffs | expected git diff --stat 9a66262 HEAD (paths, counts, summary; graph bars aside) ['docs/session-reports/tools/checklib.py | 105', 'docs/session-reports/tools/checklib_controls.py | 124', 'docs/session-reports/tools/sl1_check.py | 92', 'docs/session-reports/tools/sl1_check_controls.py | 689', '4 files changed, 837 insertions(+), 173 deletions(-)'] | source 12aq_close/diff_tools_since_9a66262.txt | found ['docs/session-reports/tools/checklib.py | 528', 'docs/session-reports/tools/checklib_controls.py | 555', 'docs/session-reports/tools/sl1_check.py | 92', 'docs/session-reports/tools/sl1_check_controls.py | 689', '4 files changed, 1691 insertions(+), 173 deletions(-)']
```

  The file the control picked to plant in, the first diff file whose read equals today's: `diff_since_977c499.txt`, as R6 read it.
- **The control `regeneration` (row 11), not named by R6: the baseline printed no difference, and `readings changed 9`.** The full line is `baseline rc 0: SUMMARY checks run 1; differences 0; excused 0; readings changed 9; exit 0`. It printed 19 at 12aq-CTRL. The nine are one Selection line and eight "Named by" appends, the kinds R766(b) allows. They are readings, not differences.

The other baselines are as 12aq-CTRL had them:
- the record-only rows read rc 0;
- the exit-code rows read their planted exits;
- L1's baseline reads rc 1 with 0 lines of the kind it looks for, by its design.

## What this brief did not do

- **No edits:** no tool or control was edited, and no UNPROVEN row existed to repair.
- **No pin and no ruling:** no pin was named, and no standing rule was stated.
- **No live checks:** `sl1_check.py` was not run as an open's or a closeout's check, and no gate or pytest was run.
- **The held files:** they were hashed where they lie by the script's own check inside the controls, as at 12aq-CTRL, and were not opened, copied or quoted by any step of this brief.

## O8's read before the commit

O8 (`checklib.scan`, the whole-components rule) was run over both files and their paths before they were staged. Its terms were the held paths of the list of record expanded to the home directory, the other lanes' home folders (the needle list of the 12ar-CHECKLIB step-6 check), and J's project name, from the not-committed job_detail.txt. It found nothing. The held paths as listed were left out of this read under R889(b). A held file's path is published by the committed list of record itself, and the one row that names one, row 20 (`held_files`), is the form of that control, committed before at 12aq-CTRL; what is held is a file's content, which no step opened, quoted or committed.

## Files

- `controls_12ar_ctrl.txt`, the table of record: a byte copy of `~/scratch/12ar-ctrl/controls_12ar_ctrl.txt` (`e52dd1a8e976c66bfefc2c6db95e14c43c60514e4b6e64de7f8749dd5fbb391a`), built from the two runs' own outputs by `~/scratch/12ar-ctrl/build_table.py`.

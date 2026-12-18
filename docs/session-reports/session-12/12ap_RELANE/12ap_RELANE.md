# 12ap-RELANE — the lane list of record with the reach rule corrected (R868(b))

Read-only. No reader was started and no target was re-read: the lanes are T5 of the 12ap-TRACE brief over the committed
`12ap_TRACE/targets_first_12ap_trace.tsv` and `targets_second_12ap_trace.tsv` and `12ap_SORT/rows_12ap_sort.tsv`, with reach by T2 as R868(b)
corrects it: (i) the `if __name__ == "__main__":` block of a file that is not a seed file is not followed; (ii) the name main marks only the def of
that name in the naming file. No lane is ruled here. Every figure below is the output of the command printed with it, run from the repository root.

Files: `reach_12ap_relane.py` (made from `reach_12ap_trace.py` by replacement; `reach_12ap_relane.diff`), its `reach_12ap_relane.tsv` and
`.txt`; `lanes_12ap_relane.py` (made from `lanes_12ap_trace.py` by replacement; `lanes_12ap_relane.diff`), its `lanes_12ap_relane.tsv` and
`lanes_12ap_relane.txt` (its report, the same text as the command below prints).

## 1. The lanes by package and class

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
# computed by: lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
rows 292; with a lane of record 226; read twice 202; not read, SLOW by L1 or L2 24; no lane: not sorted (P1) 64, not sorted (CLOSED) 1, not sorted (SET ASIDE) 1

lane of record by package (class 1 / 2 / 3):
  P2: rows 20; SLOW 15 (9 / 5 / 1); FAST 5 (3 / 2 / 0)
  P3: rows 14; SLOW 7 (4 / 1 / 2); FAST 7 (6 / 1 / 0)
  P4: rows 35; SLOW 13 (9 / 4 / 0); FAST 22 (15 / 7 / 0)
  P5: rows 24; SLOW 15 (11 / 4 / 0); FAST 9 (4 / 5 / 0)
  P6: rows 12; SLOW 12 (8 / 3 / 1); FAST 0 (0 / 0 / 0)
  P7: rows 121; SLOW 69 (0 / 1 / 68); FAST 52 (0 / 0 / 52)
  all: rows 226; SLOW 131 (41 / 18 / 72); FAST 95 (28 / 15 / 52)

SLOW rows by L (a row may have several): L1 12, L2 22, L3 101, L4 3, L6 6
SLOW rows by their first L alone: L1 12, L2 12, L3 101, L6 6
```

## 2. Rows whose lane differs from lanes_12ap_trace.tsv

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
rows whose lane differs from lanes_12ap_trace.tsv: 18 (10 / 5 / 3); SLOW to FAST 18, FAST to SLOW 0
  INT-g6-2 (P2, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-i12-36 (P4, class 2): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-i12-58 (P7, class 3): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-i12-77 (P5, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-3 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-4 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-5 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-6 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-7 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-8 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-9 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-14 (P4, class 1): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-24 (P4, class 2): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-25 (P4, class 2): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-27 (P4, class 2): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-j12-43 (P7, class 3): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-n12-1 (P7, class 3): 12ap-TRACE SLOW [L3], now FAST [-]
  INT-ai12-2 (P4, class 2): 12ap-TRACE SLOW [L3], now FAST [-]
rows SLOW in both whose L changed: 0
```

## 3. FAST rows that are Class 1, by package

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
FAST and Class 1: 28: P2: B-F01, B-F03, INT-g6-2; P3: B-F07, B-F08, INT-g2-1, INT-i12-72, E-METHODS, INT-j12-16; P4: INT-i12-17, A2, C42, INT-j12-3, INT-j12-4, INT-j12-5, INT-j12-6, INT-j12-7, INT-j12-8, INT-j12-9, INT-j12-10, INT-j12-12, INT-j12-13, INT-j12-14, INT-j12-22; P5: B-F15, INT-i12-77, B18, C47
```

## 4. The wording batch and its WORDING-ON-PATH rows

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
FAST rows whose targets are all WORDING or NONE in both reads (the wording batch): 29 (0 / 0 / 29); WORDING-ON-PATH among them 15
  A-4a (P7)
  A-5 (P7)
  A-8 (P7)  WORDING-ON-PATH
  A-9 (P7)
  HK-ROOTDB (P7)
  HK-12C (P7)
  HK-ARCH (P7)
  HK-WITHMODEL (P7)  WORDING-ON-PATH
  INT-g12-3 (P7)  WORDING-ON-PATH
  INT-g12-5 (P7)
  INT-i12-40 (P7)  WORDING-ON-PATH
  INT-i12-78 (P7)  WORDING-ON-PATH
  INT-i12-79 (P7)  WORDING-ON-PATH
  INT-i12-80 (P7)  WORDING-ON-PATH
  INT-i12-81 (P7)  WORDING-ON-PATH
  INT-i12-82 (P7)  WORDING-ON-PATH
  INT-i12-85 (P7)  WORDING-ON-PATH
  INT-i12-86 (P7)  WORDING-ON-PATH
  INT-i12-88 (P7)  WORDING-ON-PATH
  INT-i12-89 (P7)  WORDING-ON-PATH
  B12 (P7)
  C38 (P7)
  I20 (P7)
  INT-l12-5 (P7)  WORDING-ON-PATH
  INT-l12-21 (P7)  WORDING-ON-PATH
  INT-m12-3 (P7)
  INT-m12-5 (P7)
  INT-p12-1 (P7)
  INT-ad12-3 (P7)
FAST rows marked WORDING-ON-PATH, all: 19: A-8, HK-WITHMODEL, INT-g12-3, INT-i12-40, INT-i12-55, INT-i12-78, INT-i12-79, INT-i12-80, INT-i12-81, INT-i12-82, INT-i12-83, INT-i12-85, INT-i12-86, INT-i12-88, INT-i12-89, C13, INT-j12-12, INT-l12-5, INT-l12-21
```

## 5. E1's reading

E1 expected 131 SLOW (41 / 18 / 72) and 95 FAST (28 / 15 / 52), and exactly the eighteen rows of the 12ap-TRACE report's answer 7 moving, each
SLOW to FAST. §1 prints 131 (41 / 18 / 72) and 95 (28 / 15 / 52); §2 prints 18 rows, all SLOW to FAST, and no row SLOW in both whose L changed.
Answer 7's set is recomputed from the committed 12ap-TRACE table (L3 alone, `main_local` without `L3-without-main-guards`) and compared with the
rows that moved:

```
$ comm <(awk -F'\t' 'NR>1 && $9=="L3" && index($14,"L3-without-main-guards")==0 {print $1}' docs/session-reports/session-12/12ap_TRACE/lanes_12ap_trace.tsv | sort) <(awk -F'\t' 'NR>1 && $8!=$14 {print $1}' docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv | sort) | awk -F'\t' '{c[NF]++} END{print "only answer 7:", c[1]+0, "only moved:", c[2]+0, "both:", c[3]+0}'
only answer 7: 0 only moved: 0 both: 18
```

E1 holds. The estimate's rule (R867(e)) and the rows that differ from it:

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
the estimate's rule: SLOW 104, FAST 122 (R867(e)'s reading: 104 / 122)
rows whose lane of record differs from the estimate's rule: 29
  B-F05 (P3, class 1): record SLOW [L3], estimate FAST [-]
  B-F12 (P3, class 2): record SLOW [L3], estimate FAST [-]
  R501 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-g12-9 (P3, class 3): record SLOW [L6], estimate FAST [-]
  INT-i12-15 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-18 (P4, class 1): record SLOW [L3], estimate FAST [-]
  INT-i12-21 (P3, class 1): record SLOW [L6], estimate FAST [-]
  INT-i12-32 (P4, class 2): record SLOW [L3], estimate FAST [-]
  INT-i12-46 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-57 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-61 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-62 (P7, class 3): record SLOW [L3 L4], estimate FAST [-]
  INT-i12-66 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-i12-68 (P2, class 2): record SLOW [L3], estimate FAST [-]
  INT-i12-75 (P7, class 3): record SLOW [L6], estimate FAST [-]
  INT-i12-84 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-12 (P4, class 1): record FAST [-], estimate SLOW [on Run 7's code, testable]
  INT-j12-39 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-41 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-44 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-45 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-55 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-56 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-j12-59 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-10 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-11 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-l12-22 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-q12-2 (P7, class 3): record SLOW [L3], estimate FAST [-]
  INT-ad12-1 (P7, class 3): record SLOW [L3], estimate FAST [-]
```

The rows on which the two reads give different lanes, the rows SLOW only by L6, and the candidate units by lane:

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.py report docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv
rows on which the two reads' targets give different lanes: 7
  B-F12 (P3): first alone SLOW, second alone FAST; record SLOW [L3]
  INT-g12-9 (P3): first alone SLOW, second alone FAST; record SLOW [L6]
  INT-h12-2 (P7): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-i12-15 (P7): first alone SLOW, second alone FAST; record SLOW [L3]
  INT-i12-19 (P2): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-i12-21 (P3): first alone FAST, second alone SLOW; record SLOW [L6]
  INT-j12-56 (P7): first alone SLOW, second alone FAST; record SLOW [L3]

rows SLOW only by L6: 6: INT-g12-9, INT-h12-2, INT-i12-19, INT-i12-21, INT-i12-75, INT-l12-13

candidate units (the sort's unit_key) by lane of record:
  P2: SLOW 15, FAST 5
  P3: SLOW 7, FAST 5
  P4: SLOW 12, FAST 19
  P5: SLOW 13, FAST 8
  P6: SLOW 10, FAST 0
  P7: SLOW 64, FAST 42
  all: SLOW 121, FAST 79
```

## 6. The controls and I3

The six controls of the 12ap-TRACE brief's 2b and the two of R868(b), on fixture files; each R868(b) control is shown able to fail by the
12ap-TRACE T2 on the same fixture (the negative controls):

```
$ python3 -I -B docs/session-reports/session-12/12ap_RELANE/reach_12ap_relane.py --controls <an empty fixture directory>
control: a def nothing names is not REACHED (engine/a.py::orphan_def; scripts/run_pipeline.py::helper_named_nowhere): HOLDS
control: a def named only as an argument (a callback) is REACHED (engine/a.py::cb_callback): HOLDS
control: a def named only inside a call T1 does not follow is not REACHED (engine/a.py::cb_unfollowed; and _stage_parse itself): HOLDS
control: a method of a REACHED class is REACHED (engine/k.py::K.m_never_named): HOLDS
control: a def in a module the closure does not hold is not REACHED (engine/far.py::go, its name named in the seed): HOLDS
control: a class named in a SCHEMA class's field annotation is SCHEMA (Inner, from Top's list[Inner]); a class not so named is not (Unrelated): HOLDS
control: R868(b)(i): a def named only inside a non-seed file's `if __name__ == "__main__":` block is not REACHED (engine/a.py::only_in_main_block): HOLDS
control: R868(b)(ii): a def named main in file X is not REACHED by a seed that names only its own main (engine/a.py::main not REACHED; scripts/run_pipeline.py::main REACHED): HOLDS
negative control: under the 12ap-TRACE T2, engine/a.py::only_in_main_block is REACHED (control 7 could fail): yes
negative control: under the 12ap-TRACE T2, engine/a.py::main is REACHED (control 8 could fail): yes
```

The reach in its mode of record (its counts; the full report is `reach_12ap_relane.txt`):

```
$ sed -n 2,7p docs/session-reports/session-12/12ap_RELANE/reach_12ap_relane.txt; grep -E '^(the 12ap-TRACE|defs named main)' docs/session-reports/session-12/12ap_RELANE/reach_12ap_relane.txt
files under the three roots: 202; defs: 1941 (227 classes, 1714 functions and methods)
PATH: seed scripts/run_pipeline.py (main, run_pipeline); files 111; defs in those files 1032, REACHED 783 (76%); def lines REACHED 15948 of 25970
RESCREEN: seed engine/agents/ft_screener.py (main); files 105; defs in those files 991, REACHED 639 (64%); def lines REACHED 11777 of 24764
MEASURE: seed engine/analysis/concordance.py (main); files 111; defs in those files 1047, REACHED 495 (47%); def lines REACHED 9088 of 25866
any seed: defs REACHED 861 of 1941; def lines 17548 of 49736
SCHEMA: from _format's returns ['AuditVerdict', 'ExtractionOutput', 'FTScreeningDecision', 'FTVerificationDecision', 'ScreeningDecision']: 6 classes, 7 defs counting their methods, 47 lines
the 12ap-TRACE brief's T2, for comparison only (every file's `if __name__ == "__main__":` block followed, the name main matched across files): defs REACHED from any seed 923 of 1941; def lines 20357; PATH 868; RESCREEN 733; MEASURE 789
defs named main REACHED from some seed by T2 as corrected: 6: engine/agents/ft_screener.py, engine/analysis/concordance.py, engine/migrations/004_pdf_quality_check.py, engine/migrations/005_model_digest.py, engine/migrations/__main__.py, scripts/run_pipeline.py
```

I3, by a helper kept in the scratch directory (the staged set is the files the brief names): it loads the committed `reach_12ap_trace.py`, runs its
guard=True mode, prints its reach as the new table prints it, and compares; then the 12ap-TRACE brief's I3 and E1 on the new table. Its output:

```
PASS I3: the new table's first nine columns, 2143 lines, byte-equal to the committed program's guard=True reach printed the same way (2143 lines)
PASS I3 PATH: 894 lines REACHED in the new table, 894 by the committed guard=True mode, the same set
PASS I3 RESCREEN: 744 lines REACHED in the new table, 744 by the committed guard=True mode, the same set
PASS I3 MEASURE: 606 lines REACHED in the new table, 606 by the committed guard=True mode, the same set
PASS the same lines in the same order as the committed reach_12ap_trace.tsv
PASS the new any-seed reach equals the committed table's any_seed_without_main_guards column on every line
PASS the new table's any_seed_12ap_trace_T2 column equals the committed table's any-seed reach on every line
PASS SCHEMA unchanged on every line
PASS 12ap-TRACE I3: engine/agents/extractor.py::run_extraction in PATH's reach
PASS 12ap-TRACE I3: engine/elicitation/pipeline.py::extract_paper_elicited in PATH's reach
PASS 12ap-TRACE I3: engine/agents/audit_events.py::audit_run in PATH's reach
PASS 12ap-TRACE I3: engine/core/run_manifest.py::open_run in PATH's reach
PASS 12ap-TRACE I3: engine/analysis/concordance.py::run_concordance in MEASURE's reach
PASS 12ap-TRACE E1: scripts/run_pipeline.py::_stage_search not in PATH's reach
PASS 12ap-TRACE E1: scripts/run_pipeline.py::_stage_screen not in PATH's reach
PASS 12ap-TRACE E1: scripts/run_pipeline.py::_stage_parse not in PATH's reach
PASS 12ap-TRACE E1: scripts/run_pipeline.py::_stage_export not in PATH's reach
reading: unfollowed places that could load a module and lie in a non-seed file's __main__ block: 0 []
RESULT: PASS
```

## 7. Findings

1. E1 holds exactly (§5): 131 SLOW and 95 FAST; the eighteen rows of answer 7 move, each SLOW to FAST, and no other row moves; no row SLOW in both
   changes its L. SLOW by L3 falls from 119 to 101; L1, L2, L4 and L6 are unchanged (12, 22, 3, 6).
2. FAST and Class 1 rises from 18 to 28: INT-g6-2 (P2), INT-j12-3 to -9 and INT-j12-14 (P4) and INT-i12-77 (P5) join them (§3). P4 goes from 26
   SLOW / 9 FAST to 13 / 22.
3. The wording batch is unchanged: 29 rows, 15 WORDING-ON-PATH; 19 FAST rows carry the mark in all (§4). None of the eighteen moved rows is in the
   wording batch or carries the mark (§2's ids against §4's lists).
4. Rows differing from the estimate's rule fall from 47 to 29: 28 SLOW here and FAST by the estimate, and INT-j12-12 the other way (§5).
5. Units split between the lanes: a candidate unit (the sort's unit_key) whose rows lie in both lanes. Before the correction one
   (screeners-paper-id-run-calls); now two, ollama-preflight-vram-and-env joining it because INT-n12-1 moved:

```
$ awk -F'\t' 'NR>1 && ($8=="SLOW"||$8=="FAST") {k=$3" "$20; s[k]=s[k]" "$8; ids[k]=ids[k]" "$1"("$8")"} END{n=0; for(k in s) if (index(s[k],"SLOW") && index(s[k],"FAST")) {print k":"ids[k]; n++}; print "units in both lanes:", n}' docs/session-reports/session-12/12ap_RELANE/lanes_12ap_relane.tsv | sort; awk -F'\t' 'NR>1 && ($8=="SLOW"||$8=="FAST") {k=$3" "$19; s[k]=s[k]" "$8; ids[k]=ids[k]" "$1"("$8")"} END{n=0; for(k in s) if (index(s[k],"SLOW") && index(s[k],"FAST")) {if(0) print k":"ids[k]; n++}; print "units in both lanes:", n}' docs/session-reports/session-12/12ap_TRACE/lanes_12ap_trace.tsv | sort
P7 ollama-preflight-vram-and-env: INT-j12-49(SLOW) INT-n12-1(FAST)
P7 screeners-paper-id-run-calls: INT-g12-8(FAST) C48(SLOW)
units in both lanes: 2
units in both lanes: 1
```

   No row with a lane carries the unit_key "-" (`awk -F'\t' 'NR>1 && ($8=="SLOW"||$8=="FAST") && $20=="-"' lanes_12ap_relane.tsv | wc -l` prints 0).
6. Two of the moved rows carry readers' notes from 12ap-TRACE, carried unchanged and not acted on (R509): INT-g6-2, "the def at HEAD is
   parse_all_pdfs (engine/parsers/pdf_parser.py:1022)"; INT-n12-1, "the 'without a spec' half no longer holds … check_ollama_env() is still not
   called". The full list is in `lanes_12ap_relane.txt`.
7. R868(b)(i) leaves the instrument's unfollowed places as they were: no place that could load a module lies in a non-seed file's `__main__` block
   (§6, the reading in I3's output), so excluding those blocks hides no load.

## 8. Limits

The limits of the 12ap-TRACE read-out's §6 stand: name-based reach is not a call graph, reached is not executed, the targets are one reading of a
minimal fix by two readers of one model family, and L2 rests on the sort's answers. The correction narrows reach only where a module is imported
rather than run: a non-seed file's `__main__` block runs only when that file is itself the command, and the three commands of T1 are the seeds.

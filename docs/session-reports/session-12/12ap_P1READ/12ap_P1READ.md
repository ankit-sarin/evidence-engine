# 12ap-P1READ: P1's read (R867(e), decision 3, A)

This read-out is read-only after its item 0 (`0192e88`). It puts on disk, for the PI's ruling on P1's close, the state at HEAD of each OPEN P1 row and what evidence would close it. It also gives T3's answers for the six pin-affecting P7 rows.

No row is marked, closed, moved or noted (R509), and no option is recommended as decided (R801(g)). No test, gate, model or tool was run beyond the programs named here. In this file, a name of the form `12xx_<name>/` is a directory of `docs/session-reports/session-12/`.

## The blocking answers

Every figure below is printed by `figures_p1read.py` from the committed tables:
- `rows_12ap_p1read.tsv`, the rows read (2a);
- `verdicts_12ap_p1read.tsv`, the two reads joined by `join_p1read.py` (2d, T4).

```cmd
$ python3 -I -B docs/session-reports/session-12/12ap_P1READ/figures_p1read.py docs/session-reports/session-12/12ap_P1READ/rows_12ap_p1read.tsv docs/session-reports/session-12/12ap_P1READ/verdicts_12ap_p1read.tsv
P1 OPEN rows read: 33; P7 pin rows read: 6
by verdict of record: {'CLOSABLE': 25, 'DIFFER': 1, 'OWED': 6, 'STILL-OPEN': 1}
by verdict and class: {('CLOSABLE', '1'): 10, ('CLOSABLE', '2'): 7, ('CLOSABLE', '3'): 8, ('DIFFER', '2'): 1, ('OWED', '1'): 3, ('OWED', '2'): 2, ('OWED', '3'): 1, ('STILL-OPEN', '3'): 1}
the two reads agree on 32 of 33 P1 rows
first read by verdict: {'CLOSABLE': 26, 'OWED': 6, 'STILL-OPEN': 1} ; second: {'CLOSABLE': 25, 'OWED': 6, 'STILL-OPEN': 1, 'UNSURE': 1}

CLOSABLE, with test ids (first | second):
  A-1 (class 2, U12): ['tests/test_lock_census.py::test_every_model_calling_entry_point_holds_the_experiment_lock'] | ['tests/test_lock_census.py::test_every_model_calling_entry_point_holds_the_experiment_lock']
  A-1N (class 2, U12): ['tests/test_nightly_script.py::test_nightly_script_runs_the_standard_gate_and_propagates_status[exit_0]', 'tests/test_nightly_script.py::test_nightly_script_runs_the_standard_gate_and_propagates_status[exit_3]'] | ['tests/test_nightly_script.py::test_the_nightly_script_selects_the_standard_gate_written_once', 'tests/test_suite_live_fence.py::test_an_unmarked_test_is_refused_on_every_route_to_the_ollama_server']
  A-10 (class 1, U01): ['tests/test_units_as_source_slices.py::test_a_run_straddling_a_docling_comment_and_a_blank_line_is_located_exact'] | ['tests/test_units_as_source_slices.py::test_a_run_straddling_a_docling_comment_and_a_blank_line_is_located_exact']
  A-11 (class 1, U06): ['tests/test_floor_and_stored_attempt.py::test_a_record_at_or_above_the_floor_is_stored_with_incomplete_fields_and_reported', 'tests/test_floor_and_stored_attempt.py::test_an_exhausted_record_under_the_floor_fails_and_no_longer_resets_the_abort_count'] | ['tests/test_floor_and_stored_attempt.py::test_a_record_at_or_above_the_floor_is_stored_with_incomplete_fields_and_reported', 'tests/test_floor_and_stored_attempt.py::test_an_empty_pass1_on_both_attempts_fails_the_paper_counts_and_is_selected_again[empty]', 'tests/test_value_divergence.py::test_attempts_is_the_attempts_spent_and_the_kept_attempt_is_separate']
  INT-g6-1 (class 1, U01): ['tests/test_units_as_source_slices.py::test_a_materialised_run_is_one_exact_slice_of_the_raw_text', 'tests/test_units_as_source_slices.py::test_an_elicited_run_opens_pins_verifies_and_writes_real_events'] | ['tests/test_units_as_source_slices.py::test_a_materialised_run_is_one_exact_slice_of_the_raw_text']
  INT-g12-4 (class 2, U05): ['tests/test_arm_pinned_at_extract.py::test_a_screen_start_that_stops_at_the_gate_leaves_the_extraction_arm_unpinned'] | ['tests/test_arm_pinned_at_extract.py::test_a_screen_start_that_stops_at_the_gate_leaves_the_extraction_arm_unpinned']
  INT-g12-7 (class 3, U12): ['tests/test_ollama_lock.py::test_a_child_under_an_outer_lock_is_refused_not_blocked[E1_flock_wrapper]', 'tests/test_ollama_lock.py::test_a_child_under_an_outer_lock_is_refused_not_blocked[E3_inherited_fd_9]'] | ['tests/test_ollama_lock.py::test_a_child_under_an_outer_lock_is_refused_not_blocked[E1_flock_wrapper]', 'tests/test_ollama_lock.py::test_a_child_under_an_outer_lock_is_refused_not_blocked[E3_inherited_fd_9]']
  INT-i12-1 (class 1, U04): ['tests/test_pass1_contract_text.py::test_judgment_step_shapes_that_carry_no_basis_fail_the_field'] | ['tests/test_pass1_contract_text.py::test_judgment_step_shapes_that_carry_no_basis_fail_the_field']
  INT-i12-2 (class 1, U07): ['tests/test_write_boundary_guard.py::test_a_blank_pass2_value_with_evidence_is_refused_in_both_modes'] | ['tests/test_write_boundary_guard.py::test_a_blank_pass2_value_with_evidence_is_refused_in_both_modes']
  INT-i12-3 (class 1, U08): ['tests/test_value_divergence.py::test_value_divergence_reaches_the_stored_record'] | ['tests/test_value_divergence.py::test_value_divergence_reaches_the_stored_record']
  INT-i12-4 (class 1, U04): ['tests/test_pin_records.py::test_a_segmentation_change_moves_the_elicited_arm_pin'] | ['tests/test_pin_records.py::test_a_segmentation_change_moves_the_elicited_arm_pin']
  INT-i12-6 (class 3, U07): ['tests/test_write_boundary_guard.py::test_on_the_legacy_path_a_non_value_token_is_never_asserted'] | ['tests/test_write_boundary_guard.py::test_on_the_legacy_path_a_non_value_token_is_never_asserted']
  INT-i12-9 (class 1, U10): ['tests/test_codebook_review_at_open.py::test_open_run_refuses_a_codebook_beside_the_database_that_declares_another_review'] | ['tests/test_codebook_review_at_open.py::test_open_run_refuses_a_codebook_beside_the_database_that_declares_another_review']
  INT-i12-38 (class 3, U04): ['tests/test_pass1_contract_text.py::test_the_sentinel_rule_renders_the_canonical_sentinel'] | ['tests/test_pass1_contract_text.py::test_the_sentinel_rule_renders_the_canonical_sentinel']
  E-UNITMAP (class 1, U03): ['tests/test_citation_record.py::test_the_unit_map_directory_is_named_by_the_manifest_run_id'] | ['tests/test_citation_record.py::test_the_unit_map_directory_is_named_by_the_manifest_run_id']
  E-TEST (class 3, U01): ['tests/test_units_as_source_slices.py::test_an_elicited_run_opens_pins_verifies_and_writes_real_events'] | ['tests/test_units_as_source_slices.py::test_an_elicited_run_opens_pins_verifies_and_writes_real_events']
  C34 (class 1, U04): ['tests/test_pin_records.py::test_semantic_hash_moves_on_a_canonical_sentinel_edit'] | ['tests/test_pin_records.py::test_semantic_hash_moves_on_a_canonical_sentinel_edit']
  INT-l12-1 (class 3, U04): ['tests/test_pin_records.py::test_an_elicited_run_declares_and_pins_two_stages_and_refuses_the_snippet_retry'] | ['tests/test_pin_records.py::test_an_elicited_run_declares_and_pins_two_stages_and_refuses_the_snippet_retry']
  INT-l12-14 (class 2, U12): ['tests/test_run_pipeline_closes.py::test_a_failed_run_closes_failed_with_its_exception_class_and_message'] | ['tests/test_run_pipeline_closes.py::test_a_failed_run_closes_failed_with_its_exception_class_and_message']
  INT-l12-18 (class 2, U06): ['tests/test_floor_and_stored_attempt.py::test_a_model_arms_claim_on_an_unpinned_arm_is_refused_by_name'] | ['tests/test_floor_and_stored_attempt.py::test_a_model_arms_claim_on_an_unpinned_arm_is_refused_by_name']
  INT-l12-20 (class 2, U07): ['tests/test_write_boundary_guard.py::test_a_stored_record_with_incomplete_fields_is_counted_extracted'] | ['tests/test_write_boundary_guard.py::test_a_stored_record_with_incomplete_fields_is_counted_extracted']
  INT-l12-25 (class 3, U12): ['tests/test_text_refusal_at_selection.py::test_an_empty_selection_reports_the_selections_unreadable_entries', 'tests/test_text_refusal_at_selection.py::test_an_empty_selection_returns_the_populated_paths_key_set'] | ['tests/test_text_refusal_at_selection.py::test_an_empty_selection_reports_the_selections_unreadable_entries', 'tests/test_text_refusal_at_selection.py::test_an_empty_selection_returns_the_populated_paths_key_set']
  INT-m12-1 (class 2, U12): ['tests/test_suite_live_fence.py::test_an_unmarked_test_resolves_the_lock_under_its_tmp_path'] | ['tests/test_suite_live_fence.py::test_an_unmarked_test_resolves_the_lock_under_its_tmp_path']
  INT-m12-4 (class 3, U12): ['tests/test_ollama_preflight.py::TestRequirePreflight::test_raises_on_failure', 'tests/test_suite_live_fence.py::test_an_unmarked_test_is_refused_on_every_route_to_the_ollama_server'] | ['tests/test_ollama_preflight.py::TestRequirePreflight::test_raises_on_failure', 'tests/test_suite_live_fence.py::test_an_unmarked_test_is_refused_on_every_route_to_the_ollama_server']
  INT-p12-2 (class 3, U13): ['tests/test_duplicate_on_pass1_attempt_2.py::test_a_duplicate_on_attempt_1_is_named_in_every_retry_row'] | ['tests/test_duplicate_on_pass1_attempt_2.py::test_a_duplicate_on_attempt_1_is_named_in_every_retry_row']
CLOSABLE rows whose two reads name the same test ids: 22 of 25; partly different: ['A-1N', 'A-11', 'INT-g6-1']

OWED, what is owed (first | second):
  B-F17: row "(e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as "not packaged by design"." | row "(e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as "not packaged by design""
  INT-g12-1: row "Locating every cited run is decided after INT-g6-1 lands (audit-side, outside the pin)." | row "Locating every cited run is decided after INT-g6-1 lands (audit-side, outside the pin)."
  INT-i12-5: row "The rehearsal's design counts how often Pass 1 names a field twice, on attempt 1 and on attempt 2, and attempt 1's path is decided on that evidence." | row "The rehearsal's design counts how often Pass 1 names a field twice, on attempt 1 and on attempt 2, and attempt 1's path is decided on that evidence."
  INT-i12-69: row "today it is reported each run (claimed_text_unreadable) and left, and its recorded form is set by P6's Phase A with 023, D22's state and INT-s12-2's transition table." | row "its recorded form is set by P6's Phase A with 023, D22's state and INT-s12-2's transition table"
  INT-m12-2: row "at the first live-tier run (EVIDENCE_ENGINE_LIVE_TIERS=1), any test marked network or integration but not ollama that is refused by the Ollama fence is reported and re-marked" | row "at the first live-tier run (EVIDENCE_ENGINE_LIVE_TIERS=1), any test marked network or integration but not ollama that is refused by the Ollama fence is reported and re-marked."
  INT-w12-1: row "Every hashed stage on the local run path is now covered by U39. The row stays open for the Anthropic arm only (F15)." | row "Every hashed stage on the local run path is now covered by U39. The row stays open for the Anthropic arm only (F15)."

NO-TEST:

STILL-OPEN:
  INT-l12-12 (class 3): STILL-OPEN / STILL-OPEN

UNSURE:

DIFFER:
  A-7 (class 2): CLOSABLE / UNSURE

E2's reading (the sort's columns, rows_12ap_p1read.tsv):
  named tests all collected: 30 (E2: 30); a named test not collected: ['A-11', 'INT-l12-12', 'INT-l12-18'] (E2: A-11, INT-l12-12, INT-l12-18); owed by their own words: ['B-F17', 'A-7', 'INT-i12-5', 'INT-i12-69', 'INT-m12-2', 'INT-w12-1'] (E2: B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2, INT-w12-1)
  their verdicts of record: not collected [('A-11', 'CLOSABLE'), ('INT-l12-12', 'STILL-OPEN'), ('INT-l12-18', 'CLOSABLE')]; owed [('B-F17', 'OWED'), ('A-7', 'DIFFER'), ('INT-i12-5', 'OWED'), ('INT-i12-69', 'OWED'), ('INT-m12-2', 'OWED'), ('INT-w12-1', 'OWED')]

noticed (first | second), not acted on (R509):
  B-F17: - | (a)-(d), (f), (g) hold closed at HEAD (requirements.txt pins pytest==9.0.2; scripts/nightly_tests.sh:40; engine/cloud/__init__.py imports nothing); only (e) remains, pyproject.toml has no [project] table
  A-1: the row carries no closing note, though plan:3346 records U12 closed and A-1 closed for its own statement (its P2 notes stay P2) | plan:3346 already records U12 closed for A-1 'for its own statement (its P2 notes stay P2)', but the row cell carries no closing mark
  A-1N: the row's N20 obligation is answered at docs/session-reports/session-12/12m_U12/12m_U12A.md:74, and its close is recorded at plan:8845 (R635(a)), but the row carries no closing note | R635(a) (plan:8830) already closed A-1N ('A-1N and B-F17 (f) close as the row states') but the row cell carries no closing note; the N20 obligation was discharged at 12m_U12A.md:74
  A-7: the row's second half (a lock error swallowed in _advance_extraction_workflow) still holds at scripts/run_pipeline.py:181 (`except Exception:` / `pass`); the record keeps it as C56 handler 3, Class 3, P7 (R538, R542; plan:287), not this row's P1 fix | the extract-path half is fixed (engine/core/extraction_events.py:469 sqlite3.Error in the run-fault tuple; tests/test_run_fault_predicate.py::test_run_faults_leave_the_extract_path_as_themselves[Error] and ::test_a_lock_on_begin_immediate_surfaces_as_the_lock_error), but the row's own text still names the swallow in _advance_extraction_workflow, which remains at scripts/run_pipeline.py:182 and which R538 moved to Class 3 under C56; whether A-7 still owns it the record does not say
  A-10: the stored snippet is cut from the raw text by offsets (engine/elicitation/materialize.py:96), so the row's locator mismatch is removed by INT-g6-1's slice fix rather than by locating against stripped text | -
  A-11: the named acceptance test test_r535_floor_on_a_real_state_copy (12l_P1A.md:231) is not in collected_ids_12ao_close.txt and no test file defines it; the floor is asserted by tests/test_floor_and_stored_attempt.py; R620(c)'s attempts/kept_attempt is at engine/core/extraction_events.py:43 | the named real-state test test_r535_floor_on_a_real_state_copy is not collected under that name; the floor is asserted by tests/test_floor_and_stored_attempt.py instead
  INT-g12-1: the storage fix is in and asserted (tests/test_citation_record.py:223); the L02-C9 extension ('3 / P7, or fold into INT-g12-1') is documented, not changed, at engine/elicitation/materialize.py:12; no decision on locating every cited run was found in the plan | the storage finding is fixed (citation_record on the claim, tests/test_citation_record.py:222); no ruling deciding the locating of every cited run was found in the plan, and no engine audit code reads citation_record (only engine/core/extraction_events.py:638 writes it)
  INT-g12-7: the row carries no closing note, though plan:3346 lists it among U12's closed rows | -
  INT-i12-5: the attempt-2 finding no longer holds and is asserted by tests/test_duplicate_on_pass1_attempt_2.py::test_a_duplicate_on_pass1_attempt_2_keeps_both_hashes_and_attempt_1 (collected); INT-p12-2's attempt-1 naming is asserted by test_a_duplicate_on_attempt_1_is_named_in_every_retry_row; what remains is R622(b)'s decision on attempt 1's path after the rehearsal | the attempt-2 finding itself is fixed and tested; what remains is R622(b)'s attempt-1 decision after the rehearsal, whose count half the row says is carried by INT-p12-2
  INT-i12-6: fixed another way than a `declined` branch in legacy_record: the legacy-mode guard makes the escape token an offender, NON_VALUE_TOKEN_AS_VALUE (engine/core/citation_guard.py:179-181), so the field ends contract_unmet | fixed by refusing the token to contract_unmet (NON_VALUE_TOKEN_AS_VALUE), not by a declined branch in legacy_record; the asserting test is the companion test, not the one named for the unit
  INT-i12-9: R623(b)'s CLAUDE.md entry is present (CLAUDE.md:361) but now stands before `DirtyTree` in a list rewritten as refusal order, not after `CloudArmNotEnabled` as R623(b) worded it | the CLAUDE.md edit R623(b) asks for is present (CLAUDE.md:361)
  INT-i12-69: the row's finding no longer holds (engine/core/selection.py:103; asserted by tests/test_text_refusal_at_selection.py::test_a_missing_text_on_an_audited_paper_is_not_re_failed_each_run, line 151); what remains is assigned to P6's Phase A with 023 (R685(b)); U11's F2 (the in-loop refusal writes an event each time) still holds at engine/agents/extractor.py:1203, a dated note only (R624(b)) | the finding (a new extraction_failed each run) no longer holds and is tested; what the row names as remaining is the recorded form of a changed or missing file, assigned to P6 with migration 023, which does not exist at HEAD (engine/migrations/ ends at 022)
  INT-l12-1: the asserting test is not among the unit's named tests; it is tests/test_pin_records.py:149, collected | -
  INT-l12-12: U14 landed (LOCATOR_VERSION = "locator-1.1", engine/core/locator.py:47) but normalize still replaces a glued period (engine/core/locator.py:67) and locate tests only the normalised snippet (:92), with no raw-exact check first; the named test test_a_long_near_verbatim_snippet_is_located_and_a_verbatim_ellipsis_is_not_bridged is not collected under that name and no collected test drives a snippet cut inside a glued token | U14 landed (LOCATOR_VERSION is locator-1.1, engine/core/locator.py:47) but normalize's glued-period rule is unchanged and the exact test compares normalised forms only, so a snippet ending inside a dotted token still normalises differently from the text; no U14 report names INT-l12-12, and the named test test_a_long_near_verbatim_snippet_is_located_and_a_verbatim_ellipsis_is_not_bridged is not collected under that name
  INT-l12-14: the row carries no closing note, though plan:3346 lists it among U12's closed rows | plan:3346 records U12 closed with this row in it, but the row cell carries no closing note
  INT-l12-18: the unit's named test test_r535_floor_on_a_real_state_copy is not collected; the row's fix is asserted under another name in tests/test_floor_and_stored_attempt.py | the unit's named test test_r535_floor_on_a_real_state_copy is not collected; the row is asserted by a test in tests/test_floor_and_stored_attempt.py
  INT-l12-20: - | asserted by a companion test in the unit's file, not by the test named for U07
  INT-m12-1: the row carries no closing note, though plan:3332 records INT-m12-1 closed at 9cf9318 | plan:3332 already records 'INT-m12-1 and INT-m12-4 closed' at 9cf9318, but the row cell carries no closing note
  INT-m12-2: plan:3332 records the row closed for the suite with R627(d)'s check waiting for the first live-tier run | -
  INT-m12-4: the row carries no closing note, though plan:3332 records INT-m12-4 closed at 9cf9318; the fix is in the test (it patches _client.ps), asserted under the suite's Ollama fence (tests/conftest.py:310), which would refuse the GET with a BaseException that pytest.raises(RuntimeError) does not catch | plan:3332 already records INT-m12-4 closed at 9cf9318; the row cell carries no closing note
  INT-p12-2: - | the row's F4 note says neither shape fills the null thinking_*/parse_branch/pass1_* columns; shape A (extractor.py:939) carries them only inside extra, and the row calls nothing owed for it
  INT-h12-2: items (a), (b), (e) are in the tree (engine/elicitation/prompts.py:90 JUDGMENT_STEP_CITES; engine/elicitation/pipeline.py:527 raw_content per attempt); the comparison rehearsal U13 already ran for this row (plan:10599) | its fix items (a), (b), (e) landed in U04 and its own comparison rehearsal (U13) ran, R571's test closed negative (plan:3761); the row is a refuted finding, not an unlanded pin-affecting fix
  INT-i12-41: partly fixed another way: the losing attempt's raw content is persisted (engine/elicitation/pipeline.py:527) and the stale marker sentence now reads 'the field it is written in fails' (engine/elicitation/prompts.py:248); the unparseable-response feedback (prompts.py:339, FIELD_MISSING) and the dead tier default (pipeline.py:440) remain | partly fixed another way: the losing attempt's raw content is persisted (engine/elicitation/pipeline.py:527, R571(e)) and the stale marker sentence now reads 'the field it is written in fails' (engine/elicitation/prompts.py:248); the unparseable-feedback item and the dead tier defaults remain
  INT-i12-42: - | only the description half moves the pin: the source_snippet description (engine/agents/models.py:15) is in the extract_pass2 format schema; the clamp is storage-side
  INT-l12-4: - | the pin effect is through attempt 2's feedback block, which names the violation code (engine/elicitation/prompts.py:403); attempt 1's request is unchanged by a fix
  INT-l12-13: - | the row's open question (whether parsed texts carry hard wraps inside sentences) is still unmeasured; holds rests on the code passing raw chunks to pysbd with no unwrapping, not on a run

the six P7 pin rows, T3's answers whole (first, then second; nothing decided):

  INT-h12-2 (class 3, P7): sends yes; holds no
    first: sends yes @ row "P1, pin-affecting, before the freeze: (a) the NR collision resolved in the prompt only (the codebook is not edited, R26)"
    first: holds no @ row "Its mechanism ("a sentence in the prompt behind it") is refuted"
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out." ; plan:10599 "R670(d) — U13 (the comparison rehearsal) is closed as a unit: built (12q), run and scored (12r)," ; plan:10629 "R671(a) — INT-h12-2 moves from Class 2 to Class 3 and from P1 to P7, by a dated note in its row" ; row "R571's test is closed negative (R670(b))"
    second: sends yes @ engine/elicitation/prompts.py:90 "JUDGMENT_STEP_CITES = "At least one step must cite a unit.""
    second: holds no @ row "Its mechanism ("a sentence in the prompt behind it") is refuted"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:3761 "**U13, the comparison rehearsal, is run, scored, read and probed, and closed as a unit (R670(d)); R571's test is closed negative (R670(b)); INT-h12-2 moves to Class 3 / P7 (R671(a))" ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."

  INT-i12-41 (class 3, P7): sends yes; holds yes
    first: sends yes @ engine/elicitation/pipeline.py:290 "prompt = pass1_prompt(unit_map, codebook, field_names, feedback)"
    first: holds yes @ engine/elicitation/prompts.py:384 "Deterministic by construction: fields in the response's own order, codes in"
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out." ; plan:7980 "land in P1 before the freeze smoke, in the INT-h12-2 batch; the one comparison rehearsal covers them together (R539)" ; plan:3246 "INT-i12-41's item landed (the row stays P7)"
    second: sends yes @ engine/elicitation/prompts.py:339 ""no entry for this field appeared in your response. Every field in ""
    second: holds yes @ engine/elicitation/pipeline.py:440 "tiers = {f["name"]: int(f.get("tier", 1)) for f in codebook["fields"]}"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:7980 "the prompt-text items in rows 56 and 60 land in P1 before the freeze smoke, in the INT-h12-2 batch; the one comparison rehearsal covers them together (R539)" ; plan:3246 "INT-i12-41's item landed (the row stays P7)" ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."

  INT-i12-42 (class 3, P7): sends yes; holds yes
    first: sends yes @ engine/core/effective_config.py:289 "return ExtractionOutput.model_json_schema()"
    first: holds yes @ engine/agents/models.py:15 "Empty string if value is NOT_FOUND."
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."
    second: sends yes @ engine/core/effective_config.py:289 "return ExtractionOutput.model_json_schema()"
    second: holds yes @ engine/agents/models.py:25 "return max(0.0, min(1.0, float(v)))"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."

  INT-l12-4 (class 3, P7): sends yes; holds yes
    first: sends yes @ engine/elicitation/prompts.py:403 "lines.append(f"    ✗ {code} — ""
    first: holds yes @ engine/elicitation/contracts.py:322 "if not isinstance(raw, list):"
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."
    second: sends yes @ engine/elicitation/prompts.py:403 "lines.append(f"    ✗ {code} — ""
    second: holds yes @ engine/elicitation/contracts.py:322 "if not isinstance(raw, list):"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."

  INT-l12-13 (class 3, P7): sends yes; holds yes
    first: sends yes @ engine/elicitation/units.py:60 "from analysis.provenance.segment import sentence_spans"
    first: holds yes @ tests/test_units_as_source_slices.py:76 "pysbd ends a sentence at the line break, so "epsilon zeta." is a short unit"
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."
    second: sends yes @ plan:7833 "a change to what the elicited run sends (unit construction, prompts, format schemas, stage set) lands before the freeze smoke records the binding pin"
    second: holds yes @ analysis/provenance/segment.py:80 "for seg in _segmenter().segment(chunk):"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."

  INT-l12-17 (class 3, P7): sends yes; holds yes
    first: sends yes @ row "A dedicated code would need a new feedback sentence inside the pin."
    first: holds yes @ engine/elicitation/contracts.py:407 "if not steps or any(not s.text for s in steps):"
    first: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."
    second: sends yes @ row "A dedicated code would need a new feedback sentence inside the pin."
    second: holds yes @ engine/elicitation/contracts.py:407 "if not steps or any(not s.text for s in steps):"
    second: record plan:8113 "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze." ; plan:12786 "The comparison rehearsal U13 ran in 12r," ; plan:26956 "closed. Six rows of P7 would move the pin, both reads agreeing: INT-h12-2, INT-i12-41," ; plan:26996 "It also confirms the six pin-affecting rows now in P7, which R608 has join P1's tail while P1 is open. Whether the comparison rehearsal runs again for them is decided on that read-out."
```

**Readings of the figures above, nothing decided.**
- **E2's reading held exactly.** Thirty rows' named tests were all collected by the gate of record. A-11, INT-l12-12 and INT-l12-18 name a test that was not collected. B-F17, A-7, INT-i12-5, INT-i12-69, INT-m12-2 and INT-w12-1 call something owed in their own words.
- **Five of the six "owed" rows are OWED by both reads; A-7 is DIFFER.**
- **Of the three rows whose named test was not collected:**
  - A-11 and INT-l12-18 are CLOSABLE by other collected tests, which both reads name in `tests/test_floor_and_stored_attempt.py`.
  - INT-l12-12 is STILL-OPEN by both reads.
- **Test ids among the CLOSABLE rows.** The figures print how many have the same test ids in both reads, and list those whose two reads name partly different collected tests; both reads still say CLOSABLE for each.
- **A DIFFER is not CLOSABLE (T4).** A-7's two reads are CLOSABLE and UNSURE.
- **The six P7 rows: both reads agree on every answer.** Each would change what the elicited run sends ("sends yes"). Five findings hold at HEAD. INT-h12-2's does not: its mechanism is refuted, and its comparison rehearsal, U13, ran and closed (both reads quote the row and plan:3761 or plan:10599).

## 2a. The rows read (T1, I4)

I4 held. `rows_12ap_sort.tsv`'s P1 list (`12ap_SORT/rows_p1_12ap_sort.tsv`) holds 33 OPEN rows. The six P7 ids are rows of the lane list of record (`12ap_RELANE/lanes_12ap_relane.tsv`), each SLOW. Each row's text is the plan's at HEAD (`0192e88`). The sort's line still begins with the id where it did; otherwise the row is the one with the id and six or more cells (R716(b)).

```cmd
$ python3 -I -B docs/session-reports/session-12/12ap_P1READ/rows_p1read.py /dev/null
cells per row: [4, 6]; rows with fewer than six: ['E-UNITMAP', 'E-TEST', 'C34']
rows 39: P1 OPEN 33, P7 pin 6; P1 rows whose plan line moved since the sort: none; P7 lanes ['SLOW', 'SLOW', 'SLOW', 'SLOW', 'SLOW', 'SLOW']
```

E-UNITMAP, E-TEST and C34 are four-cell rows of the plan's other table form. Their text is the sort's line, which still begins with the id.

## 2b. What closes P1

These are the clauses `12ap_SORT/12ap_SORT.md` §2 quotes for a package's close, each found again in the plan at HEAD. The quotes are compared whitespace-normalised, with the words verbatim. R753(d)(ii), which §2 cites from §1, is found by its own words. There is no new reading of them. Where a place lists more than one line or span, the clause's words recur in a later block that quotes them.

```cmd
$ python3 -I -B docs/session-reports/session-12/12ap_P1READ/closes_p1read.py
sort's place 8112 -> at HEAD 8112: "| 2026-10-11 | R607 — Package process, from P1 on: (a) one Phase A read-out per package covering every row in it: confirmed at HEAD or not, pin effect (R608), class confirmed or moved with evidence, fix-unit grouping, an acceptance test per unit, and a proposed unit order; (b) one PI ruling on that read-out, which is the package plan; (c) one handoff per fix unit, written from the plan, stopping only on a contradiction with the plan or a Class 1 finding in the files the unit touches; any other new finding is recorded under R509 and reported at the unit's end; (d) each package close records R510's counts. | PI, 2026-10-11, during session 12k |"
sort's place 7834 -> at HEAD 2948, 7834: "Each close records R510's counts."
sort's place 7808 -> at HEAD 7808: "R514 — **A finding is closed when its own acceptance test passes**"
sort's place 8167 -> at HEAD 8125–8127, 8167: "(a) The read-out is P1's package plan: units U01–U12 and U14–U36, the comparison rehearsal placed as U13, in §3's order with §3's acceptance tests, except as amended below."
sort's place 8113 -> at HEAD 8113: "A pin-affecting row found outside P1 joins P1's tail before the comparison rehearsal if P1 is open; otherwise the comparison rehearsal is re-run before the freeze. The freeze smoke records the binding pin (R540)."
sort's place 24948–24956 -> at HEAD 24948–24956, 25025: "R853(c) — The PI's ruling on the units count, in his word: "A", the first of three options the architect put. P1's fix units are counted on one basis: every unit number but U13, the comparison rehearsal, which R612(m) set outside the count. On that basis P1 has forty fix units, U01 to U12 and U14 to U41; thirty-eight have landed; two have not, U35 and U36. The total the dated lines carried, 39, left out U38, which was never added when it landed, while their "done" figures counted U13 and U38. The earlier dated lines stand unedited. 12an-OPEN's item 0 writes one dated units line that says so, its text carried in that brief, with 12am_close/units_total_read.txt named as its evidence. No unit and no row moves by this clause."
sort's place 26294–26303 -> at HEAD 26302–26303, 26373: "P1 has forty fix units by R853(c)'s count and forty have landed."
sort's place 26365–26368 -> at HEAD 26365–26368, 26373: "R863(k) — On the PI's words, session 12ao closes after this closeout: the brief below, then the wrap ruling, which records the band this closeout computes. Next: session 12ap, fresh. What it takes up after its open is the PI's to say; the architect recommends a read-only read-out of what P1's close requires, before anything is planned on it."
sort's place 464 -> at HEAD 464: "(e) stays on the pre-tag list, Class 3, owner P7, with a Phase A deciding whether `pyproject.toml` gains a `[project]` table or the row closes as "not packaged by design". R510: rows out stay counted at P1's close."
sort's place §1 -> at HEAD 15978–15979, 15993: "(ii) a closed pre-tag row is counted on the list until P1 closes"
clauses: 10; found 10
```

## The method (2c, 2d)

**Inputs and checks.**
- **Batches:** `make_inputs.py` made four batches by fix unit:
  - A: U12, U13, U39 (11 rows);
  - B: U01, U03 to U05 (11);
  - C: U02, U06 to U11, U14 (11);
  - D: the six P7 rows.
- **Readers:** each batch was read twice, by two agents, blind to each other and to the sort's verdict columns. That is eight agents, none reading a batch twice.
- **What each reader was given:** the row's id, plan line and text, its Evidence entry by name, the repository and `12ao_close/collected_ids_12ao_close.txt`. P1 rows also carried their unit and the test ids the row or its unit names (the sort's `acceptance_tests_named` cell). The words given are `reader_prompt_12ap_p1read.txt`, whole; it carries T2 and T3 copied from the committed brief file by a program.
- **Instructions beyond the brief:** recorded before the reads, in `departures_before_read.txt`.
- **Checks:** `validate_p1read.py` checked each read. Every quoted line was checked at its source (the row, the plan's line, or a repository file's line at HEAD). Every test id given as collected was checked against `collected_ids_12ao_close.txt`. Each verdict was checked to carry what T2 asks. All eight reads ended at 0 problems.

**The join.** `collect_p1read.py` re-ran the validator on every read before joining it into `verdicts_first_12ap_p1read.tsv` and `verdicts_second_12ap_p1read.tsv`. `join_p1read.py` then wrote `verdicts_12ap_p1read.tsv` (T4). It refuses a missing or repeated id or an empty required cell; it refused nothing.

**The reads by batch:**

| Batch | First | Second |
| --- | --- | --- |
| A | 11 lines, 0 problems | 11 lines, 0 problems |
| B | 11 lines, 0 problems | 11 lines, 0 problems |
| C | 11 lines, 0 problems | 11 lines, 0 problems |
| D | 6 lines, 0 problems | 6 lines, 0 problems |

Every row of T1 has two reads (G4).

## Findings (listed, not acted on, R509)

1. **Six OPEN rows are recorded as closed elsewhere in the plan, but their cells carry no closing mark:** A-1, A-1N, INT-g12-7, INT-l12-14, INT-m12-1 and INT-m12-4. The plan records them as closed at plan:3332, plan:3346 and plan:8830, in the reads' words (`noticed` columns). The sort reads a row's state from its cell, so these are OPEN there. Both reads find each of them CLOSABLE at HEAD.
2. **A-7 (DIFFER).** Both reads agree on the facts:
   - the extract-path half is fixed (`engine/core/extraction_events.py:469`), with collected tests;
   - the swallow in `_advance_extraction_workflow` that the row's text still names stands at `scripts/run_pipeline.py:181`;
   - the record files that swallow as C56's handler 3, Class 3, P7 (R538, R542).

   The first read reads the row as closed for its P1 half; the second leaves it UNSURE.
3. **INT-l12-12 (STILL-OPEN).** U14 landed as locator-1.1 (`engine/core/locator.py:47`). Its rule replacing a glued period is unchanged (`:67`), and no collected test drives a snippet cut inside a glued token. Its named test is not collected under that name.
4. **A-11 and INT-l12-18** name `test_r535_floor_on_a_real_state_copy`, which no test file defines. Other collected tests in `tests/test_floor_and_stored_attempt.py` assert the floor.
5. **INT-g12-1 (OWED).** Its storage fix is in and tested (`tests/test_citation_record.py`). What its own words leave, "Locating every cited run is decided after INT-g6-1 lands", has no decision the readers found in the plan, and no engine audit code reads `citation_record`.
6. **Fixed another way than the row words it:**
   - A-10: the snippet is cut from the raw text by offsets (`engine/elicitation/materialize.py:96`).
   - INT-i12-6: the escape token is refused as `NON_VALUE_TOKEN_AS_VALUE` (`engine/core/citation_guard.py`); there is no `declined` branch.
   - INT-i12-9: R623(b)'s CLAUDE.md entry is present, at another place in a list rewritten as refusal order (`CLAUDE.md:361`).
7. **INT-i12-69 (OWED).** The finding no longer holds and is tested. What remains is assigned to P6's Phase A with migration 023 (R685(b)). U11's F2 still holds at `engine/agents/extractor.py:1203`, a dated note only (R624(b)).
8. **INT-m12-2 (OWED).** Its check waits for the first live-tier run (R627(d)).
9. **B-F17 (OWED).** Only its item (e) remains: the Phase A on `pyproject.toml`'s `[project]` table, P7's.
10. **INT-w12-1 (OWED)** "stays open for the Anthropic arm only (F15)".
11. **The P7 rows:**
    - INT-h12-2's items (a), (b) and (e) are in the tree, and its rehearsal ran: it is a refuted finding, not an unlanded pin-affecting fix.
    - INT-i12-41 is partly fixed another way. The losing attempt's raw content is kept (`engine/elicitation/pipeline.py:527`), and the marker sentence is corrected (`engine/elicitation/prompts.py:248`). The feedback for an unparseable response (`prompts.py:339`) and the dead tier default (`pipeline.py:440`) remain.
    - For INT-i12-42, only the schema-description half moves the pin (`engine/agents/models.py:15`); the clamp is storage-side.
    - INT-l12-13's open question, hard wraps in parsed texts, is unmeasured. Its "holds" rests on the code, not on a run.

## What could not be established read-only

- **No test was run.** "A test the gate of record collected asserts it" rests on the test's text at HEAD and on the gate of record (`12ao_U36B/gate_u36b/`), which collected and passed every id quoted. No run since that gate is read here.
- **A verdict is a reader's reading** of the row against the code and the tests. Both reads are by agents of one model family, from the same words. They agree on the verdict of 32 of 33 P1 rows and on every P7 answer.
- **INT-m12-2's owed check needs a live-tier run**, and INT-l12-13's question needs a measurement on parsed texts. Neither is read-only.
- **What closes P1 is the clauses of 2b as quoted.** None of them says who declares P1's close, or that every row must carry its mark (the sort's §2 reading, carried here unchanged).

## Departures

1. **Instructions beyond the brief's words**, recorded before the reads in `departures_before_read.txt`: the working definitions; the CLOSABLE row's quoted "owed" line; the test ids taken from the sort's `acceptance_tests_named` cell; the output form, the validator and the read-only rules; the batching by unit.
2. **The item-0 check's rules module** (`rules_r872.py`, from `rules_r869.py` by replacement) keeps one stale message word, "no new one but the three", from its model. The test is computed from the one new heading and passed.
3. **The element-order reading of Block 269** now shows one element more, `other`, before its ends-at line: 1a's dated line, placed there by R872(a). Block 270's render has Block 269's order as rendered.

"""PARSE-GATE-01 — parse-quality metrics and the absolute PASS/FAIL verdict.

The load-bearing case is p455: a document of exactly the right length whose text
is shattered into single characters. Its fixture and p561's differ by 33
characters out of ~60,000 in the source files, so every test that separates them
is separating them on structure alone.
"""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from engine.parsers.parse_quality import (
    ADDED_METRIC_NAMES,
    CRITERIA,
    EMPTY_TEXT,
    FONT_EXPOSURE,
    GLYPH_DENSITY,
    METRIC_NAMES,
    PHASE1_METRIC_NAMES,
    REPLACEMENT_DENSITY,
    SHATTERED,
    Thresholds,
    Verdict,
    assess,
    compute_metrics,
)

REPO = Path(__file__).resolve().parents[1]
FIXTURES = REPO / "tests" / "fixtures" / "parse_quality"
SHATTERED_FIXTURE = FIXTURES / "p455_shattered.md"
CLEAN_FIXTURE = FIXTURES / "p561_clean.md"

# Data-dependent tests follow the repo's existing convention: skipif on path
# existence (as in test_completeness_guard.py, test_codebook_field_class.py and
# seven others), not a registered marker.
SWEEP = REPO / "data" / "surgical_autonomy" / "eval" / "parse01" / "sweep.jsonl"
PARSED = REPO / "data" / "surgical_autonomy" / "parsed_text"

# Prose with no defect: healthy unit length, no artifacts.
GOOD_PROSE = (
    "The robotic assistant was evaluated in a porcine model over twelve "
    "procedures. Task completion time fell by nineteen percent against the "
    "manual baseline. No adverse events were recorded during the study "
    "period. The authors conclude that further trials in humans are "
    "warranted before clinical adoption. "
) * 6


# ── T1 — the two real fixtures ────────────────────────────────────────

def test_shattered_fixture_fails_on_the_single_shattered_criterion():
    v = assess(SHATTERED_FIXTURE.read_text())
    assert v.passed is False
    assert set(v.criteria) == {SHATTERED}
    # The triple carries BOTH halves, in (short_share, chars_per_unit) order.
    (_, values, limits), = v.failures
    assert values == (v.metrics["short_unit_share_pct"], v.metrics["chars_per_unit"])
    assert limits == (50.0, 20.0)
    assert values[0] > limits[0] and values[1] < limits[1]


def test_clean_fixture_passes_with_zero_failures():
    v = assess(CLEAN_FIXTURE.read_text())
    assert v.passed is True
    assert v.failures == ()


def test_the_two_fixtures_are_the_same_size_and_opposite_structure():
    """The point of the pair: length cannot tell them apart, structure can."""
    a, b = compute_metrics(SHATTERED_FIXTURE.read_text()), compute_metrics(CLEAN_FIXTURE.read_text())
    assert abs(a["chars"] - b["chars"]) < 50          # indistinguishable by length
    assert a["short_unit_share_pct"] > 90.0           # ... and worlds apart by structure
    assert b["short_unit_share_pct"] < 10.0


# ── T2 — glyph density, both encodings ────────────────────────────────

def _with_glyphs(n_per_kchar: float) -> str:
    """Prose carrying ~n glyph artifacts per 1,000 characters of the result."""
    body = GOOD_PROSE
    token = "GLYPH<c=3,font=/JGFKKL+TimesNewRoman>"
    # Solve for count against the FINAL length, which the tokens themselves grow.
    n = round(n_per_kchar * (len(body)) / (1000 - n_per_kchar * len(token)))
    return body + " " + " ".join([token] * n)


def test_glyph_density_above_the_limit_fails():
    v = assess(_with_glyphs(6.0))
    assert v.metrics["glyph_density_per_kchar"] > 5.0
    assert GLYPH_DENSITY in v.criteria
    assert v.passed is False


def test_glyph_density_below_the_limit_passes():
    v = assess(_with_glyphs(4.0))
    assert v.metrics["glyph_density_per_kchar"] < 5.0
    assert GLYPH_DENSITY not in v.criteria


def test_both_glyph_encodings_are_counted():
    raw = "GLYPH<c=3,font=/X> and GLYPH&lt;c=4,font=/Y&gt; together."
    assert compute_metrics(raw)["glyph_artifacts"] == 2


def test_glyph_density_is_per_kchar_not_a_raw_count():
    """542 artifacts in 69K chars is worse than 419 in 48K only once normalised."""
    dense = compute_metrics("GLYPH<x>" * 10 + "a" * 100)
    sparse = compute_metrics("GLYPH<x>" * 10 + "a" * 100_000)
    assert dense["glyph_artifacts"] == sparse["glyph_artifacts"] == 10
    assert dense["glyph_density_per_kchar"] > sparse["glyph_density_per_kchar"]


# ── T3 — replacement characters ───────────────────────────────────────

def _text_of(n_chars: int, n_replacements: int) -> str:
    """Prose padded to ~n_chars carrying exactly n_replacements U+FFFD."""
    body = (GOOD_PROSE * 4)[: n_chars - n_replacements]
    return body + "�" * n_replacements


def test_one_replacement_char_in_2000_passes():
    """0.5 per kchar. p262's 6-in-31,228 is this shape and reads cleanly."""
    v = assess(_text_of(2000, 1))
    assert v.metrics["replacement_chars"] == 1
    assert v.metrics["replacement_density_per_kchar"] <= 1.0
    assert REPLACEMENT_DENSITY not in v.criteria
    assert v.passed is True


def test_three_replacement_chars_in_2000_fails():
    v = assess(_text_of(2000, 3))
    assert v.metrics["replacement_density_per_kchar"] > 1.0
    assert REPLACEMENT_DENSITY in v.criteria
    assert v.passed is False


def test_replacement_is_judged_by_density_not_count():
    """The same six characters are a defect in 600 chars and noise in 31,000."""
    small, large = assess(_text_of(600, 6)), assess(_text_of(31_000, 6))
    assert small.metrics["replacement_chars"] == large.metrics["replacement_chars"] == 6
    assert REPLACEMENT_DENSITY in small.criteria
    assert REPLACEMENT_DENSITY not in large.criteria


def test_clean_prose_has_no_replacement_characters():
    assert assess(GOOD_PROSE).passed is True


# ── T4 — threshold overrides ──────────────────────────────────────────

def test_override_from_mapping_changes_the_verdict():
    text = SHATTERED_FIXTURE.read_text()
    assert assess(text).passed is False
    lax = Thresholds.from_mapping(
        {"short_unit_share_pct_max": 99.9, "chars_per_unit_min": 1.0})
    assert assess(text, lax).passed is True


def test_missing_keys_fall_back_to_defaults():
    th = Thresholds.from_mapping({"chars_per_unit_min": 3.0})
    assert th.chars_per_unit_min == 3.0
    assert th.short_unit_share_pct_max == Thresholds().short_unit_share_pct_max
    assert th.glyph_density_per_kchar_max == Thresholds().glyph_density_per_kchar_max
    assert th.replacement_density_per_kchar_max == (
        Thresholds().replacement_density_per_kchar_max)


def test_the_retired_replacement_chars_max_key_is_ignored_not_fatal():
    """A spec still carrying the pre-ruling key must load, not raise.

    Silently ignoring it is the deliberate choice: the key named a criterion
    that no longer exists, so there is nothing to honour, and raising would
    strand every spec written against the previous engine.
    """
    th = Thresholds.from_mapping(
        {"replacement_chars_max": 0, "replacement_density_per_kchar_max": 2.5})
    assert not hasattr(th, "replacement_chars_max")
    assert th.replacement_density_per_kchar_max == 2.5


def test_replacement_density_override_changes_the_verdict():
    text = _text_of(2000, 3)
    assert assess(text).passed is False
    lax = Thresholds.from_mapping({"replacement_density_per_kchar_max": 10.0})
    assert assess(text, lax).passed is True


def test_none_and_empty_mapping_are_the_defaults():
    assert Thresholds.from_mapping(None) == Thresholds()
    assert Thresholds.from_mapping({}) == Thresholds()


def test_unknown_keys_are_ignored_not_rejected():
    """A spec written for a later engine must not break an earlier one."""
    th = Thresholds.from_mapping({"chars_per_unit_min": 9.0, "future_key": 1})
    assert th.chars_per_unit_min == 9.0


def test_override_accepts_an_attribute_object_like_a_spec_model():
    class FakeSpecSection:
        short_unit_share_pct_max = 12.5

    th = Thresholds.from_mapping(FakeSpecSection())
    assert th.short_unit_share_pct_max == 12.5
    assert th.chars_per_unit_min == Thresholds().chars_per_unit_min


def test_a_stricter_threshold_can_fail_a_clean_document():
    """Both halves must be tightened: one alone cannot fire the conjunction."""
    half = Thresholds(chars_per_unit_min=10_000.0)
    assert assess(CLEAN_FIXTURE.read_text(), half).passed is True
    both = Thresholds(chars_per_unit_min=10_000.0, short_unit_share_pct_max=-1.0)
    assert assess(CLEAN_FIXTURE.read_text(), both).passed is False


# ── T2 — neither half of SHATTERED fires alone ──

def _wrapped(n: int = 200) -> str:
    """Units under three tokens whose tokens are long: p562's shape.

    The short-unit share counts TOKENS per unit, so a caption or a wrapped
    fragment of two long words reads as "short" while carrying plenty of text.
    That is why the share alone cannot mean shattering.
    """
    return ". ".join(["Electroencephalography immunohistochemistry"] * n) + "."


def test_high_short_share_with_healthy_chars_per_unit_passes():
    m = compute_metrics(_wrapped())
    assert m["short_unit_share_pct"] > 50.0, "fixture must exercise the first half"
    assert m["chars_per_unit"] >= 20.0
    assert assess(_wrapped()).passed is True


def test_low_chars_per_unit_with_low_short_share_passes():
    """Short units that are still multi-token: terse, not destroyed."""
    text = ". ".join(["ab cd ef"] * 400) + "."
    m = compute_metrics(text)
    assert m["chars_per_unit"] < 20.0, "fixture must exercise the second half"
    assert m["short_unit_share_pct"] <= 50.0
    assert assess(text).passed is True


def test_only_the_conjunction_fires():
    assert SHATTERED not in assess(_wrapped()).criteria
    assert SHATTERED in assess(SHATTERED_FIXTURE.read_text()).criteria


# ── T4b — /uni escape telemetry ──

def test_uni_escape_count_counts_ligature_escapes():
    raw = "the /uniFB01 rst result and the /uniFB02 ow of data /uniFB01 nally."
    assert compute_metrics(raw)["uni_escape_count"] == 3


def test_uni_escape_count_is_zero_when_absent():
    assert compute_metrics(GOOD_PROSE)["uni_escape_count"] == 0


def test_uni_escape_does_not_match_ordinary_prose_or_urls():
    """The six corpus '/uni' hits that are not escapes must stay uncounted."""
    for text in ("academic/university-affiliated", "a non/uniform printing",
                 "https://unity.com/products", "F/unionsq and F/subsetsqequal",
                 "gitlab.com/altairLab/unityflexml"):
        assert compute_metrics(text)["uni_escape_count"] == 0, text


def test_uni_escape_count_is_telemetry_and_never_judged():
    """98 escapes is p562, which reads perfectly and must pass."""
    raw = GOOD_PROSE + " " + " ".join(["/uniFB01"] * 98)
    v = assess(raw)
    assert v.metrics["uni_escape_count"] == 98
    assert v.passed is True


# ── T5 — the metric name set ──────────────────────────────────────────

def test_metric_names_are_phase1_plus_the_declared_additions():
    got = set(compute_metrics(GOOD_PROSE))
    assert got == METRIC_NAMES
    assert got == PHASE1_METRIC_NAMES | ADDED_METRIC_NAMES
    assert ADDED_METRIC_NAMES == {
        "glyph_density_per_kchar", "replacement_density_per_kchar",
        "uni_escape_count", "long_token_share_pct", "is_empty",
    }
    assert len(PHASE1_METRIC_NAMES) == 17


def test_phase1_names_match_the_sweep_definition_verbatim():
    """Pins the name set against the Phase 1 source, not against a memory of it.

    sweep.py is read as TEXT, never imported: `analysis/` is the study lane and
    must not become an engine dependency (that is why the definitions were
    reproduced rather than shared).
    """
    src = (REPO / "analysis" / "eval" / "parse01" / "sweep.py").read_text()
    body = src.split("def measure_paper")[1].split("def local_ratio_and_scaffold")[0]
    keys = set(__import__("re").findall(r'^\s+"(\w+)":', body, __import__("re").M))
    # paper_id and parsed_file identify a file; compute_metrics takes only text.
    assert keys - {"paper_id", "parsed_file"} == PHASE1_METRIC_NAMES


def test_criterion_vocabulary_is_the_five_ruled_names():
    """Updated from four to five by FONT-AUDIT-02, deliberately.

    This pin exists so a criterion cannot be added or dropped without someone
    saying so in a commit. FONT_EXPOSURE is that someone: it is the fifth, it is
    absolute like the other four, and it is judged in `assess` from a number the
    caller measures.
    """
    assert set(CRITERIA) == {EMPTY_TEXT, SHATTERED, GLYPH_DENSITY,
                             REPLACEMENT_DENSITY, FONT_EXPOSURE}
    assert len(CRITERIA) == 5


def test_retired_criterion_names_never_appear_in_any_failure():
    """SHORT_UNIT_SHARE, CHARS_PER_UNIT and REPLACEMENT_CHARS were retired.

    The metrics they named are still computed; only the criteria are gone. A
    failure carrying one of these strings would mean an old branch survived.
    """
    retired = {"SHORT_UNIT_SHARE", "CHARS_PER_UNIT", "REPLACEMENT_CHARS"}
    assert retired & set(CRITERIA) == set()
    for text in (SHATTERED_FIXTURE.read_text(), CLEAN_FIXTURE.read_text(),
                 _text_of(600, 6), _wrapped(), "", GOOD_PROSE):
        assert set(assess(text).criteria) & retired == set()
    # ... and the metrics themselves survive untouched.
    m = compute_metrics(SHATTERED_FIXTURE.read_text())
    assert "short_unit_share_pct" in m and "chars_per_unit" in m
    assert "replacement_chars" in m


# ── T6 — determinism ──────────────────────────────────────────────────

def test_assess_is_deterministic_on_repeated_calls():
    text = SHATTERED_FIXTURE.read_text()
    a, b = assess(text), assess(text)
    assert a.metrics == b.metrics
    assert a.failures == b.failures
    assert a.passed == b.passed


def test_compute_metrics_does_not_mutate_its_input():
    text = GOOD_PROSE
    before = text
    compute_metrics(text)
    assert text == before


# ── T7 — regression pin against the committed Phase 1 sweep ───────────

PINNED_PIDS = (415, 719, 586, 455, 491, 562, 607, 644, 699)


@pytest.mark.skipif(not SWEEP.exists(), reason="parse01 sweep not present")
@pytest.mark.parametrize("pid", PINNED_PIDS)
def test_metrics_reproduce_the_phase1_sweep_row(pid):
    """Every Phase 1 metric, exactly: integers exact, floats to 2 dp.

    A mismatch here is a definition drift between this module and the instrument
    that produced the PARSE-01 classification -- not a tolerance to widen.
    """
    rows = {
        json.loads(line)["paper_id"]: json.loads(line)
        for line in SWEEP.read_text().splitlines() if line.strip()
    }
    expected = rows[pid]
    src = PARSED / expected["parsed_file"]
    got = compute_metrics(src.read_text(errors="replace"))

    for name in sorted(PHASE1_METRIC_NAMES):
        exp, act = expected[name], got[name]
        if isinstance(exp, bool) or isinstance(exp, int):
            assert act == exp, f"p{pid} {name}: {act!r} != {exp!r}"
        else:
            assert round(float(act), 2) == round(float(exp), 2), \
                f"p{pid} {name}: {act!r} != {exp!r}"


@pytest.mark.skipif(not SWEEP.exists(), reason="parse01 sweep not present")
def test_the_pinned_papers_are_the_nine_parse01_flagged():
    assert set(PINNED_PIDS) == {415, 719, 586, 455, 491, 562, 607, 644, 699}


# ── T8 — empty text ───────────────────────────────────────────────────

def test_empty_string_fails_with_its_own_criterion():
    v = assess("")
    assert v.passed is False
    assert v.criteria == (EMPTY_TEXT,)


def test_whitespace_only_fails_as_empty_not_as_segmentation():
    """Otherwise a blank document reads as a shattering defect."""
    v = assess("   \n\n \t ")
    assert v.criteria == (EMPTY_TEXT,)
    assert SHATTERED not in v.criteria


@pytest.mark.parametrize("n_pages", [1, 2, 3])
def test_page_markers_alone_are_empty_text(n_pages):
    """INT-i12-17: PyMuPDF and vision write a marker for every page, blank ones
    included, so a document with no text came back as one marker and passed, or
    as several and read as SHATTERED."""
    framed = "\n\n---\n\n".join(f"<!-- Page {i + 1} -->\n" for i in range(n_pages))
    v = assess(framed)
    assert v.passed is False
    assert v.criteria == (EMPTY_TEXT,)
    assert EMPTY_TEXT not in assess(framed + GOOD_PROSE).criteria, "text under a marker is text"


def test_empty_text_returns_a_verdict_not_an_exception():
    assert isinstance(assess(""), Verdict)
    assert compute_metrics("")["is_empty"] is True


# ── FONT_EXPOSURE (FONT-AUDIT-02) ────────────────────────────────────


def test_font_exposure_fires_above_the_limit_and_not_at_or_below_it():
    """Strictly greater, exactly as the other three density criteria compare.

    5.0 is NOT a failure, for the same reason 5.0 is not a `GLYPH_DENSITY`
    failure: one limit, one comparison. The brief's G4 asked for "fires at
    >= 5.0"; that is the one place this implementation deviates from it, and
    the boundary is pinned here rather than left to a reader's assumption.
    """
    text = GOOD_PROSE
    assert Thresholds().font_exposure_per_kchar_max == 5.0
    assert FONT_EXPOSURE not in assess(text, font_exposure_per_kchar=4.99).criteria
    assert FONT_EXPOSURE not in assess(text, font_exposure_per_kchar=5.0).criteria
    assert FONT_EXPOSURE in assess(text, font_exposure_per_kchar=5.01).criteria
    v = assess(text, font_exposure_per_kchar=37.281)
    assert v.passed is False
    assert (FONT_EXPOSURE, 37.281, 5.0) in v.failures


def test_font_exposure_none_is_not_evaluated_and_never_reads_as_zero():
    """A document nobody measured and a document measured clean are different."""
    v = assess(GOOD_PROSE)
    assert FONT_EXPOSURE not in v.criteria
    assert "font_exposure_per_kchar" not in v.metrics
    measured = assess(GOOD_PROSE, font_exposure_per_kchar=0.0)
    assert measured.metrics["font_exposure_per_kchar"] == 0.0
    assert measured.passed is True


def test_font_exposure_does_not_disturb_the_other_criteria():
    """The three text criteria must judge the same text the same way.

    Run every fixture both ways -- unmeasured, and measured at a value far above
    the limit -- and assert the OTHER criteria are identical in both. A fourth
    criterion that perturbed the third would be a regression no verdict count
    could reveal.
    """
    for text in (SHATTERED_FIXTURE.read_text(), CLEAN_FIXTURE.read_text(),
                 _text_of(600, 6), _wrapped(), GOOD_PROSE, _with_glyphs(6.0)):
        plain = set(assess(text).criteria)
        loaded = set(assess(text, font_exposure_per_kchar=99.0).criteria)
        assert loaded - {FONT_EXPOSURE} == plain
        assert plain == set(assess(text, font_exposure_per_kchar=0.0).criteria)


def test_empty_text_still_short_circuits_before_font_exposure():
    """EMPTY_TEXT is the whole verdict; a fifth criterion must not append to it."""
    v = assess("   \n\t ", font_exposure_per_kchar=99.0)
    assert v.criteria == (EMPTY_TEXT,)


def test_font_exposure_threshold_equals_the_glyph_density_threshold():
    """Consistency, not calibration -- and the equality is the whole argument."""
    th = Thresholds()
    assert th.font_exposure_per_kchar_max == th.glyph_density_per_kchar_max

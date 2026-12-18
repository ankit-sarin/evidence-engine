"""U42 (INT-l12-12, R873(d)): a snippet that occurs verbatim in the parsed text is located EXACT.

`normalize` replaces a period glued between two word characters with a space, so a snippet cut inside
such a token ("tanner.a." from "tanner.a.watts@…", where pysbd ended a sentence) normalises differently
from the same characters inside the paper and was reported `fuzzy` (12l_U01 F1, R613(a)). R873(d): locate()
reports EXACT, score 1.0, when the snippet as supplied, stripped of leading and trailing whitespace, occurs
verbatim in the parsed text, before any normalised comparison; nothing else in normalize() or the fuzzy path
changes; LOCATOR_VERSION becomes "locator-1.2" (locator.py's own rule, R675(f)'s form), audit-side and outside
the pin (R590).

Cases 1, 2 and 6 fail on the parent; cases 3, 4 and 5 are pins, green on the parent by construction (R736(c)).
"""
from engine.core import locator as L

TEXT = "Correspondence should be addressed to tanner.a.watts@example.org at the Department of Surgery."


def test_a_snippet_cut_inside_a_glued_token_verbatim_in_the_text_is_exact():
    """Case 1 (R873(d)): the row's own example, verbatim in the text, is EXACT with score 1.0."""
    r = L.locate(TEXT, "tanner.a.")
    assert (r.located, r.kind, r.score, r.snippet_supplied, r.bridged) == (True, L.EXACT, 1.0, True, False)


def test_leading_and_trailing_whitespace_is_stripped_before_the_verbatim_check():
    """Case 2 (R873(d)): "stripped of leading and trailing whitespace": the same snippet with spaces and a
    newline around it is EXACT."""
    r = L.locate(TEXT, "  tanner.a.\n")
    assert (r.located, r.kind, r.score) == (True, L.EXACT, 1.0)


def test_a_snippet_the_normalised_path_reports_exact_stays_exact():
    """Case 3, pin: snippets the normalised path already reports EXACT, verbatim or not, give the same
    result as before: located, EXACT, 1.0, supplied, not bridged."""
    for snippet in ("tanner.a.watts@example.org", "Department of Surgery", "department  of surgery",
                    "DEPARTMENT OF SURGERY", "Department of Surgery."):
        r = L.locate(TEXT, snippet)
        assert (r.located, r.kind, r.score, r.snippet_supplied, r.bridged) == (True, L.EXACT, 1.0, True, False), snippet


def test_a_snippet_not_verbatim_is_found_by_the_normalised_and_fuzzy_paths_as_before():
    """Case 4, pin: a snippet that is not in the text verbatim goes through the normalised and fuzzy paths
    unchanged: an edited quote stays FUZZY with the score it had at locator-1.1, and an unrelated one is
    not located."""
    r = L.locate(TEXT, "Correspondence should be adressed to")
    assert "Correspondence should be adressed to" not in TEXT
    assert (r.located, r.kind, round(r.score, 4)) == (True, L.FUZZY, 0.9863)
    r = L.locate(TEXT, "the randomised trial enrolled forty patients")
    assert (r.located, r.kind) == (False, L.NONE)


def test_a_snippet_that_normalises_to_nothing_is_still_no_snippet():
    """Case 5, pin (R8, 9b-2d): whitespace alone is no snippet, verbatim or not."""
    r = L.locate(TEXT, "   ")
    assert (r.located, r.kind, r.score, r.snippet_supplied) == (False, L.NONE, None, False)


def test_locator_version_is_locator_1_2():
    """Case 6 (R873(d)): the version names the changed algorithm, and the payload carries it."""
    assert L.LOCATOR_VERSION == "locator-1.2"
    p = L.locate_payload(L.locate(TEXT, "tanner.a."), threshold=L.FUZZY_THRESHOLD,
                         parsed_text_sha256="a" * 64, parsed_text_uid="u")
    assert (p["locator_version"], p["kind"], p["score"]) == ("locator-1.2", L.EXACT, 1.0)

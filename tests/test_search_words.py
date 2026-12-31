"""The words a search box asks for (``shared.search_words``)."""

from __future__ import annotations

import pytest

from shared.search_words import like_literal, search_words


@pytest.mark.parametrize(
    ("typed", "words"),
    [
        ("invoice export", ["invoice", "export"]),
        ("  invoice \n export\t", ["invoice", "export"]),
        # The first spelling is kept; case makes no second word.
        ("Invoice invoice INVOICE", ["Invoice"]),
        ('"monthly invoice" export', ["monthly invoice", "export"]),
        ('"monthly   invoice"', ["monthly invoice"]),
        # What a phone types.
        ("„offene Rechnung“ Mai", ["offene Rechnung", "Mai"]),
        ("“open invoice”", ["open invoice"]),
        # A phrase still being typed is searched word by word.
        ('"monthly inv', ["monthly", "inv"]),
        ('export "', ["export"]),
        ('""', ['""']),
        ('" "', ['" "']),
        # Ordinary text, not a pattern and not an operator.
        (
            "100% my_file c:\\temp C++ -x *",
            ["100%", "my_file", "c:\\temp", "C++", "-x", "*"],
        ),
        ("KI", ["KI"]),
        ("", []),
        (" \n ", []),
        # Neither may reach PostgreSQL's text type.
        ("a\x00b", ["a", "b"]),
        ("a\ud800b", ["ab"]),
        ("\x00", []),
        # A decomposed umlaut (macOS file names) is the composed one.
        ("u\u0308ber", ["über"]),
    ],
)
def test_the_words_of_what_was_typed(typed, words):
    assert search_words(typed) == words


def test_a_word_means_itself_in_a_like_pattern():
    assert like_literal(r"100%_c:\t") == r"100\%\_c:\\t"
    assert like_literal("plain") == "plain"

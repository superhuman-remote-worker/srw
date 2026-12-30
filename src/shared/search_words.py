"""What a person typed into a search box, as the words to look for.

One rule for the session search and the jobs search: every word must occur,
in any order; text in quotation marks is one phrase; everything else is
ordinary text, so ``%``, ``_`` and ``C++`` mean themselves.
"""

from __future__ import annotations

import re
import unicodedata

#: The longest text a search takes, in characters.
MAX_SEARCH_CHARS = 200

# Straight and typographic quotation marks: a phone types „…“ or “…”.
_QUOTES = '"“”„'
_TOKEN = re.compile(f"[{_QUOTES}]([^{_QUOTES}]*)[{_QUOTES}]|([^\\s{_QUOTES}]+)")


def search_words(text: str) -> list[str]:
    """The words and phrases of ``text``, each once, as they were typed.

    Case is kept (the database folds it) and decides nothing: ``Invoice
    invoice`` is one word. A quotation mark without its partner is left out,
    so a phrase still being typed is searched word by word. Text of nothing
    but quotation marks is searched as it is. Empty only for blank text.
    """
    # PostgreSQL's text type holds neither a NUL nor half a surrogate pair.
    text = text.replace("\x00", " ").encode("utf-8", "ignore").decode("utf-8")
    text = unicodedata.normalize("NFC", text)
    words: dict[str, str] = {}
    for match in _TOKEN.finditer(text):
        word = " ".join((match.group(1) or match.group(2) or "").split())
        if word:
            words.setdefault(word.lower(), word)
    if not words and text.strip():
        return [text.strip()]
    return list(words.values())


def like_literal(word: str) -> str:
    """``word`` with the wildcards of ``LIKE`` escaped (``\\`` is the default
    escape character)."""
    return word.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


__all__ = ["MAX_SEARCH_CHARS", "like_literal", "search_words"]

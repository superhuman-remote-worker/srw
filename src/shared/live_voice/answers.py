"""Which prepared answer belongs to what a caller said; browser_live_talk.md §4.11 step 3.

A talk or a test that only tries a voice out has no job behind it. Whoever plays
the job, the voice gateway or SRW, chooses its answers with these functions, and
the gateway's rules look for words with them too.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from functools import lru_cache

from shared.live_voice.tryout import DEFAULT_ANSWER


@lru_cache(maxsize=2048)
def _pattern(word: str) -> re.Pattern | None:
    """``word`` wherever it stands, also inside a longer one, whatever case,
    spaces and punctuation are around its characters. A number of one or two
    digits must stand alone: "10" is not in "110"."""
    word = word.lower()
    characters = re.findall(r"\w", word)
    if not characters:
        return None  # nothing to look for: an empty word would be in every text
    first, last = re.match(r"\W*(\d*)", word)[1], re.search(r"(\d*)\W*$", word)[1]
    return re.compile(
        (r"(?<!\d)" if 0 < len(first) <= 2 else "")
        + r"\W*".join(map(re.escape, characters))
        + (r"(?!\d)" if 0 < len(last) <= 2 else "")
    )


def says(text: str, word: str) -> bool:
    """Whether ``word`` is in the text; ``a|b`` for either."""
    text = text.lower()
    patterns = map(_pattern, word.split("|"))
    return any(pattern is not None and pattern.search(text) for pattern in patterns)


def matches(text: str, words: Iterable[str]) -> bool:
    """Whether every one of the words is in the text."""
    return all(says(text, word) for word in words)


def match_answer(
    answers: Sequence[Mapping],
    heard: str,
    used: set[int] | None = None,
    default: str | None = None,
) -> tuple[int, Mapping] | None:
    """The first prepared answer whose ``keywords`` all appear in what the
    caller said (none match anything); entries in ``used`` are skipped;
    ``default`` (index -1) when none matches."""
    for index, entry in enumerate(answers):
        if used is not None and index in used:
            continue
        if matches(heard, entry.get("keywords") or ()):
            return index, entry
    if default:
        return -1, {"answer": default}
    return None


def prepared(script: Mapping, heard: str, language: str) -> str:
    """What comes back for a request with these words."""
    default = script.get("answer") or DEFAULT_ANSWER[language]
    return match_answer(script.get("answers") or (), heard, default=default)[1][
        "answer"
    ]


__all__ = ["match_answer", "matches", "prepared", "says"]

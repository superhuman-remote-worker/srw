"""A reply that promises to check; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

With a call of ``delegate`` the voice says that it is checking. A small model
sometimes says it and leaves the call out (Gemma 4 12B: 5 of 24 requests, and
more words in the prompt did not help): for the caller a promise, then silence.
The engine then makes the call itself, and a test in text judges such a reply
with the same functions.

What counts is the wording, never the meaning: the reply ends with one of the
sentences the voice was given, or with several of them, in the same words, so
the promise is what the caller hears last. Case and punctuation do not count.
Everything else stands as the model said it: an answer or a question after the
sentence, or a sentence that only means the same.

This module imports nothing heavy.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping

from voice_gateway.engines.cascade.settings import CascadeSettings

#: What a holding sentence says: that the voice checks, or that it asks for a
#: person.
CHECKING, PERSON = "checking", "person"
#: The request of a caller who wants a person: their words alone may not say it
#: ("Yes, please.").
_WANTS_PERSON = {
    "de": "Möchte mit einem Menschen sprechen: ",
    "en": "Wants to speak to a person: ",
}


def only_holding(text: str, settings: CascadeSettings) -> str | None:
    """The kind of holding sentence ``text`` is, None when it is anything else."""
    kind, before = _promise(text, settings)
    return None if before else kind


def forgotten_request(
    said: str, messages: Iterable, settings: CascadeSettings
) -> str | None:
    """The request of a handover the model forgot: ``said`` is its whole reply
    without a call, ``messages`` the conversation it replied to. None when it
    forgot nothing."""
    kind, _ = _promise(said, settings)
    words = _last_words(messages) if kind else ""
    if not words:
        return None
    return (_WANTS_PERSON[settings.language] if kind == PERSON else "") + words


def _last_words(messages: Iterable) -> str:
    """What the caller said since the voice last spoke."""
    said: list[str] = []
    for message in reversed(list(messages)):
        role = message.get("role") if isinstance(message, Mapping) else None
        if role in ("assistant", "tool"):
            break
        if role == "user" and isinstance(message.get("content"), str):
            said.insert(0, message["content"].strip())
    return " ".join(filter(None, said))


def _promise(text: str, settings: CascadeSettings) -> tuple[str | None, bool]:
    """The kind of the holding sentences ``text`` ends with, if any, and
    whether something stands before them."""
    known = {_words(p): PERSON for p in settings.person_phrases}
    # A sentence set for both says no more than that it checks.
    known |= {
        _words(p): CHECKING for p in (*settings.checking_phrases, settings.filler)
    }
    known.pop((), None)
    longest_first = sorted(known, key=len, reverse=True)
    left, begins, kinds = _words(text), _beginnings(text), set()
    while left:
        phrase = next(
            (
                p
                for p in longest_first
                if left[-len(p) :] == p and len(left) - len(p) in begins
            ),
            None,
        )
        if phrase is None:
            break
        kinds.add(known[phrase])
        left = left[: -len(phrase)]
    kind = next((kind for kind in (PERSON, CHECKING) if kind in kinds), None)
    return kind, bool(left)


_WORD = re.compile(r"\w+(?:['’]\w+)*")


def _words(text: str) -> tuple[str, ...]:
    return tuple(w.lower().replace("’", "'") for w in _WORD.findall(text))


def _beginnings(text: str) -> set[int]:
    """Which words begin a part of ``text``: the first, and each one after a
    punctuation mark ("Das mache ich gern." does not end with "Gern.")."""
    begins, end = {0}, 0
    for number, word in enumerate(_WORD.finditer(text)):
        if text[end : word.start()].strip():
            begins.add(number)
        end = word.end()
    return begins

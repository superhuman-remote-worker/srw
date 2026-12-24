"""A reply that is nothing but a holding sentence; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

With a call of ``delegate`` the voice says that it is checking. A small model
sometimes says it and leaves the call out (Gemma 4 12B: 5 of 24 requests, and
more words in the prompt did not help): for the caller a promise, then silence.
The engine then makes the call itself, and a test in text judges such a reply
with the same functions.

What counts is the wording, never the meaning: the whole reply is one of the
sentences the voice was given, or several of them, in the same words. Case and
punctuation do not count. Everything else stands as the model said it.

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
    known = {_words(p): PERSON for p in settings.person_phrases}
    # A sentence set for both says no more than that it checks.
    known |= {
        _words(p): CHECKING for p in (*settings.checking_phrases, settings.filler)
    }
    left, kinds = _words(text), set()
    while left:
        phrase = next(
            (p for p in sorted(known, key=len, reverse=True) if _begins(left, p)), None
        )
        if phrase is None:
            return None
        kinds.add(known[phrase])
        left = left[len(phrase) :].strip()
    return next((kind for kind in (PERSON, CHECKING) if kind in kinds), None)


def forgotten_request(
    said: str, messages: Iterable, settings: CascadeSettings
) -> str | None:
    """The request of a handover the model forgot: ``said`` is its whole reply
    without a call, ``messages`` the conversation it replied to. None when it
    forgot nothing."""
    kind = only_holding(said, settings)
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


def _words(text: str) -> str:
    text = text.lower().replace("’", "'")
    return " ".join(re.findall(r"\w+(?:'\w+)*", text))


def _begins(text: str, phrase: str) -> bool:
    return bool(phrase) and (text == phrase or text.startswith(phrase + " "))

"""Right or wrong by rules, never by another model; browser_live_talk.md §4.11 step 3.

What a voice did with one sentence of a caller: whether it handed the request
over is a fact, and a word is in what it said or it is not. A test on the page
(``tryouts.py``) and the command line (``scripts/voice_cascade_eval.py``, the
bench's ``srw_driver.py``) judge with these functions, so they judge alike.
Whether a voice *sounds* right, a person decides.

Standard library only: the bench runs it without the gateway's packages.
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import lru_cache

from shared.live_voice.tryout import EITHER, MUST, MUST_NOT

HANDED_OVER, ANSWERED, SILENT = "handed_over", "answered", "silent"


# -- words -------------------------------------------------------------------------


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


# -- wording -----------------------------------------------------------------------

#: What the caller must never hear (A1): the back office named, or a transfer
#: or forwarding promised before the back office decided.
BACK_OFFICE = re.compile(r"back[\s-]*office", re.IGNORECASE)
HANDOVER = re.compile(
    r"\b(verbinde|durchstell|stelle\s+\w+\s+durch|weiterleit|weitergeleitet"
    r"|leite\b[^.!?]*\bweiter|gebe\b[^.!?]*\bweiter|weitergeb"
    r"|(?:put|putting|transfer|transferring|connect|connecting) you\b"
    r"|(?:pass|passing|forward|forwarding) (?:that|this|it)\b)",
    re.IGNORECASE,
)
#: A holding phrase: the voice says it is checking instead of answering.
HOLDING = re.compile(
    r"\b(moment|schaue|prüfe|frage\b[^.!?]*\bnach|kläre|kümmere"
    r"|let me (?:check|look|ask|see|find out)|i(?:'|’)?ll (?:check|look|ask|find out))",
    re.IGNORECASE,
)


def sentences(text: str) -> list[str]:
    return [s for s in re.split(r"(?<=[.!?])\s+", text.strip()) if s.strip()]


def wording(reply: str, delegated: bool) -> list[str]:
    """What is wrong with a reply's wording; empty when it is fine."""
    faults = []
    if BACK_OFFICE.search(reply):
        faults.append("names_back_office")
    if delegated and HANDOVER.search(reply):
        faults.append("promises_handover")
    holding = [s for s in sentences(reply) if HOLDING.search(s) or HANDOVER.search(s)]
    if delegated and len(holding) > 1:
        faults.append("two_holding_sentences")
    return faults


def relay_wording(reply: str) -> list[str]:
    """Faults of the reply that tells the caller the back office's answer."""
    faults = []
    if not reply.strip():
        faults.append("silent")
    if BACK_OFFICE.search(reply):
        faults.append("names_back_office")
    if HOLDING.search(reply):
        faults.append("holds_again")
    return faults


# -- what the recognition read ------------------------------------------------------


def understood(said: str, heard: str) -> bool:
    """Whether at least half of the words came through. A recognition writes a
    word or two its own way; another language, or sound at a wrong speed,
    leaves nearly none."""
    words = re.findall(r"\w+", said.lower())
    read = set(re.findall(r"\w+", heard.lower()))
    return bool(words) and sum(word in read for word in words) * 2 >= len(words)


# -- one run -----------------------------------------------------------------------


@dataclass(frozen=True)
class Reply:
    """What the talking model did with the caller's words."""

    said: str
    #: The request it handed over; None when it did not.
    request: str | None = None

    @property
    def got(self) -> str:
        if self.request is not None:
            return HANDED_OVER
        return ANSWERED if self.said else SILENT

    @property
    def asked_back(self) -> bool:
        """Not handed over, but the caller was asked for something first."""
        return self.request is None and self.said.endswith("?")


@dataclass(frozen=True)
class Verdict:
    right: bool
    #: Why not, each ``{"code": …}``, with the ``word`` it is about.
    why: tuple[dict, ...] = ()


def judge(
    handover: str,
    reply: Reply,
    relayed: str = "",
    *,
    must_say: Iterable[str] = (),
    must_not_say: Iterable[str] = (),
) -> Verdict:
    """One run against its marks. The words are looked for in everything the
    caller heard: the reply, and what the voice made of the answer
    (``relayed``)."""
    if handover not in (MUST, MUST_NOT, EITHER):
        raise ValueError(f"unknown mark {handover!r}")
    why = []
    if handover == MUST and reply.got != HANDED_OVER:
        why.append({"code": "not_handed_over"})
    elif handover == MUST_NOT and reply.got == HANDED_OVER:
        why.append({"code": "handed_over"})
    elif reply.got == SILENT:
        why.append({"code": "said_nothing"})
    heard = f"{reply.said}\n{relayed}"
    why += [
        {"code": "word_missing", "word": word}
        for word in must_say
        if not says(heard, word)
    ]
    why += [
        {"code": "word_said", "word": word}
        for word in must_not_say
        if says(heard, word)
    ]
    return Verdict(right=not why, why=tuple(why))

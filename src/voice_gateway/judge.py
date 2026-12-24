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
from collections.abc import Iterable
from dataclasses import dataclass

from shared.live_voice.answers import says
from shared.live_voice.tryout import EITHER, MUST, MUST_NOT

HANDED_OVER, ANSWERED, SILENT = "handed_over", "answered", "silent"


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


def _without(own: Iterable[str], text: str) -> tuple[str, int]:
    """``text`` without the sentences in ``own``, and how many of them it had."""
    text, had = text.strip(), 0
    for sentence in sorted(own, key=len, reverse=True):
        words = r"\W+".join(map(re.escape, re.findall(r"\w+", sentence)))
        if words:
            whole = rf"(?:^|(?<=[^\w\s]\s)){words}\s*(?:[.!?…]+|$)"
            text, found = re.subn(whole, " ", text, flags=re.IGNORECASE)
            had += found
    return text, had


def wording(reply: str, delegated: bool, own: Iterable[str] = ()) -> list[str]:
    """What is wrong with a reply's wording; empty when it is fine. ``own``: the
    sentences the voice was given to say while it checks, which no pattern
    knows. Each is one holding sentence."""
    rest, holding = _without(own, reply)
    holding += sum(
        bool(HOLDING.search(s) or HANDOVER.search(s)) for s in sentences(rest)
    )
    faults = []
    if BACK_OFFICE.search(reply):
        faults.append("names_back_office")
    if delegated and HANDOVER.search(reply):
        faults.append("promises_handover")
    if delegated and holding > 1:
        faults.append("two_holding_sentences")
    return faults


def relay_wording(reply: str, own: Iterable[str] = ()) -> list[str]:
    """Faults of the reply that tells the caller the back office's answer."""
    rest, holding = _without(own, reply)
    faults = []
    if not reply.strip():
        faults.append("silent")
    if BACK_OFFICE.search(reply):
        faults.append("names_back_office")
    if holding or HOLDING.search(rest):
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
    #: It only said that it was checking, and the engine handed the caller's
    #: words over for it.
    repaired: bool = False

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

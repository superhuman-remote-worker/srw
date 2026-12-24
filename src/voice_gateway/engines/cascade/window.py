"""A talk longer than the talking model's window; browser_live_talk.md §4.11.

A server refuses a request that does not fit, or cuts it off where the
instructions stand. So the oldest turns go before that happens, several at
once: after a cut the server reads the whole prompt again, which its cache
otherwise saves. What stays are the instructions (they are no part of the
conversation), a request whose answer is still due, the back office's notes
for later as long as they fit, and the last turn.

Only the server can count its tokens. ``Window`` starts from the usual number
of characters per token and takes the server's own count from then on.
"""

from __future__ import annotations

import json
from collections.abc import Collection

from shared.live_voice.engine import CHARS_PER_TOKEN
from voice_gateway.engines.cascade.prompt import FOR_LATER

#: Part of the window that is used: the estimate has an error, and the server
#: adds the marks of its chat template.
USED = 0.95
#: Part of its room that the conversation keeps after a cut.
KEPT = 0.6


def characters(value: object) -> int:
    """Characters of a message, or of several, as they are sent."""
    return len(json.dumps(value, ensure_ascii=False, default=str))


class Window:
    """What fits into ``tokens`` beside an answer of ``answer`` tokens."""

    def __init__(self, tokens: int, answer: int):
        self._tokens = (tokens - answer) * USED
        self._chars_per_token = CHARS_PER_TOKEN

    def counted(self, chars: int, tokens: int | None) -> None:
        """The server read ``chars`` as ``tokens``. A number no text can have
        is not believed (some servers leave out what they had cached)."""
        if tokens and 1 <= chars / tokens <= 8:
            self._chars_per_token = chars / tokens

    def cut(
        self, messages: list, fixed: int, open_calls: Collection[str]
    ) -> list | None:
        """The messages without the oldest turns; None while all of them fit
        beside ``fixed`` characters of instructions and tools."""
        room = self._tokens * self._chars_per_token - fixed
        left = characters(messages)
        if left <= room:
            return None
        turns = _turns(messages)
        for keep in (_for_later, lambda message: False):
            for index, turn in enumerate(turns[:-1]):
                if left <= room * KEPT:
                    break
                if not _waits(turn, open_calls):
                    turns[index] = [message for message in turn if keep(message)]
                    left -= characters(turn) - characters(turns[index])
        return [message for turn in turns for message in turn]


def _turns(messages: list) -> list[list]:
    """Stretches that belong together: each begins where the caller or the
    back office says something."""
    turns: list[list] = [[]]
    for message in messages:
        if _get(message, "role") in {"user", "developer"} and turns[-1]:
            turns.append([])
        turns[-1].append(message)
    return turns


def _get(message: object, key: str):
    return message.get(key) if isinstance(message, dict) else None


def _waits(turn: list, open_calls: Collection[str]) -> bool:
    """Whether it holds a call the back office still works on."""
    return any(
        call.get("id") in open_calls
        for message in turn
        for call in _get(message, "tool_calls") or ()
    )


def _for_later(message: object) -> bool:
    content = _get(message, "content")
    return (
        _get(message, "role") == "developer"
        and isinstance(content, str)
        and content.startswith(FOR_LATER)
    )

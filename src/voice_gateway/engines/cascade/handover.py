"""What goes on when another voice takes over a talk; browser_live_talk.md §4.11
"When a voice fails".

The next voice gets the conversation as the caller heard it. A request that is
still with the back office leaves its ``delegate`` call behind, which has no
result yet and belongs to the first voice's pipeline: it goes over as a note,
and its answer comes as one. An answered request stays as it is.
"""

from __future__ import annotations

import json
from collections.abc import Collection, Mapping
from dataclasses import dataclass, field

from pipecat.frames.frames import Frame
from pipecat.processors.aggregators import async_tool_messages

from voice_gateway.engines.cascade.prompt import BROKE_OFF, FOR_LATER, STILL_OPEN

#: What the next voice does first by itself, beside what is ``held``.
REPLY = "reply"
FILLER = "filler"

_UNKNOWN = "the caller's last request"


@dataclass
class Handover:
    #: The conversation as the caller heard it.
    messages: list = field(default_factory=list)
    #: Ids of the requests still with the back office, oldest first.
    open_requests: list[str] = field(default_factory=list)
    #: What the voice still has to say on its own, in order.
    held: list[list[Frame]] = field(default_factory=list)
    #: The caller's last words were not transcribed: ask for them again.
    lost_words: bool = False
    #: ``REPLY`` when somebody waits for one, ``FILLER`` when a request went out
    #: and the caller has not heard that it did.
    due: str | None = None
    #: Whether the greeting is still to come.
    opening: bool = True
    #: How often the caller was put off so far (``CascadeEngine._holds`` …).
    holds: int = 0
    call_holds: int = 0
    longer_said: bool = False
    status: str | None = None


def carried(
    messages: list, open_calls: Mapping[str, str | None], refused: Collection[str]
) -> list:
    """The conversation without the calls the next voice cannot use.

    ``open_calls`` are those without an answer, each with the holding sentence
    the caller heard for it if the conversation lacks it. ``refused`` are the
    calls that never went out: a voice that sees them repeats them."""
    out, seen = [], set()
    for message in messages:
        calls = message.get("tool_calls") if isinstance(message, dict) else None
        if not calls:
            if _call_of(message) not in {*open_calls, *refused}:
                out.append(message)
            continue
        kept = [c for c in calls if c.get("id") not in {*open_calls, *refused}]
        if kept or message.get("content"):
            rest = {k: v for k, v in message.items() if k != "tool_calls"}
            out.append({**rest, "tool_calls": kept} if kept else rest)
        for call in calls:
            if call.get("id") in open_calls:
                seen.add(call["id"])
                out += _still_open(_request(call), open_calls[call["id"]])
    for call_id, heard in open_calls.items():
        if call_id not in seen:  # it failed before the call was written down
            out += _still_open(_UNKNOWN, heard)
    return out


def _still_open(request: str, heard: str | None) -> list[dict]:
    said = [{"role": "assistant", "content": heard}] if heard else []
    return [_note(STILL_OPEN + request), *said]


def finish(messages: list, broke_off: bool) -> tuple[list, str | None]:
    """The conversation and what is due in it: whatever came after the last
    words the caller heard is unanswered. ``broke_off`` says that those words
    were not the whole reply."""
    open_request = False
    for message in reversed(messages):
        role = message.get("role") if isinstance(message, dict) else None
        content = message.get("content") if isinstance(message, dict) else None
        text = content if isinstance(content, str) else ""
        if role == "assistant" and text.strip():
            if broke_off:
                return [*messages, _note(BROKE_OFF)], REPLY
            return messages, None
        if role == "user":
            return messages, FILLER if open_request else REPLY
        if role == "tool" and not _runs(message):
            return messages, REPLY
        if role == "developer":
            if text.startswith(STILL_OPEN):
                open_request = True
            elif not text.startswith(FOR_LATER):
                return messages, REPLY
    return messages, None


def _note(text: str) -> dict:
    return {"role": "developer", "content": text}


def _call_of(message) -> str | None:
    """The call a message belongs to: its result, or news about it."""
    if not isinstance(message, dict):
        return None
    if message.get("role") == "tool":
        return message.get("tool_call_id")
    if not isinstance(message.get("content"), str):
        return None
    payload = async_tool_messages.parse_message(message)
    return payload.tool_call_id if payload is not None else None


def _runs(message: dict) -> bool:
    if not isinstance(message.get("content"), str):
        return False
    payload = async_tool_messages.parse_message(message)
    return payload is not None and payload.kind == "started"


def _request(call: Mapping) -> str:
    try:
        arguments = json.loads(call["function"]["arguments"])
        return str(arguments["request"])
    except (KeyError, TypeError, ValueError):
        return _UNKNOWN

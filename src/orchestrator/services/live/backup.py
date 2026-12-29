"""The voice that goes on when a talk's own fails; browser_live_talk.md §4.11
"When a voice fails".

An admin sets one backup voice for the installation (``line_voices.BACKUP``). It
speaks with its own "How this voice speaks" and the same texts of the job, so its
prompt is made from what the job froze (:func:`with_voice`).

It takes over at one of two moments:

- **before the greeting**: SRW cannot use the voice, or its engine does not take
  the talk. The admission then hands the talk over with the backup;
- **in the talk**, at SRW's voice gateway: the gateway holds both voices and says
  so with an ``error`` of the code ``voice_switched``, which the line's pod writes
  into the journal (:func:`switched_in_talk`).

Either way the talk's record gets ``metadata.backup`` (the call card and Admin →
Defaults read it) and its job a note. A backup that fails too, or none, ends the
talk and fails the job.
"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Mapping

from orchestrator.services.live.instructions import (
    LiveVoice,
    is_gpt_live,
    live_timezone,
    talk_model,
)
from shared.live_voice import VOICE_SWITCHED
from shared.runtime.live.contract import refused_as_busy, split_refusal
from shared.runtime.live.live_block import Voice, find_live_entry, set_voice


def with_voice(agent: Mapping[str, Any], voice: Voice) -> Mapping[str, Any]:
    """A job's configuration as if it had this voice. One without a live entry
    stays as it is: it can hold no talk, whoever speaks."""
    found = find_live_entry(agent)
    if found is None:
        return agent
    name, entry = found
    block = agent["subagents"]
    roster = {**block["roster"], name: set_voice(entry, voice)}
    return {**agent, "subagents": {**block, "roster": roster}}


def same_voice(
    line_model: str, one: LiveVoice, other: LiveVoice, *, from_page: bool = False
) -> bool:
    """Whether both would sound and fail the same on this line."""
    if one.own is not None or other.own is not None:
        return one.own == other.own
    model = talk_model(line_model, one, from_page=from_page)
    return (
        model == talk_model(line_model, other, from_page=from_page)
        and one.voice == other.voice
        and (not is_gpt_live(model) or one.speech_eagerness == other.speech_eagerness)
    )


def _sentence(problem: str) -> str:
    return problem.rstrip(". ") + "."


def without_backup(problem: str, why: str | None) -> str:
    """The failure of a voice when the installation's backup cannot help."""
    if why is None or why == problem:
        return problem
    return f"{_sentence(problem)} The backup voice cannot step in: {why}"


def both_failed(first: str, second: str) -> str:
    """The first failure is the one to repair, so it is told first."""
    if refused_as_busy(first) != refused_as_busy(second):
        # Only when both were taken is there nothing to repair.
        first, second = (
            split_refusal(problem)[0] if refused_as_busy(problem) else problem
            for problem in (first, second)
        )
    return f"{_sentence(first)} The backup voice failed too: {second}"


def backup_note(name: str | None, reason: str, since: datetime | None) -> str:
    """For a person, on the job. ``since``: when it took over in the talk."""
    when = (
        "from the start"
        if since is None
        else f"from {since.astimezone(live_timezone()):%H:%M}"
    )
    which = f"The backup voice {name!r}" if name else "The backup voice"
    return f"{which} spoke {when}, because the first one failed: {reason.rstrip('.')}."


def switched_in_talk(event: Mapping[str, Any]) -> dict[str, Any] | None:
    """``{stage, reason}`` of a journal row that says the gateway went on with
    the backup, ``None`` for any other. The gateway's message is
    ``talking model: 401; <backup> goes on for <voice>``; the names are those the
    talk had there."""
    payload = event.get("payload")
    if event.get("kind") != "error" or not isinstance(payload, Mapping):
        return None
    if payload.get("code") != VOICE_SWITCHED:
        return None
    stage = payload.get("param")
    return {
        "stage": stage if isinstance(stage, str) else None,
        "reason": str(event.get("text") or "").partition(";")[0].strip()
        or "no reason was recorded",
    }


__all__ = [
    "backup_note",
    "both_failed",
    "same_voice",
    "switched_in_talk",
    "with_voice",
    "without_backup",
]

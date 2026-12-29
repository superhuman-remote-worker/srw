"""What a catalog row says about a model's server for a voice;
browser_live_talk.md §4.12.

A voice names models. How a server differs from the format it speaks (its sound,
the talks it takes at once, a role it refuses) belongs to the model's catalog
row, in ``params_json.live_voice``, so that everybody who uses the model in a
voice gets it right. The fields and ranges are those of the message a gateway
reads (``shared.live_voice.push``).
"""

from __future__ import annotations

import copy
from collections.abc import Iterable, Mapping
from typing import Any

from shared.live_voice.push import _OWN, _SERVER
from shared.live_voice.schema import STAGES, Refused, _object, check

#: The key in a row's ``params_json``.
ROW_KEY = "live_voice"
#: The catalog's capability of a stage's model.
STAGE_CAPABILITIES = {"stt": "whisper", "llm": "chat", "tts": "tts"}
#: Marks a model that nobody is offered anywhere else: a small talking model is
#: no chat model for an agent, and a recognition that dictation cannot ask.
ONLY = "only"
#: What stands on the row already, or in the voice.
_ELSEWHERE = frozenset(
    {"base_url", "model", "api_key", "request_fields", "context_window", "voice"}
)


def _facts(stage: str) -> dict:
    fields = {**_SERVER, **_OWN[stage]}
    return {name: each for name, each in fields.items() if name not in _ELSEWHERE}


def row_schema(capabilities: Iterable[str]) -> dict | None:
    """The JSON Schema of ``params_json.live_voice`` for a row with these
    capabilities; ``None`` for a model that is no part of a voice."""
    fields: dict = {}
    for stage in STAGES:
        if STAGE_CAPABILITIES[stage] in set(capabilities):
            fields |= _facts(stage)
    if not fields:
        return None
    mark = {"type": "boolean", "description": "Offer this model in voices only."}
    return copy.deepcopy(_object({**fields, ONLY: mark}))


def row_problem(facts: Any, capabilities: Iterable[str] | None) -> str | None:
    """Why ``facts`` cannot be ``params_json.live_voice`` of a row with these
    capabilities, or ``None``. It is asked when the row is saved."""
    schema = row_schema(capabilities or ())
    if schema is None:
        return (
            f"{ROW_KEY} says what a model is like as a part of a voice: its row needs "
            f"one of the capabilities {', '.join(STAGE_CAPABILITIES.values())}."
        )
    try:
        check(schema, facts, ROW_KEY)
    except Refused as exc:
        return f"{exc.at}: {exc.reason}"
    return None


def only_for_voices(params: Any) -> bool:
    """Whether a stored row is marked as a model for voices only."""
    facts = params.get(ROW_KEY) if isinstance(params, Mapping) else None
    return isinstance(facts, Mapping) and facts.get(ONLY) is True


def stage_facts(params: Any, stage: str) -> dict:
    """What a stored row says about its server for ``stage``, checked."""
    facts = params.get(ROW_KEY) if isinstance(params, Mapping) else None
    if facts is None:
        return {}
    allowed = _facts(stage)
    if isinstance(facts, Mapping):
        # A model may be more than one stage; each reads its own part.
        others = {name for each in STAGES for name in _facts(each)} - set(allowed)
        others.add(ONLY)
        facts = {name: value for name, value in facts.items() if name not in others}
    return check(_object(allowed), facts, ROW_KEY)


__all__ = [
    "ONLY",
    "ROW_KEY",
    "STAGE_CAPABILITIES",
    "only_for_voices",
    "row_problem",
    "row_schema",
    "stage_facts",
]

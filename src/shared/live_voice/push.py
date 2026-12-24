"""The message that gives a ringing talk its voice; browser_live_talk.md §4.11.

``POST /v1/live/sessions/{id}/pipeline`` (docs/voice-gateway.md, "A voice of its
own for a talk"). Each stage is finished: the format, address, key and served
name of its catalog row, what that server is like, and the voice's settings.
The talking model's settings come as ``request_fields``, because the model
family decides what they are called.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from shared.live_voice.schema import (
    APIS,
    NAME,
    SETTINGS,
    STAGES,
    TALK,
    Refused,
    _integer,
    _number,
    _object,
    check,
    server_address,
)

#: What a gateway announces as ``pipeline`` in ``GET /v1/models``.
PIPELINE_VERSION = 1
#: The longest message a gateway reads.
MAX_PUSH_BYTES = 64 * 1024
#: ElevenLabs' raw PCM rates (``output_format`` ``pcm_<rate>``).
ELEVENLABS_RATES = (8_000, 16_000, 22_050, 24_000, 32_000, 44_100, 48_000)

#: What a server is like, whatever its stage: facts of the catalog row.
_SERVER = {
    "base_url": {"type": "string", "minLength": 1, "maxLength": 2000},
    "model": NAME,
    "api_key": {
        "type": "string",
        "maxLength": 4096,
        "pattern": r"^[\x21-\x7e]+$",
        "writeOnly": True,
    },
    #: Fields every request to this server gets; null leaves one out.
    "request_fields": {"type": "object"},
    #: Settings its model does not take, beside the known ones.
    "not_taken": {"type": "array", "maxItems": 50, "items": NAME},
    #: The longest it may take to begin its answer, and to go on with it.
    "timeout_secs": _number(0.5, 60, default=8.0),
    #: Talks it takes at once; without it no limit.
    "max_talks": _integer(1, 10_000),
}
_OWN = {
    "stt": {},
    "llm": {
        #: Tokens; without it a long talk is never shortened.
        "context_window": _integer(1024, 100_000_000),
        #: Role of the gateway's notes: "system" when the model's chat template
        #: takes a system message in the middle of a conversation.
        "note_role": {"enum": ["system", "user", "developer"], "default": "system"},
        #: Read the fixed part of the prompt while the greeting plays.
        "prewarm": {"type": "boolean", "default": True},
    },
    "tts": {
        "voice": NAME,
        #: Raw 16-bit mono at ``sample_rate``, or WAV, which says its rate.
        "response_format": {"enum": ["pcm", "wav"], "default": "pcm"},
        #: Default 24000, for ElevenLabs 16000.
        "sample_rate": _integer(8_000, 48_000),
    },
}


def _stage_schema(stage: str, api: str) -> dict:
    properties = {"api": {"enum": list(APIS[stage])}, **_SERVER, **_OWN[stage]}
    if stage in SETTINGS:
        properties["settings"] = SETTINGS[stage][api]
    required = ("api", "base_url", "model")
    if stage == "tts" and api == "elevenlabs":
        properties["response_format"] = {"enum": ["pcm"], "default": "pcm"}
        properties["sample_rate"] = {
            "enum": list(ELEVENLABS_RATES),
            "default": 16_000,
        }
        required += ("voice",)
    return _object(properties, required)


def _push_schema(apis: Mapping[str, str]) -> dict:
    stages = {stage: _stage_schema(stage, apis[stage]) for stage in STAGES}
    return _object({"model": NAME, **TALK, **stages}, ("model", *STAGES))


#: The whole message; the format of a stage decides its ``settings``.
PUSH_SCHEMA = copy.deepcopy(
    {
        **_push_schema({stage: APIS[stage][0] for stage in STAGES}),
        "properties": {
            "model": NAME,
            **TALK,
            **{
                stage: {"oneOf": [_stage_schema(stage, api) for api in APIS[stage]]}
                for stage in STAGES
            },
        },
    }
)
for _stage in STAGES:
    for _api, _schema in zip(
        APIS[_stage], PUSH_SCHEMA["properties"][_stage]["oneOf"], strict=True
    ):
        _schema["properties"]["api"] = {"const": _api}


def check_push(body: Any) -> dict:
    """The message as it may be used, or :class:`Refused`. The path begins at
    the message (``tts.settings.speed``)."""
    apis = {}
    for stage in STAGES:
        given = body.get(stage) if isinstance(body, Mapping) else None
        api = given.get("api") if isinstance(given, Mapping) else None
        apis[stage] = api if api in APIS[stage] else APIS[stage][0]
    try:
        push = check(_push_schema(apis), body, "pipeline")
        for stage in STAGES:
            at = f"pipeline.{stage}.base_url"
            push[stage]["base_url"] = server_address(push[stage]["base_url"], at)
    except Refused as exc:
        raise Refused(exc.at.removeprefix("pipeline."), exc.reason) from None
    return push


def build_push(
    model: str,
    engine: Mapping[str, Any],
    servers: Mapping[str, Mapping[str, Any]],
    request_fields: Mapping[str, Any],
) -> dict:
    """The message for a checked voice. ``model`` is the name the accept will
    give, ``servers`` each stage's catalog facts (the fields of a stage without
    ``voice`` and ``settings``) and ``request_fields`` the talking model's
    settings as its server calls them; the row's own fields win over them."""
    push = {"model": model}
    push |= {name: engine[name] for name in TALK if name in engine}
    for stage in STAGES:
        facts = {k: v for k, v in servers[stage].items() if v is not None}
        if stage == "llm":
            facts["request_fields"] = {
                **request_fields,
                **facts.get("request_fields", {}),
            }
        else:
            own = ("voice", "settings") if stage == "tts" else ("settings",)
            facts |= {
                name: engine[stage][name] for name in own if engine[stage].get(name)
            }
        push[stage] = facts
    return check_push(copy.deepcopy(push))

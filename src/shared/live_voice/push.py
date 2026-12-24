"""The message that gives a ringing talk its voice; browser_live_talk.md §4.11.

``POST /v1/live/sessions/{id}/pipeline`` (docs/voice-gateway.md, "A voice of its
own for a talk"). Each stage is finished: the format, address, key and served
name of its catalog row, what that server is like, and the voice's settings.
The talking model's settings come as ``request_fields``, because the model
family decides what they are called.

``backup`` is the voice that goes on when this one fails (§4.11 "When a voice
fails"). Either of the two may be an installed one instead: then its name
stands there without stages. The backup brings its own instructions, because
the accept carries only those of the voice it names.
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
    _text,
    check,
    server_address,
)

#: What a gateway announces as ``pipeline`` in ``GET /v1/models``: 1 takes a
#: voice, 2 a ``backup`` beside it too. A higher number takes all before it.
PIPELINE_VERSION = 2
BACKUP_VERSION = 2
#: The longest message a gateway reads.
MAX_PUSH_BYTES = 512 * 1024
#: The longest instructions of a voice, in characters.
MAX_INSTRUCTIONS = 48_000
#: The code of the ``error`` that says the backup speaks from now on. Its
#: ``param`` is the stage that failed, none if the whole voice stopped.
VOICE_SWITCHED = "voice_switched"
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
        #: Read the fixed part of the prompt while the greeting plays. Without
        #: it only a server in the gateway's own networks does.
        "prewarm": {"type": "boolean"},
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


def _own(stages: Mapping[str, dict], more: Mapping[str, dict]) -> dict:
    """A voice put together: three stages and how it holds a talk."""
    required = ("model", *STAGES, *(name for name in more if name != "backup"))
    return _object({"model": NAME, **TALK, **stages, **more}, required)


#: What a backup has beside its voice.
_INSTRUCTIONS = {"instructions": _text(MAX_INSTRUCTIONS)}
#: An installed voice as the used one: its name, and what stands behind it.
_INSTALLED = _object({"model": NAME, "backup": {"type": "object"}}, ("model", "backup"))
#: An installed voice as the backup. ``voice`` is what the accept calls
#: ``audio.output.voice``: one of the profile's ``voices``.
_INSTALLED_BACKUP = _object(
    {"model": NAME, "voice": NAME, **_INSTRUCTIONS}, ("model", "instructions")
)


def _published() -> dict:
    """The whole message for other readers; :func:`check_push` picks the parts
    by what is there, so that a refusal names one field."""
    stages = {}
    for stage in STAGES:
        each = [copy.deepcopy(_stage_schema(stage, api)) for api in APIS[stage]]
        for api, schema in zip(APIS[stage], each, strict=True):
            schema["properties"]["api"] = {"const": api}
        stages[stage] = {"oneOf": each}
    backup = {"oneOf": [_own(stages, _INSTRUCTIONS), _INSTALLED_BACKUP]}
    installed = _object({"model": NAME, "backup": backup}, ("model", "backup"))
    return copy.deepcopy({"oneOf": [_own(stages, {"backup": backup}), installed]})


PUSH_SCHEMA = _published()


def _check_voice(body: Any, more: Mapping[str, dict], installed: dict, at: str) -> dict:
    """One of the two voices: with a stage it is one put together."""
    given = body if isinstance(body, Mapping) else {}
    named = set(STAGES) & set(given)
    if not named and (installed is _INSTALLED_BACKUP or "backup" in given):
        return check(installed, body, at)
    stages = {}
    for stage in STAGES:
        api = given[stage].get("api") if isinstance(given.get(stage), Mapping) else None
        api = api if api in APIS[stage] else APIS[stage][0]
        stages[stage] = _stage_schema(stage, api)
    voice = check(_own(stages, more), body, at)
    for stage in STAGES:
        voice[stage]["base_url"] = server_address(
            voice[stage]["base_url"], f"{at}.{stage}.base_url"
        )
    return voice


def check_push(body: Any) -> dict:
    """The message as it may be used, or :class:`Refused`. The path begins at
    the message (``tts.settings.speed``, ``backup.tts.settings.speed``)."""
    at = "pipeline"
    try:
        push = _check_voice(body, {"backup": {"type": "object"}}, _INSTALLED, at)
        if "backup" in push:
            push["backup"] = _check_voice(
                push["backup"], _INSTRUCTIONS, _INSTALLED_BACKUP, f"{at}.backup"
            )
    except Refused as exc:
        raise Refused(exc.at.removeprefix("pipeline."), exc.reason) from None
    return push


def is_installed(voice: Mapping[str, Any]) -> bool:
    """Whether a checked push, or its ``backup``, names an installed voice."""
    return STAGES[0] not in voice


def _finished(
    model: str,
    engine: Mapping[str, Any] | None,
    servers: Mapping[str, Mapping[str, Any]] | None,
    request_fields: Mapping[str, Any] | None,
) -> dict:
    voice: dict[str, Any] = {"model": model}
    if engine is None:
        return voice
    servers, request_fields = servers or {}, request_fields or {}
    voice |= {name: engine[name] for name in TALK if name in engine}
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
        voice[stage] = facts
    return voice


def build_push(
    model: str,
    engine: Mapping[str, Any] | None = None,
    servers: Mapping[str, Mapping[str, Any]] | None = None,
    request_fields: Mapping[str, Any] | None = None,
    *,
    backup: Mapping[str, Any] | None = None,
) -> dict:
    """The message for a checked voice. ``model`` is the name the accept will
    give, ``servers`` each stage's catalog facts (the fields of a stage without
    ``voice`` and ``settings``) and ``request_fields`` the talking model's
    settings as its server calls them; the row's own fields win over them.
    Without ``engine`` the voice is the installed one of that name, which needs
    a message only for its ``backup`` (:func:`build_backup`)."""
    push = _finished(model, engine, servers, request_fields)
    if backup is not None:
        push["backup"] = backup
    return check_push(copy.deepcopy(push))


def build_backup(
    model: str,
    instructions: str,
    engine: Mapping[str, Any] | None = None,
    servers: Mapping[str, Mapping[str, Any]] | None = None,
    request_fields: Mapping[str, Any] | None = None,
    *,
    voice: str | None = None,
) -> dict:
    """The ``backup`` of :func:`build_push`, which checks it. ``instructions``
    is its whole finished prompt. Without ``engine`` it is the installed voice
    of that name, and ``voice`` one of that profile's voices."""
    backup = _finished(model, engine, servers, request_fields)
    if voice is not None:
        backup["voice"] = voice
    return {**backup, "instructions": instructions}

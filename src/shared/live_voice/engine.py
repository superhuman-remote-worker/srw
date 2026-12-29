"""The stored voice: an ``engine`` with three stages; browser_live_talk.md §4.11.

It names models and says how this voice uses them. An address, a key and what a
server is like stand on the model's catalog row; here they come in as
``servers``, one mapping per stage with the row's facts: ``api`` (the format),
``model`` (the name its server knows it by) and ``not_taken``. A stage whose
row is not known is checked without its ``settings``: a manifest may name a
model of another installation.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from shared.live_voice.models import left_out
from shared.live_voice.schema import (
    BACKCHANNELS,
    LLM,
    NAME,
    SENTENCES,
    SETTINGS,
    STAGES,
    TALK,
    Refused,
    _object,
    check,
)

Servers = Mapping[str, Mapping[str, Any]]

#: Characters of a prompt per token: a rough mean over languages and models.
#: The gateway replaces it by what the server counted.
CHARS_PER_TOKEN = 4.0
#: The gateway's own rules, its tool and the frame around them, in tokens.
RULES_TOKENS = 900
#: What must be left for the talk itself: a question, an answer, a result.
TALK_TOKENS = 500


def engine_schema(servers: Servers | None = None) -> dict:
    """The JSON Schema of a stored voice, with the settings of its formats."""
    settings = {}
    for stage, formats in SETTINGS.items():
        api = ((servers or {}).get(stage) or {}).get("api")
        settings[stage] = formats[api] if api in formats else {"type": "object"}
    properties = {
        **copy.deepcopy(TALK),
        "stt": _object({"model": NAME, "settings": settings["stt"]}, ("model",)),
        "llm": _object({"model": NAME, **LLM}, ("model",)),
        "tts": _object(
            {
                "model": NAME,
                "voice": NAME,
                "voice_label": NAME,
                "settings": settings["tts"],
            },
            ("model",),
        ),
    }
    return copy.deepcopy(_object(properties, STAGES))


def check_engine(
    engine: Any, servers: Servers | None = None, *, at: str = "engine"
) -> dict:
    """The voice as it is stored, or :class:`Refused` with the field and the
    reason. What a model does not take is no reason (:func:`not_sent`)."""
    checked = check(engine_schema(servers), engine, at)
    api = ((servers or {}).get("tts") or {}).get("api")
    if api == "elevenlabs" and not checked["tts"].get("voice"):
        raise Refused(f"{at}.tts.voice", "is missing: an ElevenLabs voice id")
    return checked


def not_sent(engine: Mapping[str, Any], servers: Servers) -> list[str]:
    """The settings of a checked voice that its models do not take, as paths
    (``tts.settings.speed``). They stay stored and are never sent."""
    paths = []
    for stage in SETTINGS:
        server = servers.get(stage) or {}
        settings = engine[stage].get("settings") or {}
        paths += [
            f"{stage}.settings.{name}"
            for name in left_out(
                str(server.get("api") or ""),
                str(server.get("model") or engine[stage]["model"]),
                server.get("not_taken") or (),
                settings,
            )
        ]
    return paths


def finished_engine(engine: Mapping[str, Any]) -> dict:
    """A checked voice with every default written out, for the job's frozen
    configuration. A setting without a default stays away: it is not sent, and
    the server's own (or the voice's stored) value holds."""
    language = engine.get("language", TALK["language"]["default"])
    done = {"language": language}
    for name, schema in TALK.items():
        if name in ("turn", "barge_in"):
            values = {
                key: each["default"]
                for key, each in schema["properties"].items()
                if "default" in each
            }
            if name == "barge_in":
                values["backchannels"] = list(BACKCHANNELS[language])
            done[name] = {**values, **engine.get(name, {})}
        elif name in SENTENCES:
            default = SENTENCES[name][language]
            default = list(default) if isinstance(default, tuple) else default
            done[name] = engine.get(name, default)
        elif name != "language":
            done[name] = engine.get(name, schema["default"])
    defaults = {k: v["default"] for k, v in LLM.items() if "default" in v}
    for stage in STAGES:
        done[stage] = {**(defaults if stage == "llm" else {}), **engine[stage]}
    return copy.deepcopy(done)


def tokens(text: str, chars_per_token: float = CHARS_PER_TOKEN) -> int:
    return int(len(text) / chars_per_token) + 1


def instructions_fit(
    instructions: str, context_window: int | None, max_output_tokens: int
) -> bool:
    """Whether a talk with these instructions has room in the talking model's
    window. SRW warns when it is saved; the gateway refuses the talk."""
    if context_window is None:
        return True
    fixed = tokens(instructions) + RULES_TOKENS + max_output_tokens
    return fixed + TALK_TOKENS <= context_window

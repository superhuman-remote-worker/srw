"""An installed voice as SRW stores one; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

A page copies the three stages of an installed voice into a draft ("Start from
an installed voice"). ``stored`` puts a profile into the shape for it, an
``engine`` of ``shared.live_voice``: the opposite of ``settings.pushed_settings``.
What that shape has no field for is named by its path in the profile
(``not_copied``), never by its value. A stage's address and key are in neither:
they belong to the model's catalog row.
"""

from __future__ import annotations

from collections.abc import Mapping
from dataclasses import fields

from shared.live_voice.engine import check_engine, finished_engine
from shared.live_voice.schema import LLM, NAME, SETTINGS, STAGES, TALK, Refused, check
from voice_gateway.engines.cascade.settings import (
    _VOICE_SETTINGS,
    CascadeSettings,
    LlmSettings,
    PipelineDefaults,
    Stage,
    TtsSettings,
    own_server,
)

#: The fields of a stage that ``stored`` reads itself.
_READ = {
    "base_url",
    "model",
    "api_key",
    "api",
    "extra_body",
    "prompt",
    "temperature",
    "max_tokens",
    "voice",
    "speed",
}
#: How a profile turns a talking model's thinking off.
_THINKING_OFF = {
    "reasoning_effort": "none",
    "chat_template_kwargs": {"enable_thinking": False},
    "thinking": {"type": "disabled"},
}


def stored(settings: CascadeSettings, defaults: PipelineDefaults) -> dict:
    """``engine``, ``format`` (per stage) and ``not_copied``. ``defaults`` is
    the operator's part that a copy gets as well. A voice SRW could not store,
    for a name that is too long, has no ``engine``."""
    left: list[str] = []
    talk = {name: getattr(settings, name) for name in TALK}
    for name in ("turn", "barge_in"):
        known, group = TALK[name]["properties"], talk[name]
        values = {key: getattr(group, key) for key in known}
        talk[name] = _taken(known, values, f"{name}.", left)
    engine = _taken(TALK, talk, "", left)
    engine |= {
        "stt": _stt(settings, left),
        "llm": _llm(settings, left),
        "tts": _tts(settings.tts, left),
    }
    if settings.prompt:
        left.append("prompt")
    if settings.playout_lead_ms != defaults.playout_lead_ms:
        left.append("playout_lead_ms")
    if settings.turn.vad_model_file not in (None, defaults.vad_model_file):
        left.append("turn.vad_model_file")
    stages = {stage: getattr(settings, stage) for stage in STAGES}
    for name, stage in stages.items():
        left += _of_the_server(name, stage)
    servers = {k: {"api": v.api, "model": v.model} for k, v in stages.items()}
    try:
        engine = finished_engine(check_engine(engine, servers, at=""))
    except Refused as exc:
        return {"not_copied": [exc.at.removeprefix(".")]}
    return {
        "engine": engine,
        "format": {name: stage.api for name, stage in stages.items()},
        "not_copied": sorted(left),
    }


def _taken(known: Mapping, values: Mapping, at: str, left: list[str]) -> dict:
    """The values that ``known`` has a schema for and that fit it; the paths of
    the others go to ``left``."""
    taken = {}
    for name, value in values.items():
        value = list(value) if isinstance(value, tuple) else value
        try:
            taken[name] = check(known[name], value, name)
        except (KeyError, Refused):
            left.append(f"{at}{name}")
    return taken


def _settings(settings: dict) -> dict:
    return {"settings": settings} if settings else {}


def _stt(voice: CascadeSettings, left: list[str]) -> dict:
    stage = voice.stt
    known = SETTINGS["stt"][stage.api]["properties"]
    own = {} if stage.prompt is None else {"prompt": stage.prompt}
    settings = _taken(known, own, "stt.", left)
    settings |= _taken(known, stage.extra_body, "stt.extra_body.", left)
    return {"model": stage.model, **_settings(settings)}


def _llm(voice: CascadeSettings, left: list[str]) -> dict:
    """What a profile does not say of thinking, its copy does not say either."""
    stage = voice.llm
    body = dict(stage.extra_body)
    off = [name for name, value in _THINKING_OFF.items() if body.get(name) == value]
    for name in off:
        del body[name]
    llm = {"model": stage.model, "thinking": "off" if off else "server"}
    own = {"temperature": stage.temperature, "max_output_tokens": stage.max_tokens}
    llm |= {name: value for name, value in own.items() if value is not None}
    if stage.max_tokens is None:  # a stored voice always has a length
        left.append("llm.max_tokens")
    sampling = {name: LLM[name] for name in ("temperature", "top_p", "top_k")}
    return llm | _taken(sampling, body, "llm.extra_body.", left)


def _tts(stage: TtsSettings, left: list[str]) -> dict:
    known = SETTINGS["tts"][stage.api]["properties"]
    body, at = dict(stage.extra_body), "tts.extra_body."
    settings = {}
    if stage.api == "elevenlabs":
        nested = {k: v for k, v in known.items() if k in _VOICE_SETTINGS}
        known = {k: v for k, v in known.items() if k not in nested}
        within = body.pop("voice_settings", {})
        settings = _taken(nested, within, f"{at}voice_settings.", left)
    settings |= _taken(known, body, at, left)
    if stage.speed is not None:
        settings["speed"] = stage.speed
    return {"model": stage.model, **_speaker(stage, left), **_settings(settings)}


def _speaker(stage: TtsSettings, left: list[str]) -> dict:
    """The voice by its name. Of one that is a file on the server's machine only
    the file's name is told, as a label."""
    if not stage.voice:
        return {}
    name = stage.voice.replace("\\", "/")
    if "/" not in name or stage.api == "elevenlabs":
        return {"voice": stage.voice}
    left.append("tts.voice")
    label = name.rstrip("/").rpartition("/")[2].partition(".")[0].strip()
    return _taken({"voice_label": NAME}, {"voice_label": label}, "", [])


def _of_the_server(name: str, stage: Stage) -> list[str]:
    """The other settings of a stage that are not the usual ones. Those about
    its server can stand on the model's catalog row."""
    usual = {}
    if stage.api == "elevenlabs" and isinstance(stage, TtsSettings):
        usual["sample_rate"] = 16_000
    if isinstance(stage, LlmSettings):
        usual["prewarm"] = own_server(stage.base_url)
    plain = type(stage)(base_url="", model="", api=stage.api, **usual)
    return [
        f"{name}.{field.name}"
        for field in fields(stage)
        if field.name not in _READ
        and getattr(stage, field.name) != getattr(plain, field.name)
    ]

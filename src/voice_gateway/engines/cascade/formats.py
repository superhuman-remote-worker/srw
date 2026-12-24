"""What a stage's server is sent, per format; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

A stage's ``api`` names the format it speaks, not the company behind it. Each
format is one small function from the stage's settings and one text to a
``Request``; the service sends it. Nothing here sends, waits or logs, so the
same settings and text always give the same request.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from urllib.parse import quote

from voice_gateway.engines.cascade.settings import Stage, TtsSettings


@dataclass(frozen=True)
class Request:
    """One ``POST``. Its headers hold the key and stay out of its repr."""

    url: str
    headers: dict = field(repr=False)
    params: dict = field(default_factory=dict)
    json: dict = field(default_factory=dict)


#: What a model does not take although its format has it, per format and start
#: of the model's name (the longest one that fits counts). It is not sent, and
#: the log says so once.
NOT_TAKEN: dict[str, dict[str, tuple[str, ...]]] = {
    "elevenlabs": {"eleven_v4": ("speed",)},
}


def _not_taken(stage: Stage) -> tuple[str, ...]:
    models = NOT_TAKEN.get(stage.api, {})
    start = max(filter(stage.model.startswith, models), key=len, default=None)
    return models[start] if start else ()


def left_out(stage: Stage) -> list[str]:
    """The stage's settings that its model does not take."""
    named = {**stage.extra_body, **(stage.extra_body.get("voice_settings") or {})}
    if getattr(stage, "speed", None) is not None:
        named["speed"] = stage.speed
    return [name for name in _not_taken(stage) if named.get(name) is not None]


def _bearer(key: str | None) -> dict:
    return {"Authorization": f"Bearer {key}"} if key else {}


def _openai_speech(
    stage: TtsSettings, *, voice: str, language: str, text: str
) -> Request:
    body = {
        "model": stage.model,
        "input": text,
        "voice": voice,
        "response_format": stage.response_format,
        **stage.extra_body,
    }
    if stage.speed is not None:
        body["speed"] = stage.speed
    return Request(stage.base_url + "/audio/speech", _bearer(stage.api_key), json=body)


def _elevenlabs_speech(
    stage: TtsSettings, *, voice: str, language: str, text: str
) -> Request:
    """``extra_body`` adds fields such as ``voice_settings``."""
    body = {
        "text": text,
        "model_id": stage.model,
        "language_code": language,
        **stage.extra_body,
    }
    settings = dict(body.pop("voice_settings", None) or {})
    if stage.speed is not None:
        settings["speed"] = stage.speed
    for name in _not_taken(stage):
        settings.pop(name, None)
        body.pop(name, None)
    if settings:
        body["voice_settings"] = settings
    return Request(
        f"{stage.base_url}/text-to-speech/{quote(voice, safe='')}/stream",
        {"xi-api-key": stage.api_key} if stage.api_key else {},
        params={"output_format": f"pcm_{stage.sample_rate}"},
        json=body,
    )


_SPEECH = {"openai-speech": _openai_speech, "elevenlabs": _elevenlabs_speech}


def speech_request(
    stage: TtsSettings, *, voice: str, language: str, text: str
) -> Request:
    """One sentence for the voice's server, answered with a stream of sound."""
    return _SPEECH[stage.api](stage, voice=voice, language=language, text=text)

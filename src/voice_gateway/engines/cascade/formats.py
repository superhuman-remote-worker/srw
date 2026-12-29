"""What a stage's server is sent, per format; knowledge-base/knowledge/features/browser_live_talk.md §4.11.

A stage's ``api`` names the format it speaks, not the company behind it. Each
format is one small function from the stage's settings (and one text) to a
``Request``; the service sends it. Nothing here sends, waits or logs, so the
same settings and text always give the same request. The talking model's
request is Pipecat's; ``chat_params`` puts the stage's own fields into it.

In every format a field of ``extra_body`` is added to the request or takes the
place of the format's own, and ``null`` leaves the field out.
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from urllib.parse import quote

from shared.live_voice import models
from voice_gateway.engines.cascade.settings import (
    LlmSettings,
    Stage,
    SttSettings,
    TtsSettings,
)


@dataclass(frozen=True)
class Request:
    """One ``POST``. Its headers hold the key and stay out of its repr."""

    url: str
    headers: dict = field(repr=False)
    params: dict = field(default_factory=dict)
    json: dict = field(default_factory=dict)
    #: The fields of a multipart form beside the sound; a name may recur.
    form: list[tuple[str, str]] = field(default_factory=list)
    #: Whether the server may send it on to another address. The client takes
    #: only ``Authorization`` away then, any other key would go along.
    redirects: bool = True


def _not_taken(stage: Stage) -> tuple[str, ...]:
    return models.not_taken(stage.api, stage.model, stage.not_taken)


def left_out(stage: Stage) -> list[str]:
    """The settings of a stage that its model does not take."""
    given = {**stage.extra_body, **(stage.extra_body.get("voice_settings") or {})}
    for name in ("speed", "temperature", "max_tokens"):
        if getattr(stage, name, None) is not None:
            given[name] = getattr(stage, name)
    return models.left_out(stage.api, stage.model, stage.not_taken, given)


def _sent(stage: Stage, body: dict) -> dict:
    """Without the fields set to null and those the model does not take."""
    not_taken = _not_taken(stage)
    if "language" in not_taken:
        not_taken += ("languages", "language_code")
    return {k: v for k, v in body.items() if v is not None and k not in not_taken}


def _bearer(key: str | None) -> dict:
    return {"Authorization": f"Bearer {key}"} if key else {}


def _xi_api_key(key: str | None) -> dict:
    return {"xi-api-key": key} if key else {}


# -- recognition ---------------------------------------------------------------


def _form(stage: Stage, body: dict, text, listed: str = "") -> list[tuple[str, str]]:
    """A form's fields; a list becomes one field per entry, with ``listed``
    after its name unless it stands there."""
    out = []
    for name, value in _sent(stage, body).items():
        if isinstance(value, list):
            field_name = name.removesuffix(listed) + listed
            out += [(field_name, text(entry)) for entry in value]
        else:
            out.append((name, text(value)))
    return out


def _openai_transcription(stage: SttSettings, *, language: str) -> Request:
    """OpenAI's own client writes a list as ``keywords[]``."""
    spoken: dict = {"language": language}
    listed = stage.model.startswith(models.LANGUAGE_LISTED)
    if listed and "language" not in stage.extra_body:
        spoken = {"languages": [language]}
    body = {
        "model": stage.model,
        **spoken,
        "response_format": "json",
        "temperature": "0",
        "prompt": stage.prompt,
        **stage.extra_body,
    }
    return Request(
        stage.base_url + "/audio/transcriptions",
        _bearer(stage.api_key),
        form=_form(stage, body, str, listed="[]"),
    )


def _elevenlabs_transcription(stage: SttSettings, *, language: str) -> Request:
    """Left alone, the server writes sounds such as "(laughs)" into the text."""
    body = {
        "model_id": stage.model,
        "language_code": language,
        "tag_audio_events": False,
        **stage.extra_body,
    }
    return Request(
        stage.base_url + "/speech-to-text",
        _xi_api_key(stage.api_key),
        form=_form(stage, body, lambda v: v if isinstance(v, str) else json.dumps(v)),
        redirects=False,
    )


_TRANSCRIPTION = {
    "openai-transcriptions": _openai_transcription,
    "elevenlabs": _elevenlabs_transcription,
}


def transcription_request(stage: SttSettings, *, language: str) -> Request:
    """One stretch of speech, answered with JSON whose ``text`` is what was
    said. The sound goes into the form as ``file``."""
    return _TRANSCRIPTION[stage.api](stage, language=language)


# -- the talking model ---------------------------------------------------------


def chat_params(stage: LlmSettings, params: dict) -> dict:
    """The parameters of one chat completion: Pipecat's, with the stage's."""
    own = {
        "temperature": stage.temperature,
        stage.max_tokens_field: stage.max_tokens,
    }
    replaced = {"temperature", "max_tokens", "max_completion_tokens"}
    replaced |= stage.extra_body.keys() - _sent(stage, stage.extra_body).keys()
    out = {k: v for k, v in params.items() if k not in replaced}
    out |= _sent(stage, own)
    if extra := _sent(stage, stage.extra_body):
        out["extra_body"] = {**params.get("extra_body", {}), **extra}
    return out


# -- the voice -----------------------------------------------------------------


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
    return Request(
        stage.base_url + "/audio/speech",
        _bearer(stage.api_key),
        json=_sent(stage, body),
    )


def _elevenlabs_speech(
    stage: TtsSettings, *, voice: str, language: str, text: str
) -> Request:
    body = {
        "text": text,
        "model_id": stage.model,
        "language_code": language,
        **stage.extra_body,
    }
    settings = dict(body.pop("voice_settings", None) or {})
    if stage.speed is not None:
        settings["speed"] = stage.speed
    body["voice_settings"] = _sent(stage, settings) or None
    return Request(
        f"{stage.base_url}/text-to-speech/{quote(voice, safe='')}/stream",
        _xi_api_key(stage.api_key),
        params={"output_format": f"pcm_{stage.sample_rate}"},
        json=_sent(stage, body),
        redirects=False,
    )


_SPEECH = {"openai-speech": _openai_speech, "elevenlabs": _elevenlabs_speech}


def speech_request(
    stage: TtsSettings, *, voice: str, language: str, text: str
) -> Request:
    """One sentence for the voice's server, answered with a stream of sound."""
    return _SPEECH[stage.api](stage, voice=voice, language=language, text=text)

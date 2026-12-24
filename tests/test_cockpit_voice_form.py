"""What the Cockpit's form of a voice is built and tested with.

``fixtures/voice-models.json`` is an answer of ``GET /api/live/voice-models``,
made by the route's own function from the catalog below: the Cockpit's specs and
its browser gate read it. When this fails after a change of the settings or of
the answer, make it again with ``UPDATE_COCKPIT_FIXTURES=1``.

The Cockpit has the names of the settings in its own languages, so a new setting
fails here until somebody has written them.
"""

from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
from typing import Any

import httpx
import pytest

from orchestrator.services.live import voice_choices
from orchestrator.services.live.gateway import VoiceGatewayClient
from shared.live_voice import finished_engine
from shared.live_voice.engine import engine_schema
from shared.live_voice.schema import SETTINGS, STAGES

COCKPIT = Path(__file__).resolve().parents[1] / "cockpit" / "src"
FIXTURE = COCKPIT / "app/core/models/fixtures/voice-models.json"
UPDATE = os.environ.get("UPDATE_COCKPIT_FIXTURES") == "1"

INSTALLED = "cascade-hotel-evening"
FORMATS = {"stt": "openai-transcriptions", "llm": "openai-chat", "tts": "elevenlabs"}
#: What the gateway says of its installed voice, with its servers' names.
EVENING = {
    "description": "Calm and slow, for the evening shift",
    "format": FORMATS,
    "engine": finished_engine(
        {
            "language": "en",
            "stt": {"model": "large-v3-turbo", "settings": {"prompt": "Beispielhof"}},
            "llm": {"model": "gemma-4-12b-it", "thinking": "server"},
            "tts": {
                "model": "eleven_multilingual_v2",
                "voice": "7Rk2pXaLmQ9vBcTn4sWd",
                "settings": {"speed": 0.95},
            },
            "turn": {"smart_turn_stop_secs": 2.5},
        }
    ),
    "not_copied": ["prompt"],
}


def _row(model: str, capability: str, label: str, address: str, **more: Any) -> dict:
    return {
        "model_id": model,
        "display_label": label,
        "capabilities": [capability],
        "provider_kind": "endpoint",
        "provider_ref": address,
        "endpoint_base_url": address,
        "endpoint_label": None,
        "api_key": "a-key",
        "params_json": None,
        "context_window": None,
        **more,
    }


HOUSE = "http://10.42.0.7/v1"
SPEECH = "https://api.elevenlabs.io/v1"
ROWS = [
    _row(
        "faster-whisper-large-v3-turbo",
        "whisper",
        "Faster Whisper large-v3 turbo, on the server in the cellar",
        HOUSE,
        served_model_id="large-v3-turbo",
    ),
    _row("gpt-transcribe", "whisper", "GPT Transcribe", "https://api.openai.com/v1"),
    _row("scribe_v3", "whisper", "ElevenLabs Scribe v3", SPEECH),
    _row(
        "gemma-4-12b-it",
        "chat",
        "Gemma 4 12B Instruct (quantised, for conversations on the phone)",
        HOUSE,
        context_window=12288,
    ),
    _row("qwen-3.8-27b", "chat", "Qwen 3.8 27B", "http://away.invalid/v1"),
    _row(
        "gpt-6.2-sol",
        "chat",
        "GPT-6.2 Sol",
        "",
        provider_kind="system",
        provider_ref="openai",
        context_window=400_000,
    ),
    _row("kokoro-82m", "tts", "Kokoro 82M", HOUSE),
    _row("house-voices", "tts", "Voices of our own server", HOUSE),
    _row(
        "eleven_multilingual_v2",
        "tts",
        "ElevenLabs Multilingual v2",
        SPEECH,
        params_json={"provider": "elevenlabs", "voice": "EXAVITQu4vr4xnSDxMaL"},
    ),
    _row("eleven_v4_turbo", "tts", "ElevenLabs v4 Turbo", SPEECH),
    _row(
        INSTALLED,
        "live_voice",
        "Evening voice of the Grand Hotel",
        "http://gateway.invalid/v1",
        endpoint_label="Voice gateway of the Grand Hotel",
    ),
    _row(
        "cascade-workshop",
        "live_voice",
        "Workshop, short and quick",
        "http://gateway.invalid/v1",
        endpoint_label="Voice gateway of the Grand Hotel",
    ),
]


class _Catalog:
    """The two reads of the model catalog that the answer is made of."""

    async def list_models(self, *, capabilities, provider_kind=None, enabled_only):
        return [
            row
            for row in ROWS
            if set(row["capabilities"]) & set(capabilities)
            and provider_kind in (None, row["provider_kind"])
        ]

    async def resolve_catalog_model(self, model, *, capability):
        for row in ROWS:
            if row["model_id"] == model and capability in row["capabilities"]:
                return row
        return None


async def _outside(address: str) -> bool | None:
    """Where the servers above stand, without asking a name server."""
    return None if ".invalid" in address else address != HOUSE


@pytest.fixture
def answer(monkeypatch) -> dict[str, Any]:
    monkeypatch.setattr(voice_choices, "_is_outside", _outside)
    listed = [
        {"id": name, "owned_by": "srw-voice-gateway", **said}
        for name, said in ((INSTALLED, EVENING), ("cascade-workshop", {}))
    ]
    gateway = VoiceGatewayClient(
        transport=httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"object": "list", "pipeline": 2, "data": listed}
            )
        )
    )
    made = asyncio.run(voice_choices.voice_choices(_Catalog(), gateway, grants=None))
    return json.loads(json.dumps(made))


def test_the_fixture_is_what_the_route_answers(answer):
    if UPDATE:
        FIXTURE.write_text(json.dumps(answer, ensure_ascii=False, indent=2) + "\n")
    # Today's date is in the frame around the texts, and its length may change.
    stored = json.loads(FIXTURE.read_text())
    room, stored_room = answer.pop("room"), stored.pop("room")
    assert room["chars_per_token"] == stored_room["chars_per_token"]
    assert abs(room["reserved_tokens"] - stored_room["reserved_tokens"]) < 10
    assert stored == answer
    # The cases the Cockpit's tests are about are in it.
    models = {s: {m["model"]: m for m in answer["stages"][s]["models"]} for s in STAGES}
    assert models["llm"]["gpt-6.2-sol"]["problem"]
    assert models["llm"]["qwen-3.8-27b"]["outside"] is None
    assert models["tts"]["eleven_v4_turbo"]["not_taken"]
    [gateway] = answer["gateways"]
    assert [voice["engine"] is None for voice in gateway["models"]] == [False, True]


def _names(properties: dict[str, Any]) -> dict[str, dict]:
    """Every setting, those inside a part included."""
    found: dict[str, dict] = {}
    for name, schema in properties.items():
        if schema.get("type") == "object":
            found |= _names(schema["properties"])
        else:
            found[name] = schema
    return found


@pytest.mark.parametrize("language", ["en", "de-DE"])
def test_every_setting_has_a_name_in_the_cockpits_languages(language):
    words = json.loads((COCKPIT / f"assets/i18n/{language}.json").read_text())
    words = words["voicePipelines"]["setting"]
    settings = {}
    for stage in STAGES:
        for api in SETTINGS.get(stage) or ("openai-chat",):
            schema = engine_schema({stage: {"api": api}})["properties"][stage]
            named = _names(schema["properties"])
            for drawn_apart in ("model", "voice", "voice_label"):
                named.pop(drawn_apart, None)
            settings |= {(stage, name): each for name, each in named.items()}
    talk = engine_schema()["properties"]
    talk = {name: each for name, each in talk.items() if name not in STAGES}
    settings |= {("talk", name): each for name, each in _names(talk).items()}
    assert len(settings) > 30
    for (part, name), schema in settings.items():
        said = words[part].get(name) or {}
        assert said.get("label"), f"{language}: {part}.{name} has no name"
        choices = {str(each) for each in schema.get("enum", ())}
        assert set(said.get("options", {})) == choices, f"{language}: {part}.{name}"

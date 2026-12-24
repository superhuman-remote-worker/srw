"""An installed voice as SRW stores one; browser_live_talk.md §4.11 "Start from something".

Needs no Pipecat.
"""

from __future__ import annotations

import json
from dataclasses import fields
from pathlib import Path

import pytest
import yaml

from shared.live_voice import build_push, check_engine, finished_engine
from shared.live_voice.schema import SETTINGS, TALK
from voice_gateway.engines.cascade.formats import (
    chat_params,
    speech_request,
    transcription_request,
)
from voice_gateway.engines.cascade.settings import (
    CascadeSettings,
    PipelineDefaults,
    parse_settings,
    pushed_settings,
)
from voice_gateway.engines.cascade.stored import stored

ROOT = Path(__file__).resolve().parents[1]
ADDRESS = "http://{}.example:8000/v1"


def _voice(**changes) -> dict:
    """A profile's settings; ``changes`` per stage, or of the talk."""
    stages = {
        "stt": {"base_url": ADDRESS.format("stt"), "model": "whisper-1"},
        "llm": {"base_url": ADDRESS.format("llm"), "model": "gemma-4-12b-it"},
        "tts": {"base_url": ADDRESS.format("tts"), "model": "qwen3-tts"},
    }
    for name, body in stages.items():
        body |= changes.pop(name, {})
    return {**stages, **changes}


def _stored(raw: dict, defaults: PipelineDefaults = PipelineDefaults()) -> dict:
    return stored(parse_settings("p", raw), defaults)


def _servers(told: dict) -> dict:
    """What ``check_engine`` is given of the catalog rows."""
    return {
        stage: {"api": api, "model": told["engine"][stage]["model"]}
        for stage, api in told["format"].items()
    }


def _bundled() -> dict[str, dict]:
    """Every example of a cascade that comes with the repository."""
    found = {}
    for path in sorted((ROOT / "docker" / "voice-models").glob("cascade-*.yaml")):
        found |= yaml.safe_load(path.read_text())
    lines = (ROOT / "helm" / "values.yaml").read_text().splitlines()
    first = lines.index("  #   cascade-cpu:")
    last = lines.index("  profiles: {}", first)
    examples = yaml.safe_load("\n".join(line[3:] for line in lines[first:last]))
    found |= {f"helm-{name}": example for name, example in examples.items()}
    return {k: v for k, v in found.items() if v["engine"] == "cascade"}


BUNDLED = _bundled()
#: What the operator's machine adds to a copy too (``pipelineDefaults``).
VAD = "/opt/srw-voice/models/silero_vad-v6.2.3.onnx"


def test_the_bundled_examples_are_found():
    assert set(BUNDLED) == {
        "cascade-cpu",
        "cascade-gpu",
        "cascade-gpu-rocm",
        "helm-cascade-cpu",
        "helm-cascade-hosted-voice",
    }


@pytest.mark.parametrize("name", BUNDLED)
def test_srw_takes_every_bundled_example_as_it_is_told(name, tmp_path):
    raw = {k: v for k, v in BUNDLED[name].items() if k not in ("engine", "description")}
    if "turn" in raw:  # its file is in the image, not here
        raw["turn"] = {**raw["turn"], "vad_model_file": str(tmp_path / "vad.onnx")}
        (tmp_path / "vad.onnx").touch()
    if "api_key_file" in raw["tts"]:
        (tmp_path / "key").write_text("the-stage-key")
        raw["tts"] = {**raw["tts"], "api_key_file": str(tmp_path / "key")}
    told = _stored(raw, PipelineDefaults(vad_model_file=str(tmp_path / "vad.onnx")))
    engine = told["engine"]
    assert check_engine(engine, _servers(told)) == engine
    assert finished_engine(engine) == engine  # nothing is left to be filled in
    assert set(TALK) <= set(engine)
    for stage in ("stt", "llm", "tts"):
        assert engine[stage]["model"] == raw[stage]["model"]
        assert told["format"][stage] == raw[stage].get(
            "api",
            {
                "stt": "openai-transcriptions",
                "llm": "openai-chat",
                "tts": "openai-speech",
            }[stage],
        )
    assert engine["tts"]["voice"] == raw["tts"]["voice"]
    # Only the server of cascade-cpu's voice differs from the format's usual.
    assert told["not_copied"] == (
        ["tts.response_format"] if name == "cascade-cpu" else []
    )
    assert "://" not in json.dumps(told) and "key" not in json.dumps(told)


RICH = _voice(
    language="en",
    filler="Let me see.",
    checking_phrases=["Let me look.", "I will look that up."],
    person_phrases=[],
    hold_after_secs=4,
    hold_max=1,
    hold_later_secs=9.5,
    hold_phrases=["Still looking."],
    hold_longer="",
    failed_turn="Once more, please.",
    failed_talk="Goodbye for now.",
    turn={"vad_stop_secs": 0.35, "smart_turn": False},
    barge_in={"min_words": 3, "backchannels": ["yep", "right"]},
    stt={"prompt": "Zirbelstube", "extra_body": {"temperature": 0.25}},
    llm={"temperature": 0.65, "max_tokens": 222, "extra_body": {"top_p": 0.85}},
    tts={"voice": "de-1", "speed": 1.15, "extra_body": {"instructions": "Warmly."}},
)
ELEVENLABS = _voice(
    stt={
        "api": "elevenlabs",
        "model": "scribe_v3",
        "extra_body": {"keyterms": ["Zirbelstube"], "no_verbatim": True},
    },
    llm={"temperature": None},
    tts={
        "api": "elevenlabs",
        "model": "eleven_flash_v2_5",
        "voice": "aVoiceId",
        "speed": 0.95,
        "extra_body": {
            "seed": 77,
            "voice_settings": {"stability": 0.45, "similarity_boost": 0.8},
        },
    },
)


@pytest.mark.parametrize("raw", [RICH, ELEVENLABS], ids=["openai", "elevenlabs"])
def test_a_copy_asks_its_servers_the_same_as_the_installed_voice(raw):
    installed = parse_settings("p", raw)
    told = stored(installed, PipelineDefaults())
    assert told["not_copied"] == []
    engine = told["engine"]
    assert engine["llm"].pop("thinking") == "server"  # the profile says nothing of it
    # As SRW makes the message: the rows bring the addresses, the family's table
    # the names of the talking model's settings.
    asked = {k: v for k, v in engine["llm"].items() if k != "model"}
    asked["max_tokens"] = asked.pop("max_output_tokens")
    servers = {
        stage: {**server, "base_url": raw[stage]["base_url"]}
        for stage, server in _servers(told).items()
    }
    copy = pushed_settings(build_push("p", engine, servers, asked), PipelineDefaults())
    for each in (installed, copy):
        assert each.language == raw.get("language", "de")
    said = {"language": installed.language, "text": "Good morning."}

    def requests(voice):
        return (
            transcription_request(voice.stt, language=voice.language),
            chat_params(voice.llm, {}),
            speech_request(voice.tts, voice=voice.tts.voice, **said),
        )

    assert requests(copy) == requests(installed)
    for name in TALK:
        assert getattr(copy, name) == getattr(installed, name)


@pytest.mark.parametrize(
    "server, warmed, named",
    [
        ("http://llm:8000/v1", None, False),
        ("http://llm:8000/v1", True, False),
        ("http://llm:8000/v1", False, True),
        (ADDRESS.format("llm"), None, False),
        (ADDRESS.format("llm"), False, False),
        (ADDRESS.format("llm"), True, True),
    ],
)
def test_a_warm_up_is_named_when_a_copy_would_not_have_it(server, warmed, named):
    more = {} if warmed is None else {"prewarm": warmed}
    told = _stored(_voice(llm={"base_url": server, **more}))
    assert ("llm.prewarm" in told["not_copied"]) is named


def test_what_has_no_place_in_a_stored_voice_is_named(tmp_path):
    (tmp_path / "own-vad.onnx").touch()
    (tmp_path / "stage-key").write_text("the-stage-key")
    raw = _voice(
        prompt="The operator's words.",
        playout_lead_ms=400,
        filler="x" * 81,
        failed_talk="y" * 301,
        turn={"vad_model_file": str(tmp_path / "own-vad.onnx")},
        barge_in={"backchannels": ["z" * 81]},
        stt={
            "timeout_secs": 20,
            "extra_body": {"hotwords": "in-the-request", "temperature": None},
        },
        llm={
            "api_key_file": str(tmp_path / "stage-key"),
            "max_tokens": None,
            "max_tokens_field": "max_completion_tokens",
            "context_window": 8192,
            "note_role": "user",
            "prewarm": True,  # a server outside is not warmed up by itself
            "max_talks": 3,
            "extra_body": {"reasoning_effort": "low", "top_p": 7},
        },
        tts={
            "voice": "v",
            "voices": {"marin": "another-voice"},
            "response_format": "wav",
            "sample_rate": 22_050,
            "clause_chars": 0,
            "cache_phrases": False,
            "extra_body": {"stability": 0.5},
        },
    )
    told = _stored(raw)
    assert told["not_copied"] == [
        "barge_in.backchannels",
        "failed_talk",
        "filler",
        "llm.context_window",
        "llm.extra_body.reasoning_effort",
        "llm.extra_body.top_p",
        "llm.max_talks",
        "llm.max_tokens",
        "llm.max_tokens_field",
        "llm.note_role",
        "llm.prewarm",
        "playout_lead_ms",
        "prompt",
        "stt.extra_body.hotwords",
        "stt.extra_body.temperature",
        "stt.timeout_secs",
        "tts.cache_phrases",
        "tts.clause_chars",
        "tts.extra_body.stability",
        "tts.response_format",
        "tts.sample_rate",
        "tts.voices",
        "turn.vad_model_file",
    ]
    engine = told["engine"]
    assert check_engine(engine, _servers(told)) == engine
    assert engine["filler"] == TALK_DEFAULT["filler"]
    assert engine["barge_in"] == TALK_DEFAULT["barge_in"]
    assert "settings" not in engine["tts"] and "settings" not in engine["stt"]
    text = json.dumps(told)
    for private in (
        "://",
        "example",
        "stage-key",
        "own-vad",
        str(tmp_path),
        "in-the-request",
        "operator",
        "another-voice",
    ):
        assert private not in text


TALK_DEFAULT = finished_engine(
    {stage: {"model": "m"} for stage in ("stt", "llm", "tts")}
)


def test_elevenlabs_settings_are_read_where_its_format_has_them():
    """``speed`` beside ``voice_settings`` is nothing to its server."""
    told = _stored(
        _voice(
            tts={
                "api": "elevenlabs",
                "voice": "id/1",
                "sample_rate": 24_000,
                "extra_body": {
                    "speed": 1.1,
                    "language_code": None,
                    "voice_settings": {"seed": 5, "stability": 0.5, "speed": 1.9},
                },
            }
        )
    )
    assert told["engine"]["tts"] == {
        "model": "qwen3-tts",
        "voice": "id/1",
        "settings": {"stability": 0.5},
    }
    assert told["not_copied"] == [
        "tts.extra_body.language_code",
        "tts.extra_body.speed",
        "tts.extra_body.voice_settings.seed",
        "tts.extra_body.voice_settings.speed",
        "tts.sample_rate",
    ]


@pytest.mark.parametrize(
    "body",
    [
        {"chat_template_kwargs": {"enable_thinking": False}},
        {"reasoning_effort": "none"},
        {"thinking": {"type": "disabled"}},
    ],
)
def test_a_profile_that_turns_thinking_off_is_copied_with_it_off(body):
    told = _stored(_voice(llm={"extra_body": body}))
    assert told["engine"]["llm"]["thinking"] == "off"
    assert told["not_copied"] == []


@pytest.mark.parametrize(
    "voice, label",
    [("/voices/front-desk.wav", "front-desk"), (r"C:\voices\Anna.wav", "Anna")],
)
def test_a_voice_given_by_a_file_is_told_by_its_label_only(voice, label):
    told = _stored(_voice(tts={"voice": voice}))
    assert told["engine"]["tts"] == {"model": "qwen3-tts", "voice_label": label}
    assert told["not_copied"] == ["tts.voice"]
    assert check_engine(told["engine"], _servers(told)) == told["engine"]


def test_a_voice_without_a_name_for_its_speaker_has_none():
    told = _stored(_voice())
    assert told["engine"]["tts"] == {"model": "qwen3-tts"}
    assert told["not_copied"] == []


@pytest.mark.parametrize(
    "raw, at",
    [
        (_voice(stt={"model": "m" * 201}), "stt.model"),
        (_voice(tts={"api": "elevenlabs", "voice": "v" * 201}), "tts.voice"),
    ],
)
def test_a_voice_srw_could_not_store_is_listed_without_an_engine(raw, at):
    """The list of the voices must not fail because of one of them."""
    assert _stored(raw) == {"not_copied": [at]}


def test_no_setting_of_a_profile_is_forgotten():
    """A new one must be told, or be named as not copied."""
    told = {field.name for field in fields(CascadeSettings)}
    assert told - set(TALK) == {
        "name",
        "stt",
        "llm",
        "tts",
        "prompt",
        "playout_lead_ms",
    }
    assert set(SETTINGS) == {"stt", "tts"}

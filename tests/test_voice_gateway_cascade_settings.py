"""Cascade profile settings, checked at config load; local_voice_gateway.md §4.3.

Needs no Pipecat, so it runs in the main suite as well as the voice venv.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

from shared.live_voice import models
from voice_gateway.config import load_config
from voice_gateway.engines import build_engines
from voice_gateway.engines.cascade import cascade_kind, parse_settings
from voice_gateway.engines.cascade.clauses import clause_end, sentences
from voice_gateway.engines.cascade.failures import (
    CUT_OFF,
    NO_ANSWER,
    StageFailure,
    is_text,
    refused,
)
from voice_gateway.engines.cascade.formats import (
    chat_params,
    left_out,
    speech_request,
    transcription_request,
)
from voice_gateway.engines.cascade.prompt import (
    ADDITION_OPEN,
    COVERED,
    DELEGATE_DESCRIPTION,
    exact_words,
    note,
    system_prompt,
)
from voice_gateway.engines.cascade.settings import (
    FAILED_TALK,
    FAILED_TURN,
    HOLD_LONGER,
    HOLD_PHRASES,
    PipelineDefaults,
    pushed_settings,
)
from voice_gateway.engines.cascade.timings import Timings
from voice_gateway.errors import ConfigError

HAS_PIPECAT = importlib.util.find_spec("pipecat") is not None


def profile(**overrides) -> dict:
    raw = {
        "stt": {"base_url": "http://127.0.0.1:18450/v1", "model": "whisper"},
        "llm": {"base_url": "http://127.0.0.1:18451/v1/", "model": "gemma"},
        "tts": {
            "base_url": "http://127.0.0.1:18450/v1",
            "model": "piper",
            "voice": "mls",
        },
    }
    raw.update(overrides)
    return raw


class TestSpeechRequest:
    """``formats``: what the voice's server is sent, from the settings alone."""

    def request(self, **stage):
        raw = {
            "api": "elevenlabs",
            "base_url": "https://voice.example/v1",
            "model": "eleven_flash_v2_5",
            "voice": "id/1",
            **stage,
        }
        tts = parse_settings("p", profile(tts=raw)).tts
        return tts, speech_request(tts, voice=tts.voice, language="de", text="Hallo.")

    def test_an_elevenlabs_sentence(self, tmp_path):
        key = tmp_path / "key"
        key.write_text("el-key\n")
        _, request = self.request(
            api_key_file=str(key), speed=0.9, extra_body={"seed": 7}
        )
        assert request.url == "https://voice.example/v1/text-to-speech/id%2F1/stream"
        assert request.headers == {"xi-api-key": "el-key"}
        assert "el-key" not in repr(request)
        assert request.params == {"output_format": "pcm_16000"}
        assert request.json == {
            "text": "Hallo.",
            "model_id": "eleven_flash_v2_5",
            "language_code": "de",
            "seed": 7,
            "voice_settings": {"speed": 0.9},
        }

    @pytest.mark.parametrize("model", ["eleven_v4", "eleven_v4_turbo"])
    def test_eleven_v4_is_sent_no_speed(self, model):
        tts, request = self.request(model=model, speed=0.9)
        assert "voice_settings" not in request.json
        assert left_out(tts) == ["speed"]
        body = {"voice_settings": {"stability": 0.5, "speed": 1.1}}
        tts, request = self.request(model=model, extra_body=body)
        assert request.json["voice_settings"] == {"stability": 0.5}
        assert left_out(tts) == ["speed"]
        assert body["voice_settings"]["speed"] == 1.1  # the profile is not changed
        assert left_out(self.request(model=model)[0]) == []
        body = {"voice_settings": {"speed": 1.1}, "language_code": None}
        assert self.request(model=model, extra_body=body)[1].json == {
            "text": "Hallo.",
            "model_id": model,
        }
        assert left_out(self.request(speed=0.9)[0]) == []


def _parsed(stage: str, **changes):
    raw = profile()[stage] | changes
    return getattr(parse_settings("p", profile(**{stage: raw})), stage)


class TestTheLanguageOfARecognition:
    """OpenAI: for ``gpt-transcribe`` a list replaces the single field, and
    both together are not allowed."""

    def sent(self, model: str, **body) -> list[tuple[str, str]]:
        stage = _parsed("stt", model=model, extra_body=body)
        form = transcription_request(stage, language="de").form
        return [field for field in form if field[0].startswith("language")]

    def test_only_gpt_transcribe_gets_a_list(self):
        for model in ("gpt-transcribe", "gpt-transcribe-2026-08-26"):
            assert self.sent(model) == [("languages[]", "de")]
        for model in ("whisper-1", "gpt-4o-transcribe", "Systran/faster-whisper-small"):
            assert self.sent(model) == [("language", "de")]

    def test_a_field_of_the_profile_takes_its_place(self):
        model = "gpt-transcribe"
        assert self.sent(model, languages=["de", "en"]) == [
            ("languages[]", "de"),
            ("languages[]", "en"),
        ]
        assert self.sent(model, language="en") == [("language", "en")]
        assert self.sent(model, languages=None) == []
        assert self.sent(model, language=None) == []
        assert self.sent("whisper-1", language=None) == []

    def test_a_model_that_takes_no_language_gets_neither(self):
        push = {
            "model": "own:front-desk",
            "stt": {"api": "openai-transcriptions", "not_taken": ["language"]},
            "llm": {"api": "openai-chat"},
            "tts": {"api": "openai-speech"},
        }
        for stage in ("stt", "llm", "tts"):
            push[stage] |= {"base_url": "http://voice:8000/v1", "model": "m"}
        for model in ("gpt-transcribe", "whisper-1"):
            push["stt"]["model"] = model
            stt = pushed_settings(push, PipelineDefaults()).stt
            form = dict(transcription_request(stt, language="de").form)
            assert not {"language", "languages[]"} & form.keys()


class TestFailures:
    """``failures``: what an answer means, without its text."""

    @pytest.mark.parametrize(
        ("status", "body", "permanent"),
        [
            (401, b"", True),
            (402, b"", True),
            (403, b"<html>", True),
            (404, b"{}", True),
            (429, b'{"error": {"code": "insufficient_quota"}}', True),
            (429, b'{"error": {"type": "insufficient_quota", "code": null}}', True),
            (429, b'{"error": {"code": "rate_limit_exceeded"}}', False),
            (400, b'{"detail": {"status": "voice_not_found"}}', True),
            (400, {"code": "model_not_found"}, True),  # the client's: unpacked
            (400, b'{"detail": "voice_not_found"}', False),
            (422, b'[{"code": "model_not_found"}]', False),
            (500, b'{"error": "secret-key', False),
        ],
    )
    def test_whether_a_second_try_can_help(self, status, body, permanent):
        failure = refused("tts", status, body)
        assert failure.permanent is permanent
        assert str(failure) == f"speech: {status}"

    def test_a_failure_names_the_stage_and_the_kind(self):
        assert str(StageFailure("stt", NO_ANSWER)) == "recognition: no answer"
        assert str(StageFailure("llm", CUT_OFF)) == "talking model: cut off"

    @pytest.mark.parametrize(
        ("content_type", "start", "text"),
        [
            ("audio/pcm", b"anything", False),
            ("audio/wav", b"RIFF", False),
            ("application/octet-stream", bytes(64), False),
            ("application/octet-stream", b"\x10\x20\x7f\xff" * 16, False),
            ("application/octet-stream", b'{"error": "no such voice"}', True),
            ("binary/octet-stream", b"<html>\n<body>", True),
            ("application/json", b"\x00\x01", True),
            ("text/html", b"", True),
        ],
    )
    def test_text_is_no_sound(self, content_type, start, text):
        assert is_text(content_type, start) is text


class TestTranscriptionRequest:
    def test_an_elevenlabs_stretch_of_speech(self, tmp_path):
        key = tmp_path / "key"
        key.write_text("el-key\n")
        stage = {
            "api": "elevenlabs",
            "base_url": "https://voice.example/v1/",
            "model": "scribe_v3",
            "api_key_file": str(key),
        }
        request = transcription_request(_parsed("stt", **stage), language="de")
        assert request.url == "https://voice.example/v1/speech-to-text"
        assert request.headers == {"xi-api-key": "el-key"}
        assert request.form == [
            ("model_id", "scribe_v3"),
            ("language_code", "de"),
            ("tag_audio_events", "false"),
        ]
        stage["extra_body"] = {
            "keyterms": ["Tretlager", "Zimmer 12"],
            "tag_audio_events": True,
            "no_verbatim": True,
            "temperature": 0,
            "language_code": None,
        }
        request = transcription_request(_parsed("stt", **stage), language="de")
        assert request.form == [
            ("model_id", "scribe_v3"),
            ("tag_audio_events", "true"),
            ("keyterms", "Tretlager"),
            ("keyterms", "Zimmer 12"),
            ("no_verbatim", "true"),
            ("temperature", "0"),
        ]

    def test_null_leaves_out_a_field_and_a_list_is_one_field_each(self):
        extra = {"temperature": None, "include[]": ["a", "b"], "beam": 5}
        stage = _parsed("stt", extra_body=extra)
        assert transcription_request(stage, language="de").form == [
            ("model", "whisper"),
            ("language", "de"),
            ("response_format", "json"),
            ("include[]", "a"),
            ("include[]", "b"),
            ("beam", "5"),
        ]

    def test_a_prompt_names_its_place_in_elevenlabs_format(self):
        with pytest.raises(ConfigError, match="extra_body.keyterms"):
            _parsed("stt", api="elevenlabs", prompt="Tretlager")


class TestChatParams:
    PARAMS = {
        "model": "gemma",
        "stream": True,
        "stream_options": {"include_usage": True},
        "max_tokens": "Pipecat's",
        "max_completion_tokens": "Pipecat's",
        "temperature": "Pipecat's",
        "messages": [],
    }

    def sent(self, **stage) -> dict:
        params = chat_params(_parsed("llm", **stage), self.PARAMS)
        return {k: v for k, v in params.items() if k not in {"model", "messages"}}

    def test_the_stage_s_own_fields(self):
        streamed = {"stream": True, "stream_options": {"include_usage": True}}
        assert self.sent() == {**streamed, "temperature": 0.3, "max_tokens": 300}
        assert self.sent(
            temperature=None, max_tokens_field="max_completion_tokens"
        ) == {**streamed, "max_completion_tokens": 300}
        assert self.sent(temperature=0, max_tokens=None) == {
            **streamed,
            "temperature": 0,
        }

    def test_extra_body_adds_fields_and_null_takes_one_away(self):
        extra = {"stream_options": None, "reasoning_effort": "none", "seed": None}
        sent = self.sent(extra_body=extra)
        assert sent["extra_body"] == {"reasoning_effort": "none"}
        assert "stream_options" not in sent and "seed" not in sent
        assert "extra_body" not in self.sent(extra_body={"seed": None})

    def test_a_model_is_not_sent_what_it_does_not_take(self, monkeypatch):
        table = {"openai-chat": {"gem": ("temperature",), "gemma-9": ()}}
        monkeypatch.setattr(models, "NOT_TAKEN", table)
        assert "temperature" not in self.sent()
        assert left_out(_parsed("llm")) == ["temperature"]
        # The longest name that fits counts.
        assert self.sent(model="gemma-9b")["temperature"] == 0.3


class TestParseSettings:
    def test_defaults_follow_the_design_note(self):
        settings = parse_settings("cascade-cpu", profile())
        assert settings.language == "de"
        assert settings.filler == "Einen Moment, ich schaue nach."
        assert settings.barge_in.min_speech_secs == 0.5
        assert settings.barge_in.min_words == 2
        assert {"ja", "mhm", "genau"} <= set(settings.barge_in.backchannels)
        # Owner's call 2026-10-23: "Jo." to a hold sentence.
        assert {"jo", "joa"} <= set(settings.barge_in.backchannels)
        assert settings.turn.smart_turn is True
        assert settings.turn.smart_turn_stop_secs == 2.0
        assert settings.llm.base_url == "http://127.0.0.1:18451/v1"
        assert settings.llm.api_key is None
        assert settings.tts.response_format == "pcm"
        assert settings.tts.clause_chars == 30
        assert settings.tts.cache_phrases is True
        # Owner 2026-10-22: bridge a back office that takes long; 10-23: a
        # second later, and after two of them a longer quiet, no loop.
        assert settings.hold_after_secs == 6.0
        assert settings.hold_max == 2
        assert settings.hold_later_secs == 15.0
        assert settings.hold_phrases == HOLD_PHRASES["de"]
        assert settings.hold_longer == HOLD_LONGER["de"]

    @pytest.mark.parametrize(
        "server, own",
        [
            ("http://127.0.0.1:18451", True),
            ("http://192.168.7.4:8000", True),
            ("http://100.64.3.2:8000", True),  # a VPN's range
            ("http://[fd00::7]:8000", True),
            ("http://localhost:8000", True),
            ("http://llm:8000", True),
            ("http://llm.voice.svc:8000", True),
            ("http://llm.voice.svc.cluster.local", True),
            ("https://box.home.arpa", True),
            ("https://api.openai.com", False),
            ("https://llm.example", False),
            ("http://203.0.114.9:8000", False),
            ("http://[2a01::7]", False),
        ],
    )
    def test_only_an_own_server_is_warmed_up_unless_it_is_set(self, server, own):
        def warmed(**more) -> list[bool]:
            stage = {"base_url": f"{server}/v1", "model": "m", **more}
            pushed = {"model": "own:front-desk"} | {
                name: {"api": api, "voice": "v", **stage}
                for name, api in (
                    ("stt", "openai-transcriptions"),
                    ("llm", "openai-chat"),
                    ("tts", "openai-speech"),
                )
            }
            return [
                parse_settings("p", profile(llm=stage)).llm.prewarm,
                pushed_settings(pushed, PipelineDefaults()).llm.prewarm,
            ]

        assert warmed() == [own, own]
        assert warmed(prewarm=True) == [True, True]
        assert warmed(prewarm=False) == [False, False]

    def test_the_sentences_for_a_handover_follow_the_language_and_the_profile(self):
        german, english = (
            parse_settings("p", profile(language=language)) for language in ("de", "en")
        )
        assert german.checking_phrases == ("Einen Moment, ich schaue nach.",)
        assert german.person_phrases == ("Einen Moment, ich frage nach.",)
        assert english.checking_phrases == ("One moment, I'll check.",)
        assert english.person_phrases == ("One moment, I'll ask.",)
        own = parse_settings(
            "p", profile(checking_phrases=[" Ich sehe nach. ", "Moment."])
        )
        assert own.checking_phrases == ("Ich sehe nach.", "Moment.")
        assert own.person_phrases == german.person_phrases
        assert parse_settings("p", profile(person_phrases=[])).person_phrases == ()

    def test_hold_sentences_follow_the_language_and_the_profile(self):
        english = parse_settings("p", profile(language="en"))
        assert english.hold_phrases == HOLD_PHRASES["en"]
        assert "I should have your answer in just a moment." in english.hold_phrases
        assert english.hold_longer == HOLD_LONGER["en"]
        own = parse_settings(
            "p",
            profile(
                hold_after_secs=8,
                hold_max=1,
                hold_later_secs=30,
                hold_phrases=[" Gleich geht's weiter. ", "Noch einen Augenblick."],
                hold_longer="",
            ),
        )
        assert own.hold_after_secs == 8.0 and own.hold_max == 1
        assert own.hold_later_secs == 30.0
        assert own.hold_phrases == ("Gleich geht's weiter.", "Noch einen Augenblick.")
        assert own.hold_longer == ""
        assert parse_settings("p", profile(hold_after_secs=0)).hold_after_secs == 0
        # Every default is short enough for the phrase cache.
        for language in HOLD_PHRASES:
            for phrase in (
                *HOLD_PHRASES[language],
                HOLD_LONGER[language],
                *sentences(FAILED_TURN[language]),
                *sentences(FAILED_TALK[language]),
            ):
                assert len(phrase) <= 80

    def test_the_sentences_for_a_failure_follow_the_language_and_the_profile(self):
        assert parse_settings("p", profile()).failed_turn == FAILED_TURN["de"]
        english = parse_settings("p", profile(language="en"))
        assert english.failed_turn == FAILED_TURN["en"]
        assert english.failed_talk == FAILED_TALK["en"]
        own = parse_settings("p", profile(failed_turn=" Wie bitte? ", failed_talk=""))
        assert (own.failed_turn, own.failed_talk) == ("Wie bitte?", "")

    def test_each_stage_has_its_own_time(self):
        settings = parse_settings("p", profile())
        assert settings.stt.timeout_secs == settings.llm.timeout_secs == 8
        assert _parsed("tts", timeout_secs=3).timeout_secs == 3

    def test_key_files_are_read_and_never_shown(self, tmp_path):
        key = tmp_path / "llm.key"
        key.write_text("sk-secret-value\n")
        settings = parse_settings(
            "hosted",
            profile(
                llm={
                    "base_url": "https://api.example/v1",
                    "model": "m",
                    "api_key_file": str(key),
                }
            ),
        )
        assert settings.llm.api_key == "sk-secret-value"
        assert "sk-secret" not in repr(settings)
        key.write_text("two words\n")
        with pytest.raises(ConfigError) as error:
            parse_settings(
                "hosted",
                profile(
                    llm={
                        "base_url": "https://a.example/v1",
                        "model": "m",
                        "api_key_file": str(key),
                    }
                ),
            )
        assert "two" not in str(error.value) and str(key) not in str(error.value)

    @pytest.mark.parametrize(
        ("overrides", "message"),
        [
            ({"stt": None}, "stt must be a mapping"),
            ({"tts": {"base_url": "ftp://x/v1", "model": "m"}}, "tts.base_url"),
            ({"llm": {"base_url": "http://u:p@x/v1", "model": "m"}}, "llm.base_url"),
            ({"llm": {"base_url": "http://x/v1", "model": ""}}, "llm.model"),
            (
                {
                    "llm": {
                        "base_url": "http://x/v1",
                        "model": "m",
                        "api_key_file": "rel.key",
                    }
                },
                "absolute",
            ),
            (
                {"llm": {"base_url": "http://x/v1", "model": "m", "temperature": 3}},
                "temperature",
            ),
            (
                {
                    "tts": {
                        "base_url": "http://x/v1",
                        "model": "m",
                        "response_format": "mp3",
                    }
                },
                "pcm or wav",
            ),
            (
                {
                    "tts": {
                        "base_url": "http://x/v1",
                        "model": "m",
                        "clause_chars": -1,
                    }
                },
                "clause_chars",
            ),
            (
                {
                    "llm": {
                        "base_url": "http://x/v1",
                        "model": "m",
                        "max_tokens_field": "tokens",
                    }
                },
                "max_tokens or max_completion_tokens",
            ),
            (
                {
                    "stt": {
                        "base_url": "http://x/v1",
                        "model": "m",
                        "timeout_secs": 0,
                    }
                },
                "timeout_secs must be a number from 0.5 to 60",
            ),
            ({"failed_turn": 5}, "failed_turn must be a string"),
            ({"failed_talk": None}, "failed_talk must be a string"),
            ({"turn": {"vad_stop_secs": 0}}, "vad_stop_secs"),
            (
                {"turn": {"vad_model_file": "/nonexistent/silero.onnx"}},
                "vad_model_file",
            ),
            ({"barge_in": {"backchannels": "ja"}}, "backchannels"),
            ({"language": "fr"}, "language"),
            ({"hold_after_secs": -1}, "hold_after_secs"),
            ({"hold_after_secs": 61}, "hold_after_secs"),
            ({"hold_max": 1.5}, "hold_max"),
            ({"hold_later_secs": -1}, "hold_later_secs"),
            ({"hold_later_secs": 121}, "hold_later_secs"),
            ({"hold_phrases": "Moment."}, "hold_phrases must be a list"),
            ({"hold_phrases": ["Moment.", "  "]}, "empty sentence"),
            ({"hold_phrases": ["x" * 81]}, "at most 80 characters"),
            ({"hold_longer": 5}, "hold_longer must be a string"),
            ({"checking_phrases": "Moment."}, "checking_phrases must be a list"),
            ({"person_phrases": [" "]}, "person_phrases must not hold an empty"),
            ({"person_phrases": ["x" * 81]}, "at most 80 characters"),
            ({"checking_phrases": ["Eins."] * 6}, "at most 5 sentences"),
            ({"colour": "blue"}, "unknown fields: colour"),
            (
                {"stt": {"base_url": "http://x/v1", "model": "m", "beam": 5}},
                "unknown fields: beam",
            ),
        ],
    )
    def test_unusable_settings_are_refused(self, overrides, message):
        with pytest.raises(ConfigError, match=message):
            parse_settings("p", profile(**overrides))

    def test_an_elevenlabs_tts_stage(self):
        tts = {
            "api": "elevenlabs",
            "base_url": "https://api.elevenlabs.io/v1",
            "model": "eleven_v4_turbo",
            "voice": "voice-id",
        }
        settings = parse_settings("p", profile(tts=tts)).tts
        assert settings.api == "elevenlabs"
        assert settings.sample_rate == 16_000  # the gateway's own rate
        assert parse_settings("p", profile()).tts.api == "openai-speech"
        assert parse_settings("p", profile()).tts.sample_rate == 24_000
        for change, message in (
            ({"api": "acme"}, "openai-speech or elevenlabs"),
            ({"voice": " "}, "voice id"),
            ({"response_format": "wav"}, "must be pcm"),
            ({"sample_rate": 12_000}, "sample_rate"),
            ({"speed": 1.5}, "from 0.7 to 1.2"),
            ({"extra_body": {"voice_settings": [1]}}, "voice_settings"),
            ({"provider": "elevenlabs"}, "unknown fields: provider"),
        ):
            with pytest.raises(ConfigError, match=message):
                parse_settings("p", profile(tts={**tts, **change}))

    @pytest.mark.parametrize(
        ("stage", "default"),
        [
            ("stt", "openai-transcriptions"),
            ("llm", "openai-chat"),
            ("tts", "openai-speech"),
        ],
    )
    def test_a_stage_names_its_format_and_defaults_to_openais(self, stage, default):
        raw = profile()
        assert getattr(parse_settings("p", raw), stage).api == default
        named = profile(**{stage: {**raw[stage], "api": default}})
        assert parse_settings("p", named) == parse_settings("p", raw)
        with pytest.raises(ConfigError, match=f"{stage}.api must be {default}"):
            parse_settings("p", profile(**{stage: {**raw[stage], "api": "openai"}}))

    def test_every_stage_is_required(self):
        raw = profile()
        del raw["tts"]
        with pytest.raises(ConfigError, match="needs tts"):
            parse_settings("p", raw)

    def test_the_kind_needs_pipecat(self):
        if HAS_PIPECAT:
            assert callable(cascade_kind("p", profile(), Path(".")))
        else:
            with pytest.raises(ConfigError, match="pipecat"):
                cascade_kind("p", profile(), Path("."))

    def test_profiles_reach_the_kind_through_the_config(self, tmp_path):
        (tmp_path / "api.key").write_text("gateway-key")
        (tmp_path / "hook").write_text("whsec_" + "a2V5")
        (tmp_path / "gateway.yaml").write_text(
            "api_key_files: [api.key]\norchestrator_url: http://127.0.0.1:8085\n"
            "lines: [{name: l, connector_id: c, webhook_secret_file: hook}]\n"
            "profiles:\n  cascade-cpu:\n    engine: cascade\n    colour: blue\n"
        )
        with pytest.raises(ConfigError, match="profile cascade-cpu has unknown fields"):
            load_config(tmp_path / "gateway.yaml")
        assert set(build_engines({"s": {"engine": "scripted"}})) == {"s"}

    def test_files_resolve_against_the_config_directory(self, tmp_path):
        (tmp_path / "llm.key").write_text("stage-key")
        (tmp_path / "silero.onnx").write_bytes(b"onnx")
        raw = profile(
            llm={"base_url": "http://x/v1", "model": "m", "api_key_file": "llm.key"},
            turn={"vad_model_file": "silero.onnx"},
        )
        settings = parse_settings("p", raw, tmp_path)
        assert settings.llm.api_key == "stage-key"
        assert settings.turn.vad_model_file == str(tmp_path / "silero.onnx")
        # Without a config file (the scripts) a relative file is refused.
        with pytest.raises(ConfigError, match="absolute"):
            parse_settings("p", raw)


class TestPrompt:
    def test_the_greeting_wording_is_taken_verbatim(self):
        content = 'Greet the caller now with exactly these words, then listen: "Guten Tag, hier ist „Beispielhof“."'
        assert exact_words(content) == "Guten Tag, hier ist „Beispielhof“."
        # What a GPT-Live line sends, should it ever come here.
        content = 'Begin immediately and say exactly: "Guten Tag, „Beispielhof“." Then pause and listen.'
        assert exact_words(content) == "Guten Tag, „Beispielhof“."
        assert exact_words("Say a short, polite goodbye to the caller now.") is None
        assert exact_words("Say exactly nothing") is None

    def test_rules_come_first_and_instructions_last(self):
        prompt = system_prompt(
            "Persona\n\n## Facts\nCheck-in 15 Uhr.", "de", "Sprich langsam."
        )
        assert prompt.startswith("# How this call works")
        assert "spoken German" in prompt
        assert prompt.index("Sprich langsam.") < prompt.index("Persona")
        assert prompt.endswith("Check-in 15 Uhr.")

    def test_notes_say_what_to_do(self):
        assert "do not answer it now" in note("thinking", "x")
        assert "follow it now" in note("instructions", "x")
        assert "in your own words" in note("commentary", "x")
        assert "without naming the back office" in note("commentary", "x")

    def test_rules_keep_the_back_office_and_handovers_off_the_line(self):
        # A1: the voice named the back office, said "Ich verbinde Sie" before
        # the back office decided, and said two holding sentences in a row.
        prompt = system_prompt("Persona", "de")
        assert "Never mention the back office" in prompt
        assert "at most one short sentence" in prompt
        assert "Never add a second holding sentence" in prompt
        assert "Until the answer is back, never guess it, and never say" in prompt
        assert '"Einen Moment, ich schaue nach."' in prompt
        assert "Ich verbinde Sie" in prompt and "never your own reasoning" in prompt
        assert "without saying who answered" in prompt
        assert "Do not start with a holding sentence again" in prompt
        assert "never that you connect or forward" in DELEGATE_DESCRIPTION

    def test_a_question_the_facts_do_not_answer_is_handed_on_not_refused(self):
        # Gemma 4 12B said "I can't answer that" to most general questions, and
        # nobody had asked the back office (measured 2026-12-24).
        prompt = " ".join(system_prompt("Persona", "de").split())
        assert (
            "or asks something the facts do not answer, call `delegate` in the same "
            "reply, whatever the question is about: the back office can find out "
            "anything, general knowledge too. Never say that you do not know or "
            "cannot help before it has answered."
        ) in prompt

    def test_a_voice_s_own_sentences_stand_in_the_rules(self):
        def rule(**more) -> str:
            prompt = " ".join(system_prompt("Persona", "de", **more).split())
            start = prompt.index("only that you are checking or asking")
            return prompt[start : prompt.index(" Never add a second", start)]

        first, person = "only that you are checking or asking: ", "wants a person, "
        assert rule() == (
            first + '"Einen Moment, ich schaue nach.", or when the caller '
            f'{person}"Einen Moment, ich frage nach."'
        )
        assert rule(checking=("Ich sehe nach.", "Moment."), person=("Ich frage",)) == (
            first + 'one of these, not always the same: "Ich sehe nach.", "Moment.", '
            f'or when the caller {person}"Ich frage".'
        )
        assert rule(checking=(), person=()) == (
            first + f"in your own words, or when the caller {person}in your own words."
        )

    def test_late_words_go_to_the_back_office_as_an_addition(self):
        # Owner 2026-10-22: a caller cut off at a pause ("Montag bis …
        # Mittwoch") hands on the rest at once, without a new holding line.
        prompt = " ".join(system_prompt("Persona", "de").split())
        assert "call `delegate` again at once with the addition" in prompt
        assert "and say nothing with it" in prompt
        assert "in pieces is fine" in prompt
        assert "say only what it already settles" in prompt
        assert "call it again at once with the addition" in DELEGATE_DESCRIPTION
        assert "do not present this answer as final" in ADDITION_OPEN
        assert "next request" in COVERED

    def test_an_english_line_gets_english_holding_sentences(self):
        prompt = system_prompt("Persona", "en")
        assert "spoken English" in prompt
        assert '"One moment, I\'ll check."' in prompt
        assert "I'll put you through" in prompt
        assert "Einen Moment" not in prompt and "verbinde" not in prompt


class TestClauses:
    @pytest.mark.parametrize(
        ("text", "end"),
        [
            # A comma, semicolon, colon or dash once enough is written.
            ("Vom 12. bis 14. März ist ein Doppelzimmer frei, ", 47),
            ("Das Frühstück gibt es täglich bis 10:30 Uhr; ", 44),
            ("Für Ihren Hund gilt Folgendes: ", 30),
            ("Die Sauna ist bis 21 Uhr geöffnet – ", 35),
            # Too short, or not at a word's end yet.
            ("Gerne, ", None),
            ("Vom 12. bis 14. März ist ein Doppelzimmer frei,", None),
            # A decimal comma or a time is no clause.
            ("Der Strom kostet pro Kilowattstunde 0,45 ", None),
            ("Das Frühstück beginnt jeden Morgen um 6:30 ", None),
            # A conjunction once half as much again is written; cut before it.
            (
                "Das Doppelzimmer kostet 129 Euro pro Nacht mit Frühstück im Haus und ",
                64,
            ),
            ("Das Zimmer ist frei und ", None),
            ("Ihre Buchung wurde um eine Nacht bis Samstag verlängert und ", 55),
        ],
    )
    def test_where_a_first_sentence_may_start(self, text, end):
        assert clause_end(text, 30) == end

    def test_fixed_text_splits_into_sentences(self):
        greeting = (
            "Guten Tag, hier ist die digitale Assistenz vom Hotel Beispielhof. "
            "Ich bin eine KI. Wie kann ich Ihnen helfen?"
        )
        assert sentences(greeting) == [
            "Guten Tag, hier ist die digitale Assistenz vom Hotel Beispielhof.",
            "Ich bin eine KI.",
            "Wie kann ich Ihnen helfen?",
        ]
        # Ordinals and short forms end no sentence.
        assert sentences("Am 12. März ist z. B. Nr. 5 frei. Gut!") == [
            "Am 12. März ist z. B. Nr. 5 frei.",
            "Gut!",
        ]

    def test_zero_turns_it_off(self):
        assert clause_end("Vom 12. bis 14. März ist ein Doppelzimmer frei, ", 0) is None


class TestTimings:
    def test_a_turn_records_every_stage(self):
        now = [100.0]
        timings = Timings(clock=lambda: now[0])
        timings.speech_ended(99.8)  # VAD reports the end 0.2 s later
        timings.stt(310.4)
        now[0] = 100.4
        timings.turn_released()
        timings.llm_started()
        now[0] = 100.7
        timings.llm_first_token()
        now[0] = 100.9
        timings.tts_requested()
        timings.tts_first_audio(80)
        now[0] = 101.0
        timings.audio_out()
        assert timings.turns[0].as_dict() == {
            "turn_wait_ms": 600,
            "stt_ms": 310,
            "llm_first_token_ms": 300,
            "llm_first_text_ms": 500,
            "tts_first_audio_ms": 80,
            "first_audio_ms": 1200,
            "delegated": False,
            "answer_ms": None,
            "repaired": False,
        }

    def test_the_greeting_and_later_pieces_do_not_count(self):
        now = [10.0]
        timings = Timings(clock=lambda: now[0])
        timings.tts_requested()  # the greeting, before any turn
        timings.speech_ended(10.0)
        timings.llm_started()
        now[0] = 10.5
        timings.tts_requested()
        now[0] = 10.9
        timings.tts_requested()  # the second sentence
        assert timings.turns[0].llm_first_text_ms == 500

    def test_the_real_answer_is_the_first_sentence_made_of_it(self):
        """Not the holding sentence before it, nor one that begins while the LLM
        is still at the answer. Every turn has its own, and who watches is told
        three times: the first sound, the handover, the answer."""
        now, told = [10.0], []
        timings = Timings(clock=lambda: now[0])
        timings.changed = lambda number, turn: told.append(
            (number, turn.first_audio_ms, turn.delegated, turn.answer_ms)
        )

        def say(at, *, waits=0.0):
            now[0] = at
            timings.audio_out()
            timings.sentence_out(waits)

        timings.speech_ended(10.0)
        timings.llm_started()
        timings.llm_first_token()
        say(11.0)
        timings.delegated("d1")
        timings.speech_ended(12.0)  # they ask something else meanwhile
        timings.llm_started()
        timings.llm_first_token()
        say(12.5)
        timings.llm_started()  # about neither: it runs when the answer comes
        now[0] = 17.0
        timings.answered("d1")
        timings.llm_first_token()
        say(17.1)
        timings.llm_started()
        say(17.3)
        timings.llm_first_token()
        say(17.8, waits=400)  # behind what is still to be heard
        say(19.0)
        assert [turn.answer_ms for turn in timings.turns] == [8200, None]
        assert told == [
            (1, 1000, False, None),
            (1, 1000, True, None),
            (2, 500, False, None),
            (1, 1000, True, 8200),
        ]

    def test_an_answer_that_is_handed_over_again_was_not_said(self):
        now = [10.0]
        timings = Timings(clock=lambda: now[0])
        timings.speech_ended(10.0)
        timings.delegated("d1")
        timings.answered("d1")
        timings.llm_started()
        timings.llm_first_token()
        timings.delegated("d2")
        timings.sentence_out(0)  # "One moment."
        assert timings.turns[0].answer_ms is None
        now[0] = 15.0
        timings.answered("d2")
        timings.answer_is_next()  # said as it is, without the LLM
        timings.sentence_out(0)
        assert timings.turns[0].answer_ms == 5000

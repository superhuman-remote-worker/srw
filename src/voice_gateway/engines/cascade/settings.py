"""Settings of a ``cascade`` profile; knowledge-base/knowledge/features/local_voice_gateway.md §4.3.

A profile names three stages (STT, voice LLM, TTS), each a ``base_url`` and
``model`` with an optional key file, plus turn, barge-in and filler settings
that default to the note's values. A stage's ``api`` is the format it speaks
(``APIS``, browser_live_talk.md §4.11); without one it is OpenAI's. Ranges,
defaults and sentences are those of ``shared.live_voice``, which also checks
the voices SRW stores. Parsing reads key files once, at config load, and never
puts a key or a path's content in a message.

``pushed_settings`` makes the same settings from the message that gives a
ringing talk a voice of its own.
This module imports nothing heavy, so a config check runs without Pipecat.
"""

from __future__ import annotations

import ipaddress
import math
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from pathlib import Path
from urllib.parse import urlsplit

from shared.live_voice.push import ELEVENLABS_RATES
from shared.live_voice.schema import (
    APIS,
    BACKCHANNELS,
    BARGE_IN,
    CHECKING_PHRASES,
    FAILED_TALK,
    FAILED_TURN,
    FILLERS,
    GERMAN_BACKCHANNELS,
    HOLD_LONGER,
    HOLD_MAX_CHARS,
    HOLD_PHRASES,
    LLM,
    PERSON_PHRASES,
    SETTINGS,
    TALK,
    TURN,
    Refused,
    server_address,
)
from voice_gateway.errors import ConfigError

LANGUAGE_NAMES = {"de": "German", "en": "English"}
#: How long a stage may be silent (``timeout_secs``): a little more than the
#: slowest good answer measured (recognition about 1 s on a CPU, a voice once
#: 7 s on an overloaded one), and still short enough for a talk.
STAGE_TIMEOUT_SECS = 8.0


@dataclass(frozen=True)
class Stage:
    """One model server. ``api_key`` is read from its file."""

    base_url: str
    model: str
    api_key: str | None = field(default=None, repr=False)
    extra_body: dict = field(default_factory=dict)
    #: The format it speaks, one of ``APIS``.
    api: str = ""
    #: The longest it may take to begin its answer, and to go on with it.
    timeout_secs: float = STAGE_TIMEOUT_SECS
    #: Talks this server takes at once, over all profiles that name it
    #: (places.py); None: no limit.
    max_talks: int | None = None
    #: Settings its model does not take, beside the ones SRW knows
    #: (``shared.live_voice.models``).
    not_taken: tuple[str, ...] = ()


@dataclass(frozen=True)
class SttSettings(Stage):
    api: str = APIS["stt"][0]
    #: Whisper's initial prompt: vocabulary the transcription should prefer.
    prompt: str | None = None


@dataclass(frozen=True)
class LlmSettings(Stage):
    api: str = APIS["llm"][0]
    #: None: not sent (``null`` in the profile), here and for ``max_tokens``.
    temperature: float | None = 0.3
    max_tokens: int | None = 300
    #: The field that carries ``max_tokens``: OpenAI's newer models only take
    #: ``max_completion_tokens``, other servers only know ``max_tokens``.
    max_tokens_field: str = "max_tokens"
    #: The model's window in tokens; None: a long talk is never shortened.
    context_window: int | None = None
    #: Role for the gateway's own notes (back-office commentary, thinking,
    #: steering instructions): "system" when the model's chat template accepts
    #: a system message mid-conversation, else "user".
    note_role: str = "system"
    #: Prefill the fixed prompt prefix (rules, instructions, tool) while the
    #: greeting plays, so the caller's first turn hits a warm cache. Not set:
    #: ``own_server``.
    prewarm: bool = True


#: Names that only a network of one's own knows, beside those without a dot.
_OWN_NAMES = (".local", ".localhost", ".internal", ".lan", ".home.arpa", ".svc")


def own_server(base_url: str) -> bool:
    """Whether a model server stands in a network of the operator's own, by its
    address alone. Only there a warm-up is known to help: a provider outside
    takes money for it, and some refuse an answer of one token."""
    host = (urlsplit(base_url).hostname or "").rstrip(".")
    try:
        return not ipaddress.ip_address(host).is_global
    except ValueError:
        return "." not in host or host.endswith(_OWN_NAMES)


def answer_tokens(llm: LlmSettings) -> int:
    """What a reply may take of the window: the stage's own length, or the
    usual one when the server decides."""
    return llm.max_tokens or LLM["max_output_tokens"]["default"]


@dataclass(frozen=True)
class TtsSettings(Stage):
    api: str = APIS["tts"][0]
    voice: str = ""
    #: GPT-Live voice names (the expert's ``live.voice``) mapped to this
    #: server's voices; an unmapped name gets ``voice``.
    voices: dict = field(default_factory=dict)
    #: "pcm" (raw 16-bit mono at ``sample_rate``) or "wav" (rate in header).
    response_format: str = "pcm"
    #: Default 24 kHz; for ElevenLabs the gateway's own 16 kHz.
    sample_rate: int = 24_000
    speed: float | None = None
    #: A reply's first sentence may start at a clause (comma, "und", …) once
    #: this many characters are written; 0 waits for whole sentences.
    clause_chars: int = 30
    #: Keep the audio of short recurring texts (filler, greeting, holding
    #: phrases) in memory and replay it; for a TTS that is slow to start.
    cache_phrases: bool = True


@dataclass(frozen=True)
class TurnSettings:
    vad_confidence: float = 0.7
    vad_start_secs: float = 0.2
    vad_stop_secs: float = 0.2
    vad_min_volume: float = 0.6
    #: A Silero ONNX file to use instead of the one bundled with Pipecat.
    vad_model_file: str | None = None
    #: Smart Turn v3 decides the end of a turn; without it, a fixed silence.
    smart_turn: bool = True
    #: Longest silence Smart Turn waits for when it reads a turn as unfinished
    #: (owner 2026-10-22: 2 s; Pipecat's 3 s left callers waiting).
    smart_turn_stop_secs: float = 2.0
    #: The silence that ends a turn when ``smart_turn`` is off.
    speech_timeout_secs: float = 0.6


@dataclass(frozen=True)
class BargeInSettings:
    #: Caller speech the voice talks over before it stops for the caller.
    min_speech_secs: float = 0.5
    #: Words that let a short stretch interrupt anyway (counted on its
    #: transcript once the stretch ended).
    min_words: int = 2
    backchannels: tuple[str, ...] = GERMAN_BACKCHANNELS


@dataclass(frozen=True)
class CascadeSettings:
    name: str
    stt: SttSettings
    llm: LlmSettings
    tts: TtsSettings
    language: str = "de"
    #: What the rules tell the voice to say when it hands a request on: that
    #: it checks, or that it asks for a person. Empty: its own words.
    checking_phrases: tuple[str, ...] = CHECKING_PHRASES["de"]
    person_phrases: tuple[str, ...] = PERSON_PHRASES["de"]
    #: Said when it hands a request on without a word. Empty: nothing.
    filler: str = FILLERS["de"]
    turn: TurnSettings = TurnSettings()
    barge_in: BargeInSettings = BargeInSettings()
    #: How far the engine may queue audio ahead of what the caller heard.
    #: Small keeps barge-in and the "what was heard" bookkeeping exact.
    playout_lead_ms: int = 200
    #: Extra lines appended to the engine's prompt (deployment wording).
    prompt: str = ""
    #: While the back office has a request and neither side has spoken for
    #: this long, the voice says one of ``hold_phrases`` (never the same one
    #: twice in a row); 0 never.
    hold_after_secs: float = 6.0
    #: At most this many of them per wait, then ``hold_longer`` once.
    hold_max: int = 2
    #: Once the call has had ``hold_max`` holding sentences (the filler and
    #: the back office's own lines count), every later one waits for this
    #: much quiet instead (owner 2026-10-23: no loop).
    hold_later_secs: float = 15.0
    hold_phrases: tuple[str, ...] = HOLD_PHRASES["de"]
    #: Empty: none.
    hold_longer: str = HOLD_LONGER["de"]
    #: Said when a stage failed and the turn got no reply. Empty: nothing.
    failed_turn: str = FAILED_TURN["de"]
    #: Said before the talk ends because its voice cannot go on.
    failed_talk: str = FAILED_TALK["de"]


def _mapping(raw, label: str, allowed: set[str]) -> dict:
    if not isinstance(raw, dict):
        raise ConfigError(f"{label} must be a mapping")
    unknown = sorted(str(k) for k in raw.keys() - allowed)
    if unknown:
        raise ConfigError(f"{label} has unknown fields: {', '.join(unknown)}")
    return raw


def _text(raw: dict, key: str, label: str, default: str | None = None) -> str:
    value = raw.get(key, default)
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{label}.{key} must be a nonempty string")
    return value.strip()


def _limits(schema: Mapping, key: str) -> tuple:
    """A setting's default, minimum and maximum, as the readers below take them."""
    return tuple(schema[key].get(word) for word in ("default", "minimum", "maximum"))


def _optional_text(raw: dict, key: str, label: str) -> str | None:
    value = raw.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ConfigError(f"{label}.{key} must be a string")
    return value.strip() or None


def _number(
    raw: dict, key: str, label: str, default: float, low: float, high: float
) -> float:
    value = raw.get(key, default)
    if (
        isinstance(value, bool)
        or not isinstance(value, int | float)
        or not math.isfinite(value)
        or not low <= value <= high
    ):
        raise ConfigError(f"{label}.{key} must be a number from {low} to {high}")
    return float(value)


def _integer(raw: dict, key: str, label: str, default: int, low: int, high: int) -> int:
    value = raw.get(key, default)
    if type(value) is not int or not low <= value <= high:
        raise ConfigError(f"{label}.{key} must be an integer from {low} to {high}")
    return value


def _unless_null(raw: dict, key: str, read, label: str, *limits):
    """The setting as ``read`` reads it; None when the profile says null."""
    if key in raw and raw[key] is None:
        return None
    return read(raw, key, label, *limits)


def _boolean(raw: dict, key: str, label: str, default: bool) -> bool:
    value = raw.get(key, default)
    if not isinstance(value, bool):
        raise ConfigError(f"{label}.{key} must be true or false")
    return value


def _base_url(raw: dict, label: str) -> str:
    try:
        return server_address(_text(raw, "base_url", label), f"{label}.base_url")
    except Refused as exc:
        raise ConfigError(str(exc)) from None


def _file(value: str, base: Path | None, label: str) -> Path:
    """A settings file, relative to the config file's directory; without a
    config file (the scripts read a profile directly) it must be absolute."""
    path = Path(value)
    if path.is_absolute():
        return path
    if base is None:
        raise ConfigError(f"{label} must be an absolute path")
    return base / path


def _key(raw: dict, label: str, base: Path | None) -> str | None:
    value = raw.get("api_key_file")
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ConfigError(f"{label}.api_key_file must be a nonempty string")
    path = _file(value.strip(), base, f"{label}.api_key_file")
    try:
        key = path.read_text().strip()
    except (OSError, UnicodeError, ValueError):
        raise ConfigError(f"cannot read {label}.api_key_file") from None
    if not key or any(c <= " " or c >= "\x7f" for c in key):
        raise ConfigError(
            f"{label}.api_key_file must hold one printable ASCII key without whitespace"
        )
    return key


def _extra_body(raw: dict, label: str) -> dict:
    value = raw.get("extra_body", {})
    if not isinstance(value, dict) or not all(isinstance(k, str) for k in value):
        raise ConfigError(f"{label}.extra_body must be a mapping")
    return dict(value)


_STAGE_KEYS = {
    "api",
    "base_url",
    "model",
    "api_key_file",
    "extra_body",
    "timeout_secs",
    "max_talks",
}


def _stage(raw, label: str, extra: set[str], base: Path | None) -> dict:
    raw = _mapping(raw, label, _STAGE_KEYS | extra)
    choices = APIS[label.rpartition(".")[2]]
    api = raw.get("api", choices[0])
    if api not in choices:
        raise ConfigError(f"{label}.api must be {' or '.join(choices)}")
    return {
        "api": api,
        "base_url": _base_url(raw, label),
        "model": _text(raw, "model", label),
        "api_key": _key(raw, label, base),
        "extra_body": _extra_body(raw, label),
        "timeout_secs": _number(
            raw, "timeout_secs", label, STAGE_TIMEOUT_SECS, 0.5, 60.0
        ),
        "max_talks": None
        if raw.get("max_talks") is None
        else _integer(raw, "max_talks", label, 1, 1, 10_000),
    }


def _stt(raw, label: str, base: Path | None) -> SttSettings:
    stage = _stage(raw, label, {"prompt"}, base)
    prompt = _optional_text(raw, "prompt", label)
    if prompt is not None and stage["api"] == "elevenlabs":
        raise ConfigError(
            f"{label}.prompt is not part of ElevenLabs' format; "
            "list the words under extra_body.keyterms"
        )
    return SttSettings(**stage, prompt=prompt)


def _llm(raw, label: str, base: Path | None) -> LlmSettings:
    stage = _stage(
        raw,
        label,
        {
            "temperature",
            "max_tokens",
            "max_tokens_field",
            "context_window",
            "note_role",
            "prewarm",
        },
        base,
    )
    role = raw.get("note_role", "system")
    if role not in {"system", "user", "developer"}:
        raise ConfigError(f"{label}.note_role must be system, user or developer")
    max_tokens_field = raw.get("max_tokens_field", "max_tokens")
    if max_tokens_field not in {"max_tokens", "max_completion_tokens"}:
        raise ConfigError(
            f"{label}.max_tokens_field must be max_tokens or max_completion_tokens"
        )
    return LlmSettings(
        **stage,
        temperature=_unless_null(
            raw, "temperature", _number, label, 0.3, *_limits(LLM, "temperature")[1:]
        ),
        max_tokens=_unless_null(
            raw, "max_tokens", _integer, label, *_limits(LLM, "max_output_tokens")
        ),
        max_tokens_field=max_tokens_field,
        context_window=None
        if raw.get("context_window") is None
        else _integer(raw, "context_window", label, 1024, 1024, 100_000_000),
        note_role=role,
        prewarm=_boolean(raw, "prewarm", label, own_server(stage["base_url"])),
    )


def _tts(raw, label: str, base: Path | None) -> TtsSettings:
    stage = _stage(
        raw,
        label,
        {
            "voice",
            "voices",
            "response_format",
            "sample_rate",
            "speed",
            "clause_chars",
            "cache_phrases",
        },
        base,
    )
    voice = raw.get("voice", "")
    if not isinstance(voice, str):
        raise ConfigError(f"{label}.voice must be a string")
    voices = raw.get("voices", {})
    if not isinstance(voices, dict) or not all(
        isinstance(k, str) and isinstance(v, str) and v.strip()
        for k, v in voices.items()
    ):
        raise ConfigError(f"{label}.voices must map voice names to voice names")
    response_format = raw.get("response_format", "pcm")
    if response_format not in {"pcm", "wav"}:
        raise ConfigError(f"{label}.response_format must be pcm or wav")
    speed = raw.get("speed")
    elevenlabs = stage["api"] == "elevenlabs"
    sample_rate = _integer(
        raw, "sample_rate", label, 16_000 if elevenlabs else 24_000, 8_000, 48_000
    )
    if elevenlabs:
        if not voice.strip():
            raise ConfigError(f"{label}.voice must be an ElevenLabs voice id")
        if response_format != "pcm":
            raise ConfigError(f"{label}.response_format must be pcm for elevenlabs")
        if sample_rate not in ELEVENLABS_RATES:
            raise ConfigError(
                f"{label}.sample_rate must be one of "
                f"{', '.join(map(str, ELEVENLABS_RATES))} for elevenlabs"
            )
        if not isinstance(stage["extra_body"].get("voice_settings", {}), dict):
            raise ConfigError(f"{label}.extra_body.voice_settings must be a mapping")
    return TtsSettings(
        **stage,
        voice=voice.strip(),
        voices={k: v.strip() for k, v in voices.items()},
        response_format=response_format,
        sample_rate=sample_rate,
        speed=None
        if speed is None
        else _number(
            raw,
            "speed",
            label,
            *_limits(SETTINGS["tts"][stage["api"]]["properties"], "speed"),
        ),
        clause_chars=_integer(raw, "clause_chars", label, 30, 0, 500),
        cache_phrases=_boolean(raw, "cache_phrases", label, True),
    )


def _turn(raw, label: str, base: Path | None) -> TurnSettings:
    raw = _mapping(raw, label, set(TurnSettings.__dataclass_fields__))
    model_file = _optional_text(raw, "vad_model_file", label)
    if model_file is not None:
        path = _file(model_file, base, f"{label}.vad_model_file")
        if not path.is_file():
            raise ConfigError(f"{label}.vad_model_file must be an existing file")
        model_file = str(path)
    numbers = {
        key: _number(raw, key, label, *_limits(TURN, key))
        for key, schema in TURN.items()
        if schema["type"] == "number"
    }
    return TurnSettings(
        vad_model_file=model_file,
        smart_turn=_boolean(raw, "smart_turn", label, TURN["smart_turn"]["default"]),
        **numbers,
    )


def _barge_in(raw, label: str, language: str) -> BargeInSettings:
    raw = _mapping(raw, label, {"min_speech_secs", "min_words", "backchannels"})
    words = raw.get("backchannels")
    if words is None:
        words = BACKCHANNELS[language]
    elif not isinstance(words, list) or not all(
        isinstance(w, str) and w.strip() for w in words
    ):
        raise ConfigError(f"{label}.backchannels must be a list of words")
    return BargeInSettings(
        min_speech_secs=_number(
            raw, "min_speech_secs", label, *_limits(BARGE_IN, "min_speech_secs")
        ),
        min_words=_integer(raw, "min_words", label, *_limits(BARGE_IN, "min_words")),
        backchannels=tuple(w.strip().lower() for w in words),
    )


def _phrase(value, label: str) -> str:
    if not isinstance(value, str):
        raise ConfigError(f"{label} must be a string")
    if len(value.strip()) > HOLD_MAX_CHARS:
        raise ConfigError(f"{label} must be at most {HOLD_MAX_CHARS} characters")
    return value.strip()


def _sentences(raw: dict, key: str, label: str, default: str) -> str:
    """Text the voice prepares; empty for none."""
    value = raw.get(key, default)
    if not isinstance(value, str):
        raise ConfigError(f"{label}.{key} must be a string")
    return value.strip()


def _phrases(
    raw: dict, key: str, label: str, default: tuple[str, ...], most: int | None = None
) -> tuple[str, ...]:
    value = raw.get(key)
    if value is None:
        return default
    if not isinstance(value, list):
        raise ConfigError(f"{label}.{key} must be a list of sentences")
    if most is not None and len(value) > most:
        raise ConfigError(f"{label}.{key} must have at most {most} sentences")
    phrases = tuple(_phrase(p, f"{label}.{key}[]") for p in value)
    if not all(phrases):
        raise ConfigError(f"{label}.{key} must not hold an empty sentence")
    return phrases


_PROFILE_KEYS = {
    "stt",
    "llm",
    "tts",
    "language",
    "checking_phrases",
    "person_phrases",
    "filler",
    "turn",
    "barge_in",
    "playout_lead_ms",
    "prompt",
    "hold_after_secs",
    "hold_max",
    "hold_later_secs",
    "hold_phrases",
    "hold_longer",
    "failed_turn",
    "failed_talk",
}


def parse_settings(name: str, raw: dict, base: Path | None = None) -> CascadeSettings:
    """Validate one profile's settings (without ``engine``); ConfigError if unusable.

    Relative files resolve against ``base``, the config file's directory."""
    label = f"profile {name}"
    raw = _mapping(raw, label, _PROFILE_KEYS)
    for stage in ("stt", "llm", "tts"):
        if stage not in raw:
            raise ConfigError(f"{label} needs {stage}")
    prompt = raw.get("prompt", "")
    if not isinstance(prompt, str):
        raise ConfigError(f"{label}.prompt must be a string")
    return CascadeSettings(
        name=name,
        stt=_stt(raw["stt"], f"{label}.stt", base),
        llm=_llm(raw["llm"], f"{label}.llm", base),
        tts=_tts(raw["tts"], f"{label}.tts", base),
        playout_lead_ms=_integer(raw, "playout_lead_ms", label, 200, 40, 2000),
        prompt=prompt.strip(),
        **_talk(raw, label, base),
    )


def _talk(raw: dict, label: str, base: Path | None) -> dict:
    """The settings of the talk itself, beside its three stages."""
    language = _text(raw, "language", label, "de").lower()
    if language not in LANGUAGE_NAMES:
        raise ConfigError(
            f"{label}.language must be one of {', '.join(sorted(LANGUAGE_NAMES))}"
        )
    filler = raw.get("filler", FILLERS[language])
    if not isinstance(filler, str):
        raise ConfigError(f"{label}.filler must be a string (empty for none)")
    return {
        "language": language,
        **{
            key: _phrases(raw, key, label, default[language], TALK[key]["maxItems"])
            for key, default in (
                ("checking_phrases", CHECKING_PHRASES),
                ("person_phrases", PERSON_PHRASES),
            )
        },
        "filler": filler.strip(),
        "turn": _turn(raw.get("turn", {}), f"{label}.turn", base),
        "barge_in": _barge_in(raw.get("barge_in", {}), f"{label}.barge_in", language),
        "hold_after_secs": _number(
            raw, "hold_after_secs", label, *_limits(TALK, "hold_after_secs")
        ),
        "hold_max": _integer(raw, "hold_max", label, *_limits(TALK, "hold_max")),
        "hold_later_secs": _number(
            raw, "hold_later_secs", label, *_limits(TALK, "hold_later_secs")
        ),
        "hold_phrases": _phrases(raw, "hold_phrases", label, HOLD_PHRASES[language]),
        "hold_longer": _phrase(
            raw.get("hold_longer", HOLD_LONGER[language]), f"{label}.hold_longer"
        ),
        "failed_turn": _sentences(raw, "failed_turn", label, FAILED_TURN[language]),
        "failed_talk": _sentences(raw, "failed_talk", label, FAILED_TALK[language]),
    }


#: What the operator adds to every pushed voice (``pipeline_defaults``).
_PIPELINE_DEFAULTS = {"turn", "playout_lead_ms"}


@dataclass(frozen=True)
class PipelineDefaults:
    """The operator's part of a pushed voice: a file of the gateway's machine,
    and how far playback runs ahead there."""

    vad_model_file: str | None = None
    playout_lead_ms: int = 200


def pipeline_defaults(raw, base: Path | None = None) -> PipelineDefaults:
    """``pipeline_defaults`` of the gateway's configuration."""
    label = "pipeline_defaults"
    raw = _mapping(raw, label, _PIPELINE_DEFAULTS)
    turn = _mapping(raw.get("turn", {}), f"{label}.turn", {"vad_model_file"})
    return PipelineDefaults(
        _turn(turn, f"{label}.turn", base).vad_model_file,
        _integer(raw, "playout_lead_ms", label, 200, 40, 2000),
    )


def _pushed_stage(stage: Mapping) -> dict:
    """What every stage of a checked message has in common."""
    return {
        "base_url": stage["base_url"],
        "model": stage["model"],
        "api": stage["api"],
        "api_key": stage.get("api_key"),
        "timeout_secs": float(stage.get("timeout_secs", STAGE_TIMEOUT_SECS)),
        "max_talks": stage.get("max_talks"),
        "not_taken": tuple(stage.get("not_taken", ())),
    }


#: ElevenLabs' settings that stand in ``voice_settings`` of a request.
_VOICE_SETTINGS = {
    "stability",
    "similarity_boost",
    "speed",
    "style",
    "use_speaker_boost",
    "clone_strength",
}


def _pushed_llm(stage: Mapping) -> LlmSettings:
    """The request's fields are finished; the two the gateway itself changes
    (the warm-up asks for one token) go where a profile has them."""
    fields = dict(stage.get("request_fields", {}))
    completion = "max_completion_tokens" in fields
    length = "max_completion_tokens" if completion else "max_tokens"
    return LlmSettings(
        **_pushed_stage(stage),
        temperature=fields.pop("temperature", None),
        max_tokens=fields.pop(length, None),
        max_tokens_field=length,
        extra_body=fields,
        context_window=stage.get("context_window"),
        note_role=stage.get("note_role", "system"),
        prewarm=stage.get("prewarm", own_server(stage["base_url"])),
    )


def _pushed_tts(stage: Mapping) -> TtsSettings:
    elevenlabs = stage["api"] == "elevenlabs"
    body = dict(stage.get("settings", {}))
    fields = dict(stage.get("request_fields", {}))
    if elevenlabs:
        nested = {name: body.pop(name) for name in _VOICE_SETTINGS & body.keys()}
        nested |= fields.pop("voice_settings", None) or {}
        body["voice_settings"] = nested
    return TtsSettings(
        **_pushed_stage(stage),
        voice=stage.get("voice", ""),
        response_format=stage.get("response_format", "pcm"),
        sample_rate=stage.get("sample_rate", 16_000 if elevenlabs else 24_000),
        extra_body={**body, **fields},
    )


def pushed_settings(push: Mapping, defaults: PipelineDefaults) -> CascadeSettings:
    """The settings of a message that ``shared.live_voice.check_push`` let
    through. A stage's settings become fields of its requests, and the catalog
    row's own fields win over them."""
    talk = _talk(dict(push), "pipeline", None)
    talk["turn"] = replace(talk["turn"], vad_model_file=defaults.vad_model_file)
    stt = push["stt"]
    return CascadeSettings(
        name=push["model"],
        stt=SttSettings(
            **_pushed_stage(stt),
            extra_body={**stt.get("settings", {}), **stt.get("request_fields", {})},
        ),
        llm=_pushed_llm(push["llm"]),
        tts=_pushed_tts(push["tts"]),
        playout_lead_ms=defaults.playout_lead_ms,
        **talk,
    )

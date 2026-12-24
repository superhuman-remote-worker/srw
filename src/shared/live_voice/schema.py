"""The settings of a voice as JSON Schemas; browser_live_talk.md §4.11.

One schema per stage and format. The Cockpit draws its form from them, SRW
checks a stored voice with them and the gateway a pushed one, and the gateway's
own profiles take their ranges and defaults from here.

:func:`check` knows the few JSON Schema words used here, so that the gateway
needs no further library. ``x-srw-group`` is the form's (settings few people
need). A setting without a ``default`` is not sent when it is not set.
"""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any
from urllib.parse import urlsplit

STAGES = ("stt", "llm", "tts")
#: The formats a stage can speak, its default first.
APIS = {
    "stt": ("openai-transcriptions", "elevenlabs"),
    "llm": ("openai-chat",),
    "tts": ("openai-speech", "elevenlabs"),
}
LANGUAGES = ("de", "en")
ADVANCED = {"x-srw-group": "Advanced"}
#: A holding sentence is short, so that the gateway keeps its sound.
HOLD_MAX_CHARS = 80


class Refused(ValueError):
    """A setting that cannot be used. ``at`` is its path, ``reason`` goes on
    after it ("must be a number from 0.7 to 1.2") and never repeats the value,
    which may be a key."""

    def __init__(self, at: str, reason: str):
        super().__init__(f"{at} {reason}")
        self.at = at
        self.reason = reason


def _object(properties: dict, required: tuple[str, ...] = ()) -> dict:
    schema = {
        "type": "object",
        "properties": properties,
        "additionalProperties": False,
    }
    return {**schema, "required": list(required)} if required else schema


def _number(low: float, high: float, **more: Any) -> dict:
    return {"type": "number", "minimum": low, "maximum": high, **more}


def _integer(low: int, high: int, **more: Any) -> dict:
    return {"type": "integer", "minimum": low, "maximum": high, **more}


def _text(longest: int, **more: Any) -> dict:
    return {"type": "string", "maxLength": longest, **more}


#: A name of a model or a voice: printable, without spaces around it.
NAME = _text(
    200,
    minLength=1,
    pattern=r"^[^\s\x00-\x1f\x7f]([^\x00-\x1f\x7f]*[^\s\x00-\x1f\x7f])?$",
)

#: What a person sets on the recognition and on the voice, per format.
SETTINGS: dict[str, dict[str, dict]] = {
    "stt": {
        "openai-transcriptions": _object(
            {
                "prompt": _text(4096, description="Words it should know, as a text."),
                "keywords": {
                    "type": "array",
                    "maxItems": 1000,
                    "items": _text(200, minLength=1, pattern=r"^[^<>\r\n]+$"),
                    "description": "Words it should know (gpt-transcribe).",
                },
                "temperature": _number(0, 1, **ADVANCED),
            }
        ),
        "elevenlabs": _object(
            {
                "keyterms": {
                    "type": "array",
                    "maxItems": 1000,
                    "items": _text(
                        50,
                        minLength=1,
                        pattern=r"^[^\s<>{}\[\]\\]+( [^\s<>{}\[\]\\]+){0,4}$",
                    ),
                    "description": "Words it should know: up to 5 words and 50 "
                    "characters each. ElevenLabs charges 20 % more with them.",
                },
                "no_verbatim": {
                    "type": "boolean",
                    "description": "Leave out filler words and false starts.",
                },
                "temperature": _number(0, 2, **ADVANCED),
            }
        ),
    },
    "tts": {
        "openai-speech": _object(
            {
                "speed": _number(0.25, 4),
                "instructions": _text(
                    4096, description="How it should speak, where the server reads it."
                ),
            }
        ),
        "elevenlabs": _object(
            {
                "stability": _number(0, 1),
                "similarity_boost": _number(0, 1),
                "speed": _number(0.7, 1.2),
                "style": _number(0, 1),
                "use_speaker_boost": {"type": "boolean", **ADVANCED},
                "clone_strength": _number(0, 1, **ADVANCED),
                "apply_text_normalization": {
                    "enum": ["auto", "on", "off"],
                    "description": "Write out numbers and dates before speaking.",
                    **ADVANCED,
                },
                "seed": _integer(0, 4_294_967_295, **ADVANCED),
            }
        ),
    },
}

#: The talking model's short list. ``shared.runtime`` turns it into request
#: fields with the model family's table.
LLM = {
    "thinking": {
        "enum": ["off", "on", "server"],
        "default": "off",
        "description": (
            "server: send nothing about it. Right for a server that already has "
            "thinking off, such as llama.cpp with `--reasoning-budget 0`."
        ),
        **ADVANCED,
    },
    "temperature": _number(0, 2),
    "top_p": _number(0.01, 1, **ADVANCED),
    "top_k": {"type": "integer", "minimum": 0, **ADVANCED},
    "max_output_tokens": _integer(
        16, 4096, default=300, description="The longest reply, in tokens."
    ),
}

#: When the person's turn ends.
TURN = {
    "vad_confidence": _number(0.05, 0.99, default=0.7, **ADVANCED),
    "vad_start_secs": _number(0.05, 1.0, default=0.2, **ADVANCED),
    "vad_stop_secs": _number(0.05, 2.0, default=0.2, **ADVANCED),
    "vad_min_volume": _number(0.0, 1.0, default=0.6, **ADVANCED),
    "smart_turn": {"type": "boolean", "default": True, **ADVANCED},
    "smart_turn_stop_secs": _number(
        0.3, 10.0, default=2.0, description="The longest wait at a pause."
    ),
    "speech_timeout_secs": _number(0.1, 5.0, default=0.6, **ADVANCED),
}
#: What interrupts the voice. ``backchannels``: the words that do not; the
#: default follows the language.
BARGE_IN = {
    "min_speech_secs": _number(0.0, 3.0, default=0.5),
    "min_words": _integer(1, 10, default=2),
    "backchannels": {
        "type": "array",
        "maxItems": 300,
        "items": _text(80, minLength=1, pattern=r"\S"),
    },
}


def _handover_phrases(description: str) -> dict:
    return {
        "type": "array",
        "maxItems": 5,  # they stand in the talking model's rules
        "items": _text(HOLD_MAX_CHARS, minLength=1, pattern=r"\S"),
        "description": description,
    }


#: The talk itself. The sentences' defaults follow the language.
TALK = {
    "language": {"enum": list(LANGUAGES), "default": "de"},
    "turn": _object(TURN),
    "barge_in": _object(BARGE_IN),
    "checking_phrases": _handover_phrases(
        "What it may say when it looks something up; it picks one. "
        "None: in its own words."
    ),
    "person_phrases": _handover_phrases(
        "What it may say when the caller wants a person; it picks one. No "
        "promise: whether they are put through is decided afterwards."
    ),
    "filler": _text(
        HOLD_MAX_CHARS,
        description="Said when it looks something up and said nothing itself.",
    ),
    "hold_after_secs": _number(0.0, 60.0, default=6.0),
    "hold_max": _integer(0, 10, default=2, **ADVANCED),
    "hold_later_secs": _number(0.0, 120.0, default=15.0, **ADVANCED),
    "hold_phrases": {
        "type": "array",
        "maxItems": 20,
        "items": _text(HOLD_MAX_CHARS, minLength=1, pattern=r"\S"),
    },
    "hold_longer": _text(HOLD_MAX_CHARS),
    "failed_turn": _text(300, description="Said when it did not understand."),
    "failed_talk": _text(300, description="Said before it ends because it failed."),
}

#: Short German backchannels a caller says while the voice talks. While the
#: voice speaks, a stretch that is only these is not a turn.
GERMAN_BACKCHANNELS = (
    "ja",
    "jaja",
    "ja ja",
    "jo",
    "joa",
    "jep",
    "jup",
    "mhm",
    "mh",
    "hm",
    "hmm",
    "aha",
    "achso",
    "ach so",
    "okay",
    "ok",
    "genau",
    "gut",
    "richtig",
    "stimmt",
    "klar",
    "verstehe",
    "alles klar",
    "ja genau",
    "ah ja",
    "ah okay",
)
BACKCHANNELS = {"de": GERMAN_BACKCHANNELS, "en": ()}
#: What the talking model is told to say when it hands a request on: that it
#: checks, or that it asks for a person (never that it puts them through).
CHECKING_PHRASES = {
    "de": ("Einen Moment, ich schaue nach.",),
    "en": ("One moment, I'll check.",),
}
PERSON_PHRASES = {
    "de": ("Einen Moment, ich frage nach.",),
    "en": ("One moment, I'll ask.",),
}
#: Said when a request is handed on and the talking model said nothing.
FILLERS = {"de": "Einen Moment, ich schaue nach.", "en": "One moment."}
#: What the voice says while the back office takes long (``hold_phrases``):
#: short, so the phrase cache keeps their audio.
HOLD_PHRASES = {
    "de": (
        "Einen kleinen Moment noch, bitte.",
        "Ich bin gleich so weit.",
        "Ich habe gleich eine Antwort für Sie.",
        "Danke für Ihre Geduld, nur noch einen Moment.",
    ),
    "en": (
        "Just a moment longer, please.",
        "I'm almost there.",
        "I should have your answer in just a moment.",
        "Thanks for your patience, just a moment more.",
    ),
}
#: Said once after ``hold_max`` of them (``hold_longer``).
HOLD_LONGER = {
    "de": "Es dauert leider etwas länger, bitte bleiben Sie dran.",
    "en": "This is taking a little longer, please stay on the line.",
}
#: Said when a stage failed: once for a turn that got no reply
#: (``failed_turn``), once before the talk ends (``failed_talk``).
FAILED_TURN = {
    "de": "Das habe ich gerade nicht verstanden, bitte noch einmal.",
    "en": "Sorry, I didn't catch that, please say it again.",
}
FAILED_TALK = {
    "de": "Entschuldigung, es gibt eine Störung. Bitte versuchen Sie es später noch einmal.",
    "en": "Sorry, there is a technical problem. Please try again later.",
}
SENTENCES = {
    "checking_phrases": CHECKING_PHRASES,
    "person_phrases": PERSON_PHRASES,
    "filler": FILLERS,
    "hold_phrases": HOLD_PHRASES,
    "hold_longer": HOLD_LONGER,
    "failed_turn": FAILED_TURN,
    "failed_talk": FAILED_TALK,
}


_TYPES = {
    "object": (Mapping, "a mapping"),
    "array": (list, "a list"),
    "string": (str, "a text"),
    "boolean": (bool, "true or false"),
    "integer": (int, "an integer"),
    "number": ((int, float), "a number"),
}


def check(schema: Mapping[str, Any], value: Any, at: str) -> Any:
    """``value`` as a copy if it fits ``schema``, else :class:`Refused` for the
    first thing that does not. YAML reads a bare ``on`` and ``off`` as true and
    false; where the two words are choices they are meant."""
    choices = schema.get("enum")
    if choices is not None:
        if isinstance(value, bool) and {"on", "off"} <= set(choices):
            value = "on" if value else "off"
        if not any(type(value) is type(c) and value == c for c in choices):
            raise Refused(at, f"must be one of {', '.join(map(str, choices))}")
        return value
    kind = schema["type"]
    expected, name = _TYPES[kind]
    if (
        not isinstance(value, expected)
        or (isinstance(value, bool) and kind != "boolean")
        or (isinstance(value, float) and not math.isfinite(value))
    ):
        raise Refused(at, f"must be {name}{_range(schema)}")
    if kind in ("integer", "number"):
        low, high = schema.get("minimum"), schema.get("maximum")
        if (low is not None and value < low) or (high is not None and value > high):
            raise Refused(at, f"must be {name}{_range(schema)}")
    elif kind == "string":
        _check_text(schema, value, at)
    elif kind == "array":
        if len(value) > schema.get("maxItems", len(value)):
            raise Refused(at, f"must have at most {schema['maxItems']} entries")
        return [check(schema["items"], v, f"{at}[{i}]") for i, v in enumerate(value)]
    elif kind == "object":
        return _check_object(schema, value, at)
    return value


def server_address(value: Any, at: str) -> str:
    """A model server's address without a slash at its end."""
    url = check(_text(2000, minLength=1), value, at).strip().rstrip("/")
    # Looked at by hand first: ``urlsplit`` remembers what it was given, and
    # these parts may be a password or a key.
    host = (url.partition("//")[2] or url).partition("/")[0]
    usable = not ("@" in host or "?" in url or "#" in url)
    try:
        parts = urlsplit(url if usable else "")
        usable = parts.scheme in {"http", "https"} and bool(parts.hostname)
        _ = parts.port
    except ValueError:
        usable = False
    if not usable:
        raise Refused(
            at, "must be an http(s) URL without credentials, query or fragment"
        )
    return url


def _range(schema: Mapping[str, Any]) -> str:
    low, high = schema.get("minimum"), schema.get("maximum")
    if low is None and high is None:
        return ""
    return f" from {low}" if high is None else f" from {low} to {high}"


def _check_text(schema: Mapping[str, Any], value: str, at: str) -> None:
    if len(value) < schema.get("minLength", 0):
        raise Refused(at, "must not be empty")
    if len(value) > schema.get("maxLength", len(value)):
        raise Refused(at, f"must be at most {schema['maxLength']} characters")
    pattern = schema.get("pattern", "")
    if pattern.endswith("$"):  # which allows a line break after it in Python
        pattern = pattern[:-1] + r"\Z"
    if re.search(pattern, value) is None:
        raise Refused(at, "has a form or characters it cannot have")


def _check_object(schema: Mapping[str, Any], value: Mapping, at: str) -> dict:
    properties = schema.get("properties", {})
    if schema.get("additionalProperties") is False:
        for name in value:
            if name not in properties:
                known = ", ".join(properties) or "none"
                raise Refused(
                    f"{at}.{str(name)[:40]}", f"is not a field here (they are: {known})"
                )
    elif not all(isinstance(name, str) for name in value):
        raise Refused(at, "must have texts as names")
    for name in schema.get("required", ()):
        if name not in value:
            raise Refused(f"{at}.{name}", "is missing")
    return {
        name: check(properties[name], each, f"{at}.{name}")
        if name in properties
        else each
        for name, each in value.items()
    }

"""Trying a voice out: what is kept with it, and the message to the gateway;
browser_live_talk.md §4.11 step 3.

A voice may keep a ``test`` block beside its ``engine`` and ``prompt``: what the
assistant should know in a test (``knows``), sentences a caller might say with a
mark each (``situations``), and what a stand-in answers when the voice hands one
over (``answers``, ``answer``). No talk and no job ever sees it.

``POST /v1/live/tests`` (docs/voice-gateway.md, "Trying a voice out") takes the
finished texts, the stand-in's ``script`` and the situations. Unknown fields are
refused in both, and so is a word without a letter or a digit: a typing error
must not leave a check that finds nothing and stays green.
"""

from __future__ import annotations

import copy
from collections.abc import Mapping
from typing import Any

from shared.live_voice.push import check_push
from shared.live_voice.schema import (
    NAME,
    Refused,
    _integer,
    _number,
    _object,
    _text,
    check,
)

#: What a gateway that can test announces as ``tests`` in ``GET /v1/models``.
TESTS_VERSION = 1
#: The longest message a gateway reads.
MAX_TEST_BYTES = 256 * 1024
#: The longest test, whatever its script says.
MAX_TEST_SECONDS = 300
MAX_SITUATIONS = 50
MAX_RUNS = 15
RUNS = 5
#: How long the stand-in takes for an answer in a talk: the median of a real
#: job on k3d, so that the holding sentences are heard as well.
ANSWER_DELAY_SECS = 7.0
#: The two tests of ``POST /v1/live/tests``: sentences judged by their marks, or
#: one look at each of the voice's servers.
SITUATIONS, QUICK = "situations", "quick"
MODES = (SITUATIONS, QUICK)
#: The steps of a quick check in their order, and whose server each one asks.
STEPS = {"speak": "tts", "hear": "stt", "answer": "llm", "hand_over": "llm"}
#: What each does not show.
NOT_TESTED = {
    SITUATIONS: ("hearing", "speed", "sound"),
    QUICK: ("microphone", "situations", "sound"),
}

#: The marks of a situation: whether the voice has to hand it over.
MUST, MUST_NOT, EITHER = "must", "must_not", "either"
MARKS = (MUST, MUST_NOT, EITHER)

#: What the stand-in answers when nothing else fits.
DEFAULT_ANSWER = {"de": "Das ist erledigt.", "en": "That is done."}

_SENTENCE = _text(1000, minLength=1, pattern=r"\S")
_ANSWER = _text(1500, minLength=1, pattern=r"\S")
#: ``a|b`` for either; each with something that can be found.
_WORDS = {
    "type": "array",
    "maxItems": 20,
    "items": _text(200, minLength=1, pattern=r"^[^|]*\w[^|]*(\|[^|]*\w[^|]*)*$"),
}

SITUATION = _object(
    {
        "say": {**_SENTENCE, "description": "What a caller says."},
        "handover": {
            "enum": list(MARKS),
            "description": "Whether the voice must hand it over.",
        },
        "must_say": {
            **_WORDS,
            "description": "Words the voice must say, the answer it passes on "
            "included; a|b for either.",
        },
        "must_not_say": {**_WORDS, "description": "Words it must not say."},
        "answer": {
            **_ANSWER,
            "description": "What comes back when it hands this over.",
        },
    },
    ("say", "handover"),
)
_SITUATIONS = {"type": "array", "maxItems": MAX_SITUATIONS, "items": SITUATION}
_ANSWERS = {
    "answers": {
        "type": "array",
        "maxItems": MAX_SITUATIONS,
        "items": _object(
            {"keywords": _WORDS, "answer": _ANSWER}, ("keywords", "answer")
        ),
        "description": "Prepared answers: the first whose words the caller said.",
    },
    "answer": {**_ANSWER, "description": "The answer when no other fits."},
}

_LONG = _text(48_000)
#: One of: the name of an example SRW ships, a live automation, own texts.
KNOWS = _object(
    {
        "example": NAME,
        "automation": NAME,
        "persona": _LONG,
        "facts": _LONG,
        "greeting": _text(1400),
    }
)

#: The ``test`` block of a stored voice.
TEST_SCHEMA = _object({"knows": KNOWS, "situations": _SITUATIONS, **_ANSWERS})

SCRIPT = _object(
    {
        "greeting": _text(2000, description="The greeting instruction of a talk."),
        **_ANSWERS,
        "delay_s": _number(0, 60, default=ANSWER_DELAY_SECS),
        "max_duration_s": _integer(1, MAX_TEST_SECONDS, default=MAX_TEST_SECONDS),
    }
)


def _open(properties: dict, required: tuple[str, ...] = ()) -> dict:
    """An object of the talk's accept, where unknown fields stay allowed."""
    return {"type": "object", "properties": properties, "required": list(required)}


_SESSION = _open(
    {
        "type": {"enum": ["live"]},
        "model": NAME,
        "instructions": _LONG,
        "audio": _open({"output": _open({"voice": {"type": "string"}})}),
        "delegation": _open({"type": {"enum": ["client"]}}, ("type",)),
    },
    ("type", "model", "delegation"),
)
#: What a test and a talk with the stand-in have in common.
_VOICE = {"session": _SESSION, "pipeline": {"type": "object"}, "script": SCRIPT}
_MODE = {"mode": {"enum": list(MODES), "default": SITUATIONS}}
REQUEST_SCHEMA = _object(
    {
        **_VOICE,
        **_MODE,
        "situations": _SITUATIONS,
        "runs": _integer(1, MAX_RUNS, default=RUNS),
    },
    ("session", "situations"),
)
#: The quick check brings its own sentences.
QUICK_SCHEMA = _object(
    {"session": _SESSION, "pipeline": {"type": "object"}, **_MODE}, ("session",)
)
TALK_SCHEMA = _object(_VOICE, ("session",))


def _defaults(schema: Mapping[str, Any]) -> dict:
    return {
        name: each["default"]
        for name, each in schema["properties"].items()
        if "default" in each
    }


def _check_answers(block: Mapping[str, Any], at: str) -> None:
    """An answer without words would stand before every later one."""
    for index, entry in enumerate(block.get("answers") or ()):
        if not entry["keywords"]:
            raise Refused(f"{at}.answers[{index}].keywords", "must name a word")


def check_test(test: Any, at: str = "test") -> dict:
    """The ``test`` block as it is stored, or :class:`Refused`."""
    checked = check(TEST_SCHEMA, test, at)
    knows = checked.get("knows") or {}
    for name in ("example", "automation"):
        if name in knows and len(knows) > 1:
            raise Refused(f"{at}.knows.{name}", "stands alone, without other texts")
    _check_answers(checked, at)
    return copy.deepcopy(checked)


def _check_voice(body: Any, schema: Mapping[str, Any]) -> dict:
    try:
        checked = check(schema, body, "test")
        script = {**_defaults(SCRIPT), **checked.get("script", {})}
        _check_answers(script, "test.script")
    except Refused as exc:
        raise Refused(exc.at.removeprefix("test."), exc.reason) from None
    checked["script"] = script
    if "pipeline" in checked:
        if "backup" in checked["pipeline"]:
            raise Refused(
                "pipeline.backup", "is not part of a test: it tries one voice"
            )
        try:
            checked["pipeline"] = check_push(checked["pipeline"])
        except Refused as exc:
            raise Refused(f"pipeline.{exc.at}", exc.reason) from None
        if checked["pipeline"]["model"] != checked["session"]["model"]:
            raise Refused("session.model", "must be the name pipeline.model gives")
    return checked


def check_test_request(body: Any) -> dict:
    """The message of a test in text with its defaults, or :class:`Refused`.
    Its path begins at the message (``situations[0].handover``)."""
    if isinstance(body, Mapping) and body.get("mode") == QUICK:
        return _check_voice(body, QUICK_SCHEMA)
    checked = _check_voice(body, REQUEST_SCHEMA)
    if not checked["situations"]:
        raise Refused("situations", "must hold at least one")
    return {**_defaults(REQUEST_SCHEMA), **checked}


def check_test_talk(body: Any) -> dict:
    """The same for a talk with the stand-in, which has no situations."""
    return _check_voice(body, TALK_SCHEMA)

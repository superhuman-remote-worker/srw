"""What a single model does not take although its format has it;
browser_live_talk.md §4.11.

A setting of a voice that its model does not take is not refused, or nobody
could try another model: it is not sent, and said. The providers do not tell
these exceptions, so they are kept here, by the start of the model's name (the
longest one that fits counts; ``""`` is every other model). A model that is not
in the table takes everything its format has. An admin adds names for a server
SRW does not know (``not_taken`` beside the stage).
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping

#: Per format, start of the model's name, and names of settings. ``language``
#: is the talk's own.
NOT_TAKEN: dict[str, dict[str, tuple[str, ...]]] = {
    "openai-transcriptions": {"": ("keywords",), "gpt-transcribe": ()},
    "openai-speech": {"tts-1": ("instructions",)},
    "elevenlabs": {
        "eleven_v4": ("speed", "style", "use_speaker_boost"),
        "eleven_v3": (
            "speed",
            "style",
            "use_speaker_boost",
            "similarity_boost",
            "clone_strength",
        ),
        "eleven_multilingual_v2": ("clone_strength", "language"),
        "eleven_flash_v2_5": ("clone_strength", "style", "use_speaker_boost"),
    },
}

#: Models of OpenAI's format that are told the language as a list
#: (``languages``) and must not get ``language`` beside it.
LANGUAGE_LISTED = ("gpt-transcribe",)


def not_taken(api: str, model: str, more: Iterable[str] = ()) -> tuple[str, ...]:
    """The settings ``model`` does not take, ``more`` from its catalog row."""
    models = NOT_TAKEN.get(api, {})
    start = max(filter(model.startswith, models), key=len, default=None)
    known = models[start] if start is not None else ()
    return tuple(dict.fromkeys((*known, *more)))


def left_out(
    api: str, model: str, more: Iterable[str], given: Mapping[str, object]
) -> list[str]:
    """The settings among ``given`` that are set and ``model`` does not take."""
    return [name for name in not_taken(api, model, more) if given.get(name) is not None]

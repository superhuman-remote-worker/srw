"""What a voice is made of, and the one check of a ``live`` block.

A ``live`` block stands in two places. The roster entry of a live job's expert
(``subagents.roster.<name>`` with ``driver: live``) says who the assistant is
and what it knows: persona, facts, greeting, fixed sentences. A stored voice
(an expert with ``driver: live`` at its top) says what the voice is made of
and how it speaks: ``engine`` and ``prompt``. Beside them it may keep ``test``,
sentences to try it out with, which no job and no talk ever gets
(:mod:`shared.live_voice.tryout`). An entry may also hold ``engine`` and
``prompt`` itself, or take them from a stored voice by ``$ref``.

:func:`set_voice` puts a chosen voice into the entry: always both parts, never
merged with the ones before. Every way in (REST, ``srw apply``, an inline
definition, a roster entry) is checked here, and here only.

Design: knowledge-base/knowledge/features/browser_live_talk.md §4.11 step 2.
"""

from __future__ import annotations

import copy
import re
from dataclasses import dataclass, replace
from typing import Any, Iterator, Mapping

from shared.live_voice import STAGES, Refused, check_engine
from shared.live_voice.tryout import check_test
from shared.runtime.core.expert_resolution import reserved_prompt_tokens

#: The only ``driver`` an expert or a roster entry may name.
LIVE_DRIVER = "live"
#: The two parts of a voice.
VOICE_KEYS = ("engine", "prompt")
#: What a voice is tried out with. It belongs to the voice alone.
VOICE_TEST_KEY = "test"
#: What the job's side writes, and the server's copy of the job's
#: ``voice_prompt``: the resolver puts it on the frozen entry.
VOICE_PROMPT_KEY = "voice_prompt"
#: Written beside a frozen ``engine`` of three models: the settings its models do
#: not take, as paths (``tts.settings.speed``). For people; nothing reads it.
NOT_SENT_KEY = "engine_not_sent"
#: Written beside a frozen ``engine`` that is the installation's primary voice.
PRIMARY_KEY = "engine_is_primary"
LIVE_TEXT_KEYS = ("fallback", "follow_up", "goodbye")
#: The fields of an engine that is one model: GPT-Live, or a voice that is
#: installed in the voice gateway.
ENGINE_MODEL_KEYS = ("model", "voice", "voice_label", "speech_eagerness")
SPEECH_EAGERNESS = ("low", "medium", "high")
#: The parts of an engine put together from three models: recognition, talking
#: model, voice. Their fields stand in ``shared.live_voice``.
ENGINE_STAGES = STAGES
#: Where a voice may be named by someone who picks it (a job, an automation).
IS_A_VOICE = "this is a voice; choose it under Voice"

_FILE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$")
#: What an expert's config may carry beside ``driver`` and ``live``: words for
#: people and for the editor, nothing a talk would read.
_VOICE_EXPERT_KEYS = frozenset(
    {"$schema", "$comment", "display_name", "description", "icon", "color", "tags"}
)
_JOBS_PART = (
    "belongs to the live job, so that it stays when the voice is changed: write "
    "it in the live entry of the job's expert (subagents.roster.<name>.live) or "
    "in the job's voice_prompt"
)
#: Fields somebody may look for in a voice, and where they are written.
_NOT_IN_A_VOICE = {
    "persona": f"who the assistant is {_JOBS_PART}",
    "persona_file": f"who the assistant is {_JOBS_PART}",
    "facts": f"what the assistant knows {_JOBS_PART}",
    "facts_file": f"what the assistant knows {_JOBS_PART}",
    "greeting": (
        "the greeting belongs to the live job, because it names who answers: "
        "write it in the live entry of the job's expert "
        "(subagents.roster.<name>.live.greeting)"
    ),
    "texts": (
        "the fixed sentences belong to the live job: write them in the live "
        "entry of the job's expert (subagents.roster.<name>.live.texts)"
    ),
    "answer_timeout_s": (
        "how long the job has for an answer belongs to the live entry of the "
        "job's expert (subagents.roster.<name>.live.answer_timeout_s)"
    ),
    "voice": "the voice's name stands in the engine: live.engine.voice",
    VOICE_PROMPT_KEY: "voice_prompt is a field of the live job or its automation",
}


class LiveBlockError(ValueError):
    """A ``live`` block, or a voice, that cannot be used as it is written."""


@dataclass(frozen=True)
class Voice:
    """The two parts of a chosen voice, checked."""

    engine: Mapping[str, Any]
    prompt: str = ""
    #: The installation's primary voice: it speaks only where nobody chose one.
    primary: bool = False


def is_live(config: Any) -> bool:
    """Whether this expert, or this roster entry, is a voice."""
    return isinstance(config, Mapping) and config.get("driver") == LIVE_DRIVER


def live_entries(config: Any) -> Iterator[tuple[str, Mapping[str, Any]]]:
    """``(name, live block)`` of every roster entry that has one, as written:
    a layer may set only the block of an entry it inherits."""
    block = config.get("subagents") if isinstance(config, Mapping) else None
    roster = block.get("roster") if isinstance(block, Mapping) else None
    for name, entry in roster.items() if isinstance(roster, Mapping) else ():
        live = entry.get("live") if isinstance(entry, Mapping) else None
        if isinstance(live, Mapping):
            yield str(name), live


def find_live_entry(agent: Any) -> tuple[str, Mapping[str, Any]] | None:
    """The live entry ``(name, entry)`` of a resolved config's roster: the
    roster's default when it is live, else its first live entry. The
    orchestrator and the job's agent both ask here, so that the voice that
    speaks is the one the agent listens to."""
    block = agent.get("subagents") if isinstance(agent, Mapping) else None
    roster = block.get("roster") if isinstance(block, Mapping) else None
    if not isinstance(roster, Mapping):
        return None
    live = {str(name): entry for name, entry in roster.items() if is_live(entry)}
    default = block.get("default")
    if default in live:
        return str(default), live[default]
    return next(iter(live.items()), None)


def voice_that_counts(chosen: Voice | None, entry: Mapping[str, Any]) -> Voice | None:
    """Which voice a live job speaks with (§4.11 "Which voice counts"). The
    first of these that there is:

    1. the one the job or its automation names (``chosen``)
    2. the one of the expert's own live entry, if that has an ``engine``
    3. the installation's primary voice (``chosen`` with ``primary``), which the
       caller gives only if it fits the line. It replaces no voice, so where it
       says nothing about how to speak, the entry's own prompt stays
    4. none: the line's model, as it stands on the connector
    """
    if chosen is not None and not chosen.primary:
        return chosen
    live = entry.get("live")
    engine = live.get("engine") if isinstance(live, Mapping) else None
    if isinstance(engine, Mapping):
        return Voice(engine=engine, prompt=str(live.get("prompt") or ""))
    if chosen is not None:
        own = live.get("prompt") if isinstance(live, Mapping) else None
        return replace(chosen, prompt=chosen.prompt or str(own or ""))
    return None


def set_voice(
    entry: Mapping[str, Any], voice: Voice | None, voice_prompt: str = ""
) -> dict[str, Any]:
    """``entry`` with ``voice``'s engine and prompt in the place of its own,
    and the job's ``voice_prompt`` beside its facts. Everything else stays: a
    desk keeps its persona, facts and greeting whichever voice it is given."""
    result = dict(entry)
    live = dict(entry.get("live") or {})
    if voice is not None:
        for key in (*VOICE_KEYS, NOT_SENT_KEY, PRIMARY_KEY):
            live.pop(key, None)
        live["engine"] = copy.deepcopy(dict(voice.engine))
        if voice.primary:
            live[PRIMARY_KEY] = True
        if voice.prompt:
            live["prompt"] = voice.prompt
    if voice_prompt:
        live[VOICE_PROMPT_KEY] = voice_prompt
    result["live"] = live
    return result


def without_test(live: Any) -> Any:
    """A voice's ``live`` block as a job may have it."""
    if not isinstance(live, Mapping):
        return live
    return {key: value for key, value in live.items() if key != VOICE_TEST_KEY}


def has_stages(engine: Any) -> bool:
    """Whether an engine is put together from three models of its own."""
    return isinstance(engine, Mapping) and any(
        stage in engine for stage in ENGINE_STAGES
    )


def engine_models(live: Any) -> Iterator[str]:
    """The catalog models a ``live`` block's engine names. Model access is
    checked for each of them like for a model an expert names; none of them is
    a slot the dispatch writes a key into."""
    engine = live.get("engine") if isinstance(live, Mapping) else None
    if not isinstance(engine, Mapping):
        return
    for part in (engine, *(engine.get(stage) for stage in ENGINE_STAGES)):
        model = part.get("model") if isinstance(part, Mapping) else None
        if isinstance(model, str) and model:
            yield model


def validate_live_block(live: Any, at: str) -> None:
    """The fields of a roster entry's ``live`` block; ``at`` is its path in
    the message. Mirrors ``$defs/subagentRosterEntry`` in ``config/schema.json``.

    A layer may set only some of them, so nothing is required here. A file is
    a bare name in the expert's directory, and prose is plain text like a
    persona.
    """
    if not isinstance(live, Mapping):
        raise LiveBlockError(f"{at}: expected a mapping, got {type(live).__name__}")
    if VOICE_PROMPT_KEY in live:
        raise LiveBlockError(
            f"{at}.{VOICE_PROMPT_KEY}: {_NOT_IN_A_VOICE[VOICE_PROMPT_KEY]}; in an "
            "expert the same text is written in persona or facts"
        )
    if VOICE_TEST_KEY in live:
        raise LiveBlockError(
            f"{at}.{VOICE_TEST_KEY}: what a voice is tried out with is kept with "
            "the voice (an expert with driver: live), never in a job's expert"
        )
    for text_key, file_key in (("persona", "persona_file"), ("facts", "facts_file")):
        if live.get(text_key) is not None and live.get(file_key) is not None:
            raise LiveBlockError(f"{at}: give {text_key} or {file_key}, not both")
        file_name = live.get(file_key)
        if file_name is not None and (
            not isinstance(file_name, str) or not _FILE_RE.match(file_name)
        ):
            raise LiveBlockError(
                f"{at}.{file_key}: a file name in the expert's directory, "
                f"got {file_name!r}"
            )
    for key in ("persona", "facts", "greeting", "voice"):
        value = live.get(key)
        if value is not None and not isinstance(value, str):
            raise LiveBlockError(f"{at}.{key}: expected a string")
    timeout = live.get("answer_timeout_s")
    if timeout is not None and (
        isinstance(timeout, bool)
        or not isinstance(timeout, (int, float))
        or not 1 <= timeout <= 600
    ):
        raise LiveBlockError(f"{at}.answer_timeout_s: seconds between 1 and 600")
    texts = live.get("texts")
    if texts is not None:
        if not isinstance(texts, Mapping) or any(
            key not in LIVE_TEXT_KEYS or not isinstance(value, str)
            for key, value in texts.items()
        ):
            raise LiveBlockError(
                f"{at}.texts: a mapping of strings with keys "
                f"{', '.join(LIVE_TEXT_KEYS)}"
            )
    for key in ("persona", "facts"):
        validate_voice_text(live.get(key), f"{at}.{key}")
    _validate_prompt(live, at)
    if live.get("engine") is not None:
        validate_engine(live["engine"], f"{at}.engine")


def _validate_prompt(live: Mapping[str, Any], at: str) -> None:
    prompt = live.get("prompt")
    if prompt is not None and not isinstance(prompt, str):
        raise LiveBlockError(f"{at}.prompt: expected a string (how the voice speaks)")
    validate_voice_text(prompt, f"{at}.prompt")


def validate_voice_text(text: Any, at: str) -> None:
    """A text the voice is told is plain text, like a persona."""
    found = reserved_prompt_tokens(text) if isinstance(text, str) else []
    if found:
        raise LiveBlockError(
            f"{at} must be plain text; reserved prompt placeholders are not "
            f"allowed: {', '.join(found)}"
        )


def validate_engine(engine: Any, at: str) -> dict[str, Any]:
    """What a voice is made of, as it is kept. One of two forms, never both:

    - ``{model, voice, voice_label, speech_eagerness}``: one model that hears
      and speaks (GPT-Live, or a voice installed in the voice gateway)
    - ``{stt, llm, tts, ...}``: three models of the catalog with their settings,
      and those of the talk (:func:`shared.live_voice.check_engine`). Settings
      that depend on a model's server are checked again where its catalog row is
      known.

    An engine never holds an address or a key: those belong to the model's
    catalog row.
    """
    if not isinstance(engine, Mapping):
        raise LiveBlockError(
            f"{at}: expected a mapping such as {{model: gpt-live-1.1}}, got "
            f"{type(engine).__name__}"
        )
    if has_stages(engine):
        if "model" in engine:
            raise LiveBlockError(
                f"{at}: give either one model that hears and speaks (model) or "
                f"three of its own ({', '.join(ENGINE_STAGES)}), not both"
            )
        try:
            return check_engine(engine, at=at)
        except Refused as exc:
            raise LiveBlockError(f"{exc.at}: {exc.reason}") from None
    for key in engine:
        if key not in ENGINE_MODEL_KEYS:
            raise LiveBlockError(
                f"{at}.{key}: not a field of a voice's engine (they are "
                f"{', '.join(ENGINE_MODEL_KEYS)})"
            )
    model = engine.get("model")
    if not isinstance(model, str) or not model.strip():
        raise LiveBlockError(
            f"{at}.model: name the live voice model the voice speaks with, or its "
            f"three own models ({', '.join(ENGINE_STAGES)})"
        )
    voice = engine.get("voice")
    if isinstance(voice, Mapping):
        raise LiveBlockError(
            f"{at}.voice: a voice of your own by its id is not possible yet; give "
            "the name of a voice"
        )
    for key in ("voice", "voice_label"):
        if key in engine and (
            not isinstance(engine[key], str) or not engine[key].strip()
        ):
            raise LiveBlockError(
                f"{at}.{key}: expected a name; leave it out for the default"
            )
    if "speech_eagerness" in engine and (
        engine["speech_eagerness"] not in SPEECH_EAGERNESS
    ):
        raise LiveBlockError(
            f"{at}.speech_eagerness: one of {', '.join(SPEECH_EAGERNESS)}, got "
            f"{engine['speech_eagerness']!r}"
        )
    return copy.deepcopy(dict(engine))


def validate_voice_expert(config: Any, prompts: Any = None) -> Voice | None:
    """An expert as it is saved or handed over: ``None`` for one that is no
    voice, the checked :class:`Voice` for one that is.

    A voice is its ``live`` block and nothing else. The parts that belong to
    the live job are refused here with the place where they are written. Its
    ``test`` block is only looked at when it is saved
    (:func:`validate_voice_test`): it cannot keep a talk from starting.
    """
    config = config if isinstance(config, Mapping) else {}
    driver = config.get("driver")
    if driver is None:
        if config.get("live") is not None:
            raise LiveBlockError(
                f"live: requires driver: {LIVE_DRIVER} at the top of the expert; the "
                "live texts of a live job's expert stand in its roster entry "
                "(subagents.roster.<name>.live)"
            )
        return None
    if driver != LIVE_DRIVER:
        raise LiveBlockError(
            f"driver: {driver!r} is not a driver (the only one is {LIVE_DRIVER!r}; "
            "omit it for an ordinary expert)"
        )
    live = config.get("live")
    if not isinstance(live, Mapping):
        raise LiveBlockError(
            "live: a voice needs its live block: {engine: {model: ...}, prompt: ...}"
        )
    for key in live:
        if key not in (*VOICE_KEYS, VOICE_TEST_KEY):
            hint = _NOT_IN_A_VOICE.get(
                str(key), f"not a field of a voice (they are {', '.join(VOICE_KEYS)})"
            )
            raise LiveBlockError(f"live.{key}: {hint}")
    others = sorted(
        str(key)
        for key in config
        if key not in ("driver", "live") and key not in _VOICE_EXPERT_KEYS
    )
    if others:
        raise LiveBlockError(
            f"{', '.join(others)}: a voice holds only its live block; what the job "
            "does belongs to the job's expert"
        )
    if isinstance(prompts, Mapping) and any(prompts.values()):
        raise LiveBlockError(
            "prompts: a voice has no prompts of an expert; how it speaks is "
            f"written in live.prompt, and who the assistant is {_JOBS_PART}"
        )
    _validate_prompt(live, "live")
    if live.get("engine") is None:
        raise LiveBlockError(
            "live.engine: say what the voice is made of, for example "
            "{model: gpt-live-1.1} or its three own models "
            f"({', '.join(ENGINE_STAGES)})"
        )
    return Voice(
        engine=validate_engine(live["engine"], "live.engine"),
        prompt=(live.get("prompt") or "").strip(),
    )


def validate_voice_test(config: Any) -> None:
    """The ``test`` block of a voice that is saved or tried out."""
    live = config.get("live") if is_live(config) else None
    if not isinstance(live, Mapping) or live.get(VOICE_TEST_KEY) is None:
        return
    try:
        check_test(live[VOICE_TEST_KEY], f"live.{VOICE_TEST_KEY}")
    except Refused as exc:
        raise LiveBlockError(f"{exc.at}: {exc.reason}") from None


__all__ = [
    "ENGINE_MODEL_KEYS",
    "ENGINE_STAGES",
    "IS_A_VOICE",
    "LIVE_DRIVER",
    "LIVE_TEXT_KEYS",
    "LiveBlockError",
    "NOT_SENT_KEY",
    "SPEECH_EAGERNESS",
    "PRIMARY_KEY",
    "VOICE_KEYS",
    "VOICE_PROMPT_KEY",
    "VOICE_TEST_KEY",
    "Voice",
    "engine_models",
    "find_live_entry",
    "has_stages",
    "is_live",
    "live_entries",
    "set_voice",
    "validate_engine",
    "validate_live_block",
    "validate_voice_expert",
    "validate_voice_test",
    "validate_voice_text",
    "voice_that_counts",
    "without_test",
]

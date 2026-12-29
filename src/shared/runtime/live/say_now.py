"""How SRW asks a voice to speak by itself.

GPT-Live decides on its own whether it says something nobody asked for. Told only
what to say ("Tell the caller that …"), ``gpt-live-1`` stayed silent every time;
told to begin immediately it spoke in two of three cases, and the later versions
always did (measured on 24 December 2026). OpenAI's guide asks for the same two
things: that it begins immediately, and that it then pauses to listen.

A voice of SRW's gateway gets a text as it is. The gateway starts the reply itself
and puts "follow it now" before such a text, and a small model could read the
framing aloud.

So every text SRW wants heard at once goes through here on its way out: the
greeting, the line for a question that waits, the quiet-line instruction and
``live.texts``. Pure text, no I/O; the agent and the orchestrator both use it.
"""

from __future__ import annotations

from shared.runtime.live.contract import MAX_APPEND_CHARS, clip_append_content

__all__ = ["GPT_LIVE_MODEL_PREFIX", "is_gpt_live", "say_exactly_now", "say_now"]

#: Live voice models whose engine is GPT-Live (the line's catalog model name).
#: SRW's voice gateway speaks the same protocol but has its own model names.
GPT_LIVE_MODEL_PREFIX = "gpt-live"
_BEGIN = "Begin immediately"
_LISTEN = "Then pause and listen."


def is_gpt_live(model: str | None) -> bool:
    """Whether the live voice model is a GPT-Live engine."""
    return (model or "").strip().lower().startswith(GPT_LIVE_MODEL_PREFIX)


def say_now(text: str, model: str | None) -> str:
    """``text`` (what to say, or what to do about the silence) as the voice
    ``model`` has to get it. A text too long for one append loses its own end."""
    if not is_gpt_live(model):
        return text
    text = text.strip().removesuffix("Then listen.")
    text = clip_append_content(text, MAX_APPEND_CHARS - len(_BEGIN + _LISTEN) - 4)
    if not text:
        return ""
    if text[-1].isalnum():
        text += "."
    return f"{_BEGIN}: {text} {_LISTEN}"


def say_exactly_now(words: str, model: str | None) -> str:
    """The voice opens with exactly these ``words``."""
    if not is_gpt_live(model):
        return f'Greet the caller now with exactly these words, then listen: "{words}"'
    return f'{_BEGIN} and say exactly: "{words}" {_LISTEN}'

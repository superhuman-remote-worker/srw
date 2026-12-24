"""The ``cascade`` engine kind; knowledge-base/knowledge/features/local_voice_gateway.md §4.3.

Turn detection → STT → voice LLM → TTS on Pipecat, each stage a server that
speaks the format its ``api`` names. Settings are checked at config load without
importing Pipecat; the pipeline modules load when the gateway starts.
Pipecat and its models come from the gateway's own requirements
(``src/voice_gateway/requirements.txt``), not the project's.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

from shared.live_voice.engine import instructions_fit
from voice_gateway.engines.cascade.settings import (
    CascadeSettings,
    PipelineDefaults,
    answer_tokens,
    parse_settings,
    pushed_settings,
)
from voice_gateway.errors import ConfigError

__all__ = [
    "CascadeSettings",
    "available",
    "cascade_kind",
    "parse_settings",
    "preload",
    "pushed_voice",
]


def available() -> bool:
    """Whether the cascade can run here."""
    return importlib.util.find_spec("pipecat") is not None


def preload() -> None:
    """Import the pipeline before the first call. That takes most of a
    second, in which every running call would hear nothing."""
    importlib.import_module("voice_gateway.engines.cascade.engine")


class CascadeFactory:
    """One voice, a profile's or a talk's own: makes an engine per call."""

    def __init__(self, settings: CascadeSettings):
        self.settings = settings
        #: The servers a talk needs a place at, with their limits (places.py).
        self.servers = tuple(
            (stage.base_url, stage.max_talks)
            for stage in (settings.stt, settings.llm, settings.tts)
        )
        #: The one a test in text asks.
        self.talking = (settings.llm.base_url, settings.llm.max_talks)

    def preload(self) -> None:
        preload()

    def fits(self, instructions: str) -> bool:
        """Whether a talk with these instructions has room in the window."""
        llm, prompt = self.settings.llm, self.settings.prompt
        return instructions_fit(
            prompt + instructions, llm.context_window, answer_tokens(llm)
        )

    def written(self, instructions: str, greeting: str = ""):
        """This voice for a test in text (``tryouts.py``)."""
        from voice_gateway.engines.cascade.written import WrittenTalk

        return WrittenTalk(self.settings, instructions=instructions, greeting=greeting)

    def __call__(self):
        from voice_gateway.engines.cascade.engine import CascadeEngine

        return CascadeEngine(self.settings)


def pushed_voice(push: dict, defaults: PipelineDefaults) -> CascadeFactory:
    """The voice of one talk, from a message ``shared.live_voice.check_push``
    let through."""
    return CascadeFactory(pushed_settings(push, defaults))


def cascade_kind(name: str, settings: dict, base: Path) -> CascadeFactory:
    """The ``cascade`` profile kind: validate settings, return a per-call factory."""
    parsed = parse_settings(name, settings, base)
    if not available():
        raise ConfigError(
            f"profile {name}: the cascade engine needs the gateway's voice "
            "requirements (pipecat-ai) installed"
        )
    return CascadeFactory(parsed)

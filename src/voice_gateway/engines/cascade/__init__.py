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

from voice_gateway.engines.cascade.settings import CascadeSettings, parse_settings
from voice_gateway.errors import ConfigError

__all__ = ["CascadeSettings", "cascade_kind", "parse_settings"]


class CascadeFactory:
    """One profile: makes an engine per call."""

    def __init__(self, settings: CascadeSettings):
        self.settings = settings
        #: The servers a talk needs a place at, with their limits (places.py).
        self.servers = tuple(
            (stage.base_url, stage.max_talks)
            for stage in (settings.stt, settings.llm, settings.tts)
        )

    def preload(self) -> None:
        """Import the pipeline before the first call. That takes most of a
        second, in which every running call would hear nothing."""
        importlib.import_module("voice_gateway.engines.cascade.engine")

    def __call__(self):
        from voice_gateway.engines.cascade.engine import CascadeEngine

        return CascadeEngine(self.settings)


def cascade_kind(name: str, settings: dict, base: Path) -> CascadeFactory:
    """The ``cascade`` profile kind: validate settings, return a per-call factory."""
    parsed = parse_settings(name, settings, base)
    if importlib.util.find_spec("pipecat") is None:
        raise ConfigError(
            f"profile {name}: the cascade engine needs the gateway's voice "
            "requirements (pipecat-ai) installed"
        )
    return CascadeFactory(parsed)

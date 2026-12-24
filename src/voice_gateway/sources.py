"""Call-source kinds; knowledge-base/knowledge/features/local_voice_gateway.md §4.2.

Each entry of the config's ``sources`` names a kind and that kind's settings;
a gateway may have several ways in at once. Each kind checks its settings
(secret files relative to the config file) and returns a factory. A source
that keeps connections of its own may define ``start(gateway)`` and
``stop()``; the gateway runs them with its app.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from pathlib import Path

from voice_gateway.asterisk.source import asterisk_kind
from voice_gateway.audio_socket import socket_kind
from voice_gateway.errors import ConfigError
from voice_gateway.interfaces import CallSource
from voice_gateway.scripted import ScriptedCallSource

SourceFactory = Callable[[], CallSource]


def scripted_kind(settings: dict, base: Path) -> SourceFactory:
    """No physical calls; the test-control API creates them."""
    if settings:
        raise ConfigError("the scripted source takes no settings")
    return ScriptedCallSource


KINDS: dict[str, Callable[[dict, Path], SourceFactory]] = {
    "scripted": scripted_kind,
    "asterisk": asterisk_kind,
    "socket": socket_kind,
}


def build_source(settings: Mapping[str, object], base: Path) -> SourceFactory:
    """The source's factory; raises ConfigError for unusable settings."""
    settings = dict(settings)
    kind = settings.pop("kind", None)
    if kind not in KINDS:
        raise ConfigError(f"source.kind must be one of {', '.join(sorted(KINDS))}")
    return KINDS[kind](settings, base)


def build_sources(
    entries: Sequence[Mapping[str, object]], base: Path
) -> list[SourceFactory]:
    """Every entry's factory; raises ConfigError for an unusable one."""
    if sum(entry.get("kind") == "socket" for entry in entries) > 1:
        raise ConfigError("sources may name one socket: every page uses the same")
    factories = []
    for index, entry in enumerate(entries):
        try:
            factories.append(build_source(entry, base))
        except ConfigError as exc:
            if len(entries) == 1:
                raise
            raise ConfigError(f"sources[{index}]: {exc}") from None
    return factories

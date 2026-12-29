"""Call-source and engine ports; knowledge-base/knowledge/features/local_voice_gateway.md §4.2–4.3."""

from __future__ import annotations

from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from voice_gateway.session import Session


#: Audio between a call source and an engine: 16 kHz mono PCM16 little-endian
#: in 20 ms frames, the format Asterisk's chan_websocket delivers as slin16.
SAMPLE_RATE = 16_000
FRAME_BYTES = 640


class AudioPort(Protocol):
    """The call's audio as an engine sees it. The source sets ``Session.audio``
    when it answers; a call without audio (the scripted source) leaves it None."""

    def frames(self) -> AsyncIterator[bytes]:
        """Caller audio in FRAME_BYTES frames until the call's media ends."""
        ...

    async def play(self, pcm: bytes) -> None:
        """Queue audio for the caller; the port frames and paces it."""
        ...

    async def flush(self) -> None:
        """Drop queued audio the caller has not heard yet (barge-in)."""
        ...

    def played_ms(self) -> int:
        """Milliseconds of queued audio actually played to the caller so far."""
        ...


class Display(Protocol):
    """What a way in can show beside the sound. A page sets ``Session.display``
    when it connects; a phone has none. Calls never block and never raise."""

    def state(self, state: str) -> None:
        """``listening``, ``thinking`` or ``speaking``; only when it changes."""
        ...

    def transcript(self, item_id: str, speaker: str, text: str, final: bool) -> None:
        """One piece of what ``user`` or ``assistant`` said."""
        ...

    def error(self, code: str, message: str, fatal: bool) -> None:
        """Something failed; the talk goes on unless ``fatal``."""
        ...

    def timing(self, turn: int, times: dict) -> None:
        """How long a turn took so far, again when a time is added. Only in a talk
        to try a voice (``Session.timed``)."""
        ...


class CallSource(Protocol):
    """The real call's controls. Sources enter through Gateway.incoming_call().

    A source with connections of its own may also define ``start(gateway)``
    and ``stop()``; the gateway runs them with its app (sources.py). One that
    can end a call nobody was told about defines ``undelivered(session)``:
    SRW refused the call's webhook for good."""

    async def answer(self, session: Session) -> None: ...
    async def reject(self, session: Session, status_code: int) -> None: ...
    async def refer(self, session: Session, target_uri: str) -> None: ...
    async def hangup(self, session: Session) -> None: ...


class Engine(Protocol):
    """One engine per call; emit through Session's transcript/delegate/dtmf/usage,
    show its state with ``status`` and report failures with ``problem``/``fail``.

    An engine that can be quietened by hand also defines
    ``async def interrupt(session)``: stop speaking, as if the person had
    spoken over it."""

    async def start(self, session: Session, accept_body: dict) -> None: ...
    async def append(
        self, session: Session, kind: str, content: str, delegation_id: str | None
    ) -> None: ...
    async def stop(self, session: Session) -> None: ...

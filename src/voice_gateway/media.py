"""A call's audio, paced; knowledge-base/knowledge/features/local_voice_gateway.md §4.2–4.3.

``MediaPort`` is the AudioPort every way in with sound shares: it cuts what
arrives into frames for the engine, and paces the engine's audio a little
ahead of the listener, so a flush (barge-in) drops almost everything here and
``played_ms`` is what was actually heard. Nothing is buffered on disk.

A way in supplies the two things only it knows: how a frame goes out
(``_send``) and how the far side is told to drop its own queue (``_drop``).
"""

from __future__ import annotations

import asyncio
import ipaddress
from collections import deque
from collections.abc import AsyncIterator

from voice_gateway.errors import ConfigError
from voice_gateway.interfaces import FRAME_BYTES

FRAME_S = 0.020
#: How far playback runs ahead of the listener: enough to ride out scheduling
#: jitter, small enough that a flush is nearly exact.
LEAD_FRAMES = 3
#: Audio kept for an engine that reads slowly or not at all (5 s);
#: the oldest frames go first.
INBOUND_FRAMES = 250
BYTES_PER_MS = FRAME_BYTES // 20


def listen_address(value: str, label: str) -> tuple[str, int]:
    """``host:port`` of a source's own listener; ConfigError if unusable."""
    host, _, port = value.rpartition(":")
    host = host.strip("[]")
    try:
        if host != "localhost":
            ipaddress.ip_address(host)
        if not 0 < int(port) < 65536:
            raise ValueError
    except ValueError:
        raise ConfigError(
            f"{label} must be an IP address (or localhost) and port"
        ) from None
    return host, int(port)


class MediaPort:
    """The AudioPort of one call: caller frames in, paced playback out."""

    #: The last piece of a stretch goes out as a full frame, filled with
    #: silence. A way in that takes frames of any length turns it off.
    padded = True

    def __init__(
        self,
        channel_id: str,
        *,
        lead_frames: int = LEAD_FRAMES,
        inbound_frames: int = INBOUND_FRAMES,
        clock=None,
    ):
        self.channel_id = channel_id
        self.lead_s = lead_frames * FRAME_S
        self.clock = clock or asyncio.get_running_loop().time
        self.started = asyncio.Event()
        self.ended = asyncio.Event()
        self._inbound: deque[bytes] = deque(maxlen=inbound_frames)
        self._partial = bytearray()
        self._arrived = asyncio.Event()
        self._pending = bytearray()
        self._in_flight: deque[tuple[float, float, int]] = deque()
        self._queue_end = 0.0
        self._played_bytes = 0
        self._wake = asyncio.Event()
        self._paused = False
        self._pacer: asyncio.Task | None = None

    # -- what a way in supplies -----------------------------------------------------

    async def _send(self, frame: bytes) -> None:
        """One frame to the far side."""
        raise NotImplementedError

    async def _drop(self) -> None:
        """Tell the far side to drop the audio it has queued."""
        raise NotImplementedError

    # -- AudioPort ---------------------------------------------------------------

    async def frames(self) -> AsyncIterator[bytes]:
        while True:
            while self._inbound:
                yield self._inbound.popleft()
            if self.ended.is_set():
                return
            self._arrived.clear()
            await self._arrived.wait()

    async def play(self, pcm: bytes) -> None:
        if self.ended.is_set() or not pcm:
            return
        self._pending += pcm
        self._wake.set()
        if self._pacer is None and self.started.is_set():
            self._pacer = asyncio.create_task(self._pace())

    async def flush(self) -> None:
        now = self.clock()
        self._pending.clear()
        self._retire(now)
        # A frame the caller is hearing right now counts as heard.
        while self._in_flight and self._in_flight[-1][0] > now:
            self._in_flight.pop()
        self._queue_end = self._in_flight[-1][1] if self._in_flight else now
        await self._drop()

    def played_ms(self) -> int:
        self._retire(self.clock())
        return self._played_bytes // BYTES_PER_MS

    # -- the way in's side ---------------------------------------------------------

    def begin(self) -> None:
        """The far side takes audio from now on; what waited starts to play."""
        self.started.set()
        if self._pending and self._pacer is None:
            self._pacer = asyncio.create_task(self._pace())

    def feed(self, data: bytes) -> None:
        """Caller audio, re-cut into FRAME_BYTES frames."""
        self._partial += data
        while len(self._partial) >= FRAME_BYTES:
            self._inbound.append(bytes(self._partial[:FRAME_BYTES]))
            del self._partial[:FRAME_BYTES]
        self._arrived.set()

    def pause(self, paused: bool) -> None:
        """The far side's queue is full, or has room again."""
        self._paused = paused
        if not paused:
            self._wake.set()

    async def close(self) -> None:
        self.ended.set()
        self._arrived.set()
        self._pending.clear()
        self._wake.set()
        if self._pacer is not None:
            self._pacer.cancel()
            await asyncio.gather(self._pacer, return_exceptions=True)
            self._pacer = None

    # -- pacing ----------------------------------------------------------------------

    def _retire(self, now: float) -> None:
        while self._in_flight and self._in_flight[0][1] <= now:
            self._played_bytes += self._in_flight.popleft()[2]

    async def _pace(self) -> None:
        try:
            while not self.ended.is_set():
                now = self.clock()
                self._retire(now)
                ahead = self._queue_end - now
                if not self._pending or self._paused:
                    self._wake.clear()
                    await self._wake.wait()
                    continue
                if ahead >= self.lead_s:
                    await asyncio.sleep(ahead - self.lead_s + 0.001)
                    continue
                if len(self._pending) < FRAME_BYTES and ahead > 0.002:
                    # A partial frame waits for more audio until the caller
                    # would otherwise hear a gap, then goes out as it is.
                    self._wake.clear()
                    try:
                        await asyncio.wait_for(self._wake.wait(), ahead)
                    except TimeoutError:
                        pass
                    continue
                real = min(len(self._pending), FRAME_BYTES)
                frame = bytes(self._pending[:real])
                if self.padded:
                    frame = frame.ljust(FRAME_BYTES, b"\0")
                del self._pending[:real]
                start = max(now, self._queue_end)
                self._queue_end = start + len(frame) / FRAME_BYTES * FRAME_S
                self._in_flight.append((start, self._queue_end, real))
                await self._send(frame)
        except (ConnectionError, RuntimeError):
            # The socket closed under us; the call's teardown follows.
            pass

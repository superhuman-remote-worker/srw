"""A stand-in meeting page: a client of the voice gateway's audio socket.

Written from docs/voice-gateway.md ("Talk from a page: the audio socket") and
nothing else, to show that the page is enough to build one. It imports
nothing of SRW. Two people sit in the meeting; their microphones are mixed
into the one stream the gateway takes, and what the gateway sends is "played"
in real time.
"""

from __future__ import annotations

import array
import asyncio
import json

import aiohttp

RATE = 16_000
BYTES_PER_MS = 32
FRAME_MS = 20


async def make_talk(http, gateway: str, key: str, **fields) -> dict:
    """The server's half: a talk's address and ticket."""
    async with http.post(
        f"{gateway}/v1/live/sessions",
        json={"transport": {"type": "websocket"}, **fields},
        headers={"Authorization": f"Bearer {key}"},
    ) as response:
        body = await response.json()
        if response.status != 201:
            raise RuntimeError(f"{response.status} {body['error']['code']}")
        return body


def mix(*voices: bytes) -> bytes:
    """Several microphones as one, without wrapping around when loud."""
    length = max(len(v) for v in voices)
    tracks = [array.array("h", v.ljust(length, b"\0")) for v in voices]
    return array.array(
        "h", (max(-32768, min(32767, sum(samples))) for samples in zip(*tracks))
    ).tobytes()


class MeetingPage:
    def __init__(self, http, talk: dict):
        self.http, self.talk = http, talk
        self.microphones: dict[str, bytearray] = {}
        self.ready = asyncio.Event()
        self.closed = asyncio.Event()
        self.reason: str | None = None
        self.close_code: int | None = None
        self.state: str | None = None
        self.states: list[str] = []
        self.said: list[tuple[str, str]] = []
        self.errors: list[dict] = []
        self.flushes: list[int] = []
        # The loudspeaker.
        self.queue = bytearray()
        self.heard = bytearray()

    async def __aenter__(self) -> MeetingPage:
        self.ws = await self.http.ws_connect(self.talk["url"])
        await self.send(
            type="hello",
            version=1,
            ticket=self.talk["ticket"],
            client="meeting-stand-in",
        )
        self.tasks = [asyncio.create_task(self.listen())]
        return self

    async def __aexit__(self, *exc) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)
        await self.ws.close()

    async def send(self, **message) -> None:
        await self.ws.send_str(json.dumps(message))

    # -- what people do ----------------------------------------------------------

    def speak(self, who: str, pcm: bytes) -> None:
        self.microphones.setdefault(who, bytearray()).extend(pcm)

    async def tap(self) -> None:
        await self.send(type="interrupt")

    async def leave(self) -> None:
        await self.send(type="end")
        await asyncio.wait_for(self.closed.wait(), 5)

    @property
    def played_ms(self) -> int:
        return len(self.heard) // BYTES_PER_MS

    # -- the socket ---------------------------------------------------------------

    async def listen(self) -> None:
        async for message in self.ws:
            if message.type == aiohttp.WSMsgType.BINARY:
                self.queue += message.data
            elif message.type == aiohttp.WSMsgType.TEXT:
                await self.told(json.loads(message.data))
        self.close_code = self.ws.close_code
        self.closed.set()

    async def told(self, message: dict) -> None:
        kind = message.get("type")
        if kind == "ready":
            for direction in ("in", "out"):
                sound = message["audio"][direction]
                assert (sound["type"], sound["rate"], sound["channels"]) == (
                    "audio/pcm",
                    RATE,
                    1,
                )
            self.ready.set()
            self.tasks.append(asyncio.create_task(self.sound()))
        elif kind == "flush":
            self.queue.clear()
            self.flushes.append(self.played_ms)
            await self.send(type="flushed", played_ms=self.played_ms)
        elif kind == "state":
            self.state = message["state"]
            self.states.append(self.state)
        elif kind == "transcript":
            self.said.append((message["speaker"], message["text"]))
        elif kind == "error":
            self.errors.append(message)
        elif kind == "closed":
            self.reason = message["reason"]
        # Anything else is newer than this client.

    def tick(self, played: bytes) -> None:
        """Called every 20 ms with what the loudspeaker plays (b"" for
        silence), for a page that keeps the time."""

    async def sound(self) -> None:
        """The sound card: every 20 ms one frame in and one frame out."""
        size = FRAME_MS * BYTES_PER_MS
        clock = asyncio.get_running_loop().time
        begin, frames, reported = clock(), 0, 0
        while not self.ws.closed:
            voices = [b"\0" * size]
            for microphone in self.microphones.values():
                voices.append(bytes(microphone[:size]))
                del microphone[:size]
            await self.ws.send_bytes(mix(*voices))
            played = bytes(self.queue[:size])
            self.heard += played
            del self.queue[:size]
            self.tick(played)
            frames += 1
            if frames % 25 == 0 and self.played_ms != reported:
                reported = self.played_ms
                await self.send(type="played", ms=reported)
            await asyncio.sleep(max(0.0, begin + frames * FRAME_MS / 1000 - clock()))

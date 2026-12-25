"""One list of cases for every way into the voice gateway; browser_live_talk.md §12, WP1.

The gateway promises the same talk whatever brings the sound. Each ``Channel``
puts one real call source behind the same few actions of a far side (ring,
connect, send sound, leave), and every case runs through every channel that
has what it needs. A new source gets a ``Channel`` here and passes the list.

The engine is a fake that echoes, speaks a tone for each of its lines and
shows its state, so neither Pipecat nor a model is needed. The driver's side
is the real API. What only the audio socket has is tested in
``test_voice_gateway_audio_socket.py``.
"""

from __future__ import annotations

import asyncio
import json
import math
import struct
import time
from contextlib import AsyncExitStack

import aiohttp
import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestClient, TestServer

from tests._fake_asterisk import PASSWORD, FakeAsterisk, until
from voice_gateway.asterisk.source import AsteriskCallSource, AsteriskSettings
from voice_gateway.audio_socket import SocketPort, SocketSettings, SocketSource
from voice_gateway.config import Config, Line
from voice_gateway.interfaces import FRAME_BYTES
from voice_gateway.places import Places
from voice_gateway.scripted import ScriptedCallSource
from voice_gateway.server import Gateway
from voice_gateway.session import ProtocolError

KEY = "gateway-test-key"
ACCEPT = {
    "session": {
        "type": "live",
        "model": "talker",
        "instructions": "Generic facts.",
        "audio": {"output": {"voice": "marin"}},
        "delegation": {"type": "client"},
    }
}
GREETING = "Front desk, seventeen marigolds."
#: Every event the driver's parser knows; anything else lands in its journal.
DRIVER_EVENTS = {
    "session.started",
    "session.input_transcript.delta",
    "session.output_transcript.delta",
    "session.delegation.created",
    "session.instructions.appended",
    "session.commentary.appended",
    "session.thinking.appended",
    "session.usage.updated",
    "session.closed",
    "transport.dtmf.received",
    "error",
}


def wave(freq: int, ms: int, amp: int = 8000) -> bytes:
    return b"".join(
        struct.pack("<h", int(amp * math.sin(2 * math.pi * freq * i / 16000)))
        for i in range(ms * 16)
    )


GREETING_SOUND = wave(700, 200)


class Talker:
    """Echoes the far side; says each instruction as a tone."""

    def __init__(self):
        self.echo: asyncio.Task | None = None
        self.stopped = asyncio.Event()

    async def start(self, session, body):
        self.audio = session.audio
        session.status("listening")
        if self.audio is not None:
            self.echo = asyncio.create_task(self._echo())

    async def _echo(self):
        async for frame in self.audio.frames():
            await self.audio.play(frame)

    async def append(self, session, kind, content, delegation_id):
        session.status("speaking")
        session.transcript("assistant", content)
        if self.audio is not None:
            await self.audio.play(GREETING_SOUND)
        session.status("listening")

    async def stop(self, session):
        if self.echo:
            self.echo.cancel()
            await asyncio.gather(self.echo, return_exceptions=True)
        self.stopped.set()


class Voice:
    """A profile whose voice needs model servers with so many places."""

    def __init__(self, channel: Channel, *servers):
        self.channel, self.servers = channel, servers

    def __call__(self) -> Talker:
        return self.channel.talker()


class Channel:
    """The far side of one source, and the gateway around it."""

    #: sound, transfer: cases that need one skip a channel without it.
    has: frozenset[str] = frozenset()

    def __init__(self):
        self.stack = AsyncExitStack()
        self.talkers: list[Talker] = []
        self.webhooks: list[dict] = []
        self.signed: list[tuple[dict, bytes]] = []
        self.webhook_status = 200
        self.heard: dict[str, bytearray] = {}
        self.told: dict[str, list[dict]] = {}
        self.over: set[str] = set()
        self.wires: dict[str, aiohttp.ClientWebSocketResponse] = {}
        self.readers: list[asyncio.Task] = []
        #: More ways into the same gateway.
        self.beside: list = []

    def talker(self) -> Talker:
        self.talkers.append(Talker())
        return self.talkers[-1]

    async def open(self) -> Channel:
        await self.stack.__aenter__()
        self.http = await self.stack.enter_async_context(aiohttp.ClientSession())

        async def receive(request):
            self.webhooks.append(await request.json())
            self.signed.append((dict(request.headers), await request.read()))
            return web.json_response({}, status=self.webhook_status)

        app = web.Application()
        app.router.add_post("/api/live/webhooks/connector", receive)
        orchestrator = await self.stack.enter_async_context(TestServer(app))
        config = Config(
            "127.0.0.1",
            18440,
            (KEY.encode(),),
            str(orchestrator.make_url("")).rstrip("/"),
            {"bench": Line("bench", "connector", b"k")},
            {"talker": {"engine": "echo"}},
        )
        self.gateway = Gateway(
            config,
            sources=[await self.source(), *self.beside],
            engines={"talker": self.talker},
        )
        self.api = await self.stack.enter_async_context(
            TestClient(
                TestServer(self.gateway.app), headers={"Authorization": f"Bearer {KEY}"}
            )
        )
        await self.ready()
        return self

    async def close(self) -> None:
        await self.stack.__aexit__(None, None, None)
        for reader in self.readers:
            reader.cancel()

    async def ready(self) -> None:
        pass

    def voices(self, **servers) -> None:
        """Give the gateway these profiles instead of the one without limits."""
        gateway = self.gateway
        gateway.engines.clear()
        for name, needs in servers.items():
            gateway.engines[name] = Voice(self, *needs)
        gateway.places = Places(gateway.engines, gateway.sessions)

    async def post(self, session, action: str, body: dict | None = None):
        return await self.api.post(
            f"/v1/live/sessions/{session.id}/{action}", json=body or {}
        )

    def listen(self, session, ws) -> None:
        self.wires[session.id] = ws
        sound = self.heard[session.id] = bytearray()
        told = self.told[session.id] = []

        async def read():
            async for message in ws:
                if message.type == aiohttp.WSMsgType.BINARY:
                    sound.extend(message.data)
                elif message.type == aiohttp.WSMsgType.TEXT:
                    told.append(json.loads(message.data))
            self.over.add(session.id)

        self.readers.append(asyncio.create_task(read()))

    async def send(self, session, pcm: bytes) -> None:
        for at in range(0, len(pcm), FRAME_BYTES):
            await self.wires[session.id].send_bytes(pcm[at : at + FRAME_BYTES])

    # What a channel supplies.

    async def source(self):
        raise NotImplementedError

    async def ring(self, name: str = "a"):
        raise NotImplementedError

    async def busy(self) -> bool:
        """Ring while no place is free: whether the far side is told so."""
        raise NotImplementedError

    async def connect(self, session) -> None:
        """The far side's sound arrives, if the way in has any."""

    def without_sound(self) -> None:
        """From now on the far side's sound never comes."""

    async def unknown(self, session) -> None:
        """Messages no version of the gateway knows."""

    async def leave(self, session) -> None:
        """The far side ends the talk."""
        raise NotImplementedError

    async def drop(self, session) -> None:
        """The far side's connection breaks."""
        raise NotImplementedError

    def dropped_its_queue(self, session) -> bool:
        """Whether the far side was told to throw away unheard sound."""
        raise NotImplementedError

    def ended(self, session) -> bool:
        """Whether the far side knows that the talk is over."""
        raise NotImplementedError

    def leftovers(self) -> bool:
        """Whether the source still holds anything of an ended talk."""
        raise NotImplementedError


class Phone(Channel):
    """A call through Asterisk."""

    has = frozenset({"sound", "transfer"})

    async def source(self):
        self.asterisk = FakeAsterisk()
        self.asterisk.http = self.http
        ari = await self.stack.enter_async_context(TestServer(self.asterisk.app))
        self.calls = AsteriskCallSource(
            AsteriskSettings(
                ari_url=str(ari.make_url("")).rstrip("/"),
                ari_user="srw",
                password=PASSWORD,
                media_listen="127.0.0.1:0",
                media_timeout_s=0.6,
            )
        )
        return self.calls

    async def ready(self):
        port = self.calls.media.runner.addresses[0][1]
        self.asterisk.media_url = f"ws://127.0.0.1:{port}/media"
        await until(lambda: self.asterisk.ws is not None)

    async def ring(self, name="a"):
        before = len(self.webhooks)
        await self.asterisk.incoming(f"caller-{name}")
        await until(lambda: len(self.webhooks) > before)
        return self.gateway.sessions[self.webhooks[-1]["data"]["session_id"]]

    async def busy(self):
        await self.asterisk.incoming("caller-late")
        # Hangup cause 17 is the busy tone.
        return await until(
            lambda: self.asterisk.made(
                "DELETE", "/channels/caller-late", reason_code=17
            )
        )

    async def connect(self, session):  # Asterisk connected during the accept
        self.listen(session, self.asterisk.media[f"{session.id}-media"])

    def without_sound(self):
        self.asterisk.media_mode = "never"

    async def unknown(self, session):
        wire = self.wires[session.id]
        await wire.send_str("{not json")
        await wire.send_str('{"event": "NEW_THING"}')

    def caller(self, session) -> str:
        return self.calls.calls[session.id].caller

    async def leave(self, session):
        await self.asterisk.emit("ChannelDestroyed", self.caller(session), cause=16)

    async def drop(self, session):
        media = f"{session.id}-media"
        await self.wires[session.id].close()
        await self.asterisk.emit("ChannelDestroyed", media, cause=3)

    def dropped_its_queue(self, session):
        return {"command": "FLUSH_MEDIA"} in self.told[session.id]

    def ended(self, session):
        return any(
            method == "DELETE" and path.startswith("/channels/caller-")
            for method, path, _ in self.asterisk.calls
        )

    def leftovers(self):
        return bool(self.calls.calls or self.calls.media.expected)


class Page(Channel):
    """A talk over the audio socket, made by whoever starts its job."""

    has = frozenset({"sound"})
    body: dict = {"transport": {"type": "websocket"}}

    def __init__(self, **settings):
        super().__init__()
        self.tickets: dict[str, str] = {}
        self.settings = {
            "connect_timeout_s": 0.6,
            "silence_timeout_s": 30.0,
            "lead_ms": 60,
            **settings,
        }

    async def source(self):
        self.pages = SocketSource(
            SocketSettings(
                port=0, public_url="ws://pages.example/live-audio", **self.settings
            )
        )
        return self.pages

    async def ring(self, name="a"):
        response = await self.api.post("/v1/live/sessions", json=self.body)
        assert response.status == 201, await response.text()
        self.offer = await response.json()
        self.tickets[self.offer["session_id"]] = self.offer["ticket"]
        return self.gateway.sessions[self.offer["session_id"]]

    async def busy(self):
        response = await self.api.post("/v1/live/sessions", json=self.body)
        error = (await response.json())["error"]
        return (response.status, error["code"]) == (409, "busy")

    async def connect(self, session):
        port = self.pages.runner.addresses[0][1]
        ws = await self.http.ws_connect(f"ws://127.0.0.1:{port}/live-audio")
        ticket = self.tickets[session.id]
        await ws.send_json({"type": "hello", "version": 1, "ticket": ticket})
        self.listen(session, ws)
        await until(lambda: self.told[session.id])

    async def unknown(self, session):
        wire = self.wires[session.id]
        for text in ("{not json", "[1]", "7", '{"type": "new-thing", "x": 1}', "{}"):
            await wire.send_str(text)
        # Known types with values this version does not know.
        for message in (
            {"type": "played", "ms": "long"},
            {"type": "played", "ms": -5},
            {"type": "played", "ms": True},
            {"type": "flushed"},
            {"type": ["end"]},
        ):
            await wire.send_json(message)

    async def leave(self, session):
        await self.wires[session.id].send_json({"type": "end"})

    async def drop(self, session):  # no close frame
        self.wires[session.id]._response.connection.transport.abort()

    def dropped_its_queue(self, session):
        return {"type": "flush"} in self.told[session.id]

    def ended(self, session):
        return session.id in self.over

    def leftovers(self):
        # A ticket no page used outlives its talk by ``connect_timeout_s``.
        return bool(self.pages.ports or self.pages.tickets)


class PageOnALine(Page):
    """A talk over the audio socket whose job SRW starts, as for a call."""

    body = {"transport": {"type": "websocket"}, "line": "bench"}

    async def ring(self, name="a"):
        before = len(self.webhooks)
        session = await super().ring(name)
        await until(lambda: len(self.webhooks) > before)
        assert self.webhooks[-1]["data"]["session_id"] == session.id
        return session


class Scripted(Channel):
    """A call of the test-control API: no sound."""

    has = frozenset({"transfer"})

    async def source(self):
        return ScriptedCallSource()

    async def ring(self, name="a"):
        return self.gateway.incoming_call("bench", [])

    async def busy(self):
        with pytest.raises(ProtocolError) as refused:
            self.gateway.incoming_call("bench", [])
        return (refused.value.status, refused.value.code) == (409, "busy")

    async def leave(self, session):
        async with session.lock:
            await session.close("remote_hangup")

    def ended(self, session):
        return session.state == "closed"

    def leftovers(self):
        return False


# -- the driver's side ---------------------------------------------------------------


async def talk(channel, name="a"):
    session = await channel.ring(name)
    response = await channel.post(session, "accept", ACCEPT)
    assert response.status == 200, await response.text()
    await channel.connect(session)
    return session


async def attached(channel, session):
    ws = await channel.api.ws_connect(f"/v1/live/sessions/{session.id}/attach")
    assert (await ws.receive_json(timeout=2))["type"] == "session.started"
    return ws


async def until_closed(ws, timeout=2.0) -> tuple[str, list[dict]]:
    """The reason the driver is given, and every event up to it."""
    events = []
    async with asyncio.timeout(timeout):
        while True:
            events.append(await ws.receive_json())
            if events[-1]["type"] == "session.closed":
                return events[-1]["reason"], events


async def nothing_left(channel):
    await asyncio.wait_for(channel.talkers[-1].stopped.wait(), 1)
    await until(lambda: not channel.leftovers())


# -- the cases ---------------------------------------------------------------------------


async def case_it_rings_until_it_is_decided(channel):
    session = await channel.ring()
    await asyncio.sleep(0.1)
    assert session.state == "ringing" and not channel.talkers
    assert (await channel.post(session, "accept", ACCEPT)).status == 200
    await channel.connect(session)
    assert session.state == "active"
    again = await channel.post(session, "accept", ACCEPT)
    assert again.status == 409
    assert (await again.json())["error"]["code"] == "decision_already_made"


async def case_a_refused_call_ends_at_the_far_side(channel):
    session = await channel.ring()
    assert (await channel.post(session, "reject", {"status_code": 486})).status == 200
    assert session.state == "closed" and not channel.talkers
    await until(lambda: not channel.leftovers())


async def case_the_greeting_arrives(channel):
    session = await talk(channel)
    ws = await attached(channel, session)
    await ws.send_json(
        {
            "type": "session.instructions.append",
            "event_id": "greet",
            "content": GREETING,
        }
    )
    assert (await ws.receive_json(timeout=2))["client_event_id"] == "greet"
    said = await ws.receive_json(timeout=2)
    assert said["type"] == "session.output_transcript.delta"
    assert said["delta"] == GREETING
    if "sound" in channel.has:
        await until(lambda: len(channel.heard[session.id]) >= len(GREETING_SOUND))
        assert bytes(channel.heard[session.id]) == GREETING_SOUND


async def case_sound_passes_unchanged_both_ways(channel):
    session = await talk(channel)
    pcm = wave(440, 400)
    await channel.send(session, pcm)
    await until(lambda: len(channel.heard[session.id]) >= len(pcm))
    assert bytes(channel.heard[session.id]) == pcm


async def case_an_interruption_drops_what_was_not_heard(channel):
    session = await talk(channel)
    await session.audio.play(wave(300, 1000))
    await until(lambda: len(channel.heard[session.id]) >= 5 * FRAME_BYTES)
    await session.audio.flush()
    heard = session.audio.played_ms()
    await until(lambda: channel.dropped_its_queue(session))
    received = len(channel.heard[session.id])
    assert received <= 32 * (heard + 120)
    await asyncio.sleep(0.2)
    assert len(channel.heard[session.id]) == received
    assert heard <= session.audio.played_ms() <= heard + 25
    # What is said afterwards arrives whole.
    await session.audio.play(wave(900, 100))
    await until(lambda: len(channel.heard[session.id]) == received + 3200)
    assert bytes(channel.heard[session.id][received:]) == wave(900, 100)


async def case_the_far_side_ends_it(channel):
    session = await talk(channel)
    ws = await attached(channel, session)
    started = time.monotonic()
    await channel.leave(session)
    assert (await until_closed(ws))[0] == "remote_hangup"
    assert time.monotonic() - started < 1
    await nothing_left(channel)


async def case_srw_ends_it(channel):
    session = await talk(channel)
    ws = await attached(channel, session)
    assert (await channel.post(session, "hangup")).status == 200
    assert (await until_closed(ws))[0] == "close_requested"
    await until(lambda: channel.ended(session), 1.5)
    await nothing_left(channel)


async def case_the_connection_breaks(channel):
    session = await talk(channel)
    ws = await attached(channel, session)
    await channel.drop(session)
    assert (await until_closed(ws))[0] == "connection_lost"
    await nothing_left(channel)


async def case_the_sound_never_comes(channel):
    channel.without_sound()
    session = await channel.ring()
    response = await channel.post(session, "accept", ACCEPT)
    assert response.status in {200, 502}  # a page may come after the accept
    await asyncio.wait_for(session.closed.wait(), 2)
    assert session.close_reason == "connection_lost"
    await until(lambda: not channel.leftovers())


async def case_two_at_once_stay_apart(channel):
    a, b = await talk(channel, "a"), await talk(channel, "b")
    first, second = wave(440, 200), wave(900, 200)
    await asyncio.gather(channel.send(a, first), channel.send(b, second))
    await until(lambda: len(channel.heard[a.id]) >= len(first))
    await until(lambda: len(channel.heard[b.id]) >= len(second))
    assert bytes(channel.heard[a.id]) == first
    assert bytes(channel.heard[b.id]) == second
    await channel.leave(a)
    await asyncio.wait_for(a.closed.wait(), 1)
    assert b.state == "active"
    await channel.send(b, second)
    await until(lambda: len(channel.heard[b.id]) >= 2 * len(second))


async def case_a_full_voice_is_busy_at_once(channel):
    channel.voices(talker=[("http://gpu.example/v1", 1)])
    first = await talk(channel)
    told, open_ = len(channel.webhooks), set(channel.gateway.sessions)
    assert await channel.busy()
    # SRW starts no job for it, and the first talk is not disturbed.
    await asyncio.sleep(0.1)
    assert len(channel.webhooks) == told
    assert set(channel.gateway.sessions) == open_ and first.state == "active"
    # Whatever ends a talk gives its place back.
    await channel.leave(first)
    await asyncio.wait_for(first.closed.wait(), 1)
    await talk(channel, "b")


async def case_a_voice_named_by_the_accept_may_be_full(channel):
    channel.voices(talker=[("http://gpu.example/v1", 1)], other=[])
    first = await talk(channel, "a")
    second = await channel.ring("b")  # it could still be the other voice
    response = await channel.post(second, "accept", ACCEPT)
    assert response.status == 409
    assert (await response.json())["error"]["code"] == "busy"
    assert second.state == "closed" and second.reject_status == 486
    assert first.state == "active" and len(channel.talkers) == 1


async def case_unknown_messages_change_nothing(channel):
    session = await talk(channel)
    await channel.unknown(session)
    pcm = wave(440, 100)
    await channel.send(session, pcm)
    await until(lambda: len(channel.heard[session.id]) >= len(pcm))
    assert bytes(channel.heard[session.id]) == pcm and session.state == "active"


async def case_a_missing_transfer_is_refused(channel):
    session = await talk(channel)
    response = await channel.post(session, "refer", {"target_uri": "tel:1"})
    assert response.status == 409
    assert session.state == "active"


async def case_the_driver_sees_no_state(channel):
    session = await talk(channel)
    ws = await attached(channel, session)
    for number in range(2):
        await session.engine.append(session, "instructions", f"Line {number}.", None)
    await channel.leave(session)
    _, events = await until_closed(ws)
    assert {event["type"] for event in events} <= DRIVER_EVENTS
    # Nor does a state between them cut one speaker's run in two.
    said = [e["delta"] for e in events if "output_transcript" in e["type"]]
    assert said == ["Line 0.", " Line 1."]


CASES = {name: case for name, case in globals().items() if name.startswith("case_")}
NEEDS = {
    "case_sound_passes_unchanged_both_ways": "sound",
    "case_an_interruption_drops_what_was_not_heard": "sound",
    "case_the_connection_breaks": "sound",
    "case_the_sound_never_comes": "sound",
    "case_two_at_once_stay_apart": "sound",
    "case_unknown_messages_change_nothing": "sound",
}
LACKS = {"case_a_missing_transfer_is_refused": "transfer"}
CHANNELS = [Phone, Page, PageOnALine, Scripted]


@pytest_asyncio.fixture
async def opened():
    channels = []

    async def make(kind):
        channels.append(await kind().open())
        return channels[-1]

    yield make
    for channel in channels:
        await channel.close()


def runs(kind, name) -> bool:
    return (name not in NEEDS or NEEDS[name] in kind.has) and (
        LACKS.get(name) not in kind.has
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kind, name",
    [(kind, name) for kind in CHANNELS for name in CASES if runs(kind, name)],
    ids=lambda value: value if isinstance(value, str) else value.__name__,
)
async def test_every_way_in(opened, kind, name):
    async with asyncio.timeout(15):
        await CASES[name](await opened(kind))


# -- the list finds a broken way in ----------------------------------------------------


class OnePortForAll(SocketSource):
    def offer(self, session):
        answer = super().offer(session)
        first = next(iter(self.ports.values()))
        for frame_queue in ("_inbound", "_arrived"):
            setattr(self.ports[session.id], frame_queue, getattr(first, frame_queue))
        return answer


class ShiftsSound(SocketSource):
    def offer(self, session):
        answer = super().offer(session)
        port = self.ports[session.id]
        feed = port.feed
        port.feed = lambda data: feed(data[1:] + b"\0")
        return answer


class WaitsForever(SocketSource):
    async def watch(self, port):
        pass


class ForgetsABrokenPage(SocketSource):
    async def lose(self, port, why):
        pass


class DeafToHangup(SocketSource):
    async def see_off(self, port):
        await asyncio.sleep(3600)


class DiesOnUnknown(SocketSource):
    def command(self, port, message):
        return super().command(port, message) or message.get("type") not in {"played"}


class PlaysOnAfterAFlush(SocketSource):
    def offer(self, session):
        answer = super().offer(session)
        port = self.ports[session.id]

        async def flush():
            await SocketPort._drop(port)

        port.flush = flush
        return answer


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fault, name",
    [
        (OnePortForAll, "case_two_at_once_stay_apart"),
        (ShiftsSound, "case_sound_passes_unchanged_both_ways"),
        (WaitsForever, "case_the_sound_never_comes"),
        (ForgetsABrokenPage, "case_the_connection_breaks"),
        (DeafToHangup, "case_srw_ends_it"),
        (DiesOnUnknown, "case_unknown_messages_change_nothing"),
        (PlaysOnAfterAFlush, "case_an_interruption_drops_what_was_not_heard"),
    ],
    ids=lambda value: value if isinstance(value, str) else value.__name__,
)
async def test_the_list_finds_a_fault(opened, monkeypatch, fault, name):
    monkeypatch.setattr("voice_gateway.audio_socket.CLOSE_S", 0.1)

    class Broken(Page):
        async def source(self):
            healthy = await super().source()
            self.pages = fault(healthy.settings)
            return self.pages

    channel = await opened(Broken)
    with pytest.raises((AssertionError, TimeoutError)):
        async with asyncio.timeout(15):
            await CASES[name](channel)

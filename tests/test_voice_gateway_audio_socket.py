"""The audio socket's own rules; browser_live_talk.md §4.2, docs/voice-gateway.md.

What it shares with every other way in is in ``test_voice_gateway_channels.py``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace

import aiohttp
import pytest
import pytest_asyncio

from shared.runtime.live.webhook import (
    parse_incoming_call,
    sip_uri_user,
    verify_webhook,
)
from tests._fake_asterisk import until
from tests.test_voice_gateway_channels import (
    ACCEPT,
    GREETING,
    GREETING_SOUND,
    Page,
    PageOnALine,
    Phone,
    Scripted,
    attached,
    talk,
    until_closed,
    wave,
)
from voice_gateway.audio_socket import SocketPort, SocketSettings
from voice_gateway.errors import ConfigError
from voice_gateway.interfaces import FRAME_BYTES
from voice_gateway.sources import build_source

FORMAT = {"type": "audio/pcm", "rate": 16000, "channels": 1}
CREATE = {"transport": {"type": "websocket"}}


@pytest_asyncio.fixture
async def opened():
    channels = []

    async def make(kind=Page, **settings):
        channel = kind(**settings)
        channels.append(channel)
        return await channel.open()

    yield make
    for channel in channels:
        await channel.close()


async def dial(channel, **kwargs):
    port = channel.pages.runner.addresses[0][1]
    return await channel.http.ws_connect(f"ws://127.0.0.1:{port}/live-audio", **kwargs)


def hello(channel, **changes):
    return {
        "type": "hello",
        "version": 1,
        "ticket": channel.offer["ticket"],
        "client": "test",
        **changes,
    }


async def told(ws, timeout=2.0) -> dict:
    return await ws.receive_json(timeout=timeout)


async def to_the_end(ws, timeout=3.0) -> tuple[list[dict], int]:
    """Every text frame until the gateway closes, and its close code."""
    frames = []
    async with asyncio.timeout(timeout):
        async for message in ws:
            if message.type == aiohttp.WSMsgType.TEXT:
                frames.append(json.loads(message.data))
    return frames, ws.close_code


# -- the first frame ----------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes, code",
    [
        ({"type": "played", "ms": 1}, 4400),
        ({"version": "1"}, 4400),
        ({"version": True}, 4400),
        ({"version": None}, 4400),
        ({"ticket": 7}, 4400),
        ({"ticket": None}, 4400),
        ({"version": 2}, 4406),
        ({"version": 0}, 4406),
        ({"ticket": "x" * 43}, 4401),
        ({"ticket": "\ud800"}, 4401),
    ],
)
async def test_a_wrong_hello_is_refused_and_spares_the_ticket(opened, changes, code):
    channel = await opened()
    session = await channel.ring()
    ws = await dial(channel)
    await ws.send_json(hello(channel, **changes))
    assert await to_the_end(ws) == ([], code)
    # The talk still waits for its page, and the ticket still opens it.
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert (await told(ws))["type"] == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize("first", [b"\0" * 640, "{nope", "[]", "[" * 5000])
async def test_the_first_frame_must_be_a_hello(opened, first):
    channel = await opened()
    ws = await dial(channel)
    await (ws.send_bytes if isinstance(first, bytes) else ws.send_str)(first)
    assert await to_the_end(ws) == ([], 4400)


@pytest.mark.asyncio
async def test_a_connection_without_a_hello_is_closed_in_time(opened):
    channel = await opened(hello_timeout_s=0.2)
    ws = await dial(channel)
    assert await to_the_end(ws, 1.0) == ([], 4400)


@pytest.mark.asyncio
async def test_a_ticket_opens_one_page_and_dies_with_its_talk(opened):
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    first = await dial(channel)
    await first.send_json(hello(channel))
    assert (await told(first))["type"] == "ready"
    second = await dial(channel)
    await second.send_json(hello(channel))
    assert await to_the_end(second) == ([], 4409)
    assert session.state == "active"  # the first page is not disturbed
    await first.send_json({"type": "end"})
    await to_the_end(first)
    third = await dial(channel)
    await third.send_json(hello(channel))
    assert await to_the_end(third) == ([], 4401)


@pytest.mark.asyncio
async def test_tickets_are_32_random_bytes_and_not_kept_in_clear(opened):
    channel = await opened()
    tickets = set()
    for _ in range(3):
        await channel.ring()
        tickets.add(channel.offer["ticket"])
        assert len(channel.offer["ticket"]) == 43  # 32 bytes, base64url
    assert len(tickets) == 3
    assert all(isinstance(key, bytes) for key in channel.pages.tickets)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "origin, status",
    [
        (None, 101),
        ("http://pages.example", 101),  # the socket's own address
        ("https://kiosk.example:8443", 101),  # listed
        ("https://KIOSK.example:8443", 101),
        ("https://kiosk.example", 403),
        ("https://pages.example", 403),
        ("https://elsewhere.example", 403),
        ("null", 403),
        ("", 403),
    ],
)
async def test_only_known_pages_connect(opened, origin, status):
    listed = frozenset({"http://pages.example", "https://kiosk.example:8443"})
    channel = await opened(origins=listed)
    headers = {} if origin is None else {"Origin": origin}
    if status == 101:
        ws = await dial(channel, headers=headers)
        assert not ws.closed
        return
    with pytest.raises(aiohttp.WSServerHandshakeError) as refused:
        await dial(channel, headers=headers)
    assert refused.value.status == status


@pytest.mark.asyncio
async def test_connections_without_a_ticket_are_limited(opened):
    channel = await opened(max_waiting=2)
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    first, _second = await dial(channel), await dial(channel)
    with pytest.raises(aiohttp.WSServerHandshakeError) as refused:
        await dial(channel)
    assert refused.value.status == 503
    # A page with a ticket no longer counts: its place is free again.
    await first.send_json(hello(channel))
    assert (await told(first))["type"] == "ready"
    third = await dial(channel)
    assert not third.closed


@pytest.mark.asyncio
async def test_a_message_that_is_too_large_ends_the_talk(opened):
    channel = await opened(max_message_bytes=2048)
    session = await talk(channel)
    await channel.wires[session.id].send_bytes(b"\0" * 2050)
    await asyncio.wait_for(session.closed.wait(), 1)
    assert session.close_reason == "connection_lost"
    await until(lambda: session.id in channel.over)
    assert channel.wires[session.id].close_code == 1009


@pytest.mark.asyncio
async def test_nothing_is_compressed(opened):
    channel = await opened()
    assert (await dial(channel, compress=15)).compress == 0


# -- the talk opens -------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("page_first", [True, False])
async def test_ready_comes_once_the_page_is_there_and_srw_accepted(opened, page_first):
    channel = await opened()
    session = await channel.ring()
    if page_first:
        ws = await dial(channel)
        await ws.send_json(hello(channel))
        await ws.send_bytes(wave(300, 100))  # nobody listens yet
        await asyncio.sleep(0.15)
        assert session.state == "ringing"
        assert (await channel.post(session, "accept", ACCEPT)).status == 200
    else:
        assert (await channel.post(session, "accept", ACCEPT)).status == 200
        ws = await dial(channel)
        await ws.send_json(hello(channel))
    assert await told(ws) == {
        "type": "ready",
        "version": 1,
        "session_id": session.id,
        "audio": {"in": FORMAT, "out": FORMAT},
    }
    assert await told(ws) == {"type": "state", "state": "listening"}
    # Only sound sent after ``ready`` reaches the voice, which echoes it.
    pcm = wave(900, 40)
    await ws.send_bytes(pcm)
    heard = b""
    while len(heard) < len(pcm):
        heard += (await ws.receive(timeout=1)).data
    assert heard == pcm


@pytest.mark.asyncio
async def test_what_is_said_before_the_page_comes_waits_for_it(opened):
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    session.status("speaking")
    session.transcript("assistant", GREETING)
    session.problem("stage_failed", "speech: 503")
    await session.audio.play(GREETING_SOUND)
    await asyncio.sleep(0.1)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    frames, sound = [], b""
    async with asyncio.timeout(2):
        while len(sound) < len(GREETING_SOUND):
            message = await ws.receive()
            if message.type == aiohttp.WSMsgType.TEXT:
                frames.append(json.loads(message.data))
            else:
                sound += message.data
    assert sound == GREETING_SOUND
    assert frames[0]["type"] == "ready"
    assert frames[1] == {"type": "state", "state": "speaking"}
    item = frames[2].pop("id")
    assert isinstance(item, str) and item
    assert frames[2:] == [
        {
            "type": "transcript",
            "speaker": "assistant",
            "text": GREETING,
            "final": True,
        },
        {
            "type": "error",
            "code": "stage_failed",
            "message": "speech: 503",
            "fatal": False,
        },
    ]


@pytest.mark.parametrize("timed", [True, False])
@pytest.mark.asyncio
async def test_only_the_page_of_a_test_is_told_the_times(opened, timed):
    """No event of the talk: SRW would write it into the journal."""
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert (await told(ws))["type"] == "ready"
    assert await told(ws) == {"type": "state", "state": "listening"}
    _, events = session.subscribe()
    session.timed = timed
    session.timing(3, {"first_audio_ms": 4711, "delegated": True})
    session.status("thinking")
    messages = [await told(ws)]
    if timed:
        messages.append(await told(ws))
    times = {"type": "timing", "turn": 3, "first_audio_ms": 4711, "delegated": True}
    assert messages == [times] * timed + [{"type": "state", "state": "thinking"}]
    assert events.empty()


@pytest.mark.asyncio
async def test_frames_may_have_any_length(opened):
    channel = await opened()
    session = await talk(channel)
    pcm = wave(440, 100)
    ws = channel.wires[session.id]
    for start, end in ((0, 2), (2, 1000), (1000, 1000), (1000, 3200)):
        await ws.send_bytes(pcm[start:end])
    await until(lambda: len(channel.heard[session.id]) >= len(pcm))
    assert bytes(channel.heard[session.id]) == pcm
    # Half a sample at the end of a frame is dropped, not carried over.
    await ws.send_bytes(pcm[:640] + b"\x7f")
    await ws.send_bytes(pcm[640:1280])
    await until(lambda: len(channel.heard[session.id]) >= len(pcm) + 1280)
    assert bytes(channel.heard[session.id][len(pcm) :]) == pcm[:1280]


@pytest.mark.asyncio
async def test_flush_stands_between_the_old_sound_and_the_new(opened):
    channel = await opened()
    session = await talk(channel)
    ws = channel.wires[session.id]
    channel.readers[-1].cancel()
    await asyncio.gather(*channel.readers, return_exceptions=True)
    await session.audio.play(b"\1\0" * 16000)
    assert (await ws.receive(timeout=1)).data == b"\1\0" * 320
    await session.audio.flush()
    await session.audio.play(b"\2\0" * 320)
    order = []
    while not order or order[-1] != 2:
        message = await ws.receive(timeout=1)
        order.append(
            message.data[0]
            if message.type == aiohttp.WSMsgType.BINARY
            else json.loads(message.data)["type"]
        )
    assert order.count("flush") == 1 and order[-2:] == ["flush", 2]


@pytest.mark.asyncio
async def test_a_tap_interrupts_the_voice(opened):
    channel = await opened()
    session = await channel.ring()
    taps = []

    async def interrupt(target):
        taps.append(target)

    ws = await dial(channel)
    await ws.send_json(hello(channel))
    await ws.send_json({"type": "interrupt"})  # nobody speaks yet
    await asyncio.sleep(0.05)
    await channel.post(session, "accept", ACCEPT)
    await told(ws)
    await ws.send_json({"type": "interrupt"})  # an engine without the method
    await ws.send_bytes(wave(300, 20))
    while (await ws.receive(timeout=1)).type != aiohttp.WSMsgType.BINARY:
        pass
    session.engine.interrupt = interrupt
    await ws.send_json({"type": "interrupt"})
    await until(lambda: taps)
    assert taps == [session] and session.state == "active"


# -- the talk ends ----------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "action, body, reason",
    [
        ("reject", {"status_code": 480}, "rejected"),
        ("reject", {"status_code": 486}, "busy"),
        ("hangup", {}, "close_requested"),
    ],
)
async def test_the_page_is_told_why_it_ended(opened, action, body, reason):
    channel = await opened()
    session = await channel.ring()
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    if action == "hangup":
        await channel.post(session, "accept", ACCEPT)
    assert (await channel.post(session, action, body)).status == 200
    frames, code = await to_the_end(ws)
    assert frames[-1] == {"type": "closed", "reason": reason}
    assert code == 1000


@pytest.mark.asyncio
async def test_a_talk_nobody_takes_expires(opened):
    channel = await opened()
    channel.gateway.ringing_timeout_s = 0.2
    await channel.ring()
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert await to_the_end(ws) == ([{"type": "closed", "reason": "expired"}], 1000)


@pytest.mark.asyncio
async def test_a_failed_voice_is_the_gateways_failure(opened):
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    await told(ws)
    await session.fail("speech: 401")
    frames, code = await to_the_end(ws)
    assert frames[-2:] == [
        {
            "type": "error",
            "code": "voice_failed",
            "message": "speech: 401",
            "fatal": True,
        },
        {"type": "closed", "reason": "voice_failed"},
    ]
    assert code == 1011


@pytest.mark.asyncio
@pytest.mark.parametrize("answers", [True, False])
async def test_the_connection_stays_until_the_page_has_answered_the_close(
    opened, answers
):
    """A page still sends sound while the close frame is on its way. Were the
    connection gone by then, its reset could overtake the frame, and the page
    would not learn why the talk ended."""
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel, autoclose=False)
    await ws.send_json(hello(channel))
    await told(ws)
    connection = ws._response.connection
    await session.fail("speech: 401")
    while (message := await ws.receive(timeout=2)).type != aiohttp.WSMsgType.CLOSE:
        pass
    assert message.data == 1011
    for _ in range(10):
        await ws.send_bytes(b"\0" * FRAME_BYTES)
        await asyncio.sleep(0.03)
    assert connection.transport is not None and not connection.transport.is_closing()

    since = asyncio.get_running_loop().time()
    if answers:
        await ws._writer.close(1011)
    await until(lambda: connection.transport is None, 4)
    took = asyncio.get_running_loop().time() - since
    # A page that never answers is not waited for longer than CLOSE_S.
    assert took < 0.5 if answers else 1 < took < 3


@pytest.mark.asyncio
async def test_a_gateway_that_stops_says_goodbye(opened):
    channel = await opened()
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    await told(ws)
    end = asyncio.create_task(to_the_end(ws))
    await channel.api.close()
    frames, code = await end
    assert frames[-1] == {"type": "closed", "reason": "connection_lost"}
    assert code == 1011


@pytest.mark.asyncio
async def test_a_page_that_sends_no_sound_is_closed(opened):
    channel = await opened(silence_timeout_s=0.4)
    session = await channel.ring()
    await channel.post(session, "accept", ACCEPT)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    for _ in range(12):  # silence is sound: 0.6 s of it keep the talk open
        await ws.send_bytes(b"\0" * FRAME_BYTES)
        await ws.send_json({"type": "played", "ms": 0})
        await asyncio.sleep(0.05)
    assert session.state == "active"
    for _ in range(6):  # other messages are not
        await ws.send_json({"type": "played", "ms": 0})
        await asyncio.sleep(0.05)
    frames, code = await to_the_end(ws, 1.0)
    assert [f for f in frames if f["type"] in {"error", "closed"}] == [
        {
            "type": "error",
            "code": "no_sound",
            "message": "no sound arrived for 0.4 s",
            "fatal": True,
        },
        {"type": "closed", "reason": "connection_lost"},
    ]
    assert code == 1000 and session.close_reason == "connection_lost"


@pytest.mark.asyncio
async def test_a_page_that_closes_its_socket_hangs_up(opened):
    channel = await opened()
    session = await talk(channel)
    await channel.wires[session.id].close()
    await asyncio.wait_for(session.closed.wait(), 1)
    assert session.close_reason == "remote_hangup"


@pytest.mark.asyncio
async def test_a_page_that_stops_reading_is_closed(opened, monkeypatch):
    """Its own sound keeps the heartbeat quiet, so what is sent to it would
    pile up for as long as the voice talks."""
    monkeypatch.setattr("voice_gateway.audio_socket.STALLED_S", 0.3)
    monkeypatch.setattr("voice_gateway.audio_socket.CLOSE_S", 0.2)
    channel = await opened()
    session = await talk(channel)
    port = channel.pages.ports[session.id]

    async def stalled(data):
        await asyncio.sleep(3600)

    port.ws.send_bytes = stalled
    await session.audio.play(wave(300, 500))
    async with asyncio.timeout(3):
        while session.state == "active":
            await channel.send(session, b"\0" * FRAME_BYTES)
            await asyncio.sleep(0.02)
    assert session.close_reason == "connection_lost"
    await until(lambda: not channel.leftovers())


@pytest.mark.asyncio
async def test_a_page_that_leaves_while_it_rings_ends_it(opened):
    channel = await opened()
    session = await channel.ring()
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    await ws.send_json({"type": "end"})
    await asyncio.wait_for(session.closed.wait(), 1)
    assert session.close_reason == "remote_hangup"
    response = await channel.post(session, "accept", ACCEPT)
    assert response.status == 409


# -- making a talk --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_a_create_answers_with_the_address_and_a_ticket(opened):
    channel = await opened()
    response = await channel.api.post(
        "/v1/live/sessions", json={**CREATE, "place": "lobby"}
    )
    assert response.status == 201
    assert response.headers["Cache-Control"] == "no-store"
    body = await response.json()
    assert set(body) == {"session_id", "url", "ticket", "version"}
    assert body["url"] == "ws://pages.example/live-audio"
    assert body["version"] == 1
    session = channel.gateway.sessions[body["session_id"]]
    assert session.state == "ringing" and session.line is None
    await asyncio.sleep(0.1)
    assert channel.webhooks == []  # whoever created it starts its job


@pytest.mark.asyncio
async def test_a_create_needs_the_api_key(opened):
    channel = await opened()
    response = await channel.api.post(
        "/v1/live/sessions", json=CREATE, headers={"Authorization": "Bearer wrong"}
    )
    assert response.status == 401
    assert channel.gateway.sessions == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "body, status, code",
    [
        ({}, 400, "unsupported_transport"),
        ({"transport": "websocket"}, 400, "unsupported_transport"),
        ({"transport": {"type": "webrtc"}}, 400, "unsupported_transport"),
        ({**CREATE, "line": "attic"}, 404, "line_not_found"),
        ({**CREATE, "line": 3}, 400, "invalid_line"),
        ({**CREATE, "line": "bench", "caller": ""}, 400, "invalid_caller"),
        ({**CREATE, "line": "bench", "caller": "x" * 81}, 400, "invalid_caller"),
        ({**CREATE, "line": "bench", "caller": 5}, 400, "invalid_caller"),
    ],
)
async def test_a_wrong_create_makes_no_talk(opened, body, status, code):
    channel = await opened()
    response = await channel.api.post("/v1/live/sessions", json=body)
    assert response.status == status
    assert (await response.json())["error"]["code"] == code
    assert channel.gateway.sessions == {} and channel.webhooks == []


@pytest.mark.asyncio
async def test_a_gateway_without_a_socket_says_so():
    channel = await Scripted().open()
    try:
        response = await channel.api.post("/v1/live/sessions", json=CREATE)
        assert response.status == 404
        assert (await response.json())["error"]["code"] == "no_audio_socket"
    finally:
        await channel.close()


SID = "live_" + "0123456789abcdef" * 2


async def create(channel, sid=SID, **body):
    response = await channel.api.post(
        "/v1/live/sessions", json={**CREATE, "session_id": sid, **body}
    )
    return response.status, await response.json()


@pytest.mark.asyncio
async def test_the_creator_may_name_the_session_and_ask_again(opened):
    channel = await opened()
    first = await create(channel)
    assert first[0] == 201 and first[1]["session_id"] == SID
    assert await create(channel) == first
    session = channel.gateway.sessions[SID]
    # SRW asks again after the handover: the accept changes nothing.
    assert (await channel.post(session, "accept", ACCEPT)).status == 200
    assert await create(channel) == first
    assert channel.gateway.sessions == {SID: session} and len(channel.talkers) == 1
    # The repeated answer's ticket is the one that opens the talk.
    channel.offer = (await create(channel))[1]
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert (await told(ws))["session_id"] == SID
    status, body = await create(channel)
    assert (status, body["error"]["code"]) == (409, "already_connected")
    assert session.state == "active"
    await ws.send_json({"type": "end"})
    await to_the_end(ws)
    status, body = await create(channel)
    assert (status, body["error"]["code"]) == (409, "session_over")
    assert channel.gateway.sessions == {SID: session}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "sid",
    [
        "",
        "live_",
        "0123456789abcdef" * 2,
        "live_" + "0123456789ABCDEF" * 2,
        SID + "0",
        SID + "\n",
        SID[:-1],
        7,
        ["x"],
        {},
    ],
)
async def test_a_session_id_has_one_shape(opened, sid):
    channel = await opened()
    status, body = await create(channel, sid)
    assert (status, body["error"]["code"]) == (400, "invalid_session_id")
    assert channel.gateway.sessions == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "first, second",
    [
        ({}, {"line": "bench"}),
        ({"line": "bench"}, {}),
        ({"line": "bench"}, {"line": "attic"}),
        ({}, {"transport": {"type": "webrtc"}}),
        ({}, {"transport": None}),
    ],
)
async def test_a_named_session_stays_what_it_was(opened, first, second):
    channel = await opened()
    offer = await create(channel, **first)
    status, body = await create(channel, **second)
    assert (status, body["error"]["code"]) == (409, "session_mismatch")
    assert await create(channel, **first) == offer


@pytest.mark.asyncio
async def test_a_phone_call_is_not_given_to_a_page(opened):
    channel = await opened()
    channel.gateway.incoming_call(None, [], channel.gateway.source, session_id=SID)
    status, body = await create(channel)
    assert (status, body["error"]["code"]) == (409, "session_mismatch")


@pytest.mark.asyncio
async def test_a_phone_and_a_page_talk_at_the_same_time():
    phone, page = Phone(), Page()
    phone.beside = [await page.source()]
    await phone.open()
    try:
        page.api, page.http, page.gateway = phone.api, phone.http, phone.gateway
        phone.gateway.source = None  # each way in says who it is
        call, visit = await talk(phone), await talk(page)
        await asyncio.gather(
            phone.send(call, wave(440, 200)), page.send(visit, wave(900, 200))
        )
        await until(lambda: len(phone.heard[call.id]) >= 6400)
        await until(lambda: len(page.heard[visit.id]) >= 6400)
        assert bytes(phone.heard[call.id]) == wave(440, 200)
        assert bytes(page.heard[visit.id]) == wave(900, 200)
        await phone.leave(call)
        await asyncio.wait_for(call.closed.wait(), 1)
        assert visit.state == "active" and len(phone.webhooks) == 1
        await page.leave(visit)
        await asyncio.wait_for(visit.closed.wait(), 1)
    finally:
        await phone.close()


# -- a talk that belongs to a line -----------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "caller, user",
    [
        (None, "browser"),
        ("Room 12, Ms. O'Neil", "Room-12-Ms.-O-Neil"),
        ("Empfang Süd", "Empfang-Süd"),
        ('"><sip:9@evil.example>\r\nX: y', "sip-9-evil.example-X-y"),
        ("???", "unknown"),
    ],
)
async def test_a_talk_on_a_line_reaches_srw_like_a_call(opened, caller, user):
    channel = await opened(PageOnALine)
    channel.body = {**channel.body, **({"caller": caller} if caller else {})}
    session = await channel.ring()
    headers, body = channel.signed[0]
    payload = verify_webhook("whsec_aw==", headers, body)
    call = parse_incoming_call(payload, headers["webhook-id"])
    assert call.session_id == session.id
    assert sip_uri_user(call.sip_header("From")) == user
    assert sip_uri_user(call.sip_header("To")) == "bench"
    names = [h["name"] for h in payload["data"]["sip_headers"]]
    assert names == ["From", "To"]


@pytest.mark.asyncio
@pytest.mark.parametrize("refused_first", [False, True])
async def test_a_page_learns_at_once_that_srw_refused_its_line(opened, refused_first):
    channel = await opened(PageOnALine)
    channel.webhook_status = 403
    session = await channel.ring()
    if refused_first:
        await asyncio.wait_for(session.closed.wait(), 1)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert await to_the_end(ws, 1.0) == (
        [{"type": "closed", "reason": "rejected"}],
        1000,
    )
    assert session.state == "closed"


@pytest.mark.asyncio
async def test_a_page_that_comes_far_too_late_has_no_ticket(opened):
    channel = await opened(connect_timeout_s=0.2)
    session = await channel.ring()
    await channel.post(session, "reject", {"status_code": 480})
    await asyncio.sleep(0.3)
    ws = await dial(channel)
    await ws.send_json(hello(channel))
    assert await to_the_end(ws) == ([], 4401)
    assert not channel.pages.tickets


@pytest.mark.asyncio
async def test_an_unreachable_srw_leaves_it_ringing(opened):
    channel = await opened(PageOnALine)
    channel.webhook_status = 503
    session = await channel.ring()
    await asyncio.sleep(0.2)
    assert session.state == "ringing"


# -- the log ----------------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_log_names_talks_but_no_ticket_and_no_word(opened, caplog):
    caplog.set_level(logging.DEBUG)
    channel = await opened(PageOnALine)
    channel.body = {**channel.body, "caller": "Quillfeather"}
    accept = json.loads(json.dumps(ACCEPT))
    accept["session"]["instructions"] = "The safe is behind the zanzibar map."
    session = await channel.ring()
    ws = await dial(channel)
    await ws.send_json(hello(channel, client="kiosk\nforged line"))
    await channel.post(session, "accept", accept)
    driver = await attached(channel, session)
    session.transcript("caller", "Is the ptarmigan awake?")
    await session.engine.append(session, "instructions", GREETING, None)
    await ws.send_str('{"type": "played", "ms": "xylophone"}')
    await ws.send_json({"type": "end"})
    await until_closed(driver)
    await to_the_end(ws)
    log = caplog.text
    assert session.id in log and "kioskforged line" in log
    ours = "\n".join(
        record.getMessage()
        for record in caplog.records
        if record.name.startswith(("voice_gateway", "aiohttp"))
    )
    for secret in (
        channel.offer["ticket"],
        "zanzibar",
        "ptarmigan",
        "marigolds",
        "xylophone",
        "Quillfeather",
    ):
        assert secret not in ours


# -- how much was heard --------------------------------------------------------------------------


class Heard:
    """A port on a clock of its own whose sound has been sent."""

    def __init__(self):
        self.now = 100.0
        self.port = SocketPort(
            SimpleNamespace(id="live_x"), lead_ms=200, clock=lambda: self.now
        )
        self.port.started.set()

    async def send(self, ms: int):
        for _ in range(ms // 20):
            await self.port._send(b"\0" * FRAME_BYTES)

    def after(self, ms: float) -> int:
        self.now += ms / 1000
        return self.port.played_ms()


@pytest.mark.asyncio
async def test_without_reports_the_clock_counts():
    heard = Heard()
    assert heard.after(500) == 0
    await heard.send(200)
    assert heard.after(100) == 100
    assert heard.after(500) == 200  # never more than was sent
    await heard.send(100)
    assert heard.after(40) == 240


@pytest.mark.asyncio
async def test_the_pages_report_counts_and_the_clock_carries_it_on():
    heard = Heard()
    await heard.send(1000)
    assert heard.after(300) == 300
    heard.port.played(220)  # 80 ms are still in the page's buffer
    assert heard.port.played_ms() == 220
    assert heard.after(100) == 320
    heard.port.played(5000)
    assert heard.port.played_ms() == 1000


@pytest.mark.asyncio
async def test_a_page_that_lost_some_sound_does_not_leave_the_voice_audible():
    """The engine waits until everything sent was heard. A page that dropped
    100 ms on the way reports 900 forever."""
    heard = Heard()
    await heard.send(1000)
    heard.after(950)
    heard.port.played(900)
    assert heard.after(500) == 1000
    for _ in range(3):
        heard.port.played(900)
        assert heard.port.played_ms() == 1000
        heard.after(500)


@pytest.mark.asyncio
async def test_a_flush_overtakes_the_sound_a_slow_page_has_not_taken():
    heard = Heard()
    await heard.send(100)
    heard.port.state("speaking")
    await heard.port.flush()
    assert [json.loads(item) for item in heard.port._out] == [
        {"type": "state", "state": "speaking"},
        {"type": "flush"},
    ]


@pytest.mark.asyncio
async def test_a_flush_keeps_the_count_and_the_page_corrects_the_next_one():
    heard = Heard()
    await heard.send(1000)
    heard.after(400)
    before = heard.port.played_ms()
    await heard.port.flush()
    assert heard.port.played_ms() == before == 400
    assert heard.after(300) == 400  # nothing is queued any more
    heard.port.played(390)  # sent before the page saw the flush
    assert heard.port.played_ms() == 400
    heard.port.flushed(380)
    assert heard.port.played_ms() == 400
    # From here on the page's 380 is the gateway's 400.
    await heard.send(200)
    heard.after(100)
    heard.port.played(430)
    assert heard.port.played_ms() == 450


@pytest.mark.asyncio
async def test_a_page_without_flushed_still_reports():
    heard = Heard()
    await heard.send(1000)
    heard.after(400)
    await heard.port.flush()
    await heard.send(2000)
    heard.after(500)
    heard.port.played(860)
    assert heard.port.played_ms() == 900  # not believed yet
    heard.after(600)
    heard.port.played(1460)  # its count is taken as the gateway's estimate
    assert heard.port.played_ms() == 1500
    heard.after(100)
    heard.port.played(1500)
    assert heard.port.played_ms() == 1540


@pytest.mark.asyncio
async def test_two_flushes_are_answered_in_order():
    heard = Heard()
    await heard.send(400)
    heard.after(100)
    await heard.port.flush()
    await heard.send(400)
    heard.after(100)
    await heard.port.flush()
    heard.port.flushed(90)
    heard.port.played(170)
    assert heard.port.played_ms() == 200
    heard.port.flushed(180)
    await heard.send(400)
    heard.after(200)
    heard.port.played(330)
    assert heard.port.played_ms() == 350


# -- the settings ----------------------------------------------------------------------------------


def built(tmp_path, **settings) -> SocketSettings:
    return build_source({"kind": "socket", **settings}, tmp_path)().settings


def test_the_defaults(tmp_path):
    settings = built(tmp_path)
    assert settings == SocketSettings(
        host="127.0.0.1",
        port=18442,
        public_url="ws://127.0.0.1:18442/live-audio",
        origins=frozenset({"http://127.0.0.1:18442"}),
        hello_timeout_s=5.0,
        silence_timeout_s=5.0,
        connect_timeout_s=10.0,
        max_message_bytes=65536,
        max_waiting=50,
        lead_ms=200,
    )


def test_the_charts_entry(tmp_path):
    settings = built(
        tmp_path,
        listen="0.0.0.0:18442",
        public_url="wss://srw.example.com/live-audio",
        allowed_origins=["https://srw.example.com", "https://Kiosk.example:443/"],
    )
    assert (settings.host, settings.port) == ("0.0.0.0", 18442)
    assert settings.public_url == "wss://srw.example.com/live-audio"
    assert settings.origins == {"https://srw.example.com", "https://kiosk.example"}
    assert built(tmp_path, public_url="wss://a.example").public_url == (
        "wss://a.example/live-audio"
    )
    assert "*" in built(tmp_path, allowed_origins=["*"]).origins


@pytest.mark.parametrize(
    "settings, message",
    [
        ({"listen": "18442"}, "source.listen must"),
        ({"listen": 18442}, "source.listen must"),
        ({"listen": "0.0.0.0:18442"}, "source.public_url is needed"),
        ({"public_url": "https://a.example"}, "source.public_url must"),
        ({"public_url": "wss://user:pw@a.example"}, "source.public_url must"),
        ({"public_url": "wss://a.example/x?ticket=1"}, "source.public_url must"),
        ({"public_url": 7}, "source.public_url must"),
        ({"allowed_origins": "https://a.example"}, "source.allowed_origins must"),
        ({"allowed_origins": ["a.example"]}, "source.allowed_origins must"),
        ({"allowed_origins": ["https://a.example/x"]}, "source.allowed_origins must"),
        ({"hello_timeout_s": 0}, "source.hello_timeout_s must be a number"),
        ({"silence_timeout_s": True}, "source.silence_timeout_s must be a number"),
        ({"connect_timeout_s": "5"}, "source.connect_timeout_s must be a number"),
        ({"max_message_bytes": 1.5}, "source.max_message_bytes must be an integer"),
        ({"max_waiting": 0}, "source.max_waiting must be an integer"),
        ({"lead_ms": 5000}, "source.lead_ms must be an integer"),
        ({"ticket_ttl": 5}, "unknown socket settings: ticket_ttl"),
    ],
)
def test_an_unusable_setting_is_refused(tmp_path, settings, message):
    with pytest.raises(ConfigError, match=message):
        built(tmp_path, **settings)

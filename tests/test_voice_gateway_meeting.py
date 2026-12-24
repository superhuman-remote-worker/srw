"""A second client of the audio socket, written only from docs/voice-gateway.md.

``tests/_meeting_client.py`` knows the public page and nothing of the
gateway's code; here it holds a whole talk with the real gateway. What it
could not do from the page alone would be a hole in the contract
(knowledge-base/knowledge/features/browser_live_talk.md §12, WP1).
"""

from __future__ import annotations

import ast
import asyncio
import re
import socket
import sys
from pathlib import Path

import pytest
import pytest_asyncio

from tests import _meeting_client
from tests._fake_asterisk import until
from tests._meeting_client import MeetingPage, make_talk, mix
from tests.test_voice_gateway_channels import (
    ACCEPT,
    GREETING,
    GREETING_SOUND,
    KEY,
    PageOnALine,
    Talker,
    attached,
    until_closed,
    wave,
)
from voice_gateway.audio_socket import SocketSettings, SocketSource

DOCS = Path(__file__).resolve().parents[1] / "docs" / "voice-gateway.md"


class Listener(Talker):
    """Keeps what it hears and stops talking when it is tapped."""

    async def start(self, session, body):
        self.heard = bytearray()
        await super().start(session, body)

    async def _echo(self):
        async for frame in self.audio.frames():
            self.heard += frame

    async def interrupt(self, session):
        await self.audio.flush()


def free_port() -> int:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


class Meeting(PageOnALine):
    """The gateway as an operator sets it up: a line and a public address."""

    async def source(self):
        port = free_port()
        self.pages = SocketSource(
            SocketSettings(port=port, public_url=f"ws://127.0.0.1:{port}/live-audio")
        )
        return self.pages

    def talker(self):
        self.talkers.append(Listener())
        return self.talkers[-1]

    @property
    def address(self) -> str:
        return str(self.api.make_url("")).rstrip("/")


@pytest_asyncio.fixture
async def meeting():
    channel = await Meeting().open()
    yield channel
    await channel.close()


@pytest.mark.asyncio
async def test_two_people_in_a_meeting_talk_to_the_voice(meeting):
    talk = await make_talk(
        meeting.http, meeting.address, KEY, line="bench", caller="Meeting room"
    )
    async with asyncio.timeout(20), MeetingPage(meeting.http, talk) as page:
        # The page is there first; SRW accepts what the webhook announced.
        await until(lambda: meeting.webhooks)
        session = meeting.gateway.sessions[meeting.webhooks[0]["data"]["session_id"]]
        assert talk["session_id"] == session.id and not page.ready.is_set()
        assert (await meeting.post(session, "accept", ACCEPT)).status == 200
        await asyncio.wait_for(page.ready.wait(), 2)
        voice = meeting.talkers[0]
        driver = await attached(meeting, session)

        await voice.append(session, "instructions", GREETING, None)
        await until(lambda: page.played_ms >= 200)
        assert GREETING_SOUND in bytes(page.heard)
        assert page.said == [("assistant", GREETING)]
        assert page.states == ["listening", "speaking", "listening"]

        # Two people, one stream: B starts while A is still speaking.
        a, b = wave(440, 600, 7000), wave(700, 300, 9000)
        page.speak("A", a)
        page.speak("B", b"\0" * 9600 + b)
        both = mix(a, b"\0" * 9600 + b)
        assert both[:9600] == a[:9600] and both != a
        await until(lambda: both in bytes(voice.heard), 4)
        session.transcript("caller", "Is the small room free at ten?")
        await until(lambda: page.said[-1][0] == "user")

        # The voice answers at length, and somebody taps.
        before = page.played_ms
        await session.audio.play(wave(300, 5000))
        await until(lambda: page.played_ms >= before + 700)
        await page.tap()
        await until(lambda: page.flushes)
        await until(lambda: not session.audio._cuts)  # its answer arrived
        assert abs(session.audio.played_ms() - page.flushes[0]) <= 60
        silent_from = page.played_ms
        await asyncio.sleep(0.4)
        assert page.played_ms == silent_from and session.state == "active"

        # What is said next is heard whole, and counted on.
        await session.audio.play(wave(900, 400))
        await until(lambda: page.played_ms >= silent_from + 400)
        await asyncio.sleep(0.6)
        assert abs(session.audio.played_ms() - page.played_ms) <= 80

        await page.leave()
        assert (page.reason, page.close_code) == ("remote_hangup", 1000)
        assert page.errors == []
        assert (await until_closed(driver))[0] == "remote_hangup"


@pytest.mark.asyncio
async def test_the_client_learns_of_a_refusal_from_the_page_alone(meeting):
    meeting.webhook_status = 403
    talk = await make_talk(meeting.http, meeting.address, KEY, line="bench")
    async with asyncio.timeout(5), MeetingPage(meeting.http, talk) as page:
        await page.closed.wait()
        assert (page.reason, page.close_code) == ("rejected", 1000)
    with pytest.raises(RuntimeError, match="404 line_not_found"):
        await make_talk(meeting.http, meeting.address, KEY, line="attic")


def test_the_client_uses_nothing_of_srw():
    tree = ast.parse(Path(_meeting_client.__file__).read_text())
    modules = {
        (node.module if isinstance(node, ast.ImportFrom) else name.name).split(".")[0]
        for node in ast.walk(tree)
        if isinstance(node, ast.Import | ast.ImportFrom)
        for name in node.names
    }
    assert modules - set(sys.stdlib_module_names) == {"aiohttp"}


# -- the page says what the gateway does ------------------------------------------------


def contract() -> str:
    text = DOCS.read_text()
    start = text.index("## Talk from a page: the audio socket")
    return text[start : text.index("\n## ", start + 10)]


def test_the_page_marks_the_contract_as_experimental():
    assert "**Experimental.**" in contract()


def test_the_page_names_every_code_reason_and_message():
    from voice_gateway import audio_socket, server, session

    text = contract()
    for code in (
        audio_socket.NORMAL,
        audio_socket.GATEWAY_FAILED,
        audio_socket.BAD_HELLO,
        audio_socket.BAD_TICKET,
        audio_socket.BAD_VERSION,
        audio_socket.HAS_A_PAGE,
    ):
        assert f"| {code} |" in text
    source = Path(audio_socket.__file__).read_text()
    sent = set(re.findall(r'(?:_tell\(\s*type=|"type": )"(\w+)"', source))
    read = set(re.findall(r'kind == "(\w+)"', source)) | {"hello"}
    assert {"ready", "state", "transcript", "error", "flush", "closed"} <= sent
    assert {"end", "played", "flushed", "interrupt"} <= read
    for kind in sent | read:
        assert f'"type": "{kind}"' in text, kind
    for state in session.STATES:
        assert f"`{state}`" in text
    # The create call's own refusals.
    create = Path(server.__file__).read_text()
    create = create[
        create.index("async def create(") : create.index("async def control(")
    ]
    refusals = re.findall(r'\d{3},\s*"(\w+)"', create)
    assert "session_mismatch" in refusals
    for code in {*refusals, "already_connected", "session_over", "busy"}:
        assert f"`{code}`" in text, code


def test_the_page_lists_the_socket_settings_with_their_defaults():
    from dataclasses import fields

    rows = dict(re.findall(r"^\| `(\w+)` \| ([^|]+) \|", contract(), re.MULTILINE))
    names = {"host": "listen", "port": "listen", "origins": "allowed_origins"}
    for field in fields(SocketSettings):
        name = names.get(field.name, field.name)
        assert name in rows, name
        if name not in {"listen", "public_url", "allowed_origins"}:
            assert float(rows[name]) == field.default, name
    assert rows["listen"] == "`127.0.0.1:18442`"

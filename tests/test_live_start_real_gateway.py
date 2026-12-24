"""A page's talk through SRW's own voice gateway (browser_live_talk.md §4.1, §4.2).

The other tests of the start use a fake gateway. Here the orchestrator talks to
``src/voice_gateway`` itself, with its ``echo`` engine and its audio socket, so
that both sides keep to one contract: the start, the ticket, the repeated
request, a full gateway, and the hang-up of a deleted job.
"""

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace

import aiohttp
import pytest
import pytest_asyncio
from aiohttp.test_utils import TestServer

from orchestrator.services.live import retire
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    KEY,
    VOICE,
    db,
    desk,
    pg,
)
from voice_gateway.audio_socket import SocketSettings, SocketSource
from voice_gateway.config import Config
from voice_gateway.server import Gateway

PUBLIC_URL = "wss://voice.example/live-audio"


@pytest_asyncio.fixture
async def gateway():
    """Takes the fake one's place in ``desk``: one voice, one talk at a time."""
    pages = SocketSource(SocketSettings(port=0, public_url=PUBLIC_URL))
    real = Gateway(
        Config(
            "127.0.0.1",
            0,
            (KEY.encode(),),
            "http://srw.test",
            {},
            {VOICE: {"engine": "echo"}},
            max_sessions=1,
        ),
        sources=[pages],
    )
    async with TestServer(real.app) as server:
        yield SimpleNamespace(
            api_base=str(server.make_url("/v1")).rstrip("/"),
            sessions=real.sessions,
            port=lambda: pages.runner.addresses[0][1],
        )


@pytest.mark.asyncio
async def test_a_page_talks_until_its_job_is_deleted(desk, monkeypatch):  # noqa: F811
    # No driver listens here, so nobody reports the end of the talk.
    monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.2)
    who = await desk.token(desk.owner)
    started = await desk.start(who=who, key="tap", place="Lobby")
    assert started.status_code == 201, started.text
    answer = started.json()
    assert answer["transport"]["url"] == PUBLIC_URL
    # Asked again before the page has connected: the same talk and ticket.
    assert (await desk.start(who=who, key="tap", place="Lobby")).json() == answer
    # The only place is taken, and no second job is made.
    full = await desk.start(who=who)
    assert (full.status_code, full.json()["detail"]["code"]) == (409, "busy")
    assert (await desk.made()).jobs == 1

    async with (
        aiohttp.ClientSession() as http,
        http.ws_connect(f"ws://127.0.0.1:{desk.gateway.port()}/live-audio") as page,
    ):
        await page.send_json(
            {"type": "hello", "version": 1, "ticket": answer["transport"]["ticket"]}
        )
        ready = await page.receive_json(timeout=5)
        assert ready["type"] == "ready"
        session = await desk.store.get(answer["session_id"])
        assert ready["session_id"] == session["provider_session_id"]
        again = await desk.start(who=who, key="tap", place="Lobby")
        assert again.json()["detail"]["code"] == "already_connected"

        desk.app.state.resources.vector_db = _Vectors()
        deleting = asyncio.create_task(
            desk.client.delete(
                f"/api/jobs/{answer['job_id']}",
                headers=await desk.token(desk.owner, "jobs:write"),
            )
        )
        told = []
        async with asyncio.timeout(10):
            async for message in page:
                if message.type == aiohttp.WSMsgType.TEXT:
                    told.append(json.loads(message.data))
        assert (told[-1]["type"], told[-1]["reason"]) == ("closed", "close_requested")
        assert (await deleting).status_code == 200
    assert desk.gateway.sessions[session["provider_session_id"]].state == "closed"
    assert await desk.store.get(answer["session_id"]) is None
    # Its place is free again.
    assert (await desk.start(who=who)).status_code == 201


@pytest.mark.asyncio
async def test_a_start_above_the_daily_limit_gives_its_place_back(desk):  # noqa: F811
    await desk.db.update_automation(desk.automation, max_fires_per_day=1)
    assert await desk.db.claim_live_automation_fire(desk.automation)
    refused = await desk.start()
    assert refused.json()["detail"]["code"] == "fire_limit"
    [turned_away] = desk.gateway.sessions.values()
    assert turned_away.state == "closed"
    # The gateway has one place.
    await desk.db.update_automation(desk.automation, max_fires_per_day=2)
    assert (await desk.start()).status_code == 201


class _Vectors:
    """The vector store has no part in this: its retirement is answered."""

    def acquire(self):
        return self

    async def __aenter__(self):
        return SimpleNamespace(execute=self._execute)

    async def __aexit__(self, *_exc):
        return False

    async def _execute(self, *_args):
        return "SELECT 1"

"""A talk with a voice's draft (browser_live_talk.md §4.11 step 3, row "Talk"), on a real store.

The application answers in front of SRW's own voice gateway, whose stand-in
plays the job, and of a fake GPT-Live, for which SRW plays it.
"""

from __future__ import annotations

import asyncio
import json
import logging
from uuid import uuid4
from types import SimpleNamespace

import aiohttp
import pytest
import pytest_asyncio

from orchestrator.services.live import tryout_talk
from orchestrator.services.live.gateway import GatewayRefused
from tests._fake_asterisk import until
from tests._fake_gpt_live import FakeGptLive
from tests.test_live_direct_postgres import ADDRESS, OFFER
from tests.test_live_tryout_postgres import (  # noqa: F401 (fixtures)
    ANSWER,
    FACTS,
    KEYS,
    OWN,
    db,
    desk,
    draft,
    gateway,
    house,
    lab,
    made_here,
    models,
    own_draft,
    pg,
    room,
)
from tests.test_live_voices_postgres import GPT, KEY, SECOND, _catalog, _voice
from tests.test_voice_gateway_tryouts import Asked, TestedVoice

#: What the job of a test answers, by a word of the caller, and otherwise.
TEST = {
    **OWN,
    "answers": [{"keywords": ["8V"], "answer": ANSWER}],
    "answer": "Nobody knows 6Q.",
}


@pytest_asyncio.fixture
async def talks(lab, monkeypatch):  # noqa: F811
    """The lab with voices that hand over what they hear, and a GPT-Live."""
    monkeypatch.setitem(tryout_talk.SCRIPT, "delay_s", 0.2)
    talkers: list[Asked] = []

    def talker():
        talkers.append(Asked())
        return talkers[-1]

    monkeypatch.setattr(TestedVoice, "__call__", lambda self: talker())
    openai = FakeGptLive(api_key=KEY)
    await openai.start()
    endpoint = await lab.db.create_system_llm_endpoint(
        f"openai-{uuid4()}", openai.api_base, KEY, "y-5T"
    )
    await _catalog(
        lab.desk,
        GPT,
        endpoint=endpoint["id"],
        params_json={"adapter": "openai-live"},
    )

    async def start(live: dict, *, who=None, **body):
        return await lab.desk.client.post(
            "/api/experts/voice-tests/talk",
            json={"live": live, **body},
            headers=who or lab.owner,
        )

    async def over() -> dict:
        """The talk's use, once SRW has seen its end."""
        async with asyncio.timeout(8):
            while not (rows := await lab.used()):
                await asyncio.sleep(0.02)
        assert len(rows) == 1
        return rows[0]

    yield SimpleNamespace(
        **{
            **vars(lab),
            "openai": openai,
            "talkers": talkers,
            "start": start,
            "over": over,
        }
    )
    for session in list(openai.sessions):
        await openai._close_session(openai.sessions[session], "remote_hangup")
    await asyncio.gather(*lab.resources.live_tasks.tasks.values())
    await openai.stop()


def gpt(test: dict | None = TEST) -> dict:
    live = _voice(model=GPT)["live"]
    return live if test is None else {**live, "test": test}


async def refusal(response) -> tuple:
    detail = response.json()["detail"]
    return response.status_code, detail["code"], detail.get("field")


class TestAVoiceOfTheGateway:
    @pytest.mark.asyncio
    async def test_the_page_gets_a_talk_like_any_other(self, talks):
        response = await talks.start(draft(test=TEST))
        assert response.status_code == 201, response.text
        answer = response.json()
        transport = answer.pop("transport")
        assert answer == {"delay_s": 0.2, "max_duration_s": 300}
        assert (transport["type"], transport["version"]) == ("websocket", 1)
        [session] = talks.gateway.real.sessions.values()
        port = talks.gateway.real.socket.ports[session.id]
        assert (transport["ticket"], transport["url"]) == (
            port.ticket,
            "wss://voice.example/live",
        )
        # The draft's texts, and the job played where the voice stands.
        [voice] = talks.talkers
        await until(lambda: voice.told)
        assert FACTS in voice.body["session"]["instructions"]
        assert "Hello." in voice.told[0][1]
        asked = voice.hear("When does the boat 8V leave?")
        await until(lambda: len(voice.told) == 2)
        assert voice.told[1] == ("commentary", ANSWER, asked)
        assert session.timed is True

    @pytest.mark.asyncio
    async def test_it_costs_what_the_gateway_counted(self, talks):
        await talks.start(draft(test=TEST))
        [session] = talks.gateway.real.sessions.values()
        await session.control("hangup", {})
        used = await talks.over()
        assert float(used["quantity"]) == pytest.approx(session.seconds, abs=0.01)
        assert (used["source"], used["resource"]) == ("live-test", SECOND)
        assert str(used["user_id"]) == talks.desk.owner
        assert used["details"] == {"voice_test": "talk"}

    @pytest.mark.asyncio
    async def test_a_voice_of_three_own_models(self, talks, made_here, caplog):  # noqa: F811
        with caplog.at_level(logging.DEBUG):
            response = await talks.start(own_draft(TEST))
        assert response.status_code == 201, response.text
        assert len(made_here) == 1
        assert not [key for key in KEYS.values() if key in response.text + caplog.text]
        [session] = talks.gateway.real.sessions.values()
        assert session.state == "active"
        await session.control("hangup", {})
        used = await talks.over()
        assert used["resource"] == talks.talkers[0].body["session"]["model"]
        assert len(used["details"]["models"]) == 3

    @pytest.mark.asyncio
    async def test_one_test_at_a_time(self, talks):
        assert (await talks.start(draft(test=TEST))).status_code == 201
        again = await talks.start(draft(test=TEST))
        assert await refusal(again) == (409, "test_running", None)
        assert len(talks.gateway.real.sessions) == 1

    @pytest.mark.asyncio
    async def test_a_gateway_from_before_makes_no_talk(self, talks, monkeypatch):
        """It would take the request for a talk that SRW's caller answers."""
        monkeypatch.setattr("voice_gateway.server.TESTS_VERSION", 0)
        response = await talks.start(draft(test=TEST))
        assert await refusal(response) == (409, "no_voice_tests", None)
        assert talks.gateway.real.sessions == {}

    @pytest.mark.asyncio
    async def test_a_voice_needs_no_situations_to_be_talked_with(self, talks):
        test = {"knows": OWN["knows"]}
        assert (await talks.start(draft(test=test))).status_code == 201


class TestGptLive:
    @pytest.mark.asyncio
    async def test_srw_plays_the_job(self, talks):
        """Over the talk's events; the page only talks."""
        response = await talks.start(gpt(), offer=OFFER)
        assert response.status_code == 201, response.text
        [sid] = talks.openai.sessions
        assert response.json() == {
            "transport": {"type": "webrtc", "sdp": talks.openai.answer_to(sid)},
            "delay_s": 0.2,
            "max_duration_s": 300,
        }
        session = talks.openai.session(sid)
        assert session.attach_count == 1  # before the page gets its answer
        loop = asyncio.get_running_loop()
        await talks.openai.say(sid, "caller", "When does the boat ")
        await talks.openai.say(sid, "caller", "8V leave?")
        began, first = loop.time(), await talks.openai.delegate(sid)
        await until(lambda: len(session.commands) == 1)
        assert loop.time() - began >= 0.2
        await talks.openai.say(sid, "voice", "The boat 8V, one moment.")
        await talks.openai.say(sid, "caller", "And lunch?")
        second = await talks.openai.delegate(sid)
        await until(lambda: len(session.commands) == 2)
        ids = {command.pop("event_id") for command in session.commands}
        assert len(ids) == 2
        assert session.commands == [
            {
                "type": "session.commentary.append",
                "content": text,
                "delegation_id": delegation,
            }
            # Only what the caller said, and only since the request before.
            for text, delegation in ((ANSWER, first), ("Nobody knows 6Q.", second))
        ]

    @pytest.mark.asyncio
    async def test_its_create_is_that_of_a_real_talk(self, talks):
        """Both lists too: the page of a test may do and see no more."""
        await talks.start(gpt(), offer=OFFER)
        [create] = talks.openai.page_creates
        assert create["transport"] == {"type": "webrtc", "sdp": OFFER}
        session = create["session"]
        channel = session["client"]["data_channel"]
        assert channel["allowed_client_events"] == ["session.close"]
        assert {"type": "session.started"} not in channel["allowed_server_events"]
        assert len(channel["allowed_server_events"]) == 4
        assert FACTS in session["instructions"]
        [greeting] = session["input"]
        assert "Hello." in greeting["content"][0]["text"]
        assert session["audio"]["output"]["voice"]

    @pytest.mark.asyncio
    async def test_it_costs_what_openai_counted(self, talks):
        await talks.start(gpt(), offer=OFFER)
        [session] = talks.openai.sessions.values()
        session.usage_seconds = 47.0
        await talks.openai._close_session(session, "remote_hangup")
        used = await talks.over()
        assert (float(used["quantity"]), used["resource"]) == (47.0, GPT)
        assert used["details"] == {"voice_test": "talk"}
        assert "hangup" not in [action for action, _ in session.rest_calls]

    @pytest.mark.asyncio
    async def test_it_ends_after_its_time(self, talks, monkeypatch):
        """Whatever the page does: every minute costs."""
        monkeypatch.setitem(tryout_talk.SCRIPT, "max_duration_s", 1)
        await talks.start(gpt(), offer=OFFER)
        [session] = talks.openai.sessions.values()
        session.usage_seconds = 16.5
        assert float((await talks.over())["quantity"]) == 16.5
        assert [action for action, _ in session.rest_calls] == ["hangup"]

    @pytest.mark.asyncio
    async def test_a_talk_nobody_follows_any_more_is_ended(self, talks):
        """Its events broke off: nobody would answer it, or see its end."""
        await talks.start(gpt(), offer=OFFER)
        [session] = talks.openai.sessions.values()
        await asyncio.sleep(0.3)
        for ws in list(session.sockets):
            await ws.close()
        used = await talks.over()
        assert [action for action, _ in session.rest_calls] == ["hangup"]
        assert 0.3 <= float(used["quantity"]) < 5  # by SRW's own clock

    @pytest.mark.asyncio
    async def test_srw_ends_it_when_it_stops(self, talks):
        await talks.start(gpt(), offer=OFFER)
        [session] = talks.openai.sessions.values()
        await talks.resources.live_tasks.drain()
        assert [action for action, _ in session.rest_calls] == ["hangup"]
        assert len(await talks.used()) == 1

    @pytest.mark.asyncio
    async def test_a_talk_whose_events_cannot_be_read_is_none(self, talks, monkeypatch):
        monkeypatch.setattr(tryout_talk, "ATTACH_SECONDS", 0.4)

        async def closed(request):
            return FakeGptLive._error(409, "session_not_active", "no")

        for route in talks.openai._app.router.routes():
            if route.method == "GET" and "attach" in route.resource.canonical:
                monkeypatch.setattr(route, "_handler", closed)
        response = await talks.start(gpt(), offer=OFFER)
        assert await refusal(response) == (502, "talk_not_followed", None)
        [session] = talks.openai.sessions.values()
        assert [action for action, _ in session.rest_calls] == ["hangup"]

    @pytest.mark.asyncio
    async def test_a_start_is_answered_when_the_hang_up_breaks_too(
        self, talks, monkeypatch
    ):
        async def unread(*_):
            raise GatewayRefused(502, "talk_not_followed", "no events")

        async def broken(*_):
            raise RuntimeError("no hang-up")

        monkeypatch.setattr(tryout_talk._Talk, "_attach", unread)
        monkeypatch.setattr(tryout_talk._Talk, "hang_up", broken)
        async with asyncio.timeout(5):
            response = await talks.start(gpt(), offer=OFFER)
        assert await refusal(response) == (502, "talk_not_followed", None)

    @pytest.mark.parametrize("offer", [None, "", "v=0\r\nm=video 9"])
    @pytest.mark.asyncio
    async def test_it_needs_an_offer(self, talks, offer):
        body = {} if offer is None else {"offer": offer}
        response = await talks.start(gpt(), **body)
        assert await refusal(response) == (409, "offer_required", None)
        assert talks.openai.page_creates == []

    @pytest.mark.asyncio
    async def test_an_engine_that_cannot_lock_pages_out(self, talks, monkeypatch):
        monkeypatch.setattr(
            "orchestrator.services.live.direct.locks_pages_out", lambda engine: False
        )
        response = await talks.start(gpt(), offer=OFFER)
        assert (await refusal(response))[:2] == (501, "webrtc_unavailable")
        assert talks.openai.page_creates == []

    @pytest.mark.asyncio
    async def test_what_openai_refuses_is_said_without_its_words(self, talks, caplog):
        talks.openai.create_refusal = (400, "bad_voice_7R", f"quotes {OFFER}")
        with caplog.at_level(logging.DEBUG):
            response = await talks.start(gpt(), offer=OFFER)
        assert await refusal(response) == (502, "talk_refused", None)
        assert "bad_voice_7R" in response.text
        assert ADDRESS not in response.text + caplog.text
        assert await talks.used() == []


class TestBoth:
    @pytest.mark.parametrize("live", [draft(test=TEST), gpt()])
    @pytest.mark.asyncio
    async def test_no_job_no_session_no_journal(self, talks, live):
        before = await talks.counts()
        assert (await talks.start(live, offer=OFFER)).status_code == 201
        for session in talks.gateway.real.sessions.values():
            await session.control("hangup", {})
        for session in talks.openai.sessions.values():
            session.usage_seconds = 3.0
            await talks.openai._close_session(session, "remote_hangup")
        await talks.over()
        after = await talks.counts()
        changed = {
            name: after[name] - n for name, n in before.items() if after[name] != n
        }
        assert changed.pop("audit: public.usage_events") == 1
        assert all(name.startswith("audit: public.usage_") for name in changed)

    @pytest.mark.parametrize("model", [SECOND, GPT])
    @pytest.mark.asyncio
    async def test_it_asks_for_the_same_rights_as_saving(self, talks, model):
        live = {**_voice(model=model)["live"], "test": TEST}
        weak = await talks.desk.token(talks.desk.owner, "jobs:write", "live:start")
        assert (await talks.start(live, offer=OFFER, who=weak)).status_code == 403
        row = await talks.db.find_model_by_model_id(model)
        await talks.db.update_model(str(row["id"]), access="restricted")
        response = await talks.start(live, offer=OFFER)
        assert await refusal(response) == (422, "voice_refused", "live.engine.model")
        assert talks.openai.page_creates == [] and talks.talkers == []


@pytest.mark.asyncio
async def test_the_page_of_a_test_hears_the_times(talks):
    """From SRW's route to the page's socket, on the wire."""
    transport = (await talks.start(draft(test=TEST))).json()["transport"]
    [session] = talks.gateway.real.sessions.values()
    port = talks.gateway.real.socket.runner.addresses[0][1]
    async with (
        aiohttp.ClientSession() as http,
        http.ws_connect(f"ws://127.0.0.1:{port}/live-audio") as page,
    ):
        await page.send_json(
            {"type": "hello", "version": 1, "ticket": transport["ticket"]}
        )
        session.timing(1, {"first_audio_ms": 6174})
        async with asyncio.timeout(5):
            while (
                message := await page.receive()
            ).type is not aiohttp.WSMsgType.TEXT or (told := json.loads(message.data))[
                "type"
            ] != "timing":
                pass
    assert told == {"type": "timing", "turn": 1, "first_audio_ms": 6174}

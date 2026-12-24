"""A page talks to GPT-Live directly (browser_live_talk.md §4.15), on a real store.

The application, the automation and the pod are those of
``test_live_start_postgres``. The line's voice is GPT-Live here, so the server the
orchestrator asks for a talk is a fake OpenAI (``tests/_fake_gpt_live.py``) and no
voice gateway is involved.
"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio

from agent.subagents.live import _CALL_GONE
from orchestrator.application import live as live_composition
from orchestrator.services.live import direct as direct_talk
from orchestrator.services.live import retire
from orchestrator.services.live.ledger import usage_event
from orchestrator.services.live.instructions import (
    GPT_LIVE_IDLE_INSTRUCTION,
    WAITING_INSTRUCTION,
    GPT_LIVE_RULES,
    LIVE_VOICE_RULES,
)
from shared.runtime.live.say_now import say_now
from tests._fake_gpt_live import FakeGptLive
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    BRIEFING,
    PLACE,
    _code,
    db,
    desk,
    gateway,
    pg,
)

MODEL = "gpt-live-1.1"
#: The same voice in another version; no line here has it.
OTHER = "gpt-live-1.2"
KEY = "sk-direct-key-5T"
#: The visitor's address stands nowhere else.
ADDRESS = "203.0.113.77"
OFFER = (
    "v=0\r\no=- 4611 2 IN IP4 127.0.0.1\r\ns=-\r\nt=0 0\r\n"
    "m=audio 9 UDP/TLS/RTP/SAVPF 111\r\na=ice-ufrag:uf7Q\r\n"
    f"a=candidate:1 1 udp 2122 {ADDRESS} 50123 typ host\r\n"
)


@pytest_asyncio.fixture
async def direct(desk):  # noqa: F811
    """A live automation on a line whose voice is GPT-Live. The gateway's entry is
    off: such a talk needs none."""
    engine = await FakeGptLive(api_key=KEY).start()

    async def model(
        api_base: str, model_id: str = MODEL, endpoint_id: str | None = None
    ) -> str:
        previous = await desk.db.find_model_by_model_id(model_id)
        if previous is not None:
            await desk.db.delete_model(str(previous["id"]))
        if endpoint_id is None:
            endpoint = await desk.db.create_system_llm_endpoint(
                f"openai-{uuid4().hex[:8]}", api_base, KEY, "y-5T"
            )
            endpoint_id = str(endpoint["id"])
        await desk.db.create_model(
            provider_kind="endpoint",
            provider_ref=endpoint_id,
            model_id=model_id,
            display_label="GPT-Live",
            capabilities=["live_voice"],
            family="default",
            params_json={"adapter": "openai-live"},
            enabled=True,
        )
        return endpoint_id

    place = await model(engine.api_base)
    desk.app.state.resources.settings.live_audio_socket_enabled = False
    connector = await desk.line(MODEL)
    automation = await desk.new_automation(connector)

    async def start(target=None, *, offer=OFFER, **request) -> httpx.Response:
        if offer is not None:
            request["offer"] = offer
        return await desk.start(target or automation, **request)

    yield SimpleNamespace(
        **{
            **vars(desk),
            "engine": engine,
            "connector": connector,
            "automation": automation,
            "start": start,
            "model": model,
            "place": place,
        }
    )
    await engine.stop()


async def _found_in_the_database(db, *texts: str) -> list[str]:  # noqa: F811
    """The tables with a row that holds one of ``texts``."""
    found = []
    async with db.acquire() as conn:
        tables = await conn.fetch(
            "SELECT quote_ident(tablename) AS name FROM pg_tables "
            "WHERE schemaname = 'public'"
        )
        assert len(tables) > 50
        for table in tables:
            rows = await conn.fetch(
                f"SELECT 1 FROM {table['name']} t, unnest($1::text[]) AS f(wanted) "
                "WHERE strpos(to_jsonb(t)::text, f.wanted) > 0 LIMIT 1",
                list(texts),
            )
            if rows:
                found.append(table["name"])
    return found


class TestStart:
    @pytest.mark.asyncio
    async def test_the_page_gets_the_engines_answer_and_the_job_its_talk(self, direct):
        before = datetime.now(timezone.utc)
        response = await direct.start(place=PLACE)
        assert response.status_code == 201, response.text
        answer = response.json()
        [provider_id] = direct.engine.sessions
        assert answer["transport"] == {
            "type": "webrtc",
            "sdp": direct.engine.answer_to(provider_id),
        }
        session = await direct.store.get(answer["session_id"])
        assert (session["origin"], session["transport"]) == ("api", "webrtc")
        assert session["provider_session_id"] == provider_id
        assert session["status"] == "active"
        assert before < session["accepted_at"] < datetime.now(timezone.utc)
        assert session["model"] == MODEL
        assert session["metadata"] == {
            "place": PLACE,
            "started_by": direct.owner,
            "voice": {"id": None, "name": "marin"},
        }
        assert str(session["job_id"]) == answer["job_id"]
        job = await direct.db.get_job(answer["job_id"])
        assert str(job["user_id"]) == direct.owner
        context = job["context"]
        context = json.loads(context) if isinstance(context, str) else context
        assert context["live_session"]["provider_session_id"] == provider_id
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert direct.gateway.creates == []

    @pytest.mark.asyncio
    async def test_the_create_locks_the_page_out_of_the_talk(self, direct):
        """Both lists, always, and nothing that carries the instructions."""
        assert (await direct.start(briefing=BRIEFING)).status_code == 201
        [create] = direct.engine.page_creates
        assert create["transport"] == {"type": "webrtc", "sdp": OFFER}
        session = create["session"]
        text = session.pop("instructions")
        [greeting] = session.pop("input")
        assert session == {
            "model": MODEL,
            "audio": {"output": {"voice": "marin"}},
            "delegation": {"type": "client"},
            "client": {
                "data_channel": {
                    "allowed_client_events": ["session.close"],
                    "allowed_server_events": [
                        {"type": "session.input_transcript.delta"},
                        {"type": "session.output_transcript.delta"},
                        {"type": "session.delegation.created"},
                        {"type": "error"},
                    ],
                }
            },
        }
        for kept_back in ("session.started", "session.closed"):
            assert kept_back not in json.dumps(create)
        # What a phone call's accept says, with the same parts in the same order.
        parts = (LIVE_VOICE_RULES, GPT_LIVE_RULES, "> Today: the pool", "## Date and")
        places = [text.index(part.strip()) for part in parts]
        assert places == sorted(places)
        assert (greeting["type"], greeting["role"]) == ("message", "developer")
        [part] = greeting["content"]
        assert part["type"] == "input_text"
        assert part["text"].startswith("Begin immediately and say exactly: ")
        assert part["text"].endswith(" Then pause and listen.")
        [handoff] = direct.pod.handoffs
        assert handoff["greeting_instruction"] == part["text"]

    @pytest.mark.asyncio
    async def test_the_pod_gets_a_talk_that_runs_already(self, direct):
        """Without instructions: a driver from before such talks needs them for a
        phone call, and refuses the handoff instead of accepting one."""
        answer = (await direct.start(briefing=BRIEFING)).json()
        [handoff] = direct.pod.handoffs
        accepted_at = datetime.fromisoformat(handoff.pop("accepted_at"))
        assert accepted_at.utcoffset() is not None
        [provider_id] = direct.engine.sessions
        assert handoff == {
            "session_id": answer["session_id"],
            "provider_session_id": provider_id,
            "job_id": answer["job_id"],
            "model": MODEL,
            "transport": "webrtc",
            "accept": {"instructions": "", "voice": None},
            "greeting_instruction": handoff["greeting_instruction"],
            "idle_instruction": say_now(GPT_LIVE_IDLE_INSTRUCTION, MODEL),
            "waiting_instruction": say_now(WAITING_INSTRUCTION, MODEL),
            "texts": handoff["texts"],
            "limits": {"max_duration_s": 900, "no_job_fallback_s": 8},
            "transfer_target": None,
        }
        assert handoff["texts"]["fallback"]
        # Another pod that takes the talk over learns the same, and the record of
        # the talk keeps what its voice was told, as for every other talk.
        [row] = await direct.store.adoptable(direct.connector, uuid4())
        kept = row["handoff"]
        assert "pool heating" in kept["accept"].pop("instructions")
        assert datetime.fromisoformat(kept["accepted_at"]) == accepted_at
        for key in ("provider_session_id", "transport"):
            assert kept[key] == handoff[key]
        assert handoff["greeting_instruction"] and kept["greeting_instruction"] == ""
        assert kept["transfer_target"] is None

    @pytest.mark.asyncio
    async def test_the_offer_is_in_no_row_and_no_log(self, direct, caplog):
        with caplog.at_level(logging.DEBUG):
            response = await direct.start(place=PLACE, briefing=BRIEFING, key="tap")
        assert response.status_code == 201
        [provider_id] = direct.engine.sessions
        secrets = (ADDRESS, "uf7Q", KEY)
        assert not [text for text in secrets if text in caplog.text + response.text]
        assert direct.engine.answer_to(provider_id)[:40] not in caplog.text
        assert "pool heating" not in caplog.text
        # The search finds what is there.
        assert "live_sessions" in await _found_in_the_database(direct.db, PLACE)
        assert await _found_in_the_database(direct.db, *secrets) == []

    @pytest.mark.asyncio
    async def test_a_gateways_line_does_not_read_an_offer(self, desk, caplog):  # noqa: F811
        with caplog.at_level(logging.DEBUG):
            response = await desk.start(offer=OFFER)
        assert response.status_code == 201, response.text
        assert response.json()["transport"]["type"] == "websocket"
        assert "offer" not in json.dumps(desk.gateway.creates)
        assert ADDRESS not in caplog.text
        assert await _found_in_the_database(desk.db, ADDRESS) == []


class TestAVoiceWithAnotherVersion:
    """The line has one version of GPT-Live and the job's voice names another."""

    async def _automation(self, direct) -> str:
        line = await direct.line(MODEL)  # one automation a line
        return await direct.new_automation(
            line,
            job_shape={
                "execution": {"connectors": {"line": {"ref": {"uid": line}}}},
                "workspace": None,
                "primary_connector": "line",
                "voice": {
                    "inline": {
                        "runtime": {
                            "adapter": "srw/v1",
                            "config": {
                                "config": {
                                    "driver": "live",
                                    "live": {"engine": {"model": OTHER}},
                                }
                            },
                        }
                    }
                },
            },
        )

    @pytest.mark.asyncio
    async def test_it_speaks_where_the_lines_model_stands(self, direct):
        await direct.model(direct.engine.api_base, OTHER, direct.place)
        response = await direct.start(await self._automation(direct))
        assert response.status_code == 201, response.text
        [create] = direct.engine.page_creates
        assert create["session"]["model"] == OTHER
        assert direct.pod.handoffs[-1]["model"] == OTHER
        session = await direct.store.get(response.json()["session_id"])
        assert (session["model"], session["handoff"]["model"]) == (OTHER, OTHER)
        # The cost row names the model that spoke.
        assert usage_event({**session, "usage_seconds": 60}, None).resource == OTHER

    @pytest.mark.asyncio
    async def test_it_is_not_mistaken_for_the_lines_own(self, direct):
        """The installation's two voices follow the same rule: the primary speaks
        in its version, and the line's version is a backup that can help."""
        await direct.model(direct.engine.api_base, OTHER, direct.place)
        direct.engine.unknown_models = {OTHER}
        await direct.db.set_default_llm_model("live_voice", OTHER)
        await direct.db.set_default_llm_model("live_voice_fallback", MODEL)
        try:
            response = await direct.start()
        finally:
            await direct.db.set_default_llm_model("live_voice", None)
            await direct.db.set_default_llm_model("live_voice_fallback", None)
        assert response.status_code == 201, response.text
        asked = [create["session"]["model"] for create in direct.engine.page_creates]
        assert asked == [OTHER, MODEL]
        session = await direct.store.get(response.json()["session_id"])
        assert session["model"] == direct.pod.handoffs[-1]["model"] == MODEL

    @pytest.mark.asyncio
    async def test_it_is_refused_where_the_lines_key_does_not_belong(self, direct):
        await direct.model(direct.engine.api_base, OTHER)
        refused = await direct.start(await self._automation(direct))
        assert (refused.status_code, _code(refused)) == (409, "voice_refused")
        text = refused.json()["detail"]["message"]
        assert repr(OTHER) in text and repr(MODEL) in text
        for model in (MODEL, OTHER):
            row = await direct.db.resolve_catalog_model(model, capability="live_voice")
            assert repr(row["endpoint_label"]) in text
        assert vars(await direct.made()) == {"jobs": 0, "sessions": 0, "fires": 0}
        assert direct.engine.page_creates == [] and direct.pod.handoffs == []


class TestRefusedBeforeAJobExists:
    async def _nothing_made(self, direct) -> None:
        assert vars(await direct.made()) == {"jobs": 0, "sessions": 0, "fires": 0}
        assert direct.engine.page_creates == [] and direct.pod.handoffs == []

    @pytest.mark.parametrize("offer", [None, "", "hello", OFFER.replace("audio", "x")])
    @pytest.mark.asyncio
    async def test_without_an_offer_that_carries_sound(self, direct, offer):
        refused = await direct.start(offer=offer)
        assert (refused.status_code, _code(refused)) == (409, "offer_required")
        await self._nothing_made(direct)

    @pytest.mark.parametrize("transports", [None, ["sip", "websocket"]])
    @pytest.mark.asyncio
    async def test_a_driver_that_cannot_take_such_a_talk(self, direct, transports):
        direct.pod.transports = transports
        refused = await direct.start()
        assert (refused.status_code, _code(refused)) == (501, "webrtc_unavailable")
        assert "driver" in refused.json()["detail"]["message"]
        await self._nothing_made(direct)

    @pytest.mark.asyncio
    async def test_a_pod_that_is_not_there(self, direct, monkeypatch):
        automation = await direct.new_automation(await direct.line(MODEL, ready=False))
        refused = await direct.start(automation)
        assert (refused.status_code, _code(refused)) == (503, "line_not_ready")

        async def away(self, connector_id):
            raise direct_talk.LivePodError("The line's connector pod did not answer")

        monkeypatch.setattr(direct_talk.LivePodClient, "transports", away)
        refused = await direct.start()
        assert (refused.status_code, _code(refused)) == (503, "line_not_ready")
        await self._nothing_made(direct)

    @pytest.mark.asyncio
    async def test_a_line_whose_model_is_gone(self, direct):
        automation = await direct.new_automation(await direct.line("gpt-live-9"))
        refused = await direct.start(automation)
        assert (refused.status_code, _code(refused)) == (409, "no_live_voice_model")
        await self._nothing_made(direct)

    @pytest.mark.asyncio
    async def test_an_engine_that_cannot_lock_the_page_out(self, direct):
        """Azure refuses ``client.data_channel``: a page there could read and
        change the instructions. The line is not offered to pages at all."""
        await direct.model("https://desk.openai.azure.com/openai/v1")
        refused = await direct.start()
        assert (refused.status_code, _code(refused)) == (501, "webrtc_unavailable")
        assert KEY not in refused.text
        shown = await direct.client.get(
            f"/api/automations/{direct.automation}",
            headers=await direct.token(direct.owner, "jobs:read"),
        )
        assert shown.json()["live_start"] == {
            "available": False,
            "offer_required": True,
        }
        await self._nothing_made(direct)

    @pytest.mark.asyncio
    async def test_the_daily_limit(self, direct):
        automation = await direct.new_automation(
            await direct.line(MODEL), max_fires_per_day=1
        )
        assert (await direct.start(automation)).status_code == 201
        refused = await direct.start(automation)
        assert (refused.status_code, _code(refused)) == (409, "fire_limit")
        made = await direct.made()
        assert (made.jobs, made.sessions) == (1, 1)
        assert len(direct.engine.page_creates) == 1

    @pytest.mark.asyncio
    async def test_a_refused_admission_asks_the_engine_for_nothing(self, direct):
        automation = await direct.new_automation(
            await direct.line(MODEL), config_override={"phases": False}
        )
        refused = await direct.start(automation)
        assert refused.status_code == 422 and "phases" in refused.text
        assert (await direct.made()).jobs == 0
        # Nothing rings anywhere, so there is nothing to turn away.
        assert direct.pod.rejects == [] and direct.engine.page_creates == []
        async with direct.db.acquire() as conn:
            assert await conn.fetchval("SELECT status FROM live_sessions") == "failed"


class TestTheTalkCouldNotStart:
    async def _failed(self, direct, refused) -> dict:
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        detail = refused.json()["detail"]
        session = await direct.store.get(detail["session_id"])
        assert session["status"] == "failed"
        assert str(session["job_id"]) == detail["job_id"]
        # The job reads this and must end as failed, not as a call nobody took.
        assert not _CALL_GONE.search(session["error"])
        return {"message": detail["message"], "error": session["error"]}

    @pytest.mark.parametrize(
        "status, code, said",
        [
            (401, "invalid_api_key", "HTTP 401 invalid_api_key"),
            (400, "unknown_parameter", "HTTP 400 unknown_parameter"),
            (404, "model_not_found", "404 model_not_found"),
            (429, "insufficient_quota", "HTTP 429 insufficient_quota"),
            (503, "a code\nof 2 lines", "HTTP 503"),
        ],
    )
    @pytest.mark.asyncio
    async def test_the_engine_refused_it(self, direct, caplog, status, code, said):
        """The reason goes to the page without the engine's own words: they may
        quote the offer or the instructions."""
        direct.engine.create_refusal = (
            status,
            code,
            f"Invalid value: '{ADDRESS}' in 'You are the front desk'",
        )
        who = await direct.token(direct.owner)
        with caplog.at_level(logging.DEBUG):
            refused = await direct.start(who=who, key="tap")
        failed = await self._failed(direct, refused)
        for text in failed.values():
            assert said in text and "2 lines" not in text
        for text in (refused.text, caplog.text, failed["error"]):
            assert ADDRESS not in text and "You are the front desk" not in text
            assert KEY not in text
        assert direct.pod.handoffs == []
        # Asked once: every create is a talk that costs. The same key says it again.
        assert (await direct.start(who=who, key="tap")).json() == refused.json()
        assert len(direct.engine.page_creates) == 1
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}

    @pytest.mark.asyncio
    async def test_the_engine_did_not_answer_in_time(self, direct, monkeypatch):
        """The talk may run there all the same; without its page the engine ends it
        by itself. It is not asked for a second one."""
        monkeypatch.setattr(direct_talk, "CREATE_TIMEOUT_SECONDS", 0.3)
        direct.engine.create_gate = asyncio.Event()
        refused = await direct.start()
        failed = await self._failed(direct, refused)
        assert "did not answer" in failed["message"]
        assert len(direct.engine.page_creates) == 1 and direct.pod.handoffs == []
        direct.engine.create_gate.set()

    @pytest.mark.asyncio
    async def test_the_engine_is_not_there(self, direct):
        await direct.engine.stop()
        failed = await self._failed(direct, await direct.start())
        assert "did not answer" in failed["message"]

    @pytest.mark.parametrize(
        "answer",
        [{}, {"session": {"id": "live_7"}}, {"transport": {"sdp": "v=0"}}, ["x"]],
    )
    @pytest.mark.asyncio
    async def test_the_engine_answers_something_else(self, direct, monkeypatch, answer):
        async def create(body):
            from aiohttp import web

            return web.json_response(answer, status=201)

        monkeypatch.setattr(direct.engine, "_create_for_a_page", create)
        failed = await self._failed(direct, await direct.start())
        assert "does not know" in failed["message"]

    @pytest.mark.asyncio
    async def test_the_driver_is_gone(self, direct):
        """The talk runs at the engine by then: it is ended there, and the page
        does not get the answer it could connect with."""
        direct.pod.fail = True
        refused = await direct.start()
        failed = await self._failed(direct, refused)
        assert "the engine said no: 7F31" in failed["message"]
        [(provider_id, talk)] = direct.engine.sessions.items()
        assert talk.status == "closed"
        assert [action for action, _ in talk.rest_calls] == ["hangup"]
        assert provider_id not in refused.text
        assert direct.gateway.sessions == {}

    @pytest.mark.asyncio
    async def test_the_talk_was_ended_while_the_engine_made_it(self, direct):
        direct.engine.create_gate = asyncio.Event()
        request = asyncio.create_task(direct.start())
        async with asyncio.timeout(20):
            while not direct.engine.sessions:
                await asyncio.sleep(0.01)
        async with direct.db.acquire() as conn:
            session_id = await conn.fetchval("SELECT id FROM live_sessions")
        await direct.store.transition(session_id, "failed", error="stopped by hand")
        direct.engine.create_gate.set()
        refused = await request
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        assert "stopped by hand" in refused.json()["detail"]["message"]
        [talk] = direct.engine.sessions.values()
        assert talk.status == "closed" and direct.pod.handoffs == []

    @pytest.mark.asyncio
    async def test_the_talk_was_deleted_while_the_engine_made_it(self, direct):
        """No row says any more how it ended. The page is not told to connect."""
        direct.engine.create_gate = asyncio.Event()
        request = asyncio.create_task(direct.start())
        async with asyncio.timeout(20):
            while not direct.engine.sessions:
                await asyncio.sleep(0.01)
        await direct.db.execute("DELETE FROM live_sessions")
        direct.engine.create_gate.set()
        refused = await request
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        [talk] = direct.engine.sessions.values()
        assert talk.status == "closed" and direct.pod.handoffs == []


class TestIdempotencyKey:
    @pytest.mark.asyncio
    async def test_the_same_request_twice_is_one_job_and_one_talk(self, direct):
        """The page lost the first answer on the way and asks again: it can still
        connect, for the engine's answer belongs to the offer it sends again."""
        who = await direct.token(direct.owner)
        first = await direct.start(who=who, key="tap", place=PLACE)
        again = await direct.start(who=who, key="tap", place=PLACE)
        assert first.status_code == again.status_code == 201, again.text
        assert again.json() == first.json()
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(direct.engine.page_creates) == len(direct.pod.handoffs) == 1

        other = await direct.start(who=who, key="tap-2")
        assert other.json()["job_id"] != first.json()["job_id"]

    @pytest.mark.asyncio
    async def test_at_the_same_moment(self, direct):
        who = await direct.token(direct.owner)
        first, again = await asyncio.gather(
            direct.start(who=who, key="tap"), direct.start(who=who, key="tap")
        )
        assert first.status_code == again.status_code == 201
        assert again.json() == first.json()
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(direct.engine.page_creates) == 1

    @pytest.mark.asyncio
    async def test_another_connection_cannot_join_the_talk(self, direct, monkeypatch):
        monkeypatch.setattr(direct_talk, "ANSWER_KEPT_SECONDS", 0.2)
        who = await direct.token(direct.owner)
        first = await direct.start(who=who, key="tap")
        reloaded = OFFER.replace("uf7Q", "another")
        again = await direct.start(who=who, key="tap", offer=reloaded)
        assert (again.status_code, _code(again)) == (409, "already_connected")
        assert first.json()["transport"]["sdp"][:40] not in again.text
        # Nor can the first one, when its time to connect is over.
        await asyncio.sleep(0.4)
        again = await direct.start(who=who, key="tap")
        assert (again.status_code, _code(again)) == (409, "already_connected")
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(direct.engine.page_creates) == 1

        await direct.store.transition(first.json()["session_id"], "ended")
        again = await direct.start(who=who, key="tap")
        assert (again.status_code, _code(again)) == (409, "live_session_over")

    @pytest.mark.asyncio
    async def test_another_persons_same_key_is_another_talk(self, direct):
        editor = await direct.person()
        await direct.db.add_project_member(direct.project, editor, "editor")
        first = await direct.start(key="1")
        other = await direct.start(who=await direct.token(editor), key="1")
        assert other.status_code == 201
        assert other.json()["job_id"] != first.json()["job_id"]

    @pytest.mark.asyncio
    async def test_another_copy_of_the_orchestrator_makes_no_second_talk(self, direct):
        """Only the row tells the second copy of the first one's talk, before and
        after the engine's id took the place of SRW's. The answer to the offer
        stays where it was given."""
        who = {**await direct.token(direct.owner), "Idempotency-Key": "tap"}
        path = f"/api/automations/{direct.automation}/live-sessions"
        direct.engine.create_gate = asyncio.Event()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=direct.orchestrator()),
            base_url="http://srw.test",
        ) as second:
            first = asyncio.create_task(
                direct.client.post(path, headers=who, json={"offer": OFFER})
            )
            async with asyncio.timeout(20):
                while not direct.engine.sessions:
                    await asyncio.sleep(0.01)
            again = asyncio.create_task(
                second.post(path, headers=who, json={"offer": OFFER})
            )
            await asyncio.sleep(0.6)
            assert not again.done()
            direct.engine.create_gate.set()
            first, again = await asyncio.gather(first, again)
            assert first.status_code == 201, first.text
            assert (again.status_code, _code(again)) == (409, "already_connected")
            again = await second.post(path, headers=who, json={"offer": OFFER})
        assert (again.status_code, _code(again)) == (409, "already_connected")
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(direct.engine.page_creates) == 1

    @pytest.mark.asyncio
    async def test_the_slower_of_two_copies_finds_the_row_under_its_new_name(
        self, direct
    ):
        """Both saw no row, and the engine has named the first one's talk before
        the second one writes."""
        row = {
            "connector_id": direct.connector,
            "provider_session_id": "live_of_srw",
            "origin": "api",
            "transport": "webrtc",
            "request_id": "live_of_srw",
        }
        async with direct.db.acquire() as conn:
            first = await direct.store.create_session(conn, **row)
            assert await direct.store.name_at_engine(first["id"], "live_theirs", {})
            assert await direct.store.create_session(conn, **row) is None
            found = await direct.store.find_request(
                conn, direct.connector, "live_of_srw"
            )
            assert found["id"] == first["id"]
            assert found["provider_session_id"] == "live_theirs"
            other = await direct.line(MODEL)
            assert await direct.store.find_request(conn, other, "live_of_srw") is None


class TestADroppedRequest:
    @pytest.mark.asyncio
    async def test_the_start_goes_on_and_the_key_finds_it(self, direct):
        who = await direct.token(direct.owner)
        direct.engine.create_gate = asyncio.Event()
        request = asyncio.create_task(direct.start(who=who, key="tap"))
        async with asyncio.timeout(20):
            while not direct.engine.sessions:
                await asyncio.sleep(0.01)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        direct.engine.create_gate.set()
        again = await direct.start(who=who, key="tap")
        assert again.status_code == 201, again.text
        [provider_id] = direct.engine.sessions
        assert again.json()["transport"]["sdp"] == direct.engine.answer_to(provider_id)
        assert vars(await direct.made()) == {"jobs": 1, "sessions": 1, "fires": 1}


class TestTheJobIsDeleted:
    @pytest.mark.asyncio
    async def test_its_talk_is_ended_at_the_engine_first(self, direct, monkeypatch):
        """By the id the engine gave it, not the one SRW began with."""
        monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.3)
        answer = (await direct.start()).json()
        [talk] = direct.engine.sessions.values()
        await retire.end_job_talks(
            answer["job_id"],
            live_composition.live_retire_dependencies(direct.app.state.resources),
        )
        assert talk.status == "closed"
        assert [action for action, _ in talk.rest_calls] == ["hangup"]
        session = await direct.store.get(answer["session_id"])
        assert (session["status"], session["close_reason"]) == ("ended", "job_deleted")

    @pytest.mark.asyncio
    async def test_a_delete_waits_for_a_talk_that_is_being_made(
        self, direct, monkeypatch
    ):
        """The engine takes its time. The delete is no error, and no talk stays."""
        monkeypatch.setattr(retire, "END_WAIT_SECONDS", 0.3)
        monkeypatch.setattr(retire, "REPORT_WAIT_SECONDS", 0.3)
        direct.engine.create_gate = asyncio.Event()
        starting = asyncio.create_task(direct.start())
        async with asyncio.timeout(20):
            while not direct.engine.page_creates:
                await asyncio.sleep(0.01)
        job = await direct.db.fetchval("SELECT job_id FROM live_sessions")
        deleting = asyncio.create_task(
            retire.end_job_talks(
                str(job),
                live_composition.live_retire_dependencies(direct.app.state.resources),
            )
        )
        await asyncio.sleep(0.8)
        assert not deleting.done()
        direct.engine.create_gate.set()
        await deleting
        await starting
        [talk] = direct.engine.sessions.values()
        assert talk.status == "closed"
        session = await direct.db.fetchrow(
            "SELECT status, close_reason FROM live_sessions"
        )
        assert tuple(session) == ("ended", "job_deleted")


class TestWhatAPageReadsBeforeItStarts:
    @pytest.mark.asyncio
    async def test_the_line_takes_pages_and_needs_an_offer(self, direct):
        """Whatever the gateway's entry says: it is not on the way."""
        reader = await direct.token(direct.owner, "jobs:read")
        for enabled in (False, True):
            settings = direct.app.state.resources.settings
            settings.live_audio_socket_enabled = enabled
            shown = await direct.client.get(
                f"/api/automations/{direct.automation}", headers=reader
            )
            assert shown.json()["live_start"] == {
                "available": True,
                "offer_required": True,
            }

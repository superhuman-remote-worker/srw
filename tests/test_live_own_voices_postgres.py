"""A voice of three own models through a whole start (browser_live_talk.md §4.11).

The orchestrator on a real store, SRW's own voice gateway with its routes, its
check of the message and its places, and one fake server for all models. Only
two things are not real: the line's pod, and the engine, which asks each model
server once, with the gateway's own request formats, instead of holding a talk
(``test_voice_gateway_pipeline.py`` holds one).
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import aiohttp
import httpx
import pytest
import pytest_asyncio
from aiohttp import web
from aiohttp.test_utils import TestServer

from orchestrator.application import live as live_composition
from orchestrator.services.live import direct
from orchestrator.services.live import gateway as gateway_client
from orchestrator.services.live.inbound import start_inbound
from orchestrator.services.manifest_execution_snapshot import (
    read_execution,
    srw_snapshot_config,
)
from shared.runtime.live.webhook import IncomingCall
from tests.test_live_direct_postgres import OFFER
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    KEY,
    VOICE,
    db,
    desk,
    pg,
)
from tests.test_live_voices_postgres import host_manifests, manifest_job
from voice_gateway import server
from voice_gateway.audio_socket import SocketSettings, SocketSource
from voice_gateway.config import Config
from voice_gateway.engines import cascade
from voice_gateway.engines.cascade.formats import (
    chat_params,
    speech_request,
    transcription_request,
)
from voice_gateway.engines.echo import EchoEngine
from voice_gateway.server import Gateway

#: Stand nowhere else. The platform's own key is ElevenLabs', whose row has none.
KEYS = {
    "stt": "stt-mark-5c1d0e7a",
    "llm": "llm-mark-91f3b26e",
    "tts": "platform-mark-0a7be44c",
}
STAGES = ("stt", "llm", "tts")
GPT = "gpt-live-1"


class Models:
    """Every model server at one address; ``seen`` is what each was asked."""

    def __init__(self) -> None:
        self.seen: list[SimpleNamespace] = []
        app = web.Application()
        app.router.add_route("*", "/{path:.*}", self._answer)
        self.server = TestServer(app)

    async def _answer(self, request: web.Request) -> web.Response:
        form = request.content_type != "application/json"
        self.seen.append(
            SimpleNamespace(
                path=request.path,
                headers=dict(request.headers),
                body=dict(await request.post()) if form else await request.json(),
            )
        )
        return web.json_response({})

    @property
    def address(self) -> str:
        return str(self.server.make_url("/")).rstrip("/")

    def asked(self, path: str) -> SimpleNamespace:
        [request] = [r for r in self.seen if r.path.startswith(path)]
        return request


class AsksOnce(EchoEngine):
    """In the cascade's place: one request per stage when the talk begins."""

    def __init__(self, settings):
        super().__init__()
        self.settings = settings

    async def start(self, session, accept_body: dict) -> None:
        voice, llm = self.settings, self.settings.llm
        name = accept_body["session"]["audio"]["output"]["voice"]
        chat = chat_params(llm, {"model": llm.model})
        chat |= chat.pop("extra_body", {})
        speech = speech_request(
            voice.tts,
            voice=voice.tts.voices.get(name, voice.tts.voice),
            language=voice.language,
            text="Good morning.",
        )
        hearing = transcription_request(voice.stt, language=voice.language)
        async with aiohttp.ClientSession() as http:
            for url, headers, body in (
                (hearing.url, hearing.headers, {"data": dict(hearing.form)}),
                (
                    f"{llm.base_url}/chat/completions",
                    {"Authorization": f"Bearer {llm.api_key}"},
                    {"json": chat},
                ),
                (speech.url, speech.headers, {"json": speech.json}),
            ):
                async with http.post(url, headers=headers, **body) as answer:
                    assert answer.status == 200
        await super().start(session, accept_body)


@pytest_asyncio.fixture
async def models(monkeypatch):
    monkeypatch.setenv("ELEVENLABS_API_KEY", KEYS["tts"])
    fake = Models()
    await fake.server.start_server()
    yield fake
    await fake.server.close()


@pytest_asyncio.fixture
async def gateway(monkeypatch):
    """Takes the fake one's place in ``desk``, test control and all, as on a
    developer's cluster."""
    monkeypatch.setattr(cascade, "available", lambda: True)
    monkeypatch.setattr(cascade, "preload", lambda: None)
    monkeypatch.setattr(
        cascade.CascadeFactory, "__call__", lambda self: AsksOnce(self.settings)
    )
    pages = SocketSource(
        SocketSettings(port=0, public_url="wss://voice.example/live-audio")
    )
    real = Gateway(
        Config(
            "127.0.0.1",
            0,
            (KEY.encode(),),
            "http://srw.test",
            {},
            {VOICE: {"engine": "echo"}},
            test_control=True,
        ),
        sources=[pages],
    )
    asked: list[SimpleNamespace] = []

    @web.middleware
    async def notes(request, handler):
        request["note"] = SimpleNamespace(
            method=request.method, path=request.path, body=None
        )
        asked.append(request["note"])
        return await handler(request)

    def noted(read):
        """Only the gateway itself can read a body, and only once."""

        async def body(request):
            request["note"].body = await read(request)
            return request["note"].body

        return body

    for reader in ("object_body", "pushed_body"):
        monkeypatch.setattr(server, reader, noted(getattr(server, reader)))

    real.app.middlewares.append(notes)
    async with TestServer(real.app) as running:
        yield SimpleNamespace(
            api_base=str(running.make_url("/v1")).rstrip("/"),
            base=str(running.make_url("/")).rstrip("/"),
            real=real,
            asked=asked,
        )


def engine(prefix: str = "", **stages) -> dict:
    """A voice of three own models, each with a setting of its own."""
    voice = {
        "language": "en",
        "stt": {"model": f"{prefix}hears", "settings": {"prompt": "Workshop words."}},
        "llm": {"model": f"{prefix}gemma-4-12b-it", "top_p": 0.83},
        "tts": {
            "model": f"{prefix}eleven_v4_turbo",
            "voice": "alma-7",
            "voice_label": "Alma",
            "settings": {"stability": 0.41, "speed": 1.1},
        },
    }
    return {**voice, **{k: {**voice[k], **v} for k, v in stages.items()}}


@pytest_asyncio.fixture
async def house(desk, models, monkeypatch):  # noqa: F811
    """The desk with the catalog rows of three own models, and the ways in."""
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
    store = desk.db

    async def row(stage: str, model: str, key: str | None, **over) -> None:
        previous = await store.find_model_by_model_id(model)
        if previous is not None:
            await store.delete_model(str(previous["id"]))
        eleven = stage == "tts"
        endpoint = await store.create_system_llm_endpoint(
            f"{stage}-{uuid4().hex[:8]}",
            models.address + ("" if eleven else f"/{model}/v1"),
            key,
            None,
        )
        await store.create_model(
            **{
                "provider_kind": "endpoint",
                "provider_ref": str(endpoint["id"]),
                "model_id": model,
                "display_label": model,
                "capabilities": [{"stt": "whisper", "llm": "chat"}.get(stage, "tts")],
                "family": "default",
                "params_json": {"provider": "elevenlabs"} if eleven else None,
                "enabled": True,
                **over,
            }
        )

    async def rows(prefix: str = "", keys=KEYS, **over) -> None:
        await row("stt", f"{prefix}hears", keys["stt"])
        await row("llm", f"{prefix}gemma-4-12b-it", keys["llm"], **over.get("llm", {}))
        await row(
            "tts",
            f"{prefix}eleven_v4_turbo",
            None if keys is KEYS else keys["tts"],
            **over.get("tts", {}),
        )

    await rows()
    owner = await desk.token(desk.owner, "admin")

    async def stored(live_engine: dict | None = None, **over) -> dict:
        return await store.create_expert(
            **{
                "name": f"front-desk-{uuid4().hex}",
                "display_name": "Front desk",
                "expert_type": "worker",
                "owner_id": desk.owner,
                "config": {
                    "driver": "live",
                    "live": {"engine": live_engine or engine(), "prompt": "Slowly."},
                },
                **over,
            }
        )

    async def ask(*, session: str | None = None, line=None, **body) -> httpx.Response:
        """A live job on a session that rings at the gateway."""
        if session is None:
            session = desk.gateway.real.incoming_call(None, []).id
        return await desk.client.post(
            "/api/jobs",
            json={
                "description": "Answer at the desk",
                "project_id": desk.project,
                "config_name": "receptionist",
                "live_session": True,
                "execution": {
                    "connectors": {"line": {"ref": {"uid": line or desk.connector}}},
                    "session": {"connector": "line", "id": session},
                },
                **body,
            },
            headers=owner,
        )

    async def frozen(job_id: str) -> dict:
        async with store.acquire() as conn:
            execution = await read_execution(conn, "Job", job_id)
        blob, _policy = srw_snapshot_config(execution)
        return blob["agent"]["subagents"]["roster"]["voice"]["live"]

    async def session_of(job_id: str) -> dict:
        row = await store.fetchrow(
            "SELECT id FROM live_sessions WHERE job_id = $1::uuid", str(job_id)
        )
        return await desk.store.get(str(row["id"]))

    async def ring(automation_id: str) -> str:
        """The phone rings on the automation's line; its job."""
        inbound = live_composition.live_inbound_dependencies(desk.app.state.resources)
        automation = await store.get_automation(automation_id)
        connector = str(automation["trigger_connector_id"])
        call = desk.gateway.real.incoming_call(None, [])
        session = await inbound.sessions.insert_incoming(
            connector,
            IncomingCall(
                webhook_id=f"wh_{uuid4().hex}",
                event_id=None,
                event_type="live.session.incoming",
                session_id=call.id,
                sip_headers=(),
            ),
        )
        await start_inbound(session, await store.get_datasource(connector), inbound)
        return str((await desk.store.get(str(session["id"])))["job_id"])

    async def automation(voice, connector=None) -> str:
        connector = connector or await desk.line()
        return await desk.new_automation(
            connector,
            job_shape={
                "execution": {"connectors": {"line": {"ref": {"uid": connector}}}},
                "workspace": None,
                "primary_connector": "line",
                "voice": voice,
            },
        )

    return SimpleNamespace(
        desk=desk,
        db=store,
        gateway=desk.gateway,
        models=models,
        owner=owner,
        row=row,
        rows=rows,
        stored=stored,
        ask=ask,
        ring=ring,
        automation=automation,
        frozen=frozen,
        session_of=session_of,
        pushes=lambda: [
            r.body for r in desk.gateway.asked if r.path.endswith("/pipeline")
        ],
    )


def _inline(live_engine: dict) -> dict:
    config = {"driver": "live", "live": {"engine": live_engine}}
    return {"inline": {"runtime": {"adapter": "srw/v1", "config": {"config": config}}}}


class TestATalkWithItsOwnModels:
    @pytest.mark.asyncio
    async def test_every_setting_reaches_the_model_it_is_for(self, house):
        voice = await house.stored()
        response = await house.ask(voice=str(voice["id"]))
        assert response.status_code == 200, response.text
        assert response.json()["live_session"]["status"] == "active"
        # The key arrived where that provider reads it.
        heard = house.models.asked("/hears/v1/audio/transcriptions")
        assert heard.headers["Authorization"] == f"Bearer {KEYS['stt']}"
        assert heard.body["prompt"] == "Workshop words."
        talked = house.models.asked("/gemma-4-12b-it/v1/chat/completions")
        assert talked.headers["Authorization"] == f"Bearer {KEYS['llm']}"
        assert talked.body == {
            "model": "gemma-4-12b-it",
            "temperature": 0.3,
            "top_p": 0.83,
            "top_k": 64,
            "max_completion_tokens": 300,
            "chat_template_kwargs": {"enable_thinking": False},
        }
        said = house.models.asked("/v1/text-to-speech/alma-7/stream")
        assert said.headers["xi-api-key"] == KEYS["tts"]
        assert said.body["voice_settings"] == {"stability": 0.41}

    @pytest.mark.asyncio
    async def test_the_job_says_what_its_talk_ran_with(self, house):
        voice = await house.stored()
        job_id = (await house.ask(voice=str(voice["id"]))).json()["id"]
        live = await house.frozen(job_id)
        assert live["engine"]["llm"] == {
            "model": "gemma-4-12b-it",
            "thinking": "off",
            "temperature": 0.3,
            "top_p": 0.83,
            "top_k": 64,
            "max_output_tokens": 300,
        }
        assert live["engine"]["turn"]["smart_turn_stop_secs"] == 2.0
        assert live["engine"]["filler"] == "One moment."
        assert live["engine_not_sent"] == ["tts.settings.speed"]
        assert live["prompt"] == "Slowly."
        session = await house.session_of(job_id)
        assert session["model"] == "own:Front desk"
        assert session["metadata"]["voice"] == {
            "id": str(voice["id"]),
            "name": "Front desk",
            "models": ["hears", "gemma-4-12b-it", "eleven_v4_turbo"],
        }
        [handoff] = house.desk.pod.handoffs
        assert (handoff["model"], handoff["accept"]["voice"]) == (
            "own:Front desk",
            "alma-7",
        )
        # The person who reads the job sees the same.
        shown = await house.desk.client.get(
            f"/api/jobs/{job_id}?include=resolved_config", headers=house.owner
        )
        config = json.loads(shown.json()["resolved_config"])["agent"]
        assert config["subagents"]["roster"]["voice"]["live"] == live

    @pytest.mark.asyncio
    async def test_a_frozen_voice_can_be_the_voice_of_another_job(self, house):
        first = (await house.ask(voice=_inline(engine()))).json()["id"]
        live = await house.frozen(first)
        second = await house.ask(voice=_inline(live["engine"]))
        assert second.status_code == 200, second.text
        assert (await house.frozen(second.json()["id"]))["engine"] == live["engine"]
        first_push, second_push = house.pushes()
        assert first_push == second_push

    @pytest.mark.asyncio
    async def test_an_experts_own_voice_of_three_models(self, house):
        own = {"subagents": {"roster": {"voice": {"live": {"engine": engine()}}}}}
        response = await house.ask(config_override=own)
        assert response.json()["live_session"]["status"] == "active", response.text
        [push] = house.pushes()
        assert push["model"] == "own:Alma" == house.desk.pod.handoffs[0]["model"]

    @pytest.mark.asyncio
    async def test_a_manifests_job_speaks_with_it_too(self, house, monkeypatch):
        host_manifests(house.desk, monkeypatch)
        session = house.gateway.real.incoming_call(None, []).id
        job = manifest_job(house.desk, _inline(engine()), session)
        made = await house.desk.client.post(
            "/api/manifests/apply",
            json={"source": json.dumps(job), "format": "json"},
            headers=house.owner,
        )
        assert made.status_code == 200, made.text
        [push] = house.pushes()
        assert push["tts"]["voice"] == "alma-7"
        assert push["llm"]["api_key"] == KEYS["llm"]
        assert house.desk.pod.handoffs[-1]["model"] == push["model"]
        # The manifest's own answer and its stored form have no key in them.
        stored = await house.db.fetch("SELECT to_jsonb(j)::text AS row FROM jobs j")
        for key in KEYS.values():
            assert key not in made.text
            assert not any(key in row["row"] for row in stored)

    @pytest.mark.asyncio
    async def test_the_entrys_other_model_is_no_part_of_it(self, house):
        """A voice speaks with its engine. The model every roster entry has
        would only tell the reader of the job something untrue."""
        roster = {"voice": {"driver": "live", "llm": {"model": "other-7"}}}
        for live, voice in (
            ({"engine": engine(), "facts": "Pool: 9"}, {}),
            ({"facts": "Pool: 9"}, {"voice": _inline(engine())}),
        ):
            roster["voice"]["live"] = live
            config = {"subagents": {"roster": roster}}
            if voice:
                config |= {
                    "delegation": {"enabled": True},
                    "tools": {"delegation": ["delegate_agent"]},
                }
            expert = await house.stored(config=config)
            response = await house.ask(
                config_name="worker_base", expert_id=str(expert["id"]), **voice
            )
            assert response.status_code == 200, response.text
            async with house.db.acquire() as conn:
                execution = await read_execution(conn, "Job", response.json()["id"])
            blob, _policy = srw_snapshot_config(execution)
            entry = blob["agent"]["subagents"]["roster"]["voice"]
            assert entry["live"]["engine"]["llm"]["model"] == "gemma-4-12b-it"
            assert "llm" not in entry

    @pytest.mark.asyncio
    async def test_a_page_rings_for_it_without_an_installed_voice(self, house):
        voice = await house.stored()
        page = await house.automation(str(voice["id"]))
        started = await house.desk.start(page)
        assert started.status_code == 201, started.text
        [create] = [r for r in house.gateway.asked if r.path == "/v1/live/sessions"]
        assert create.body == {
            "transport": {"type": "websocket"},
            "pipeline": True,
        }
        order = [r.path.rpartition("/")[2] for r in house.gateway.asked]
        assert order[-3:] == ["models", "pipeline", "accept"]
        assert house.models.asked("/v1/text-to-speech/alma-7/stream")

    @pytest.mark.asyncio
    async def test_a_pages_offer_takes_it_past_no_gateway(self, house, monkeypatch):
        """A page may send its WebRTC offer with every start. Three own models
        speak in the gateway: never by the way to the engine itself, and not at
        all on a line at OpenAI."""
        away = AsyncMock(side_effect=AssertionError("a talk at the engine"))
        monkeypatch.setattr(direct.DirectTalk, "create", away)
        page = await house.automation(_inline(engine()))
        started = await house.desk.start(page, offer=OFFER)
        assert started.status_code == 201, started.text
        assert started.json()["transport"]["type"] == "websocket"
        assert len(house.pushes()) == 1
        await house.db.create_model(
            provider_kind="system",
            provider_ref="openai",
            model_id=GPT,
            display_label=GPT,
            capabilities=["live_voice"],
            family="default",
            params_json=None,
            enabled=True,
        )
        try:
            line = await house.desk.line(GPT)
            page = await house.automation(_inline(engine()), line)
            refused = await house.desk.start(page, offer=OFFER)
        finally:
            row = await house.db.find_model_by_model_id(GPT)
            await house.db.delete_model(str(row["id"]))
        assert refused.status_code == 409, refused.text
        assert "This line runs at OpenAI" in refused.json()["detail"]["message"]
        assert len(house.pushes()) == 1 and away.await_count == 0

    @pytest.mark.asyncio
    async def test_two_copies_of_the_orchestrator_start_one_talk(self, house):
        voice = await house.stored()
        page = await house.automation(str(voice["id"]))
        who = await house.desk.token(house.desk.owner)
        second = house.desk.orchestrator()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=second), base_url="http://srw.test"
        ) as other:
            answers = await asyncio.gather(
                house.desk.start(page, who=who, key="tap"),
                other.post(
                    f"/api/automations/{page}/live-sessions",
                    json={},
                    headers={**who, "Idempotency-Key": "tap"},
                ),
            )
        assert [a.status_code for a in answers] == [201, 201], answers[1].text
        assert answers[0].json() == answers[1].json()
        assert len(house.pushes()) == 1
        await second.state.resources.live_tasks.drain()

    @pytest.mark.asyncio
    async def test_two_talks_at_once_keep_their_models_keys_and_settings(self, house):
        other_keys = {stage: f"other-{stage}-77aa" for stage in STAGES}
        await house.rows("z", other_keys)
        first = engine()
        second = engine("z", llm={"top_p": 0.31}, tts={"voice": "berta-2"})
        answers = await asyncio.gather(
            house.ask(voice=_inline(first)), house.ask(voice=_inline(second))
        )
        assert [a.status_code for a in answers] == [200, 200]
        for prefix, keys, top_p, voice in (
            ("", KEYS, 0.83, "alma-7"),
            ("z", other_keys, 0.31, "berta-2"),
        ):
            heard = house.models.asked(f"/{prefix}hears/")
            assert heard.headers["Authorization"] == f"Bearer {keys['stt']}"
            talked = house.models.asked(f"/{prefix}gemma-4-12b-it/")
            assert talked.headers["Authorization"] == f"Bearer {keys['llm']}"
            assert talked.body["top_p"] == top_p
            said = house.models.asked(f"/v1/text-to-speech/{voice}/")
            assert said.headers["xi-api-key"] == keys["tts"]

    @pytest.mark.asyncio
    async def test_a_changed_key_counts_from_the_next_talk(self, house):
        await house.ask(voice=_inline(engine()))
        await house.rows(keys={**KEYS, "llm": "llm-new-4411", "tts": KEYS["tts"]})
        await house.ask(voice=_inline(engine()))
        assert [push["llm"]["api_key"] for push in house.pushes()] == [
            KEYS["llm"],
            "llm-new-4411",
        ]


async def _whole_database(db) -> str:  # noqa: F811
    """Every row of every table as text, but the one that keeps the keys."""
    tables = await db.fetch(
        "SELECT format('%I.%I', schemaname, tablename) AS name FROM pg_tables "
        "WHERE schemaname NOT IN ('pg_catalog', 'information_schema') "
        "AND tablename <> 'llm_endpoints'"
    )
    parts = []
    for table in tables:
        rows = await db.fetch(f"SELECT t::text AS line FROM {table['name']} t")
        parts += [f"{table['name']}: {row['line']}" for row in rows]
    return "\n".join(parts)


class TestTheKeys:
    @pytest.mark.asyncio
    async def test_they_stand_nowhere_but_in_the_message(self, house, caplog):
        caplog.set_level(logging.DEBUG)
        voice = await house.stored()
        page = await house.automation(str(voice["id"]))
        started = (await house.desk.start(page)).json()
        # First: every key arrived at its model, in its header.
        for path, header, stage in (
            ("/hears/", "Authorization", "stt"),
            ("/gemma-4-12b-it/", "Authorization", "llm"),
            ("/v1/text-to-speech/", "xi-api-key", "tts"),
        ):
            assert KEYS[stage] in house.models.asked(path).headers[header]
        # And one talk whose voice the gateway refuses.
        await house.row("llm", "gemma-4-12b-it", KEYS["llm"], context_window=2000)
        await house.ask(voice=_inline(engine()))

        job, client = started["job_id"], house.desk.client
        [session] = [
            s for s in house.gateway.real.sessions.values() if s.state == "active"
        ]
        control = {"Authorization": f"Bearer {KEY}"}
        places = {
            "the start's answer": json.dumps(started),
            "the pod": json.dumps(
                [house.desk.pod.handoffs, house.desk.pod.rejects], default=str
            ),
            "the log": caplog.text,
            "the database": await _whole_database(house.db),
        }
        for path in (
            f"/api/jobs/{job}?include=resolved_config",
            f"/api/jobs/{job}/live-sessions",
            f"/api/jobs/{job}/run-record",
            f"/api/jobs/{job}/config",
            f"/api/experts/{voice['id']}",
            f"/api/experts/{voice['id']}/export",
            f"/api/automations/{page}",
        ):
            answer = await client.get(path, headers=house.owner)
            assert answer.status_code != 500, path
            places[path] = answer.text
        async with httpx.AsyncClient(base_url=house.gateway.base) as gate:
            for path in ("/v1/models", f"/test/calls/{session.id}"):
                answer = await gate.get(path, headers=control)
                assert answer.status_code == 200, path
                places[f"gateway {path}"] = answer.text
        for name, text in places.items():
            assert text, name
            assert not [key for key in KEYS.values() if key in text], name
        # The search finds one that is there.
        await house.db.execute(
            "UPDATE jobs SET context = context || $2::jsonb WHERE id = $1::uuid",
            job,
            json.dumps({"planted": KEYS["llm"]}),
        )
        assert KEYS["llm"] in await _whole_database(house.db)

    @pytest.mark.asyncio
    async def test_they_go_to_no_other_server(self, house, monkeypatch):
        """Another company's endpoint, or a gateway from before: it is asked what
        it can do, and gets nothing more."""
        real = house.gateway.real
        real.own_voices = False
        refused = await house.ask(voice=_inline(engine()))
        assert refused.status_code == 422
        message = refused.json()["detail"]["message"]
        assert "cannot take one. Update the gateway" in message
        real.own_voices = True
        monkeypatch.setattr(gateway_client, "OWNER", "another-house")
        assert (await house.ask(voice=_inline(engine()))).status_code == 422
        assert {r.method for r in house.gateway.asked} == {"GET"}
        assert house.pushes() == [] and (await house.desk.made()).jobs == 0


class TestWhenItCannotSpeak:
    async def _told(self, house, automation: str) -> str:
        job = await house.db.get_job(await house.ring(automation))
        if job["status"] == "failed":
            return job["error_message"]
        session = await house.session_of(job["id"])
        assert session["status"] == "failed"
        return session["error"]

    @pytest.mark.asyncio
    async def test_a_line_at_openai_takes_none(self, house):
        await house.db.create_model(
            provider_kind="system",
            provider_ref="openai",
            model_id=GPT,
            display_label=GPT,
            capabilities=["live_voice"],
            family="default",
            params_json=None,
            enabled=True,
        )
        try:
            line = await house.desk.line(GPT)
            refused = await house.ask(voice=_inline(engine()), line=line)
        finally:
            row = await house.db.find_model_by_model_id(GPT)
            await house.db.delete_model(str(row["id"]))
        assert refused.status_code == 422
        assert refused.json()["detail"]["message"].startswith(
            "This line runs at OpenAI. The voice of this job is made of three models"
        )
        assert house.gateway.asked == []

    @pytest.mark.asyncio
    async def test_a_gateway_from_before_fails_the_call_and_refuses_the_page(
        self, house
    ):
        voice = await house.stored()
        automation = await house.automation(str(voice["id"]))
        house.gateway.real.own_voices = False
        assert "cannot take one" in await self._told(house, automation)
        [reject] = house.desk.pod.rejects
        assert reject["status_code"] == 480
        before = (await house.desk.made()).jobs
        page = await house.desk.start(automation)
        assert page.status_code == 409, page.text
        assert "cannot take one" in page.json()["detail"]["message"]
        assert (await house.desk.made()).jobs == before

    @pytest.mark.asyncio
    async def test_an_experts_own_voice_is_asked_for_too(self, house):
        """Before anything is made, as for a voice the automation names."""
        connector = await house.desk.line()
        own = {"subagents": {"roster": {"voice": {"live": {"engine": engine()}}}}}
        automation = await house.desk.new_automation(connector, config_override=own)
        house.gateway.real.own_voices = False
        page = await house.desk.start(automation)
        assert page.status_code == 409, page.text
        assert "The voice of this job's expert" in page.json()["detail"]["message"]
        assert (await house.desk.made()).jobs == 0

    @pytest.mark.asyncio
    async def test_a_gateway_that_is_away_is_503_for_a_page(self, house, monkeypatch):
        automation = await house.automation(_inline(engine()))
        endpoint = (await house.db.find_model_by_model_id(VOICE))["provider_ref"]
        await house.db.execute(
            "UPDATE llm_endpoints SET base_url = 'http://127.0.0.1:9/v1' "
            "WHERE id = $1::uuid",
            str(endpoint),
        )
        page = await house.desk.start(automation)
        assert page.status_code == 503
        assert "did not answer" in page.json()["detail"]["message"]

    @pytest.mark.asyncio
    async def test_a_full_model_server_is_an_ordinary_busy_line(self, house):
        full = {"live_voice": {"max_talks": 1}}
        await house.rows(llm={"params_json": full})
        automation = await house.automation(_inline(engine()))
        assert (await house.desk.start(automation)).status_code == 201
        page = await house.desk.start(automation)
        assert (page.status_code, page.json()["detail"]["code"]) == (409, "busy")
        told = await self._told(house, automation)
        assert "every line of it is taken" in told and told.endswith("HTTP 409 busy")

    @pytest.mark.asyncio
    async def test_a_talk_that_was_answered_or_ended_meanwhile(self, house):
        real = house.gateway.real
        call = real.incoming_call(None, [])
        body = {
            "session": {
                "type": "live",
                "model": VOICE,
                "delegation": {"type": "client"},
            }
        }
        await call.control("accept", body)
        response = await house.ask(session=call.id, voice=_inline(engine()))
        job = await house.session_of(response.json()["id"])
        assert job["status"] == "failed"
        assert "before it got its voice" in job["error"]

    @pytest.mark.asyncio
    async def test_a_caller_who_hung_up_is_no_broken_voice(self, house):
        response = await house.ask(
            session=f"live_{uuid4().hex}", voice=_inline(engine())
        )
        assert response.status_code == 200
        # The accept answers as for every other voice.
        assert len(house.desk.pod.handoffs) == 1

    @pytest.mark.asyncio
    async def test_the_message_is_sent_once_more_and_not_again(
        self, house, monkeypatch
    ):
        fails, read = [2], server.pushed_body

        async def flaky(request):
            body = await read(request)
            if fails[0]:
                fails[0] -= 1
                raise web.HTTPBadGateway
            return body

        monkeypatch.setattr(server, "pushed_body", flaky)
        response = await house.ask(voice=_inline(engine()))
        session = await house.session_of(response.json()["id"])
        assert session["status"] == "failed" and len(house.pushes()) == 2
        fails[0] = 1
        response = await house.ask(voice=_inline(engine()))
        assert (await house.session_of(response.json()["id"]))["status"] == "active"
        assert len(house.pushes()) == 4

    @pytest.mark.asyncio
    async def test_texts_without_room_in_the_window_are_named(self, house):
        await house.rows(llm={"context_window": 2000})
        automation = await house.automation(_inline(engine()))
        told = await self._told(house, automation)
        assert "leave no room for a talk" in told and "2000 tokens" in told
        assert house.pushes() == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("stages", "at", "why"),
        [
            ({"tts": {"settings": {"speed": 9}}}, "tts.settings.speed", "must be a"),
            ({"tts": {"settings": {"sped": 1}}}, "tts.settings.sped", "is not a field"),
            ({"tts": {"voice": None}}, "tts.voice", "name its voice"),
            ({"stt": {"model": "nobody-7"}}, "stt.model", "'nobody-7' does not exist"),
            ({"llm": {"model": "hears"}}, "llm.model", "'hears' is no talking model"),
            ({"llm": {"top_p": 7}}, "llm.top_p", "must be a number from 0.01 to 1"),
        ],
    )
    async def test_a_refused_save_starts_with_the_field(self, house, stages, at, why):
        voice = engine(**stages)
        if voice["tts"]["voice"] is None:
            del voice["tts"]["voice"]
        live = {"engine": voice}
        roster = {"roster": {"desk": {"driver": "live", "live": live}}}
        for config, path in (
            ({"driver": "live", "live": live}, "live"),
            ({"subagents": roster}, "subagents.roster.desk.live"),
        ):
            document = {
                "apiVersion": "srw/v1alpha1",
                "kind": "Expert",
                "metadata": {"name": "desk"},
                "spec": {
                    "runtime": {"adapter": "srw/v1", "config": {"config": config}}
                },
            }
            for route, body in (
                (
                    "/api/experts",
                    {
                        "name": f"desk-{uuid4().hex}",
                        "display_name": "Desk",
                        "expert_type": "worker",
                        "config": config,
                    },
                ),
                ("/api/manifests/apply", {"source": json.dumps(document)}),
            ):
                refused = await house.desk.client.post(
                    route, json=body, headers=house.owner
                )
                assert refused.status_code == 422, refused.text
                detail = refused.json()["detail"]
                told = detail if isinstance(detail, str) else detail["message"]
                assert told.startswith(f"{path}.engine.{at}: {why}"), told

    @pytest.mark.asyncio
    async def test_a_save_warns_of_texts_without_room(self, house):
        """The talking model reads 3,000 tokens; what is saved is kept."""
        await house.rows(llm={"context_window": 3000})
        client, long = house.desk.client, "Speak slowly. " * 500

        async def expert(prompt, method="POST", path="", **config) -> dict:
            config = config or {
                "driver": "live",
                "live": {"engine": engine(), "prompt": prompt},
            }
            answer = await client.request(
                method,
                f"/api/experts{path}",
                json={
                    "name": f"desk-{uuid4().hex}",
                    "display_name": "Front desk",
                    "expert_type": "worker",
                    "config": config,
                },
                headers=house.owner,
            )
            assert answer.status_code == 200, answer.text
            return answer.json()

        async def read(path) -> dict:
            answer = await client.get(path, headers=house.owner)
            assert answer.status_code == 200, answer.text
            return answer.json()

        saved = await expert(long)
        at = f"/api/experts/{saved['id']}"
        for answer in (saved, await read(at)):
            [warning] = answer["voice_warnings"]
            assert warning.startswith("The texts for the voice 'Front desk' leave no")
            assert "3000 tokens" in warning
        for answer in (
            await expert("Slowly.", "PUT", f"/{saved['id']}"),
            await read(at),
        ):
            assert "voice_warnings" not in answer
        entry = {"driver": "live", "live": {"engine": engine(), "facts": long}}
        clerk = await expert("", subagents={"roster": {"voice": entry}})
        assert "of 'Front desk' (subagents.roster.voice)" in clerk["voice_warnings"][0]

        # The automation's jobs add their own texts, and only those are too long.
        connector = await house.desk.line()
        body = {
            "name": "Desk",
            "prompt": "Answer",
            "trigger_type": "live",
            "primary_connector": "line",
            "project_id": house.desk.project,
            "expert": "receptionist",
            "job_shape": {
                "execution": {"connectors": {"line": {"ref": {"uid": connector}}}},
                "voice": saved["id"],
                "voice_prompt": long,
            },
        }
        made = await client.post("/api/automations", json=body, headers=house.owner)
        assert made.status_code == 201, made.text
        at = f"/api/automations/{made.json()['id']}"
        for answer in (made.json(), await read(at)):
            [warning] = answer["voice_warnings"]
            assert "'Front desk' leave no room for a talk" in warning
        await house.rows(llm={"context_window": 12288})
        assert "voice_warnings" not in await read(at)

    @pytest.mark.asyncio
    async def test_an_unexpected_failure_says_no_more_than_its_kind(
        self, house, monkeypatch, caplog
    ):
        async def broken(self, engine, session_id, push):
            raise RuntimeError(f"cannot send {push}")

        monkeypatch.setattr(gateway_client.VoiceGatewayClient, "give_voice", broken)
        response = await house.ask(voice=_inline(engine()))
        session = await house.session_of(response.json()["id"])
        assert session["error"].endswith("cannot speak: RuntimeError")
        assert KEYS["llm"] not in caplog.text

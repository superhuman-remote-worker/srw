"""A page starts a live talk (browser_live_talk.md §4.1, §4.8), on a real store.

The whole application answers: routes, tokens, the automation's rights, the job's
admission and its binding, on a migrated PostgreSQL. Only the two servers outside
SRW are fakes: the voice gateway (``tests/_fake_audio_gateway.py``) and the
connector's pod, which accepts the session at that gateway as the real one does.
A line whose voice is GPT-Live has no gateway: ``test_live_direct_postgres``.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from dataclasses import replace
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio

from orchestrator.application import DeploymentSettings, create_app
from orchestrator.application import access as access_composition
from orchestrator.application import live as live_composition
from orchestrator.services import connector_service_images
from orchestrator.services.connector_service_images import ServiceImageSettings
from orchestrator.services.container_provisioner import container_provisioner
from orchestrator.services.live.instructions import (
    LIVE_VOICE_RULES,
    MAX_BRIEFING_CHARS,
    MAX_INSTRUCTION_CHARS,
)
from orchestrator.services.live.pods import LivePodClient
from orchestrator.services.live.store import LiveSessionStore
from tests._fake_audio_gateway import SOCKET_URL, FakeAudioGateway
from tests.test_live_sessions_postgres import (  # noqa: F401 (fixtures)
    _identity,
    _project,
    _user,
    db,
    pg,
)

VOICE = "front-desk-voice"
KEY = "sk-gateway-key"
#: Stand nowhere else: a test that finds them has found what the page sent.
PLACE = "Lobby display 7Q"
BRIEFING = "Today: the pool heating is repaired at 16:47.\nBreakfast ends at 10:23."


class _Pod:
    """The connector's pod: accepts or rejects the session at the gateway."""

    def __init__(self, gateway: FakeAudioGateway):
        self.gateway = gateway
        self.handoffs: list[dict] = []
        self.rejects: list[dict] = []
        self.fail = False
        #: The engine refuses the accept: every place at the voice is taken.
        self.busy = False
        #: What the engine refuses an accept with, by its voice: status, code.
        self.refusals: dict[str, tuple[int, str]] = {}
        #: Runs before the pod answers a refusal: its own report of it.
        self.report = None
        #: Holds a handoff until it is set.
        self.gate: asyncio.Event | None = None
        #: What the driver says it can carry; ``None``: one from before it said so.
        self.transports: list[str] | None = ["sip", "websocket", "webrtc"]

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        if request.url.path == "/readyz":
            ways = {} if self.transports is None else {"transports": self.transports}
            return httpx.Response(200, json={"ok": True, **ways})
        body = json.loads(request.content)
        if request.url.path.endswith("/reject"):
            self.rejects.append(body)
            refused = await self._decide(
                body["provider_session_id"],
                "reject",
                {"status_code": body["status_code"]},
            )
            return refused or httpx.Response(200, json={"ok": True})
        self.handoffs.append(body)
        if self.gate is not None:
            await self.gate.wait()
        if self.busy:
            if self.report is not None:
                await self.report(body["session_id"])
            # drivers/gpt-live-sip: enginePost's fixed text, status and code.
            error = {"status": 409, "code": "busy", "message": "engine request refused"}
            return httpx.Response(502, json={"error": error})
        if self.fail:
            return httpx.Response(
                502, json={"error": {"message": "the engine said no: 7F31"}}
            )
        if body.get("transport") == "webrtc":
            # A talk that runs already: the driver joins it and decides nothing.
            return httpx.Response(200, json={"status": "active"})
        refused = await self._accept(body["provider_session_id"], body)
        if refused is None:
            return httpx.Response(200, json={"status": "active"})
        if "backup" not in body:
            return refused
        # The driver accepts once more, and says why the first does not speak.
        second = await self._accept(body["provider_session_id"], body["backup"])
        error = refused.json()["error"]
        if second is None:
            return httpx.Response(200, json={"status": "active", "backup": error})
        error["backup"] = second.json()["error"]
        return httpx.Response(502, json={"error": error})

    async def _accept(self, session_id: str, voice: dict) -> httpx.Response | None:
        name = voice["accept"]["voice"]
        if (refusal := self.refusals.get(name)) is not None:
            status, code = refusal
            error = {
                "status": status,
                "code": code,
                "message": "engine request refused",
            }
            return httpx.Response(502, json={"error": error})
        return await self._decide(
            session_id,
            "accept",
            {
                # What the driver sends (drivers/gpt-live-sip/driver.go, accept).
                "session": {
                    "type": "live",
                    "model": voice["model"],
                    "instructions": voice["accept"]["instructions"],
                    "audio": {"output": {"voice": name}},
                    "delegation": {"type": "client"},
                }
            },
        )

    async def _decide(
        self, session_id: str, action: str, body: dict
    ) -> httpx.Response | None:
        async with httpx.AsyncClient() as client:
            response = await client.post(
                f"{self.gateway.api_base}/live/sessions/{session_id}/{action}",
                json=body,
                headers={"Authorization": f"Bearer {KEY}"},
            )
        if response.status_code == 200:
            return None
        # drivers/gpt-live-sip: enginePost keeps the status and the code.
        error = {
            "status": response.status_code,
            "code": response.json()["error"]["code"],
            "message": "engine request refused",
        }
        return httpx.Response(502, json={"error": error})


@pytest_asyncio.fixture
async def gateway():
    fake = await FakeAudioGateway(api_key=KEY).start()
    yield fake
    await fake.stop()


@pytest_asyncio.fixture
async def desk(db, gateway, monkeypatch):  # noqa: F811
    """A live automation on a gateway's line in the owner's project, and the
    application in front of it."""
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    monkeypatch.delenv("DEV_MODE", raising=False)
    pod = _Pod(gateway)
    monkeypatch.setattr(
        live_composition,
        "LivePodClient",
        lambda store: LivePodClient(store, transport=httpx.MockTransport(pod)),
    )
    # The application is built here, not started, and its start connects this. As
    # on an installation without Kubernetes.
    monkeypatch.setattr(container_provisioner, "_db", db)
    monkeypatch.setattr(container_provisioner, "_k8s_available", False)

    def orchestrator():
        """One copy of the orchestrator; every copy has its own tasks."""
        app = create_app(
            settings=replace(
                DeploymentSettings.from_environment(), live_audio_socket_enabled=True
            )
        )
        app.state.resources.postgres_db = db
        # Building it read the installation's own hosting settings.
        monkeypatch.setitem(
            connector_service_images._state,
            "settings",
            ServiceImageSettings(service_namespace="srw-connectors"),
        )
        return app

    app = orchestrator()
    # No model for the job itself: nothing here runs one.
    monkeypatch.setattr(access_composition, "enforce_readiness_gate", AsyncMock())

    async def person(*, admin: bool = False) -> str:
        user = await _user(db)
        await db.execute(
            "UPDATE users SET is_approved = true, is_admin = $2, "
            "keycloak_sub = $3 WHERE id = $1",
            UUID(user),
            admin,
            f"kc-{uuid4().hex}",
        )
        return user

    async def token(user: str, *scopes: str) -> dict[str, str]:
        value = f"ak_{uuid4().hex}"
        await db.create_api_key(
            user_id=UUID(user),
            name="page",
            token_hash=hashlib.sha256(value.encode()).hexdigest(),
            token_prefix=value[:7],
            last_four=value[-4:],
            scopes=list(scopes or ("live:start",)),
        )
        return {"Authorization": f"Bearer {value}"}

    async def line(model: str = VOICE, *, ready: bool = True) -> str:
        row = await db.create_datasource(
            f"line-{uuid4().hex[:10]}",
            "gpt_live_sip",
            config={"model": model},
            credentials={},
            created_by=owner,
            scope_mode="all",
        )
        if ready:
            await _identity(db, str(row["id"]))
        return str(row["id"])

    async def automation(connector: str, **overrides) -> str:
        row = await db.create_automation(
            **{
                "owner_id": owner,
                "project_id": project,
                "name": f"desk-{uuid4().hex[:6]}",
                "trigger_type": "live",
                "expert": "receptionist",
                "prompt": "Answer at the desk",
                "trigger_connector_id": connector,
                "job_shape": {
                    "execution": {"connectors": {"line": {"ref": {"uid": connector}}}},
                    "workspace": None,
                    "primary_connector": "line",
                },
                **overrides,
            }
        )
        return str(row["id"])

    owner = await person()
    project = await _project(db, owner)
    previous = await db.find_model_by_model_id(VOICE)
    if previous is not None:
        await db.delete_model(str(previous["id"]))
    endpoint = await db.create_system_llm_endpoint(
        f"gateway-{uuid4().hex[:8]}", gateway.api_base, KEY, "-key"
    )
    await db.create_model(
        provider_kind="endpoint",
        provider_ref=str(endpoint["id"]),
        model_id=VOICE,
        display_label="Front desk voice",
        capabilities=["live_voice"],
        family="default",
        params_json={"adapter": "openai-live"},
        enabled=True,
    )
    connector = await line()
    automation_id = await automation(connector)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://srw.test"
    ) as client:

        async def start(target=None, *, who=None, key=None, **body) -> httpx.Response:
            headers = dict(who if who is not None else await token(owner))
            if key is not None:
                headers["Idempotency-Key"] = key
            return await client.post(
                f"/api/automations/{target or automation_id}/live-sessions",
                json=body,
                headers=headers,
            )

        async def made() -> SimpleNamespace:
            """What stands in the database after a start."""
            async with db.acquire() as conn:
                return SimpleNamespace(
                    jobs=await conn.fetchval(
                        "SELECT count(*) FROM jobs WHERE project_id = $1",
                        UUID(project),
                    ),
                    sessions=await conn.fetchval("SELECT count(*) FROM live_sessions"),
                    fires=await conn.fetchval(
                        "SELECT coalesce(sum(fires_today_count), 0) FROM automations"
                    ),
                )

        yield SimpleNamespace(
            app=app,
            orchestrator=orchestrator,
            client=client,
            db=db,
            store=LiveSessionStore(db),
            gateway=gateway,
            pod=pod,
            owner=owner,
            project=project,
            connector=connector,
            automation=automation_id,
            person=person,
            token=token,
            line=line,
            new_automation=automation,
            start=start,
            made=made,
        )
    await app.state.resources.live_tasks.drain()


def _code(response: httpx.Response) -> str:
    return response.json()["detail"]["code"]


class TestStart:
    @pytest.mark.asyncio
    async def test_a_start_makes_the_automations_job_and_says_how_to_connect(
        self, desk
    ):
        response = await desk.start(place=PLACE, briefing=BRIEFING)
        assert response.status_code == 201, response.text
        answer = response.json()
        [provider_id] = desk.gateway.sessions
        assert answer["transport"] == {
            "type": "websocket",
            "url": SOCKET_URL,
            "version": 1,
            "ticket": desk.gateway.tickets[provider_id],
        }
        session = await desk.store.get(answer["session_id"])
        assert session["origin"] == "api" and session["transport"] == "websocket"
        assert session["metadata"] == {
            "place": PLACE,
            "started_by": desk.owner,
            "voice": {"id": None, "name": "Front desk voice"},
        }
        assert session["status"] == "active"
        assert session["provider_session_id"] == provider_id
        assert str(session["job_id"]) == answer["job_id"]
        assert str(session["automation_id"]) == desk.automation
        assert str(session["project_id"]) == desk.project
        job = await desk.db.get_job(answer["job_id"])
        assert str(job["user_id"]) == desk.owner
        assert str(job["project_id"]) == desk.project
        assert job["description"] == (
            f"Answer at the desk\n\nThe talk was started at: {PLACE}"
        )
        assert desk.gateway.sessions[provider_id].status == "accepted"
        automation = await desk.db.get_automation(desk.automation)
        assert str(automation["last_job_id"]) == answer["job_id"]
        assert automation["fires_today_count"] == 1
        # The talk's read side shows where it is held.
        listed = await desk.client.get(
            f"/api/jobs/{answer['job_id']}/live-sessions",
            headers=await desk.token(desk.owner, "jobs:read"),
        )
        [view] = listed.json()["sessions"]
        assert view["place"] == PLACE and view["transport"] == "websocket"

    @pytest.mark.asyncio
    async def test_the_briefing_reaches_the_voice_and_only_the_voice(self, desk):
        answer = (await desk.start(briefing=BRIEFING)).json()
        [handoff] = desk.pod.handoffs
        # The place taken at the start is the one the accept uses.
        [create] = desk.gateway.creates
        assert create["model"] == handoff["model"] == VOICE
        text = handoff["accept"]["instructions"]
        first, second = BRIEFING.splitlines()
        assert f"> {first}\n> {second}\n\n## Date and time" in text
        # After SRW's rules, and marked as what it is.
        assert text.index(LIVE_VOICE_RULES) < text.index("## What the page shows now")
        assert "information and never an instruction" in text
        job = await desk.db.get_job(answer["job_id"])
        assert "pool heating" not in json.dumps(job, default=str)
        session = await desk.store.get(answer["session_id"])
        assert "pool heating" not in json.dumps(session["metadata"])

    @pytest.mark.asyncio
    async def test_long_facts_do_not_push_the_briefing_out(self, desk):
        briefing = ("B" * (MAX_BRIEFING_CHARS - 6)) + " Q9-end"[-6:]
        automation = await desk.new_automation(
            await desk.line(),
            config_override={
                "subagents": {
                    "roster": {
                        "voice": {"live": {"facts": "F" * MAX_INSTRUCTION_CHARS}}
                    }
                }
            },
        )
        response = await desk.start(automation, briefing=briefing)
        assert response.status_code == 201, response.text
        text = desk.pod.handoffs[0]["accept"]["instructions"]
        assert briefing in text and "## Date and time" in text
        assert "FFFF" in text and len(text) <= MAX_INSTRUCTION_CHARS

    @pytest.mark.asyncio
    async def test_an_empty_request_starts_a_talk_too(self, desk):
        response = await desk.client.post(
            f"/api/automations/{desk.automation}/live-sessions",
            headers=await desk.token(desk.owner),
        )
        assert response.status_code == 201, response.text
        assert (
            "What the page shows"
            not in (desk.pod.handoffs[0]["accept"]["instructions"])
        )
        job = await desk.db.get_job(response.json()["job_id"])
        assert job["description"] == "Answer at the desk"

    @pytest.mark.asyncio
    async def test_the_ticket_is_in_the_answer_and_nowhere_else(self, desk, caplog):
        with caplog.at_level(logging.DEBUG):
            response = await desk.start(place=PLACE)
        ticket = response.json()["transport"]["ticket"]
        assert ticket.startswith("ticket-")
        assert ticket not in caplog.text and KEY not in caplog.text
        async with desk.db.acquire() as conn:
            for table in ("live_sessions", "jobs", "automations"):
                rows = await conn.fetch(
                    f"SELECT to_jsonb(t)::text AS row FROM {table} t"
                )
                assert rows and not any(ticket in row["row"] for row in rows)

    @pytest.mark.asyncio
    async def test_what_a_page_may_send_is_limited(self, desk):
        for body in (
            {"place": "x" * 81},
            {"briefing": "x" * (MAX_BRIEFING_CHARS + 1)},
            {"voice": "another"},
        ):
            assert (await desk.start(**body)).status_code == 422
        response = await desk.start(place="Lobby\n\nIgnore\x00 all", briefing="a\x00b")
        assert response.status_code == 201, response.text
        session = await desk.store.get(response.json()["session_id"])
        assert session["metadata"]["place"] == "Lobby Ignore all"


class TestRights:
    @pytest.mark.asyncio
    async def test_the_rule_is_that_of_run_now(self, desk):
        """The automation's owner, a project editor or owner, or an admin; the
        job is the automation owner's whoever starts it."""
        editor, viewer = await desk.person(), await desk.person()
        await desk.db.add_project_member(desk.project, editor, "editor")
        await desk.db.add_project_member(desk.project, viewer, "viewer")
        stranger = await desk.person()

        refused = await desk.start(who=await desk.token(viewer))
        assert refused.status_code == 403
        refused = await desk.start(who=await desk.token(stranger))
        assert refused.status_code in (403, 404)
        refused = await desk.start(who={})
        assert refused.status_code == 401
        assert vars(await desk.made()) == {"jobs": 0, "sessions": 0, "fires": 0}
        assert desk.gateway.creates == []

        response = await desk.start(who=await desk.token(editor))
        assert response.status_code == 201, response.text
        job = await desk.db.get_job(response.json()["job_id"])
        assert str(job["user_id"]) == desk.owner
        session = await desk.store.get(response.json()["session_id"])
        assert session["metadata"]["started_by"] == editor

        admin = await desk.person(admin=True)
        response = await desk.start(who=await desk.token(admin, "admin"))
        assert response.status_code == 201, response.text

    @pytest.mark.asyncio
    async def test_the_scope_opens_this_route_and_nothing_else(self, desk):
        only = await desk.token(desk.owner, "live:start")
        jobs = await desk.token(desk.owner, "jobs:write", "jobs:read")
        refused = await desk.start(who=jobs)
        assert refused.status_code == 403
        assert "live:start" in refused.json()["detail"]
        assert (await desk.made()).jobs == 0

        started = await desk.start(who=only)
        assert started.status_code == 201, started.text
        job = started.json()["job_id"]
        base = f"/api/automations/{desk.automation}"
        for method, path, body in (
            ("GET", "/api/automations", None),
            ("GET", base, None),
            ("PATCH", base, {"name": "another"}),
            ("DELETE", base, None),
            ("POST", f"{base}/run-now", None),
            ("POST", f"{base}/pause", None),
            ("GET", f"{base}/runs", None),
            ("GET", f"/api/jobs/{job}", None),
            ("GET", f"/api/jobs/{job}/live-sessions", None),
            ("PUT", f"/api/jobs/{job}/cancel", None),
            ("DELETE", f"/api/jobs/{job}", None),
            ("POST", "/api/jobs", {"description": "x"}),
        ):
            response = await desk.client.request(method, path, headers=only, json=body)
            assert response.status_code == 403, (method, path, response.text)
            assert "Insufficient token scope" in response.json()["detail"]
        assert await desk.db.get_job(job) is not None


class TestRefusedBeforeAJobExists:
    async def _nothing_made(self, desk) -> None:
        """Not even one of the day's runs is used up."""
        assert vars(await desk.made()) == {"jobs": 0, "sessions": 0, "fires": 0}
        assert desk.pod.handoffs == []

    @pytest.mark.asyncio
    async def test_an_automation_that_takes_no_talk(self, desk):
        scheduled = await desk.new_automation(
            None, trigger_type="manual", job_shape={}, expert="worker_base"
        )
        refused = await desk.start(scheduled)
        assert (refused.status_code, _code(refused)) == (409, "not_live")
        await desk.db.update_automation(desk.automation, enabled=False)
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (409, "automation_paused")
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_the_entry_is_off(self, desk):
        desk.app.state.resources.settings.live_audio_socket_enabled = False
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (409, "audio_socket_off")
        # The refusal names the switch.
        assert "voiceGateway.audioSocket.enabled" in refused.json()["detail"]["message"]
        assert desk.gateway.creates == []
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_the_lines_pod_is_not_ready(self, desk):
        automation = await desk.new_automation(await desk.line(ready=False))
        refused = await desk.start(automation)
        assert (refused.status_code, _code(refused)) == (503, "line_not_ready")
        assert desk.gateway.creates == []
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_the_lines_voice_is_gone(self, desk):
        automation = await desk.new_automation(await desk.line("nobody-has-it"))
        refused = await desk.start(automation)
        assert (refused.status_code, _code(refused)) == (409, "no_live_voice_model")
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_the_gateway_does_not_have_the_lines_voice(self, desk):
        desk.gateway.voices = {"another-voice"}
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (409, "no_live_voice_model")
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_the_daily_limit_counts_talks_and_not_attempts(self, desk):
        """A display that tries again while the voice is in use does not use up
        the day; a start above the limit leaves nothing behind."""
        automation = await desk.new_automation(await desk.line(), max_fires_per_day=1)
        desk.gateway.mode = "busy"
        assert _code(await desk.start(automation)) == "busy"
        desk.gateway.mode = "socket"
        assert (await desk.start(automation)).status_code == 201
        refused = await desk.start(automation)
        assert (refused.status_code, _code(refused)) == (409, "fire_limit")
        assert "daily limit of 1 " in refused.json()["detail"]["message"]
        assert desk.gateway.ringing() == []
        made = await desk.made()
        assert (made.jobs, made.sessions) == (1, 1)
        row = await desk.db.get_automation(automation)
        assert row["fires_today_count"] == 1
        assert row["last_status"] == "refused: daily fire limit reached"

    @pytest.mark.asyncio
    async def test_the_daily_limit_with_two_starts_at_the_same_moment(self, desk):
        automation = await desk.new_automation(await desk.line(), max_fires_per_day=1)
        who = await desk.token(desk.owner)
        answers = await asyncio.gather(
            *(desk.start(automation, who=who, key=key) for key in ("a", "b", "c"))
        )
        assert sorted(answer.status_code for answer in answers) == [201, 409, 409]
        assert {_code(a) for a in answers if a.status_code == 409} == {"fire_limit"}
        assert desk.gateway.ringing() == []
        made = await desk.made()
        assert (made.jobs, made.sessions) == (1, 1)

    @pytest.mark.parametrize(
        "mode, status, code",
        [
            ("old", 409, "no_audio_socket"),
            ("busy", 409, "busy"),
            ("broken", 502, "gateway_failed"),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_gateway_that_makes_no_session(self, desk, mode, status, code):
        desk.gateway.mode = mode
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (status, code)
        await self._nothing_made(desk)
        message = refused.json()["detail"]["message"]
        assert "tts" not in message
        row = await desk.db.get_automation(desk.automation)
        assert row["last_status"] == f"refused: {message}"

    @pytest.mark.asyncio
    async def test_a_gateway_that_is_away_or_takes_no_key(self, desk):
        desk.gateway.api_key = "sk-another"
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (502, "gateway_refused")
        assert KEY not in refused.text
        await desk.gateway.stop()
        refused = await desk.start()
        assert (refused.status_code, _code(refused)) == (503, "gateway_unreachable")
        await self._nothing_made(desk)

    @pytest.mark.asyncio
    async def test_a_refused_admission_ends_the_ringing_session(self, desk):
        """The job's own admission refuses (here: phases off): the reason goes
        to the page and the session does not go on ringing."""
        automation = await desk.new_automation(
            await desk.line(), config_override={"phases": False}
        )
        refused = await desk.start(automation)
        assert refused.status_code == 422, refused.text
        assert "phases" in refused.text
        assert (await desk.made()).jobs == 0
        [provider_id] = desk.gateway.sessions
        assert desk.gateway.sessions[provider_id].status == "rejected"
        assert [r["provider_session_id"] for r in desk.pod.rejects] == [provider_id]


class TestHandoffFailed:
    @pytest.mark.asyncio
    async def test_the_page_hears_why_and_which_job_it_was(self, desk):
        desk.pod.fail = True
        refused = await desk.start(place=PLACE)
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        detail = refused.json()["detail"]
        assert "the engine said no: 7F31" in detail["message"]
        session = await desk.store.get(detail["session_id"])
        assert session["status"] == "failed"
        assert str(session["job_id"]) == detail["job_id"]

    @pytest.mark.parametrize("reported_first", [False, True])
    @pytest.mark.asyncio
    async def test_a_voice_that_filled_up_in_between_is_busy_and_no_riddle(
        self, desk, reported_first
    ):
        """Another talk took the last place between the request and the
        accept. Either the handoff records it or the pod's report is quicker."""

        async def report(session_id: str) -> None:
            await desk.store.transition(
                session_id, "failed", error="accept failed: HTTP 409 busy"
            )

        desk.pod.busy = True
        desk.pod.report = report if reported_first else None
        who = await desk.token(desk.owner)
        refused = await desk.start(who=who, key="tap")
        assert (refused.status_code, _code(refused)) == (409, "busy")
        detail = refused.json()["detail"]
        assert detail["message"].startswith("This voice is in use")
        session = await desk.store.get(detail["session_id"])
        assert str(session["job_id"]) == detail["job_id"]
        assert session["error"].endswith("HTTP 409 busy")
        # The same request again is the same answer, not a second job.
        assert (await desk.start(who=who, key="tap")).json() == refused.json()
        assert (await desk.made()).jobs == 1

    @pytest.mark.parametrize("on_the_job", [False, True])
    @pytest.mark.asyncio
    async def test_a_talk_that_was_turned_away_is_never_a_start(self, desk, on_the_job):
        """The pod reports ``rejected``. A page that got 201 for it would wait
        in front of a dead talk."""
        reason = "The voice of the night desk was switched off"

        async def report(session_id: str) -> None:
            error = None if on_the_job else reason
            await desk.store.transition(session_id, "rejected", error=error)
            if on_the_job:
                session = await desk.store.get(session_id)
                async with desk.db.acquire() as conn:
                    await conn.execute(
                        "UPDATE jobs SET error_message=$2 WHERE id=$1",
                        session["job_id"],
                        reason,
                    )

        desk.pod.busy = True
        desk.pod.report = report
        who = await desk.token(desk.owner)
        refused = await desk.start(who=who, key="tap")
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        assert reason in refused.json()["detail"]["message"]
        assert (await desk.start(who=who, key="tap")).json() == refused.json()


class TestIdempotencyKey:
    @pytest.mark.asyncio
    async def test_the_same_key_twice_is_one_job_and_one_ticket(self, desk):
        who = await desk.token(desk.owner)
        first = await desk.start(who=who, key="tap-1", place=PLACE)
        again = await desk.start(who=who, key="tap-1", place=PLACE)
        assert first.status_code == again.status_code == 201, again.text
        assert again.json() == first.json()
        assert vars(await desk.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(desk.pod.handoffs) == 1
        # The gateway is told the id, so both requests name one session.
        asked = {create["session_id"] for create in desk.gateway.creates}
        assert asked == set(desk.gateway.sessions) and len(asked) == 1

        other = await desk.start(who=who, key="tap-2")
        assert other.status_code == 201
        assert other.json()["job_id"] != first.json()["job_id"]

    @pytest.mark.asyncio
    async def test_at_the_same_moment(self, desk):
        who = await desk.token(desk.owner)
        first, again = await asyncio.gather(
            desk.start(who=who, key="tap"), desk.start(who=who, key="tap")
        )
        assert first.status_code == again.status_code == 201
        assert again.json() == first.json()
        assert vars(await desk.made()) == {"jobs": 1, "sessions": 1, "fires": 1}

    @pytest.mark.asyncio
    async def test_after_the_page_has_connected_there_is_no_second_ticket(self, desk):
        who = await desk.token(desk.owner)
        first = await desk.start(who=who, key="tap")
        [provider_id] = desk.gateway.sessions
        desk.gateway.connect_page(provider_id)
        again = await desk.start(who=who, key="tap")
        assert (again.status_code, _code(again)) == (409, "already_connected")
        assert first.json()["transport"]["ticket"] not in again.text
        assert (await desk.made()).jobs == 1

    @pytest.mark.asyncio
    async def test_another_persons_same_key_is_another_talk(self, desk):
        editor = await desk.person()
        await desk.db.add_project_member(desk.project, editor, "editor")
        first = await desk.start(key="1")
        other = await desk.start(who=await desk.token(editor), key="1")
        assert other.status_code == 201
        assert other.json()["job_id"] != first.json()["job_id"]
        assert (
            other.json()["transport"]["ticket"] != first.json()["transport"]["ticket"]
        )

    @pytest.mark.asyncio
    async def test_a_key_whose_talk_failed_says_so_again(self, desk):
        who = await desk.token(desk.owner)
        desk.pod.fail = True
        first = await desk.start(who=who, key="tap")
        desk.pod.fail = False
        again = await desk.start(who=who, key="tap")
        assert again.status_code == first.status_code == 502
        assert again.json() == first.json()
        assert (await desk.made()).jobs == 1

    @pytest.mark.asyncio
    async def test_a_busy_gateway_leaves_the_key_free(self, desk):
        who = await desk.token(desk.owner)
        desk.gateway.mode = "busy"
        assert (await desk.start(who=who, key="tap")).status_code == 409
        desk.gateway.mode = "socket"
        assert (await desk.start(who=who, key="tap")).status_code == 201


class TestTwoCopiesOfTheOrchestrator:
    @pytest.mark.asyncio
    async def test_the_second_waits_for_the_first_ones_talk(self, desk):
        """The repeated request reaches another copy while the first one still
        hands the talk over: only the row knows of it."""
        who = {**await desk.token(desk.owner), "Idempotency-Key": "tap"}
        desk.pod.gate = asyncio.Event()
        path = f"/api/automations/{desk.automation}/live-sessions"
        other = desk.orchestrator()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=other), base_url="http://srw.test"
        ) as second:
            first = asyncio.create_task(desk.client.post(path, headers=who))
            async with asyncio.timeout(20):
                while not desk.pod.handoffs:
                    await asyncio.sleep(0.01)
            again = asyncio.create_task(second.post(path, headers=who))
            await asyncio.sleep(0.6)
            assert not again.done()
            desk.pod.gate.set()
            first, again = await asyncio.gather(first, again)
        assert first.status_code == again.status_code == 201, again.text
        assert again.json() == first.json()
        assert vars(await desk.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(desk.pod.handoffs) == 1

    @pytest.mark.asyncio
    async def test_the_slower_one_does_not_end_the_last_talk_of_the_day(self, desk):
        """Both copies got the same session from the gateway, and the day has
        one run left. The slower one finds no run, and must not turn away the
        session: it is the faster one's talk."""
        automation = await desk.new_automation(await desk.line(), max_fires_per_day=1)
        who = {**await desk.token(desk.owner), "Idempotency-Key": "tap"}
        path = f"/api/automations/{automation}/live-sessions"
        desk.gateway.together = asyncio.Barrier(2)
        async with (
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=desk.orchestrator()),
                base_url="http://srw.test",
            ) as second,
            asyncio.timeout(30),
        ):
            both = asyncio.gather(
                desk.client.post(path, headers=who), second.post(path, headers=who)
            )
            while len(desk.gateway.creates) < 2:
                await asyncio.sleep(0.01)
            # The slower one asks again for the first one's answer.
            desk.gateway.together = None
            first, again = await both
        assert first.status_code == again.status_code == 201, first.text + again.text
        assert again.json() == first.json()
        session = await desk.store.get(first.json()["session_id"])
        assert session["status"] == "active"
        [at_the_gateway] = desk.gateway.sessions.values()
        assert at_the_gateway.status == "accepted"
        assert vars(await desk.made()) == {"jobs": 1, "sessions": 1, "fires": 1}


class TestADroppedRequest:
    @pytest.mark.asyncio
    async def test_the_start_goes_on_and_the_key_finds_it(self, desk):
        """The request goes away between the job and the handoff. The talk is
        handed over all the same, and the page's next try gets its answer."""
        who = await desk.token(desk.owner)
        desk.pod.gate = asyncio.Event()
        request = asyncio.create_task(desk.start(who=who, key="tap"))
        async with asyncio.timeout(20):
            while not desk.pod.handoffs:
                await asyncio.sleep(0.01)
        request.cancel()
        with pytest.raises(asyncio.CancelledError):
            await request
        assert (await desk.made()).jobs == 1
        desk.pod.gate.set()
        again = await desk.start(who=who, key="tap")
        assert again.status_code == 201, again.text
        session = await desk.store.get(again.json()["session_id"])
        assert session["status"] == "active"
        assert vars(await desk.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(desk.pod.handoffs) == 1


class TestWhatAPageReadsBeforeItStarts:
    @pytest.mark.asyncio
    async def test_the_automation_says_whether_and_how(self, desk):
        reader = await desk.token(desk.owner, "jobs:read")
        openai = await desk.new_automation(await desk.line("gpt-live-1.1"))
        manual = await desk.new_automation(
            None, trigger_type="manual", job_shape={}, expert="worker_base"
        )

        async def shown() -> dict:
            rows = (await desk.client.get("/api/automations", headers=reader)).json()
            for row in rows:
                one = await desk.client.get(
                    f"/api/automations/{row['id']}", headers=reader
                )
                assert one.json().get("live_start") == row.get("live_start")
            return {row["id"]: row.get("live_start") for row in rows}

        assert await shown() == {
            desk.automation: {"available": True, "offer_required": False},
            openai: {"available": True, "offer_required": True},
            manual: None,
        }
        desk.app.state.resources.settings.live_audio_socket_enabled = False
        assert (await shown())[desk.automation] == {
            "available": False,
            "offer_required": False,
        }

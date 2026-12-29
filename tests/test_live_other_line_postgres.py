"""A page's talk that GPT-Live cannot hold begins on a line of the voice gateway
(browser_live_talk.md §4.11 "When a voice fails"), on a real store.

The line and the engine are those of ``test_live_direct_postgres``; the backup
voice is an installed one of the gateway in ``test_live_start_postgres``. Whatever
keeps GPT-Live from the talk, there is one job, and it has the line it speaks on.
"""

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi import HTTPException

from orchestrator.application import access as access_composition
from orchestrator.services.live import direct as direct_talk
from orchestrator.services.live import start as live_start
from tests.test_live_direct_postgres import (  # noqa: F401 (fixture)
    ADDRESS,
    KEY,
    MODEL,
    OFFER,
    _found_in_the_database,
    direct,
)
from tests.test_live_sessions_postgres import _identity, _project
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    BRIEFING,
    KEY as GATEWAY_KEY,
    PLACE,
    VOICE,
    _code,
    db,
    desk,
    gateway,
    pg,
)

BACKUP = "live_voice_fallback"


@pytest_asyncio.fixture
async def over(desk, direct):  # noqa: F811
    """GPT-Live on the automation's line, the gateway's line beside it, and a
    backup voice that runs in the gateway."""
    settings = direct.app.state.resources.settings
    settings.live_audio_socket_enabled = True
    await direct.db.set_default_llm_model(BACKUP, VOICE)

    async def talk(answer) -> SimpleNamespace:
        """What stands in the database of the talk an answer names."""
        found = answer.json()
        found = found.get("detail", found)
        job = await direct.db.get_job(found["job_id"])
        context = job["context"]
        context = json.loads(context) if isinstance(context, str) else context
        owner = await direct.token(direct.owner, "admin")
        [view] = (
            await direct.client.get(
                f"/api/jobs/{found['job_id']}/live-sessions", headers=owner
            )
        ).json()["sessions"]
        return SimpleNamespace(
            job=job,
            context=context,
            notes=context["live_session"].get("notes") or [],
            row=await direct.store.get(found["session_id"]),
            view=view,
            lines=await direct.db.list_job_datasource_ids(found["job_id"]),
        )

    async def off(model: str) -> None:
        row = await direct.db.find_model_by_model_id(model)
        await direct.db.update_model(str(row["id"]), enabled=False)

    async def not_ready(connector: str) -> None:
        await direct.db.execute(
            "UPDATE connector_driver_identities SET ready_at = NULL "
            "WHERE connector_id = $1::uuid",
            connector,
        )

    yield SimpleNamespace(
        **{
            **vars(direct),
            "gateway_line": desk.connector,
            "settings": settings,
            "talk": talk,
            "off": off,
            "not_ready": not_ready,
        }
    )
    await direct.db.set_default_llm_model(BACKUP, None)


async def _went_over(over, answer, why: str) -> SimpleNamespace:
    """The page's talk runs on the gateway's line, and says why."""
    assert answer.status_code == 201, answer.text
    transport = answer.json()["transport"]
    assert transport["type"] == "websocket" and transport["url"].startswith("wss://")
    talk = await over.talk(answer)
    assert (talk.row["status"], talk.row["transport"]) == ("active", "websocket")
    assert str(talk.row["connector_id"]) == over.gateway_line
    assert over.gateway.tickets[talk.row["provider_session_id"]] == transport["ticket"]
    # The job has the line it speaks on and not the other one.
    assert talk.lines == [over.gateway_line]
    said = talk.context["live_session"]
    assert said["provider_session_id"] == talk.row["provider_session_id"]
    assert talk.view["voice"]["name"] == "Front desk voice"
    told = talk.view["backup"]
    assert (told["since"], told["stage"]) == (None, None)
    assert why in told["reason"] and told["voice"] == talk.view["voice"]
    [note] = talk.notes
    assert note.startswith("The backup voice 'Front desk voice' spoke from the start")
    assert why in note
    assert over.pod.rejects == []
    return talk


class TestTheTalkGoesOver:
    @pytest.mark.parametrize(
        "status, code",
        [
            (401, "invalid_api_key"),
            (404, "model_not_found"),
            (429, "insufficient_quota"),
            (503, "overloaded"),
        ],
    )
    @pytest.mark.asyncio
    async def test_the_engine_refused_it(self, over, caplog, status, code):
        over.engine.create_refusal = (status, code, f"'{ADDRESS}' in 'You are'")
        with caplog.at_level(logging.DEBUG):
            answer = await over.start(place=PLACE, briefing=BRIEFING)
        talk = await _went_over(over, answer, f"{status} {code}")
        # One job, one talk and one of the day's runs, and OpenAI asked once.
        assert vars(await over.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert len(over.engine.page_creates) == 1
        assert talk.view["place"] == PLACE and PLACE in talk.job["description"]
        [handoff] = over.pod.handoffs
        assert handoff["model"] == VOICE and "transport" not in handoff
        assert "> Today: the pool" in handoff["accept"]["instructions"]
        for text in (answer.text, caplog.text):
            assert ADDRESS not in text and KEY not in text and GATEWAY_KEY not in text
        assert await _found_in_the_database(over.db, ADDRESS) == []

    @pytest.mark.parametrize("how", ["late", "away"])
    @pytest.mark.asyncio
    async def test_the_engine_did_not_answer(self, over, monkeypatch, how):
        if how == "late":
            monkeypatch.setattr(direct_talk, "CREATE_TIMEOUT_SECONDS", 0.3)
            over.engine.create_gate = asyncio.Event()
        else:
            await over.engine.stop()
        await _went_over(over, await over.start(), "did not answer")
        if over.engine.create_gate is not None:
            over.engine.create_gate.set()

    @pytest.mark.parametrize(
        "what, why",
        [
            ("model", "switched off"),
            ("pod", "not ready"),
            ("driver", "Update its image"),
            ("voice", "does not exist"),
        ],
    )
    @pytest.mark.asyncio
    async def test_the_line_itself_cannot(self, over, what, why):
        """OpenAI is not asked at all then."""
        automation = over.automation
        if what == "model":
            await over.off(MODEL)
        elif what == "pod":
            await over.not_ready(over.connector)
        elif what == "driver":
            over.pod.transports = ["sip"]
        else:
            line = await over.line(MODEL)
            automation = await over.new_automation(
                line,
                job_shape={
                    "execution": {"connectors": {"line": {"ref": {"uid": line}}}},
                    "workspace": None,
                    "primary_connector": "line",
                    "voice": str(uuid4()),
                },
            )
        await _went_over(over, await over.start(automation), why)
        assert over.engine.page_creates == []
        assert vars(await over.made()) == {"jobs": 1, "sessions": 1, "fires": 1}

    @pytest.mark.asyncio
    async def test_the_owners_own_line_comes_first(self, over):
        """Then by name. One somebody else keeps for themselves is never used,
        not even by an admin."""
        someone = await over.person()
        rows = {}
        for name, owner, everybody in (
            ("0 private", someone, False),
            ("1 shared", someone, True),
        ):
            row = await over.db.create_datasource(
                f"{name}-{uuid4().hex[:8]}",
                "gpt_live_sip",
                config={"model": VOICE},
                credentials={},
                created_by=owner,
                is_global=everybody,
                scope_mode="all",
            )
            await _identity(over.db, str(row["id"]))
            rows[name] = str(row["id"])
        over.engine.create_refusal = (401, "invalid_api_key", "no")
        await _went_over(over, await over.start(), "HTTP 401")

        await over.not_ready(over.gateway_line)
        await over.db.execute(
            "UPDATE users SET is_admin = true WHERE id = $1::uuid", over.owner
        )
        second = await over.start()
        # Another test has no line but its own.
        await over.db.execute(
            "UPDATE datasources SET is_global = false WHERE id = $1::uuid",
            rows["1 shared"],
        )
        talk = await over.talk(second)
        assert str(talk.row["connector_id"]) == rows["1 shared"]

    @pytest.mark.asyncio
    async def test_the_line_must_be_one_of_the_automations_project(self, over):
        """A line is often kept to its own projects."""
        elsewhere = await _project(over.db, over.owner)
        for project in (elsewhere, over.project):
            row = await over.db.create_datasource(
                f"0 kept-{uuid4().hex[:8]}",
                "gpt_live_sip",
                config={"model": VOICE},
                credentials={},
                created_by=over.owner,
                scope_mode="projects",
                project_ids=[project],
            )
            await _identity(over.db, str(row["id"]))
            await over.not_ready(over.gateway_line)
            over.engine.create_refusal = (401, "invalid_api_key", "no")
            answer = await over.start()
            if project == elsewhere:
                assert (answer.status_code, _code(answer)) == (502, "handoff_failed")
            else:
                talk = await over.talk(answer)
                assert talk.lines == [str(row["id"])]


class TestGptLiveHoldsIt:
    @pytest.mark.asyncio
    async def test_the_talk_is_made_once(self, over):
        """It was asked for before there was a job, with the job's own words."""
        answer = await over.start(place=PLACE, briefing=BRIEFING)
        assert answer.status_code == 201, answer.text
        assert answer.json()["transport"]["type"] == "webrtc"
        [create] = over.engine.page_creates
        assert "> Today: the pool" in create["session"]["instructions"]
        [handoff] = over.pod.handoffs
        [greeting] = create["session"]["input"]
        assert handoff["greeting_instruction"] == greeting["content"][0]["text"]
        [running] = over.engine.sessions.values()
        assert running.rest_calls == [] and running.status != "closed"
        talk = await over.talk(answer)
        assert talk.lines == [over.connector]
        assert talk.view["backup"] is None and talk.notes == []
        assert over.gateway.creates == []

    @pytest.mark.parametrize("chosen", ["by the automation", "for everybody"])
    @pytest.mark.asyncio
    async def test_also_with_a_voice_that_somebody_put_together(self, over, chosen):
        """Every part of it is in both questions, so OpenAI is asked once."""
        row = await over.db.create_expert(
            name=f"voice-{uuid4().hex}",
            display_name="Lighthouse",
            expert_type="worker",
            owner_id=over.owner,
            is_global=True,
            config={
                "driver": "live",
                "live": {
                    "engine": {
                        "model": MODEL,
                        "voice": "cedar",
                        "speech_eagerness": "low",
                    },
                    "prompt": "Speak like a lighthouse keeper 2V7.",
                },
            },
        )
        line = await over.line(MODEL)
        shape = {
            "execution": {"connectors": {"line": {"ref": {"uid": line}}}},
            "workspace": None,
            "primary_connector": "line",
            "voice_prompt": "Name the wind first 8C1.",
        }
        if chosen == "by the automation":
            shape["voice"] = str(row["id"])
        else:
            await over.db.set_default_voice("live_voice", str(row["id"]))
        try:
            automation = await over.new_automation(line, job_shape=shape)
            answer = await over.start(automation, place=PLACE, briefing=BRIEFING)
        finally:
            await over.db.set_default_llm_model("live_voice", None)
        assert answer.status_code == 201, answer.text
        [create] = over.engine.page_creates
        session = create["session"]
        assert session["audio"] == {"output": {"voice": "cedar"}}
        assert session["speech_eagerness"] == "low"
        for text in ("lighthouse keeper 2V7", "Name the wind first 8C1", "> Today:"):
            assert text in session["instructions"]
        [running] = over.engine.sessions.values()
        assert running.rest_calls == []

    @pytest.mark.asyncio
    async def test_the_job_froze_other_texts(self, over, monkeypatch):
        """Something was changed in between. What the job says counts, and the
        first talk is ended."""
        real = live_start.page_talk

        def before(*args):
            asked = real(*args)
            asked["accept"]["instructions"] += "\nAn older rule."
            return asked

        monkeypatch.setattr(live_start, "page_talk", before)
        answer = await over.start()
        assert answer.status_code == 201, answer.text
        first, second = over.engine.sessions.values()
        assert (first.status, [a for a, _ in first.rest_calls]) == (
            "closed",
            ["hangup"],
        )
        assert second.rest_calls == []
        assert "older rule" not in json.dumps(over.engine.page_creates[1])
        talk = await over.talk(answer)
        assert talk.row["provider_session_id"] == second.session_id

    @pytest.mark.asyncio
    async def test_the_job_is_refused(self, over, monkeypatch):
        """Nobody is left talking to a voice without a job."""

        async def refuse(*args, **kwargs):
            raise HTTPException(409, "Choose a model first: 4Q8")

        monkeypatch.setattr(access_composition, "enforce_readiness_gate", refuse)
        refused = await over.start()
        assert refused.status_code == 409 and "4Q8" in refused.text
        [talk] = over.engine.sessions.values()
        assert talk.status == "closed"
        assert (await over.made()).jobs == 0 and over.pod.handoffs == []

    @pytest.mark.asyncio
    async def test_a_backup_that_is_gpt_live_helps_on_the_line(self, over):
        """Asked for in the handoff, as before: no other line is needed."""
        row = await over.db.create_expert(
            name=f"voice-{uuid4().hex}",
            display_name="Spare GPT",
            expert_type="worker",
            owner_id=over.owner,
            is_global=True,
            config={
                "driver": "live",
                "live": {"engine": {"model": MODEL, "voice": "cedar"}},
            },
        )
        await over.db.set_default_voice(BACKUP, str(row["id"]))
        over.engine.unknown_voices = {"marin"}
        answer = await over.start()
        assert answer.status_code == 201, answer.text
        assert answer.json()["transport"]["type"] == "webrtc"
        assert (await over.talk(answer)).view["voice"]["name"] == "Spare GPT"
        # The same voice's line is no place for it when the whole line is out.
        await over.not_ready(over.connector)
        refused = await over.start()
        assert (refused.status_code, _code(refused)) == (503, "line_not_ready")
        assert "backup" not in refused.json()["detail"]["message"]
        assert over.gateway.creates == []


class TestNobodyIsLeftToSpeak:
    @pytest.mark.parametrize(
        "what, why",
        [
            ("no backup", None),
            ("no page talks", "This line runs at OpenAI"),
            ("no line", "This line runs at OpenAI"),
            ("no pod", "its connector pod is not ready"),
            ("switched off", "switched off"),
            ("restricted", "This line runs at OpenAI"),
            ("full", "every line of it is taken"),
        ],
    )
    @pytest.mark.asyncio
    async def test_one_failed_job_says_both(self, over, monkeypatch, what, why):
        if what == "no backup":
            await over.db.set_default_llm_model(BACKUP, None)
        elif what == "no page talks":
            over.settings.live_audio_socket_enabled = False
        elif what == "no line":
            await over.db.execute(
                "DELETE FROM automations WHERE trigger_connector_id = $1::uuid",
                over.gateway_line,
            )
            await over.db.delete_datasource(over.gateway_line)
        elif what == "no pod":
            await over.not_ready(over.gateway_line)
        elif what == "switched off":
            await over.off(VOICE)
        elif what == "restricted":
            monkeypatch.setattr(
                "orchestrator.services.live.other_line.model_allowed",
                lambda model, grants: False,
            )
        else:
            over.gateway.mode = "busy"
        over.engine.create_refusal = (401, "invalid_api_key", "no")
        refused = await over.start()
        assert (refused.status_code, _code(refused)) == (502, "handoff_failed")
        told = refused.json()["detail"]["message"]
        assert "HTTP 401 invalid_api_key" in told
        if why is None:
            assert "backup" not in told
        else:
            assert told.index("HTTP 401") < told.index("The backup voice cannot step")
            assert why in told
        talk = await over.talk(refused)
        assert talk.row["status"] == "failed" and talk.view["backup"] is None
        assert str(talk.row["connector_id"]) == over.connector
        assert talk.lines == [over.connector]
        assert len(over.engine.page_creates) == 1
        assert vars(await over.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        assert over.gateway.ringing() == []

    @pytest.mark.parametrize("what", ["no pod", "full"])
    @pytest.mark.asyncio
    async def test_a_line_that_cannot_and_no_other(self, over, what):
        """Nothing is made, and the page is told both reasons."""
        await over.not_ready(over.connector)
        if what == "full":
            over.gateway.mode = "busy"
            expected = (409, "busy")
        else:
            await over.not_ready(over.gateway_line)
            expected = (503, "line_not_ready")
        refused = await over.start()
        assert (refused.status_code, _code(refused)) == expected, refused.text
        told = refused.json()["detail"]["message"]
        assert "not ready" in told.partition("The backup voice")[0]
        assert "The backup voice" in told
        assert vars(await over.made()) == {"jobs": 0, "sessions": 0, "fires": 0}

    @pytest.mark.asyncio
    async def test_what_the_page_did_wrong_is_told_to_it(self, over):
        refused = await over.start(offer=None)
        assert (refused.status_code, _code(refused)) == (409, "offer_required")
        assert over.gateway.creates == [] and (await over.made()).sessions == 0

    @pytest.mark.asyncio
    async def test_the_days_runs_are_spent(self, over):
        automation = await over.new_automation(
            await over.line(MODEL), max_fires_per_day=1
        )
        over.engine.create_refusal = (401, "invalid_api_key", "no")
        await _went_over(over, await over.start(automation), "HTTP 401")
        refused = await over.start(automation)
        assert (refused.status_code, _code(refused)) == (409, "fire_limit")
        assert len(over.engine.page_creates) == 1 and len(over.gateway.creates) == 1

    @pytest.mark.asyncio
    async def test_the_talk_was_ended_while_the_engine_was_asked(
        self, over, monkeypatch
    ):
        """It does not come back to life on the other line."""
        monkeypatch.setattr(direct_talk, "CREATE_TIMEOUT_SECONDS", 1.5)
        over.engine.create_gate = asyncio.Event()
        request = asyncio.create_task(over.start())
        async with asyncio.timeout(20):
            while not over.engine.sessions:
                await asyncio.sleep(0.01)
        async with over.db.acquire() as conn:
            session_id = await conn.fetchval("SELECT id FROM live_sessions")
        await over.store.transition(session_id, "failed", error="stopped by hand")
        refused = await request
        over.engine.create_gate.set()
        assert refused.status_code in (409, 502), refused.text
        assert over.gateway.ringing() == []
        row = await over.store.get(session_id)
        assert row["status"] == "failed" and row["error"] == "stopped by hand"
        assert str(row["connector_id"]) == over.connector


class TestTheSameKeyAgain:
    @pytest.mark.parametrize("asked", [True, False])
    @pytest.mark.asyncio
    async def test_it_finds_the_talk_on_the_line_it_went_to(self, over, asked):
        """Whether OpenAI refused it or the line could not even ask; and also when
        GPT-Live is well again."""
        who = await over.token(over.owner)
        if asked:
            over.engine.create_refusal = (401, "invalid_api_key", "no")
        else:
            over.pod.transports = ["sip"]
        first = await over.start(who=who, key="tap")
        await _went_over(over, first, "HTTP 401" if asked else "Update its image")
        again = await over.start(who=who, key="tap")
        assert (again.status_code, again.json()) == (201, first.json())
        over.engine.create_refusal = None
        over.pod.transports = ["sip", "websocket", "webrtc"]
        well = await over.start(who=who, key="tap")
        assert (well.status_code, well.json()) == (201, first.json())
        assert len(over.engine.page_creates) == int(asked)
        assert vars(await over.made()) == {"jobs": 1, "sessions": 1, "fires": 1}
        other = await over.start(who=who, key="another tap")
        assert other.json()["transport"]["type"] == "webrtc"

    @pytest.mark.asyncio
    async def test_it_waits_for_the_first(self, over, monkeypatch):
        monkeypatch.setattr(direct_talk, "CREATE_TIMEOUT_SECONDS", 1.5)
        who = await over.token(over.owner)
        over.engine.create_gate = asyncio.Event()
        first = asyncio.create_task(over.start(who=who, key="tap"))
        async with asyncio.timeout(20):
            while not over.engine.page_creates:
                await asyncio.sleep(0.01)
        again = asyncio.create_task(over.start(who=who, key="tap"))
        await asyncio.sleep(0.2)
        assert not again.done()
        first, again = await asyncio.gather(first, again)
        over.engine.create_gate.set()
        await _went_over(over, first, "did not answer")
        assert again.json() == first.json()
        assert len(over.engine.page_creates) == 1
        assert vars(await over.made()) == {"jobs": 1, "sessions": 1, "fires": 1}

    @pytest.mark.asyncio
    async def test_a_talk_at_openai_stays_there(self, over):
        """The line breaks while it runs. A repeat does not start a second one."""
        who = await over.token(over.owner)
        first = await over.start(who=who, key="tap")
        assert first.json()["transport"]["type"] == "webrtc"
        await over.not_ready(over.connector)
        again = await over.start(who=who, key="tap")
        assert (again.status_code, again.json()) == (201, first.json())
        assert over.gateway.creates == []

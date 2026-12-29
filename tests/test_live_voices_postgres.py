"""The voice a live job names (browser_live_talk.md §4.11 step 2), on a real store.

The whole application answers, as in ``test_live_start_postgres.py``: REST,
manifests and automations look the voice up, refuse it by its name, freeze it
with the job and give the joined text to the line's pod. A line, its gateway
and the pod are fakes.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import httpx
import pytest
import pytest_asyncio

from orchestrator.application import catalogue as catalogue_composition
from orchestrator.application import live as live_composition
from orchestrator.application.sessions import (
    thread_datasource_authorization_dependencies,
)
from orchestrator.security import access
from orchestrator.services.live import pods, start
from orchestrator.services.live.inbound import start_inbound
from orchestrator.services.live.instructions import (
    GPT_LIVE_1_RULES,
    LIVE_VOICE_RULES,
    MAX_BRIEFING_CHARS,
    MAX_INSTRUCTION_CHARS,
)
from orchestrator.services.live.pods import LivePodClient
from orchestrator.services.manifest_execution import ManifestExecutionService
from orchestrator.services.manifest_execution_snapshot import (
    read_execution,
    srw_snapshot_config,
)
from orchestrator.services.thread_datasource_authorization import (
    authorize_thread_datasource_selection,
)
from shared.runtime.live.webhook import IncomingCall
from tests.test_live_start_postgres import (  # noqa: F401 (fixtures)
    KEY,
    VOICE,
    _identity,
    db,
    desk,
    gateway,
    pg,
)

GPT = "gpt-live-1"
#: No line has this version.
OTHER_GPT = "gpt-live-1.2"
SECOND = "workshop-voice"
#: Stand nowhere else.
CALM = "Speak calmly and use the word 'indeed' 4T1."
QUICK = "Speak quickly and in half sentences 9K2."
KNOWS = "The sauna is closed until 18:35 today."
MISSING = "does not exist or is not shared"


def _names(row: dict, text: str) -> bool:
    """A refusal calls a voice what a person calls it, not by its technical name."""
    return row["display_name"] in text and row["name"] not in text


async def _catalog(desk, model: str, *, endpoint=None, **over) -> dict:  # noqa: F811
    previous = await desk.db.find_model_by_model_id(model)
    if previous is not None:
        await desk.db.delete_model(str(previous["id"]))
    if endpoint is None:
        row = await desk.db.find_model_by_model_id(VOICE)
        endpoint = str(row["provider_ref"])
    return await desk.db.create_model(
        **{
            "provider_kind": "endpoint",
            "provider_ref": str(endpoint),
            "model_id": model,
            "display_label": model,
            "capabilities": ["live_voice"],
            "family": "default",
            "params_json": {"adapter": "openai-live", "voice": f"{model}-default"},
            "enabled": True,
            **over,
        }
    )


async def _elsewhere(desk) -> str:  # noqa: F811
    row = await desk.db.create_system_llm_endpoint(
        f"elsewhere-{uuid4().hex[:8]}", "https://voices.example.test/v1", KEY, "-key"
    )
    return str(row["id"])


def _voice(prompt: str | None = CALM, model: str = SECOND, **engine) -> dict:
    live: dict = {"engine": {"model": model, **engine}}
    if prompt is not None:
        live["prompt"] = prompt
    return {"driver": "live", "live": live}


def _inline(config: dict) -> dict:
    return {"inline": {"runtime": {"adapter": "srw/v1", "config": {"config": config}}}}


def _receptionist_like(facts: str, **live) -> dict:
    return {
        "delegation": {"enabled": True},
        "tools": {"delegation": ["delegate_agent"]},
        "subagents": {
            "roster": {
                "voice": {
                    "driver": "live",
                    "live": {
                        "persona": "Desk.",
                        "facts": facts,
                        "greeting": "Hello.",
                        **live,
                    },
                }
            }
        },
    }


@pytest_asyncio.fixture
async def room(desk, monkeypatch):  # noqa: F811
    """The desk with a second installed voice, a GPT-Live line, and the ways to
    ask for a live job."""
    # A REST caller names a session the fake gateway never made.
    monkeypatch.setattr(desk.pod, "_decide", AsyncMock(return_value=None))
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "true")
    await _catalog(desk, SECOND)
    await _catalog(desk, GPT, params_json={"adapter": "openai-live"})
    owner = await desk.token(desk.owner, "admin")

    async def stored(config: dict, *, by: str | None = None, **over) -> dict:
        return await desk.db.create_expert(
            **{
                # As the page makes them: a technical name and a person's.
                "name": f"voice-{uuid4().hex[:8]}",
                "display_name": f"A voice {uuid4().hex[:8]}",
                "expert_type": "worker",
                "owner_id": by or desk.owner,
                "config": config,
                **over,
            }
        )

    async def rename(row: dict, name: str) -> None:
        await desk.db.update_expert(str(row["id"]), updated_by=desk.owner, name=name)

    async def ask(*, connector=None, who=None, **body) -> httpx.Response:
        return await desk.client.post(
            "/api/jobs",
            json={
                "description": "Answer at the desk",
                "project_id": desk.project,
                "config_name": "receptionist",
                "live_session": True,
                "execution": {
                    "connectors": {
                        "line": {"ref": {"uid": connector or desk.connector}}
                    },
                    "session": {"connector": "line", "id": f"rtc_{uuid4().hex}"},
                },
                **body,
            },
            headers=who or owner,
        )

    async def execution(job_id: str) -> dict:
        async with desk.db.acquire() as conn:
            return await read_execution(conn, "Job", job_id)

    async def talk(**body) -> SimpleNamespace:
        """A live job that was made, with what it froze and what its pod got."""
        response = await ask(**body)
        assert response.status_code == 200, response.text
        job_id = response.json()["id"]
        blob, _policy = srw_snapshot_config(await execution(job_id))
        return SimpleNamespace(
            id=job_id,
            blob=blob,
            live=blob["agent"]["subagents"]["roster"]["voice"]["live"],
            handoff=desk.pod.handoffs[-1],
            text=desk.pod.handoffs[-1]["accept"]["instructions"].split(
                "## Date and time"
            )[0],
        )

    async def refused(status: int = 422, field: str = "voice", **body) -> str:
        """Why it was refused, and about which field; no job was made."""
        before = (await desk.made()).jobs
        response = await ask(**body)
        assert response.status_code == status, response.text
        assert (await desk.made()).jobs == before
        detail = response.json()["detail"]
        assert (detail["code"], detail["field"]) == ("voice_refused", field)
        return detail["message"]

    async def automation(**shape) -> httpx.Response:
        connector = shape.pop("connector", None) or await desk.line()
        return await desk.client.post(
            "/api/automations",
            json={
                "name": f"desk-{uuid4().hex[:6]}",
                "project_id": desk.project,
                "trigger_type": "live",
                "expert": shape.pop("expert", "receptionist"),
                "expert_id": shape.pop("expert_id", None),
                "prompt": "Answer at the desk",
                "primary_connector": "line",
                "job_shape": {
                    "execution": {"connectors": {"line": {"ref": {"uid": connector}}}},
                    "workspace": None,
                    **shape,
                },
            },
            headers=owner,
        )

    async def ring(automation: dict) -> None:
        """The phone rings on the automation's line, as its webhook says."""
        inbound = live_composition.live_inbound_dependencies(desk.app.state.resources)
        connector = str(automation["trigger_connector_id"])
        session = await inbound.sessions.insert_incoming(
            connector,
            IncomingCall(
                webhook_id=f"wh_{uuid4().hex}",
                event_id=None,
                event_type="live.session.incoming",
                session_id=f"rtc_{uuid4().hex}",
                sip_headers=(),
            ),
        )
        await start_inbound(session, await desk.db.get_datasource(connector), inbound)

    return SimpleNamespace(
        desk=desk,
        db=desk.db,
        ring=ring,
        owner=owner,
        stored=stored,
        rename=rename,
        ask=ask,
        talk=talk,
        refused=refused,
        execution=execution,
        automation=automation,
    )


class TestTheVoiceOfAJob:
    @pytest.mark.asyncio
    async def test_by_reference_by_name_and_inline_freeze_the_same(self, room):
        voice = _voice(voice="de-7")
        row = await room.stored(voice)
        talks = [
            await room.talk(voice=str(row["id"])),
            await room.talk(voice=row["name"]),
            await room.talk(voice=_inline(voice)),
        ]
        for talk in talks:
            assert talk.blob.pop("resolved_at")
        blobs = [json.dumps(talk.blob, sort_keys=True) for talk in talks]
        assert blobs[0] == blobs[1] == blobs[2]
        assert talks[0].live["engine"] == {"model": SECOND, "voice": "de-7"}
        assert talks[0].live["prompt"] == CALM
        assert talks[0].handoff["model"] == SECOND
        assert talks[0].handoff["accept"]["voice"] == "de-7"
        # The stored one is recorded with the job, the inline one has no id.
        stored = await room.db.get_expert_by_id(str(row["id"]))
        used = {"uid": stored["manifest_uid"], "revision": stored["manifest_revision"]}
        recorded = [
            [
                {key: entry.get(key) for key in used}
                for entry in (await room.execution(talk.id))["dependencies"]
            ]
            for talk in talks
        ]
        assert [used in entries for entries in recorded] == [True, True, False]

    @pytest.mark.asyncio
    async def test_an_engine_without_a_voice_name_takes_its_models_default(self, room):
        talk = await room.talk(voice=_inline(_voice()))
        assert talk.handoff["accept"]["voice"] == f"{SECOND}-default"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("model", [VOICE, GPT])
    async def test_two_voices_differ_in_how_they_speak_and_nowhere_else(
        self, room, model
    ):
        line = await room.desk.line(model)
        calm, quick = [
            await room.talk(connector=line, voice=_inline(_voice(prompt, model)))
            for prompt in (CALM, QUICK)
        ]
        assert calm.text != quick.text
        assert calm.text.replace(CALM, QUICK) == quick.text
        assert f"## How you speak\n{CALM}\n\n{LIVE_VOICE_RULES}" in calm.text
        assert (GPT_LIVE_1_RULES in calm.text) is (model == GPT)

    @pytest.mark.asyncio
    async def test_a_voice_without_a_prompt_does_not_inherit_the_one_before(self, room):
        own = {
            "subagents": {
                "roster": {
                    "voice": {"live": {"engine": {"model": VOICE}, "prompt": QUICK}}
                }
            }
        }
        assert QUICK in (await room.talk(config_override=own)).text
        talk = await room.talk(config_override=own, voice=_inline(_voice(None)))
        assert QUICK not in talk.text and "How you speak" not in talk.text
        assert "prompt" not in talk.live
        assert talk.live["engine"] == {"model": SECOND}

    @pytest.mark.asyncio
    async def test_what_the_voice_should_know_stands_in_the_jobs_part(self, room):
        talk = await room.talk(voice=_inline(_voice()), voice_prompt=KNOWS)
        assert talk.text.index(KNOWS) < talk.text.index("## How you speak")
        # The back office reads it off the job's frozen entry.
        assert talk.live["voice_prompt"] == KNOWS

    @pytest.mark.asyncio
    async def test_a_job_that_names_neither_freezes_no_new_key(self, room):
        talk = await room.talk()
        assert not {"engine", "prompt", "voice_prompt"} & set(talk.live)
        assert "How you speak" not in talk.text
        assert talk.handoff["model"] == VOICE

    @pytest.mark.asyncio
    async def test_speech_eagerness_reaches_gpt_live(self, room):
        engine = _voice(model=GPT, speech_eagerness="low")
        talk = await room.talk(
            connector=await room.desk.line(GPT), voice=_inline(engine)
        )
        assert talk.handoff["accept"]["speech_eagerness"] == "low"


class TestWhoseVoice:
    @pytest.mark.asyncio
    async def test_another_users_private_voice_is_not_used(self, room):
        stranger = await room.desk.person()
        row = await room.stored(_voice(), by=stranger)
        for name in (str(row["id"]), row["name"]):
            text = await room.refused(voice=name)
            assert MISSING in text and row["display_name"] not in text
        assert row["name"] in text
        # One answer for a voice that is there and one that is not.
        assert await room.refused(voice=str(uuid4())) == await room.refused(
            voice=str(row["id"])
        )

    @pytest.mark.asyncio
    async def test_a_shared_voice_is_used(self, room):
        stranger = await room.desk.person()
        shared = await room.stored(_voice(), by=stranger, is_global=True)
        in_project = await room.stored(_voice(QUICK), by=stranger)
        await room.db.execute(
            "INSERT INTO project_experts(project_id, expert_id) VALUES($1, $2)",
            UUID(room.desk.project),
            in_project["id"],
        )
        assert CALM in (await room.talk(voice=shared["name"])).text
        assert QUICK in (await room.talk(voice=in_project["name"])).text

    @pytest.mark.asyncio
    async def test_the_nearest_of_two_with_one_name_counts(self, room):
        stranger = await room.desk.person()
        await room.stored(_voice(QUICK), by=stranger, name="hall", is_global=True)
        await room.stored(_voice(CALM), name="hall")
        assert CALM in (await room.talk(voice="hall")).text

    @pytest.mark.asyncio
    async def test_an_ordinary_expert_is_no_voice(self, room):
        row = await room.stored({"phases": True})
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and "no voice" in text


class TestAVoiceThatCannotSpeakHere:
    @pytest.mark.asyncio
    async def test_its_model_is_gone_off_or_no_voice(self, room):
        row = await room.stored(_voice(model="nobody-has-it"))
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and "'nobody-has-it' does not exist" in text

        row = await room.stored(_voice())
        await _catalog(room.desk, SECOND, enabled=False)
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and f"{SECOND!r} is switched off" in text

        await _catalog(room.desk, SECOND, capabilities=["chat"])
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and "is no live voice model" in text

    @pytest.mark.asyncio
    async def test_a_request_cannot_pose_as_an_automation_that_fired(
        self, room, monkeypatch
    ):
        """An automation's broken voice leaves a failed job. A request is refused,
        whatever its body says, also one that carries the internal key: an
        automation fires inside the server and never through this route."""
        row = await room.stored(_voice())
        made = (await room.automation(voice=str(row["id"]))).json()
        await _catalog(room.desk, SECOND, enabled=False)
        monkeypatch.setattr(access, "_INTERNAL_KEY", "inside")
        monkeypatch.setenv("MCP_INTERNAL_KEY", "inside")
        inside = {"X-Internal-Key": "inside", "X-MCP-User-Id": room.desk.owner}
        for who in (None, inside):
            text = await room.refused(
                voice=str(row["id"]), context={"automation_id": made["id"]}, who=who
            )
            assert f"{SECOND!r} is switched off" in text

    @pytest.mark.asyncio
    async def test_its_model_is_not_open_to_the_user(self, room):
        row = await room.stored(_voice())
        model = await room.db.find_model_by_model_id(SECOND)
        await room.db.update_model(str(model["id"]), access="restricted")
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and "is not available to the user" in text
        assert SECOND in text

    @pytest.mark.asyncio
    async def test_it_does_not_fit_the_line(self, room):
        gpt = await room.stored(_voice(model=GPT))
        installed = await room.stored(_voice())
        text = await room.refused(voice=str(gpt["id"]))
        assert _names(gpt, text) and "needs a line at OpenAI" in text
        text = await room.refused(
            voice=str(installed["id"]), connector=await room.desk.line(GPT)
        )
        assert _names(installed, text) and "needs a line of the gateway" in text

    @pytest.mark.asyncio
    async def test_it_stands_in_another_gateway(self, room):
        await _catalog(room.desk, SECOND, endpoint=await _elsewhere(room.desk))
        row = await room.stored(_voice())
        text = await room.refused(voice=str(row["id"]))
        assert _names(row, text) and "another voice gateway" in text

    @pytest.mark.asyncio
    async def test_facts_in_a_voice_are_refused_with_the_place_for_them(self, room):
        voice = _voice()
        voice["live"]["facts"] = "Breakfast at 7."
        text = await room.refused(voice=_inline(voice))
        assert "facts" in text and "voice_prompt" in text

    @pytest.mark.asyncio
    async def test_texts_that_cannot_fit_are_refused(self, room):
        text = await room.refused(
            field="voice_prompt",
            voice=_inline(_voice()),
            voice_prompt="F" * MAX_INSTRUCTION_CHARS,
        )
        assert "characters too long" in text

    @pytest.mark.asyncio
    @pytest.mark.parametrize("field", [{"voice": "hall"}, {"voice_prompt": KNOWS}])
    async def test_only_a_live_job_takes_the_fields(self, room, field):
        response = await room.ask(live_session=False, execution=None, **field)
        assert response.status_code == 422, response.text
        assert "live_session: true" in response.text


class TestTheVoiceOfAnAutomation:
    @pytest.mark.asyncio
    async def test_it_is_stored_by_its_id_and_speaks(self, room):
        row = await room.stored(_voice())
        made = await room.automation(voice=row["name"], voice_prompt=KNOWS)
        assert made.status_code == 201, made.text
        shape = made.json()["job_shape"]
        assert shape["voice"] == str(row["id"]) and shape["voice_prompt"] == KNOWS
        # A rename does not break it.
        await room.rename(row, f"other-{uuid4().hex[:6]}")
        started = await room.desk.start(made.json()["id"])
        assert started.status_code == 201, started.text
        text = room.desk.pod.handoffs[-1]["accept"]["instructions"]
        assert CALM in text and KNOWS in text

    @pytest.mark.asyncio
    async def test_what_cannot_run_is_refused_when_saved(self, room):
        stranger = await room.desk.person()
        private = await room.stored(_voice(), by=stranger)
        refused = await room.automation(voice=str(private["id"]))
        assert refused.status_code == 422 and MISSING in refused.text
        wrong_line = await room.automation(voice=_inline(_voice(model=GPT)))
        assert wrong_line.status_code == 422
        assert "needs a line at OpenAI" in wrong_line.text
        assert wrong_line.json()["detail"]["field"] == "voice"
        too_long = await room.automation(voice_prompt="F" * MAX_INSTRUCTION_CHARS)
        assert too_long.status_code == 422
        detail = too_long.json()["detail"]
        assert "characters too long" in detail["message"]
        assert (detail["code"], detail["field"]) == ("voice_refused", "voice_prompt")

    @pytest.mark.asyncio
    async def test_an_edit_is_checked_too(self, room):
        made = (await room.automation(voice=_inline(_voice()))).json()
        shape = {**made["job_shape"], "voice": "nobody-7Z"}
        shape.pop("primary_connector", None)
        refused = await room.desk.client.patch(
            f"/api/automations/{made['id']}",
            json={"job_shape": shape, "primary_connector": "line"},
            headers=room.owner,
        )
        assert refused.status_code == 422, refused.text
        assert "nobody-7Z" in refused.text
        kept = await room.db.get_automation(made["id"])
        assert kept["job_shape"]["voice"] == made["job_shape"]["voice"]

    @pytest.mark.asyncio
    async def test_a_voice_that_broke_later_leaves_a_failed_job(self, room):
        """The phone rings and nobody is there to read a refusal."""
        row = await room.stored(_voice())
        made = (await room.automation(voice=str(row["id"]))).json()
        await _catalog(room.desk, SECOND, enabled=False)
        handoffs = len(room.desk.pod.handoffs)
        await room.ring(made)
        automation = await room.db.get_automation(made["id"])
        job = await room.db.get_job(str(automation["last_job_id"]))
        assert job["status"] == "failed"
        assert _names(row, job["error_message"])
        assert f"{SECOND!r} is switched off" in job["error_message"]
        assert automation["last_status"] == f"failed: {job['error_message']}"
        async with room.db.acquire() as conn:
            session = await conn.fetchrow(
                "SELECT * FROM live_sessions WHERE job_id = $1", UUID(str(job["id"]))
            )
        assert session["status"] == "failed"
        assert session["error"] == job["error_message"]
        # The line was told to end the call and was never handed the talk.
        assert [reject["provider_session_id"] for reject in room.desk.pod.rejects] == [
            session["provider_session_id"]
        ]
        assert len(room.desk.pod.handoffs) == handoffs

    @pytest.mark.asyncio
    async def test_texts_that_grew_later_are_cut_and_the_job_says_so(self, room):
        row = await room.stored({"phases": True, **_receptionist_like("Short.")})
        made = await room.automation(
            expert="worker_base", voice_prompt=KNOWS + "F" * 20_000
        )
        assert made.status_code == 422  # the default expert has no voice
        made = await room.desk.client.post(
            "/api/automations",
            json={
                "name": "desk-cut",
                "project_id": room.desk.project,
                "trigger_type": "live",
                "expert": "worker_base",
                "expert_id": str(row["id"]),
                "prompt": "Answer",
                "primary_connector": "line",
                "job_shape": {
                    "execution": {
                        "connectors": {"line": {"ref": {"uid": await room.desk.line()}}}
                    },
                    "workspace": None,
                    "voice": _inline(_voice()),
                    "voice_prompt": KNOWS,
                },
            },
            headers=room.owner,
        )
        assert made.status_code == 201, made.text
        await room.db.update_expert(
            str(row["id"]),
            updated_by=room.desk.owner,
            config={
                "phases": True,
                **_receptionist_like("F" * (MAX_INSTRUCTION_CHARS + 500)),
            },
        )
        started = await room.desk.start(made.json()["id"])
        assert started.status_code == 201, started.text
        text = room.desk.pod.handoffs[-1]["accept"]["instructions"]
        # How the voice speaks and SRW's rules are never what is cut.
        assert CALM in text and LIVE_VOICE_RULES in text
        assert len(text) <= MAX_INSTRUCTION_CHARS
        [note] = await _notes(room, started)
        assert "left out" in note


async def _notes(room, started: httpx.Response) -> list[str]:
    context = (await room.db.get_job(started.json()["job_id"]))["context"]
    context = json.loads(context) if isinstance(context, str) else context
    return context["live_session"].get("notes") or []


class TestWhatAFormIsTold:
    """The computed fields of a live automation and of a talk."""

    async def _if_none(self, room, automation: dict) -> dict | None:
        read = await room.desk.client.get(
            f"/api/automations/{automation['id']}", headers=room.owner
        )
        assert read.status_code == 200, read.text
        return read.json()["voice_if_none"]

    @pytest.mark.asyncio
    async def test_which_voice_speaks_when_none_is_chosen_and_why(self, room):
        chosen = (await room.automation(voice=_inline(_voice()))).json()
        # Not the chosen one: what would speak without it.
        line = {
            "from": "line",
            # The label of the model's catalog row.
            "name": "Front desk voice",
            "model": VOICE,
            "problem": None,
        }
        assert chosen["voice_if_none"] == line
        assert await self._if_none(room, chosen) == line

        gpt = await room.automation(connector=await room.desk.line(GPT))
        assert await self._if_none(room, gpt.json()) == {
            "from": "line",
            "name": "marin",
            "model": GPT,
            "problem": None,
        }
        engine = {"model": SECOND, "voice": "de-7", "voice_label": "Anna, warm"}
        clerk = await room.stored(
            {"phases": True, **_receptionist_like("Pool: 9", engine=engine)}
        )
        own = await room.automation(expert="worker_base", expert_id=str(clerk["id"]))
        assert await self._if_none(room, own.json()) == {
            "from": "expert",
            "name": "Anna, warm",
            "model": SECOND,
            "problem": None,
        }
        await _catalog(room.desk, SECOND, enabled=False)
        broken = await self._if_none(room, own.json())
        assert (broken["from"], broken["name"]) == ("expert", None)
        assert f"{SECOND!r} is switched off" in broken["problem"]

    @pytest.mark.asyncio
    async def test_a_line_whose_own_model_is_off_speaks_with_nobody(self, room):
        """Every talk needs the line's own model, whichever voice it has. The
        form says what the start would."""
        plain = (await room.automation()).json()
        clerk = await room.stored(
            {"phases": True, **_receptionist_like("Pool: 9", engine={"model": SECOND})}
        )
        experts = await room.automation(
            expert="worker_base", expert_id=str(clerk["id"])
        )
        model = await room.db.find_model_by_model_id(VOICE)
        await room.db.update_model(str(model["id"]), enabled=False)
        for automation, speaks in ((plain, "line"), (experts.json(), "expert")):
            refused = await room.desk.start(automation["id"])
            assert refused.status_code == 409, refused.text
            assert await self._if_none(room, automation) == {
                "from": speaks,
                "name": None,
                "model": None,
                "problem": refused.json()["detail"]["message"],
            }
        assert f"{VOICE!r} is missing, switched off" in refused.text

    @pytest.mark.asyncio
    async def test_the_list_does_not_render_a_job_per_row(self, room):
        made = (await room.automation()).json()
        listed = await room.desk.client.get("/api/automations", headers=room.owner)
        [row] = [row for row in listed.json() if row["id"] == made["id"]]
        assert "live_start" in row and "voice_if_none" not in row

    @pytest.mark.asyncio
    async def test_a_talk_says_who_spoke_as_it_was_called_then(self, room):
        row = await room.stored(_voice(), display_name="Calm 3W")

        async def spoke(**body) -> dict:
            job = (await room.talk(**body)).id
            answer = await room.desk.client.get(
                f"/api/jobs/{job}/live-sessions", headers=room.owner
            )
            [session] = answer.json()["sessions"]
            assert "handoff" not in session
            return session["voice"]

        stored = await room.talk(voice=str(row["id"]))
        await room.db.update_expert(
            str(row["id"]), updated_by=room.desk.owner, display_name="Renamed"
        )
        answer = await room.desk.client.get(
            f"/api/jobs/{stored.id}/live-sessions", headers=room.owner
        )
        [session] = answer.json()["sessions"]
        assert session["voice"] == {"id": str(row["id"]), "name": "Calm 3W"}
        labelled = _voice(voice="de-7", voice_label="Anna, warm")
        assert await spoke(voice=_inline(labelled)) == {
            "id": None,
            "name": "Anna, warm",
        }
        assert await spoke() == {"id": None, "name": "Front desk voice"}


class TestAnExpertThatIsNotThere:
    """The automation's expert, and with it the voice of its jobs, is unknown:
    a name nobody has, a saved expert's id in the wrong field, or a bundled one
    that a later version no longer brings."""

    UNKNOWN = "clerk-of-yesterday"

    async def _gone(self, room, **shape) -> dict:
        """An automation whose expert existed when it was saved."""
        made = await room.automation(**shape)
        assert made.status_code == 201, made.text
        await room.db.execute(
            "UPDATE automations SET expert = $1, expert_id = NULL WHERE id = $2",
            self.UNKNOWN,
            UUID(made.json()["id"]),
        )
        return made.json()

    @pytest.mark.asyncio
    async def test_it_is_refused_when_it_is_saved(self, room):
        saved = await room.stored({"phases": True, **_receptionist_like("Pool: 9")})
        kept = (await room.automation()).json()
        for name in (self.UNKNOWN, str(saved["id"])):
            for shape in ({}, {"voice": _inline(_voice())}):
                refused = await room.automation(expert=name, **shape)
                assert refused.status_code == 422, refused.text
                assert refused.json()["detail"].startswith(f"Unknown expert {name!r}")
                assert "expert_id" in refused.json()["detail"]
            changed = await room.desk.client.patch(
                f"/api/automations/{kept['id']}",
                json={"expert": name},
                headers=room.owner,
            )
            assert changed.status_code == 422, changed.text
            assert f"Unknown expert {name!r}" in changed.text
        row = await room.db.get_automation(kept["id"])
        assert row["expert"] == "receptionist"

    @pytest.mark.asyncio
    async def test_reading_it_names_the_problem(self, room):
        gone = await self._gone(room)
        read = await room.desk.client.get(
            f"/api/automations/{gone['id']}", headers=room.owner
        )
        assert read.status_code == 200, read.text
        problem = read.json()["voice_if_none"]
        assert (problem["from"], problem["name"]) == ("expert", None)
        assert f"Unknown expert {self.UNKNOWN!r}" in problem["problem"]
        # It can still be switched off, renamed and given another expert.
        for change in ({"enabled": False}, {"name": "x"}, {"expert": "receptionist"}):
            changed = await room.desk.client.patch(
                f"/api/automations/{gone['id']}", json=change, headers=room.owner
            )
            assert changed.status_code == 200, changed.text

    @pytest.mark.asyncio
    async def test_a_shipped_expert_that_was_retired(self, room):
        made = (await room.automation()).json()
        retired = await room.db.fetchval(
            "INSERT INTO srw_resources(kind, scope_kind, scope_name, name, document, "
            "resolved, revision, deleted_at) VALUES('Expert', 'Catalog', 'shared', "
            "'receptionist', '{}', '{}', 'r1', now()) RETURNING id"
        )
        try:
            read = await room.desk.client.get(
                f"/api/automations/{made['id']}", headers=room.owner
            )
            refused = await room.desk.start(made["id"])
        finally:
            await room.db.execute("DELETE FROM srw_resources WHERE id = $1", retired)
        assert "is retired" in read.json()["voice_if_none"]["problem"]
        assert refused.json()["detail"]["code"] == "expert_unavailable"

    @pytest.mark.asyncio
    async def test_a_saved_expert_the_owner_may_no_longer_use(self, room):
        clerk = await room.stored(
            {"phases": True, **_receptionist_like("Pool: 9")},
            by=await room.desk.person(),
            is_global=True,
        )
        made = await room.automation(expert="worker_base", expert_id=str(clerk["id"]))
        assert made.json()["voice_if_none"]["problem"] is None
        await room.db.execute(
            "UPDATE experts SET is_global = false WHERE id = $1", clerk["id"]
        )
        read = await room.desk.client.get(
            f"/api/automations/{made.json()['id']}", headers=room.owner
        )
        assert read.status_code == 200, read.text
        problem = read.json()["voice_if_none"]
        assert (problem["from"], problem["name"]) == ("expert", None)
        assert "xpert" in problem["problem"]

    @pytest.mark.asyncio
    async def test_a_page_gets_the_reason_and_nothing_is_made(self, room):
        for shape in ({}, {"voice": _inline(_voice())}):
            gone = await self._gone(room, **shape)
            before = vars(await room.desk.made())
            refused = await room.desk.start(gone["id"])
            assert refused.status_code == 409, refused.text
            detail = refused.json()["detail"]
            assert detail["code"] == "expert_unavailable"
            assert f"Unknown expert {self.UNKNOWN!r}" in detail["message"]
            assert vars(await room.desk.made()) == before
        assert room.desk.gateway.creates == []

    @pytest.mark.asyncio
    async def test_a_call_ends_with_the_reason(self, room):
        gone = await self._gone(room)
        await room.ring(gone)
        automation = await room.db.get_automation(gone["id"])
        status = automation["last_status"]
        assert status.startswith(f"refused: Unknown expert {self.UNKNOWN!r}")
        session = await room.db.fetchrow(
            "SELECT status, error FROM live_sessions WHERE connector_id = $1::uuid",
            str(gone["trigger_connector_id"]),
        )
        assert session["status"] == "failed"
        assert f"Unknown expert {self.UNKNOWN!r}" in session["error"]
        assert len(room.desk.pod.rejects) == 1

    @pytest.mark.asyncio
    async def test_a_job_that_names_it_is_refused_without_a_path(self, room):
        refused = await room.desk.client.post(
            "/api/jobs",
            json={"description": "x", "config_name": self.UNKNOWN},
            headers=room.owner,
        )
        assert refused.status_code == 400, refused.text
        detail = refused.json()["detail"]
        assert detail.startswith(f"Unknown expert {self.UNKNOWN!r}")
        assert ".yaml" not in detail


class TestAnotherVersionOfGptLive:
    """OpenAI has fixed a call's model before SRW gets the call: the line's
    speaks, whatever the voice names, and that is said."""

    async def _line_and_voice(self, room, *, elsewhere: bool = False) -> tuple:
        gpt = await room.db.find_model_by_model_id(GPT)
        await _catalog(
            room.desk,
            OTHER_GPT,
            endpoint=await _elsewhere(room.desk) if elsewhere else gpt["provider_ref"],
        )
        row = await room.stored(_voice(model=OTHER_GPT), display_name="Night 6P")
        return await room.desk.line(GPT), str(row["id"])

    @pytest.mark.asyncio
    async def test_a_calls_job_says_who_speaks(self, room):
        line, voice = await self._line_and_voice(room)
        answer = await room.ask(connector=line, voice=voice)
        assert answer.status_code == 200, answer.text
        [warning] = answer.json()["voice_warnings"]
        assert "'Night 6P'" in warning
        assert warning.index(repr(OTHER_GPT)) < warning.index(repr(GPT))
        job = SimpleNamespace(json=lambda: {"job_id": answer.json()["id"]})
        assert await _notes(room, job) == [warning]
        assert room.desk.pod.handoffs[-1]["model"] == GPT
        told = await room.desk.client.get(
            f"/api/jobs/{answer.json()['id']}/live-sessions", headers=room.owner
        )
        [session] = told.json()["sessions"]
        assert session["model"] == GPT

        same = await room.ask(connector=line, voice=_inline(_voice(model=GPT)))
        assert same.status_code == 200 and "voice_warnings" not in same.json()
        job = SimpleNamespace(json=lambda: {"job_id": same.json()["id"]})
        assert await _notes(room, job) == []

    @pytest.mark.parametrize("elsewhere", [False, True])
    @pytest.mark.asyncio
    async def test_a_save_and_a_read_of_an_automation_say_it(self, room, elsewhere):
        line, voice = await self._line_and_voice(room, elsewhere=elsewhere)
        made = await room.automation(connector=line, voice=voice)
        assert made.status_code == 201, made.text
        at = f"/api/automations/{made.json()['id']}"
        read = await room.desk.client.get(at, headers=room.owner)
        for answer in (made.json(), read.json()):
            call, *page = answer["voice_warnings"]
            assert "'Night 6P'" in call and repr(GPT) in call
            # What the start of a talk from a page would answer.
            assert len(page) == elsewhere
            assert all("'elsewhere-" in text for text in page)
        for model, own_line in ((GPT, await room.desk.line(GPT)), (SECOND, None)):
            fits = await room.automation(
                connector=own_line, voice=_inline(_voice(model=model))
            )
            assert fits.status_code == 201, fits.text
            assert "voice_warnings" not in fits.json()

    @pytest.mark.asyncio
    async def test_a_call_that_an_automation_takes_leaves_it_in_its_job(self, room):
        line, voice = await self._line_and_voice(room)
        made = (await room.automation(connector=line, voice=voice)).json()
        await room.ring(made)
        async with room.db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT s.model, s.job_id FROM live_sessions s WHERE connector_id = $1",
                UUID(line),
            )
        assert row["model"] == GPT
        job = SimpleNamespace(json=lambda: {"job_id": str(row["job_id"])})
        [note] = await _notes(room, job)
        assert repr(OTHER_GPT) in note


class TestAPageStartsATalk:
    """``POST /api/automations/{id}/live-sessions`` with a job's own voice."""

    async def _refused(self, room, automation: dict) -> str:
        """Why the page got no talk; nothing was made and no place was asked for."""
        before = vars(await room.desk.made())
        refused = await room.desk.start(automation["id"])
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["code"] == "voice_refused"
        assert vars(await room.desk.made()) == before
        assert room.desk.gateway.creates == [] and room.desk.pod.rejects == []
        return refused.json()["detail"]["message"]

    @pytest.mark.asyncio
    async def test_the_place_is_taken_at_the_jobs_voice(self, room):
        """The line's own voice is in use and the job's is free, and the other
        way round."""
        own = (await room.automation(voice=_inline(_voice()))).json()
        plain = (await room.automation()).json()
        room.desk.gateway.full = {VOICE}
        started = await room.desk.start(own["id"])
        assert started.status_code == 201, started.text
        [create] = room.desk.gateway.creates
        assert create["model"] == room.desk.pod.handoffs[-1]["model"] == SECOND
        busy = await room.desk.start(plain["id"])
        assert busy.json()["detail"]["code"] == "busy"

        room.desk.gateway.full = {SECOND}
        busy = await room.desk.start(own["id"])
        assert (busy.status_code, busy.json()["detail"]["code"]) == (409, "busy")
        assert (await room.desk.start(plain["id"])).status_code == 201

    @pytest.mark.asyncio
    async def test_a_voice_that_cannot_run_is_refused_before_a_job(self, room):
        row = await room.stored(_voice())
        named = (await room.automation(voice=str(row["id"]))).json()
        clerk = await room.stored(
            {"phases": True, **_receptionist_like("Pool: 9", engine={"model": SECOND})}
        )
        experts = await room.automation(
            expert="worker_base", expert_id=str(clerk["id"])
        )
        assert experts.status_code == 201, experts.text
        await _catalog(room.desk, SECOND, enabled=False)
        for automation, name in (
            (named, row["display_name"]),
            (experts.json(), "The voice of this job's expert"),
        ):
            message = await self._refused(room, automation)
            assert name in message and f"{SECOND!r} is switched off" in message

        await _catalog(room.desk, SECOND)
        await room.db.execute(
            "UPDATE experts SET owner_id = $1 WHERE id = $2",
            UUID(await room.desk.person()),
            row["id"],
        )
        assert MISSING in await self._refused(room, named)

    @pytest.mark.asyncio
    async def test_one_that_breaks_while_the_talk_starts_leaves_no_job_either(
        self, room, monkeypatch
    ):
        """The job's admission asks again, and knows that a page waits."""
        named = (await room.automation(voice=_inline(_voice()))).json()
        monkeypatch.setattr(start, "voice_of", AsyncMock(return_value=None))
        await _catalog(room.desk, SECOND, enabled=False)
        refused = await room.desk.start(named["id"])
        assert refused.status_code == 422, refused.text
        assert "is switched off" in refused.text
        assert (await room.desk.made()).jobs == 0
        assert len(room.desk.pod.rejects) == 1

    @pytest.mark.asyncio
    async def test_a_briefing_takes_its_room_from_the_facts(self, room):
        """Texts that fitted when the automation was saved never refuse a talk
        for what the page adds; the order of the parts stays."""
        long = _receptionist_like("F" * 44_000)
        row = await room.stored({"phases": True, **long})
        made = await room.automation(
            expert="worker_base", expert_id=str(row["id"]), voice=_inline(_voice())
        )
        assert made.status_code == 201, made.text
        briefing = f"{KNOWS}\n" + "b" * (MAX_BRIEFING_CHARS - len(KNOWS) - 1)
        started = await room.desk.start(made.json()["id"], briefing=briefing)
        assert started.status_code == 201, started.text
        text = room.desk.pod.handoffs[-1]["accept"]["instructions"]
        places = [
            text.index(part)
            for part in ("## Facts", CALM, LIVE_VOICE_RULES, KNOWS, "## Date and time")
        ]
        assert places == sorted(places)
        assert "b" * (MAX_BRIEFING_CHARS - len(KNOWS) - 1) in text
        assert len(text) <= MAX_INSTRUCTION_CHARS
        [note] = await _notes(room, started)
        assert "left out" in note


def host_manifests(desk, monkeypatch) -> None:  # noqa: F811
    """A manifest's Job runs on Kubernetes; nothing here starts one."""
    monkeypatch.setattr(
        catalogue_composition,
        "manifest_execution_service",
        lambda resources: ManifestExecutionService(
            desk.db,
            runtime=MagicMock(),
            namespace="srw",
            srw_image="ghcr.io/srw/agent:1",
            connector_drivers=resources.connector_drivers,
            authorize_datasources=catalogue_composition.bound(
                authorize_thread_datasource_selection,
                thread_datasource_authorization_dependencies,
                resources,
            ),
        ),
    )
    monkeypatch.setattr(
        pods,
        "LivePodClient",
        lambda store: LivePodClient(store, transport=httpx.MockTransport(desk.pod)),
    )


def manifest_job(
    desk,  # noqa: F811
    voice: dict | None,
    session: str | None = None,
    **execution,
) -> dict:
    """A live Job at the desk, on a session that rings."""
    return {
        "apiVersion": "srw/v1alpha1",
        "kind": "Job",
        "metadata": {
            "name": f"call-{uuid4().hex[:8]}",
            "scope": {"kind": "Account", "name": desk.owner},
        },
        "spec": {
            "liveSession": True,
            "task": {"text": "Answer at the desk"},
            "completion": {"mode": "Reported"},
            "timeoutSeconds": 900,
            "execution": {
                "expert": _inline({"phases": True, **_receptionist_like("Pool: 9")}),
                "connectors": {
                    "line": {
                        "inline": {
                            "driver": "srw.datasource/v1",
                            "config": {"datasourceId": desk.connector},
                        }
                    }
                },
                "session": {"connector": "line", "id": session or f"rtc_{uuid4().hex}"},
                **({"voice": voice} if voice else {}),
                **execution,
            },
        },
    }


class TestTheVoiceOfAManifestJob:
    @pytest.fixture(autouse=True)
    def hosted(self, desk, monkeypatch):  # noqa: F811
        host_manifests(desk, monkeypatch)

    async def _apply(self, room, job: dict) -> httpx.Response:
        return await room.desk.client.post(
            "/api/manifests/apply",
            json={"source": json.dumps(job), "format": "json"},
            headers=room.owner,
        )

    @pytest.mark.asyncio
    async def test_inline_and_by_reference_speak_the_same(self, room):
        row = await room.stored(_voice(voice="de-7"))
        texts = []
        for voice in ({"ref": {"name": row["name"]}}, _inline(_voice(voice="de-7"))):
            made = await self._apply(
                room, manifest_job(room.desk, voice, voicePrompt=KNOWS)
            )
            assert made.status_code == 200, made.text
            handoff = room.desk.pod.handoffs[-1]
            assert handoff["model"] == SECOND
            assert handoff["accept"]["voice"] == "de-7"
            texts.append(handoff["accept"]["instructions"].split("## Date and time")[0])
        assert texts[0] == texts[1]
        assert KNOWS in texts[0] and CALM in texts[0]

    @pytest.mark.asyncio
    async def test_one_of_three_models_is_checked_like_everywhere(self, room):
        """What it says of its models is what a save and a job request say."""
        voice = _inline(
            {
                "driver": "live",
                "live": {
                    "engine": {
                        "stt": {"model": "hears-nowhere"},
                        "llm": {"model": "gemma-4-12b-it"},
                        "tts": {"model": "speaks", "voice": "alma-7"},
                    }
                },
            }
        )
        refused = await self._apply(room, manifest_job(room.desk, voice))
        assert refused.status_code == 422, refused.text
        assert "hears-nowhere" in refused.text
        assert not room.desk.pod.handoffs

    @pytest.mark.asyncio
    async def test_without_one_the_installations_primary_voice_speaks(self, room):
        await room.db.set_default_llm_model("live_voice", SECOND)
        try:
            made = await self._apply(room, manifest_job(room.desk, None))
        finally:
            await room.db.set_default_llm_model("live_voice", None)
        assert made.status_code == 200, made.text
        assert room.desk.pod.handoffs[-1]["model"] == SECOND

    @pytest.mark.asyncio
    async def test_a_strangers_voice_is_refused_by_name(self, room):
        row = await room.stored(_voice(), by=await room.desk.person())
        refused = await self._apply(
            room, manifest_job(room.desk, {"ref": {"name": row["name"]}})
        )
        assert refused.status_code == 422, refused.text
        assert row["name"] in refused.text and MISSING in refused.text


class TestAVoiceIsNoExpert:
    @pytest.mark.asyncio
    async def test_a_job_a_chat_an_automation_and_a_default_refuse_it(self, room):
        row = await room.stored(_voice(), is_global=True)
        expert_id = str(row["id"])
        client, owner = room.desk.client, room.owner
        admin = await room.desk.token(await room.desk.person(admin=True), "admin")
        scheduled = {
            "name": "nightly",
            "trigger_type": "manual",
            "expert": "worker_base",
            "expert_id": expert_id,
            "prompt": "x",
        }
        default = {"expert_id": expert_id}
        project = f"/api/projects/{room.desk.project}/expert-defaults/worker"
        for method, path, body, who in (
            ("POST", "/api/jobs", {"description": "x", "expert_id": expert_id}, owner),
            ("POST", "/api/persistent/threads", {"title": "x", **default}, owner),
            ("POST", "/api/automations", scheduled, owner),
            ("PUT", "/api/expert-defaults/worker", default, owner),
            ("PUT", project, default, owner),
            ("PUT", "/api/admin/expert-defaults/worker", default, admin),
        ):
            refused = await client.request(method, path, json=body, headers=who)
            assert refused.status_code in (400, 422), (path, refused.text)
            assert "this is a voice; choose it under Voice" in refused.text, path

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("config", "words"),
        [
            (_voice(), "this is a voice; choose it under Voice"),
            ({"driver": "banana"}, "'banana' is not a driver"),
            (_receptionist_like("F" * MAX_INSTRUCTION_CHARS, prompt=CALM), "too long"),
        ],
    )
    async def test_an_inline_expert_is_checked_like_a_saved_one(
        self, room, config, words
    ):
        for path, body in (
            ("/api/jobs", {"description": "x", "expert": _inline(config)}),
            ("/api/persistent/threads", {"title": "x", "expert": _inline(config)}),
        ):
            refused = await room.desk.client.post(path, json=body, headers=room.owner)
            assert refused.status_code == 422, (path, refused.text)
            assert words in refused.text, path

    @pytest.mark.asyncio
    async def test_a_project_manifest_refuses_it_as_its_default(self, room):
        project = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Project",
            "metadata": {"name": f"hall-{uuid4().hex[:8]}"},
            "spec": {
                "resources": {"experts": {"voice": _inline(_voice())}},
                "defaults": {"expert": "voice"},
            },
        }
        refused = await room.desk.client.post(
            "/api/manifests/apply",
            json={"source": json.dumps(project), "format": "json"},
            headers=room.owner,
        )
        assert refused.status_code == 422, refused.text
        assert "this is a voice; choose it under Voice" in refused.text


def _body(config: dict, **over) -> dict:
    return {
        "name": f"saved-{uuid4().hex[:8]}",
        "display_name": "Saved",
        "expert_type": "worker",
        "config": config,
        **over,
    }


class TestAVoiceIsSaved:
    async def _save(self, room, config: dict, **over) -> httpx.Response:
        return await room.desk.client.post(
            "/api/experts", json=_body(config, **over), headers=room.owner
        )

    async def _apply(self, room, config: dict, name: str = "hall") -> httpx.Response:
        document = {
            "apiVersion": "srw/v1alpha1",
            "kind": "Expert",
            "metadata": {"name": name},
            "spec": _inline(config)["inline"],
        }
        return await room.desk.client.post(
            "/api/manifests/apply",
            json={"source": json.dumps(document), "format": "json"},
            headers=room.owner,
        )

    @pytest.mark.asyncio
    async def test_it_has_no_base_and_its_view_shows_no_tools(self, room):
        saved = await self._save(room, _voice(voice="de-7", voice_label="Anna, warm"))
        assert saved.status_code == 200, saved.text
        expert_id = saved.json()["id"]
        row = await room.db.get_expert_by_id(expert_id)
        assert row["config"] == _voice(voice="de-7", voice_label="Anna, warm")
        assert row["harness_config_name"] is None
        detail = await room.desk.client.get(
            f"/api/experts/{expert_id}", headers=room.owner
        )
        assert detail.json()["driver"] == "live"
        assert detail.json()["config"] == row["config"]
        assert detail.json()["effective_models"] is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("config", "words"),
        [
            ({"driver": "banana"}, "'banana' is not a driver"),
            ({"driver": "live"}, "needs its live block"),
            (
                _voice() | {"tools": {"shell": ["run_command"]}},
                "tools: a voice holds only",
            ),
            (_voice(prompt="P" * MAX_INSTRUCTION_CHARS), "characters too long"),
            (_voice(model="nobody-has-it"), "'nobody-has-it' does not exist"),
            (
                {
                    "driver": "live",
                    "live": {"engine": {"stt": {}, "llm": {}, "tts": {}}},
                },
                "live.engine.stt.model: is missing",
            ),
            (
                {
                    "driver": "live",
                    "live": {"engine": {"model": SECOND}, "facts": "Pool: 9"},
                },
                "voice_prompt",
            ),
            (
                {
                    "subagents": {
                        "roster": {
                            "voice": {
                                "driver": "live",
                                "live": {
                                    "facts": "F" * MAX_INSTRUCTION_CHARS,
                                    "engine": {"model": SECOND},
                                    "prompt": CALM,
                                },
                            }
                        }
                    }
                },
                "characters too long",
            ),
            (
                {
                    "subagents": {
                        "roster": {
                            "voice": {
                                "driver": "live",
                                "live": {"engine": {"model": "gone-7"}},
                            }
                        }
                    }
                },
                "subagents.roster.voice",
            ),
        ],
    )
    async def test_rest_and_a_manifest_refuse_the_same(self, room, config, words):
        for refused in (
            await self._save(room, config),
            await self._apply(room, config),
        ):
            assert refused.status_code == 422, refused.text
            assert words in refused.text

    @pytest.mark.asyncio
    async def test_a_model_that_is_not_open_to_its_author(self, room):
        model = await room.db.find_model_by_model_id(SECOND)
        await room.db.update_model(str(model["id"]), access="restricted")
        for refused in (
            await self._save(room, _voice()),
            await self._apply(room, _voice()),
        ):
            assert refused.status_code == 422, refused.text
            assert SECOND in refused.text and "not available to you" in refused.text

    @pytest.mark.asyncio
    async def test_an_edit_and_a_copy_are_checked(self, room):
        row = await room.stored(_voice())
        path = f"/api/experts/{row['id']}"
        owner, client = room.owner, room.desk.client
        greeting = _voice()
        greeting["live"]["greeting"] = "Hello."
        refused = await client.put(path, json={"config": greeting}, headers=owner)
        assert refused.status_code == 422 and "names who answers" in refused.text
        refused = await client.put(
            path, json={"prompts": {"persona": "You are a clerk."}}, headers=owner
        )
        assert refused.status_code == 422 and "a voice has no prompts" in refused.text
        copied = await client.post(f"{path}/duplicate", headers=owner)
        assert copied.status_code == 200, copied.text
        assert copied.json()["config"] == _voice()
        await _catalog(room.desk, SECOND, enabled=False)
        refused = await client.post(f"{path}/duplicate", headers=owner)
        assert refused.status_code == 422 and "switched off" in refused.text

    @pytest.mark.asyncio
    async def test_apply_export_and_apply_again(self, room):
        config = _voice(voice="de-7")
        applied = await self._apply(room, config, name="evening")
        assert applied.status_code == 200, applied.text
        [resource] = applied.json()["resources"]
        stored = await room.desk.client.get(
            f"/api/resources/{resource['uid']}", headers=room.owner
        )
        assert stored.status_code == 200, stored.text
        exported = await room.desk.client.post(
            "/api/manifests/export",
            json={"source": json.dumps(stored.json()["resource"]), "format": "json"},
            headers=room.owner,
        )
        assert exported.status_code == 200, exported.text
        text = exported.json()["source"]
        again = await room.desk.client.post(
            "/api/manifests/apply", json={"source": text}, headers=room.owner
        )
        assert again.status_code == 200, again.text
        assert "config_name" not in text and CALM in text
        # The name in the manifest is the one a job says.
        talk = await room.talk(voice="evening")
        assert talk.live["engine"] == config["live"]["engine"]


class TestTheLists:
    async def _names(self, room, path: str) -> set[str]:
        listed = await room.desk.client.get(path, headers=room.owner)
        assert listed.status_code == 200, listed.text
        return {row["name"]: row for row in listed.json()}

    @pytest.mark.asyncio
    async def test_a_voice_stands_only_in_the_list_of_voices(self, room):
        voice = await room.stored(_voice(), tags=["worker", "session", "subagent"])
        other = await room.stored({"phases": True})
        for query in ("", "?type=worker", "?type=session", "?type=subagent"):
            rows = await self._names(room, f"/api/experts{query}")
            assert voice["name"] not in rows, query
            assert {row["driver"] for row in rows.values()} <= {None}
        rows = await self._names(room, "/api/experts")
        assert other["name"] in rows
        rows = await self._names(room, "/api/experts?driver=live")
        assert {row["driver"] for row in rows.values()} == {"live"}
        assert rows[voice["name"]]["engine"] == {"model": SECOND}
        stored = await room.db.get_expert_by_id(str(voice["id"]))
        scope = stored["manifest"]["metadata"]["scope"]
        assert rows[voice["name"]]["scope"] == scope and scope["kind"] == "Account"
        assert "scope" not in (await self._names(room, "/api/experts"))[other["name"]]
        refused = await room.desk.client.get(
            "/api/experts?driver=banana", headers=room.owner
        )
        assert refused.status_code == 422

    @pytest.mark.asyncio
    async def test_a_projects_list_too(self, room):
        voice = await room.stored(_voice())
        await room.db.execute(
            "INSERT INTO project_experts(project_id, expert_id) VALUES($1, $2)",
            UUID(room.desk.project),
            voice["id"],
        )
        path = f"/api/projects/{room.desk.project}/experts"
        assert await self._names(room, path) == {}
        assert set(await self._names(room, f"{path}?driver=live")) == {voice["name"]}


class TestWhatUsesAVoice:
    @pytest.mark.asyncio
    async def test_a_deletion_names_the_automations_and_the_experts(self, room):
        voice = await room.stored(_voice())
        path = f"/api/experts/{voice['id']}"
        automation = (await room.automation(voice=str(voice["id"]))).json()
        reception = await room.stored(
            {"subagents": {"roster": {"voice": {"$ref": str(voice["id"])}}}},
            display_name="Front desk 5J",
        )
        refused = await room.desk.client.delete(path, headers=room.owner)
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["blockers"] == [
            {"type": "automation", "id": automation["id"], "label": automation["name"]},
            {"type": "expert", "id": str(reception["id"]), "label": "Front desk 5J"},
        ]
        # The same is said before somebody tries, to those who may delete it, and
        # to who deletes the resource it is.
        blockers = refused.json()["detail"]["blockers"]
        shown = await room.desk.client.get(path, headers=room.owner)
        assert shown.json()["uses"] == blockers
        row = await room.db.get_expert_by_id(str(voice["id"]))
        resource = f"/api/resources/{row['manifest_uid']}"
        stored = await room.desk.client.get(resource, headers=room.owner)
        version = stored.json()["resourceVersion"]
        refused = await room.desk.client.delete(
            f"{resource}?expected_version={version}", headers=room.owner
        )
        assert refused.status_code == 409, refused.text
        assert refused.json()["detail"]["blockers"] == blockers
        assert "before deleting this resource" in refused.json()["detail"]["message"]
        await room.db.execute(
            "UPDATE experts SET owner_id = $1, is_global = true WHERE id = $2",
            UUID(await room.desk.person()),
            voice["id"],
        )
        shown = await room.desk.client.get(path, headers=room.owner)
        assert shown.status_code == 200 and "uses" not in shown.json()
        await room.db.execute(
            "UPDATE experts SET owner_id = $1, is_global = false WHERE id = $2",
            UUID(room.desk.owner),
            voice["id"],
        )
        # Nor may it turn into an ordinary expert under them.
        refused = await room.desk.client.put(
            path, json={"config": {"phases": True}}, headers=room.owner
        )
        assert refused.status_code == 409 and automation["name"] in refused.text
        await room.db.delete_automation(automation["id"])
        await room.db.delete_expert(str(reception["id"]))
        gone = await room.desk.client.delete(path, headers=room.owner)
        assert gone.status_code == 200, gone.text

    @pytest.mark.asyncio
    async def test_an_expert_in_use_does_not_become_a_voice(self, room):
        row = await room.stored({"phases": True, **_receptionist_like("Pool: 9")})
        made = await room.desk.client.post(
            "/api/automations",
            json={
                "name": "nightly 8L",
                "trigger_type": "manual",
                "expert": "worker_base",
                "expert_id": str(row["id"]),
                "prompt": "x",
            },
            headers=room.owner,
        )
        assert made.status_code == 201, made.text
        refused = await room.desk.client.put(
            f"/api/experts/{row['id']}", json={"config": _voice()}, headers=room.owner
        )
        assert refused.status_code == 409 and "nightly 8L" in refused.text

    @pytest.mark.asyncio
    async def test_switching_a_model_off_or_deleting_it_names_what_speaks_with_it(
        self, room
    ):
        admin = await room.desk.token(await room.desk.person(admin=True), "admin")
        await room.stored(_voice(), display_name="Calm 3W")
        await room.automation(voice=_inline(_voice()))
        model = await room.db.find_model_by_model_id(SECOND)
        path = f"/api/admin/providers/models/{model['id']}"
        renamed = await room.desk.client.patch(
            path, json={"display_label": "New"}, headers=admin
        )
        assert renamed.status_code == 200 and "warning" not in renamed.json()
        for answer in (
            await room.desk.client.patch(path, json={"enabled": False}, headers=admin),
            await room.desk.client.delete(path, headers=admin),
        ):
            assert answer.status_code == 200, answer.text
            assert "Calm 3W (voice)" in answer.json()["warning"]
            assert "(automation)" in answer.json()["warning"]

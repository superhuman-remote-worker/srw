"""A session's personal memory grant and the agent's routes (WP2).

personal_memory.md §4.2, §4.10, §4.11:

* The grant is decided once, from the database alone, and stored; a later
  pause, project switch or installation switch does not change it.
* Who gets it: a human session, with the installation's switch on, the user
  not paused, eligible, in a project whose switch is on. Past-session search
  only needs a human session, the switch and no pause.
* Every read and save of a running session checks the switches again and is
  refused with the reason.
* The agent routes take the user and the session from the runtime-actor
  credential; the shared internal key alone, or a non-human caller, is
  refused.
"""

from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, HTTPException
from fastapi.testclient import TestClient

import shared.personal_memory as lines
from orchestrator.routers import session_runtime_memory as routes
from orchestrator.services import personal_memory as pm
from orchestrator.services import runtime_actor as runtime_actor_module
from tests._forge_fake import ForgeFake
from tests.test_personal_memory_service import PROJECT, USER, VAULT, Store

THREAD = "55555555-5555-5555-5555-555555555555"


class GrantStore(Store):
    """The service's store with grants, switches and message seqs."""

    def __init__(self) -> None:
        super().__init__()
        self.grants: dict[str, tuple[bool, bool]] = {}
        self.switches: dict[str, bool] = {PROJECT: True}
        self.seq = 41
        self.decisions = 0
        self.memory_id = None

    async def get_thread(self, thread_id):
        return {
            "id": thread_id,
            "user_id": USER,
            "metadata": {},
            "memory_id": self.memory_id,
        }

    async def get_session_memory_grant(self, thread_id):
        return self.grants.get(thread_id)

    async def store_session_memory_grant(self, thread_id, memory, past_sessions):
        self.decisions += 1
        self.grants.setdefault(thread_id, (memory, past_sessions))
        return self.grants[thread_id]

    async def project_personal_memory_switches(self, project_ids):
        return {p: self.switches[p] for p in project_ids if p in self.switches}

    async def newest_human_message_seq(self, thread_id):
        return self.seq


class _NoForge:
    """The grant must never ask the forge."""

    is_initialized = True

    def __getattr__(self, name):
        raise AssertionError(f"the grant called the forge ({name})")


@pytest.fixture
def world():
    store = GrantStore()
    forge = ForgeFake()
    forge.add_repo(VAULT)
    state = SimpleNamespace(enabled=True)
    deps = pm.PersonalMemoryDependencies(
        store=store,
        forge=forge,
        enabled=lambda: state.enabled,
        today=lambda: date(2026, 11, 23),
        sleep=AsyncMock(),
    )
    return SimpleNamespace(store=store, forge=forge, deps=deps, state=state)


def _thread(kind="session"):
    return {"id": THREAD, "user_id": USER, "kind": kind}


async def _grant(world, *, caller="human", projects=(PROJECT,), thread=None):
    deps = pm.PersonalMemoryDependencies(
        store=world.store, forge=_NoForge(), enabled=world.deps.enabled
    )
    return await pm.session_grant(
        thread or _thread(), caller_kind=caller, project_ids=list(projects), deps=deps
    )


class TestTheGrant:
    @pytest.mark.asyncio
    async def test_a_human_session_of_an_eligible_user_gets_both(self, world):
        assert await _grant(world) == {"memory": True, "past_sessions": True}
        assert world.store.grants[THREAD] == (True, True)

    @pytest.mark.asyncio
    async def test_it_is_decided_once_and_later_switches_do_not_change_it(self, world):
        assert (await _grant(world))["memory"] is True
        world.state.enabled = False
        world.store.switches[PROJECT] = False
        await world.store.set_memory_paused(USER, True)
        assert await _grant(world) == {"memory": True, "past_sessions": True}
        assert world.store.decisions == 1, "a later attach reads, never decides"

    @pytest.mark.asyncio
    async def test_a_session_started_without_the_persons_notes_has_none(self, world):
        thread = {**_thread(), "metadata": {"personal_memory": False}}
        nothing = {"memory": False, "past_sessions": False}
        assert await _grant(world, thread=thread) == nothing
        assert await _grant(world) == nothing, "and it stays that way"

    @pytest.mark.parametrize("caller", ["officer", "conference", "worker", None])
    @pytest.mark.asyncio
    async def test_only_a_human_caller_gets_anything(self, world, caller):
        assert await _grant(world, caller=caller) == {
            "memory": False,
            "past_sessions": False,
        }

    @pytest.mark.asyncio
    async def test_a_subagent_thread_gets_nothing(self, world):
        assert await _grant(world, thread=_thread("subagent")) == {
            "memory": False,
            "past_sessions": False,
        }

    @pytest.mark.asyncio
    async def test_the_installation_switch_and_the_pause_turn_both_off(self, world):
        world.state.enabled = False
        assert await _grant(world) == {"memory": False, "past_sessions": False}

    @pytest.mark.asyncio
    async def test_a_paused_user_gets_neither(self, world):
        await world.store.set_memory_paused(USER, True)
        assert await _grant(world) == {"memory": False, "past_sessions": False}

    @pytest.mark.asyncio
    async def test_an_ineligible_user_keeps_past_session_search(self, world):
        world.store.eligibility.update(members=2)
        assert await _grant(world) == {"memory": False, "past_sessions": True}

    @pytest.mark.asyncio
    async def test_a_project_switched_off_keeps_past_session_search(self, world):
        world.store.switches[PROJECT] = False
        assert await _grant(world) == {"memory": False, "past_sessions": True}

    @pytest.mark.asyncio
    async def test_no_project_has_no_switch_and_several_need_all_on(self, world):
        assert (await _grant(world, projects=()))["memory"] is True
        world.store.grants.clear()
        world.store.switches["other"] = False
        assert (await _grant(world, projects=(PROJECT, "other")))["memory"] is False


class TestRunningSessionChecks:
    CALLER = pm.SessionCaller(user_id=USER, thread_id=THREAD, project_id=PROJECT)

    @pytest.mark.asyncio
    async def test_each_switch_reaches_a_running_session(self, world):
        await _grant(world)
        assert await pm.session_refusal(self.CALLER, world.deps) is None

        await world.store.set_memory_paused(USER, True)
        assert await pm.session_refusal(self.CALLER, world.deps) == lines.USER_PAUSED
        await world.store.set_memory_paused(USER, False)

        world.store.switches[PROJECT] = False
        assert await pm.session_refusal(self.CALLER, world.deps) == (
            lines.PROJECT_SWITCHED_OFF
        )
        world.store.switches[PROJECT] = True

        world.state.enabled = False
        assert await pm.session_refusal(self.CALLER, world.deps) == lines.NOT_AVAILABLE

    @pytest.mark.asyncio
    async def test_a_session_without_the_grant_is_refused(self, world):
        world.store.grants[THREAD] = (False, True)
        assert await pm.session_refusal(self.CALLER, world.deps) == lines.NOT_AVAILABLE
        world.store.grants.clear()
        assert await pm.session_refusal(self.CALLER, world.deps) == lines.NOT_AVAILABLE


def _actor(**overrides):
    return SimpleNamespace(
        user_id=USER,
        thread_id=THREAD,
        project_id=PROJECT,
        caller_kind="human",
        **overrides,
    )


def _client(world, *, authorize=None, internal=None):
    deps = routes.SessionRuntimeMemoryDependencies(
        store=world.store,
        memory=world.deps,
        authorize=authorize or AsyncMock(return_value=_actor()),
        require_internal_service=internal or AsyncMock(),
    )
    app = FastAPI()
    app.include_router(routes.router)
    app.state.session_runtime_memory_dependencies_factory = lambda: deps
    return TestClient(app), deps


ADD = {"operations": [{"op": "add", "text": "Uses pnpm"}]}


class TestAgentRoutes:
    @pytest.mark.asyncio
    async def test_a_session_with_a_picked_memory_reads_but_never_writes_the_own(
        self, world
    ):
        """An agent of the version before still calls this route, and takes
        the user's own notes for the ones it writes."""
        await _grant(world)
        world.store.memory_id = "somebody"
        client, _deps = _client(world)
        assert client.get("/api/session-runtime/personal-memory").json()["granted"]
        body = client.post(
            "/api/session-runtime/personal-memory/edits", json=ADD
        ).json()
        assert not body["saved"] and "read-only" in body["text"]
        assert world.forge.commit_calls == []

    @pytest.mark.asyncio
    async def test_a_save_commits_as_the_agent_with_session_and_seq(self, world):
        await _grant(world)
        client, _deps = _client(world)

        body = client.post(
            "/api/session-runtime/personal-memory/edits", json=ADD
        ).json()

        assert body["saved"] is True and body["text"].startswith("Saved.")
        assert world.forge.log(VAULT, pm.MEMORY_PATH)[0] == (
            f"memory: agent add\n\nSession: {THREAD}\nSeq: 41"
        )
        read = client.get("/api/session-runtime/personal-memory").json()
        assert read["granted"] is True and "Uses pnpm" in read["content"]

    @pytest.mark.asyncio
    async def test_saves_are_refused_with_the_reason_after_a_switch(self, world):
        await _grant(world)
        client, _deps = _client(world)
        await world.store.set_memory_paused(USER, True)
        body = client.post(
            "/api/session-runtime/personal-memory/edits", json=ADD
        ).json()
        assert body == {"saved": False, "text": lines.USER_PAUSED}
        read = client.get("/api/session-runtime/personal-memory").json()
        assert read["granted"] is False and read["content"] == ""
        assert world.forge.commit_calls == []

    @pytest.mark.asyncio
    async def test_an_edit_that_does_not_apply_returns_its_text(self, world):
        await _grant(world)
        client, _deps = _client(world)
        body = client.post(
            "/api/session-runtime/personal-memory/edits",
            json={"operations": [{"op": "remove", "line": "coffee"}]},
        ).json()
        assert body["saved"] is False and body["case"] == "no_match"

    @pytest.mark.asyncio
    async def test_a_forge_that_does_not_answer_is_not_saved(self, world):
        await _grant(world)
        client, _deps = _client(world)
        world.forge.down = True
        body = client.post(
            "/api/session-runtime/personal-memory/edits", json=ADD
        ).json()
        assert body == {"saved": False, "text": lines.VAULT_UNREACHABLE}

    def test_the_internal_key_gate_runs_first(self, world):
        internal = AsyncMock(side_effect=HTTPException(401, "Invalid internal key"))
        authorize = AsyncMock()
        client, _deps = _client(world, authorize=authorize, internal=internal)
        assert client.get("/api/session-runtime/personal-memory").status_code == 401
        authorize.assert_not_awaited()

    def test_a_refused_credential_is_refused(self, world):
        authorize = AsyncMock(
            side_effect=HTTPException(403, {"code": "missing_credential"})
        )
        client, _deps = _client(world, authorize=authorize)
        response = client.post("/api/session-runtime/personal-memory/edits", json=ADD)
        assert response.status_code == 403
        assert world.forge.commit_calls == []


class TestTheActorCheck:
    @pytest.fixture(autouse=True)
    def quiet_audit(self, monkeypatch):
        monkeypatch.setattr(runtime_actor_module, "_audit_denial", AsyncMock())

    def _request(self, headers: dict):
        return SimpleNamespace(headers=headers)

    @pytest.mark.asyncio
    async def test_the_internal_key_alone_is_refused(self):
        with pytest.raises(HTTPException) as exc:
            await runtime_actor_module.authorize_runtime_actor_session(
                object(),
                self._request({"X-Internal-Key": "k"}),
                action="personal_memory_read",
            )
        assert exc.value.status_code == 403
        assert exc.value.detail["code"] == "missing_credential"

    @pytest.mark.parametrize("kind", ["officer", "conference", "worker"])
    @pytest.mark.asyncio
    async def test_only_a_human_session_passes(self, monkeypatch, kind):
        actor = runtime_actor_module.RuntimeActorContext(
            caller_kind=kind,
            project_id=PROJECT,
            project_role="owner",
            thread_id=THREAD,
            officer_incarnation=None,
            user_id=USER,
        )
        monkeypatch.setattr(
            runtime_actor_module, "_actor_for_access", AsyncMock(return_value=actor)
        )
        monkeypatch.setattr(
            runtime_actor_module, "_current_actor", AsyncMock(return_value=actor)
        )
        token = "sra_" + "a" * 43
        with pytest.raises(HTTPException) as exc:
            await runtime_actor_module.authorize_runtime_actor_session(
                object(),
                self._request({runtime_actor_module.RUNTIME_ACTOR_HEADER: token}),
                action="personal_memory_edit",
            )
        assert exc.value.detail["code"] == "human_session_required"

    @pytest.mark.asyncio
    async def test_a_human_session_without_a_project_passes(self, monkeypatch):
        actor = runtime_actor_module.RuntimeActorContext(
            caller_kind="human",
            project_id=None,
            project_role=None,
            thread_id=THREAD,
            officer_incarnation=None,
            user_id=USER,
        )
        monkeypatch.setattr(
            runtime_actor_module, "_actor_for_access", AsyncMock(return_value=actor)
        )
        monkeypatch.setattr(
            runtime_actor_module, "_current_actor", AsyncMock(return_value=actor)
        )
        result = await runtime_actor_module.authorize_runtime_actor_session(
            object(),
            self._request(
                {runtime_actor_module.RUNTIME_ACTOR_HEADER: "sra_" + "b" * 43}
            ),
            action="personal_memory_read",
        )
        assert result.user_id == USER and result.project_id is None

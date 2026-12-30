"""A change of a running session's models, against real PostgreSQL.

The change goes through the application's own composition: the real catalog,
grants, credential injection and frozen settings. What the running agent gets
and what is saved are two different things, and both are checked here.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from unittest.mock import MagicMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from agent.subagents.child import build_child_config
from orchestrator.application import preparation
from orchestrator.database.postgres import PostgresDB
from orchestrator.services.manifest_execution_snapshot import (
    read_execution,
    srw_snapshot_config,
)
from orchestrator.services.session_config_resolution import resolve_session_config
from shared.runtime.core import model_registry
from shared.runtime.core.loader import (
    load_agent_config_from_dict,
    resolve_model_settings,
)
from tests import _b09_control_seams as control_seams
from tests.test_live_config_update_tool_binding import (
    _binding_patches,
    _boot,
    _handler_patches,
)

SCHEMA = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/schema_current.sql"
)
KEY = "sk-endpoint-key-7Q"
ADDRESS = "https://models-7q.example.invalid/v1"

pytestmark = pytest.mark.asyncio


@pytest.fixture(scope="module")
def postgres_url():
    with PostgresContainer("pgvector/pgvector:pg15") as container:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )


@pytest_asyncio.fixture
async def db(postgres_url, monkeypatch):
    import orchestrator.main as main

    name = "live_models_" + uuid4().hex
    admin = await asyncpg.connect(postgres_url)
    await admin.execute(f'CREATE DATABASE "{name}"')
    await admin.close()
    store = PostgresDB(postgres_url.rsplit("/", 1)[0] + "/" + name)
    await store.connect()
    await store.execute(SCHEMA.read_text())
    store.manifest_runtime_image = "test.invalid/srw:installed"
    monkeypatch.setattr(main.app.state.resources, "postgres_db", store)
    monkeypatch.setattr(model_registry, "_catalog_lookup", store.resolve_catalog_model)
    endpoint = await store.create_system_llm_endpoint("models", ADDRESS, KEY, "sk-e")
    for model, access in (
        ("gpt-5.6-sol", "everyone"),
        ("gpt-oss-120b", "everyone"),
        ("h-open", "everyone"),
        ("h-restricted", "restricted"),
    ):
        await store.create_model(
            provider_kind="endpoint",
            provider_ref=str(endpoint["id"]),
            model_id=model,
            display_label=model,
            capabilities=["chat", "auxiliary"],
            family="default",
            access=access,
            enabled=True,
        )
    yield store
    await store.disconnect()


async def _session(db, *, admin=False, override=None):
    owner = await db.fetchval(
        "INSERT INTO users(display_name,is_approved,is_admin) "
        "VALUES('Session owner',TRUE,$1) RETURNING id",
        admin,
    )
    return await db.create_thread(
        user_id=str(owner),
        authority_user_id=str(owner),
        initial_metadata={
            "config_override": {
                "llm": {"model": "gpt-5.6-sol"},
                "auxiliary": {"model": "gpt-oss-120b"},
                "workspace": {"backend": "none"},
                **(override or {}),
            }
        },
    )


async def _change(db, thread_id, fragment):
    current = await read_execution(db, "Session", thread_id)
    delivery, _ = await control_seams.apply_thread_config_update(
        thread_id,
        await db.get_thread(thread_id),
        fragment,
        None,
        request=None,
        actor=None,
        managed_runtime=True,
        snapshot_patch_protocol=1,
        snapshot_generation=current["generation"],
    )
    return delivery


async def _frozen_agent(db, thread_id):
    blob, _policy = srw_snapshot_config(await read_execution(db, "Session", thread_id))
    return blob["agent"]


async def _next_start(db, thread_id):
    """The settings the session's next start gets. A session on the shared
    pool starts like this before every answer."""
    import orchestrator.main as main

    thread = await db.get_thread(thread_id)
    metadata = thread["metadata"]
    delivered = await resolve_session_config(
        thread,
        json.loads(metadata) if isinstance(metadata, str) else metadata,
        dependencies=preparation.session_config_dependencies(main.app.state.resources),
    )
    return delivered["agent"]


async def _tables_with(db, *texts):
    """The tables with a row that holds one of ``texts``."""
    found = []
    async with db.acquire() as conn:
        tables = await conn.fetch(
            "SELECT quote_ident(tablename) AS name FROM pg_tables "
            "WHERE schemaname = 'public'"
        )
        for table in tables:
            if await conn.fetchval(
                f"SELECT 1 FROM {table['name']} t, unnest($1::text[]) AS f(wanted) "
                "WHERE strpos(to_jsonb(t)::text, f.wanted) > 0 LIMIT 1",
                list(texts),
            ):
                found.append(table["name"])
    return found


class TestAuxiliaryModel:
    async def test_the_agent_gets_its_route_and_nothing_saves_it(self, db):
        thread_id = await _session(db)
        before = await _tables_with(db, ADDRESS, KEY)

        delivery = await _change(db, thread_id, {"auxiliary": {"model": "h-open"}})

        assert delivery["auxiliary"]["model"] == "h-open"
        assert delivery["auxiliary"]["base_url"] == ADDRESS
        assert delivery["auxiliary"]["api_key"] == KEY
        assert (await _frozen_agent(db, thread_id))["auxiliary"]["model"] == "h-open"
        # The endpoint's own row is the only place with its address.
        assert before == ["llm_endpoints"]
        assert await _tables_with(db, ADDRESS, KEY) == ["llm_endpoints"]

        started = (await _next_start(db, thread_id))["auxiliary"]
        assert (started["model"], started["base_url"], started["api_key"]) == (
            "h-open",
            ADDRESS,
            KEY,
        )

    @pytest.mark.parametrize(
        ("model", "says"),
        [
            ("h-unknown", "`h-unknown` (auxiliary model) is not configured"),
            ("h-restricted", "`h-restricted` (auxiliary model) is not available"),
        ],
    )
    async def test_an_unknown_and_a_restricted_model_change_nothing(
        self, db, model, says
    ):
        thread_id = await _session(db)
        thread = await db.get_thread(thread_id)

        with pytest.raises(HTTPException) as refused:
            await _change(db, thread_id, {"auxiliary": {"model": model}})

        assert refused.value.status_code == 409
        assert says in refused.value.detail["message"]
        assert (await db.get_thread(thread_id))["metadata"] == thread["metadata"]
        assert (await read_execution(db, "Session", thread_id))["generation"] == 1

    async def test_an_admins_session_may_use_the_restricted_one(self, db):
        thread_id = await _session(db, admin=True)
        delivery = await _change(
            db, thread_id, {"auxiliary": {"model": "h-restricted"}}
        )
        assert delivery["auxiliary"]["api_key"] == KEY


#: Inherits its model and sets nothing, sets a value itself, sets a smaller
#: window; runs on a model of its own.
ROSTER = {
    "plain": {"description": "Reads the code"},
    "warm": {
        "description": "Finds other ways",
        "llm": {"model": "inherit", "temperature": 0.4},
    },
    "small": {
        "description": "Reads one file",
        "llm": {"model": "inherit", "model_max_context_tokens": 50000},
    },
    "pinned": {"description": "Checks", "llm": {"model": "h-open"}},
}
LARGE, SMALL = "gpt-5.6-sol", "gpt-oss-120b"


class TestSubagentsOfAChangedMainModel:
    """A subagent that inherits its parent's model got the new model with the
    settings of the old one's family: a window of a million tokens and
    pictures for a model that has neither."""

    async def _running(self, db, thread_id):
        """The session as its start leaves it, with a runtime for subagents."""
        from agent.subagents.host import SessionHost
        from agent.subagents.runtime import SubagentRuntime

        config = load_agent_config_from_dict(await _next_start(db, thread_id))
        session = _boot(config)
        session.thread_id = thread_id
        context = session.tool_context
        context._parent_host = SessionHost(
            thread_id=thread_id,
            agent_type="persistent",
            tool_context=context,
            live_llm_config=config.llm,
        )
        context.subagent_runtime = SubagentRuntime.from_context(
            context, context._parent_host
        )
        return session

    async def _swap(self, db, monkeypatch, session, model, *, without=()):
        mod, _broadcast, send = _handler_patches(monkeypatch, session)

        async def update(thread_id, fragment, **_kwargs):
            answer = await _change(db, thread_id, fragment)
            return {key: value for key, value in answer.items() if key not in without}

        monkeypatch.setattr(mod._orchestrator_client, "update_thread_config", update)
        with _binding_patches():
            await mod._handle_config_update(MagicMock(), {"llm": {"model": model}})
        send.assert_not_awaited()

    def _child(self, session, name):
        """What the next subagent of this type is built with."""
        context = session.tool_context
        _name, entry = context.subagent_runtime.resolve_entry(name)
        return build_child_config(
            entry, live_llm_config=context._parent_host.live_llm_config
        )

    @pytest.mark.parametrize(("old", "new"), [(LARGE, SMALL), (SMALL, LARGE)])
    async def test_they_run_with_the_new_models_settings(
        self, db, monkeypatch, old, new
    ):
        settings = {"subagents": {"roster": ROSTER}, "llm": {"model": old}}
        thread_id = await _session(db, override=settings)
        session = await self._running(db, thread_id)
        before = {name: self._child(session, name) for name in ROSTER}
        assert before["plain"].llm.model == old

        await self._swap(db, monkeypatch, session, new)

        family = resolve_model_settings(new)
        window = family["model_max_context_tokens"]
        for name in ("plain", "warm"):
            child = self._child(session, name)
            assert (child.llm.model, child.llm.base_url, child.llm.api_key) == (
                new,
                ADDRESS,
                KEY,
            )
            assert child.llm.multimodal is family["multimodal"]
            assert child.llm.parallel_tool_calls is family["parallel_tool_calls"]
            assert child.llm.top_p == family.get("top_p")
            assert child.llm.model_max_context_tokens == window
            assert child.limits.model_max_context_tokens == window
            assert child.limits.context_threshold_tokens < window
            assert child.limits.image_tokens == family["image_tokens"]
        assert self._child(session, "plain").llm.temperature == family["temperature"]
        # A value that somebody chose for this subagent stays.
        assert self._child(session, "warm").llm.temperature == 0.4
        small = self._child(session, "small")
        assert small.llm.model == new
        assert small.limits.model_max_context_tokens == 50000
        assert small.limits.context_threshold_tokens == 40000
        assert self._child(session, "pinned") == before["pinned"]

        # The next start builds the same subagents from the saved settings.
        restarted = await self._running(db, thread_id)
        for name in ROSTER:
            assert self._child(restarted, name) == self._child(session, name)

    async def test_an_answer_of_an_older_orchestrator_still_changes_the_model(
        self, db, monkeypatch
    ):
        """While an installation updates, the answer may name no subagents."""
        thread_id = await _session(
            db, override={"subagents": {"roster": ROSTER}, "llm": {"model": LARGE}}
        )
        session = await self._running(db, thread_id)
        pinned = self._child(session, "pinned")

        await self._swap(db, monkeypatch, session, SMALL, without=("subagents",))

        child = self._child(session, "warm")
        assert (child.llm.model, child.llm.temperature) == (SMALL, 0.4)
        assert self._child(session, "pinned") == pinned

    async def test_the_saved_subagents_name_no_address_and_no_key(
        self, db, monkeypatch
    ):
        thread_id = await _session(
            db, override={"subagents": {"roster": ROSTER}, "llm": {"model": LARGE}}
        )
        session = await self._running(db, thread_id)

        await self._swap(db, monkeypatch, session, SMALL)

        blob, policy = srw_snapshot_config(
            await read_execution(db, "Session", thread_id)
        )
        for saved in (blob["agent"], policy):
            roster = saved["subagents"]["roster"]
            assert roster["plain"]["llm"]["model"] == SMALL
            assert ADDRESS not in json.dumps(roster)
        assert await _tables_with(db, KEY) == []

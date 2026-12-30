"""A change of a running session's models, against real PostgreSQL.

The change goes through the application's own composition: the real catalog,
grants, credential injection and frozen settings. What the running agent gets
and what is saved are two different things, and both are checked here.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException
from testcontainers.postgres import PostgresContainer

from orchestrator.application import preparation
from orchestrator.database.postgres import PostgresDB
from orchestrator.services.manifest_execution_snapshot import (
    read_execution,
    srw_snapshot_config,
)
from orchestrator.services.session_config_resolution import resolve_session_config
from shared.runtime.core import model_registry
from tests import _b09_control_seams as control_seams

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


async def _session(db, *, admin=False, config_name="session_base", override=None):
    owner = await db.fetchval(
        "INSERT INTO users(display_name,is_approved,is_admin) "
        "VALUES('Session owner',TRUE,$1) RETURNING id",
        admin,
    )
    return await db.create_thread(
        user_id=str(owner),
        authority_user_id=str(owner),
        config_name=config_name,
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

"""``create_datasources`` against a real PostgreSQL: the row migration 0650
writes, and what it, its removal and the rows below it mean for a person.

Two databases: a new installation (the whole chain at once), and an upgrade
(the chain up to 0649, then 0650), where an administrator who already has a
global row for this key keeps it.
"""

from __future__ import annotations

import re
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException

from orchestrator.database.migrate import discover, run_migrations
from orchestrator.database.postgres import PostgresDB
from orchestrator.services import grants_service
from orchestrator.services.connector_creation import require_connector_creation
from orchestrator.services.grant_enforcement import (
    GrantEnforcementDependencies,
    grant_project_ids,
)

pytestmark = pytest.mark.asyncio

APP_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "app"
)
MIGRATION = APP_MIGRATIONS / "0650_everybody_may_create_connectors.sql"
KEY = "create_datasources"


@pytest.fixture(scope="module")
def server_dsn():
    testcontainers = pytest.importorskip("testcontainers.postgres")
    try:
        container = testcontainers.PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for the connector grant: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


async def _new_database(server_dsn: str) -> str:
    name = f"connector_grant_{uuid4().hex[:12]}"
    admin = await asyncpg.connect(server_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{name}"')
    finally:
        await admin.close()
    return f"{server_dsn.rpartition('/')[0]}/{name}"


async def _global_rows(pool) -> list[tuple[str, str | None]]:
    rows = await pool.fetch(
        "SELECT value_json::text AS value, granted_by::text AS granted_by "
        "FROM capability_grants WHERE scope_kind = 'global' AND key = $1",
        KEY,
    )
    return [(row["value"], row["granted_by"]) for row in rows]


async def test_an_upgrade_adds_the_row_once_and_keeps_an_answer_that_is_there(
    server_dsn, tmp_path
):
    pool = await asyncpg.create_pool(
        await _new_database(server_dsn), min_size=1, max_size=2
    )
    try:
        for path in discover(APP_MIGRATIONS):
            if path.name < MIGRATION.name:
                (tmp_path / path.name).write_bytes(path.read_bytes())
        await run_migrations(pool, tmp_path)
        assert await _global_rows(pool) == []

        # The migration by itself, as a database finds it that already has an
        # answer for everybody.
        await pool.execute(
            "INSERT INTO capability_grants (scope_kind, key, value_json) "
            "VALUES ('global', $1, 'false'::jsonb)",
            KEY,
        )
        await pool.execute(MIGRATION.read_text())
        assert await _global_rows(pool) == [("false", None)]

        await pool.execute("DELETE FROM capability_grants WHERE key = $1", KEY)
        (tmp_path / MIGRATION.name).write_bytes(MIGRATION.read_bytes())
        await run_migrations(pool, tmp_path)
        assert await _global_rows(pool) == [("true", None)]

        # An administrator limits the right; a restart leaves it limited.
        await pool.execute("DELETE FROM capability_grants WHERE key = $1", KEY)
        await run_migrations(pool, tmp_path)
        assert await _global_rows(pool) == []
    finally:
        await pool.close()


@pytest_asyncio.fixture
async def installation(server_dsn):
    """A new installation with a project, a member of it and somebody else."""
    dsn = await _new_database(server_dsn)
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        await run_migrations(pool, APP_MIGRATIONS)
    finally:
        await pool.close()
    store = PostgresDB(connection_string=dsn, min_connections=1, max_connections=2)
    await store.connect()
    try:
        people = {}
        for name in ("member", "other"):
            user_id = await store.fetchval(
                "INSERT INTO users (display_name, email, is_approved) "
                "VALUES ($1, $2, TRUE) RETURNING id",
                name,
                f"{name}@example.test",
            )
            people[name] = {"id": str(user_id), "is_admin": False}
        project_id = str(
            await store.fetchval(
                "INSERT INTO projects (name) VALUES ('Atlas') RETURNING id"
            )
        )
        await store.add_project_member(project_id, people["member"]["id"], "viewer")
        yield store, people, project_id
    finally:
        await store.disconnect()


async def _may(store, user) -> bool:
    """The server's answer, which must be the one the Cockpit is told."""
    try:
        await require_connector_creation(user, store)
        allowed = True
    except HTTPException as refused:
        assert refused.status_code == 403
        allowed = False
    told = await grants_service.resolve_grants_for(
        store,
        user_id=user["id"],
        project_ids=await grant_project_ids(
            user,
            dependencies=GrantEnforcementDependencies(
                store=store,
                user_experts_enabled=None,
                resolve_runner_grants=None,
                enforce_dispatch_grants=None,
                check_vm_permission=None,
            ),
        ),
    )
    assert told[KEY] is allowed
    return allowed


async def test_who_may_create_as_an_administrator_limits_the_right(installation):
    store, people, project_id = installation
    member, other = people["member"], people["other"]

    async def answers():
        return await _may(store, member), await _may(store, other)

    async def grant(scope_kind, scope_id, value):
        await store.set_grant(
            scope_kind=scope_kind,
            scope_id=scope_id,
            key=KEY,
            value_json=value,
            actor=None,
        )

    async def inherit(scope_kind, scope_id):
        await store.delete_grant(scope_kind=scope_kind, scope_id=scope_id, key=KEY)

    # As installed: everybody may.
    assert await answers() == (True, True)
    # One person is excluded.
    await grant("user", other["id"], False)
    assert await answers() == (True, False)
    await inherit("user", other["id"])
    # Global on Inherit: nobody, then one person, then a project's members.
    await inherit("global", None)
    assert await answers() == (False, False)
    await grant("user", other["id"], True)
    assert await answers() == (False, True)
    await grant("project", project_id, True)
    assert await answers() == (True, True)
    # Deny at Global beats both.
    await grant("global", None, False)
    assert await answers() == (False, False)
    # An administrator always may.
    await require_connector_creation({"id": other["id"], "is_admin": True}, store)

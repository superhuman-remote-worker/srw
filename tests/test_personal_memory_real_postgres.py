"""Real-Postgres proof for personal memory's store (WP1).

* Eligibility is decided from the database alone (§4.1 rules 2-4): no
  personal project, another member, a shared default project, a legacy
  ``jobs``-role vault, a vault on another forge, no vault yet; a forge that
  does not answer changes none of it.
* Every mirror write is conditional on the blob id it replaces.
* The mirror goes with the user row.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.services import personal_memory as pm  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
APP_SCHEMA = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - environment without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module")
async def schema(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(APP_SCHEMA.read_text())
    finally:
        await conn.close()
    return pg_dsn


@pytest_asyncio.fixture
async def store(schema):
    db = PostgresDB(connection_string=schema, min_connections=1, max_connections=4)
    await db.connect()
    async with db.acquire() as conn:
        await conn.execute(
            "TRUNCATE user_memories, datasources, "
            "project_repositories, project_members, projects, users CASCADE"
        )
    try:
        yield db
    finally:
        await db.close()


class _DownForge:
    """A forge that never answers: eligibility must not need it."""

    is_initialized = False

    async def ensure_initialized(self):
        raise AssertionError("eligibility asked the forge")

    def __getattr__(self, name):
        raise AssertionError(f"eligibility called the forge ({name})")


def _deps(store, *, enabled=True, scheduled=None):
    return pm.PersonalMemoryDependencies(
        store=store,
        forge=_DownForge(),
        enabled=lambda: enabled,
        schedule_vault=(scheduled.append if scheduled is not None else None),
    )


async def _person(
    db: PostgresDB, name: str, *, vault: str | None = "knowledge"
) -> dict:
    async with db.acquire() as conn:
        project = await conn.fetchval(
            "INSERT INTO projects (name, is_default) VALUES ($1, true) RETURNING id",
            f"{name}'s Project",
        )
        user = await conn.fetchval(
            "INSERT INTO users (display_name, email, is_approved, default_project_id) "
            "VALUES ($1, $2, true, $3) RETURNING id",
            name,
            f"{name}@example.test",
            project,
        )
        await conn.execute(
            "INSERT INTO project_members (project_id, user_id, role) VALUES ($1, $2, 'owner')",
            project,
            user,
        )
    if vault:
        await db.add_project_repository(
            project_id=str(project),
            name=f"project-{str(project)[:8]}-{vault}",
            repo_url=f"http://srw-gitea:3000/srw-admin/project-{str(project)[:8]}-{vault}.git",
            role=vault,
            is_managed=True,
        )
    return {"user": str(user), "project": str(project)}


class TestEligibilityFromTheDatabase:
    @pytest.mark.asyncio
    async def test_an_eligible_user_gets_their_managed_vault(self, store):
        ann = await _person(store, "ann")
        found = await pm.eligibility(ann["user"], _deps(store))
        assert found.ok, found
        assert found.vault.name == f"project-{ann['project'][:8]}-knowledge"
        assert found.vault.branch == "main"

    @pytest.mark.asyncio
    async def test_the_switch_off_refuses_first(self, store):
        ann = await _person(store, "ann")
        assert (
            await pm.eligibility(ann["user"], _deps(store, enabled=False))
        ).reason == ("switched_off")

    @pytest.mark.asyncio
    async def test_another_member_refuses(self, store):
        ann = await _person(store, "ann")
        bob = await _person(store, "bob")
        async with store.acquire() as conn:  # a share from before the lock
            await conn.execute(
                "INSERT INTO project_members (project_id, user_id, role) "
                "VALUES ($1::uuid, $2::uuid, 'viewer')",
                ann["project"],
                bob["user"],
            )
        assert (
            await pm.eligibility(ann["user"], _deps(store))
        ).reason == "other_members"

    @pytest.mark.asyncio
    async def test_a_shared_default_project_refuses(self, store):
        ann = await _person(store, "ann")
        async with store.acquire() as conn:
            await conn.execute(
                "INSERT INTO users (display_name, email, default_project_id) "
                "VALUES ('twin', 'twin@example.test', $1::uuid)",
                ann["project"],
            )
        assert (await pm.eligibility(ann["user"], _deps(store))).reason == (
            "shared_default_project"
        )

    @pytest.mark.asyncio
    async def test_a_legacy_jobs_vault_refuses(self, store):
        ann = await _person(store, "ann", vault="jobs")
        assert (
            await pm.eligibility(ann["user"], _deps(store))
        ).reason == "legacy_vault"

    @pytest.mark.asyncio
    async def test_a_vault_on_another_forge_refuses(self, store):
        ann = await _person(store, "ann", vault=None)
        await store.add_project_repository(
            project_id=ann["project"],
            name="notes",
            repo_url="https://github.com/ann/notes.git",
            role="knowledge",
            is_managed=False,
        )
        assert (
            await pm.eligibility(ann["user"], _deps(store))
        ).reason == "foreign_vault"

    @pytest.mark.asyncio
    async def test_no_vault_yet_is_handed_to_the_ensure(self, store):
        ann = await _person(store, "ann", vault=None)
        scheduled: list[dict] = []
        found = await pm.eligibility(ann["user"], _deps(store, scheduled=scheduled))
        assert found.reason == "no_vault"
        assert scheduled and scheduled[0]["id"] == ann["user"]

    @pytest.mark.asyncio
    async def test_no_personal_project_refuses(self, store):
        async with store.acquire() as conn:
            project = await conn.fetchval(
                "INSERT INTO projects (name, is_default) VALUES ('team', false) RETURNING id"
            )
            user = await conn.fetchval(
                "INSERT INTO users (display_name, email, default_project_id) "
                "VALUES ('cid', 'cid@example.test', $1) RETURNING id",
                project,
            )
        assert (await pm.eligibility(str(user), _deps(store))).reason == (
            "no_personal_project"
        )


class TestTheMirror:
    @pytest.mark.asyncio
    async def test_writes_are_conditional_on_the_blob_they_replace(self, store):
        ann = await _person(store, "ann")
        repo = (await store.get_project_repositories(ann["project"], role="knowledge"))[
            0
        ]
        fields = dict(
            commit_sha="c1",
            repository_id=str(repo["id"]),
            branch="main",
            last_writer="agent",
        )
        assert await store.write_user_memory(
            ann["user"], expected_blob=None, content="one\n", blob_sha="b1", **fields
        )
        assert not await store.write_user_memory(
            ann["user"], expected_blob=None, content="lost\n", blob_sha="bx", **fields
        ), "a second first write loses"
        assert not await store.write_user_memory(
            ann["user"], expected_blob="b0", content="stale\n", blob_sha="by", **fields
        )
        assert await store.write_user_memory(
            ann["user"], expected_blob="b1", content="two\n", blob_sha="b2", **fields
        )
        row = await store.get_user_memory(ann["user"])
        assert row["content"] == "two\n" and row["blob_sha"] == "b2"
        assert row["repository_id"] == str(repo["id"]) and row["paused"] is False

    @pytest.mark.asyncio
    async def test_pause_keeps_the_note_and_a_pause_only_row_takes_a_first_write(
        self, store
    ):
        ann = await _person(store, "ann")
        assert await store.set_user_memory_paused(ann["user"], True) is True
        assert await store.write_user_memory(
            ann["user"],
            expected_blob=None,
            content="one\n",
            blob_sha="b1",
            commit_sha="c1",
            repository_id=None,
            branch="main",
            last_writer="user",
        )
        row = await store.get_user_memory(ann["user"])
        assert row["paused"] is True and row["content"] == "one\n"
        assert await store.set_user_memory_paused(ann["user"], False) is False
        assert (await store.get_user_memory(ann["user"]))["content"] == "one\n"

    @pytest.mark.asyncio
    async def test_the_mirror_goes_with_the_user(self, store):
        ann = await _person(store, "ann")
        await store.set_user_memory_paused(ann["user"], True)
        async with store.acquire() as conn:
            await conn.execute(
                "UPDATE users SET default_project_id = NULL WHERE id = $1::uuid",
                ann["user"],
            )
            await conn.execute(
                "DELETE FROM project_members WHERE user_id = $1::uuid", ann["user"]
            )
            await conn.execute("DELETE FROM users WHERE id = $1::uuid", ann["user"])
        assert await store.get_user_memory(ann["user"]) is None

    @pytest.mark.asyncio
    async def test_a_malformed_user_id_reads_nothing(self, store):
        assert await store.get_user_memory("not-a-uuid") is None
        assert await store.personal_memory_eligibility(str(uuid.uuid4())) is None


class TestTheSessionGrantAndTheSwitch:
    @pytest.mark.asyncio
    async def test_the_first_stored_grant_wins(self, store):
        ann = await _person(store, "ann")
        thread = await _thread(store, ann)
        assert await store.get_session_memory_grant(thread) is None
        assert await store.store_session_memory_grant(thread, True, True) == (
            True,
            True,
        )
        assert await store.store_session_memory_grant(thread, False, False) == (
            True,
            True,
        )
        assert await store.get_session_memory_grant(thread) == (True, True)

    @pytest.mark.asyncio
    async def test_a_cursor_row_without_a_grant_takes_one(self, store):
        ann = await _person(store, "ann")
        thread = await _thread(store, ann)
        async with store.acquire() as conn:
            await conn.execute(
                "INSERT INTO thread_session_runtime_state (thread_id, memory_extraction_turn) "
                "VALUES ($1::uuid, 3)",
                thread,
            )
        assert await store.get_session_memory_grant(thread) is None
        assert await store.store_session_memory_grant(thread, False, True) == (
            False,
            True,
        )

    @pytest.mark.asyncio
    async def test_the_newest_human_message_names_the_seq(self, store):
        ann = await _person(store, "ann")
        thread = await _thread(store, ann)
        assert await store.newest_human_message_seq(thread) is None
        async with store.acquire() as conn:
            for seq, role in ((1, "human"), (2, "ai"), (3, "human"), (4, "tool")):
                await conn.execute(
                    "INSERT INTO thread_messages (thread_id, role, content, seq) "
                    "VALUES ($1::uuid, $2, 'x', $3)",
                    thread,
                    role,
                    seq,
                )
        assert await store.newest_human_message_seq(thread) == 3

    @pytest.mark.asyncio
    async def test_the_project_switch_is_on_by_default_and_set_by_its_owner(
        self, store
    ):
        from unittest.mock import AsyncMock, MagicMock, patch

        from fastapi import HTTPException

        from orchestrator.routers import projects as project_routes

        ann = await _person(store, "ann")
        bob = await _person(store, "bob")
        async with store.acquire() as conn:
            team = str(
                await conn.fetchval(
                    "INSERT INTO projects (name, is_default) VALUES ('team', false) RETURNING id"
                )
            )
            await conn.execute(
                "INSERT INTO project_members (project_id, user_id, role) VALUES "
                "($1::uuid, $2::uuid, 'owner'), ($1::uuid, $3::uuid, 'editor')",
                team,
                ann["user"],
                bob["user"],
            )
        assert (await store.get_project(team))["personal_memory_enabled"] is True

        deps = project_routes.ProjectsDependencies(
            store=store, operations=MagicMock(), require_admin=AsyncMock()
        )

        def caller(person):
            return {
                "id": person["user"],
                "is_admin": False,
                "real_is_admin": False,
                "is_approved": True,
                "auth_method": "cookie",
                "scopes": [],
            }

        body = project_routes.ProjectPersonalMemory(enabled=False)
        with (
            patch(
                "orchestrator.security.access.require_approved_user",
                AsyncMock(return_value=caller(bob)),
            ),
            pytest.raises(HTTPException) as refused,
        ):
            await project_routes.set_project_personal_memory(
                team, body, MagicMock(), dependencies=deps
            )
        assert refused.value.status_code == 403
        assert (await store.get_project(team))["personal_memory_enabled"] is True

        with patch(
            "orchestrator.security.access.require_approved_user",
            AsyncMock(return_value=caller(ann)),
        ):
            result = await project_routes.set_project_personal_memory(
                team, body, MagicMock(), dependencies=deps
            )
        assert result == {"enabled": False}
        assert (await store.get_project(team))["personal_memory_enabled"] is False
        assert await store.project_personal_memory_switches([team, ann["project"]]) == {
            team: False,
            ann["project"]: True,
        }


async def _thread(db: PostgresDB, person: dict) -> str:
    async with db.acquire() as conn:
        return str(
            await conn.fetchval(
                "INSERT INTO threads (user_id, title) VALUES ($1::uuid, 'memory') RETURNING id",
                person["user"],
            )
        )

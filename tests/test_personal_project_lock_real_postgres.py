"""Real-Postgres proof that a personal project stays its owner's alone.

personal_memory §4.8 (WP0): a user's personal memory lives in the vault of
their personal project, so nothing may open that project to anyone else.

* The store refuses a second member on a personal project, whatever path
  asks, and two concurrent adds cannot both land.
* The owner it belongs to cannot be removed or given another role, not even
  by a co-owner left over from before the lock, an admin or themselves.
* The routes answer 409 with a sentence a person can act on, for the owner
  and for an admin alike, and the vault cannot be removed or moved to another
  branch.
* A normal project is unaffected.
"""

from __future__ import annotations

import asyncio
import re
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from fastapi import HTTPException  # noqa: E402

from orchestrator.database.postgres import (  # noqa: E402
    PERSONAL_PROJECT_NOT_SHAREABLE,
    PERSONAL_PROJECT_OWNER_FIXED,
    PersonalProjectLocked,
    PostgresDB,
)
from orchestrator.routers import projects as project_routes  # noqa: E402
from orchestrator.schemas.projects import (  # noqa: E402
    ProjectMemberAdd,
    ProjectMemberUpdate,
    ProjectRepositoryUpdate,
)
from orchestrator.services import project_provisioning, projects  # noqa: E402
from orchestrator.services.projects import PERSONAL_VAULT_LOCKED  # noqa: E402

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
        dsn = re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
        yield dsn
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
    db = PostgresDB(connection_string=schema, min_connections=1, max_connections=6)
    await db.connect()
    async with db.acquire() as conn:
        await conn.execute(
            "TRUNCATE project_repositories, project_members, projects, users CASCADE"
        )
    try:
        yield db
    finally:
        await db.close()


async def _user(db: PostgresDB, name: str, *, project_id: str | None = None) -> dict:
    """A user whose default project is ``project_id`` (a fresh one if None)."""
    async with db.acquire() as conn:
        if project_id is None:
            project_id = str(
                await conn.fetchval(
                    "INSERT INTO projects (name, is_default) VALUES ($1, true) "
                    "RETURNING id",
                    f"{name}'s Project",
                )
            )
        user_id = await conn.fetchval(
            "INSERT INTO users (display_name, email, is_approved, keycloak_sub, "
            "default_project_id) VALUES ($1, $2, true, $3, $4) RETURNING id",
            name,
            f"{name}@example.test",
            f"sub-{name}",
            uuid.UUID(project_id),
        )
    return {
        "id": user_id,
        "display_name": name,
        "email": f"{name}@example.test",
        "keycloak_sub": f"sub-{name}",
        "is_admin": False,
        "real_is_admin": False,
        "is_approved": True,
        "auth_method": "cookie",
        "scopes": [],
        "default_project_id": project_id,
    }


async def _member(db: PostgresDB, project_id: str, user_id, role: str) -> None:
    """A membership row written directly, as a pre-lock share left it."""
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO project_members (project_id, user_id, role) "
            "VALUES ($1, $2, $3)",
            uuid.UUID(project_id),
            uuid.UUID(str(user_id)),
            role,
        )


async def _normal_project(db: PostgresDB, name: str) -> str:
    async with db.acquire() as conn:
        return str(
            await conn.fetchval(
                "INSERT INTO projects (name, is_default) VALUES ($1, false) "
                "RETURNING id",
                name,
            )
        )


async def _vault(db: PostgresDB, project_id: str) -> str:
    row = await db.add_project_repository(
        project_id=project_id,
        name=f"project-{project_id[:8]}-knowledge",
        repo_url=f"http://gitea/srw/project-{project_id[:8]}-knowledge.git",
        role="knowledge",
        is_managed=True,
    )
    return str(row["id"])


async def _roles(db: PostgresDB, project_id: str) -> dict[str, str]:
    return {
        str(m["user_id"]): m["role"] for m in await db.get_project_members(project_id)
    }


class TestStore:
    @pytest.mark.asyncio
    async def test_a_second_member_on_a_personal_project_is_refused(self, store):
        ann = await _user(store, "ann")
        await _member(store, ann["default_project_id"], ann["id"], "owner")
        bob = await _user(store, "bob")

        with pytest.raises(PersonalProjectLocked) as exc:
            await store.add_project_member(
                ann["default_project_id"], str(bob["id"]), "editor"
            )

        assert str(exc.value) == PERSONAL_PROJECT_NOT_SHAREABLE
        assert await _roles(store, ann["default_project_id"]) == {
            str(ann["id"]): "owner"
        }

    @pytest.mark.asyncio
    async def test_two_concurrent_adds_cannot_both_land(self, store):
        # A personal project with no member row yet: the first add is its
        # owner's repair, the second must see it and be refused.
        ann = await _user(store, "ann")
        bob = await _user(store, "bob")
        cid = await _user(store, "cid")

        results = await asyncio.gather(
            store.add_project_member(ann["default_project_id"], str(bob["id"])),
            store.add_project_member(ann["default_project_id"], str(cid["id"])),
            return_exceptions=True,
        )

        refused = [r for r in results if isinstance(r, PersonalProjectLocked)]
        assert len(refused) == 1, results
        assert len(await _roles(store, ann["default_project_id"])) == 1

    @pytest.mark.asyncio
    async def test_a_normal_project_takes_more_members(self, store):
        ann = await _user(store, "ann")
        bob = await _user(store, "bob")
        team = await _normal_project(store, "Team")
        await store.add_project_member(team, str(ann["id"]), "owner")

        await store.add_project_member(team, str(bob["id"]), "editor")
        await store.update_project_member_role(team, str(ann["id"]), "editor")
        await store.update_project_member_role(team, str(bob["id"]), "owner")
        assert await store.remove_project_member(team, str(ann["id"]))

        assert await _roles(store, team) == {str(bob["id"]): "owner"}

    @pytest.mark.asyncio
    async def test_the_owner_cannot_be_demoted_or_removed(self, store):
        ann = await _user(store, "ann")
        project = ann["default_project_id"]
        await _member(store, project, ann["id"], "owner")
        # A co-owner from before the lock: the last-owner rule alone would
        # let it remove ann.
        bob = await _user(store, "bob")
        await _member(store, project, bob["id"], "owner")

        for attempt in (
            store.update_project_member_role(project, str(ann["id"]), "viewer"),
            store.remove_project_member(project, str(ann["id"])),
        ):
            with pytest.raises(PersonalProjectLocked) as exc:
                await attempt
            assert str(exc.value) == PERSONAL_PROJECT_OWNER_FIXED

        # Setting the role it already has is no change.
        assert await store.update_project_member_role(project, str(ann["id"]), "owner")
        # The leftover member goes, which is how a pre-lock share is undone.
        assert await store.remove_project_member(project, str(bob["id"]))
        assert await _roles(store, project) == {str(ann["id"]): "owner"}


def _deps(
    store: PostgresDB, *, caller: dict | None = None, cloud=None
) -> project_routes.ProjectsDependencies:
    forge = MagicMock(is_initialized=False)
    router = MagicMock(for_project_optional=MagicMock(return_value=cloud))

    async def _no_admin(*_args, **_kwargs):
        raise AssertionError("no route here escalates to admin")

    return project_routes.ProjectsDependencies(
        store=store,
        operations=projects.ProjectDependencies(
            graph=MagicMock(get=MagicMock(return_value=None)),
            store=store,
            vector_db=MagicMock(),
            forge=forge,
            keycloak_groups=MagicMock(is_initialized=False),
            main_cloud_router=router,
            logger=MagicMock(),
            provisioning=project_provisioning.ProjectProvisioningDependencies(
                store=store,
                forge=forge,
                keycloak_groups=MagicMock(is_initialized=False),
                main_cloud_router=router,
                logger=MagicMock(),
                repair=project_provisioning.ProjectRepairState(),
                knowledge_index=MagicMock(),
            ),
            with_validated_tool_overrides=lambda value: value,
        ),
        require_admin=_no_admin,
        # The routes that resolve their caller themselves (member removal)
        # read this gate; the owner gate resolves it through the patched
        # ``security.access.require_approved_user``.
        **(
            {"require_approved_user": AsyncMock(return_value=caller)}
            if caller is not None
            else {}
        ),
    )


def _as(caller: dict):
    return patch(
        "orchestrator.security.access.require_approved_user",
        AsyncMock(return_value=caller),
    )


def _admin(user: dict) -> dict:
    return {**user, "is_admin": True, "real_is_admin": True}


class TestRoutes:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("as_admin", [False, True])
    async def test_adding_a_member_answers_409_with_the_sentence(self, store, as_admin):
        ann = await _user(store, "ann")
        project = ann["default_project_id"]
        await _member(store, project, ann["id"], "owner")
        bob = await _user(store, "bob")
        root = _admin(await _user(store, "root"))
        caller = root if as_admin else ann

        with _as(caller), pytest.raises(HTTPException) as exc:
            await project_routes.add_project_member(
                project,
                ProjectMemberAdd(user_id=str(bob["id"]), role="viewer"),
                MagicMock(),
                dependencies=_deps(store),
            )

        assert exc.value.status_code == 409
        assert exc.value.detail == PERSONAL_PROJECT_NOT_SHAREABLE
        assert await _roles(store, project) == {str(ann["id"]): "owner"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("as_admin", [False, True])
    async def test_the_owner_stays_owner_and_member(self, store, as_admin):
        ann = await _user(store, "ann")
        project = ann["default_project_id"]
        await _member(store, project, ann["id"], "owner")
        root = _admin(await _user(store, "root"))
        caller = root if as_admin else ann

        with _as(caller), pytest.raises(HTTPException) as demote:
            await project_routes.update_project_member(
                project,
                str(ann["id"]),
                ProjectMemberUpdate(role="editor"),
                MagicMock(),
                dependencies=_deps(store),
            )
        with _as(caller), pytest.raises(HTTPException) as remove:
            await project_routes.remove_project_member(
                project,
                str(ann["id"]),
                MagicMock(),
                dependencies=_deps(store, caller=caller),
            )

        for refusal in (demote.value, remove.value):
            assert refusal.status_code == 409
            assert refusal.detail == PERSONAL_PROJECT_OWNER_FIXED
        assert await _roles(store, project) == {str(ann["id"]): "owner"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("as_admin", [False, True])
    async def test_the_vault_cannot_be_removed_or_moved_to_another_branch(
        self, store, as_admin
    ):
        ann = await _user(store, "ann")
        project = ann["default_project_id"]
        await _member(store, project, ann["id"], "owner")
        vault = await _vault(store, project)
        root = _admin(await _user(store, "root"))
        caller = root if as_admin else ann

        with _as(caller), pytest.raises(HTTPException) as branch:
            await project_routes.update_project_repository(
                MagicMock(),
                project,
                vault,
                ProjectRepositoryUpdate(branch="elsewhere"),
                dependencies=_deps(store),
            )
        with _as(caller), pytest.raises(HTTPException) as delete:
            await project_routes.remove_project_repository(
                MagicMock(), project, vault, dependencies=_deps(store)
            )

        for refusal in (branch.value, delete.value):
            assert refusal.status_code == 409
            assert refusal.detail == {
                "code": "personal_vault_locked",
                "message": PERSONAL_VAULT_LOCKED,
            }
        row = await store.get_project_repository(vault)
        assert row is not None and row["branch"] == "main"

    @pytest.mark.asyncio
    async def test_the_vault_takes_its_own_branch_and_other_fields(self, store):
        ann = await _user(store, "ann")
        project = ann["default_project_id"]
        await _member(store, project, ann["id"], "owner")
        vault = await _vault(store, project)

        with _as(ann):
            result = await project_routes.update_project_repository(
                MagicMock(),
                project,
                vault,
                ProjectRepositoryUpdate(branch="main", description="My notes"),
                dependencies=_deps(store),
            )

        assert result == {"status": "updated"}
        assert (await store.get_project_repository(vault))["description"] == (
            "My notes"
        )

    @pytest.mark.asyncio
    async def test_a_normal_projects_vault_still_moves_branch(self, store):
        ann = await _user(store, "ann")
        team = await _normal_project(store, "Team")
        await _member(store, team, ann["id"], "owner")
        vault = await _vault(store, team)

        with _as(ann):
            result = await project_routes.update_project_repository(
                MagicMock(),
                team,
                vault,
                ProjectRepositoryUpdate(branch="elsewhere"),
                dependencies=_deps(store),
            )

        assert result == {"status": "updated"}
        assert (await store.get_project_repository(vault))["branch"] == "elsewhere"

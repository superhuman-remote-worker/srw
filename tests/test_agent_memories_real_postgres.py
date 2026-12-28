"""Named memories on a migrated database: the rows, the migration that filled
them, and who may do what (memory_connector.md §4.1, §4.4, §4.7)."""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import FastAPI
from fastapi.testclient import TestClient

from orchestrator.database.migrate import run_migrations
from orchestrator.database.repositories.agent_memories import (
    MemoryNotInProject,
    require_memory,
)
from orchestrator.routers import project_memories as routes
from orchestrator.services import memories, memory_connectors, run_memories
from orchestrator.services import personal_memory as pm
from orchestrator.services.gitea import FileCommit  # noqa: F401  (forge fake's type)
from tests import test_officer_loop_real_postgres as loop
from tests._forge_fake import ForgeFake

pg, db, home = loop.pg, loop.db, loop.home

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "src/orchestrator/database/migrations/app"
VAULT = "vault"


async def _user(db, *, admin=False) -> str:
    return str(
        await db.fetchval(
            "INSERT INTO users (display_name, email, is_approved, is_admin) "
            "VALUES ('x', $1, true, $2) RETURNING id",
            f"{uuid4()}@example.com",
            admin,
        )
    )


async def _join(db, project, user, role):
    await db.execute(
        "INSERT INTO project_members (project_id, user_id, role) VALUES ($1,$2,$3)",
        UUID(project),
        UUID(user),
        role,
    )


async def _personal(db, user, name="Mine") -> str:
    project = str(
        await db.fetchval(
            "INSERT INTO projects (name, is_default) VALUES ($1, true) RETURNING id",
            name,
        )
    )
    await _join(db, project, user, "owner")
    await db.execute(
        "UPDATE users SET default_project_id=$2 WHERE id=$1", UUID(user), UUID(project)
    )
    return project


async def _vault(db, project, name=VAULT):
    await db.add_project_repository(
        project,
        name,
        f"https://forge.invalid/srw/{name}.git",
        role="knowledge",
        is_managed=True,
    )


@pytest_asyncio.fixture
async def world(db, home):
    """One shared project with a vault, and somebody in every role."""
    forge = ForgeFake()
    for name in (VAULT, "own"):
        forge.add_repo(name)
    await _vault(db, home.project)
    people = {"owner": home.owner}
    for role in ("editor", "viewer"):
        people[role] = await _user(db)
        await _join(db, home.project, people[role], role)
    people["admin"] = await _user(db, admin=True)
    people["stranger"] = await _user(db)
    deps = pm.PersonalMemoryDependencies(
        store=db, forge=forge, enabled=lambda: True, sleep=AsyncMock()
    )
    return SimpleNamespace(
        db=db, forge=forge, deps=deps, project=home.project, people=people
    )


async def _make(world, name, project=None):
    return await memories.make(
        project or world.project, name, created_by=None, deps=world.deps
    )


class TestRows:
    @pytest.mark.asyncio
    async def test_names_are_unique_in_the_project_and_free_after_a_delete(self, world):
        anna = await _make(world, "Anna")
        with pytest.raises(memories.NameTaken) as taken:
            await _make(world, "anna")
        assert taken.value.memory == anna
        assert (await memories.named(world.project, "ANNA", world.deps)) == anna
        assert (await memories.named(world.project, anna.id, world.deps)) == anna
        assert await world.db.delete_memory(anna.id)
        assert await memories.named(world.project, "Anna", world.deps) is None
        assert not await world.db.delete_memory(anna.id)
        again = await _make(world, "anna")
        assert again.id != anna.id
        assert (await world.db.get_memory(anna.id))["name"] == "Anna"

    @pytest.mark.asyncio
    async def test_a_mirror_write_is_conditional_and_never_revives(self, world):
        anna = await _make(world, "Anna")

        async def write(expected, blob):
            return await world.db.write_memory(
                anna.id,
                expected_blob=expected,
                content=f"{blob}\n",
                blob_sha=blob,
                commit_sha="c",
                repository_id=None,
                branch="main",
                last_writer="agent",
            )

        assert await write(None, "b1")
        assert not await write(None, "bx"), "a second first write loses"
        assert not await write("b0", "by")
        assert await write("b1", "b2")
        await world.db.delete_memory(anna.id)
        assert not await write(None, "b3")
        row = await world.db.get_memory(anna.id)
        assert row["content"] == "" and row["blob_sha"] is None

    @pytest.mark.asyncio
    async def test_a_persons_own_is_found_by_the_person_only(self, world):
        user = world.people["editor"]
        project = await _personal(world.db, user)
        row = await world.db.ensure_own_memory(user, project, memories.MEMORY_PATH)
        same = await world.db.ensure_own_memory(user, project, memories.MEMORY_PATH)
        assert row["id"] == same["id"] and row["user_id"] == user
        for ref in (row["id"], "Personal"):
            assert await world.db.find_memory(project, ref) is None
        assert await world.db.list_memories(project) == []
        assert not await world.db.delete_memory(row["id"])
        assert (await _make(world, "Personal", project)).id != row["id"]
        assert await world.db.get_own_memory("not-a-uuid") is None
        await world.db.set_memory_paused(user, True)
        assert await world.db.get_memory_paused(user) is True

    @pytest.mark.asyncio
    async def test_two_first_uses_at_once_make_one_row(self, world):
        user = world.people["viewer"]
        project = await _personal(world.db, user)
        rows = await asyncio.gather(
            *(
                world.db.ensure_own_memory(user, project, memories.MEMORY_PATH)
                for _ in range(4)
            )
        )
        assert len({row["id"] for row in rows}) == 1

    @pytest.mark.asyncio
    async def test_memories_go_with_their_project_and_their_person(self, world):
        user = await _user(world.db)
        project = await _personal(world.db, user)
        own = await world.db.ensure_own_memory(user, project, memories.MEMORY_PATH)
        named = await _make(world, "Anna", project)
        await world.db.execute(
            "UPDATE users SET default_project_id=NULL WHERE id=$1", UUID(user)
        )
        await world.db.execute("DELETE FROM users WHERE id=$1", UUID(user))
        assert await world.db.get_memory(own["id"]) is None
        assert await world.db.get_memory(named.id)
        await world.db.execute("DELETE FROM projects WHERE id=$1", UUID(project))
        assert await world.db.get_memory(named.id) is None

    @pytest.mark.asyncio
    async def test_work_can_only_name_a_living_memory_of_its_project(self, world):
        anna = await _make(world, "Anna")
        other = str(
            await world.db.fetchval(
                "INSERT INTO projects (name) VALUES ('other') RETURNING id"
            )
        )
        async with world.db.acquire() as conn:
            await require_memory(conn, None, None)
            await require_memory(conn, anna.id, world.project)
            for memory_id, project in ((anna.id, other), (anna.id, None)):
                with pytest.raises(MemoryNotInProject):
                    await require_memory(conn, memory_id, project)
        await world.db.delete_memory(anna.id)
        async with world.db.acquire() as conn:
            with pytest.raises(MemoryNotInProject):
                await require_memory(conn, anna.id, world.project)


class TestThePick:
    @pytest.mark.asyncio
    async def test_a_member_picks_by_name_or_id_and_nobody_else(self, world):
        anna = await _make(world, "Anna")

        async def pick(ref, who, project=world.project):
            return await memory_connectors.pick_memory(
                world.db, ref, user_id=world.people.get(who), project_id=project
            )

        assert await pick(None, "owner") is None
        for who in ("owner", "editor", "viewer", "admin"):
            assert await pick("anna", who) == anna.id
            assert await pick(anna.id, who) == anna.id
        for who, project, code in (
            ("stranger", world.project, "memory_not_found"),
            ("nobody", world.project, "memory_not_found"),
            ("owner", None, "memory_needs_project"),
        ):
            with pytest.raises(Exception) as refused:
                await pick("Anna", who, project)
            assert refused.value.status_code == 422
            assert refused.value.detail["code"] == code
        with pytest.raises(Exception) as missing:
            await pick("Ben", "owner")
        assert missing.value.detail["code"] == "memory_not_found"

    @pytest.mark.asyncio
    async def test_an_administrator_cannot_pick_in_somebodys_personal_project(
        self, world
    ):
        user = world.people["editor"]
        project = await _personal(world.db, user)
        await _make(world, "Anna", project)
        for who, ok in ((user, True), (world.people["admin"], False)):
            call = memory_connectors.pick_memory(
                world.db, "Anna", user_id=who, project_id=project
            )
            if ok:
                assert await call
            else:
                with pytest.raises(Exception) as refused:
                    await call
                assert refused.value.detail["code"] == "memory_not_found"

    @pytest.mark.asyncio
    async def test_a_pick_attaches_the_projects_one_connector(self, world):
        anna = await _make(world, "Anna")
        ids, revisions, provenance = await memory_connectors.attach(
            world.db,
            anna.id,
            project_id=world.project,
            datasource_ids=[],
            policy_revisions={},
            provenance={"origin": "explicit"},
        )
        assert len(ids) == 1 and list(revisions) == ids
        assert provenance["datasource_ids"] == ids
        again = await memory_connectors.attach(
            world.db,
            anna.id,
            project_id=world.project,
            datasource_ids=ids,
            policy_revisions=revisions,
        )
        assert again[0] == ids
        untouched = await memory_connectors.attach(
            world.db,
            None,
            project_id=world.project,
            datasource_ids=[],
            policy_revisions={},
        )
        assert untouched[0] == []

    @pytest.mark.asyncio
    async def test_the_startup_pass_gives_every_project_one_and_no_default(self, world):
        from orchestrator.services.project_connector_defaults import (
            effective_project_connector_defaults,
        )

        assert await memory_connectors.backfill_memory_connectors(world.db) >= 1
        assert await memory_connectors.backfill_memory_connectors(world.db) == 0
        rows = await world.db.fetch(
            "SELECT managed_key, auto_attach FROM datasources WHERE type='project_memory'"
        )
        projects = await world.db.fetchval("SELECT count(*) FROM projects")
        assert len(rows) == projects and not any(row["auto_attach"] for row in rows)
        connector = await world.db.get_datasource_by_managed_key(
            f"project-memory:{world.project}"
        )
        defaults = await effective_project_connector_defaults(world.db, world.project)
        assert str(connector["id"]) not in {row["id"] for row in defaults}


def _client(world, who, **extra):
    caller = {
        "id": world.people[who],
        "is_admin": who == "admin",
        "auth_method": "cookie",
        "scopes": [],
        **extra,
    }

    async def member(request, store, project_id, *, allow_archived=True, **_):
        role = await store.get_user_role_in_project(project_id, caller["id"])
        if role is None and not caller["is_admin"]:
            raise routes.HTTPException(403, "not a member")
        project = await store.get_project(project_id)
        if not allow_archived and project["status"] == "archived":
            raise routes.HTTPException(409, "archived")
        return caller, project

    app = FastAPI()
    app.include_router(routes.router)
    app.state.project_memories_dependencies_factory = lambda: (
        routes.ProjectMemoriesDependencies(
            store=world.db, memory=world.deps, require_project_member=member
        )
    )
    return app


async def _call(world, who, method, path, project=None, *, caller=None, **kw):
    import httpx

    transport = httpx.ASGITransport(app=_client(world, who, **(caller or {})))
    async with httpx.AsyncClient(transport=transport, base_url="http://t") as client:
        return await client.request(
            method, f"/api/projects/{project or world.project}/memories{path}", **kw
        )


ADD = {"operations": [{"op": "add", "text": "Renew the certificate"}]}


class TestTheRoutes:
    @pytest.mark.asyncio
    async def test_make_edit_history_copy_rename_and_delete(self, world):
        made = await _call(world, "editor", "POST", "", json={"name": "Anna"})
        assert made.status_code == 201 and made.json()["content"] == ""
        anna = made.json()["id"]
        taken = await _call(world, "owner", "POST", "", json={"name": "anna"})
        assert taken.status_code == 409
        assert taken.json()["detail"]["memory"] == {"id": anna, "name": "Anna"}
        saved = await _call(world, "editor", "POST", "/Anna/edits", json=ADD)
        assert saved.status_code == 200 and "certificate" in saved.json()["content"]
        blob = saved.json()["blob"]
        stale = await _call(
            world, "owner", "POST", "/Anna/edits", json={**ADD, "base_blob": "0" * 40}
        )
        assert stale.status_code == 409
        assert stale.json()["detail"]["note"]["blob"] == blob
        (entry,) = (await _call(world, "viewer", "GET", "/Anna/history")).json()[
            "entries"
        ]
        old = await _call(world, "viewer", "GET", f"/Anna/history/{entry['commit']}")
        assert "certificate" in old.json()["content"]
        copy = await _call(
            world, "editor", "POST", "", json={"name": "Ben", "copy_of": "Anna"}
        )
        assert copy.status_code == 201 and "certificate" in copy.json()["content"]
        renamed = await _call(world, "owner", "PATCH", "/Ben", json={"name": "Bea"})
        assert renamed.json()["id"] == copy.json()["id"]
        clash = await _call(world, "owner", "PATCH", "/Bea", json={"name": "Anna"})
        assert clash.status_code == 409
        listed = (await _call(world, "viewer", "GET", "")).json()
        assert [m["name"] for m in listed["memories"]] == ["Anna", "Bea"]
        assert "content" not in listed["memories"][0]
        assert listed["shared"] is True and listed["available"] is True
        gone = await _call(world, "owner", "DELETE", "/Bea")
        assert gone.status_code == 204
        assert (await _call(world, "owner", "GET", "/Bea")).status_code == 404
        path = f"memory/{copy.json()['id']}/MEMORY.md"
        assert world.forge.text(VAULT, path) is None
        for body in ({"name": ""}, {"name": "a/b"}, {"name": anna}):
            bad = await _call(world, "owner", "POST", "", json=body)
            assert bad.status_code == 422, body

    @pytest.mark.asyncio
    async def test_every_role_gets_exactly_its_rights(self, world):
        await _call(world, "owner", "POST", "", json={"name": "Anna"})
        rights = {
            "owner": (200, 200, True, True),
            "admin": (200, 200, True, True),
            "editor": (200, 200, True, False),
            "viewer": (200, 403, False, False),
            "stranger": (403, 403, None, None),
        }
        for who, (reads, writes, may_write, may_manage) in rights.items():
            assert (await _call(world, who, "GET", "/Anna")).status_code == reads, who
            edit = await _call(world, who, "POST", "/Anna/edits", json=ADD)
            assert edit.status_code == writes, who
            restore = await _call(world, who, "POST", "/Anna/restore", json={})
            assert restore.status_code == writes, who
            made = await _call(world, who, "POST", "", json={"name": f"by {who}"})
            assert made.status_code == (201 if writes == 200 else 403), who
            for method, body in (("PATCH", {"name": "Anna"}), ("DELETE", None)):
                if may_manage:
                    continue
                refused = await _call(world, who, method, "/Anna", json=body)
                assert refused.status_code == 403, (who, method)
            if may_write is not None:
                told = (await _call(world, who, "GET", "")).json()["permissions"]
                assert told == {
                    "create": may_write,
                    "write": may_write,
                    "manage": may_manage,
                }, who

    @pytest.mark.asyncio
    async def test_an_archived_project_is_read_and_not_written(self, world):
        await _call(world, "owner", "POST", "", json={"name": "Anna"})
        await world.db.execute(
            "UPDATE projects SET status='archived' WHERE id=$1", UUID(world.project)
        )
        told = (await _call(world, "owner", "GET", "")).json()["permissions"]
        assert told == {"create": False, "write": False, "manage": False}
        page = await _call(world, "owner", "GET", "/Anna")
        assert page.status_code == 200 and page.json()["writable"] is False
        edit = await _call(world, "owner", "POST", "/Anna/edits", json=ADD)
        assert edit.status_code == 409

    @pytest.mark.asyncio
    async def test_a_personal_project_opens_to_its_owner_alone(self, world):
        user = world.people["editor"]
        project = await _personal(world.db, user)
        await _vault(world.db, project, "own")
        made = await _call(world, "editor", "POST", "", project, json={"name": "Work"})
        assert made.status_code == 201
        listed = (await _call(world, "editor", "GET", "", project)).json()
        assert listed["shared"] is False
        for method, path, body in (
            ("GET", "", None),
            ("GET", "/Work", None),
            ("POST", "/Work/edits", ADD),
            ("DELETE", "/Work", None),
        ):
            answer = await _call(world, "admin", method, path, project, json=body)
            assert answer.status_code == 403, (method, path)

    @pytest.mark.asyncio
    async def test_a_persons_own_notes_are_not_here(self, world):
        user = world.people["editor"]
        project = await _personal(world.db, user)
        await _vault(world.db, project, "own")
        note = await pm.edit(
            user,
            memories.lines.operations_from([{"op": "add", "text": "Private"}]),
            writer="user",
            deps=world.deps,
        )
        assert "Private" in note.note.content
        row = await world.db.get_own_memory(user)
        listed = await _call(world, "editor", "GET", "", project)
        assert listed.json()["memories"] == [] and "Private" not in listed.text
        for ref in (row["id"], "Personal"):
            answer = await _call(world, "editor", "GET", f"/{ref}", project)
            assert answer.status_code == 404

    @pytest.mark.asyncio
    async def test_the_mcp_path_is_refused(self, world):
        await _make(world, "Anna")
        for path in ("", "/Anna"):
            answer = await _call(
                world, "owner", "GET", path, caller={"auth_method": "mcp"}
            )
            assert answer.status_code == 403

    @pytest.mark.asyncio
    async def test_a_memory_in_use_is_not_deleted_and_says_by_whom(self, world, home):
        await loop._officer(world.db, home, name="north")
        refused = await _call(world, "owner", "DELETE", "/north")
        assert refused.status_code == 409
        assert refused.json()["detail"]["officers"] == ["north"]
        shown = (await _call(world, "owner", "GET", "/north")).json()
        assert shown["officers"] == ["north"]

    @pytest.mark.asyncio
    async def test_a_project_without_a_vault_of_ours_says_why(self, world):
        project = str(
            await world.db.fetchval(
                "INSERT INTO projects (name) VALUES ('bare') RETURNING id"
            )
        )
        await _join(world.db, project, world.people["owner"], "owner")
        listed = (await _call(world, "owner", "GET", "", project)).json()
        assert listed["available"] is False and listed["reason"] == "no_vault"
        assert listed["permissions"]["create"] is False
        made = await _call(world, "owner", "POST", "", project, json={"name": "Anna"})
        assert made.status_code == 409


class TestRunRoles:
    @pytest.mark.asyncio
    async def test_the_role_is_the_current_one(self, world):
        async def role(who, project=world.project):
            return await run_memories.role_in_project(
                world.db, world.people[who], project
            )

        assert [await role(w) for w in ("owner", "editor", "viewer", "admin")] == [
            "owner",
            "editor",
            "viewer",
            "owner",
        ]
        assert await role("stranger") is None
        await world.db.execute(
            "UPDATE users SET is_approved=false WHERE id=$1",
            UUID(world.people["editor"]),
        )
        assert await role("editor") is None
        project = await _personal(world.db, world.people["viewer"])
        assert await role("admin", project) is None
        assert await role("viewer", project) == "owner"


@pytest.mark.asyncio
async def test_the_migration_carries_every_kind_of_old_row_over(pg):
    """0640 to 0642 on a database of the version before, with odd rows."""
    name = f"mig_{uuid4().hex[:12]}"
    admin = await asyncpg.connect(pg["dsn"])
    try:
        await admin.execute(f"CREATE DATABASE {name}")
    finally:
        await admin.close()
    dsn = pg["dsn"].rsplit("/", 1)[0] + f"/{name}"
    import shutil
    import tempfile

    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=4)
    try:
        with tempfile.TemporaryDirectory() as before:
            for path in MIGRATIONS.iterdir():
                if path.suffix == ".sql" and path.name < "0640":
                    shutil.copy(path, before)
            await run_migrations(pool, Path(before))

        async def person(*, default=True):
            user = await pool.fetchval(
                "INSERT INTO users (display_name, is_approved) VALUES ('p', true) RETURNING id"
            )
            project = None
            if default:
                project = await pool.fetchval(
                    "INSERT INTO projects (name, is_default) VALUES ('p', true) RETURNING id"
                )
                await pool.execute(
                    "UPDATE users SET default_project_id=$2 WHERE id=$1", user, project
                )
            return user, project

        async def note(user, content, blob, paused=False):
            await pool.execute(
                "INSERT INTO user_memories (user_id, content, blob_sha, commit_sha, "
                "branch, paused, last_writer) VALUES ($1,$2,$3,'c','main',$4,'agent')",
                user,
                content,
                blob,
                paused,
            )

        normal, only_paused, cleared, homeless, never = [
            await person(default=kind != "homeless")
            for kind in ("normal", "paused", "cleared", "homeless", "never")
        ]
        await note(normal[0], "- fact\n", "b1", paused=True)
        await note(only_paused[0], "", None, paused=True)
        await note(cleared[0], "", None)
        await note(homeless[0], "- kept behind\n", "b2")

        owner, _ = await person()
        shared = await pool.fetchval(
            "INSERT INTO projects (name) VALUES ('shared') RETURNING id"
        )

        async def officer(name):
            ids = {}
            for role in ("wake", "worker"):
                ids[role] = await pool.fetchval(
                    "INSERT INTO automations (owner_id, project_id, name, trigger_type, "
                    "cron_expr, expert, prompt, officer, officer_role) "
                    "VALUES ($1,$2,$3,'cron','0 * * * *','developer','p',$4,$5) RETURNING id",
                    owner,
                    shared,
                    f"{name} {role}",
                    name,
                    role,
                )
            return ids

        north, south = await officer("north"), await officer("south")
        await pool.execute(
            "INSERT INTO officer_memories (worker_id, content, blob_sha) "
            "VALUES ($1, '- open work\n', 'b3')",
            north["worker"],
        )
        talk = await pool.fetchval(
            "INSERT INTO threads (user_id, project_id, metadata) VALUES ($1,$2,"
            "jsonb_build_object('officer_talk', jsonb_build_object('automation_id', $3::text))) "
            "RETURNING id",
            owner,
            shared,
            str(north["worker"]),
        )
        plain = await pool.fetchval(
            "INSERT INTO threads (user_id, project_id) VALUES ($1,$2) RETURNING id",
            owner,
            shared,
        )
        jobs = {
            status: await pool.fetchval(
                "INSERT INTO jobs (description, status, user_id, project_id, "
                "automation_id, officer_role) VALUES ('d',$1,$2,$3,$4,'worker') RETURNING id",
                status,
                owner,
                shared,
                north["worker"],
            )
            for status in ("processing", "failed", "cancelled", "completed")
        }

        await run_migrations(pool, MIGRATIONS)

        async def own(user):
            return await pool.fetchrow(
                "SELECT * FROM agent_memories WHERE user_id=$1", user
            )

        row = await own(normal[0])
        assert row["content"] == "- fact\n" and row["blob_sha"] == "b1"
        assert row["path"] == "memory/MEMORY.md" and row["project_id"] == normal[1]
        for user, _project in (only_paused, cleared, homeless, never):
            assert await own(user) is None
        paused = await pool.fetch("SELECT id FROM users WHERE personal_memory_paused")
        assert {r["id"] for r in paused} == {normal[0], only_paused[0]}

        rows = {
            r["name"]: r
            for r in await pool.fetch(
                "SELECT * FROM agent_memories WHERE project_id=$1", shared
            )
        }
        assert set(rows) == {"north", "south"}
        assert rows["north"]["id"] == north["worker"]
        assert rows["north"]["path"] == f"memory/officers/{north['worker']}/MEMORY.md"
        assert rows["north"]["content"] == "- open work\n"
        assert rows["south"]["content"] == ""
        named = await pool.fetch("SELECT officer, memory_id FROM automations")
        assert {(r["officer"], r["memory_id"]) for r in named} == {
            ("north", north["worker"]),
            ("south", south["worker"]),
        }

        async def picked(table, ident):
            return await pool.fetchval(
                f"SELECT memory_id FROM {table} WHERE id=$1", ident
            )

        assert await picked("threads", talk) == north["worker"]
        assert await picked("threads", plain) is None
        # A person may resume one that failed or was cancelled.
        for status in ("processing", "failed", "cancelled"):
            assert await picked("jobs", jobs[status]) == north["worker"], status
        assert await picked("jobs", jobs["completed"]) is None

        # What the version before saves while this one starts comes over too.
        from orchestrator.database.repositories.agent_memories import (
            AgentMemoryRepository,
        )

        repository = AgentMemoryRepository(pool.acquire)
        assert await repository.copy_older_memory_rows() == 0
        await pool.execute(
            "UPDATE officer_memories SET content='- newer\n', blob_sha='b4', "
            "updated_at=$1",
            datetime.now(timezone.utc),
        )
        assert await repository.copy_older_memory_rows() == 1
        assert await repository.copy_older_memory_rows() == 0
        assert (await repository.get_memory(str(north["worker"])))["blob_sha"] == "b4"
    finally:
        await pool.close()


def test_the_routes_need_the_memory_scopes():
    from orchestrator.security.token_scopes import classify_route

    base = "/api/projects/{project_id}/memories"
    assert classify_route("GET", base) == "memory:read"
    assert classify_route("GET", base + "/{memory}/history") == "memory:read"
    for method, path in (
        ("POST", ""),
        ("PATCH", "/{memory}"),
        ("DELETE", "/{memory}"),
        ("POST", "/{memory}/edits"),
    ):
        assert classify_route(method, base + path) == "memory:write"
    assert TestClient

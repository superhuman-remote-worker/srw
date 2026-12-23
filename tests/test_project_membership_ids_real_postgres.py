"""Real PostgreSQL: which projects a caller belongs to, for the access checks.

``GET /api/projects`` pages, counts and composes its rows. An access check
needs only the ids, all of them, whatever state one project is in: a member of
120 projects used to lose the least recently updated ones, and one project
without an active manifest revision failed every check of its members.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException

pytest.importorskip("testcontainers.postgres")
from testcontainers.postgres import PostgresContainer  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402
from orchestrator.security.access import user_visible_project_ids  # noqa: E402
from orchestrator.services.grant_enforcement import grant_project_ids  # noqa: E402
from orchestrator.services.projects import list_projects  # noqa: E402

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/schema_current.sql"
)
PROJECT_COUNT = 120


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:  # pragma: no cover - env without a runtime
        pytest.skip(f"local PostgreSQL container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=2)
    await store.connect()
    try:
        yield store
    finally:
        await store.close()


async def _user(db) -> UUID:
    user_id = uuid4()
    await db.execute(
        "INSERT INTO users (id, display_name, email) VALUES ($1, 'u', $2)",
        user_id,
        f"{user_id}@example.test",
    )
    return user_id


async def _member_of(db, user_id: UUID, count: int) -> list[UUID]:
    """``count`` projects, the first one the least recently updated."""
    ids = [uuid4() for _ in range(count)]
    async with db.acquire() as conn:
        await conn.executemany(
            "INSERT INTO projects (id, name, updated_at) "
            "VALUES ($1, 'p', now() - make_interval(days => $2))",
            [(pid, count - index) for index, pid in enumerate(ids)],
        )
        await conn.executemany(
            "INSERT INTO project_members (project_id, user_id, role) "
            "VALUES ($1, $2, 'viewer')",
            [(pid, user_id) for pid in ids],
        )
    return ids


async def _without_active_revision(db, project_id: UUID) -> None:
    """Link the project to a manifest resource whose revision never activated."""
    resource_id = uuid4()
    await db.execute(
        """
        INSERT INTO srw_resources (id, kind, scope_kind, scope_name, name,
                                   linked_id, document, resolved, revision)
        VALUES ($1, 'Project', 'Catalog', 'default', $2, $3, '{}', '{}', 'r1')
        """,
        resource_id,
        str(project_id),
        project_id,
    )
    await db.execute(
        "UPDATE projects SET manifest_resource_id = $2 WHERE id = $1",
        project_id,
        resource_id,
    )


@pytest.mark.asyncio
async def test_every_membership_counts_past_the_hundredth(db):
    user_id = await _user(db)
    mine = await _member_of(db, user_id, PROJECT_COUNT)
    await _member_of(db, await _user(db), 1)
    caller = {"id": user_id, "is_admin": False}

    assert await user_visible_project_ids(caller, db) == set(mine)
    grants = await grant_project_ids(caller, dependencies=SimpleNamespace(store=db))
    assert set(grants) == {str(pid) for pid in mine}

    # The one the capped, most-recently-updated-first list left out: a token
    # scoped to it still reaches it, and its jobs are on the caller's list.
    oldest = mine[0]
    scoped = {**caller, "scopes": [f"project:{oldest}"]}
    assert await user_visible_project_ids(scoped, db) == {oldest}
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs (id, description, project_id) VALUES ($1, 'd', $2)",
        job_id,
        oldest,
    )
    page = await db.query_jobs(
        owner_user_id=str(user_id),
        visible_project_ids=[
            str(pid) for pid in await user_visible_project_ids(caller, db)
        ],
    )
    assert [str(row["id"]) for row in page.jobs] == [str(job_id)]


@pytest.mark.asyncio
async def test_a_project_without_an_active_revision_does_not_fail_the_check(db):
    user_id = await _user(db)
    healthy, damaged = await _member_of(db, user_id, 2)
    await _without_active_revision(db, damaged)

    assert await user_visible_project_ids({"id": user_id}, db) == {healthy, damaged}


@pytest.mark.asyncio
async def test_archived_projects_stay_visible_and_a_malformed_id_has_none(db):
    user_id = await _user(db)
    (archived,) = await _member_of(db, user_id, 1)
    await db.execute("UPDATE projects SET status = 'archived' WHERE id = $1", archived)

    assert await db.list_member_project_ids(str(user_id)) == [archived]
    assert await db.list_member_project_ids("not-a-uuid") == []


@pytest.mark.asyncio
@pytest.mark.parametrize("is_admin", [False, True])
async def test_the_project_list_shows_a_damaged_project_beside_the_others(
    db, caplog, is_admin
):
    """One project without an active revision used to answer 409 for the list."""
    user_id = await _user(db)
    healthy, damaged = await _member_of(db, user_id, 2)
    await _without_active_revision(db, damaged)

    with caplog.at_level("WARNING"):
        listed = await list_projects(
            caller={"id": user_id, "is_admin": is_admin},
            user_id=None,
            status=None,
            dependencies=SimpleNamespace(store=db),
        )

    rows = {row["id"]: row for row in listed}
    assert {healthy, damaged} <= set(rows)
    assert rows[damaged]["name"] == "p"
    assert "manifest" not in rows[damaged]
    assert str(damaged) in caplog.text
    # The project itself still says what is wrong with it.
    with pytest.raises(HTTPException) as excinfo:
        await db.get_project(str(damaged))
    assert excinfo.value.status_code == 409

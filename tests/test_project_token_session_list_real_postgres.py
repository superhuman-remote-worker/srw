"""The session list of a token restricted to one project, on a real PostgreSQL.

The list decides in one statement which sessions belong to the project;
``session_in_project`` decides it for one session at a time, from the row and
its mounts. The two must agree for every shape a session has been stored in,
so each case is asked both ways.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.services import thread_admission
from orchestrator.services.thread_project_authorization import session_in_project

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
MINE = UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
OTHER = UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")

#: name: (project column, [(mount kind, project)], metadata, in MINE only)
SHAPES = {
    "its project": (MINE, [], {}, True),
    "another project": (OTHER, [], {}, False),
    "no project": (None, [], {}, False),
    "column and its own mount": (MINE, [("project", MINE)], {}, True),
    "column and a second project": (
        MINE,
        [("project", MINE), ("project", OTHER)],
        {},
        False,
    ),
    "column and only another mount": (MINE, [("project_default", OTHER)], {}, False),
    "a repository is no project": (MINE, [("repo", OTHER)], {}, True),
    "a mount without a project": (MINE, [("project", None)], {}, True),
    "the column decides over old metadata": (
        MINE,
        [],
        {"project_ids": [str(OTHER)]},
        True,
    ),
    "another column with its mount": (OTHER, [("project", MINE)], {}, False),
    "mounts only": (None, [("project", MINE), ("project_default", MINE)], {}, True),
    "mounts of two projects": (
        None,
        [("project", MINE), ("project", OTHER)],
        {},
        False,
    ),
    "mounts decide over old metadata": (
        None,
        [("project", MINE)],
        {"project_ids": [str(OTHER)]},
        True,
    ),
    "another mount, own metadata": (
        None,
        [("project", OTHER)],
        {"project_ids": [str(MINE)]},
        False,
    ),
    "metadata only": (None, [], {"project_ids": [str(MINE)]}, True),
    "metadata twice": (None, [], {"project_ids": [str(MINE)] * 2}, True),
    "metadata with blanks": (None, [], {"project_ids": [None, "", str(MINE)]}, True),
    "metadata of two": (None, [], {"project_ids": [str(MINE), str(OTHER)]}, False),
    "metadata empty": (None, [], {"project_ids": []}, False),
    "metadata null": (None, [], {"project_ids": None}, False),
    "metadata not a list": (None, [], {"project_ids": str(MINE)}, False),
    "a repository and metadata": (
        None,
        [("repo", None)],
        {"project_ids": [str(MINE)]},
        True,
    ),
    "no metadata": (None, [], None, False),
}


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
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
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute("TRUNCATE threads, projects, users CASCADE")
    try:
        yield store
    finally:
        await store.close()


@pytest_asyncio.fixture
async def owner(db) -> UUID:
    user_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (id, display_name, email) VALUES ($1, 'u', $2)",
            user_id,
            f"{user_id}@example.test",
        )
        for project_id in (MINE, OTHER):
            await conn.execute(
                "INSERT INTO projects (id, name) VALUES ($1, $2)",
                project_id,
                str(project_id),
            )
    return user_id


async def _session(
    db: PostgresDB, owner: UUID, project, mounts, metadata, minutes=0, status="active"
) -> str:
    thread_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO threads (id, user_id, project_id, metadata, status, "
            "config_name, created_at) "
            "VALUES ($1, $2, $3, $4::jsonb, $5, 'session_base', $6)",
            thread_id,
            owner,
            project,
            None if metadata is None else json.dumps(metadata),
            status,
            T0 + timedelta(minutes=minutes),
        )
        for index, (kind, source) in enumerate(mounts):
            await conn.execute(
                "INSERT INTO thread_mounts "
                "(thread_id, mount_kind, target_path, source_kind, source_ref) "
                "VALUES ($1, $2, $3, $4, $5)",
                thread_id,
                kind,
                f"m{index}",
                "repo" if kind == "repo" else "project_folder",
                source,
            )
    return str(thread_id)


async def _listed(db, owner, **filters) -> list[dict]:
    """The first page of the owner's sessions."""
    return (await db.list_threads(user_id=str(owner), **filters))["threads"]


@pytest.mark.asyncio
async def test_the_list_agrees_with_the_rule_for_one_session(db, owner):
    ids = {
        name: await _session(db, owner, project, mounts, metadata)
        for name, (project, mounts, metadata, _inside) in SHAPES.items()
    }

    listed = {
        str(row["id"]) for row in await _listed(db, owner, token_project_id=str(MINE))
    }
    by_rule = {
        name
        for name, thread_id in ids.items()
        if await session_in_project(db, await db.get_thread(thread_id), MINE)
    }

    assert by_rule == {name for name, shape in SHAPES.items() if shape[3]}
    assert {name for name, thread_id in ids.items() if thread_id in listed} == by_rule


@pytest.mark.asyncio
async def test_without_such_a_token_every_session_is_listed(db, owner):
    for project, mounts, metadata, _inside in SHAPES.values():
        await _session(db, owner, project, mounts, metadata)

    assert len(await _listed(db, owner)) == len(SHAPES)


@pytest.mark.asyncio
async def test_newer_sessions_elsewhere_do_not_use_up_the_page(db, owner):
    mine = await _session(db, owner, MINE, [], {})
    for minute in range(1, 61):
        await _session(db, owner, OTHER, [], {}, minute)

    rows = await _listed(db, owner, token_project_id=str(MINE))

    assert [str(row["id"]) for row in rows] == [mine]


@pytest.mark.asyncio
async def test_the_other_filters_still_narrow(db, owner):
    ended = await _session(db, owner, MINE, [], {}, 1, status="ended")
    await _session(db, owner, MINE, [], {}, 2)

    rows = await _listed(db, owner, status="ended", token_project_id=str(MINE))
    assert [str(row["id"]) for row in rows] == [ended]
    assert (
        await _listed(db, owner, project_id=str(OTHER), token_project_id=str(MINE))
        == []
    )


@pytest.mark.parametrize("is_admin", [False, True])
@pytest.mark.parametrize(
    ("scopes", "titles"),
    [
        ([f"project:{MINE}"], {"its project"}),
        (["project:not-a-uuid"], set()),
        (["user"], {"its project", "another project", "no project"}),
        (None, {"its project", "another project", "no project"}),
    ],
    ids=["project token", "malformed project token", "user token", "browser"],
)
@pytest.mark.asyncio
async def test_the_route_answers_a_project_token_with_its_project_only(
    db, owner, scopes, titles, is_admin
):
    ids = {}
    for name in ("its project", "another project", "no project"):
        project, mounts, metadata, _inside = SHAPES[name]
        ids[await _session(db, owner, project, mounts, metadata)] = name

    answer = await thread_admission.list_threads(
        MagicMock(),
        dependencies=SimpleNamespace(
            store=db,
            resolve_cloud_session_url=lambda _thread: None,
            redact_thread_metadata=lambda thread: thread,
        ),
        user={"id": owner, "is_admin": is_admin, "scopes": scopes},
    )

    assert {ids[str(thread["id"])] for thread in answer["threads"]} == titles

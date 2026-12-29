"""An admin's "All data" session list, run against a real PostgreSQL schema.

``PostgresDB.list_threads(include_other_users=True)`` answers with the
caller's newest 50 sessions and every other user's newest 50, newest first.
The unit suite checks the statement's text; these cases run it against
``schema_current.sql`` in a throwaway PostgreSQL 15 container, so the
parenthesised ``UNION ALL`` with its two caps, the shared bind and the
filters are checked by the server that parses them.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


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
        await conn.execute("TRUNCATE threads, users CASCADE")
    try:
        yield store
    finally:
        await store.close()


async def _user(db: PostgresDB) -> UUID:
    user_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (id, display_name, email) VALUES ($1, 'u', $2)",
            user_id,
            f"{user_id}@example.test",
        )
    return user_id


async def _session(
    db: PostgresDB,
    owner: UUID | None,
    minutes: int,
    *,
    status: str = "active",
) -> str:
    thread_id = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO threads (id, user_id, status, config_name, created_at) "
            "VALUES ($1, $2, $3, 'session_base', $4)",
            thread_id,
            owner,
            status,
            T0 + timedelta(minutes=minutes),
        )
    return str(thread_id)


def _ids(rows: list[dict]) -> list[str]:
    return [str(row["id"]) for row in rows]


@pytest.mark.asyncio
async def test_an_admin_gets_every_users_sessions_newest_first(db):
    admin, alice, bob = await _user(db), await _user(db), await _user(db)
    mine = await _session(db, admin, 1)
    alices = await _session(db, alice, 3)
    bobs = await _session(db, bob, 2)

    rows = await db.list_threads(user_id=str(admin), include_other_users=True)

    assert _ids(rows) == [alices, bobs, mine]
    # The default answer is still the caller's own.
    assert _ids(await db.list_threads(user_id=str(admin))) == [mine]


@pytest.mark.asyncio
async def test_a_busy_fleet_never_pushes_the_admins_own_sessions_out(db):
    admin, other = await _user(db), await _user(db)
    mine = [await _session(db, admin, minute) for minute in range(3)]
    for minute in range(100, 160):
        await _session(db, other, minute)

    rows = await db.list_threads(user_id=str(admin), include_other_users=True)

    owners = [str(row["user_id"]) for row in rows]
    assert owners.count(str(other)) == 50
    assert set(mine) <= set(_ids(rows))
    assert len(rows) == 53
    created = [row["created_at"] for row in rows]
    assert created == sorted(created, reverse=True)


@pytest.mark.asyncio
async def test_the_status_filter_narrows_both_halves(db):
    admin, other = await _user(db), await _user(db)
    mine_ended = await _session(db, admin, 1, status="ended")
    await _session(db, admin, 2)
    others_ended = await _session(db, other, 3, status="ended")
    await _session(db, other, 4)

    rows = await db.list_threads(
        user_id=str(admin), status="ended", include_other_users=True
    )

    assert _ids(rows) == [others_ended, mine_ended]


@pytest.mark.asyncio
async def test_an_ownerless_session_is_listed_once(db):
    admin, other = await _user(db), await _user(db)
    orphan = await _session(db, None, 2)
    mine = await _session(db, admin, 1)
    others = await _session(db, other, 3)

    rows = await db.list_threads(user_id=str(admin), include_other_users=True)

    assert _ids(rows) == [others, orphan, mine]


@pytest.mark.asyncio
async def test_an_ownerless_session_is_in_no_users_own_list(db):
    """``require_thread_owner`` lets only an admin open one, so a user's list
    must not show its title either."""
    deleted, user = await _user(db), await _user(db)
    orphan = await _session(db, deleted, 2)
    mine = await _session(db, user, 1)
    async with db.acquire() as conn:
        await conn.execute("DELETE FROM users WHERE id = $1", deleted)
        assert (
            await conn.fetchval(
                "SELECT user_id FROM threads WHERE id = $1::uuid", orphan
            )
            is None
        )

    assert _ids(await db.list_threads(user_id=str(user))) == [mine]

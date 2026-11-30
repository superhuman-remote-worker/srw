"""Real-Postgres test: ``PostgresDB.list_users`` returns every user by default.

The admin Users page (``GET /api/admin/users``), the grants page's user picker
and ``GET /api/users`` list this whole table. A default ``LIMIT 100`` dropped
the newest users from all of them once a deployment had more than 100 users.
The query passes ``limit`` as ``LIMIT $1``; ``None`` binds NULL, which
PostgreSQL reads as no limit. Only a real server proves that binding.

Skips cleanly without ``testcontainers[postgres]`` or a container runtime,
like tests/test_atomic_job_context.py.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")

from orchestrator.database.postgres import PostgresDB  # noqa: E402

PG_IMAGE = "postgres:15"
USER_COUNT = 150


def _swap_db(dsn: str, dbname: str) -> str:
    head, _, tail = dsn.rpartition("/")
    query = "?" + tail.split("?", 1)[1] if "?" in tail else ""
    return f"{head}/{dbname}{query}"


@pytest.fixture(scope="module")
def pg_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - env without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        yield re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def db(pg_dsn):
    """A fresh database with a minimal ``users`` table holding 150 users."""
    dbname = f"list_users_{uuid4().hex[:12]}"
    admin = await asyncpg.connect(pg_dsn)
    try:
        await admin.execute(f'CREATE DATABASE "{dbname}"')
    finally:
        await admin.close()

    database = PostgresDB(
        _swap_db(pg_dsn, dbname), min_connections=1, max_connections=2
    )
    await database.connect()
    start = datetime(2026, 1, 1, tzinfo=timezone.utc)
    async with database.acquire() as conn:
        await conn.execute(
            """
            CREATE TABLE users (
                id uuid PRIMARY KEY,
                display_name text,
                avatar_color text,
                email text,
                default_project_id uuid,
                is_admin boolean DEFAULT false,
                can_use_vm boolean DEFAULT false,
                is_approved boolean DEFAULT true,
                approved_at timestamptz,
                approved_by uuid,
                created_at timestamptz NOT NULL
            )
            """
        )
        await conn.executemany(
            "INSERT INTO users (id, display_name, email, created_at) "
            "VALUES ($1, $2, $3, $4)",
            [
                (
                    uuid4(),
                    f"user-{n:03d}",
                    f"user-{n:03d}@example.invalid",
                    start + timedelta(minutes=n),
                )
                for n in range(USER_COUNT)
            ],
        )
    try:
        yield database
    finally:
        await database.disconnect()
        admin = await asyncpg.connect(pg_dsn)
        try:
            await admin.execute(f'DROP DATABASE IF EXISTS "{dbname}" WITH (FORCE)')
        finally:
            await admin.close()


@pytest.mark.asyncio
async def test_every_user_is_listed_past_one_hundred(db):
    users = await db.list_users()

    assert len(users) == USER_COUNT
    names = [user["display_name"] for user in users]
    assert names[0] == "user-000"
    # The newest user is the one a cap used to drop.
    assert names[-1] == f"user-{USER_COUNT - 1:03d}"


@pytest.mark.asyncio
async def test_an_explicit_limit_still_returns_the_oldest_first(db):
    users = await db.list_users(limit=10)

    assert [user["display_name"] for user in users] == [
        f"user-{n:03d}" for n in range(10)
    ]

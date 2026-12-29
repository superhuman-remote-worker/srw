"""Real PostgreSQL: a rotation keeps ``admin`` only for an owner who is an admin.

The refusal has to happen before the successor row exists, inside the same
transaction, which only a real server shows.
"""

from __future__ import annotations

from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")
from testcontainers.postgres import PostgresContainer  # noqa: E402

from orchestrator.database.postgres import PostgresDB  # noqa: E402

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/schema_current.sql"
)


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


@pytest_asyncio.fixture
async def db(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=2)
    await store.connect()
    try:
        yield store
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_the_admin_scope_is_renewed_only_for_an_admin(db):
    owner = uuid4()
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO users (id, display_name, email) VALUES ($1, 'o', 'o@x.test')",
            owner,
        )

    async def _mint(name, scopes):
        return await db.create_api_key(
            user_id=str(owner),
            name=name,
            token_hash=f"hash-{name}",
            token_prefix="ak_prefix12",
            last_four="abcd",
            scopes=scopes,
        )

    async def _rotate(source, digest, *, allow_admin_scope):
        return await db.rotate_api_key(
            old_id=str(source["id"]),
            user_id=str(owner),
            token_hash=digest,
            token_prefix="ak_prefix34",
            last_four="efgh",
            allow_admin_scope=allow_admin_scope,
        )

    admin_key = await _mint("admin-key", ["admin", "jobs:read"])
    plain_key = await _mint("plain-key", ["jobs:read"])

    with pytest.raises(PermissionError):
        await _rotate(admin_key, "refused", allow_admin_scope=False)
    keys = {str(k["id"]): k for k in await db.list_api_keys(str(owner))}
    assert set(keys) == {str(admin_key["id"]), str(plain_key["id"])}
    assert keys[str(admin_key["id"])]["superseded_by"] is None

    renewed = await _rotate(admin_key, "renewed", allow_admin_scope=True)
    assert renewed["scopes"] == ["admin", "jobs:read"]
    # A token without the scope rotates for anyone.
    plain = await _rotate(plain_key, "plain", allow_admin_scope=False)
    assert plain["scopes"] == ["jobs:read"]

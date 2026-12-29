"""Which note a title names, read from a real ``knowledge_index``.

``kb_write`` refuses a title that already names a note in force. When the note
under the title's plain id is archived or superseded, the note in force may
live under a suffixed id, and ``KnowledgeStore.find_note_in_force_by_title``
is what finds it.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "vector"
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


@pytest_asyncio.fixture
async def vector_pool(pg_dsn):
    pool = await asyncpg.create_pool(pg_dsn, min_size=1, max_size=2)
    try:
        await run_migrations(pool, VECTOR_MIGRATIONS)
        yield pool
    finally:
        await pool.close()


async def _note(pool, kb, note_id, title, status="active", path=True) -> None:
    await pool.execute(
        """
        INSERT INTO knowledge_index
            (note_id, project_id, kb_id, path, title, note_type, status, content)
        VALUES ($1, $2, $2, $3, $4, 'decision', $5, 'body')
        """,
        note_id,
        kb,
        f"knowledge/{note_id}.md" if path else None,
        title,
        status,
    )


@pytest.mark.asyncio
async def test_finds_only_the_note_in_force_that_carries_the_title(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb, other_kb = uuid.uuid4(), uuid.uuid4()
    await _note(vector_pool, kb, "foo", "Foo", "archived")
    await _note(vector_pool, kb, "foo-aaaaaa", "Foo", "superseded")
    # Looks like a suffix, but is another title.
    await _note(vector_pool, kb, "foo-facade", "Foo facade")
    await _note(vector_pool, other_kb, "foo-cccccc", "Foo")

    assert await store.find_note_in_force_by_title(kb, "foo") is None

    await _note(vector_pool, kb, "foo-bbbbbb", "Foo")
    found = await store.find_note_in_force_by_title(kb, "foo")

    assert found is not None
    assert found["id"] == "foo-bbbbbb"
    assert found["status"] == "active"
    assert found["content"] == "body"

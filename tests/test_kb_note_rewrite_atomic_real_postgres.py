"""A reindex that fails while rewriting a note keeps the note's old rows.

``replace_note_links`` and ``store_note_text`` delete a note's rows and insert
the new set. Whether the delete survives a failing insert is decided by
PostgreSQL, so both run on a real server here.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services.kb_reindex import note_fields  # noqa: E402
from shared.runtime.knowledge.chunker import chunk_note  # noqa: E402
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
async def pool(pg_dsn):
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as migrating:
        await run_migrations(migrating, VECTOR_MIGRATIONS)
    # The codec needs the vector type the migrations create.
    async with asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=2, init=register_vector
    ) as pool:
        yield pool


async def _note(store: KnowledgeStore, kb: uuid.UUID) -> uuid.UUID:
    return await store.upsert_kb_note(
        kb, "a", "knowledge/a.md", "a", "learning", "body", None, None
    )


@pytest.mark.asyncio
async def test_a_failing_link_insert_keeps_the_old_links(pool):
    store, kb = KnowledgeStore(db=pool, embedding_service=None), uuid.uuid4()
    row = await _note(store, kb)

    async def targets() -> list[str]:
        rows = await pool.fetch(
            "SELECT target_id FROM knowledge_links WHERE source_note_row = $1 "
            "ORDER BY target_id",
            row,
        )
        return [r["target_id"] for r in rows]

    await store.replace_note_links(row, kb, "a", ["b", "c"])
    assert await targets() == ["b", "c"]

    # PostgreSQL text holds no NUL, so the second of the new links is refused.
    with pytest.raises(asyncpg.PostgresError):
        await store.replace_note_links(row, kb, "a", ["d", "bad\x00link", "e"])
    assert await targets() == ["b", "c"]

    assert await store.replace_note_links(row, kb, "a", ["d", "e", "d"]) == 2
    assert await targets() == ["d", "e"]
    assert await store.replace_note_links(row, kb, "a", []) == 0
    assert await targets() == []


@pytest.mark.asyncio
async def test_a_note_is_stored_whole_or_not_at_all(pool):
    """Text, chunks and links are one transaction: a reader never sees a new
    text with old links, and a failure leaves the old note."""
    store, kb = KnowledgeStore(db=pool, embedding_service=None), uuid.uuid4()

    async def put(text: str, blob: str, links: list[str]):
        fields = note_fields("knowledge/a.md", {}, text)
        return await store.store_note_text(
            kb_id=kb,
            path="knowledge/a.md",
            fields=fields,
            body=text,
            blob_sha=blob,
            chunks=chunk_note(text),
            links=links,
            embedding_version="v1",
        )

    async def seen() -> tuple:
        row = await pool.fetchrow(
            "SELECT content, blob_sha, id FROM knowledge_index WHERE kb_id = $1", kb
        )
        chunks = await pool.fetch(
            "SELECT content FROM knowledge_chunks WHERE note_row = $1", row["id"]
        )
        links = await pool.fetch(
            "SELECT target_id FROM knowledge_links WHERE source_note_row = $1",
            row["id"],
        )
        return (
            row["content"],
            row["blob_sha"],
            [c["content"] for c in chunks],
            [x["target_id"] for x in links],
        )

    await put("# One", "sha-1", ["b"])
    before = await seen()
    assert before == ("# One", "sha-1", ["# One"], ["b"])
    # PostgreSQL text holds no NUL, so the last step is refused.
    with pytest.raises(asyncpg.PostgresError):
        await put("# Two", "sha-2", ["c", "bad\x00link"])
    assert await seen() == before
    await put("# Two", "sha-2", ["c"])
    assert await seen() == ("# Two", "sha-2", ["# Two"], ["c"])
    await put("", "sha-3", [])
    assert await seen() == ("", "sha-3", [], [])

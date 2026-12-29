"""The lifetime of a note belongs to the loop, on a real ``knowledge_index``.

Only a completed loop cycle gives a goal, plan, question or state note its
countdown (``age_moving_notes``). A note in a project without a loop therefore
has none, a loop that starts takes the older notes in with its first cycle, and
a loop that stops leaves the counters where they are.
"""

from __future__ import annotations

import re
import uuid
from datetime import timedelta
from pathlib import Path

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from shared.runtime.services.knowledge_store import (  # noqa: E402
    KnowledgeStore,
    age_moving_notes,
)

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
    # The vector type has to exist before a connection can register its codec.
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as plain:
        await run_migrations(plain, VECTOR_MIGRATIONS)
    pool = await asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=2, init=register_vector
    )
    try:
        yield pool
    finally:
        await pool.close()


async def _write(store, kb, note_id, note_type, status="active") -> None:
    """The write every note goes through: the file's row."""
    await store.upsert_kb_note(
        kb_id=kb,
        note_id=note_id,
        path=f"knowledge/{note_id}.md",
        title=note_id,
        note_type=note_type,
        content="body",
        blob_sha=None,
        embedding_version=None,
        status=status,
    )


async def _row(pool, kb, note_id):
    return await pool.fetchrow(
        "SELECT remaining_cycles, last_verified_cycle, status "
        "FROM knowledge_index WHERE kb_id = $1 AND note_id = $2",
        kb,
        note_id,
    )


@pytest.mark.asyncio
async def test_only_a_completed_cycle_gives_and_ages_a_lifetime(pool):
    store = KnowledgeStore(db=pool, embedding_service=None)
    kb, other = uuid.uuid4(), uuid.uuid4()
    await _write(store, kb, "state", "state")
    await _write(store, kb, "goal", "goal")
    await _write(store, kb, "decision", "decision")
    await _write(store, kb, "old-plan", "plan", status="superseded")
    await _write(store, other, "state", "state")

    # No loop yet: nothing has a lifetime.
    for note in ("state", "goal", "decision", "old-plan"):
        assert (await _row(pool, kb, note))["remaining_cycles"] is None

    assert await age_moving_notes(pool, str(kb)) == 2
    assert (await _row(pool, kb, "state"))["remaining_cycles"] == 1
    assert (await _row(pool, kb, "goal"))["remaining_cycles"] == 2
    assert (await _row(pool, kb, "decision"))["remaining_cycles"] is None
    assert (await _row(pool, kb, "old-plan"))["remaining_cycles"] is None
    assert (await _row(pool, other, "state"))["remaining_cycles"] is None

    # A rewrite keeps the countdown; a note written now joins at its own TTL.
    await _write(store, kb, "state", "state")
    await _write(store, kb, "late", "state")
    assert await store.decrement_ttl(kb) == 3
    assert (await _row(pool, kb, "late"))["remaining_cycles"] == 1
    stale = await store.get_stale_notes(kb)
    assert [n.note_id for n in stale] == ["state"]

    # Verified in cycle 9: the lifetime starts again and the cycle is recorded.
    assert await store.refresh_ttl(kb, stale, current_cycle=9) == 1
    row = await _row(pool, kb, "state")
    assert (row["remaining_cycles"], row["last_verified_cycle"]) == (2, 9)
    # A job outside the loop knows no cycle and keeps the last known one.
    await store.refresh_ttl(kb, stale)
    assert (await _row(pool, kb, "state"))["last_verified_cycle"] == 9


@pytest.mark.asyncio
async def test_an_archived_orphan_stays_archived_after_a_full_reindex(pool):
    """The pass changes rows without a file only, so no file brings one back."""
    from types import SimpleNamespace
    from unittest.mock import AsyncMock

    from orchestrator.services.kb_reindex import reindex_kb

    text = "---\nid: kept\ntype: decision\n---\n# Kept\n\nBody\n"
    gitea = AsyncMock()
    gitea.get_branch_head_sha.return_value = "head"
    gitea.list_tree.return_value = [
        {"path": "knowledge/another-name.md", "type": "blob", "sha": "s1"}
    ]
    gitea.get_file_content.side_effect = lambda repo, path, ref=None: text
    gitea.get_archive.side_effect = RuntimeError("no archive")

    async def embed_batch(texts):
        return [[0.1] * 4096 for _ in texts]

    embeddings = SimpleNamespace(
        model="qwen3-embedding-8b", expected_dimensions=4096, embed_batch=embed_batch
    )
    store = KnowledgeStore(db=pool, embedding_service=embeddings)
    kb = uuid.uuid4()
    for note_id in ("lost", "kept"):
        await pool.execute(
            """
            INSERT INTO knowledge_index
                (note_id, project_id, title, note_type, status, content, indexed_at)
            VALUES ($1, $2, 'T', 'learning', 'active', 'body', NOW() - $3::interval)
            """,
            note_id,
            kb,
            timedelta(hours=3),
        )

    async def run():
        return await reindex_kb(
            gitea_client=gitea,
            store=store,
            embedding_service=embeddings,
            kb_id=kb,
            repo_name="r",
            force_full=True,
        )

    statuses = "SELECT note_id, status FROM knowledge_index WHERE project_id = $1"
    first = await run()
    assert first["errors"] == 0, first
    assert first["reconciled"] == 1
    expected = {"lost": "archived", "kept": "active"}
    assert {r["note_id"]: r["status"] for r in await pool.fetch(statuses, kb)} == (
        expected
    )
    assert (await run())["errors"] == 0
    assert {r["note_id"]: r["status"] for r in await pool.fetch(statuses, kb)} == (
        expected
    )

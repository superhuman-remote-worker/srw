"""knowledge_index.description against a real pgvector (vector/0030).

kb_update re-renders a note's whole file from its row, and the row had no
description, so an explicit description given to kb_write became the body's
first sentence on the next update. These tests apply the real vector
migration chain from zero, then drive the real store SQL: the reindexer's
upsert writes the file's description and the two agent-facing readers return
it. Skips when testcontainers or a container runtime is unavailable
(test_knowledge_note_revisions.py idiom).
"""

from __future__ import annotations

import asyncio
import re
import uuid
from pathlib import Path

import pytest
import pytest_asyncio

pytest.importorskip("testcontainers.postgres")

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.database.postgres import PostgresDB  # noqa: E402
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402

# pgvector, not plain postgres: the vector migrations CREATE EXTENSION vector.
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
def migrated_dsn():
    from testcontainers.postgres import PostgresContainer

    container = PostgresContainer(PG_IMAGE)
    try:
        container.start()
    except Exception as exc:  # pragma: no cover - env without a runtime
        pytest.skip(f"no container runtime for testcontainers: {exc}")
    try:
        dsn = re.sub(
            r"^postgresql\+\w+://", "postgresql://", container.get_connection_url()
        )

        async def _migrate():
            import asyncpg

            pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
            try:
                await run_migrations(pool, VECTOR_MIGRATIONS)
            finally:
                await pool.close()

        asyncio.run(_migrate())
        yield dsn
    finally:
        container.stop()


@pytest_asyncio.fixture
async def store(migrated_dsn):
    db = PostgresDB(connection_string=migrated_dsn)
    await db.connect()
    try:
        yield KnowledgeStore(db=db, embedding_service=None)
    finally:
        await db.close()


async def _upsert(store, kb_id, description):
    await store.upsert_kb_note(
        kb_id=kb_id,
        note_id="chose-jwt",
        path="knowledge/chose-jwt.md",
        title="Chose JWT",
        note_type="decision",
        content="# Chose JWT\n\nWe use JWT.\n",
        blob_sha=None,
        embedding_version=None,
        description=description,
    )


@pytest.mark.asyncio
async def test_the_files_description_reaches_both_readers(store):
    kb_id = uuid.uuid4()
    description = r"Why JWT beat OAuth (see C:\docs\auth.md)."
    await _upsert(store, kb_id, description)

    note = await store.get_note_by_slug(kb_id, "chose-jwt")
    assert note["description"] == description
    rows = await store.list_notes_full(kb_id)
    assert [row["description"] for row in rows] == [description]


@pytest.mark.asyncio
async def test_a_reindex_replaces_it_and_a_file_without_one_clears_it(store):
    kb_id = uuid.uuid4()
    await _upsert(store, kb_id, "First summary.")
    await _upsert(store, kb_id, "Edited summary.")
    assert (await store.get_note_by_slug(kb_id, "chose-jwt"))[
        "description"
    ] == "Edited summary."

    # The file is the only source: no line means no description, not "keep".
    await _upsert(store, kb_id, None)
    assert (await store.get_note_by_slug(kb_id, "chose-jwt"))["description"] is None


@pytest.mark.asyncio
async def test_the_note_that_replaced_it_is_read_back(store):
    kb_id = uuid.uuid4()
    await store.upsert_kb_note(
        kb_id=kb_id,
        note_id="chose-jwt",
        path="knowledge/chose-jwt.md",
        title="Chose JWT",
        note_type="decision",
        content="# Chose JWT\n",
        blob_sha=None,
        embedding_version=None,
        status="superseded",
        superseded_by="chose-paseto",
    )

    note = await store.get_note_by_slug(kb_id, "chose-jwt")
    assert note["superseded_by"] == "chose-paseto"


@pytest.mark.asyncio
async def test_the_index_of_a_session_lists_what_holds_last_changed_first(store):
    kb_id = uuid.uuid4()

    async def add(
        note_id, *, description=None, status="active", day=1, note_type="learning"
    ):
        await store.upsert_kb_note(
            kb_id=kb_id,
            note_id=note_id,
            path=f"knowledge/{note_id}.md",
            title=note_id.title(),
            note_type=note_type,
            content=f"# {note_id.title()}\n\nThe text of {note_id}.\n",
            blob_sha=None,
            embedding_version=None,
            description=description,
            status=status,
        )
        await store.db.execute(
            "UPDATE knowledge_index SET changed_at = make_timestamptz(2026, 1, $3, 0, 0, 0) "
            "WHERE kb_id = $1 AND note_id = $2",
            kb_id,
            note_id,
            day,
        )

    await add("older", description="Said in one sentence.", day=1)
    await add("newer", day=2)
    await add("retired", status="archived", day=3)
    await add("replaced", status="superseded", day=4)
    await add("a-document", note_type="source", day=5)

    notes, total = await store.list_note_index(kb_id)
    assert total == 3
    assert [n["id"] for n in notes] == ["newer", "older", "a-document"]
    assert notes[0]["description"].strip() == "The text of newer."
    assert notes[1]["description"] == "Said in one sentence."

    first, total = await store.list_note_index(kb_id, limit=1)
    assert [n["id"] for n in first] == ["newer"] and total == 3
    assert await store.list_note_index(uuid.uuid4()) == ([], 0)

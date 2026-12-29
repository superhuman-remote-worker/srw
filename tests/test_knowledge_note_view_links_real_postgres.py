"""Real-Postgres proof for the linked notes of the note view.

``GET /api/projects/{project_id}/knowledge/{note_id}`` lists a note's direct
links from the ``knowledge_links`` table, through the same walk as the agent's
``kb_related``, on every install. These tests drive the shipped
``knowledge_operations.get_knowledge_note`` against a real server with the
vector migrations applied, with a graph handle that fails if it is asked.
"""

from __future__ import annotations

import re
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from fastapi import HTTPException  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services.knowledge_operations import (  # noqa: E402
    KnowledgeOperationDependencies,
    get_knowledge_note,
)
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


async def _seed(store, kb, links, *, status=None, titles=None, missing=()):
    """One note per id named in ``links`` (as a source or a target), written
    the way the reindexer writes it: upsert_kb_note, then replace_note_links.
    ``status`` / ``titles`` override per id; ids in ``missing`` get no note."""
    ids = sorted(set(links) | {t for targets in links.values() for t in targets})
    for nid in ids:
        if nid in missing:
            continue
        row = await store.upsert_kb_note(
            kb,
            nid,
            f"knowledge/{nid}.md",
            (titles or {}).get(nid, nid),
            "learning",
            "body",
            None,
            None,
            status=(status or {}).get(nid, "active"),
        )
        await store.replace_note_links(row, kb, nid, list(links.get(nid, [])))


def _no_graph():
    raise AssertionError("the note read must not ask Neo4j")


def _deps(pool):
    return KnowledgeOperationDependencies(
        store=MagicMock(),
        vector_db=pool,
        gitea_client=MagicMock(),
        logger=MagicMock(),
        graph=SimpleNamespace(get=_no_graph),
        knowledge_index=MagicMock(),
    )


@pytest.mark.asyncio
async def test_lists_direct_links_in_both_directions(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb = uuid.uuid4()
    await _seed(
        store,
        kb,
        {"a": ["b", "d", "r"], "c": ["a"], "d": ["a"], "b": ["far"]},
        status={"r": "resolved"},
        titles={"b": "Bravo", "c": "Charlie", "d": "Delta"},
    )

    result = await get_knowledge_note(str(kb), "a", dependencies=_deps(vector_pool))

    assert result["relationships"] == [
        {
            "type": "references",
            "direction": "outgoing",
            "target": "b",
            "target_title": "Bravo",
            "target_type": "learning",
            "target_type_derived": False,
        },
        {
            "type": "references",
            "direction": "incoming",
            "target": "c",
            "target_title": "Charlie",
            "target_type": "learning",
            "target_type_derived": False,
        },
        {
            "type": "references",
            "direction": "both",
            "target": "d",
            "target_title": "Delta",
            "target_type": "learning",
            "target_type_derived": False,
        },
    ]
    assert result["relationships_total"] == 3
    assert result["note_id"] == "a"
    assert "embedding" not in result


@pytest.mark.asyncio
async def test_a_note_without_links_has_an_empty_list(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb = uuid.uuid4()
    await _seed(store, kb, {"a": []})

    result = await get_knowledge_note(str(kb), "a", dependencies=_deps(vector_pool))

    assert result["relationships"] == []
    assert result["relationships_total"] == 0


@pytest.mark.asyncio
async def test_more_than_a_hundred_links_are_cut_and_counted(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb = uuid.uuid4()
    await _seed(store, kb, {"a": [f"t{i:03d}" for i in range(1, 121)]})

    result = await get_knowledge_note(str(kb), "a", dependencies=_deps(vector_pool))

    assert len(result["relationships"]) == 100
    assert result["relationships"][0]["target"] == "t001"
    assert result["relationships_total"] == 120


@pytest.mark.asyncio
async def test_a_row_without_kb_id_reads_links_by_the_project_id(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb = uuid.uuid4()
    await _seed(store, kb, {"a": ["b"]})
    await vector_pool.execute(
        "UPDATE knowledge_index SET kb_id = NULL "
        "WHERE project_id = $1 AND note_id = 'a'",
        kb,
    )

    result = await get_knowledge_note(str(kb), "a", dependencies=_deps(vector_pool))

    assert result["note_id"] == "a"
    assert [r["target"] for r in result["relationships"]] == ["b"]


@pytest.mark.asyncio
async def test_a_failed_link_read_returns_the_note_with_an_empty_list(vector_pool):
    store = KnowledgeStore(db=vector_pool, embedding_service=None)
    kb = uuid.uuid4()
    await _seed(store, kb, {"a": ["b"]})
    deps = _deps(vector_pool)

    with patch(
        "shared.runtime.services.knowledge_store.KnowledgeStore.walk_related_notes",
        new=AsyncMock(side_effect=RuntimeError("boom")),
    ):
        result = await get_knowledge_note(str(kb), "a", dependencies=deps)

    assert result["relationships"] == []
    assert result["relationships_total"] == 0
    deps.logger.warning.assert_called_once()


@pytest.mark.asyncio
async def test_an_unknown_note_is_still_404(vector_pool):
    kb = uuid.uuid4()

    with pytest.raises(HTTPException) as exc_info:
        await get_knowledge_note(str(kb), "a", dependencies=_deps(vector_pool))

    assert exc_info.value.status_code == 404

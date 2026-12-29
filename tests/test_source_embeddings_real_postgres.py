"""A registered source is embedded behind the tool call, on a real vector store.

The row, its number and citing do not wait for the embedding service. The end
of a job or session waits for a bounded time; what is not done by then is
stopped and stays a source without embedding rows, which is what
``scripts/backfill_source_embeddings.py`` looks for.
"""

from __future__ import annotations

import asyncio
import copy
import json
import runpy
import uuid
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
import pytest_asyncio

from agent.core.source_embeddings import MAX_PARALLEL
from agent.tools.context import ToolContext
from agent.tools.research.search import Result
from agent.tools.research.web import create_web_tools
from orchestrator.database.migrate import run_migrations

ROOT = Path(__file__).resolve().parents[1]
VECTOR_MIGRATIONS = ROOT / "src/orchestrator/database/migrations/vector"
BACKFILL = runpy.run_path(
    str(ROOT / "scripts/backfill_source_embeddings.py"), run_name="backfill"
)


@pytest.fixture(scope="module")
def vector_dsn():
    testcontainers = pytest.importorskip("testcontainers.postgres")
    container = testcontainers.PostgresContainer("pgvector/pgvector:pg16")
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for the source embedding test: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2://", "postgresql://", 1
        )
    finally:
        container.stop()


@pytest_asyncio.fixture
async def vector_db(vector_dsn):
    from agent.database.postgres_db import PostgresDB

    async with asyncpg.create_pool(vector_dsn, min_size=1, max_size=2) as pool:
        await run_migrations(pool, VECTOR_MIGRATIONS)
    db = PostgresDB(connection_string=vector_dsn)
    await db.connect()
    try:
        yield db
    finally:
        await db.close()


class _EmbeddingService:
    """Answers only when ``open`` is set; counts what runs at the same time."""

    model = "original"
    expected_dimensions = 4096

    def __init__(self):
        self.open = asyncio.Event()
        self.running = self.most = self.calls = 0
        self.error: Exception | None = None

    async def embed_batch(self, texts):
        self.calls += 1
        self.running += 1
        self.most = max(self.most, self.running)
        try:
            await self.open.wait()
            if self.error:
                raise self.error
            return [[0.1] * 4096 for _ in texts]
        finally:
            self.running -= 1

    async def embed_query(self, _text):
        return [0.1] * 4096


@pytest.fixture
def service(monkeypatch):
    from shared.runtime.services import embedding_service

    service = _EmbeddingService()
    monkeypatch.setattr(embedding_service, "get_embedding_service", lambda: service)
    return service


def _context(vector_db) -> ToolContext:
    return ToolContext(vector_db=vector_db, _job_id=str(uuid.uuid4()))


async def _register(context, url="https://a.example/"):
    source_id, error = await asyncio.wait_for(
        context.get_or_register_web_source(
            url, name="A", content=f"Records are kept for ten years. {uuid.uuid4()}"
        ),
        timeout=5,
    )
    assert error is None
    return source_id


async def _rows(vector_db, context) -> int:
    return await vector_db.fetchval(
        "SELECT count(*) FROM source_embeddings WHERE job_id = $1",
        uuid.UUID(context.job_id),
    )


async def _state(vector_db, source_id) -> dict:
    return json.loads(
        await vector_db.fetchval(
            "SELECT COALESCE(metadata->'embedding_state', '{}'::jsonb)::text "
            "FROM sources WHERE id = $1",
            source_id,
        )
    )


async def _backfill_finds(vector_db, context) -> list[int]:
    rows = await vector_db.fetch(BACKFILL["CANDIDATES_SQL"], "original:4096:c1")
    return [r["source_id"] for r in rows if str(r["job_id"]) == context.job_id]


@pytest.mark.asyncio
async def test_a_search_answers_while_its_sources_are_still_embedding(
    vector_db, service, monkeypatch
):
    context = _context(vector_db)
    urls = [f"https://a.example/{n}" for n in range(6)]
    adapter = SimpleNamespace(
        ops=frozenset({"search"}),
        provider="fake",
        search=lambda *_a, **_k: [
            Result(title="T", url=u, snippet=f"{u} {uuid.uuid4()}") for u in urls
        ],
    )
    monkeypatch.setattr(
        "agent.tools.research.web._research_adapter",
        lambda _context, capability: adapter if capability == "search" else None,
    )
    (search,) = [t for t in create_web_tools(context) if t.name == "web_search"]

    answer = await asyncio.wait_for(search.ainvoke({"query": "q"}), timeout=5)

    assert "6 archived as citation sources" in answer
    for url in urls:
        source_id = context._source_registry[url]
        assert f"Source ID: {source_id} (archived)" in answer
    assert await _rows(vector_db, context) == 0
    service.open.set()
    assert await context.source_embeddings.settle(5) == 0
    assert await _rows(vector_db, context) == 6
    assert (await _state(vector_db, source_id))["status"] == "complete"
    assert service.most == MAX_PARALLEL


@pytest.mark.asyncio
async def test_a_source_can_be_cited_while_it_is_embedding(vector_db, service):
    context = _context(vector_db)
    source_id = await _register(context)
    engine = context.get_citation_engine()

    result = await engine.cite_web(
        claim="Records are kept ten years",
        source_id=source_id,
        quote_context="Records are kept for ten years.",
        locator={"accessed_at": "2026-12-23"},
        verbatim_quote="kept for ten years",
    )

    assert (await engine.get_citation(result.citation_id)).source_id == source_id
    # Naming the page again is the same source, and it is not embedded twice.
    assert (await context.get_or_register_web_source("https://a.example/"))[
        0
    ] == source_id
    assert service.calls == 1
    service.open.set()
    await context.source_embeddings.settle(5)


@pytest.mark.asyncio
async def test_a_semantic_search_waits_for_what_was_just_registered(vector_db, service):
    context = _context(vector_db)
    source_id = await _register(context)
    search = asyncio.create_task(
        context.get_citation_engine().search_library("retention", mode="semantic")
    )
    await asyncio.sleep(0.05)
    assert not search.done()

    service.open.set()

    found = await asyncio.wait_for(search, timeout=5)
    assert [hit.source_id for hit in found.results] == [source_id]


@pytest.mark.asyncio
async def test_a_failed_embedding_is_recorded_on_the_source(vector_db, service):
    context = _context(vector_db)
    service.error = RuntimeError("the embedding service said no")
    service.open.set()
    source_id = await _register(context)
    await context.source_embeddings.settle(5)

    state = await _state(vector_db, source_id)
    assert (state["status"], state["reason_type"]) == ("failed", "error")
    assert "said no" in state["reason"]
    assert await _backfill_finds(vector_db, context) == [source_id]


@pytest.mark.asyncio
async def test_the_end_stops_what_is_not_done_and_the_backfill_finds_it(
    vector_db, service
):
    """Those of a subagent too, and also the ones still waiting for a slot."""
    context = _context(vector_db)
    child = copy.copy(context)
    child.citation_engine = None
    child._source_registry = {}
    ids = [await _register(context, f"https://a.example/{n}") for n in range(3)]
    ids += [await _register(child, f"https://b.example/{n}") for n in range(3)]
    async with asyncio.timeout(10):
        while service.calls < MAX_PARALLEL:
            await asyncio.sleep(0.005)
    await asyncio.sleep(0.05)
    assert service.calls == MAX_PARALLEL

    assert await context.source_embeddings.settle(0.05) == len(ids)

    assert service.running == 0
    for source_id in ids:
        state = await _state(vector_db, source_id)
        assert (state["status"], state["reason_type"]) == ("failed", "interrupted")
    assert await _backfill_finds(vector_db, context) == ids


@pytest.mark.asyncio
async def test_an_embedding_stopped_while_writing_leaves_no_half_of_it(
    vector_db, service
):
    context = _context(vector_db)
    engine = context.get_citation_engine()
    engine._chunker = MagicMock(chunk=lambda text: [text, "second chunk"])
    service.embed_batch = AsyncMock(return_value=[[0.1] * 4096, [0.1] * 3])

    source_id = await _register(context)
    await context.source_embeddings.settle(5)

    assert await _rows(vector_db, context) == 0
    assert (await _state(vector_db, source_id))["status"] == "failed"


@pytest.mark.asyncio
async def test_citation_search_and_registration_use_the_current_stamp(
    vector_db, service
):
    context = _context(vector_db)
    engine = context.get_citation_engine()
    service.open.set()
    text = f"An old source {uuid.uuid4()}"
    old = await engine.add_custom_source("Old", text)
    legacy = await _register(context)
    await context.source_embeddings.settle(5)
    await vector_db.execute(
        "UPDATE source_embeddings SET embedding_version = NULL WHERE source_id = $1",
        legacy,
    )

    async def found():
        answer = await engine.search_library("retention", mode="semantic")
        return {hit.source_id for hit in answer.results}

    assert await found() == {old.id, legacy}
    assert await _backfill_finds(vector_db, context) == [legacy]
    service.expected_dimensions = 768
    new = await _register(context, "https://new.example/")
    await context.source_embeddings.settle(5)
    assert await found() == {new}
    assert set(await _backfill_finds(vector_db, context)) == {legacy, new}
    assert (await engine.add_custom_source("Old", text)).id == old.id
    await context.source_embeddings.settle(5)
    assert await found() == {old.id, new}
    assert service.calls == 4
    await engine.add_custom_source("Old", text)
    await context.source_embeddings.settle(5)
    assert service.calls == 4
    service.expected_dimensions = 4096
    assert await found() == {legacy}


@pytest.mark.asyncio
async def test_backfill_replaces_an_old_stamp_once(
    vector_db, vector_dsn, service, monkeypatch
):
    context = _context(vector_db)
    service.open.set()
    source_id = await _register(context)
    await context.source_embeddings.settle(5)
    service.expected_dimensions = 768
    monkeypatch.setattr(
        "shared.runtime.services.embedding_service.EmbeddingService", lambda: service
    )
    monkeypatch.setenv("VECTOR_DB_URL", vector_dsn)
    monkeypatch.setattr("sys.argv", ["backfill"])
    assert await BACKFILL["main"]() == 0
    assert service.calls == 1
    monkeypatch.setattr("sys.argv", ["backfill", "--apply"])
    assert await BACKFILL["main"]() == 0
    assert (
        await vector_db.fetchval(
            "SELECT embedding_version FROM source_embeddings WHERE job_id = $1 AND source_id = $2",
            uuid.UUID(context.job_id),
            source_id,
        )
        == "original:768:c1"
    )
    calls = service.calls
    assert await BACKFILL["main"]() == 0
    assert service.calls == calls


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["web", "document"])
async def test_cached_source_reembeds_archived_text(vector_db, service, kind, tmp_path):
    context = _context(vector_db)
    service.open.set()
    if kind == "web":
        source_id = await _register(context)
    else:
        path = tmp_path / "records.txt"
        path.write_text(f"First records {uuid.uuid4()}")
        source_id = await context.get_or_register_doc_source(str(path))
        path.write_text("New document")
    await context.source_embeddings.settle(5)
    await vector_db.execute(
        "UPDATE source_embeddings SET embedding_version=NULL WHERE source_id=$1",
        source_id,
    )
    service.expected_dimensions = 768
    if kind == "web":
        assert await context.get_or_register_web_source("https://a.example/") == (
            source_id,
            None,
        )
    else:
        assert await context.get_or_register_doc_source(str(path)) == source_id
    await context.source_embeddings.settle(5)
    hits = await context.get_citation_engine().search_library(
        "records", mode="semantic"
    )
    assert [r.source_id for r in hits.results] == [source_id]
    assert service.calls == 2


@pytest.mark.asyncio
async def test_registration_during_embedding_keeps_latest_model(
    vector_db, service, monkeypatch
):
    context = _context(vector_db)
    engine = context.get_citation_engine()
    text = f"Document {uuid.uuid4()}"
    source_id = (await engine.add_custom_source("A", text)).id
    async with asyncio.timeout(5):
        while not service.calls:
            await asyncio.sleep(0.01)
    new = _EmbeddingService()
    new.expected_dimensions = 768
    new.open.set()
    monkeypatch.setattr(
        "shared.runtime.services.embedding_service.get_embedding_service", lambda: new
    )
    assert (await engine.add_custom_source("A", text)).id == source_id
    service.open.set()
    assert await context.source_embeddings.settle(5) == 0
    hits = await engine.search_library("document", mode="semantic")
    assert [r.source_id for r in hits.results] == [source_id]
    assert new.calls == 1


@pytest.mark.asyncio
async def test_incomplete_citation_batch_is_retried(vector_db, monkeypatch):
    from shared.runtime.services.embedding_service import EmbeddingService

    service = EmbeddingService(
        model="short", api_key="fixture", expected_dimensions=768
    )
    create = service._client.embeddings.create = AsyncMock(
        return_value=SimpleNamespace(
            data=[SimpleNamespace(index=0, embedding=[0.1] * 768)]
        )
    )
    monkeypatch.setattr(
        "shared.runtime.services.embedding_service.get_embedding_service",
        lambda: service,
    )
    context = _context(vector_db)
    engine = context.get_citation_engine()
    engine._chunker = MagicMock(chunk=lambda text: [text, "second chunk"])
    text = f"Document {uuid.uuid4()}"
    for _ in range(2):
        source_id = (await engine.add_custom_source("A", text)).id
        await context.source_embeddings.settle(5)
        assert await _rows(vector_db, context) == 0
        assert (await _state(vector_db, source_id))["status"] == "failed"
    assert create.await_count == 2

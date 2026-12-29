"""A note is stored with its write; its vectors follow.

Real pgvector, the real store, reindexer, worker and search functions; only the
embedding server and the forge are stand-ins. (knowledge base API, §6.4)
"""

from __future__ import annotations

import asyncio
import hashlib
import re
import uuid
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.services import kb_embedder  # noqa: E402
from orchestrator.services import kb_materialize as km
from orchestrator.services.kb_embedder import KbEmbedder, embed_due_notes  # noqa: E402
from orchestrator.services.kb_reindex import (  # noqa: E402
    KbRepoRef,
    index_single_note,
    reindex_kb,
)
from shared.runtime.knowledge.note_changes import NoteChange  # noqa: E402
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402
from tests._forge_fake import ForgeFake, blob_id  # noqa: E402

PG_IMAGE = "pgvector/pgvector:pg15"
VECTOR_MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/vector"
)
REPO = "project-demo-knowledge"
REF = KbRepoRef(forge="gitea", repo_url="", owner="", repo=REPO, branch="main")
PATH = "knowledge/plants.md"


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
    async with asyncpg.create_pool(pg_dsn, min_size=1, max_size=2) as plain:
        await run_migrations(plain, VECTOR_MIGRATIONS)
    pool = await asyncpg.create_pool(
        pg_dsn, min_size=1, max_size=8, init=register_vector
    )
    try:
        await pool.execute("DELETE FROM knowledge_index")
        yield pool
    finally:
        await pool.close()


class Embeddings:
    """A stand-in for the embedding server: a vector per text, on demand."""

    expected_dimensions = 4096

    def __init__(self, model="model-a"):
        self.model = model
        self.texts: list[str] = []
        self.down = False
        self.hang = False
        self.refuse = None
        self.during = None

    @staticmethod
    def vector(text: str) -> list[float]:
        seed = hashlib.sha256(text.encode()).digest()
        return [seed[i % 32] / 255 + 0.01 for i in range(4096)]

    async def embed_batch(self, texts):
        if self.hang:
            await asyncio.sleep(3600)
        if self.down or (self.refuse and any(self.refuse in t for t in texts)):
            raise RuntimeError("the server is down")
        if self.during is not None:
            hook, self.during = self.during, None
            await hook()
        self.texts.extend(texts)
        return [self.vector(t) for t in texts]

    async def embed_query(self, text):
        return (await self.embed_batch([text]))[0]


class Desk:
    def __init__(self, pool):
        self.pool = pool
        self.kb = uuid.uuid4()
        self.forge = ForgeFake()
        self.forge.add_repo(REPO)
        self.embeddings = Embeddings()
        self.store = KnowledgeStore(db=pool, embedding_service=None)
        self.ledger = AsyncMock()

    async def sweep(self, **kw):
        with patch.object(
            self.forge,
            "get_branch_head_sha",
            AsyncMock(return_value=self.forge.repos[REPO].commits[-1].sha),
            create=True,
        ):
            return await reindex_kb(
                gitea_client=_Reads(self.forge),
                store=self.store,
                embedding_service=kw.pop("embeddings", self.embeddings),
                kb_id=self.kb,
                repo_name=REPO,
                **kw,
            )

    async def embed(self, embeddings=None):
        return await embed_due_notes(self.store, embeddings or self.embeddings)

    async def change(self, change, *, slug="plants", store=None, **kw):
        """An agent's change through the real function, commit and store."""
        self.ledger.begin_knowledge_materialization.return_value = {
            "id": uuid.uuid4(),
            "attempt_claimed": True,
        }
        self.ledger.finish_knowledge_materialization.side_effect = (
            lambda _id, *, canonical, **_: {
                "canonical_state": "canonical" if canonical else "failed"
            }
        )
        return await km.materialize_knowledge_change(
            postgres_db=self.ledger,
            gitea_client=self.forge,
            project_id=str(self.kb),
            slug=slug,
            change=change,
            store=store or self.store,
            embedding_service=self.embeddings,
            **kw,
        )

    async def row(self, path=PATH):
        return await self.pool.fetchrow(
            "SELECT content, blob_sha, embedding_version, embedding IS NOT NULL AS "
            "centroid, embed_attempts, embed_after > NOW() AS waits, embed_error, id "
            "FROM knowledge_index WHERE kb_id = $1 AND path = $2",
            self.kb,
            path,
        )

    async def chunks(self, path=PATH):
        return await self.pool.fetch(
            "SELECT c.chunk_ix, c.content, c.embedding IS NOT NULL AS has, c.id, "
            "c.embedding_version FROM knowledge_chunks c JOIN knowledge_index ki "
            "ON ki.id = c.note_row WHERE ki.kb_id = $1 AND ki.path = $2 "
            "ORDER BY c.chunk_ix",
            self.kb,
            path,
        )

    async def found(self, query, embeddings=None):
        embeddings = embeddings or self.embeddings
        from shared.runtime.knowledge.chunker import embedding_version_for_service

        hits = await KnowledgeStore(
            db=self.pool, embedding_service=embeddings
        ).search_chunks(
            [self.kb],
            query,
            embedding_version=embedding_version_for_service(embeddings),
        )
        return [hit.note_id for hit in hits]


class _Reads:
    """The forge as the sweep reads it: the tree and one file at a commit."""

    def __init__(self, forge):
        self.forge = forge

    def __getattr__(self, name):
        return getattr(self.forge, name)

    async def list_tree(self, repo, _ref):
        return await self.forge.list_tree(repo, "main")

    async def get_file_content(self, repo, path, ref=None):
        return await self.forge.get_file_content(repo, path)

    async def download_repo_archive(self, *_a, **_k):
        return False


@pytest_asyncio.fixture
async def desk(pool, monkeypatch):
    # All concurrent writers share the same repository.
    monkeypatch.setattr(km, "resolve_kb_repo", AsyncMock(return_value=REF))
    monkeypatch.setattr(km, "pause_before_attempt", AsyncMock())
    return Desk(pool)


def note(*sections: str, title="Plants", tags="[garden]") -> str:
    return f"---\ntags: {tags}\n---\n# {title}\n\n" + "\n\n".join(
        f"## Part {i}\n\n{text}" for i, text in enumerate(sections)
    )


class TestStoredAtOnce:
    @pytest.mark.asyncio
    async def test_a_sessions_question_no_longer_belongs_to_the_job(self, desk):
        from orchestrator.services.job_records import fetch_job_knowledge_note_ids

        job = {"id": str(uuid.uuid4()), "project_id": str(desk.kb)}
        session = uuid.uuid4()
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        await desk.sweep()
        await desk.change(NoteChange(append="Repot the basil"), job_id=job["id"])
        assert await fetch_job_knowledge_note_ids(desk.pool, job) == ["plants"]

        await desk.change(
            NoteChange(append="Which pot?", tags_add=("user-question",)),
            session_id=str(session),
        )
        assert await fetch_job_knowledge_note_ids(desk.pool, job) == []
        desk.forge.write_outside(REPO, PATH, note("Use the red pot"))
        assert (await desk.sweep())["upserted"] == 1
        assert (
            await desk.pool.fetchval(
                "SELECT job_id FROM knowledge_index WHERE kb_id = $1 AND path = $2",
                desk.kb,
                PATH,
            )
            == session
        )

    @pytest.mark.asyncio
    async def test_a_write_is_found_by_its_words_before_any_vector(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        assert (await desk.sweep())["status"] == "completed"
        desk.embeddings.hang = True  # nobody waits for it
        result = await asyncio.wait_for(
            desk.change(NoteChange(append="Repot the monstera")), 10
        )
        assert (result["indexed"], result["embedding"]) == (True, "pending")
        row = await desk.row()
        assert "monstera" in row["content"]
        assert (
            row["blob_sha"] == result["version"] == blob_id(desk.forge.text(REPO, PATH))
        )
        assert row["embedding_version"] is None
        desk.embeddings.hang = False
        assert await desk.found("monstera") == ["plants"]

    @pytest.mark.asyncio
    async def test_the_worker_adds_the_vectors(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns", "Repot"))
        await desk.sweep()
        assert desk.embeddings.texts == []
        assert await desk.store.has_notes_to_embed()
        assert await desk.embed() == (1, False)
        assert "Water the ferns" in "".join(desk.embeddings.texts)
        row = await desk.row()
        assert row["embedding_version"] and row["centroid"]
        assert row["embed_attempts"] is None
        assert all(c["has"] for c in await desk.chunks())
        assert not await desk.store.has_notes_to_embed()
        assert await desk.embed() == (0, False)

    @pytest.mark.asyncio
    async def test_without_an_embedding_model_notes_are_complete_too(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        assert (await desk.sweep(embeddings=None))["status"] == "completed"
        assert (await desk.sweep(embeddings=None))["status"] == "up-to-date"
        hits = await desk.store.search_chunks([desk.kb], "ferns")
        assert [hit.note_id for hit in hits] == ["plants"]
        # A model is set up later: the notes get their vectors, no file is read.
        reads = desk.forge.reads
        await desk.sweep()
        assert desk.forge.reads == reads + 1  # the file list
        await desk.embed()
        assert (await desk.row())["embedding_version"]


class TestVectorsAreKept:
    LONG = [" ".join([f"word{i}{n}" for n in range(300)]) for i in range(6)]

    @pytest.mark.asyncio
    async def test_a_line_added_costs_one_vector(self, desk):
        desk.forge.write_outside(REPO, PATH, note(*self.LONG))
        await desk.sweep()
        await desk.embed()
        before = await desk.chunks()
        assert len(before) > 3
        desk.embeddings.texts.clear()
        await desk.change(NoteChange(append="One more line"))
        await desk.embed()
        assert len(desk.embeddings.texts) == 1
        after = await desk.chunks()
        assert [c["id"] for c in after[: len(before) - 1]] == [
            c["id"] for c in before[:-1]
        ]
        assert all(c["has"] for c in after)

    @pytest.mark.asyncio
    async def test_a_section_put_first_moves_the_others(self, desk):
        desk.forge.write_outside(REPO, PATH, note(*self.LONG))
        await desk.sweep()
        await desk.embed()
        before = {c["content"]: c["id"] for c in await desk.chunks()}
        desk.embeddings.texts.clear()
        text = note(*self.LONG).replace(
            "## Part 0", "## New\n\nnew " * 200 + "\n\n## Part 0"
        )
        desk.forge.write_outside(REPO, PATH, text)
        await desk.sweep()
        after = await desk.chunks()
        assert [c["chunk_ix"] for c in after] == list(range(len(after)))
        kept = [c for c in after if before.get(c["content"]) == c["id"]]
        assert len(kept) >= len(before) - 1
        await desk.embed()
        assert len(desk.embeddings.texts) == len(after) - len(kept)

    @pytest.mark.asyncio
    async def test_a_status_costs_none_and_a_tag_costs_all(self, desk):
        desk.forge.write_outside(REPO, PATH, note(*self.LONG))
        await desk.sweep()
        await desk.embed()
        desk.embeddings.texts.clear()
        result = await desk.change(NoteChange(fields={"status": "resolved"}))
        assert result["embedding"] == "ready"
        assert (await desk.row())["embedding_version"]
        # The tags stand in the text that is embedded for every chunk.
        result = await desk.change(NoteChange(tags_add=("new",)))
        assert result["embedding"] == "pending"
        await desk.embed()
        assert len(desk.embeddings.texts) == len(await desk.chunks())

    @pytest.mark.asyncio
    async def test_another_model_embeds_the_stored_text(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        await desk.sweep()
        await desk.embed()
        other = Embeddings("model-b")
        reads = desk.forge.reads
        result = await desk.sweep(embeddings=other)
        assert (result["status"], result["upserted"]) == ("completed", 0)
        assert desk.forge.reads == reads + 1
        # Until then the old vectors answer whoever still asks with the old one.
        assert await desk.found("ferns") == ["plants"]
        await desk.embed(other)
        assert await desk.found("ferns", other) == ["plants"]
        assert (await desk.sweep(embeddings=other))["status"] == "up-to-date"

    @pytest.mark.asyncio
    async def test_a_late_worker_cannot_leave_a_note_on_the_old_model(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        await desk.sweep()
        other = Embeddings("model-b")

        async def change_model():
            assert (await desk.sweep(embeddings=other))["status"] == "completed"

        desk.embeddings.during = change_model
        await desk.embed()
        assert (await desk.row())["embedding_version"].startswith("model-a:")
        assert (await desk.sweep(embeddings=other))["status"] == "up-to-date"
        assert await desk.embed(other) == (1, False)
        assert (await desk.row())["embedding_version"].startswith("model-b:")

    @pytest.mark.asyncio
    async def test_a_full_rebuild_makes_new_ones(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        await desk.sweep()
        await desk.embed()
        desk.embeddings.texts.clear()
        assert (await desk.sweep(force_full=True))["upserted"] == 1
        assert not any(c["has"] for c in await desk.chunks())
        await desk.embed()
        assert len(desk.embeddings.texts) == 1


class TestTheNewestTextWins:
    async def _store(self, desk, text, **kw):
        return await index_single_note(
            store=desk.store,
            kb_id=desk.kb,
            path=PATH,
            text=text,
            blob_sha=blob_id(text),
            embedding_stamp="s",
            **kw,
        )

    @pytest.mark.asyncio
    async def test_a_slower_writer_does_not_put_its_older_text_back(self, desk):
        one, two = note("one"), note("two")
        desk.forge.write_outside(REPO, PATH, one)
        await desk.sweep()
        store = desk.store

        class Slow:
            """The first writer's store, held up between commit and row."""

            def __getattr__(self, name):
                return getattr(store, name)

            async def store_note_text(self, **kw):
                if desk.forge.text(REPO, PATH) != two:
                    desk.forge.write_outside(REPO, PATH, two)
                    await TestTheNewestTextWins()._store(desk, two)
                return await store.store_note_text(**kw)

        result = await desk.change(NoteChange(append="late"), store=Slow())
        assert result["indexed"] is True
        row = await desk.row()
        assert row["blob_sha"] == blob_id(two)
        assert "late" not in row["content"]

    @pytest.mark.asyncio
    async def test_a_push_nobody_has_seen_yet_does_not_keep_a_write_out(self, desk):
        desk.forge.write_outside(REPO, PATH, note("one"))
        await desk.sweep()
        desk.forge.write_outside(REPO, PATH, note("two"))  # not swept
        result = await desk.change(NoteChange(append="mine"))
        assert result["indexed"] is True
        content = (await desk.row())["content"]
        assert "two" in content and "mine" in content

    @pytest.mark.asyncio
    async def test_a_sweep_leaves_what_was_stored_since_alone(self, desk):
        """Its file list is older than the row: neither the old text nor a
        delete may win, and the next sweep compares again."""
        desk.forge.write_outside(REPO, PATH, note("one"))
        await desk.sweep()
        desk.forge.write_outside(REPO, PATH, note("two"))
        forge, new_note = desk.forge, "knowledge/new.md"
        old_tree = await forge.list_tree(REPO, "main")

        async def meanwhile(repo, _ref):
            for path, text in ((PATH, note("three")), (new_note, note("new"))):
                forge.write_outside(repo, path, text)
                await index_single_note(
                    store=desk.store,
                    kb_id=desk.kb,
                    path=path,
                    text=text,
                    blob_sha=blob_id(text),
                    embedding_stamp="s",
                )
            return old_tree

        with patch.object(_Reads, "list_tree", AsyncMock(side_effect=meanwhile)):
            result = await desk.sweep()
        assert result["status"] == "completed"
        assert "three" in (await desk.row())["content"]
        assert (await desk.row(new_note)) is not None
        again = await desk.sweep()
        assert again["status"] == "completed"
        assert again["indexed_commit"] == forge.repos[REPO].commits[-1].sha

    @pytest.mark.asyncio
    async def test_many_writers_at_once_leave_the_newest(self, desk):
        desk.forge.write_outside(REPO, PATH, note("start"))
        await desk.sweep()
        results = await asyncio.gather(
            *[desk.change(NoteChange(append=f"line-{i}")) for i in range(8)]
        )
        written = desk.forge.text(REPO, PATH)
        done = [i for i, r in enumerate(results) if r["status"] == "committed"]
        assert all(f"line-{i}" in written for i in done)
        assert (await desk.row())["blob_sha"] == blob_id(written)


class TestTheWorker:
    async def _notes(self, desk, count):
        for i in range(count):
            desk.forge.write_outside(REPO, f"knowledge/n{i}.md", note(f"text {i}"))
        await desk.sweep()

    @pytest.mark.asyncio
    async def test_vectors_of_an_old_text_are_thrown_away(self, desk):
        desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
        await desk.sweep()

        async def edited_meanwhile():
            await desk.change(NoteChange(append="Repot the monstera"))

        desk.embeddings.during = edited_meanwhile
        await desk.embed()
        row = await desk.row()
        assert row["embedding_version"] is None
        await desk.pool.execute("UPDATE knowledge_index SET embed_after = NULL")
        await desk.embed()
        assert all(c["has"] for c in await desk.chunks())

    @pytest.mark.asyncio
    async def test_a_note_that_cannot_be_embedded_waits_longer_each_time(self, desk):
        await self._notes(desk, 3)
        desk.embeddings.refuse = "text 1"
        assert await desk.embed() == (3, False)
        bad = await desk.row("knowledge/n1.md")
        assert bad["embed_error"] == "the server is down"
        assert (bad["embed_attempts"], bad["waits"]) == (1, True)
        for name in ("n0", "n2"):
            assert (await desk.row(f"knowledge/{name}.md"))["embedding_version"]
        assert not await desk.store.has_notes_to_embed()
        assert [kb_embedder.retry_delay(n) for n in (1, 2, 3, 9, 99)] == [
            15,
            30,
            60,
            900,
            900,
        ]

    @pytest.mark.asyncio
    async def test_a_server_that_is_down_is_not_asked_for_every_note(self, desk):
        await self._notes(desk, 6)
        desk.embeddings.down = True
        assert await desk.embed() == (6, True)
        rows = [await desk.row(f"knowledge/n{i}.md") for i in range(6)]
        assert sum(r["embed_error"] is not None for r in rows) == 2
        # The others were given back untried.
        assert sum(not r["embed_attempts"] for r in rows) == 4
        desk.embeddings.down = False
        assert await desk.embed() == (4, False)

    @pytest.mark.asyncio
    async def test_two_workers_never_take_the_same_note(self, desk):
        await self._notes(desk, 10)
        await asyncio.gather(*[desk.embed() for _ in range(4)])
        assert sorted(desk.embeddings.texts) == sorted(set(desk.embeddings.texts))
        assert len(desk.embeddings.texts) == 10

    @pytest.mark.asyncio
    async def test_a_claim_of_a_dead_worker_ends(self, desk):
        await self._notes(desk, 1)
        assert len(await desk.store.claim_notes_to_embed(limit=5, claim_seconds=0)) == 1
        assert (
            len(await desk.store.claim_notes_to_embed(limit=5, claim_seconds=60)) == 1
        )
        assert await desk.store.claim_notes_to_embed(limit=5, claim_seconds=60) == []

    @pytest.mark.asyncio
    async def test_model_changes_both_ways_while_the_queue_is_busy(self, desk):
        from types import SimpleNamespace
        from shared.runtime.services.embedding_service import EmbeddingService

        await self._notes(desk, 17)
        other = EmbeddingService(
            model="tiny", api_key="fixture", expected_dimensions=768
        )
        stop = asyncio.Event()
        current = desk.embeddings

        async def change():
            nonlocal current
            current = other if current is desk.embeddings else desk.embeddings
            await desk.sweep(embeddings=current)

        async def resolve():
            return current

        async def idle(*args, **kwargs):
            stop.set()

        async def shorter(*, input, model):
            if current is other:
                await change()
            return SimpleNamespace(
                data=[
                    SimpleNamespace(index=i, embedding=[0.1] * 768)
                    for i in range(len(input))
                ]
            )

        desk.embeddings.during = change
        other._client.embeddings.create = shorter
        worker = KbEmbedder()
        with patch.object(worker, "_rest", idle):
            await asyncio.wait_for(
                worker.run(desk.store, stop, embedding_service_factory=resolve), 10
            )
        assert (
            await desk.pool.fetchval(
                "SELECT count(*) FROM knowledge_index WHERE embedding_version LIKE 'tiny:768:%'"
            )
            == 8
        )
        assert current is desk.embeddings
        assert (await desk.sweep())["status"] == "up-to-date"
        while (await desk.embed())[0]:
            pass
        rows = await desk.pool.fetch("SELECT embedding_version FROM knowledge_index")
        assert len(rows) == 17
        assert all(r["embedding_version"].startswith("model-a:") for r in rows)

    @pytest.mark.asyncio
    async def test_the_loop_embeds_what_is_stored_when_it_is_woken(self, desk):
        embedder, stop = KbEmbedder(), asyncio.Event()
        embedder.wake()  # nobody listens yet; harmless
        with patch.object(kb_embedder, "POLL_SECONDS", 60):
            loop = asyncio.create_task(
                embedder.run(
                    desk.store,
                    stop,
                    embedding_service_factory=AsyncMock(return_value=desk.embeddings),
                )
            )
            await asyncio.sleep(0.2)
            await self._notes(desk, 9)  # more than one round claims
            embedder.wake()
            for _ in range(100):
                if not await desk.store.has_notes_to_embed():
                    break
                await asyncio.sleep(0.05)
            stop.set()
            await asyncio.wait_for(loop, 5)
        assert len(desk.embeddings.texts) == 9


def test_the_worker_belongs_to_the_application():
    """Its key is in the shutdown order, or stopping would not wait for it."""
    from orchestrator.application.background_tasks import (
        BACKGROUND_TASK_SHUTDOWN_ORDER,
    )

    assert "kb_embedder" in BACKGROUND_TASK_SHUTDOWN_ORDER


@pytest.mark.asyncio
async def test_admin_impact_uses_the_proposed_profiles_stamp_without_pinning(desk):
    from functools import partial
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    import httpx
    from fastapi import HTTPException
    from orchestrator.routers import provider_catalog
    from orchestrator.services import dispatch_credentials as dc
    from orchestrator.services.knowledge_index import (
        build_kb_embedding_service,
        picture_stamp,
    )
    from orchestrator.services.provider_catalog import ProviderCatalogService
    from shared.runtime.core.model_registry import _catalog_row_to_meta
    from tests._mounted_router import mount_router

    store = MagicMock()
    row = {
        "provider_kind": "system",
        "provider_ref": "openai",
        "model_id": "candidate",
        "params_json": {"embedding": {"dimensions": 768, "recipe": "gemma"}},
        "enabled": True,
        "capabilities": ["embedding"],
    }
    store.find_model_by_model_id = AsyncMock(return_value=row)
    store.resolve_system_api_keys = AsyncMock(return_value={"openai": "example-key"})
    store.resolve_default_for_capability = AsyncMock(return_value="old")
    dispatch = dc.DispatchCredentialDependencies(
        store, MagicMock(), AsyncMock(return_value=_catalog_row_to_meta(row))
    )
    index = SimpleNamespace(
        vector_db=desk.pool,
        inject_system_kb_embedding_profile=partial(
            dc.inject_system_kb_embedding_profile, dependencies=dispatch
        ),
    )
    service = ProviderCatalogService(store, None, None, None, knowledge_index=index)
    admin = AsyncMock(side_effect=HTTPException(status_code=403))
    deps = provider_catalog.ProviderCatalogDependencies(service, admin)
    app = mount_router(
        provider_catalog.router,
        factories={"provider_catalog_dependencies_factory": lambda: deps},
    )
    candidate = await build_kb_embedding_service(
        dependencies=index, model_id="candidate"
    )
    assert candidate.recipe == "gemma" and candidate.expected_dimensions == 768
    candidate.embed_batch = AsyncMock(return_value=[[0.2] * 4096])
    desk.forge.write_outside(REPO, PATH, note("Water the ferns"))
    await desk.sweep(embeddings=candidate)
    await desk.embed(candidate)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        url = "/api/admin/providers/embedding/impact?model_id=candidate"
        assert (await client.get(url)).status_code == 403
        admin.side_effect = None
        assert (await client.get(url)).json() == {
            "notes": 0,
            "knowledge_bases": 0,
            "waiting": 0,
        }
        for path in ("a", "b"):
            desk.forge.write_outside(REPO, f"knowledge/{path}.md", note(path))
        await desk.sweep(embeddings=candidate)
        await desk.embed()
        second = Desk(desk.pool)
        second.forge.write_outside(REPO, PATH, note("New house"))
        await second.sweep()
        await second.embed()
        second.forge.write_outside(REPO, "knowledge/c.md", note("Waiting"))
        await second.sweep()
        counts = {"notes": 3, "knowledge_bases": 2, "waiting": 1}
        assert (await client.get(url)).json() == counts
        store.embedding_defaults = AsyncMock(return_value=("candidate", None))
        choice = "/api/admin/providers/embedding"
        assert (await client.get(choice)).json()["notes"] == counts
        assert (await client.get(choice, params={"text": "candidate"})).json()[
            "notes"
        ] == counts
        store.embedding_defaults.assert_awaited_once()
        store.set_default_llm_model.assert_not_called()
        store.resolve_default_for_capability.assert_not_awaited()

        # The same bytes at two paths are two pictures to the administrator.
        desk.forge.push(
            REPO,
            {
                "knowledge/a.png": b"same",
                "knowledge/b.JPG": b"same",
                "knowledge/final.gif": b"bad",
                "knowledge/logo.svg": b"unsupported",
            },
        )
        await desk.sweep()
        second.forge.write_outside(REPO, "knowledge/other.webp", "new")
        await second.sweep()
        index.store = store
        row["capabilities"].append("media_embedding")
        store.embedding_defaults.return_value = ("candidate", "candidate")
        store.resolve_default_for_capability.return_value = "candidate"
        stamp = picture_stamp(candidate)
        await desk.pool.execute(
            """INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, final)
               VALUES ($1, $2, $3, true), ($1, $4, 'old', true)""",
            desk.kb,
            blob_id(b"bad"),
            stamp,
            blob_id(b"same"),
        )
        with patch("shared.url_safety.is_outside", return_value=True):
            assert (await client.get(choice)).json()["pictures_waiting"] == 3
            await desk.pool.execute(
                """INSERT INTO knowledge_file_vectors(kb_id, blob_sha, stamp, dimensions, embedding)
                   VALUES ($1, $2, $3, 768, $4)""",
                desk.kb,
                blob_id(b"same"),
                stamp,
                [0.2] * 768,
            )
            assert (await client.get(choice)).json()["pictures_waiting"] == 1
        store.embedding_defaults.return_value = ("candidate", None)
        assert (await client.get(choice)).json()["pictures_waiting"] == 0


@pytest.mark.asyncio
async def test_expired_worker_cannot_replace_the_new_workers_vectors(desk, monkeypatch):
    from shared.runtime.knowledge.chunker import embedding_version_for_service

    desk.forge.write_outside(REPO, PATH, note("The garden"))
    await desk.sweep()
    new = Embeddings("short")
    new.expected_dimensions = 768
    new.vector = lambda _: [0.0, 1.0] + [0.0] * 4094
    started, resume = asyncio.Event(), asyncio.Event()

    async def pause():
        started.set()
        await resume.wait()

    desk.embeddings.during = pause
    old = asyncio.create_task(desk.embed())
    await asyncio.wait_for(started.wait(), 5)
    await desk.sweep(embeddings=new)
    await desk.pool.execute("UPDATE knowledge_index SET embed_after = NOW()")
    finish = desk.store.finish_note_embedding

    async def finish_new(*args, **kwargs):
        # The old request returns after the new worker has written the chunks.
        if not resume.is_set():
            resume.set()
            await asyncio.wait_for(old, 5)
        return await finish(*args, **kwargs)

    monkeypatch.setattr(desk.store, "finish_note_embedding", finish_new)
    assert await desk.embed(new) == (1, False)
    stamp = embedding_version_for_service(new)
    row = await desk.pool.fetchrow(
        "SELECT n.embedding_version, c.embedding_version, subvector(n.embedding,1,2)::text "
        "FROM knowledge_index n JOIN knowledge_chunks c ON c.note_row=n.id"
    )
    assert tuple(row) == (stamp, stamp, "[0,1]")


@pytest.mark.asyncio
@pytest.mark.parametrize("full", [True, False])
async def test_same_text_rebuilt_while_embedding_is_still_due(desk, full):
    text = note("Water the ferns")
    desk.forge.write_outside(REPO, PATH, text)
    await desk.sweep()

    async def rebuild():
        if full:
            await desk.sweep(force_full=True)
        else:
            await index_single_note(
                store=desk.store,
                kb_id=desk.kb,
                path=PATH,
                text=text,
                blob_sha=blob_id(text),
                embedding_stamp="model-a:4096:c1",
            )

    desk.embeddings.during = rebuild
    await desk.embed()
    assert (await desk.row())["embedding_version"] is None
    assert await desk.embed() == (1, False)
    assert all(chunk["has"] for chunk in await desk.chunks())


@pytest.mark.asyncio
@pytest.mark.parametrize("damage", ["embedding = NULL", "embedding_version = 'old'"])
async def test_unfinished_section_prevents_completion(desk, monkeypatch, damage):
    desk.forge.write_outside(
        REPO, PATH, note("Water the ferns. " * 120, "Repot the basil. " * 120)
    )
    await desk.sweep()
    finish = desk.store.finish_note_embedding

    async def lose_section(*args, **kwargs):
        await desk.pool.execute(
            f"UPDATE knowledge_chunks SET {damage} WHERE chunk_ix = 0"
        )
        return await finish(*args, **kwargs)

    monkeypatch.setattr(desk.store, "finish_note_embedding", lose_section)
    await desk.embed()
    assert (await desk.row())["embedding_version"] is None
    assert await desk.store.has_notes_to_embed()


@pytest.mark.asyncio
@pytest.mark.parametrize("multi", [False, True])
async def test_note_hybrid_search_filters_before_ranking(desk, multi):
    for i, vector in enumerate(([1.0, 0.0], [0.0, 1.0])):
        model = Embeddings(f"model-{i}")
        model.vector = lambda _, v=vector: v + [0.0] * 4094
        text = f"fruit {i}"
        await index_single_note(
            store=desk.store,
            kb_id=desk.kb,
            path=f"knowledge/n{i}.md",
            text=text,
            blob_sha=blob_id(text),
            embedding_stamp=None,
        )
        await desk.embed(model)
    model.embed_query = AsyncMock(return_value=[1.0] + [0.0] * 4095)
    store = KnowledgeStore(db=desk.pool, embedding_service=model)
    scope = [desk.kb, uuid.uuid4()] if multi else [desk.kb]
    hits = await store.hybrid_search(
        project_ids=scope,
        query="garden",
        match_count=1,
        dense_weight=1,
        sparse_weight=0,
        recency_weight=0,
    )
    assert [r.note_id for r in hits] == ["n1"]
    chunks = await store.search_chunks(scope, "garden", tags=["absent"])
    assert [r.note_id for r in chunks if "dense" in r.matched_arms] == ["n1"]


@pytest.mark.asyncio
async def test_curator_does_not_send_neighbours_from_another_model(desk):
    from types import SimpleNamespace
    from agent.services.knowledge.ingestion import (
        KnowledgeVerdictService,
        gate_candidate,
    )
    from shared.runtime.services.auxiliary import KnowledgeVerdict

    desk.forge.write_outside(REPO, PATH, note("The bridge budget"))
    await desk.sweep()
    await desk.embed()
    service = Embeddings("new")
    service.embed = AsyncMock(return_value=service.vector(desk.embeddings.texts[0]))
    store = KnowledgeStore(db=desk.pool, embedding_service=service)
    aux = SimpleNamespace(
        chain=AsyncMock(return_value=KnowledgeVerdict(action="ADD", reason="unrelated"))
    )
    await gate_candidate(
        KnowledgeVerdictService(aux, None),
        store,
        desk.kb,
        content="Picking apples",
        prompt="Judge",
    )
    aux.chain.assert_not_awaited()


@pytest.mark.asyncio
async def test_slow_server_gets_smaller_requests_and_keeps_finished_sections(
    desk, monkeypatch
):
    import time
    from shared.runtime.services.embedding_service import EmbeddingService
    from tests._picture_model import PictureModel

    desk.forge.write_outside(
        REPO,
        PATH,
        note(*(f"Plant {i}. " + "Water the ferns. " * 80 for i in range(70))),
    )
    await desk.sweep()
    chunks = await desk.chunks()
    assert len(chunks) >= 64
    monkeypatch.setattr(kb_embedder, "REQUEST_TIMEOUT_SECONDS", 0.3)
    with PictureModel() as server:
        service = EmbeddingService(
            model="slow",
            base_url=server.base_url,
            api_key="fixture",
            expected_dimensions=48,
        )
        embed = server._embed
        sizes, completed = [], []

        def slow(body, auth):
            texts = body["input"]
            sizes.append(len(texts))
            if len(texts) > (8 if completed else 16):
                time.sleep(1)
            else:
                completed.extend(texts)
            return embed(body, auth)

        monkeypatch.setattr(server, "_embed", slow)
        for expected in ([64], [64, 32], [64, 32, 16, 16]):
            await desk.embed(service)
            assert sizes == expected
            assert (await desk.row())["embed_error"] == "TimeoutError"
            await desk.pool.execute("UPDATE knowledge_index SET embed_after = NULL")
        assert sum(c["has"] for c in await desk.chunks()) == 16
        await desk.embed(service)
        assert sizes[4] == 8
        assert len(completed) == len(set(completed)) == len(chunks)
        assert (await desk.row())["embedding_version"]


@pytest.mark.asyncio
async def test_late_retries_never_shrink_below_one_section(desk):
    desk.forge.write_outside(REPO, PATH, note("water " * 400, "repot " * 200))
    await desk.sweep()
    await desk.pool.execute("UPDATE knowledge_index SET embed_attempts = 12")
    desk.embeddings.embed_batch = AsyncMock(wraps=desk.embeddings.embed_batch)
    await desk.embed()
    batches = desk.embeddings.embed_batch.await_args_list
    assert len(batches) == len(await desk.chunks()) > 1
    assert all(len(call.args[0]) == 1 for call in batches)
    assert (await desk.row())["embedding_version"]


@pytest.mark.asyncio
async def test_incomplete_batch_stores_no_sections(desk):
    from types import SimpleNamespace
    from shared.runtime.services.embedding_service import EmbeddingService

    desk.forge.write_outside(
        REPO, PATH, note("Water the ferns. " * 120, "Repot the basil. " * 120)
    )
    await desk.sweep()
    assert len(await desk.chunks()) > 1
    service = EmbeddingService(
        model="short", api_key="fixture", expected_dimensions=768
    )
    service._client.embeddings.create = AsyncMock(
        return_value=SimpleNamespace(
            data=[SimpleNamespace(index=0, embedding=[0.1] * 768)]
        )
    )
    await desk.embed(service)
    assert not any(c["has"] for c in await desk.chunks())
    assert (await desk.row())["embed_error"]


@pytest.mark.asyncio
async def test_old_workers_failure_cannot_defer_or_release_another_claim(desk):
    for i in range(3):
        desk.forge.write_outside(REPO, f"knowledge/n{i}.md", note(f"text {i}"))
    await desk.sweep()
    newer = []

    async def fail(texts):
        if not newer:
            await desk.pool.execute("UPDATE knowledge_index SET embed_after=NOW()")
            newer.extend(
                await desk.store.claim_notes_to_embed(limit=3, claim_seconds=60)
            )
        raise RuntimeError("offline")

    desk.embeddings.embed_batch = fail
    assert await desk.embed() == (3, True)
    assert len(newer) == 3
    for claim in newer:
        row = await desk.row(claim["path"])
        assert (row["waits"], row["embed_attempts"], row["embed_error"]) == (
            True,
            2,
            None,
        )


@pytest.mark.asyncio
async def test_legacy_note_can_only_be_found_with_its_own_model(desk):
    model = desk.embeddings
    model.embed = model.embed_query
    store = KnowledgeStore(db=desk.pool, embedding_service=model)

    async def dense():
        return [
            r.note_id
            for r in await store.hybrid_search(
                project_id=desk.kb, query="garden", sparse_weight=0, recency_weight=0
            )
        ]

    for name in ("first", "replacement"):
        model.model = name
        assert await dense() == []
        await store.upsert_note(
            "fern", desk.kb, "The garden", "plan", "Water the ferns"
        )
        assert await dense() == ["fern"]

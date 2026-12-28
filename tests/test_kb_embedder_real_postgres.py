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
from orchestrator.services import kb_embedder, kb_materialize as km  # noqa: E402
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

    async def embed(self, text):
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
        with (
            patch.object(km, "resolve_kb_repo", AsyncMock(return_value=REF)),
            patch.object(km, "pause_before_attempt", AsyncMock()),
        ):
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
async def desk(pool):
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

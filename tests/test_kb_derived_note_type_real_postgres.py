"""Notes whose file names no type, in a vault people keep by hand.

Such a vault sorts its notes by tag and folder. The index stores the type those
suggest in a column of its own (``knowledge_index.derived_type``), and only what
a person or a search is shown reads it: hundreds of notes tagged ``issue`` are
no backlog, and a note in ``plans/`` never expires. Real pgvector, the real
reindexer and the real readers.
"""

from __future__ import annotations

import hashlib
import json
import re
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

import pytest

pytest.importorskip("testcontainers.postgres")

import asyncpg  # noqa: E402
import pytest_asyncio  # noqa: E402
from pgvector.asyncpg import register_vector  # noqa: E402

from orchestrator.database.migrate import run_migrations  # noqa: E402
from orchestrator.schemas.knowledge import KnowledgeNoteUpdate  # noqa: E402
from orchestrator.services import kb_prefilter, kb_purge  # noqa: E402
from orchestrator.services import knowledge_operations as operations  # noqa: E402
from orchestrator.services.kb_embedder import embed_due_notes  # noqa: E402
from orchestrator.services.kb_reindex import reindex_kb  # noqa: E402
from orchestrator.services.project_backlog import (  # noqa: E402
    fetch_backlog,
    fetch_ready_backlog_candidates,
    fetch_ticket_state,
)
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
        pg_dsn, min_size=1, max_size=4, init=register_vector
    )
    try:
        yield pool
    finally:
        await pool.close()


class Vault:
    """A project's knowledge repository and the index built from it."""

    def __init__(self, pool, files):
        self.pool = pool
        self.kb = uuid.uuid4()
        self.files = dict(files)
        self.head = 0
        self.reads = 0
        self.embedded = 0
        self.gitea = AsyncMock()
        self.gitea.get_branch_head_sha.side_effect = lambda *_: f"head-{self.head}"
        self.gitea.list_tree.side_effect = lambda *_: [
            {"path": path, "type": "blob", "sha": self.sha(path)} for path in self.files
        ]
        self.gitea.get_file_content.side_effect = self._read
        self.gitea.download_repo_archive.return_value = False

        async def embed_batch(texts):
            self.embedded += len(texts)
            return [[0.1] * 4096 for _ in texts]

        self.embeddings = SimpleNamespace(
            model="qwen3-embedding-8b",
            expected_dimensions=4096,
            embed_batch=embed_batch,
        )
        self.store = KnowledgeStore(db=pool, embedding_service=self.embeddings)
        self.operations = SimpleNamespace(
            vector_db=pool,
            logger=SimpleNamespace(debug=print, warning=print),
            graph=SimpleNamespace(get=lambda: None),
            store=AsyncMock(),
        )

    def sha(self, path):
        return hashlib.sha1(self.files[path].encode()).hexdigest()

    def _read(self, _repo, path, ref=None):
        self.reads += 1
        return self.files.get(path)

    async def reindex(self, *, changed=False, **kw):
        self.head += changed
        self.reads = self.embedded = 0
        result = await reindex_kb(
            gitea_client=self.gitea,
            store=self.store,
            embedding_service=self.embeddings,
            kb_id=self.kb,
            repo_name="vault",
            **kw,
        )
        assert result["errors"] == 0, result
        while (await embed_due_notes(self.store, self.embeddings))[0]:
            pass
        return result

    async def forget_headers(self):
        """The index as it was before it kept what a header says."""
        await self.pool.execute(
            "UPDATE knowledge_index SET derived_type = NULL, properties = NULL "
            "WHERE kb_id = $1",
            self.kb,
        )
        await self.pool.execute(
            "UPDATE kb_index_watermark SET headers_read_at = NULL WHERE kb_id = $1",
            self.kb,
        )

    async def types(self):
        rows = await self.pool.fetch(
            "SELECT note_id, note_type, derived_type FROM knowledge_index "
            "WHERE kb_id = $1",
            self.kb,
        )
        return {r["note_id"]: (r["note_type"], r["derived_type"]) for r in rows}

    async def work_and_lifetimes(self):
        """What every reader that deals in work or lifetimes makes of the KB."""
        project = str(self.kb)
        rows, counts = await fetch_backlog(self.pool, project, limit=1000)
        ready = await fetch_ready_backlog_candidates(
            self.pool, project, ["executor"], limit=1000
        )
        nursery = await self.store.list_unreachable_nursery(
            self.kb,
            root_types=list(kb_prefilter.ROOT_TYPES),
            nursery_types=list(kb_prefilter.NURSERY_TYPES),
            protected_tags=list(kb_prefilter.PROTECTED_TAGS),
            min_age=timedelta(0),
            limit=1000,
        )
        purge = await self.store.list_purge_candidates(
            self.kb,
            grace=timedelta(0),
            limit=1000,
            excluded_types=list(kb_purge.PURGE_EXCLUDED_TYPES),
        )
        evidence = await self.store.get_inbound_links(
            self.kb, "note-0", note_types=list(kb_prefilter.ROOT_TYPES)
        )
        health = await self.store.get_gardening_health(self.kb)
        health.pop("oldest_retired_days")
        # A loop's cycle, taken back so that this can be asked twice.
        async with self.pool.acquire() as conn:
            cycle = conn.transaction()
            await cycle.start()
            aged = await age_moving_notes(conn, self.kb)
            await cycle.rollback()
        return {
            "backlog": [r["note_id"] for r in rows],
            "counts": counts,
            "ready": [r["note_id"] for r in ready],
            "aged": aged,
            "stale": [n.note_id for n in await self.store.get_stale_notes(self.kb)],
            "nursery": sorted(r["note_id"] for r in nursery),
            "purge": sorted(r["note_id"] for r in purge),
            "evidence": evidence,
            "health": health,
            "charter": await self.store.get_charter_note(self.kb),
        }


def _hand_kept_vault():
    """Hundreds of notes sorted by tag and folder, two that say what they are."""
    long_ago = "created: 2026-01-01\n"
    files = {
        f"knowledge/issues/issue-{n}.md": (
            f"---\ntitle: Issue {n}\nstatus: open\npriority: P2\n{long_ago}"
            f"tags:\n  - issue\n---\n# Issue {n}\n\nBroken.\n"
        )
        for n in range(300)
    }
    files |= {
        f"knowledge/features/feature-{n}.md": f"---\n{long_ago}---\n# Feature {n}\n"
        for n in range(80)
    }
    files |= {
        # Links that would make its target a plan's evidence.
        f"knowledge/plans/plan-{n}.md": (
            f"---\n{long_ago}---\n# Plan {n}\n\n[note](note-0.md)\n"
        )
        for n in range(40)
    }
    files |= {f"knowledge/notes/note-{n}.md": f"# Note {n}\n" for n in range(20)}
    files |= {
        "knowledge/issues/tagged-ready.md": (
            "---\ntags: [issue, ready, 'category:executor']\n"
            "ready_at: 2026-12-01T00:00:00Z\n---\n# Tagged ready\n"
        ),
        "knowledge/issues/done.md": "---\nstatus: archived\n---\n# Done\n",
        "knowledge/issues/ticket.md": (
            "---\ntype: issue\ntags: [ready, 'category:executor']\n"
            "ready_at: 2026-12-01T00:00:00Z\n---\n# Ticket\n"
        ),
        "knowledge/plans/roadmap.md": "---\ntype: plan\n---\n# Roadmap\n",
        "knowledge/charter.md": "---\ntags: [charter]\n---\n# Charter\n",
    }
    return files


@pytest.mark.asyncio
async def test_a_hand_kept_vault_is_no_backlog_and_never_expires(pool):
    vault = Vault(pool, _hand_kept_vault())
    await vault.reindex()

    # A person sees what the notes are.
    listed = await vault.store.list_notes(vault.kb, note_type="issue", limit=1000)
    assert len(listed) == 303
    summary = await operations.get_knowledge_summary(
        str(vault.kb), dependencies=vault.operations
    )
    assert summary["by_type"] == {
        "issue": 303,
        "feature": 80,
        "plan": 41,
        "learning": 21,
    }

    # Whatever deals in work or lifetimes sees the two notes that say so.
    work = await vault.work_and_lifetimes()
    assert work["backlog"] == ["ticket"]
    assert work["counts"] == {1: 1}
    assert work["ready"] == ["ticket"]
    assert work["aged"] == 1
    assert work["stale"] == []
    assert work["evidence"] == []
    assert work["purge"] == ["done"]
    assert work["charter"] is None
    ticket = await fetch_ticket_state(pool, str(vault.kb), "tagged-ready")
    assert ticket["note_type"] == "learning"

    # And it is exactly what it saw before there were derived types.
    await vault.forget_headers()
    assert await vault.work_and_lifetimes() == work


@pytest.mark.asyncio
async def test_a_loop_cycle_gives_a_derived_plan_no_lifetime(pool):
    vault = Vault(
        pool,
        {
            "knowledge/plans/guessed.md": "# Guessed\n",
            "knowledge/plans/named.md": "---\ntype: plan\n---\n# Named\n",
        },
    )
    await vault.reindex()
    for _cycle in range(3):
        await age_moving_notes(pool, vault.kb)
    assert [n.note_id for n in await vault.store.get_stale_notes(vault.kb)] == ["named"]
    remaining = await pool.fetchval(
        "SELECT remaining_cycles FROM knowledge_index "
        "WHERE kb_id = $1 AND note_id = 'guessed'",
        vault.kb,
    )
    assert remaining is None


@pytest.mark.asyncio
async def test_notes_indexed_before_get_their_type_once_and_without_embedding(
    pool, caplog
):
    caplog.set_level("INFO", logger="orchestrator.services.kb_reindex")
    # More than one batch, so a stopped run has something left to do.
    vault = Vault(
        pool,
        {f"knowledge/issues/i-{n}.md": f"# I {n}\n" for n in range(230)}
        | {"knowledge/issues/says-learning.md": "---\ntype: learning\n---\n# L\n"},
    )
    await vault.reindex()
    expected = await vault.types()
    assert expected["i-0"] == ("learning", "issue")
    assert expected["says-learning"] == ("learning", None)
    await vault.forget_headers()
    stamps = "SELECT note_id, modified_at, embedding_version, blob_sha FROM "
    stamps += "knowledge_index WHERE kb_id = $1 ORDER BY note_id"
    before = await pool.fetch(stamps, vault.kb)

    # The first run stops half-way. It fails nothing, and the next one goes on.
    store_headers = vault.store.store_headers
    calls = []

    async def second_batch_fails(kb_id, batch):
        calls.append(len(batch))
        if len(calls) == 2:
            raise TimeoutError
        await store_headers(kb_id, batch)

    with patch.object(vault.store, "store_headers", second_batch_fails):
        assert (await vault.reindex())["status"] == "completed"
    assert calls == [200, 31]
    assert sum(derived == "issue" for _, derived in (await vault.types()).values()) == (
        200
    )

    caplog.clear()
    assert (await vault.reindex())["status"] == "completed"
    assert await vault.types() == expected
    assert (vault.embedded, vault.reads) == (0, 31)
    assert "headers of 31 indexed note(s); 30 name no type" in caplog.text
    assert await pool.fetch(stamps, vault.kb) == before

    # Done: later sweeps do not open the repository, and a full rebuild agrees.
    assert (await vault.reindex())["status"] == "up-to-date"
    assert vault.reads == 0
    await vault.reindex(force_full=True)
    assert await vault.types() == expected


@pytest.mark.asyncio
async def test_an_indexed_vault_gets_its_headers_once(pool):
    """Titles, dates and the fields nobody knew, for notes written long ago."""
    planner = (
        "---\ntitle: Water the plants\nstatus: proposal\ntime: 18:30\n"
        "updated: 2026-12-20\ndate: 2026-12-01\nx-planner: {color: red}\n---\n"
        "# Another heading\n"
    )
    windows = "---\r\nid: from-windows\r\ndue: 2027-06-12\r\n---\r\n# W\r\n"
    vault = Vault(
        pool,
        {
            "knowledge/plants.md": planner,
            "knowledge/plain.md": "# Plain\n",
            "knowledge/windows.md": windows,
            "knowledge/large.md": f"---\nnote: {'x' * 70_000}\n---\n# Large\n",
        },
    )
    await vault.reindex()
    query = (
        "SELECT note_id, title, status, created_at, modified_at, "
        "properties::text AS properties, blob_sha "
        "FROM knowledge_index WHERE kb_id = $1 ORDER BY note_id"
    )
    fresh = await pool.fetch(query, vault.kb)
    rows = {r["note_id"]: dict(r) for r in fresh}
    assert set(rows) == {"from-windows", "large", "plain", "plants"}
    plants = rows["plants"]
    assert (plants["title"], plants["status"]) == ("Water the plants", "active")
    assert plants["modified_at"] == datetime(2026, 12, 20, tzinfo=timezone.utc)
    assert plants["created_at"] == datetime(2026, 12, 1, tzinfo=timezone.utc)
    assert json.loads(plants["properties"]) == {
        "title": "Water the plants",
        "status": "proposal",
        "time": "18:30",
        "updated": "2026-12-20",
        "date": "2026-12-01",
        "x-planner": {"color": "red"},
    }
    assert rows["plain"]["properties"] == "{}"
    assert rows["large"]["properties"] is None

    # As an older version left it: no fields, the heading as the title, and the
    # Windows header taken for text.
    await vault.forget_headers()
    await pool.execute(
        "UPDATE knowledge_index SET title = 'Another heading', created_at = NULL, "
        "modified_at = NULL WHERE kb_id = $1 AND note_id = 'plants'",
        vault.kb,
    )
    await pool.execute(
        "WITH note AS (UPDATE knowledge_index SET note_id = 'windows', content = $2 "
        "WHERE kb_id = $1 AND note_id = 'from-windows' RETURNING id) "
        "UPDATE knowledge_chunks SET content = $2 FROM note WHERE note_row = note.id",
        vault.kb,
        windows,
    )
    assert (await vault.reindex())["upserted"] == 0
    assert vault.embedded == 1
    assert await pool.fetch(query, vault.kb) == fresh
    assert (await vault.reindex())["status"] == "up-to-date"

    listed = await vault.store.list_notes(vault.kb, properties={"due": "2027-06-12"})
    assert [n["id"] for n in listed] == ["from-windows"]
    listed = await vault.store.list_notes(
        vault.kb, properties={"status": "proposal", "time": "18:30"}
    )
    assert [n["id"] for n in listed] == ["plants"]
    note = await vault.store.get_note_by_slug(vault.kb, "plants")
    assert note["properties"]["x-planner"] == {"color": "red"}
    answered = await operations.get_knowledge_note(
        str(vault.kb), "plants", dependencies=vault.operations
    )
    assert answered["properties"] == note["properties"]


@pytest.mark.asyncio
async def test_a_vault_whose_headers_were_read_learns_where_its_texts_begin(pool):
    """The mark was set before the column existed; nothing in Git has changed."""
    vault = Vault(
        pool,
        {
            "knowledge/a.md": "---\ntitle: A\n---\n# A\n",
            "knowledge/lenient.md": "# L\n",
        },
    )
    await vault.reindex()
    # A file an earlier reader took in and this one would not.
    vault.files["knowledge/lenient.md"] = "---\na: 1\na: 2: 3\n---\n# L\n"
    await pool.execute(
        "UPDATE knowledge_index SET body_line = NULL, blob_sha = CASE WHEN path = $2 "
        "THEN $3 ELSE blob_sha END WHERE kb_id = $1",
        vault.kb,
        "knowledge/lenient.md",
        vault.sha("knowledge/lenient.md"),
    )
    assert (await vault.reindex())["upserted"] == 0
    assert vault.embedded == 0
    rows = await pool.fetch(
        "SELECT path, body_line FROM knowledge_index WHERE kb_id = $1", vault.kb
    )
    assert dict(rows) == {"knowledge/a.md": 4, "knowledge/lenient.md": 5}
    assert (await vault.reindex())["status"] == "up-to-date"


@pytest.mark.asyncio
async def test_a_type_in_the_file_ends_the_derived_one(pool):
    path = "knowledge/issues/crash.md"
    vault = Vault(pool, {path: "---\ntags: [issue]\n---\n# Crash\n"})
    await vault.reindex()
    assert await vault.types() == {"crash": ("learning", "issue")}
    assert (await fetch_backlog(pool, str(vault.kb)))[0] == []

    vault.files[path] = "---\ntype: issue\ntags: [issue]\n---\n# Crash\n"
    await vault.reindex(changed=True)
    assert await vault.types() == {"crash": ("issue", None)}
    (ticket,), _counts = await fetch_backlog(pool, str(vault.kb))
    assert ticket["note_id"] == "crash"

    vault.files[path] = "---\ntags: [decision]\n---\n# Crash\n"
    await vault.reindex(changed=True)
    assert await vault.types() == {"crash": ("learning", "decision")}


@pytest.mark.asyncio
async def test_the_answers_show_the_type_and_say_that_it_is_derived(pool):
    vault = Vault(
        pool,
        {
            "knowledge/issues/guessed.md": (
                "---\nmodified: 2026-12-20T00:00:00Z\n---\n# Guessed\n\n[n](named.md)\n"
            ),
            "knowledge/named.md": (
                "---\ntype: issue\nmodified: 2026-01-01T00:00:00Z\n---\n# Named\n"
            ),
        },
    )
    await vault.reindex()
    project = str(vault.kb)
    seen = {"guessed": ("issue", True), "named": ("issue", False)}

    def shown(notes):
        return {
            n["note_id"]: (n["note_type"], n["note_type_derived"])
            for n in notes
            if "derived_type" not in n
        }

    page = {"status": None, "tag": None, "job_id": None, "limit": 50, "offset": 0}
    for note_type, expected in (("issue", seen), (None, seen), ("learning", {})):
        answer = await operations.list_knowledge_notes(
            project, note_type=note_type, **page, dependencies=vault.operations
        )
        assert shown(answer["notes"]) == expected
        assert answer["total"] == len(expected)
    summary = await operations.get_knowledge_summary(
        project, dependencies=vault.operations
    )
    assert shown(summary["recent"]) == seen
    assert summary["by_type"] == {"issue": 2}
    found = await operations.search_knowledge(
        project,
        SimpleNamespace(query="guessed", limit=5),
        dependencies=vault.operations,
    )
    assert shown(found["notes"]) == {"guessed": ("issue", True)}
    note = await operations.get_knowledge_note(
        project, "named", dependencies=vault.operations
    )
    assert shown([note]) == {"named": ("issue", False)}
    (link,) = note["relationships"]
    assert (link["target_type"], link["target_type_derived"]) == ("issue", True)

    # An agent's list names the tickets first, however old they are.
    listed = await vault.store.list_notes(vault.kb, note_type="issue", limit=1)
    assert [n["id"] for n in listed] == ["named"]
    assert [n["id"] for n in await vault.store.list_notes(vault.kb, limit=1)] == [
        "guessed"
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path,expected",
    [("knowledge/loose.md", "issue"), ("knowledge/plans/loose.md", "issue")],
)
async def test_a_tag_from_the_cockpit_changes_the_derived_type(pool, path, expected):
    """With a status in the same request the sweep would not read it again."""
    vault = Vault(
        pool, {path: "# Loose\n", "knowledge/named.md": "---\ntype: goal\n---\n# N\n"}
    )
    await vault.reindex()
    written = {
        "canonical_state": "canonical",
        "canonical_metadata_complete": True,
        "canonical_status": "active",
        "canonical_tags": ["issue"],
        "canonical_ready_at": datetime(2026, 12, 1, tzinfo=timezone.utc),
        "intent_id": None,
        "replaced_blob_sha": None,
        "blob_sha": "new",
    }
    vault.operations.gitea_client = None
    for note_id in ("loose", "named"):
        with patch(
            "orchestrator.services.kb_materialize.materialize_knowledge_metadata_update",
            AsyncMock(return_value=written),
        ):
            await operations.update_knowledge_note(
                str(vault.kb),
                note_id,
                KnowledgeNoteUpdate(status="active", add_tags=["issue"]),
                dependencies=vault.operations,
            )
    assert await vault.types() == {
        "loose": ("learning", expected),
        "named": ("goal", None),
    }


@pytest.mark.asyncio
async def test_a_connected_vault_uses_the_same_column(pool):
    """Its rows live under the connector's id, with paths from its own root."""
    vault = Vault(
        pool,
        {
            "docs/plans/a.md": "# A\n",
            "docs/b.md": "---\ntype: decision\n---\n# B\n",
        },
    )
    await vault.reindex(root_path="docs")
    assert await vault.types() == {
        "a": ("learning", "plan"),
        "b": ("decision", None),
    }
    listed = await vault.store.list_notes(vault.kb, note_type="plan")
    assert [(n["id"], n["derived_type"]) for n in listed] == [("a", "plan")]

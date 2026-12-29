"""A reindex that fails while rewriting a note keeps the note's old rows.

``replace_note_links`` and ``store_note_text`` delete a note's rows and insert
the new set. Whether the delete survives a failing insert is decided by
PostgreSQL, so both run on a real server here.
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
from orchestrator.services.kb_reindex import note_fields  # noqa: E402
from shared.runtime.knowledge.chunker import chunk_note  # noqa: E402
from shared.runtime.services.knowledge_store import KnowledgeStore  # noqa: E402

from tests._kb_api import BASE, HOME, REPO, stage  # noqa: E402, F401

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


@pytest.mark.asyncio
async def test_inline_writes_reconsider_the_names_that_changed(pool):
    from orchestrator.services.kb_materialize import (
        drop_note_rows,
        store_committed_note,
    )
    from shared.runtime.services.knowledge_queries import read_links

    store = KnowledgeStore(db=pool, embedding_service=None)
    kb = uuid.uuid4()

    async def write(path, text):
        result = await store_committed_note(
            postgres_db=None,
            gitea_client=None,
            store=store,
            embedding_service=None,
            project_id=str(kb),
            path="knowledge/" + path,
            content=text,
            intent_id=None,
        )
        assert result["indexed"], result

    async def targets():
        rows = await pool.fetch(
            "SELECT target_ref, target_id FROM knowledge_links WHERE kb_id=$1", kb
        )
        return dict(rows)

    await write(
        "party/menu.md",
        '---\nrelated: [starter]\nabout: "[[Winter soup]]"\n---\n'
        '[[soup#Serve|Soup]] [[dinner]] [pie](../Apple%20pie.md#cut "Serve") '
        "[doc](../../docs/soup.md) [[photo.png]] ![picture](photo.jpg) `[[example]]`",
    )
    await write(
        "recipes/soup.md", "---\nid: dinner\naliases: [starter, Winter soup]\n---\n"
    )
    await write("Apple pie.md", "---\nid: pudding\n---\n")
    assert await targets() == {
        "soup": "dinner",
        "dinner": "dinner",
        "Winter soup": "dinner",
        "starter": "dinner",
        "../Apple%20pie.md": "pudding",
        "example": "example",
        "photo.png": "photo.png",
    }
    await write("party/soup.md", "---\nid: lunch\naliases: starter\n---\n")
    assert (await targets())["soup"] == "lunch"
    assert (await targets())["starter"] == "starter"  # ambiguous
    assert await store.delete_kb_note(kb, "knowledge/party/soup.md")
    assert (await targets())["starter"] == "dinner"
    await write("party/soup.md", "---\nid: lunch\naliases: starter\n---\n")
    await write("party/soup.md", "---\nid: snack\n---\n")
    assert (await targets())["starter"] == "dinner"
    assert (await targets())["soup"] == "snack"
    await write("recipes/soup.md", "---\nid: dinner\n---\n")
    assert (await targets())["starter"] == "starter"
    await write("dinner.md", "---\nid: special\n---\n")
    assert (await targets())["dinner"] == "special"

    assert await store.delete_kb_note(kb, "knowledge/party/soup.md")
    assert (await targets())["soup"] == "dinner"
    assert await store.delete_kb_note(kb, "knowledge/dinner.md")
    assert (await targets())["soup"] == (await targets())["dinner"] == "dinner"
    menu = await pool.fetchrow(
        "SELECT id, note_id FROM knowledge_index WHERE kb_id=$1 AND note_id='menu'", kb
    )
    links = (await read_links(pool, kb, [menu]))[menu["id"]]
    assert [i for i, _ in links.outgoing] == ["dinner", "pudding"]
    assert set(links.unresolved) == {"Winter soup", "example", "starter"}
    assert await store.resolve_note_links(kb) == 0
    assert await drop_note_rows(
        store=store, project_id=str(kb), slug="pudding", path="knowledge/Apple pie.md"
    )
    links = (await read_links(pool, kb, [menu]))[menu["id"]]
    assert "../Apple%20pie.md" in links.unresolved


@pytest.mark.asyncio
async def test_a_push_can_move_a_note_without_touching_its_sources(pool):
    from unittest.mock import AsyncMock

    from orchestrator.services.kb_reindex import reindex_kb
    from shared.runtime.services.forge import git_blob_sha

    store = KnowledgeStore(db=pool, embedding_service=None)
    kb = uuid.uuid4()
    forge = AsyncMock()
    files = {
        "knowledge/menu.md": "[[soup]] [[dinner]] [[lunch]]",
        "knowledge/soup.md": "---\nid: dinner\n---\n",
    }

    async def sweep(head, *, force_full=False, status="completed"):
        forge.get_branch_head_sha.return_value = head
        forge.list_tree.return_value = [
            {"type": "blob", "path": path, "sha": git_blob_sha(text.encode())}
            for path, text in files.items()
        ]
        forge.get_file_content.side_effect = lambda repo, path, ref=None: files[path]
        result = await reindex_kb(
            gitea_client=forge,
            store=store,
            embedding_service=None,
            kb_id=kb,
            repo_name="recipes",
            force_full=force_full,
        )
        assert result["status"] == status, result
        return result

    await sweep("one")
    resolve = store.resolve_note_links
    store.resolve_note_links = AsyncMock(side_effect=RuntimeError("busy"))
    await sweep("one", force_full=True, status="partial")
    store.resolve_note_links = resolve
    await sweep("one")
    assert await store.resolve_note_links(kb) == 0
    # Rows written by an older agent have only an id.
    await pool.execute(
        """INSERT INTO knowledge_links(source_note_row,kb_id,source_id,target_id)
           SELECT id,kb_id,note_id,'dinner' FROM knowledge_index
           WHERE kb_id=$1 AND note_id='menu'""",
        kb,
    )

    async def targets():
        return dict(
            await pool.fetch(
                "SELECT target_ref, target_id FROM knowledge_links WHERE kb_id=$1", kb
            )
        )

    assert (await targets())["soup"] == "dinner"
    files["knowledge/lunch.md"] = files.pop("knowledge/soup.md")
    assert (await sweep("two"))["upserted"] == 1
    assert await targets() == {
        "soup": "soup",
        "lunch": "dinner",
        "dinner": "dinner",
        None: "dinner",
    }
    files["knowledge/dinner.md"] = "---\nid: dessert\n---\n"
    await sweep("three")
    assert (await targets())["dinner"] == "dessert"
    assert None not in await targets()
    assert (
        await pool.fetchval(
            "SELECT count(*) FROM knowledge_links WHERE kb_id=$1 AND target_id='dessert'",
            kb,
        )
        == 2
    )
    assert await store.resolve_note_links(kb) == 0
    assert [n["id"] for n in await store.get_inbound_links(kb, "dinner")] == ["menu"]
    del files["knowledge/lunch.md"]
    assert (await sweep("four"))["deleted"] == 1
    assert (await targets())["lunch"] == "lunch"


@pytest.mark.asyncio
async def test_long_open_paths_and_two_link_styles_with_the_same_spelling(pool):
    from shared.runtime.knowledge.note_links import link_targets
    from shared.runtime.services.knowledge_queries import read_links

    store = KnowledgeStore(db=pool, embedding_service=None)
    kb = uuid.uuid4()
    menu = await _note(store, kb)
    for path, note_id in [
        ("knowledge/pie.md", "plain"),
        ("knowledge/recipes/sides/pie.md", "side"),
    ]:
        await store.upsert_kb_note(
            kb, note_id, path, note_id, "learning", "text", None, None
        )
    long_path = "party/" * 24 + "menu.md"
    refs = link_targets(f"[[sides/pie.md]] [pie](sides/pie.md) [menu]({long_path})")
    assert await store.replace_note_links(menu, kb, "a", refs) == 3
    assert await store.resolve_note_links(kb, {"a"}) == 2
    links = (await read_links(pool, kb, [{"id": menu, "note_id": "a"}]))[menu]
    assert links.unresolved == [long_path]
    assert long_path in (await store.list_link_targets(kb))["a"]
    assert (
        await pool.fetchval(
            "SELECT target_id FROM knowledge_links WHERE kb_id=$1 AND target_ref=$2",
            kb,
            long_path,
        )
        == long_path[:100]
    )
    assert dict(links.outgoing) == {"plain": "plain", "side": "side"}
    await store.upsert_kb_note(
        kb, "food", "knowledge/" + long_path, "Menu", "learning", "text", None, None
    )
    assert await store.resolve_note_links(kb, {"food"}) == 1
    links = (await read_links(pool, kb, [{"id": menu, "note_id": "a"}]))[menu]
    assert links.unresolved == []
    assert len(links.outgoing) == 3


@pytest.mark.asyncio
async def test_a_rename_with_edited_links_has_no_open_edge(pool):
    from shared.runtime.knowledge.note_links import Named, Names, link_targets, repoint
    from shared.runtime.services.knowledge_queries import read_links

    store = KnowledgeStore(db=pool, embedding_service=None)
    kb = uuid.uuid4()
    source = await _note(store, kb)
    old, new = "knowledge/food/soup.md", "knowledge/food/v1.2.md"
    text = "---\nrelated: [soup]\n---\n[[soup]] [soup](food/soup.md)"

    async def put(path, text):
        await store.upsert_kb_note(
            kb, "lunch", path, "Lunch", "learning", "", None, None
        )
        await store.replace_note_links(source, kb, "a", link_targets(text))
        await store.resolve_note_links(kb)
        links = (await read_links(pool, kb, [{"id": source, "note_id": "a"}]))[source]
        assert links.outgoing == [("lunch", "Lunch")]
        assert links.unresolved == []
        assert (
            await pool.fetchval(
                "SELECT count(*) FROM knowledge_links WHERE kb_id=$1 AND target_id='lunch'",
                kb,
            )
            == 2
        )

    await put(old, text)
    changed = repoint(
        text,
        at="knowledge/a.md",
        now_at="knowledge/a.md",
        before=Names([old], [Named(old, "lunch")]),
        after=Names([new], [Named(new, "lunch")]),
        moved={old: new},
    )
    assert await store.delete_kb_note(kb, old)
    await put(new, changed)


@pytest.mark.asyncio
@pytest.mark.parametrize("root", ["wiki", "guide/recipes", ""])
async def test_sweep_resolves_paths_from_the_connected_root(api, root):
    from orchestrator.services.kb_reindex import reindex_kb

    prefix = root + "/" if root else ""
    kb = uuid.uuid4()
    api.forge.add_repo("recipes")
    api.forge.push(
        "recipes",
        {
            prefix + "a/menu.md": "[dish](docs/soup.md) [outside](../../other/soup.md)",
            prefix + "a/soup.md": "---\nid: local\n---\n",
            prefix + "docs/soup.md": "---\nid: starter\n---\n",
        },
    )
    result = await reindex_kb(
        gitea_client=api.forge,
        store=api.store,
        embedding_service=None,
        kb_id=kb,
        repo_name="recipes",
        root_path=root,
    )
    assert result["errors"] == 0
    assert await api.store.list_link_targets(kb) == {"menu": ["starter"]}


@pytest.mark.asyncio
async def test_a_plan_still_protects_a_learning_after_a_dotted_rename(api):
    from orchestrator.services.kb_prefilter import prefilter_kb_tick
    from orchestrator.services.kb_purge import purge_kb_tick

    api.forge.push(
        REPO,
        {
            "knowledge/old.md": "---\ntype: learning\ncreated: 2020-01-01\n---\n# Bread",
            "knowledge/menu.md": "---\ntype: plan\n---\n[[soup]]",
            "knowledge/soup.md": "---\ntype: learning\ncreated: 2020-01-01\n---\n# Soup",
        },
    )
    assert (await api.sweep())["errors"] == 0
    path = "knowledge/soup.v2.md"
    await api.ask("PATCH", f"{BASE}/notes/soup", json={"path": path})
    assert "[[soup.v2]]" in api.forge.text(REPO, "knowledge/menu.md")
    assert (await api.sweep())["errors"] == 0
    args = dict(
        postgres_db=api.ledger, store=api.store, gitea_client=api.forge, kb_id=HOME
    )
    archived = await prefilter_kb_tick(**args, min_age=timedelta())
    assert archived["candidates"] == archived["archived"] == 1
    assert "archived" in api.forge.text(REPO, "knowledge/old.md")
    assert "archived" not in api.forge.text(REPO, path)
    # Even a manual retirement must leave a referenced file safe from purge.
    await api.ask("PATCH", f"{BASE}/notes/soup", json={"status": "archived"})
    assert (await api.sweep())["errors"] == 0
    purged = await purge_kb_tick(**args, grace=timedelta())
    assert purged["candidates"] == purged["purged"] == 1
    assert api.forge.text(REPO, "knowledge/old.md") is None
    assert api.forge.text(REPO, path) is not None


@pytest.mark.asyncio
async def test_a_sweep_with_no_changed_blobs_resolves_an_old_writers_alias(api):
    api.forge.push(
        REPO,
        {
            "knowledge/starter.md": "---\nid: soup\naliases: [broth]\n---\n",
            "knowledge/menu.md": "[[broth]]",
        },
    )
    assert (await api.sweep())["errors"] == 0
    await api.pool.execute(
        """UPDATE knowledge_links SET target_ref=NULL, target_key=NULL,
               target_markdown=NULL, target_id='broth'
           WHERE kb_id=$1 AND source_id='menu'""",
        HOME,
    )
    api.forge.push(REPO, {"ingredients.txt": "Peas"})
    assert (await api.sweep())["upserted"] == 0
    assert (await api.store.list_link_targets(HOME))["menu"] == ["soup"]
